# extra_sites_test.py
# ---------------------------------------------------------------
# Isolated, test-only sandbox for evaluating extra sites (/testsite).
# - NEVER writes to sent_posts.json, sent_fingerprints.json, or bot_state.json
# - NEVER touches DropMMS / VideMMS24 polling, /forums, or /search
# - Admin-only; sends preview cards strictly to the caller's DM.
#
# To remove later: delete this file and remove its import + 2 handler lines in bot.py.
# ---------------------------------------------------------------

import asyncio
import html
import logging
from pathlib import Path
import re
import time
from urllib.parse import urljoin, urlsplit
import uuid

from bs4 import BeautifulSoup
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ChatType, ParseMode
from telegram.error import BadRequest, Forbidden, RetryAfter
from telegram.ext import ContextTypes

from config import DEFAULT_PRIORITY, EXCLUDED_STREAMING_DOMAINS, STREAMING_PROVIDERS, is_admin

logger = logging.getLogger(__name__)

# In-memory only cache (zero disk writes): (user_id, site_key) -> latest fetched posts
_LAST_POSTS: dict[tuple[int, str], list[dict]] = {}
# Active download cancel events keyed by user_id (1 sandbox download per admin at a time)
_ACTIVE_CANCELS: dict[int, asyncio.Event] = {}
_PROGRESS_MIN_INTERVAL = 2.0
_MAX_TRY_LINKS = 5

TEST_SITES: dict[str, dict[str, str]] = {
    "mmsbee": {
        "label": "MmsBee",
        "url": "https://mmsbee42.run/",
        "kind": "wp_video",
        "note": "Streaming links",
    },
    "desihub": {
        "label": "DesiHub",
        "url": "https://desihub.sh/",
        "kind": "next_direct",
        "note": "Direct MP4 + imgs",
    },
    "desibabe": {
        "label": "DesiBabe",
        "url": "https://desibabe.co/",
        "kind": "next_direct",
        "note": "Direct MP4 + imgs",
    },
    "mmstown": {
        "label": "MMSTown",
        "url": "https://mmstown.com/",
        "kind": "ips",
        "note": "IPS forum (Colab)",
    },
    "erome": {
        "label": "Erome",
        "url": "https://www.erome.com/explore",
        "kind": "erome",
        "note": "Albums (Colab)",
    },
}

_EXTRA_IGNORED_DOMAINS = (
    "ottlinks.top",
    "t.me",
    "telegram.me",
    "twitter.com",
    "x.com",
    "facebook.com",
    "instagram.com",
    "reddit.com",
    "youtube.com",
    "youtu.be",
    "plus.google.com",
    "linkedin.com",
    "tumblr.com",
    "odnoklassniki.ru",
    "vk.com",
    "pinterest.",
    "whatsapp.com",
    "theporndude.",
    "jerk247.com",
    "desimaza.net",
)

_MEDIA_URL_RE = re.compile(
    r"https?://[^\s\"'<>\\)]+\.(?:mp4|webm|m3u8)(?:\?[^\s\"'<>\\)]*)?",
    re.IGNORECASE,
)
_DOWNLOADDIRECT_IMG_RE = re.compile(
    r"https?://images\.downloaddirect\.xyz/[^\s\"'<>\\)]+",
    re.IGNORECASE,
)
_BADGE_PREFIX_RE = re.compile(r"^(?:HD\s*)?(?:\d+\s+)?(?:\d{1,2}:\d{2}(?::\d{2})?\s+)?(?:\d+%\s+)?", re.I)


def _http_get(url: str, timeout: int = 15, referer: str | None = None):
    """Fetch a page with curl_cffi chrome131 (fallback to requests if unavailable)."""
    headers = {
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
    }
    if referer:
        headers["Referer"] = referer

    try:
        from curl_cffi import requests as creq

        resp = creq.get(
            url,
            headers=headers,
            impersonate="chrome131",
            timeout=timeout,
            allow_redirects=True,
        )
    except ImportError:
        import requests

        headers["User-Agent"] = (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
        )
        resp = requests.get(url, headers=headers, timeout=timeout, allow_redirects=True)

    text_low = (resp.text or "")[:8000].lower()
    if resp.status_code in (403, 503) and (
        "just a moment" in text_low
        or "cf-browser-verification" in text_low
        or "cloudflare" in text_low
    ):
        raise RuntimeError(f"Cloudflare challenge (HTTP {resp.status_code})")
    if resp.status_code >= 400:
        raise RuntimeError(f"HTTP {resp.status_code}")
    return resp


def _host_matches_rule(host: str, rule: str) -> bool:
    host = host.lower().strip(".")
    rule = rule.lower().strip()
    if not host or not rule:
        return False
    if rule.endswith("."):
        return host.startswith(rule) or f".{rule}" in host
    if "." in rule:
        return host == rule or host.endswith(f".{rule}")
    return rule in host


def _get_host(url: str) -> str:
    try:
        return (urlsplit(url).hostname or "").lower().removeprefix("www.")
    except Exception:
        return ""


def _is_ignored_url(url: str, site_host: str = "") -> bool:
    if not url or not url.startswith(("http://", "https://")):
        return True
    host = _get_host(url)
    if not host:
        return True
    if site_host:
        sh = site_host.lower().removeprefix("www.")
        if host == sh or host.endswith(f".{sh}"):
            return True
    for dom in (*EXCLUDED_STREAMING_DOMAINS, *_EXTRA_IGNORED_DOMAINS):
        if _host_matches_rule(host, dom):
            return True
    return False


def _match_provider(url: str) -> str | None:
    host = _get_host(url)
    if not host:
        return None
    for provider, rules in STREAMING_PROVIDERS.items():
        if any(_host_matches_rule(host, rule) for rule in rules):
            return provider
    path = (urlsplit(url).path or "").lower()
    if path.endswith((".mp4", ".webm", ".m3u8")):
        return "direct_mp4"
    return None


def _dedupe(items: list[str]) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for item in items:
        if item and item not in seen:
            seen.add(item)
            out.append(item)
    return out


def _clean_title(text: str) -> str:
    cleaned = re.sub(r"\s+", " ", (text or "").strip())
    return cleaned[:220]


def _extract_listing_wp_video(soup: BeautifulSoup, base_url: str, limit: int) -> list[dict]:
    base_host = _get_host(base_url)
    items: list[dict] = []
    seen: set[str] = set()
    for art in soup.select("article"):
        a = art.select_one("a[href]")
        if not a:
            continue
        href = urljoin(base_url, a["href"]).split("#")[0]
        parsed = urlsplit(href)
        if _get_host(href) != base_host or parsed.path.rstrip("/") in ("", "/"):
            continue
        if any(seg in parsed.path.lower() for seg in ("/category/", "/tag/", "/author/", "/page/")):
            continue
        if href in seen:
            continue
        seen.add(href)
        t_el = art.select_one("h2, h3, .entry-title")
        raw_title = (a.get("title") or (t_el.get_text(" ", strip=True) if t_el else "") or a.get_text(" ", strip=True))
        raw_title = _BADGE_PREFIX_RE.sub("", raw_title).strip()
        img = art.select_one("img")
        thumb = ""
        if img:
            thumb = img.get("data-src") or img.get("src") or ""
            if thumb:
                thumb = urljoin(base_url, thumb)
        items.append({"url": href, "title": _clean_title(raw_title), "thumbnail": thumb})
        if len(items) >= limit:
            break
    return items


def _extract_listing_next_direct(soup: BeautifulSoup, base_url: str, limit: int) -> list[dict]:
    base_host = _get_host(base_url)
    items: list[dict] = []
    seen: set[str] = set()
    for a in soup.select('a[href*="/post/"]'):
        href = urljoin(base_url, a["href"]).split("?")[0].split("#")[0]
        if _get_host(href) != base_host or href in seen:
            continue
        seen.add(href)
        title = _clean_title(a.get("title") or a.get_text(" ", strip=True))
        img = a.select_one("img")
        thumb = ""
        if img:
            src = img.get("src") or img.get("data-src") or ""
            if "/_next/image" in src and "url=" in src:
                from urllib.parse import parse_qs

                qs = parse_qs(urlsplit(src).query)
                thumb = (qs.get("url") or [""])[0]
            elif src:
                thumb = urljoin(base_url, src)
        items.append({"url": href, "title": title, "thumbnail": thumb})
        if len(items) >= limit:
            break
    return items


def _extract_listing_ips(soup: BeautifulSoup, base_url: str, limit: int) -> list[dict]:
    base_host = _get_host(base_url)
    items: list[dict] = []
    seen: set[str] = set()
    for a in soup.select("a[href*='/topic/']"):
        href = urljoin(base_url, a["href"]).split("?")[0].split("#")[0]
        if _get_host(href) != base_host or "/topic/" not in href or href in seen:
            continue
        # Skip IPS comment/unread jumps if title is empty/numeric
        title = _clean_title(a.get("title") or a.get_text(" ", strip=True))
        if not title or title.isdigit() or len(title) < 4:
            continue
        seen.add(href)
        items.append({"url": href, "title": title, "thumbnail": ""})
        if len(items) >= limit:
            break
    return items


def _extract_listing_erome(soup: BeautifulSoup, base_url: str, limit: int) -> list[dict]:
    items: list[dict] = []
    seen: set[str] = set()
    for a in soup.select("a.album-link[href]"):
        href = urljoin(base_url, a["href"]).split("?")[0].split("#")[0]
        parsed = urlsplit(href)
        host = (parsed.hostname or "").lower()
        if host not in {"erome.com", "www.erome.com"}:
            continue
        if not re.fullmatch(r"/a/[A-Za-z0-9]+/?", parsed.path):
            continue
        canon = f"https://www.erome.com{parsed.path.rstrip('/')}"
        if canon in seen:
            continue
        seen.add(canon)
        title = _clean_title(a.get("title") or a.get_text(" ", strip=True))
        img = a.select_one("img")
        thumb = (img.get("data-src") or img.get("src") or "") if img else ""
        items.append({"url": canon, "title": title, "thumbnail": thumb})
        if len(items) >= limit:
            break
    return items


def _parse_post_wp_video(soup: BeautifulSoup, raw_html: str, final_url: str, fallback: dict) -> dict:
    site_host = _get_host(final_url)
    h1 = soup.select_one("h1")
    title = _clean_title(h1.get_text(" ", strip=True) if h1 else fallback.get("title", ""))
    og = soup.select_one('meta[property="og:image"]')
    thumb = (og.get("content") if og else "") or fallback.get("thumbnail", "")
    entry = soup.select_one(".entry-content, .post-content, article") or soup

    raw_links: list[str] = []
    for a in entry.select("a[href]"):
        raw_links.append(urljoin(final_url, a["href"]))
    for ifr in entry.select("iframe[src]"):
        raw_links.append(urljoin(final_url, ifr["src"]))
    raw_links.extend(m.group(0) for m in _MEDIA_URL_RE.finditer(raw_html))

    filtered = _dedupe([u for u in raw_links if not _is_ignored_url(u, site_host)])
    supported = [u for u in filtered if _match_provider(u)]
    other = [u for u in filtered if not _match_provider(u)]
    img_count = len(entry.select("img"))
    return {
        "title": title,
        "thumbnail": thumb,
        "video_links": filtered,
        "supported_links": supported,
        "other_links": other,
        "image_count": img_count,
    }


def _parse_post_next_direct(soup: BeautifulSoup, raw_html: str, final_url: str, fallback: dict) -> dict:
    h1 = soup.select_one("h1")
    title = _clean_title(h1.get_text(" ", strip=True) if h1 else fallback.get("title", ""))
    og = soup.select_one('meta[property="og:image"]')
    thumb = (og.get("content") if og else "") or fallback.get("thumbnail", "")

    vids: list[str] = []
    for tag in soup.select("video source[src], video[src]"):
        vids.append(urljoin(final_url, tag["src"]))
    unescaped = raw_html.replace("\\/", "/").replace("\\u0026", "&")
    for m in _MEDIA_URL_RE.finditer(unescaped):
        u = m.group(0)
        if any(ext in u.lower() for ext in (".mp4", ".webm", ".m3u8")):
            vids.append(u)
    vids = _dedupe(vids)

    # Prefer gallery images inside main post article to reduce related-post noise
    container = soup.select_one("main article, article, main") or soup
    c_html = str(container).replace("\\/", "/").replace("\\u0026", "&")
    imgs = _dedupe([m.group(0) for m in _DOWNLOADDIRECT_IMG_RE.finditer(c_html)])
    if not imgs:
        imgs = _dedupe([m.group(0) for m in _DOWNLOADDIRECT_IMG_RE.finditer(unescaped)])

    supported = [u for u in vids if _match_provider(u)]
    other = [u for u in vids if not _match_provider(u)]
    return {
        "title": title,
        "thumbnail": thumb,
        "video_links": vids,
        "supported_links": supported,
        "other_links": other,
        "image_count": len(imgs),
    }


def _parse_post_ips(soup: BeautifulSoup, raw_html: str, final_url: str, fallback: dict) -> dict:
    site_host = _get_host(final_url)
    title_tag = soup.select_one("h1") or soup.find("title")
    raw_title = title_tag.get_text(" ", strip=True) if title_tag else fallback.get("title", "")
    title = _clean_title(re.sub(r"\s*-\s*(?:MMS\s*Town|DropMMS(?:\.com)?)\s*$", "", raw_title, flags=re.I))
    og = soup.select_one('meta[property="og:image"]')
    thumb = (og.get("content") if og else "") or fallback.get("thumbnail", "")

    article = soup.find("article")
    body = (article.find(attrs={"data-role": "commentContent"}) if article else None) or article or soup
    raw_links: list[str] = []
    for a in body.select("a[href]"):
        raw_links.append(urljoin(final_url, a["href"]))
    for ifr in body.select("iframe[src]"):
        raw_links.append(urljoin(final_url, ifr["src"]))

    # Filter out pure image viewer links from video_links list
    img_host_hints = ("imagetwist.", "imagenimage.", "pixhost.", "postimg.", "imgbox.", "ibb.co")
    filtered = _dedupe(
        [
            u for u in raw_links
            if not _is_ignored_url(u, site_host)
            and not any(h in _get_host(u) for h in img_host_hints)
        ]
    )
    supported = [u for u in filtered if _match_provider(u)]
    other = [u for u in filtered if not _match_provider(u)]
    img_count = len(body.select("img"))
    return {
        "title": title,
        "thumbnail": thumb,
        "video_links": filtered,
        "supported_links": supported,
        "other_links": other,
        "image_count": img_count,
    }


def _parse_post_erome(soup: BeautifulSoup, raw_html: str, final_url: str, fallback: dict) -> dict:
    h1 = soup.select_one("h1.album-title-page") or soup.select_one("h1")
    title = _clean_title(h1.get_text(" ", strip=True) if h1 else fallback.get("title", ""))
    og = soup.select_one('meta[property="og:image"]')
    thumb = (og.get("content") if og else "") or fallback.get("thumbnail", "")

    images: list[str] = []
    videos: list[str] = []
    for group in soup.select(".media-group"):
        img = group.select_one(".img[data-src]")
        if img:
            images.append(urljoin(final_url, img["data-src"]))
        player = group.select_one("video.player") or group.select_one("video")
        if player:
            sources = [
                tag for tag in player.select("source[src]")
                if ".mp4" in (tag.get("src") or "").lower()
            ]
            if sources:
                best = max(
                    sources,
                    key=lambda tag: int(tag["res"]) if str(tag.get("res", "")).isdigit() else 0,
                )
                videos.append(urljoin(final_url, best["src"]))
            elif player.get("src") and ".mp4" in player["src"].lower():
                videos.append(urljoin(final_url, player["src"]))

    videos = _dedupe(videos)
    images = _dedupe(images)
    return {
        "title": title,
        "thumbnail": thumb or (images[0] if images else ""),
        "video_links": videos,
        "supported_links": videos,
        "other_links": [],
        "image_count": len(images),
    }


def parse_test_post(site_key: str, url: str, fallback: dict | None = None) -> dict:
    """Fetch and parse a single post page for the given sandbox site key."""
    meta = TEST_SITES.get(site_key)
    if not meta:
        raise ValueError(f"Unknown test site: {site_key}")
    resp = _http_get(url, timeout=15, referer=meta["url"])
    soup = BeautifulSoup(resp.text, "lxml")
    fb = fallback or {"url": url, "title": "", "thumbnail": ""}
    kind = meta["kind"]
    if kind == "wp_video":
        parsed = _parse_post_wp_video(soup, resp.text, str(resp.url), fb)
    elif kind == "next_direct":
        parsed = _parse_post_next_direct(soup, resp.text, str(resp.url), fb)
    elif kind == "ips":
        parsed = _parse_post_ips(soup, resp.text, str(resp.url), fb)
    elif kind == "erome":
        parsed = _parse_post_erome(soup, resp.text, str(resp.url), fb)
    else:
        raise ValueError(f"Unsupported site kind: {kind}")

    return {
        "site_key": site_key,
        "site_label": meta["label"],
        "url": str(resp.url),
        **parsed,
    }


def fetch_test_site_latest(site_key: str, limit: int = 3) -> list[dict]:
    """Fetch and parse the latest `limit` posts from a sandbox site (read-only)."""
    meta = TEST_SITES.get(site_key)
    if not meta:
        raise ValueError(f"Unknown test site: {site_key}")
    safe_limit = max(1, min(int(limit), 5))
    resp = _http_get(meta["url"], timeout=15)
    soup = BeautifulSoup(resp.text, "lxml")
    final_base = str(resp.url)
    kind = meta["kind"]

    if kind == "wp_video":
        listing = _extract_listing_wp_video(soup, final_base, safe_limit)
    elif kind == "next_direct":
        listing = _extract_listing_next_direct(soup, final_base, safe_limit)
    elif kind == "ips":
        listing = _extract_listing_ips(soup, final_base, safe_limit)
    elif kind == "erome":
        listing = _extract_listing_erome(soup, final_base, safe_limit)
    else:
        listing = []

    results: list[dict] = []
    for item in listing[:safe_limit]:
        try:
            results.append(parse_test_post(site_key, item["url"], fallback=item))
        except Exception as exc:
            logger.warning("testsite [%s] post parse failed (%s): %s", site_key, item["url"], exc)
            results.append(
                {
                    "site_key": site_key,
                    "site_label": meta["label"],
                    "title": item.get("title") or item["url"],
                    "url": item["url"],
                    "thumbnail": item.get("thumbnail", ""),
                    "video_links": [],
                    "supported_links": [],
                    "other_links": [],
                    "image_count": 0,
                    "error": str(exc)[:140],
                }
            )
    return results


def build_testsite_keyboard() -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    keys = list(TEST_SITES.keys())
    for i in range(0, len(keys), 2):
        row = []
        for k in keys[i : i + 2]:
            row.append(InlineKeyboardButton(TEST_SITES[k]["label"], callback_data=f"ts:site:{k}"))
        rows.append(row)
    rows.append([InlineKeyboardButton("❌ Close", callback_data="ts:close")])
    return InlineKeyboardMarkup(rows)


def build_preview_keyboard(site_key: str, posts: list[dict]) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    dl_row: list[InlineKeyboardButton] = []
    for idx, p in enumerate(posts, 1):
        if p.get("error"):
            continue
        if p.get("supported_links"):
            dl_row.append(InlineKeyboardButton(f"📥 DL #{idx}", callback_data=f"ts:dl:{site_key}:{idx}"))
    if dl_row:
        rows.append(dl_row)
    rows.append([
        InlineKeyboardButton("🔄 Refresh", callback_data=f"ts:site:{site_key}"),
        InlineKeyboardButton("⬅️ Sites", callback_data="ts:menu"),
        InlineKeyboardButton("❌ Close", callback_data="ts:close"),
    ])
    return InlineKeyboardMarkup(rows)


def _order_candidate_links(links: list[str]) -> list[tuple[str, str]]:
    """Order candidate URLs by DEFAULT_PRIORITY (deduped), keeping host label."""
    rank = {prov: i for i, prov in enumerate(DEFAULT_PRIORITY)}
    ordered: list[tuple[int, int, str, str]] = []
    for pos, u in enumerate(_dedupe(links)):
        prov = _match_provider(u) or "other"
        ordered.append((rank.get(prov, len(rank) + 1), pos, prov, u))
    ordered.sort(key=lambda t: (t[0], t[1]))
    return [(prov, u) for _, _, prov, u in ordered]


def _inject_site_headers(extracted: dict, site_key: str, post_url: str) -> dict:
    """Attach safe Referer header when missing for direct-CDN sites (e.g. erome, desihub)."""
    hdrs = dict(extracted.get("headers") or {})
    if not any(k.lower() == "referer" for k in hdrs):
        if site_key == "erome":
            hdrs["Referer"] = "https://www.erome.com/"
        elif site_key in ("desihub", "desibabe"):
            hdrs["Referer"] = post_url or TEST_SITES.get(site_key, {}).get("url", "")
    return {**extracted, "headers": hdrs}


def _fmt_bytes(n: int | float) -> str:
    val = max(0.0, float(n or 0.0))
    for unit in ("B", "KB", "MB", "GB"):
        if val < 1024.0 or unit == "GB":
            return f"{val:.1f} {unit}" if unit != "B" else f"{int(val)} B"
        val /= 1024.0
    return f"{val:.1f} GB"


def _fmt_dur(seconds: int | float) -> str:
    s = max(0, int(round(seconds or 0)))
    m, sec = divmod(s, 60)
    h, m = divmod(m, 60)
    if h:
        return f"{h}:{m:02d}:{sec:02d}"
    return f"{m:02d}:{sec:02d}"


def _progress_bar(current: int, total: int, width: int = 12) -> str:
    if total <= 0:
        return "░" * width
    ratio = max(0.0, min(1.0, current / total))
    filled = int(round(ratio * width))
    return ("█" * filled) + ("░" * (width - filled))


def _cancel_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([[InlineKeyboardButton("🛑 Cancel Test", callback_data="ts:cancel")]])


async def _safe_edit(status_msg, text: str, state: dict, *, force: bool = False, reply_markup=None) -> None:
    if status_msg is None:
        return
    now = time.monotonic()
    if now < state.get("retry_after", 0.0):
        return
    if not force and (now - state.get("last_ts", 0.0)) < _PROGRESS_MIN_INTERVAL:
        return
    if text == state.get("last_text"):
        return
    try:
        await status_msg.edit_text(
            text,
            parse_mode=ParseMode.HTML,
            reply_markup=reply_markup,
            disable_web_page_preview=True,
        )
        state["last_ts"] = now
        state["last_text"] = text
    except RetryAfter as fw:
        wait_s = int(getattr(fw, "retry_after", 3)) + 1
        state["retry_after"] = now + wait_s
        state["last_ts"] = now + wait_s
    except BadRequest:
        pass
    except Exception:
        pass


async def download_and_send_test_video(
    bot,
    user_id: int,
    post: dict,
    *,
    post_idx: int,
    status_msg=None,
    cancel_event: asyncio.Event | None = None,
) -> dict:
    """
    Isolated sandbox video download+upload test for ONE post (zero DB writes):
    tries up to _MAX_TRY_LINKS priority-ordered links, downloads the first working video,
    prepares metadata+frame thumbnail, uploads strictly to caller's DM, and wipes temp dir.
    """
    from media_engine.cleaner import remove_path
    from media_engine.extractors.manager import extract_media_link
    from media_engine.media_prep import download_extracted_media, prepare_video_for_upload
    from media_engine.mtproto_uploader import upload_video_group_hybrid

    ev = cancel_event or asyncio.Event()
    site_key = post.get("site_key") or "test"
    site_label = post.get("site_label") or site_key
    title = (post.get("title") or "Untitled").strip()
    title_esc = html.escape(title[:80])
    post_url = post.get("post_url") or post.get("url") or ""
    candidates = _order_candidate_links(post.get("supported_links") or [])[:_MAX_TRY_LINKS]
    total_avail = len(post.get("supported_links") or [])
    if not candidates:
        return {"ok": False, "error": "No supported links in this post.", "attempts": []}

    tmp_dir = Path(__file__).resolve().parent / "temp" / f"testsite_{uuid.uuid4().hex[:8]}"
    tmp_dir.mkdir(parents=True, exist_ok=True)
    ui_state: dict = {"last_ts": 0.0, "retry_after": 0.0, "last_text": ""}
    cancel_kb = _cancel_keyboard()
    attempts: list[tuple[str, str]] = []

    try:
        for try_i, (prov, link_url) in enumerate(candidates, 1):
            if ev.is_set():
                return {"ok": False, "cancelled": True, "error": "Cancelled by user", "attempts": attempts}

            await _safe_edit(
                status_msg,
                f"<blockquote>🧪 <b>Sandbox Test • {html.escape(site_label)}</b>\n"
                f"🎬 {title_esc}\n"
                f"🔎 Trying <code>{try_i}/{len(candidates)}</code>: <code>{html.escape(prov)}</code>...</blockquote>",
                ui_state,
                force=True,
                reply_markup=cancel_kb,
            )

            dl_path: Path | None = None
            thumb_path: Path | None = None
            try:
                t_ext = time.monotonic()
                extracted = await extract_media_link(link_url)
                if not extracted or not extracted.get("url"):
                    raise RuntimeError("Extractor returned no stream URL")
                extracted = _inject_site_headers(extracted, site_key, post_url)
                ext_s = time.monotonic() - t_ext

                if ev.is_set():
                    return {"ok": False, "cancelled": True, "error": "Cancelled by user", "attempts": attempts}

                t_dl = time.monotonic()
                await _safe_edit(
                    status_msg,
                    f"<blockquote>🧪 <b>Sandbox Download • {html.escape(site_label)}</b>\n"
                    f"🎬 {title_esc}\n"
                    f"Host: <code>{html.escape(prov)}</code> • Type: <code>{html.escape(str(extracted.get('type', 'direct')))}</code>\n"
                    f"[{_progress_bar(0, 1)}] <code>0.0%</code>\n"
                    f"⏳ <i>Starting download...</i></blockquote>",
                    ui_state,
                    force=True,
                    reply_markup=cancel_kb,
                )

                async def _dl_prog(cur: int, tot: int):
                    if tot and tot > 0:
                        pct = min(100.0, (cur / tot) * 100.0)
                        line = f"[{_progress_bar(cur, tot)}] <code>{pct:.1f}%</code>\n📦 <code>{_fmt_bytes(cur)} / {_fmt_bytes(tot)}</code>"
                    else:
                        line = f"📦 <code>{_fmt_bytes(cur)}</code> downloaded"
                    await _safe_edit(
                        status_msg,
                        f"<blockquote>🧪 <b>Sandbox Download • {html.escape(site_label)}</b>\n"
                        f"🎬 {title_esc}\n"
                        f"Host: <code>{html.escape(prov)}</code>\n"
                        f"{line}</blockquote>",
                        ui_state,
                        reply_markup=cancel_kb,
                    )

                dl_path = await download_extracted_media(
                    extracted,
                    tmp_dir,
                    f"ts_{site_key}_{post_idx}_{try_i}",
                    progress_callback=_dl_prog,
                    cancel_event=ev,
                )
                dl_s = time.monotonic() - t_dl
                size_bytes = dl_path.stat().st_size if dl_path.exists() else 0

                if ev.is_set():
                    return {"ok": False, "cancelled": True, "error": "Cancelled by user", "attempts": attempts}

                await _safe_edit(
                    status_msg,
                    f"<blockquote>⚙️ <b>Sandbox Preparing • {html.escape(site_label)}</b>\n"
                    f"🎬 {title_esc}\n"
                    f"Host: <code>{html.escape(prov)}</code> • Size: <code>{_fmt_bytes(size_bytes)}</code>\n"
                    f"⏳ <i>Running FFmpeg metadata + thumbnail...</i></blockquote>",
                    ui_state,
                    force=True,
                    reply_markup=cancel_kb,
                )
                dl_path, duration, width, height, thumb_path = await prepare_video_for_upload(dl_path)
                size_bytes = dl_path.stat().st_size if dl_path.exists() else size_bytes

                if ev.is_set():
                    return {"ok": False, "cancelled": True, "error": "Cancelled by user", "attempts": attempts}

                t_up = time.monotonic()
                await _safe_edit(
                    status_msg,
                    f"<blockquote>📤 <b>Sandbox Uploading • {html.escape(site_label)}</b>\n"
                    f"🎬 {title_esc}\n"
                    f"Host: <code>{html.escape(prov)}</code> • Size: <code>{_fmt_bytes(size_bytes)}</code>\n"
                    f"[{_progress_bar(0, max(1, size_bytes))}] <code>0.0%</code></blockquote>",
                    ui_state,
                    force=True,
                    reply_markup=cancel_kb,
                )

                async def _up_prog(cur: int, tot: int):
                    denom = max(1, tot or size_bytes)
                    pct = min(100.0, (cur / denom) * 100.0)
                    await _safe_edit(
                        status_msg,
                        f"<blockquote>📤 <b>Sandbox Uploading • {html.escape(site_label)}</b>\n"
                        f"🎬 {title_esc}\n"
                        f"Host: <code>{html.escape(prov)}</code>\n"
                        f"[{_progress_bar(cur, denom)}] <code>{pct:.1f}%</code>\n"
                        f"📦 <code>{_fmt_bytes(cur)} / {_fmt_bytes(denom)}</code></blockquote>",
                        ui_state,
                        reply_markup=cancel_kb,
                    )

                cap_lines = [
                    f"<blockquote>🧪 <b>Sandbox Test • {html.escape(site_label)}</b>",
                    f"🎬 <b>{html.escape(title[:160])}</b>",
                    f"✅ Host: <code>{html.escape(prov)}</code> • <code>{_fmt_bytes(size_bytes)}</code> • <code>{_fmt_dur(duration)}</code>",
                    f"⏱️ Extract: <code>{ext_s:.1f}s</code> • DL: <code>{dl_s:.1f}s</code> • Videos in post: <code>{total_avail}</code>",
                ]
                if attempts:
                    failed_str = ", ".join(f"{html.escape(fp)}" for fp, _ in attempts[:3])
                    cap_lines.append(f"↩️ Fallback after: <code>{failed_str}</code>")
                cap_lines.append("</blockquote>")
                if post_url:
                    cap_lines.append(f'🔗 <a href="{html.escape(post_url, quote=True)}">Original Post</a>')
                caption = "\n".join(cap_lines)[:1020]

                item = {
                    "path": dl_path,
                    "duration": duration,
                    "width": width,
                    "height": height,
                    "thumb": thumb_path,
                }
                via = await upload_video_group_hybrid(
                    bot,
                    user_id,
                    [item],
                    caption=caption,
                    progress_callback=_up_prog,
                    cancel_event=ev,
                )
                up_s = time.monotonic() - t_up
                return {
                    "ok": True,
                    "provider": prov,
                    "via": via,
                    "size_bytes": size_bytes,
                    "duration": duration,
                    "ext_s": ext_s,
                    "dl_s": dl_s,
                    "up_s": up_s,
                    "attempts": attempts,
                }
            except asyncio.CancelledError:
                return {"ok": False, "cancelled": True, "error": "Cancelled by user", "attempts": attempts}
            except Exception as exc:
                reason = (str(exc) or type(exc).__name__).strip()[:140]
                logger.warning("testsite [%s] dl failed on %s (%s): %s", site_key, prov, link_url, reason)
                attempts.append((prov, reason))
            finally:
                if dl_path is not None:
                    remove_path(dl_path)
                if thumb_path is not None:
                    remove_path(thumb_path)

        return {
            "ok": False,
            "error": attempts[-1][1] if attempts else "All links failed",
            "attempts": attempts,
        }
    finally:
        remove_path(tmp_dir)


def _format_host_summary(urls: list[str]) -> str:
    hosts: list[str] = []
    seen: set[str] = set()
    for u in urls:
        h = _get_host(u)
        prov = _match_provider(u)
        tag = f"{prov}" if prov and prov != "direct_mp4" else h
        if tag and tag not in seen:
            seen.add(tag)
            hosts.append(tag)
    return ", ".join(hosts[:5]) if hosts else "none"


def format_test_preview_html(posts: list[dict], site_key: str) -> str:
    meta = TEST_SITES.get(site_key, {"label": site_key, "url": ""})
    lines = [
        f"🧪 <b>Test Preview — {html.escape(meta['label'])}</b> (latest {len(posts)})",
        f"<i>Source:</i> {html.escape(meta['url'])}",
        "",
    ]
    if not posts:
        lines.append("⚠️ No posts parsed on page 1 (DOM changed or blocked).")
    for idx, p in enumerate(posts, 1):
        title = html.escape((p.get("title") or "Untitled")[:110])
        url = html.escape(p.get("url") or "", quote=True)
        lines.append(f"<b>{idx}. <a href=\"{url}\">{title}</a></b>")
        if p.get("error"):
            lines.append(f"   ⚠️ Parse error: <code>{html.escape(p['error'])}</code>")
            lines.append("")
            continue
        sup = p.get("supported_links") or []
        oth = p.get("other_links") or []
        imgs = int(p.get("image_count") or 0)
        lines.append(
            f"   🎬 Supported: <b>{len(sup)}</b> ({html.escape(_format_host_summary(sup))})"
            f" | Other: {len(oth)} | 🖼 Imgs: {imgs}"
        )
        for sample in sup[:2]:
            s_esc = html.escape(sample, quote=True)
            s_label = html.escape(sample[:64] + ("…" if len(sample) > 64 else ""))
            lines.append(f"   • <a href=\"{s_esc}\">{s_label}</a>")
        lines.append("")

    lines.append("<i>Tap DL #1/#2/#3 below to test real video download → DM upload (sandbox only, sent_posts untouched).</i>")
    text = "\n".join(lines)
    return text[:3950]


async def cmd_testsite(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Admin-only /testsite command — opens isolated site test picker in DM."""
    user = update.effective_user
    msg = update.effective_message
    if not msg:
        return
    if not user or not is_admin(user.id):
        await msg.reply_text("⛔ Admin only command.")
        return

    text = (
        "🧪 <b>Extra Sites Test Sandbox</b>\n"
        "Kisi site ko tap karo — latest 3 posts ka preview tumhare DM mein aayega.\n"
        "<i>(Polling, /forums, /search, aur sent_posts.json bilkul untouched rahenge.)</i>"
    )
    if update.effective_chat and update.effective_chat.type != ChatType.PRIVATE:
        try:
            await context.bot.send_message(
                chat_id=user.id,
                text=text,
                parse_mode=ParseMode.HTML,
                reply_markup=build_testsite_keyboard(),
                disable_web_page_preview=True,
            )
            await msg.reply_text("📬 Test sandbox picker tumhare DM mein bhej diya.")
        except Forbidden:
            await msg.reply_text("⚠️ Pehle bot ke saath DM start karo (/start), phir /testsite chalao.")
        return

    await msg.reply_text(
        text,
        parse_mode=ParseMode.HTML,
        reply_markup=build_testsite_keyboard(),
        disable_web_page_preview=True,
    )


async def handle_testsite_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle ts:* inline callbacks for /testsite (admin-only, DM delivery)."""
    query = update.callback_query
    if not query:
        return
    user = update.effective_user
    if not user or not is_admin(user.id):
        await query.answer("Admin only.", show_alert=True)
        return

    data = query.data or ""
    if data == "ts:close":
        await query.answer()
        try:
            await query.message.delete()
        except Exception:
            try:
                await query.edit_message_text("🧪 Test sandbox closed.")
            except Exception:
                pass
        return

    if data == "ts:menu":
        await query.answer()
        menu_text = (
            "🧪 <b>Extra Sites Test Sandbox</b>\n"
            "Kisi site ko tap karo — latest 3 posts ka preview + <b>DL #1/#2/#3</b> buttons DM mein aayenge.\n"
            "<i>(Polling, /forums, /search, aur sent_posts.json bilkul untouched rahenge.)</i>"
        )
        try:
            await query.edit_message_text(
                menu_text,
                parse_mode=ParseMode.HTML,
                reply_markup=build_testsite_keyboard(),
                disable_web_page_preview=True,
            )
        except Exception:
            await context.bot.send_message(
                chat_id=user.id,
                text=menu_text,
                parse_mode=ParseMode.HTML,
                reply_markup=build_testsite_keyboard(),
                disable_web_page_preview=True,
            )
        return

    if data == "ts:cancel":
        ev = _ACTIVE_CANCELS.get(user.id)
        if ev and not ev.is_set():
            ev.set()
            await query.answer("Cancelling test download...")
        else:
            await query.answer("No active test download.")
        return

    if data.startswith("ts:dl:"):
        parts = data.split(":")
        if len(parts) != 4:
            await query.answer("Invalid download button.", show_alert=True)
            return
        site_key, idx_raw = parts[2], parts[3]
        if site_key not in TEST_SITES or not idx_raw.isdigit():
            await query.answer("Invalid site/post.", show_alert=True)
            return
        idx = int(idx_raw)
        posts = _LAST_POSTS.get((user.id, site_key)) or []
        if idx < 1 or idx > len(posts):
            await query.answer("Preview expired — tap Refresh first.", show_alert=True)
            return
        if user.id in _ACTIVE_CANCELS:
            await query.answer("Ek test download already chal raha hai — Cancel ya wait karo.", show_alert=True)
            return

        post = posts[idx - 1]
        label = TEST_SITES[site_key]["label"]
        await query.answer(f"Starting test DL #{idx} ({label})...")
        ev = asyncio.Event()
        _ACTIVE_CANCELS[user.id] = ev
        status_msg = None
        try:
            status_msg = await context.bot.send_message(
                chat_id=user.id,
                text=f"<blockquote>🧪 <b>Sandbox Test • {html.escape(label)}</b>\n⏳ Preparing DL #{idx}...</blockquote>",
                parse_mode=ParseMode.HTML,
                reply_markup=_cancel_keyboard(),
                disable_web_page_preview=True,
            )
            res = await download_and_send_test_video(
                context.bot,
                user.id,
                post,
                post_idx=idx,
                status_msg=status_msg,
                cancel_event=ev,
            )
            if res.get("ok"):
                summary = (
                    f"<blockquote>✅ <b>Sandbox Test Passed • {html.escape(label)} (#{idx})</b>\n"
                    f"Host: <code>{html.escape(res['provider'])}</code> • Via: <code>{html.escape(res['via'])}</code>\n"
                    f"Size: <code>{_fmt_bytes(res['size_bytes'])}</code> • Dur: <code>{_fmt_dur(res['duration'])}</code>\n"
                    f"Extract: <code>{res['ext_s']:.1f}s</code> • DL: <code>{res['dl_s']:.1f}s</code> • UP: <code>{res['up_s']:.1f}s</code>"
                )
                if res.get("attempts"):
                    summary += "\n↩️ Failed first: " + ", ".join(
                        f"<code>{html.escape(fp)}</code>" for fp, _ in res["attempts"][:3]
                    )
                summary += "</blockquote>"
            elif res.get("cancelled"):
                summary = f"<blockquote>🛑 <b>Sandbox Test Cancelled • {html.escape(label)} (#{idx})</b></blockquote>"
            else:
                att_lines = [
                    f"• <code>{html.escape(fp)}</code>: <code>{html.escape(fr[:90])}</code>"
                    for fp, fr in (res.get("attempts") or [])[:5]
                ]
                body = "\n".join(att_lines) or f"• <code>{html.escape(str(res.get('error', 'Failed')))}</code>"
                summary = f"<blockquote>❌ <b>Sandbox Test Failed • {html.escape(label)} (#{idx})</b>\n{body}</blockquote>"

            if status_msg is not None:
                try:
                    await status_msg.edit_text(summary, parse_mode=ParseMode.HTML, disable_web_page_preview=True)
                except Exception:
                    pass
        except Forbidden:
            if query.message:
                await query.message.reply_text("⚠️ DM blocked — bot ko DM mein /start karo.")
        finally:
            _ACTIVE_CANCELS.pop(user.id, None)
        return

    if not data.startswith("ts:site:"):
        await query.answer("Unknown action.", show_alert=True)
        return

    site_key = data.split(":", 2)[2]
    if site_key not in TEST_SITES:
        await query.answer("Unknown site.", show_alert=True)
        return

    label = TEST_SITES[site_key]["label"]
    await query.answer(f"Fetching {label}...")
    reply_markup = build_testsite_keyboard()
    try:
        posts = await asyncio.to_thread(fetch_test_site_latest, site_key, 3)
        _LAST_POSTS[(user.id, site_key)] = posts
        card = format_test_preview_html(posts, site_key)
        reply_markup = build_preview_keyboard(site_key, posts)
    except Exception as exc:
        logger.warning("testsite [%s] fetch failed: %s", site_key, exc)
        card = (
            f"🧪 <b>{html.escape(label)}</b> — fetch failed.\n"
            f"<code>{html.escape(str(exc)[:300])}</code>\n\n"
            f"<i>Note: MMSTown / Erome may be blocked on local ISP and work on Colab.</i>"
        )

    try:
        await context.bot.send_message(
            chat_id=user.id,
            text=card,
            parse_mode=ParseMode.HTML,
            reply_markup=reply_markup,
            disable_web_page_preview=True,
        )
    except Forbidden:
        if query.message:
            await query.message.reply_text("⚠️ DM blocked — bot ko DM mein /start karo.")
