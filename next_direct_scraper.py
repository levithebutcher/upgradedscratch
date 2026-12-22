# next_direct_scraper.py
# ---------------------------------------------------------------
# Shared Next.js direct-MP4 adapter for DesiHub & DesiBabe
# (both share the exact same /post/<slug>, /page/N, downloaddirect.xyz template).
#   - Single feed ("Latest Feed") with /page/N pagination (12 posts/page)
#   - Direct MP4 URLs extracted from <video> tags & Next.js JSON payload
#   - Exact upload timestamps from embedded JSON (datePublished / uploadDate / createdAt)
#   - Reuses scraper_common.py transport, thumb validation & payload builder
# ---------------------------------------------------------------

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import json
import logging
import re
import threading
import time
from urllib.parse import parse_qs, urljoin, urlparse, urlunparse

from bs4 import BeautifulSoup

from config import (
    ADMIN_MAX_RANGE_PAGES,
    DEFAULT_PRIORITY,
    DESIBABE_BASE_URL,
    DESIBABE_MIRROR_DOMAINS,
    DESIHUB_BASE_URL,
    DESIHUB_MIRROR_DOMAINS,
    MAX_RANGE_PAGES,
)
import scraper_common as _base
from time_filters import FilterSpec, parse_iso_to_ist

logger = logging.getLogger(__name__)

NEXT_SITES: dict[str, dict] = {
    "desihub": {
        "label": "DesiHub",
        "base_url": DESIHUB_BASE_URL,
        "domains": DESIHUB_MIRROR_DOMAINS,
    },
    "desibabe": {
        "label": "DesiBabe",
        "base_url": DESIBABE_BASE_URL,
        "domains": DESIBABE_MIRROR_DOMAINS,
    },
}

_PAGE_SUFFIX_RE = re.compile(r"/page/\d+/?$", re.I)
_POST_PATH_RE = re.compile(r"^/post/([A-Za-z0-9][A-Za-z0-9._-]*)/?$", re.I)
_VIDEO_DD_RE = re.compile(r"https?://video\.downloaddirect\.xyz/[^\s\"'<>\\)]+", re.I)
_MEDIA_EXT_RE = re.compile(r"https?://[^\s\"'<>\\)]+\.(?:mp4|webm|m3u8)(?:\?[^\s\"'<>\\)]*)?", re.I)
_DATE_JSON_PATTERNS = (
    re.compile(r'"datePublished"\s*:\s*"([^"]+)"'),
    re.compile(r'"uploadDate"\s*:\s*"([^"]+)"'),
    re.compile(r'"publishedAt"\s*:\s*"([^"]+)"'),
    re.compile(r'"createdAt"\s*:\s*"([^"]+)"'),
)

_post_cache_lock = threading.Lock()
_post_details_cache: dict[str, tuple[float, dict]] = {}
_POST_CACHE_TTL = 1800.0
_POST_CACHE_MAX = 400


def detect_next_site_key(url: str) -> str | None:
    """Return 'desihub' or 'desibabe' if URL belongs to a configured Next.js direct site."""
    try:
        parsed = urlparse(str(url or ""))
        if parsed.scheme not in ("http", "https"):
            return None
        host = _base._extract_hostname(url)
        for sk, meta in NEXT_SITES.items():
            if any(_base._is_domain_match(host, d) for d in meta["domains"]):
                return sk
    except Exception:
        pass
    return None


def is_valid_next_url(url: str, site_key: str | None = None) -> bool:
    sk = detect_next_site_key(url)
    return bool(sk and (site_key is None or sk == site_key))


def is_next_post_url(url: str) -> bool:
    if not detect_next_site_key(url):
        return False
    path = (urlparse(url).path or "").strip()
    return bool(_POST_PATH_RE.fullmatch(path))


def _next_cache_key(site_key: str, post_url: str) -> str:
    path = (urlparse(str(post_url or "")).path or "").strip("/").lower()
    if path.startswith("post/"):
        path = path[5:]
    return f"{site_key}:{path}"


def _clean_post_url(url: str) -> str:
    parsed = urlparse(url)
    path = (parsed.path or "").rstrip("/")
    return urlunparse((parsed.scheme or "https", parsed.netloc, path, "", "", ""))


def _build_page_url(site_key: str, page: int = 1) -> str:
    base = NEXT_SITES[site_key]["base_url"].rstrip("/")
    if page <= 1:
        return f"{base}/"
    return f"{base}/page/{page}"


def _unwrap_next_image(src: str, resolved_url: str) -> str:
    raw = (src or "").strip()
    if not raw:
        return ""
    if "/_next/image" in raw and "url=" in raw:
        qs = parse_qs(urlparse(raw).query)
        target = (qs.get("url") or [""])[0]
        if target:
            return target
    return urljoin(resolved_url, raw)


def _fetch_next_soup(url: str, *, max_attempts: int = 3) -> tuple[BeautifulSoup, str, str]:
    last_err: Exception | None = None
    for attempt in range(max_attempts):
        try:
            resp = _base._http_get(url)
            if resp is None:
                raise RuntimeError(f"Empty response: {url}")
            if resp.status_code >= 400:
                err = RuntimeError(f"HTTP {resp.status_code}: {url}")
                err.status_code = resp.status_code  # type: ignore[attr-defined]
                raise err
            raw_html = resp.text or ""
            return BeautifulSoup(raw_html, _base._BS_PARSER), str(resp.url), raw_html
        except RuntimeError as e:
            status = getattr(e, "status_code", 0)
            if status and status != 429 and status < 500:
                raise
            last_err = e
            if attempt + 1 < max_attempts:
                time.sleep(0.8 * (attempt + 1))
                continue
        except Exception as e:
            last_err = e
            if attempt + 1 < max_attempts:
                time.sleep(0.8 * (attempt + 1))
                continue
    raise last_err or RuntimeError(f"Connection failed: {url}")


def _extract_listing_items(soup: BeautifulSoup, resolved_url: str, site_key: str) -> list[dict]:
    label = NEXT_SITES[site_key]["label"]
    items: list[dict] = []
    seen: set[str] = set()
    root = soup.find("main") or soup
    for a in root.select('a[href*="/post/"]'):
        full_url = urljoin(resolved_url, (a.get("href") or "").strip()).split("?")[0].split("#")[0]
        if not is_valid_next_url(full_url, site_key) or not is_next_post_url(full_url):
            continue
        clean_url = _clean_post_url(full_url)
        ckey = _next_cache_key(site_key, clean_url)
        if ckey in seen:
            continue
        seen.add(ckey)

        title = " ".join((a.get("title") or a.get_text(" ", strip=True) or "").split())
        if not title:
            img = a.select_one("img")
            if img and img.get("alt"):
                title = " ".join(str(img["alt"]).split())
        img = a.select_one("img")
        card_thumb = _unwrap_next_image(img.get("src") or img.get("data-src") or "", resolved_url) if img else ""

        item: dict = {
            "title": title or "Untitled Post",
            "url": clean_url,
            "dt_ist": None,
            "is_pinned": False,
            "forum_name": label,
        }
        if card_thumb and card_thumb.startswith(("http://", "https://")):
            item["card_thumb"] = card_thumb
        items.append(item)
    return items


def _extract_ld_json_date(soup: BeautifulSoup | None) -> datetime | None:
    if soup is None:
        return None
    preferred_types = {"VideoObject", "Article", "BlogPosting", "NewsArticle", "WebPage"}

    def _walk(obj):
        if isinstance(obj, dict):
            yield obj
            graph = obj.get("@graph")
            if isinstance(graph, list):
                for item in graph:
                    yield from _walk(item)
        elif isinstance(obj, list):
            for item in obj:
                yield from _walk(item)

    fallback_dt: datetime | None = None
    for script in soup.select('script[type="application/ld+json"]'):
        raw_json = script.string or script.get_text() or ""
        if not raw_json.strip():
            continue
        try:
            data = json.loads(raw_json)
        except Exception:
            continue
        for node in _walk(data):
            raw_type = node.get("@type")
            types = set(raw_type) if isinstance(raw_type, list) else ({raw_type} if isinstance(raw_type, str) else set())
            for key in ("uploadDate", "datePublished"):
                val = node.get(key)
                if not val or not isinstance(val, str):
                    continue
                dt = parse_iso_to_ist(val)
                if dt is None:
                    continue
                if types & preferred_types:
                    return dt
                if fallback_dt is None:
                    fallback_dt = dt
    return fallback_dt


def _extract_published_ist(raw_html: str, soup: BeautifulSoup | None = None) -> datetime | None:
    dt = _extract_ld_json_date(soup)
    if dt is not None:
        return dt
    unesc = (raw_html or "").replace('\\"', '"').replace("\\/", "/")
    for pat in _DATE_JSON_PATTERNS:
        for m in pat.finditer(unesc):
            dt = parse_iso_to_ist(m.group(1))
            if dt is not None:
                return dt
    return None


def _attach_dates(site_key: str, items: list[dict], *, concurrency: int = 3) -> None:
    targets = [it for it in items if it.get("dt_ist") is None]
    if not targets:
        return
    workers = max(1, min(concurrency, len(targets)))

    def _one(it: dict) -> tuple[dict, datetime | None]:
        det = get_next_post_details(site_key, it["url"])
        return it, det.get("dt_ist")

    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(_one, it) for it in targets]
        for fut in as_completed(futs):
            try:
                it, dt = fut.result()
                it["dt_ist"] = dt
            except Exception as e:
                logger.debug(f"{site_key} date fetch failed: {e}")


def get_next_usable_forums(site_key: str, force_refresh: bool = False) -> list[dict]:
    meta = NEXT_SITES[site_key]
    return [{
        "id": "feed",
        "title": f"{meta['label']} Latest",
        "url": f"{meta['base_url'].rstrip('/')}/",
        "stats": "",
    }]


def get_next_post_details(
    site_key: str,
    post_url: str,
    priority: list | None = None,
    forum_name: str | None = None,
    dt_ist=None,
    force_refresh: bool = False,
) -> dict:
    """Fetch and parse a DesiHub/DesiBabe post page (direct MP4 + og:image + JSON upload date)."""
    if priority is None:
        priority = DEFAULT_PRIORITY
    meta = NEXT_SITES[site_key]

    cache_key = _next_cache_key(site_key, post_url)
    now = time.monotonic()
    if not force_refresh:
        with _post_cache_lock:
            entry = _post_details_cache.get(cache_key)
            if entry is not None:
                ts, cached_base = entry
                if (now - ts) < _POST_CACHE_TTL:
                    return _base._build_post_details_payload(cached_base, priority, forum_name, dt_ist)
                _post_details_cache.pop(cache_key, None)

    soup, resolved_url, raw_html = _fetch_next_soup(post_url)

    h1 = soup.select_one("h1")
    title = " ".join(h1.get_text(" ", strip=True).split()) if h1 else ""
    if not title:
        title = _base._extract_title(soup)
    title = re.sub(r"\s*[-|]\s*(?:DesiHub|DesiBabe)[a-z0-9.]*\s*$", "", title, flags=re.I).strip() or title or "Untitled Post"

    final_dt = _extract_published_ist(raw_html, soup)
    if final_dt is None:
        logger.debug(f"{site_key} missing publish date on {resolved_url}")

    thumb_cands: list[str] = []
    og = soup.select_one('meta[property="og:image"]')
    if og and og.get("content"):
        u = urljoin(resolved_url, str(og["content"]).strip())
        if u.startswith(("http://", "https://")) and _base._is_valid_thumb_url(u):
            thumb_cands.append(u)

    # Extract direct video URLs cleanly (HTML5 <video> + downloaddirect.xyz JSON payload)
    vids: list[str] = []
    seen_vids: set[str] = set()

    def _add_vid(raw_u: str) -> None:
        u = (raw_u or "").strip().rstrip(".,;)")
        if not u.startswith(("http://", "https://")):
            return
        if u not in seen_vids:
            seen_vids.add(u)
            vids.append(u)

    for tag in soup.select("video source[src], video[src]"):
        _add_vid(urljoin(resolved_url, str(tag["src"])))
    unesc = raw_html.replace("\\/", "/").replace("\\u0026", "&")
    for m in _VIDEO_DD_RE.finditer(unesc):
        _add_vid(m.group(0))
    if not vids:
        for m in _MEDIA_EXT_RE.finditer(unesc):
            _add_vid(m.group(0))

    grouped = {"direct_mp4": vids} if vids else {}
    base_payload = {
        "title": title,
        "forum_name": meta["label"],
        "dt_ist": final_dt,
        "thumbnail": thumb_cands[0] if thumb_cands else None,
        "thumbnail_candidates": list(thumb_cands),
        "post_url": resolved_url,
        "all_grouped": _base._copy_grouped_links(grouped),
        "video_sections": [],
        "comment_all_grouped": {},
        "related_topics": [],
    }
    now = time.monotonic()
    with _post_cache_lock:
        expired = [k for k, (ts, _) in _post_details_cache.items() if (now - ts) >= _POST_CACHE_TTL]
        for k in expired:
            _post_details_cache.pop(k, None)
        while len(_post_details_cache) >= _POST_CACHE_MAX:
            oldest_key = min(_post_details_cache, key=lambda k: _post_details_cache[k][0])
            _post_details_cache.pop(oldest_key, None)
        _post_details_cache[cache_key] = (now, base_payload)

    return _base._build_post_details_payload(base_payload, priority, forum_name, dt_ist)


def get_next_filtered_forum_posts(
    site_key: str,
    forum_url: str,
    filter_spec: FilterSpec,
    *,
    on_progress=None,
    cancel_check=None,
) -> dict:
    """Paginated filtered scan over the single Next.js feed (/page/N)."""
    matched: list[dict] = []
    seen: set[str] = set()
    pages_fetched = 0
    truncated = False
    cancelled = False
    consecutive_older = 0
    max_pages = min(max(1, filter_spec.max_pages), max(MAX_RANGE_PAGES, ADMIN_MAX_RANGE_PAGES))
    need_dates = filter_spec.kind not in ("latest_n", "search")

    for page in range(1, max_pages + 1):
        if cancel_check and cancel_check():
            cancelled = True
            break
        if on_progress:
            try:
                on_progress(page, len(matched), max_pages)
            except Exception:
                pass

        try:
            soup, resolved_url, _ = _fetch_next_soup(_build_page_url(site_key, page))
        except RuntimeError as e:
            if getattr(e, "status_code", 0) == 404:
                break
            raise
        pages_fetched += 1
        raw_items = _extract_listing_items(soup, resolved_url, site_key)
        if not raw_items:
            break

        page_new: list[dict] = []
        for it in raw_items:
            ckey = _next_cache_key(site_key, it["url"])
            if ckey in seen:
                continue
            seen.add(ckey)
            page_new.append(it)
        if not page_new:
            break

        if filter_spec.kind == "latest_n":
            for it in page_new:
                matched.append(it)
                if filter_spec.limit and len(matched) >= filter_spec.limit:
                    return {"posts": matched, "pages_scanned": pages_fetched, "truncated": False, "cancelled": False}
        elif filter_spec.kind == "search":
            for it in page_new:
                if filter_spec.matches(None, title=it.get("title")):
                    matched.append(it)
                    if filter_spec.limit and len(matched) >= filter_spec.limit:
                        return {"posts": matched, "pages_scanned": pages_fetched, "truncated": True, "cancelled": False}
        elif need_dates:
            _attach_dates(site_key, page_new, concurrency=3)
            hit_stop = False
            for it in page_new:
                if cancel_check and cancel_check():
                    cancelled = True
                    hit_stop = True
                    break
                dt_val = it.get("dt_ist")
                if filter_spec.matches(dt_val, title=it.get("title")):
                    matched.append(it)
                    consecutive_older = 0
                    if filter_spec.limit and len(matched) >= filter_spec.limit:
                        truncated = True
                        hit_stop = True
                        break
                elif (
                    filter_spec.start_dt is not None
                    and dt_val is not None
                    and dt_val < filter_spec.start_dt
                ):
                    consecutive_older += 1
                    if consecutive_older >= 5:
                        hit_stop = True
                        break
            if hit_stop:
                break

        if page == max_pages:
            truncated = True

    return {"posts": matched, "pages_scanned": pages_fetched, "truncated": truncated, "cancelled": cancelled}


def get_next_site_recent_posts(
    site_key: str,
    *,
    limit: int = 12,
    per_forum_limit: int = 12,
) -> list[dict]:
    """Fetch page-1 feed in a single HTTP request (12 newest direct-MP4 posts)."""
    soup, resolved_url, _ = _fetch_next_soup(_build_page_url(site_key, 1))
    items = _extract_listing_items(soup, resolved_url, site_key)
    cap = limit if limit and limit > 0 else len(items)
    if per_forum_limit and per_forum_limit > 0:
        cap = min(cap, per_forum_limit) if limit and limit > 0 else per_forum_limit
    return items[:cap]


def get_next_site_filtered_posts(
    site_key: str,
    filter_spec: FilterSpec,
    *,
    max_pages_per_forum: int = 3,
) -> dict:
    scoped = FilterSpec(
        kind=filter_spec.kind,
        label=filter_spec.label,
        start_dt=filter_spec.start_dt,
        end_dt=filter_spec.end_dt,
        query=filter_spec.query,
        limit=0,
        max_pages=min(max(1, filter_spec.max_pages), max_pages_per_forum),
    )
    res = get_next_filtered_forum_posts(site_key, _build_page_url(site_key, 1), scoped)
    posts = res.get("posts") or []
    min_dt = datetime.min.replace(tzinfo=timezone.utc)
    posts.sort(key=lambda p: p.get("dt_ist") or min_dt, reverse=True)
    return {"posts": posts, "forums_scanned": 1, "errors": 0}
