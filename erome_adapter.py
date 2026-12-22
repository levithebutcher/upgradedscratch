# erome_adapter.py
# ---------------------------------------------------------------
# Lightweight paste-link-only adapter for Erome albums (erome.com/a/<id>).
#   - NO polling, NO /forums, NO /watch, NO sent_posts.json tracking.
#   - Supports both Mode 1 (poster card + MP4 links) & Mode 2 (direct upload).
# ---------------------------------------------------------------

import logging
import re
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup

from config import DEFAULT_PRIORITY
import scraper_common as _base

logger = logging.getLogger(__name__)

_EROME_ALBUM_RE = re.compile(r"^/a/[A-Za-z0-9_-]+/?$")
_EROME_USERNAME_RE = re.compile(r"^[A-Za-z0-9._-]{2,64}$")
_EROME_RESERVED_ROOTS = {
    "a", "i", "explore", "search", "login", "register", "signup", "logout",
    "password", "dmca", "terms", "privacy", "faq", "contact", "about",
    "upload", "settings", "notifications", "messages", "user", "users",
    "video", "videos", "photo", "photos", "api", "assets", "css", "js",
    "img", "images", "favicon.ico", "robots.txt", "sitemap.xml",
}


def is_erome_url(url: str) -> bool:
    try:
        host = (urlparse(str(url or "")).hostname or "").lower().rstrip(".")
        return host == "erome.com" or host.endswith(".erome.com")
    except Exception:
        return False


def is_erome_album_url(url: str) -> bool:
    if not is_erome_url(url):
        return False
    try:
        path = (urlparse(str(url or "")).path or "").strip()
        return bool(_EROME_ALBUM_RE.fullmatch(path))
    except Exception:
        return False


def extract_erome_album_id(url: str) -> str:
    try:
        path = (urlparse(str(url or "")).path or "").strip("/")
        parts = path.split("/")
        if len(parts) == 2 and parts[0] == "a":
            return parts[1]
    except Exception:
        pass
    return ""


def extract_erome_username(url: str) -> str:
    if not is_erome_url(url) or is_erome_album_url(url):
        return ""
    try:
        path = (urlparse(str(url or "")).path or "").strip("/")
        if not path or "/" in path:
            return ""
        if path.lower() in _EROME_RESERVED_ROOTS:
            return ""
        if _EROME_USERNAME_RE.fullmatch(path):
            return path
    except Exception:
        pass
    return ""


def is_erome_profile_url(url: str) -> bool:
    return bool(extract_erome_username(url))


def get_erome_profile_albums(
    profile_url: str,
    max_pages: int = 4,
    limit: int | None = None,
) -> dict:
    """Fetch an Erome user profile and return latest-first album entries."""
    username = extract_erome_username(profile_url)
    if not username:
        raise ValueError(f"Not a valid Erome profile URL: {profile_url}")

    canonical_profile = f"https://www.erome.com/{username}"
    current_url: str | None = canonical_profile
    seen_ids: set[str] = set()
    albums: list[dict] = []
    has_more = False

    for page_idx in range(1, max(1, int(max_pages)) + 1):
        if not current_url:
            break
        resp = _base._http_get(
            current_url,
            headers={"Referer": "https://www.erome.com/"},
        )
        if resp is None or resp.status_code >= 400:
            code = getattr(resp, "status_code", 0)
            if page_idx == 1:
                raise RuntimeError(f"Erome profile HTTP {code}: {current_url}")
            break

        final_url = str(resp.url)
        soup = BeautifulSoup(resp.text or "", _base._BS_PARSER)

        cards = soup.select(".album") or soup.select("a.album-link")
        if not cards:
            cards = soup.select('a[href*="/a/"]')

        page_added = 0
        for card in cards:
            link_el = (
                card
                if card.name == "a"
                else (
                    card.select_one("a.album-link")
                    or card.select_one('a[href*="/a/"]')
                    or card.find("a", href=True)
                )
            )
            if not link_el or not link_el.get("href"):
                continue
            abs_url = urljoin(final_url, str(link_el["href"]).strip())
            if not is_erome_album_url(abs_url):
                continue
            aid = extract_erome_album_id(abs_url)
            if not aid or aid in seen_ids:
                continue
            seen_ids.add(aid)

            title_el = (
                card.select_one(".album-title")
                if card.name != "a"
                else None
            )
            raw_title = (
                title_el.get_text(" ", strip=True)
                if title_el
                else (link_el.get("title") or link_el.get_text(" ", strip=True) or aid)
            )
            clean_title = " ".join(str(raw_title).split())[:120] or aid
            albums.append({
                "id": aid,
                "url": f"https://www.erome.com/a/{aid}",
                "title": clean_title,
            })
            page_added += 1
            if limit and len(albums) >= limit:
                has_more = True
                break

        if limit and len(albums) >= limit:
            break

        next_el = (
            soup.select_one("ul.pagination li.active + li a[href]")
            or soup.select_one('a[rel="next"][href]')
        )
        if next_el and next_el.get("href"):
            next_href = urljoin(final_url, str(next_el["href"]).strip())
            if next_href != current_url and page_added > 0:
                current_url = next_href
                has_more = True
                continue
        current_url = None
        has_more = False

    return {
        "username": username,
        "profile_url": canonical_profile,
        "albums": albums,
        "has_more": has_more,
    }


def get_erome_post_details(url: str, priority: list | None = None) -> dict:
    """Fetch an Erome album page and return a post_details payload for Mode 1 & Mode 2."""
    if priority is None:
        priority = DEFAULT_PRIORITY
    resp = _base._http_get(
        url,
        headers={"Referer": "https://www.erome.com/"},
    )
    if resp is None or resp.status_code >= 400:
        code = getattr(resp, "status_code", 0)
        raise RuntimeError(f"Erome HTTP {code}: {url}")

    final_url = str(resp.url)
    soup = BeautifulSoup(resp.text or "", _base._BS_PARSER)

    h1 = soup.select_one("h1.album-title-page") or soup.select_one("h1")
    title = " ".join(h1.get_text(" ", strip=True).split()) if h1 else _base._extract_title(soup)
    title = re.sub(r"\s*[-|]\s*EroMe\s*$", "", title or "", flags=re.I).strip() or "Erome Album"

    thumb_cands: list[str] = []
    og = soup.select_one('meta[property="og:image"]')
    if og and og.get("content"):
        u = urljoin(final_url, str(og["content"]).strip())
        if u.startswith(("http://", "https://")) and _base._is_valid_thumb_url(u):
            thumb_cands.append(u)

    videos: list[str] = []
    photos: list[str] = []
    seen_v: set[str] = set()
    seen_p: set[str] = set()
    for group in soup.select(".media-group"):
        player = group.select_one("video.player") or group.select_one("video")
        if not player:
            # Photo group (or image inside .media-group without video)
            for img in group.select("img.img-front, .img[data-src], img[data-src], img[src]"):
                cand_p = (img.get("data-src") or img.get("src") or "").strip()
                if not cand_p or cand_p.startswith("data:"):
                    continue
                pu = urljoin(final_url, cand_p)
                if not pu.startswith(("http://", "https://")):
                    continue
                if any(skip in pu.lower() for skip in ("/assets/", "avatar", "favicon", "logo")):
                    continue
                if pu not in seen_p:
                    seen_p.add(pu)
                    photos.append(pu)
                if len(thumb_cands) < 3 and _base._is_valid_thumb_url(pu) and pu not in thumb_cands:
                    thumb_cands.append(pu)
            continue

        if not thumb_cands:
            img = group.select_one(".img[data-src], img[data-src], img[src]")
            if img:
                cand_t = (img.get("data-src") or img.get("src") or "").strip()
                if cand_t and not cand_t.startswith("data:"):
                    tu = urljoin(final_url, cand_t)
                    if tu.startswith(("http://", "https://")) and _base._is_valid_thumb_url(tu):
                        thumb_cands.append(tu)
        sources = [
            tag for tag in player.select("source[src]")
            if ".mp4" in (tag.get("src") or "").lower()
        ]
        chosen = ""
        if sources:
            best = max(
                sources,
                key=lambda tag: int(tag["res"]) if str(tag.get("res", "")).isdigit() else 0,
            )
            chosen = urljoin(final_url, str(best["src"]).strip())
        elif player.get("src") and ".mp4" in str(player["src"]).lower():
            chosen = urljoin(final_url, str(player["src"]).strip())
        if chosen.startswith(("http://", "https://")) and chosen not in seen_v:
            seen_v.add(chosen)
            videos.append(chosen)

    grouped = {"erome": videos} if videos else {}
    eff_prio = list(priority or [])
    if "erome" not in eff_prio:
        eff_prio.append("erome")
    base_payload = {
        "title": title[:140],
        "forum_name": "Erome",
        "dt_ist": None,
        "thumbnail": thumb_cands[0] if thumb_cands else None,
        "thumbnail_candidates": thumb_cands[:3],
        "post_url": final_url,
        "all_grouped": _base._copy_grouped_links(grouped),
        "video_sections": [],
        "comment_all_grouped": {},
        "related_topics": [],
    }
    payload = _base._build_post_details_payload(base_payload, eff_prio, "Erome", None)
    payload["photos"] = photos
    return payload
