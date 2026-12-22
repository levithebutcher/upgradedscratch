# watchlist_adapters.py
# ---------------------------------------------------------------
# Lightweight unified model/creator watchlist adapter for:
#   - hornysapiens (https://hornysapiens.com)  [KVS]
#   - viralxxxporn (https://viralxxxporn.com)  [KVS]
#   - xvideo       (https://x-video.tube)      [KVS]
#   - leakedzone   (https://leakedzone.com)    [Model/Leak]
#   - ripcams      (https://ripcams.com)       [Model/Cam]
#   - thotchicks   (https://thotchicks.com)    [Model/Actor]
#
# Supports:
#   - Model search & model profile video feed
#   - Whole-site keyword video search (manual jobs)
#   - Single-video URL detection & metadata extraction
# ---------------------------------------------------------------

import logging
import re
from urllib.parse import quote_plus, urljoin, urlparse

from bs4 import BeautifulSoup

import scraper_common as _base

logger = logging.getLogger(__name__)

WATCHLIST_SITES: dict[str, dict] = {
    "hornysapiens": {
        "label": "HornySapiens",
        "emoji": "🔥",
        "base": "https://hornysapiens.com",
        "domains": ("hornysapiens.com",),
        "model_search": "/models/?query={q}",
        "video_search": "/search/{q_dash}/",
        "model_path_re": re.compile(r"^/models?/([a-z0-9][a-z0-9._-]*)/?$", re.I),
        "video_path_re": re.compile(r"^/videos?/\d+", re.I),
    },
    "viralxxxporn": {
        "label": "ViralXXXPorn",
        "emoji": "🔞",
        "base": "https://viralxxxporn.com",
        "domains": ("viralxxxporn.com",),
        "model_search": "/models/?query={q}",
        "video_search": "/search/{q_dash}/",
        "model_path_re": re.compile(r"^/models?/([a-z0-9][a-z0-9._-]*)/?$", re.I),
        "video_path_re": re.compile(r"^/videos?/\d+", re.I),
    },
    "xvideo": {
        "label": "X-Video.tube",
        "emoji": "🎬",
        "base": "https://x-video.tube",
        "domains": ("x-video.tube",),
        "model_search": "/models/?query={q}",
        "video_search": "/search/{q_dash}/",
        "model_path_re": re.compile(r"^/models?/([a-z0-9][a-z0-9._-]*)/?$", re.I),
        "video_path_re": re.compile(r"^/videos?/\d+", re.I),
    },
    "leakedzone": {
        "label": "LeakedZone",
        "emoji": "💧",
        "base": "https://leakedzone.com",
        "domains": ("leakedzone.com",),
        "model_search": "/search?q={q}",
        "video_search": "/search?q={q}",
        "model_path_re": re.compile(r"^/([a-z0-9][a-z0-9._-]{2,})/?$", re.I),
        "video_path_re": re.compile(r"^/[a-z0-9][a-z0-9._-]+/video/\d+", re.I),
    },
    "ripcams": {
        "label": "RipCams",
        "emoji": "📹",
        "base": "https://ripcams.com",
        "domains": ("ripcams.com",),
        "model_search": "/search?q={q}",
        "video_search": "/search?q={q}",
        "model_path_re": re.compile(r"^/model/([a-z0-9][a-z0-9._-]*)/?$", re.I),
        "video_path_re": re.compile(r"^/(?:video|recordings?)/[a-z0-9][a-z0-9._-]*", re.I),
    },
    "thotchicks": {
        "label": "ThotChicks",
        "emoji": "🎀",
        "base": "https://thotchicks.com",
        "domains": ("thotchicks.com",),
        "model_search": "/actors/?q={q}",
        "video_search": "/search/?q={q}",
        "model_path_re": re.compile(r"^/(?:actors?|models?)/([a-z0-9][a-z0-9._-]*)/?$", re.I),
        "video_path_re": re.compile(r"^/(?:videos?|watch)/[a-z0-9][a-z0-9._-]*", re.I),
    },
}

WATCHLIST_SITE_ORDER = (
    "hornysapiens",
    "viralxxxporn",
    "xvideo",
    "leakedzone",
    "ripcams",
    "thotchicks",
)

_SKIP_SLUGS = {
    "login", "signup", "register", "search", "models", "model", "actors",
    "videos", "video", "tags", "categories", "category", "contact", "dmca",
    "privacy", "terms", "about", "feed", "page", "latest", "top", "popular",
}


def detect_watchlist_site_key(url: str) -> str | None:
    try:
        host = _base._extract_hostname(str(url or ""))
        for sk, meta in WATCHLIST_SITES.items():
            if any(_base._is_domain_match(host, d) for d in meta["domains"]):
                return sk
    except Exception:
        pass
    return None


def is_watchlist_video_url(site_key: str, url: str) -> bool:
    meta = WATCHLIST_SITES.get(site_key)
    if not meta or detect_watchlist_site_key(url) != site_key:
        return False
    return bool(meta["video_path_re"].search(urlparse(url).path or ""))


def is_watchlist_model_url(site_key: str, url: str) -> bool:
    meta = WATCHLIST_SITES.get(site_key)
    if not meta or detect_watchlist_site_key(url) != site_key:
        return False
    path = urlparse(url).path or ""
    m = meta["model_path_re"].fullmatch(path)
    return bool(m and m.group(1).lower() not in _SKIP_SLUGS)


def _fetch_soup(url: str) -> tuple[BeautifulSoup, str]:
    resp = _base._http_get(url)
    if resp is None or resp.status_code >= 400:
        code = getattr(resp, "status_code", 0)
        raise RuntimeError(f"HTTP {code}: {url}")
    return BeautifulSoup(resp.text or "", _base._BS_PARSER), str(resp.url)


def _clean_slug_label(slug: str) -> str:
    return " ".join(re.sub(r"[-_.]+", " ", (slug or "").strip()).split()).title()


def _extract_video_cards(soup: BeautifulSoup, resolved: str, site_key: str, limit: int = 10) -> list[dict]:
    meta = WATCHLIST_SITES[site_key]
    items: list[dict] = []
    seen: set[str] = set()
    root = soup.find("main") or soup
    for a in root.select("a[href]"):
        full = urljoin(resolved, (a.get("href") or "").strip()).split("#")[0]
        if detect_watchlist_site_key(full) != site_key:
            continue
        path = urlparse(full).path or ""
        if not meta["video_path_re"].search(path):
            continue
        canon = full.split("?")[0].rstrip("/").lower()
        if canon in seen:
            continue
        seen.add(canon)

        title = " ".join((a.get("title") or a.get_text(" ", strip=True) or "").split())
        img = a.select_one("img")
        if not title and img and img.get("alt"):
            title = " ".join(str(img["alt"]).split())
        if not title:
            title = _clean_slug_label(path.rstrip("/").split("/")[-1])
        thumb = ""
        if img:
            src = (img.get("data-src") or img.get("data-original") or img.get("src") or "").strip()
            if src and not src.startswith("data:"):
                thumb = urljoin(resolved, src)
        items.append({
            "title": title[:120] or "Video",
            "url": full.split("?")[0],
            "card_thumb": thumb if thumb.startswith(("http://", "https://")) else "",
            "forum_name": meta["label"],
        })
        if len(items) >= limit:
            break
    return items


def search_watchlist_models(site_key: str, query: str, limit: int = 8) -> list[dict]:
    """Search for model/creator profiles on a watchlist site."""
    meta = WATCHLIST_SITES.get(site_key)
    if not meta:
        return []
    q = " ".join((query or "").split())
    if not q:
        return []
    results: list[dict] = []
    seen: set[str] = set()
    search_url = meta["base"] + meta["model_search"].format(q=quote_plus(q))
    try:
        soup, resolved = _fetch_soup(search_url)
        q_tokens = [t for t in re.split(r"[^a-z0-9]+", q.lower()) if t]
        for a in soup.select("a[href]"):
            full = urljoin(resolved, (a.get("href") or "").strip()).split("?")[0].split("#")[0]
            if detect_watchlist_site_key(full) != site_key:
                continue
            path = urlparse(full).path or ""
            m = meta["model_path_re"].fullmatch(path)
            if not m:
                continue
            slug = m.group(1).lower()
            if slug in _SKIP_SLUGS or slug in seen:
                continue
            txt = " ".join((a.get("title") or a.get_text(" ", strip=True) or "").split())
            hay = f"{slug} {txt.lower()}"
            if q_tokens and not any(t in hay for t in q_tokens):
                continue
            seen.add(slug)
            results.append({
                "site_key": site_key,
                "label": (txt or _clean_slug_label(slug))[:50],
                "url": full,
            })
            if len(results) >= limit:
                break
    except Exception as e:
        logger.debug(f"Watchlist model search failed on {site_key}: {e}")
    return results


def search_watchlist_videos(site_key: str, query: str, limit: int = 10) -> list[dict]:
    """Whole-site keyword video search on a watchlist site (manual jobs)."""
    meta = WATCHLIST_SITES.get(site_key)
    if not meta:
        return []
    q = " ".join((query or "").split())
    if not q:
        return []
    q_dash = re.sub(r"[^a-z0-9]+", "-", q.lower()).strip("-") or quote_plus(q)
    url = meta["base"] + meta["video_search"].format(q=quote_plus(q), q_dash=q_dash)
    soup, resolved = _fetch_soup(url)
    return _extract_video_cards(soup, resolved, site_key, limit=limit)


def get_watchlist_model_posts(site_key: str, model_url: str, limit: int = 10) -> list[dict]:
    """Fetch recent video post links from a followed model/creator profile URL."""
    if site_key not in WATCHLIST_SITES:
        return []
    soup, resolved = _fetch_soup(model_url)
    return _extract_video_cards(soup, resolved, site_key, limit=limit)


def get_watchlist_video_info(url: str) -> dict:
    """Fetch basic metadata (title, thumbnail, site_label) for a single watchlist video URL."""
    sk = detect_watchlist_site_key(url) or ""
    meta = WATCHLIST_SITES.get(sk, {})
    soup, resolved = _fetch_soup(url)
    h1 = soup.select_one("h1")
    title = " ".join(h1.get_text(" ", strip=True).split()) if h1 else _base._extract_title(soup)
    og = soup.select_one('meta[property="og:image"]')
    thumb = urljoin(resolved, str(og["content"]).strip()) if og and og.get("content") else ""
    return {
        "site_key": sk,
        "site_label": meta.get("label", sk),
        "title": (title or "Video")[:140],
        "url": resolved,
        "thumb": thumb if thumb.startswith(("http://", "https://")) else "",
    }
