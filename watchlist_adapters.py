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
# Reuses scraper_common._http_get for Cloudflare-safe transport.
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
        "base": "https://hornysapiens.com",
        "domains": ("hornysapiens.com",),
        "model_search": "/models/?query={q}",
        "model_path_re": re.compile(r"^/models?/([a-z0-9][a-z0-9._-]*)/?$", re.I),
        "video_path_re": re.compile(r"^/videos?/\d+", re.I),
    },
    "viralxxxporn": {
        "label": "ViralXXXPorn",
        "base": "https://viralxxxporn.com",
        "domains": ("viralxxxporn.com",),
        "model_search": "/models/?query={q}",
        "model_path_re": re.compile(r"^/models?/([a-z0-9][a-z0-9._-]*)/?$", re.I),
        "video_path_re": re.compile(r"^/videos?/\d+", re.I),
    },
    "xvideo": {
        "label": "X-Video.tube",
        "base": "https://x-video.tube",
        "domains": ("x-video.tube",),
        "model_search": "/models/?query={q}",
        "model_path_re": re.compile(r"^/models?/([a-z0-9][a-z0-9._-]*)/?$", re.I),
        "video_path_re": re.compile(r"^/videos?/\d+", re.I),
    },
    "leakedzone": {
        "label": "LeakedZone",
        "base": "https://leakedzone.com",
        "domains": ("leakedzone.com",),
        "model_search": "/search?q={q}",
        "model_path_re": re.compile(r"^/([a-z0-9][a-z0-9._-]{2,})/?$", re.I),
        "video_path_re": re.compile(r"^/[a-z0-9][a-z0-9._-]+/video/\d+", re.I),
    },
    "ripcams": {
        "label": "RipCams",
        "base": "https://ripcams.com",
        "domains": ("ripcams.com",),
        "model_search": "/search?q={q}",
        "model_path_re": re.compile(r"^/model/([a-z0-9][a-z0-9._-]*)/?$", re.I),
        "video_path_re": re.compile(r"^/(?:video|recordings?)/[a-z0-9][a-z0-9._-]*", re.I),
    },
    "thotchicks": {
        "label": "ThotChicks",
        "base": "https://thotchicks.com",
        "domains": ("thotchicks.com",),
        "model_search": "/actors/?q={q}",
        "model_path_re": re.compile(r"^/(?:actors?|models?)/([a-z0-9][a-z0-9._-]*)/?$", re.I),
        "video_path_re": re.compile(r"^/(?:videos?|watch)/[a-z0-9][a-z0-9._-]*", re.I),
    },
}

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


def _fetch_soup(url: str) -> tuple[BeautifulSoup, str]:
    resp = _base._http_get(url)
    if resp is None or resp.status_code >= 400:
        code = getattr(resp, "status_code", 0)
        raise RuntimeError(f"HTTP {code}: {url}")
    return BeautifulSoup(resp.text or "", _base._BS_PARSER), str(resp.url)


def _clean_slug_label(slug: str) -> str:
    return " ".join(re.sub(r"[-_.]+", " ", (slug or "").strip()).split()).title()


def search_watchlist_models(site_key: str, query: str, limit: int = 8) -> list[dict]:
    """Search for model/creator profiles on a watchlist site (with slug fallback)."""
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


def get_watchlist_model_posts(site_key: str, model_url: str, limit: int = 10) -> list[dict]:
    """Fetch recent video post links from a followed model/creator profile URL."""
    meta = WATCHLIST_SITES.get(site_key)
    if not meta:
        return []
    soup, resolved = _fetch_soup(model_url)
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
            "title": title[:120] or "New Video",
            "url": full.split("?")[0],
            "card_thumb": thumb if thumb.startswith(("http://", "https://")) else "",
            "forum_name": meta["label"],
        })
        if len(items) >= limit:
            break
    return items
