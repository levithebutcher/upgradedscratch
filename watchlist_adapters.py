# watchlist_adapters.py
# ---------------------------------------------------------------
# Unified model/creator watchlist adapter for:
#   - hornysapiens (https://hornysapiens.com)  [KVS]
#   - viralxxxporn (https://viralxxxporn.com)  [KVS]
#   - xvideo       (https://x-video.tube)      [KVS]
#   - leakedzone   (https://leakedzone.com)    [Model/Leak]
#   - ripcams      (https://ripcams.com)       [Model/Cam]
#   - thotchicks   (https://thotchicks.com)    [WP/Actor]
#   - livecamrips  (https://livecamrips.to)    [Model/Cam]
#
# Supports:
#   - Real model search (with direct slug probes for KVS/WP/LZ)
#   - Whole-site keyword video search (manual jobs)
#   - Full post_details extraction for Mode 1 & Mode 2 delivery
# ---------------------------------------------------------------

from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
import re
from urllib.parse import quote_plus, urljoin, urlparse

from bs4 import BeautifulSoup

from config import DEFAULT_PRIORITY
import scraper_common as _base
from time_filters import parse_iso_to_ist

logger = logging.getLogger(__name__)

WATCHLIST_SITES: dict[str, dict] = {
    "hornysapiens": {
        "label": "HornySapiens",
        "emoji": "🔥",
        "base": "https://hornysapiens.com",
        "domains": ("hornysapiens.com",),
        "kind": "kvs",
        "model_search": "/models/?query={q}",
        "model_direct_paths": ("/models/{slug}/", "/models/{compact}/"),
        "video_search": "/search/{q_dash}/",
        "model_path_re": re.compile(r"^/models?/([a-z0-9][a-z0-9._-]*)/?$", re.I),
        "video_path_re": re.compile(r"^/videos?/\d+", re.I),
    },
    "viralxxxporn": {
        "label": "ViralXXXPorn",
        "emoji": "🔞",
        "base": "https://viralxxxporn.com",
        "domains": ("viralxxxporn.com",),
        "kind": "kvs",
        "model_search": "/models/?query={q}",
        "model_direct_paths": ("/models/{slug}/", "/models/{compact}/"),
        "video_search": "/search/{q_dash}/",
        "model_path_re": re.compile(r"^/models?/([a-z0-9][a-z0-9._-]*)/?$", re.I),
        "video_path_re": re.compile(r"^/videos?/\d+", re.I),
    },
    "xvideo": {
        "label": "X-Video.tube",
        "emoji": "🎬",
        "base": "https://x-video.tube",
        "domains": ("x-video.tube",),
        "kind": "kvs",
        "model_search": "/models/?query={q}",
        "model_direct_paths": ("/models/{slug}/", "/models/{compact}/"),
        "video_search": "/search/{q_dash}/",
        "model_path_re": re.compile(r"^/models?/([a-z0-9][a-z0-9._-]*)/?$", re.I),
        "video_path_re": re.compile(r"^/videos?/\d+", re.I),
    },
    "leakedzone": {
        "label": "LeakedZone",
        "emoji": "💧",
        "base": "https://leakedzone.com",
        "domains": ("leakedzone.com",),
        "kind": "lz",
        "model_search": "/creators?search={q}",
        "model_direct_paths": ("/{slug}", "/{compact}"),
        "video_search": "/creators?search={q}",
        "model_path_re": re.compile(r"^/([a-z0-9][a-z0-9._-]{2,})/?$", re.I),
        "video_path_re": re.compile(r"^/[a-z0-9][a-z0-9._-]+/video/\d+", re.I),
    },
    "ripcams": {
        "label": "RipCams",
        "emoji": "📹",
        "base": "https://ripcams.com",
        "domains": ("ripcams.com",),
        "kind": "rc",
        "model_search": "/search?q={q}",
        "model_direct_paths": ("/model/{slug}", "/model/{compact}"),
        "video_search": "/search?q={q}",
        "model_path_re": re.compile(r"^/model/([a-z0-9][a-z0-9._-]*)/?$", re.I),
        "video_path_re": re.compile(r"^/watch/\d+", re.I),
    },
    "thotchicks": {
        "label": "ThotChicks",
        "emoji": "🎀",
        "base": "https://thotchicks.com",
        "domains": ("thotchicks.com",),
        "kind": "tc",
        "model_search": "/?s={q}",
        "model_direct_paths": ("/actor/{slug}/", "/actor/{compact}/"),
        "video_search": "/?s={q}",
        "model_path_re": re.compile(r"^/(?:actors?|models?)/([a-z0-9][a-z0-9._-]*)/?$", re.I),
        "video_path_re": re.compile(r"^/[a-z0-9][a-z0-9-]{6,}/?$", re.I),
    },
    "livecamrips": {
        "label": "LiveCamRips",
        "emoji": "🎥",
        "base": "https://livecamrips.to",
        "domains": ("livecamrips.to", "livecamrips.com"),
        "kind": "lc",
        "model_search": "/search/{q}",
        "model_direct_paths": (),
        "video_search": "/search/{q}",
        "model_path_re": re.compile(r"^/model/\d+/([a-z0-9][a-z0-9._-]*)(?:/\d+)?/?$", re.I),
        "video_path_re": re.compile(r"^/video/\d+", re.I),
    },
    "lexotic": {
        "label": "Lexotic",
        "emoji": "💎",
        "base": "https://lexotic.com",
        "domains": ("lexotic.com",),
        "kind": "lx",
        "model_search": "/search/{q_dash}/",
        "model_direct_paths": (),
        "video_search": "/search/{q_dash}/",
        "model_path_re": re.compile(r"^/(?:page/\d+/?)?$", re.I),
        "video_path_re": re.compile(r"^/video/\d+", re.I),
    },
}

WATCHLIST_SITE_ORDER = (
    "hornysapiens",
    "viralxxxporn",
    "xvideo",
    "leakedzone",
    "ripcams",
    "thotchicks",
    "livecamrips",
    "lexotic",
)

_SKIP_SLUGS = {
    "login", "signup", "register", "search", "models", "model", "actors", "actor",
    "videos", "video", "tags", "tag", "categories", "category", "contact", "dmca",
    "privacy", "terms", "about", "feed", "page", "latest", "top", "popular",
    "creators", "watch", "home", "explore", "upgrade", "premium", "blog",
}

_MP4_M3U8_RE = re.compile(r'https?://[^\s"\'<>\\)]+\.(?:mp4|m3u8)(?:\?[^\s"\'<>\\)]*)?', re.I)
_AD_IFRAME_HINTS = (
    "a-ads.com", "doubleclick", "googlesyndication", "exoclick", "juicyads",
    "trafficjunky", "popads", "nelvoroq", "adserver", "banner", "tsyndicate",
    "realsrv", "magsrv", "hilltopads", "clickadu", "propellerads",
)
_ISO_DUR_RE = re.compile(r"^P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?)?$", re.I)
_REL_AGE_RE = re.compile(
    r"\b(\d+)\s+(min|minute|minutes|hour|hours|day|days|week|weeks|month|months|year|years)\s+ago\b",
    re.I,
)
_IST_TZ = timezone(timedelta(hours=5, minutes=30))

SORT_LABELS: dict[str, str] = {
    "newest": "🆕 Latest / Newest",
    "views": "🔥 Most Viewed",
    "longest": "⏱ Longest",
    "oldest": "📜 Oldest",
}


def parse_relative_date_to_ist(text: str | None):
    """Parse '3 hours ago' / '2 days ago' into timezone-aware IST datetime."""
    if not text:
        return None
    m = _REL_AGE_RE.search(str(text))
    if not m:
        return None
    qty = int(m.group(1))
    unit = m.group(2).lower()
    if unit.startswith("min"):
        delta = timedelta(minutes=qty)
    elif unit.startswith("hour"):
        delta = timedelta(hours=qty)
    elif unit.startswith("day"):
        delta = timedelta(days=qty)
    elif unit.startswith("week"):
        delta = timedelta(weeks=qty)
    elif unit.startswith("month"):
        delta = timedelta(days=qty * 30)
    else:
        delta = timedelta(days=qty * 365)
    return datetime.now(_IST_TZ) - delta


def build_sorted_model_url(site_key: str, model_url: str, sort_key: str = "newest", page: int = 1) -> str:
    """Build native site-sorted & paginated URL for a watchlist model/creator."""
    clean = str(model_url or "").split("?")[0].split("#")[0].rstrip("/")
    sk = (site_key or "").lower()
    skey = sort_key if sort_key in SORT_LABELS else "newest"
    p = max(1, int(page))

    if sk == "livecamrips":
        base_m = re.sub(r"/\d+$", "", clean)
        lcr_map = {"newest": "newest", "views": "most_viewed", "longest": "longest", "oldest": "oldest"}
        page_part = f"/{p}" if p > 1 else ""
        return f"{base_m}{page_part}?sort={lcr_map[skey]}"

    if sk in ("hornysapiens", "viralxxxporn", "xvideo"):
        base_m = re.sub(r"/\d+$", "", clean)
        page_part = f"/{p}/" if p > 1 else "/"
        if sk == "xvideo":
            xv_map = {"newest": "post_date", "views": "views", "longest": "duration", "oldest": "post_date&sort_direction=asc"}
            return f"{base_m}{page_part}?by={xv_map[skey]}"
        kvs_map = {"newest": "post_date", "views": "video_viewed", "longest": "duration", "oldest": "post_date&sort_direction=asc"}
        return f"{base_m}{page_part}?sort_by={kvs_map[skey]}"

    if sk == "thotchicks":
        base_m = re.sub(r"/page/\d+$", "", clean)
        page_part = f"/page/{p}/" if p > 1 else "/"
        tc_map = {"newest": "latest", "views": "views", "longest": "longest", "oldest": "oldest"}
        return f"{base_m}{page_part}?orderby={tc_map[skey]}"

    if sk in ("leakedzone", "ripcams"):
        base_m = re.sub(r"/page/\d+$", "", clean)
        sort_map = {"newest": "newest", "views": "views", "longest": "longest", "oldest": "oldest"}
        if p > 1:
            return f"{base_m}?page={p}&sort={sort_map[skey]}"
        return f"{base_m}?sort={sort_map[skey]}"

    if sk == "lexotic":
        base_m = re.sub(r"/page/\d+$", "", clean)
        lx_map = {"newest": "", "views": "?sort=viewed", "longest": "?sort=longest", "oldest": "?sort=liked"}
        page_part = f"/page/{p}/" if p > 1 else "/"
        return f"{base_m}{page_part}{lx_map[skey]}"

    return clean


def _parse_duration_seconds(raw) -> int:
    """Parse ISO 8601 duration (PT12M4S), MM:SS / HH:MM:SS, or numeric seconds into int."""
    if raw is None:
        return 0
    s = str(raw).strip()
    if not s:
        return 0
    if s.isdigit():
        return int(s)
    m = _ISO_DUR_RE.fullmatch(s)
    if m:
        days = int(m.group(1) or 0)
        hrs = int(m.group(2) or 0)
        mins = int(m.group(3) or 0)
        secs = int(float(m.group(4) or 0))
        return days * 86400 + hrs * 3600 + mins * 60 + secs
    if ":" in s:
        parts = s.split(":")
        if all(p.isdigit() for p in parts):
            vals = [int(p) for p in parts]
            if len(vals) == 2:
                return vals[0] * 60 + vals[1]
            if len(vals) == 3:
                return vals[0] * 3600 + vals[1] * 60 + vals[2]
    return 0


def _extract_ld_meta(soup: BeautifulSoup) -> tuple[object | None, int, list[str]]:
    """Extract (dt_ist, duration_s, embed_urls) from JSON-LD scripts (@graph aware)."""
    def _walk(obj):
        if isinstance(obj, dict):
            yield obj
            g = obj.get("@graph")
            if isinstance(g, list):
                for it in g:
                    yield from _walk(it)
        elif isinstance(obj, list):
            for it in obj:
                yield from _walk(it)

    dt_val = None
    dur_val = 0
    embed_urls: list[str] = []
    seen_e: set[str] = set()
    for sc in soup.select('script[type="application/ld+json"]'):
        raw = sc.string or sc.get_text() or ""
        if not raw.strip():
            continue
        try:
            data = json.loads(raw)
        except Exception:
            continue
        for node in _walk(data):
            if dt_val is None:
                for k in ("uploadDate", "datePublished", "dateCreated"):
                    v = node.get(k)
                    if isinstance(v, str) and v.strip():
                        parsed = parse_iso_to_ist(v.strip())
                        if parsed is not None:
                            dt_val = parsed
                            break
            if dur_val <= 0 and node.get("duration"):
                dur_val = _parse_duration_seconds(node.get("duration"))
            eu = node.get("embedUrl")
            if isinstance(eu, str) and eu.strip().startswith(("http://", "https://", "//")):
                eu_clean = eu.strip()
                if eu_clean.startswith("//"):
                    eu_clean = "https:" + eu_clean
                if eu_clean not in seen_e and not any(a in eu_clean.lower() for a in _AD_IFRAME_HINTS):
                    seen_e.add(eu_clean)
                    embed_urls.append(eu_clean)
    return dt_val, dur_val, embed_urls


def _extract_post_datetime_and_duration(soup: BeautifulSoup) -> tuple[object | None, int, list[str]]:
    """Extract upload dt_ist, duration_s, and JSON-LD embedUrls."""
    dt_val = None
    dur_val = 0
    meta_pub = soup.select_one(
        'meta[property="article:published_time"], '
        'meta[itemprop="uploadDate"], '
        'meta[property="video:release_date"]'
    )
    if meta_pub and meta_pub.get("content"):
        dt_val = parse_iso_to_ist(str(meta_pub["content"]).strip())
    meta_dur = soup.select_one('meta[itemprop="duration"], meta[property="video:duration"]')
    if meta_dur and meta_dur.get("content"):
        dur_val = _parse_duration_seconds(meta_dur["content"])
    ld_dt, ld_dur, ld_embeds = _extract_ld_meta(soup)
    if dt_val is None:
        dt_val = ld_dt
    if dur_val <= 0:
        dur_val = ld_dur
    if dt_val is None:
        t_el = soup.select_one("time[datetime]")
        if t_el and t_el.get("datetime"):
            dt_val = parse_iso_to_ist(str(t_el["datetime"]).strip())
    return dt_val, dur_val, ld_embeds


def _classify_embed_provider(url: str) -> str:
    low = (url or "").lower()
    if "thotplay" in low:
        return "thotplay"
    if "dataraid" in low:
        return "dataraid"
    if "uqload" in low:
        return "uqload"
    if "streamtape" in low or "strtape" in low or "shavetape" in low or "tpead" in low:
        return "streamtape"
    if "streamfile" in low:
        return "streamfiles"
    if "vidara" in low or "sufgbva" in low:
        return "vidara"
    if "lplaygo" in low or "luplaylu" in low or "luluvid" in low:
        return "lplaygo"
    if "dood" in low or "ds2play" in low:
        return "doodstream"
    if "streamwish" in low or "wishembed" in low:
        return "streamwish"
    if "filelions" in low:
        return "filelions"
    if "mixdrop" in low:
        return "mixdrop"
    if "dropload" in low:
        return "dropload"
    return "embed"


def _extract_embed_links(soup: BeautifulSoup, resolved: str, ld_embeds: list[str]) -> dict[str, list[str]]:
    """Collect JSON-LD embedUrls and non-ad player iframes (e.g. RipCams uqload, ThotChicks thotplay)."""
    grouped: dict[str, list[str]] = {}
    seen: set[str] = set()

    def _add(raw_u: str) -> None:
        u = (raw_u or "").strip()
        if not u or u.startswith(("about:", "javascript:", "data:")):
            return
        if u.startswith("//"):
            u = "https:" + u
        else:
            u = urljoin(resolved, u)
        if not u.startswith(("http://", "https://")):
            return
        low = u.lower()
        if any(a in low for a in _AD_IFRAME_HINTS):
            return
        if u in seen:
            return
        seen.add(u)
        prov = _classify_embed_provider(u)
        grouped.setdefault(prov, []).append(u)

    for eu in ld_embeds:
        _add(eu)
    for ifr in soup.select("iframe"):
        src = ifr.get("src") or ifr.get("data-src") or ""
        if src:
            _add(str(src))
    return grouped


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
    path = (urlparse(url).path or "").strip()
    low = path.lower()
    if any(seg in low for seg in ("/actor/", "/actors/", "/model/", "/models/", "/category/", "/tag/", "/search/", "/creators")):
        return False
    if path.strip("/").lower() in _SKIP_SLUGS:
        return False
    return bool(meta["video_path_re"].search(path))


def _extract_lexotic_model_slug(url: str) -> str:
    host = _base._extract_hostname(str(url or ""))
    if host.endswith(".lexotic.com"):
        sub = host[: -len(".lexotic.com")].strip(".")
        if sub and "." not in sub and sub not in ("www", "static", "images", "cdn"):
            return sub
    return ""


def is_watchlist_model_url(site_key: str, url: str) -> bool:
    meta = WATCHLIST_SITES.get(site_key)
    if not meta or detect_watchlist_site_key(url) != site_key:
        return False
    if site_key == "lexotic":
        slug = _extract_lexotic_model_slug(url)
        path = urlparse(url).path or "/"
        return bool(slug and slug not in _SKIP_SLUGS and meta["model_path_re"].fullmatch(path))
    path = urlparse(url).path or ""
    m = meta["model_path_re"].fullmatch(path)
    return bool(m and m.group(1).lower() not in _SKIP_SLUGS)


def _fetch_cffi_fresh(url: str) -> tuple[str, str, int]:
    """Retry blocked (403/429/5xx) URLs with a fresh curl_cffi session per browser profile."""
    try:
        from curl_cffi import requests as cffi_requests
    except Exception:
        return "", url, 0
    import time as _time

    parsed = urlparse(url)
    origin = f"{parsed.scheme}://{parsed.netloc}/" if parsed.scheme and parsed.netloc else ""
    headers = {
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Upgrade-Insecure-Requests": "1",
    }
    if origin:
        headers["Referer"] = origin

    last_code = 0
    for attempt, profile in enumerate(("chrome120", "safari15_5", "chrome124"), 1):
        try:
            with cffi_requests.Session(impersonate=profile) as sess:
                r = sess.get(url, headers=headers, timeout=10, allow_redirects=True)
                last_code = int(getattr(r, "status_code", 0) or 0)
                if last_code == 200 and r.text:
                    return r.text, str(getattr(r, "url", None) or url), 200
                if last_code in (404, 410):
                    return "", url, last_code
        except Exception as e:
            logger.debug(f"Fresh curl_cffi ({profile}) failed for {url}: {e}")
        if attempt < 3:
            _time.sleep(0.5 * attempt)
    return "", url, last_code


def _fetch_soup(url: str) -> tuple[BeautifulSoup, str, str]:
    if "livecamrips." in url:
        raw, resolved, cf_code = _fetch_cffi_fresh(url)
        if cf_code == 200 and raw:
            return BeautifulSoup(raw, _base._BS_PARSER), resolved, raw
    resp = _base._http_get(url)
    if resp is not None and resp.status_code < 400:
        raw = resp.text or ""
        return BeautifulSoup(raw, _base._BS_PARSER), str(resp.url), raw

    code = int(getattr(resp, "status_code", 0) or 0)
    if resp is None or code in (403, 429) or code >= 500:
        raw, resolved, cf_code = _fetch_cffi_fresh(url)
        if cf_code == 200 and raw:
            return BeautifulSoup(raw, _base._BS_PARSER), resolved, raw
        if cf_code:
            code = cf_code
        if "livecamrips.to" in url:
            alt_url = url.replace("livecamrips.to", "livecamrips.com")
            raw, resolved, alt_cf_code = _fetch_cffi_fresh(alt_url)
            if alt_cf_code == 200 and raw:
                return BeautifulSoup(raw, _base._BS_PARSER), resolved, raw
            alt_resp = _base._http_get(alt_url)
            if alt_resp is not None and alt_resp.status_code < 400:
                raw = alt_resp.text or ""
                return BeautifulSoup(raw, _base._BS_PARSER), str(alt_resp.url), raw

    raise RuntimeError(f"HTTP {code}: {url}")


def _parse_livecamrips_utc(raw_dt: str | None):
    if not raw_dt:
        return None
    m = re.search(r"(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2})", str(raw_dt))
    if not m:
        return None
    return parse_iso_to_ist(m.group(1).replace(" ", "T") + ":00+00:00")


def _extract_livecamrips_cards(soup: BeautifulSoup, resolved: str, limit: int = 25) -> list[dict]:
    items: list[dict] = []
    seen: set[str] = set()
    figures = soup.find_all("figure", class_=re.compile(r"\btm-video-item\b", re.I))
    if not figures:
        figures = soup.find_all("figure", attrs={"video-id": True})
    for fig in figures:
        vid = str(fig.get("video-id") or "").strip()
        a_tag = fig.find("a", href=True)
        full = urljoin(resolved, a_tag["href"].strip()) if a_tag else (f"https://livecamrips.to/video/{vid}" if vid else "")
        if not full or not is_watchlist_video_url("livecamrips", full):
            continue
        canon = full.split("?")[0].rstrip("/")
        if canon.lower() in seen:
            continue
        seen.add(canon.lower())

        img = fig.find("img")
        thumb = ""
        if img:
            src = (img.get("data-src") or img.get("src") or "").strip()
            if src and not src.startswith("data:"):
                thumb = urljoin(resolved, src)
        dur_tag = fig.find("span", class_=re.compile(r"\btm-bg-dark\b", re.I))
        dur_s = _parse_duration_seconds(dur_tag.get_text(strip=True)) if dur_tag else 0

        parent = fig.parent
        dt_ist = None
        model_name = None
        if parent:
            date_span = parent.find("span", string=re.compile(r"\d{4}-\d{2}-\d{2}"))
            if date_span:
                dt_ist = _parse_livecamrips_utc(date_span.get_text(strip=True))
            m_tag = parent.find("span", class_=re.compile(r"\btm-text-gray-light\b", re.I))
            if m_tag:
                model_name = " ".join(m_tag.get_text(" ", strip=True).split())
        if not model_name and a_tag:
            model_name = " ".join((a_tag.get("title") or a_tag.get_text(" ", strip=True) or "").split())
        title = re.sub(r"^livecamrips\.to\s*", "", model_name or "", flags=re.I).strip() or f"LiveCam {vid or 'Video'}"

        items.append({
            "title": title[:120],
            "url": canon,
            "card_thumb": thumb if thumb.startswith(("http://", "https://")) else "",
            "forum_name": "LiveCamRips",
            "dt_ist": dt_ist,
            "duration_s": dur_s,
        })
        if len(items) >= limit:
            break
    return items


def _search_livecamrips_via_post(query: str) -> tuple[BeautifulSoup | None, str]:
    """Submit LiveCamRips native POST /search with CSRF _token fallback."""
    for domain in ("livecamrips.to", "livecamrips.com"):
        base_u = f"https://{domain}"
        token = None
        try:
            home = _base._http_get(f"{base_u}/")
            if home is not None and home.status_code < 400:
                hs = BeautifulSoup(home.text or "", _base._BS_PARSER)
                tok_el = hs.find("input", attrs={"name": "_token"})
                if tok_el and tok_el.get("value"):
                    token = str(tok_el["value"])
        except Exception:
            pass
        data = {"search": query}
        if token:
            data["_token"] = token
        try:
            from curl_cffi import requests as cffi_requests
            with cffi_requests.Session(impersonate="chrome120") as csess:
                home = csess.get(f"{base_u}/", timeout=10)
                if home is not None and home.status_code < 400:
                    hs = BeautifulSoup(home.text or "", _base._BS_PARSER)
                    tok_el = hs.find("input", attrs={"name": "_token"})
                    if tok_el and tok_el.get("value"):
                        token = str(tok_el["value"])
                data = {"search": query}
                if token:
                    data["_token"] = token
                resp = csess.post(
                    f"{base_u}/search",
                    data=data,
                    headers={"Referer": f"{base_u}/", "Origin": base_u},
                    timeout=12,
                    allow_redirects=True,
                )
                if resp is not None and resp.status_code < 400:
                    return BeautifulSoup(resp.text or "", _base._BS_PARSER), str(resp.url)
        except Exception as e:
            logger.debug(f"LiveCamRips cffi POST search failed ({domain}): {e}")
        try:
            sess = _base._get_session() if hasattr(_base, "_get_session") else None
            if sess is not None:
                resp = sess.post(
                    f"{base_u}/search",
                    data=data,
                    headers={"Referer": f"{base_u}/", "Origin": base_u},
                    timeout=15,
                    allow_redirects=True,
                )
                if resp is not None and resp.status_code < 400:
                    return BeautifulSoup(resp.text or "", _base._BS_PARSER), str(resp.url)
        except Exception as e:
            logger.debug(f"LiveCamRips POST search failed ({domain}): {e}")
    return None, ""


def _clean_slug_label(slug: str) -> str:
    return " ".join(re.sub(r"[-_.]+", " ", (slug or "").strip()).split()).title()


def _extract_lexotic_cards(soup: BeautifulSoup, resolved: str, limit: int = 25) -> list[dict]:
    items: list[dict] = []
    seen: set[str] = set()
    cards = soup.select("section.grid a.card[href*='/video/']") or soup.select("a.card[href*='/video/']")
    for a in cards:
        full = urljoin(resolved, (a.get("href") or "").strip()).split("#")[0]
        clean_u = full.split("?")[0]
        if not is_watchlist_video_url("lexotic", clean_u):
            continue
        canon = clean_u.rstrip("/").lower()
        if canon in seen:
            continue
        seen.add(canon)

        t_el = a.select_one(".card-title")
        title = " ".join((t_el.get("title") or t_el.get_text(" ", strip=True) if t_el else "").split())
        if not title:
            title = _clean_slug_label(urlparse(clean_u).path.rstrip("/").split("/")[-1])
        img = a.select_one("img")
        thumb = ""
        if img:
            src = (img.get("data-src") or img.get("src") or "").strip()
            if src and not src.startswith("data:"):
                thumb = urljoin(resolved, src)
        dur_el = a.select_one(".card-duration")
        dur_s = _parse_duration_seconds(dur_el.get_text(strip=True)) if dur_el else 0

        dt_ist = None
        time_el = a.select_one("time.card-time[datetime]")
        if time_el and time_el.get("datetime"):
            raw_dt = str(time_el["datetime"]).strip().replace(" ", "T")
            if raw_dt and not re.search(r"(?:Z|[+-]\d{2}:?\d{2})$", raw_dt, re.I):
                raw_dt += "+00:00"
            dt_ist = parse_iso_to_ist(raw_dt)
        if dt_ist is None and time_el:
            dt_ist = parse_relative_date_to_ist(time_el.get_text(" ", strip=True))

        items.append({
            "title": title[:120] or "Video",
            "url": clean_u,
            "card_thumb": thumb if thumb.startswith(("http://", "https://")) else "",
            "forum_name": "Lexotic",
            "dt_ist": dt_ist,
            "duration_s": dur_s,
        })
        if len(items) >= limit:
            break
    return items


def _extract_video_cards(soup: BeautifulSoup, resolved: str, site_key: str, limit: int = 25) -> list[dict]:
    meta = WATCHLIST_SITES[site_key]
    items: list[dict] = []
    seen: set[str] = set()
    if meta["kind"] == "lc":
        return _extract_livecamrips_cards(soup, resolved, limit=limit)
    if meta["kind"] == "lx":
        return _extract_lexotic_cards(soup, resolved, limit=limit)
    if meta["kind"] == "tc":
        anchors = []
        for art in soup.select("article"):
            a = art.select_one("h2 a[href], h3 a[href], a[href]")
            if a:
                anchors.append((a, art))
        if not anchors:
            anchors = [(a, a) for a in (soup.find("main") or soup).select("a[href]")]
    else:
        anchors = [(a, a) for a in (soup.find("main") or soup).select("a[href]")]

    for a, card in anchors:
        full = urljoin(resolved, (a.get("href") or "").strip()).split("#")[0]
        if not is_watchlist_video_url(site_key, full):
            continue
        clean_u = full.split("?")[0]
        canon = clean_u.rstrip("/").lower()
        if canon in seen:
            continue
        seen.add(canon)

        title = " ".join((a.get("title") or a.get_text(" ", strip=True) or "").split())
        img = card.select_one("img") if hasattr(card, "select_one") else None
        if not title and img and img.get("alt"):
            title = " ".join(str(img["alt"]).split())
        if not title:
            title = _clean_slug_label(urlparse(clean_u).path.rstrip("/").split("/")[-1])
        thumb = ""
        if img:
            src = (img.get("data-src") or img.get("data-original") or img.get("src") or "").strip()
            if src and not src.startswith("data:"):
                thumb = urljoin(resolved, src)
        card_dt = None
        if hasattr(card, "get_text"):
            c_txt = card.get_text(" ", strip=True)
            card_dt = parse_relative_date_to_ist(c_txt)
            if card_dt is None and meta["kind"] == "rc":
                m_iso = re.search(r"\b(20\d{2}-\d{2}-\d{2})\b", c_txt)
                if m_iso:
                    card_dt = parse_iso_to_ist(f"{m_iso.group(1)}T00:00:00+00:00")
        items.append({
            "title": title[:120] or "Video",
            "url": clean_u,
            "card_thumb": thumb if thumb.startswith(("http://", "https://")) else "",
            "forum_name": meta["label"],
            "dt_ist": card_dt,
        })
        if len(items) >= limit:
            break
    return items


def _collect_models_from_soup(
    soup: BeautifulSoup,
    resolved: str,
    site_key: str,
    q_tokens: list[str],
    seen: set[str],
    results: list[dict],
    limit: int,
) -> None:
    meta = WATCHLIST_SITES[site_key]
    for a in soup.select("a[href]"):
        full = urljoin(resolved, (a.get("href") or "").strip()).split("?")[0].split("#")[0]
        if detect_watchlist_site_key(full) != site_key:
            continue
        if meta["kind"] == "lx":
            slug = _extract_lexotic_model_slug(full).lower()
            path = urlparse(full).path or "/"
            if not slug or slug in _SKIP_SLUGS or not meta["model_path_re"].fullmatch(path):
                continue
        else:
            path = urlparse(full).path or ""
            m = meta["model_path_re"].fullmatch(path)
            if not m:
                continue
            slug = m.group(1).lower()
        norm = re.sub(r"[^a-z0-9]", "", slug)
        if slug in _SKIP_SLUGS or not norm or norm in seen:
            continue
        txt = " ".join((a.get("title") or a.get_text(" ", strip=True) or "").split())
        hay = f"{slug} {txt.lower()}"
        if q_tokens and not any(t in hay for t in q_tokens):
            continue
        seen.add(norm)
        lbl = _clean_slug_label(slug) if meta["kind"] == "lx" else (txt or _clean_slug_label(slug))
        results.append({
            "site_key": site_key,
            "label": lbl[:50],
            "url": full,
        })
        if len(results) >= limit:
            return


def search_watchlist_models(site_key: str, query: str, limit: int = 8) -> list[dict]:
    """Search for model/creator profiles using search pages + direct slug probes."""
    meta = WATCHLIST_SITES.get(site_key)
    if not meta:
        return []
    q = " ".join((query or "").split())
    if not q:
        return []
    q_tokens = [t for t in re.split(r"[^a-z0-9]+", q.lower()) if t]
    slug_hyphen = "-".join(q_tokens)
    slug_compact = "".join(q_tokens)
    results: list[dict] = []
    seen: set[str] = set()

    # 1. Primary model search page
    if meta["kind"] == "lx":
        from urllib.parse import quote
        try:
            soup, resolved, _ = _fetch_soup(f"{meta['base']}/search/{quote(q)}/")
            _collect_models_from_soup(soup, resolved, site_key, q_tokens, seen, results, limit)
        except Exception as e:
            logger.debug(f"Lexotic model search failed: {e}")
        if len(results) < limit and slug_hyphen:
            for cand_slug in dict.fromkeys([slug_hyphen, slug_compact]):
                norm = re.sub(r"[^a-z0-9]", "", cand_slug)
                if not norm or norm in seen:
                    continue
                cand_url = f"https://{cand_slug}.lexotic.com/"
                try:
                    resp = _base._http_get(cand_url)
                    if resp is not None and resp.status_code == 200 and "/video/" in (resp.text or ""):
                        seen.add(norm)
                        results.append({
                            "site_key": site_key,
                            "label": _clean_slug_label(cand_slug)[:50],
                            "url": str(resp.url).split("?")[0],
                        })
                        break
                except Exception:
                    continue
        return results

    if meta["kind"] == "lc":
        from urllib.parse import quote
        for dom in ("livecamrips.to", "livecamrips.com"):
            try:
                soup, resolved, _ = _fetch_soup(f"https://{dom}/search/{quote(q)}")
                _collect_models_from_soup(soup, resolved, site_key, q_tokens, seen, results, limit)
                if results:
                    break
            except Exception:
                continue
        if not results:
            psoup, pres = _search_livecamrips_via_post(q)
            if psoup is not None:
                if pres and "/model/" in pres:
                    clean_m = pres.split("?")[0].split("#")[0].rstrip("/")
                    slug_m = clean_m.split("/")[-1].lower()
                    norm_m = re.sub(r"[^a-z0-9]", "", slug_m)
                    if norm_m and norm_m not in seen:
                        seen.add(norm_m)
                        results.append({"site_key": site_key, "label": _clean_slug_label(slug_m)[:50], "url": clean_m})
                _collect_models_from_soup(psoup, pres or meta["base"], site_key, q_tokens, seen, results, limit)
        return results

    search_url = meta["base"] + meta["model_search"].format(q=quote_plus(q))
    try:
        soup, resolved, _ = _fetch_soup(search_url)
        _collect_models_from_soup(soup, resolved, site_key, q_tokens, seen, results, limit)
    except Exception as e:
        logger.debug(f"Watchlist model search page failed ({site_key}): {e}")

    # 2. For KVS sites, also check /search/{q_dash}/ for linked /models/ tags
    if meta["kind"] == "kvs" and len(results) < limit and slug_hyphen:
        try:
            vs_url = meta["base"] + meta["video_search"].format(q_dash=slug_hyphen)
            soup, resolved, _ = _fetch_soup(vs_url)
            _collect_models_from_soup(soup, resolved, site_key, q_tokens, seen, results, limit)
        except Exception:
            pass

    # 3. Direct slug profile probe (exact creator pages like /models/brooke-blaze/, /actor/mia-khalifa/)
    if len(results) < limit and slug_hyphen:
        for tpl in meta["model_direct_paths"]:
            cand_slug = slug_compact if "{compact}" in tpl else slug_hyphen
            norm = re.sub(r"[^a-z0-9]", "", cand_slug)
            if not norm or norm in seen:
                continue
            cand_url = meta["base"] + tpl.format(slug=slug_hyphen, compact=slug_compact)
            try:
                resp = _base._http_get(cand_url)
                if resp is not None and resp.status_code == 200:
                    seen.add(norm)
                    results.append({
                        "site_key": site_key,
                        "label": _clean_slug_label(slug_hyphen)[:50],
                        "url": str(resp.url).split("?")[0],
                    })
                    break
            except Exception:
                continue
    return results


def search_watchlist_videos(site_key: str, query: str, limit: int = 30) -> list[dict]:
    """Whole-site keyword video search on a watchlist site (manual jobs)."""
    meta = WATCHLIST_SITES.get(site_key)
    if not meta:
        return []
    q = " ".join((query or "").split())
    if not q:
        return []
    if meta["kind"] == "lc":
        from urllib.parse import quote
        try:
            soup, resolved, _ = _fetch_soup(f"{meta['base']}/search/{quote(q)}")
            items = _extract_livecamrips_cards(soup, resolved, limit=limit)
            if items:
                return items
        except Exception:
            pass
        psoup, pres = _search_livecamrips_via_post(q)
        return _extract_livecamrips_cards(psoup, pres or meta["base"], limit=limit) if psoup is not None else []

    q_dash = re.sub(r"[^a-z0-9]+", "-", q.lower()).strip("-") or quote_plus(q)
    url = meta["base"] + meta["video_search"].format(q=quote_plus(q), q_dash=q_dash)
    soup, resolved, _ = _fetch_soup(url)
    return _extract_video_cards(soup, resolved, site_key, limit=limit)


def get_watchlist_model_posts(
    site_key: str,
    model_url: str,
    limit: int = 12,
    *,
    sort_key: str = "newest",
    page: int = 1,
) -> list[dict]:
    """Fetch video post links from a model/creator profile URL with native sort & page."""
    if site_key not in WATCHLIST_SITES:
        return []
    target_u = build_sorted_model_url(site_key, model_url, sort_key=sort_key, page=page)
    soup, resolved, _ = _fetch_soup(target_u)
    return _extract_video_cards(soup, resolved, site_key, limit=limit)


def _extract_max_page(soup: BeautifulSoup) -> int:
    max_p = 1
    for el in soup.select(".pagination a, ul.pagination a, .nav-links a, a.page-numbers, a[href*='page='], a[href*='/page/']"):
        txt = (el.get_text(strip=True) or "")
        if txt.isdigit():
            max_p = max(max_p, int(txt))
        href = el.get("href") or ""
        for pat in (r"[?&]page=(\d+)", r"/page/(\d+)", r"/(\d+)(?:\?|$)"):
            m = re.search(pat, href)
            if m:
                max_p = max(max_p, int(m.group(1)))
    return min(500, max_p)


def get_watchlist_model_inventory(
    site_key: str,
    model_url: str,
    sort_key: str = "newest",
) -> dict:
    """Inspect page 1 of a sorted model feed and return total_pages, per_page, est_total, page1_items."""
    if site_key not in WATCHLIST_SITES:
        return {"sorted_url": model_url, "total_pages": 1, "per_page": 0, "est_total": 0, "page1_items": []}
    target_u = build_sorted_model_url(site_key, model_url, sort_key=sort_key, page=1)
    soup, resolved, _ = _fetch_soup(target_u)
    p1_items = _extract_video_cards(soup, resolved, site_key, limit=120)
    per_page = len(p1_items)
    total_pages = _extract_max_page(soup) if per_page else 1
    return {
        "sorted_url": target_u,
        "total_pages": total_pages,
        "per_page": per_page,
        "est_total": total_pages * per_page,
        "page1_items": p1_items,
    }


def get_watchlist_model_range(
    site_key: str,
    model_url: str,
    *,
    sort_key: str = "newest",
    start: int = 1,
    end: int = 10,
    page_only: int | None = None,
) -> list[dict]:
    """Fetch a specific count, 1-based range (start..end), or single page from a sorted model feed."""
    if site_key not in WATCHLIST_SITES:
        return []
    if page_only is not None and page_only >= 1:
        return get_watchlist_model_posts(site_key, model_url, limit=120, sort_key=sort_key, page=page_only)

    start_i = max(1, int(start))
    end_i = max(start_i, int(end))
    inv = get_watchlist_model_inventory(site_key, model_url, sort_key=sort_key)
    p1 = inv["page1_items"]
    per_page = max(1, inv["per_page"] or len(p1) or 24)
    total_pages = max(1, inv["total_pages"])

    collected: list[dict] = []
    seen: set[str] = set()
    first_page = max(1, ((start_i - 1) // per_page) + 1)
    last_page = min(total_pages, ((end_i - 1) // per_page) + 1)

    for pg in range(first_page, last_page + 1):
        items = p1 if pg == 1 else get_watchlist_model_posts(site_key, model_url, limit=120, sort_key=sort_key, page=pg)
        if not items:
            break
        for it in items:
            canon = it["url"].rstrip("/").lower()
            if canon not in seen:
                seen.add(canon)
                collected.append(it)

    offset_in_first = max(0, (start_i - 1) - (first_page - 1) * per_page)
    need = end_i - start_i + 1
    return collected[offset_in_first : offset_in_first + need]


def compute_head_hash(posts: list[dict]) -> str:
    """Compute a compact hash of the top-3 post URLs for fast unchanged-feed skip."""
    top = "|".join(str(p.get("url") or "").rstrip("/").lower() for p in (posts or [])[:3])
    return hashlib.md5(top.encode("utf-8")).hexdigest()[:12] if top else ""


def get_watchlist_post_details(
    post_url: str,
    priority: list | None = None,
    forum_name: str | None = None,
    dt_ist=None,
) -> dict:
    """Extract full post_details dict compatible with Mode 1 (send_formatted_post) & Mode 2 (run_direct_job)."""
    if priority is None:
        priority = DEFAULT_PRIORITY
    sk = detect_watchlist_site_key(post_url) or ""
    meta = WATCHLIST_SITES.get(sk, {})
    soup, resolved, raw_html = _fetch_soup(post_url)

    h1 = soup.select_one("h1")
    title = " ".join(h1.get_text(" ", strip=True).split()) if h1 else _base._extract_title(soup)
    title = (title or "Video")[:140]

    parsed_dt, duration_s, ld_embeds = _extract_post_datetime_and_duration(soup)
    if sk == "livecamrips" and parsed_dt is None:
        parsed_dt = _parse_livecamrips_utc(h1.get_text(" ", strip=True) if h1 else soup.get_text(" ", strip=True))
    final_dt = dt_ist or parsed_dt

    thumb_cands: list[str] = []
    if sk == "livecamrips":
        m_vid = re.search(r"/video/(\d+)", resolved)
        if m_vid:
            vid = m_vid.group(1)
            thumb_cands.append(f"https://images.livecamrips.to/{vid[:4]}/{vid}.png")
    og = soup.select_one('meta[property="og:image"]')
    if og and og.get("content"):
        u = urljoin(resolved, str(og["content"]).strip())
        if u.startswith(("http://", "https://")) and _base._is_valid_thumb_url(u):
            thumb_cands.append(u)

    # Site-specific Tier-0 resolver routing (matches media_engine/extractors/video_hosts.py!)
    if sk == "xvideo":
        # resolve_xvideotube() parses signed flashvars video_url (?v-acctoken=...) & picks best quality
        grouped = {"xvideotube": [resolved]}
    elif sk == "leakedzone":
        # resolve_leakedzone() decrypts JWPlayer file: f("...") into signed HLS .m3u8
        grouped = {"leakedzone": [resolved]}
    elif sk == "livecamrips":
        # resolve_livecamrips() extracts embedded streamcash/uqload/abstream/m3u8 player
        grouped = {"livecamrips": [resolved]}
    elif sk == "thotchicks":
        # ThotChicks embeds thotplay.com/e/<id> in iframe; resolve_thotplay() AES-decrypts index.m3u8
        embed_grp = _extract_embed_links(soup, resolved, ld_embeds)
        if "thotplay" in embed_grp:
            grouped = {"thotplay": embed_grp["thotplay"][:1]}
        elif embed_grp:
            first_k = next(iter(embed_grp))
            grouped = {first_k: embed_grp[first_k][:1]}
        else:
            grouped, _secs, _cgrp, _rel = _base._extract_streaming_links(soup, resolved)
    elif sk == "ripcams":
        # RipCams puts uqload/player URL in JSON-LD embedUrl (or iframe)
        embed_grp = _extract_embed_links(soup, resolved, ld_embeds)
        if "uqload" in embed_grp:
            grouped = {"uqload": embed_grp["uqload"][:1]}
        elif embed_grp:
            first_k = next(iter(embed_grp))
            grouped = {first_k: embed_grp[first_k][:1]}
        else:
            grouped, _secs, _cgrp, _rel = _base._extract_streaming_links(soup, resolved)
    elif sk == "lexotic":
        # Lexotic puts dataraid.cc PeerTube embedUrl in JSON-LD
        embed_grp = _extract_embed_links(soup, resolved, ld_embeds)
        if "dataraid" in embed_grp:
            grouped = {"dataraid": embed_grp["dataraid"][:1]}
        elif embed_grp:
            first_k = next(iter(embed_grp))
            grouped = {first_k: embed_grp[first_k][:1]}
        else:
            grouped, _secs, _cgrp, _rel = _base._extract_streaming_links(soup, resolved)
    else:
        grouped, _secs, _cgrp, _rel = _base._extract_streaming_links(soup, resolved)
        if not grouped:
            embed_grp = _extract_embed_links(soup, resolved, ld_embeds)
            if embed_grp:
                first_k = next(iter(embed_grp))
                grouped = {first_k: embed_grp[first_k][:1]}

    # Also pick up direct MP4/M3U8 (KVS /get_file/..., HTML5 <video>, non-trailer MP4s)
    if not grouped:
        direct_vids: list[str] = []
        seen_v: set[str] = set()

        def _add_v(u: str) -> None:
            u = (u or "").strip().rstrip(".,;)'\"")
            if not u.startswith(("http://", "https://")):
                return
            low = u.lower()
            if "/preview" in low or "/trailer" in low or low.endswith("_preview.mp4"):
                return
            if u not in seen_v:
                seen_v.add(u)
                direct_vids.append(u)

        for tag in soup.select("video source[src], video[src]"):
            _add_v(urljoin(resolved, str(tag["src"])))
        unesc = raw_html.replace("\\/", "/").replace("\\u0026", "&")
        for m in _MP4_M3U8_RE.finditer(unesc):
            cand = m.group(0)
            if "/get_file/" in cand or cand.lower().endswith(".m3u8"):
                _add_v(cand)
        if not direct_vids:
            for m in _MP4_M3U8_RE.finditer(unesc):
                _add_v(m.group(0))
        if direct_vids:
            # Keep only 1 best-quality URL per post (avoids 3x duplicate KVS downloads & FLOOD_WAIT_X)
            def _q_score(u: str) -> tuple[int, int]:
                low = u.lower()
                res = 1080 if "1080p" in low else 720 if "720p" in low else 480 if "480p" in low else 360 if "360p" in low else 500
                return (1 if "/get_file/" in low else 0, res)

            best_url = max(direct_vids, key=_q_score)
            grouped = {"direct_mp4": [best_url]}

    base_payload = {
        "title": title,
        "forum_name": forum_name or meta.get("label", sk or "Watchlist"),
        "dt_ist": final_dt,
        "duration_s": duration_s,
        "thumbnail": thumb_cands[0] if thumb_cands else None,
        "thumbnail_candidates": thumb_cands,
        "post_url": resolved,
        "all_grouped": _base._copy_grouped_links(grouped),
        "video_sections": [],
        "comment_all_grouped": {},
        "related_topics": [],
    }
    out = _base._build_post_details_payload(base_payload, priority, forum_name, final_dt)
    out["duration_s"] = duration_s
    return out
