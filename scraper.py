# scraper.py
# ---------------------------------------------------------------
# Yeh file dropmms aur uske mirror sites se data nikaalti hai:
#   1. Forum page se post links (polling aur /forum links ke liye)
#   2. Post page se title, thumbnail candidates, aur streaming links
#
# Upgrades:
#   - Thread-safe multi-tier HTTP transport (requests -> curl_cffi -> cloudscraper)
#   - Automatic mirror fallback agar koi domain timeout / 403 / 5xx de
#   - Expanded streaming providers + ad-domain exclusion + direct .mp4 detection
#   - Multi-candidate thumbnail cleaning, viewer resolution, byte/dimension validation,
#     aur Telegram chat aspect-ratio optimization
# ---------------------------------------------------------------

from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import replace
from datetime import datetime, timezone
import io
import re
import time
import logging
import threading
from urllib.parse import urljoin, urlparse, urlunparse, parse_qs, urlencode, unquote

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from bs4 import BeautifulSoup

try:
    from PIL import Image
    HAS_PILLOW = True
except ImportError:
    Image = None
    HAS_PILLOW = False

try:
    from curl_cffi import requests as cffi_requests
    HAS_CURL_CFFI = True
except ImportError:
    cffi_requests = None
    HAS_CURL_CFFI = False

try:
    import cloudscraper
    HAS_CLOUDSCRAPER = True
except ImportError:
    cloudscraper = None
    HAS_CLOUDSCRAPER = False

try:
    import lxml  # noqa: F401
    _BS_PARSER = "lxml"
except ImportError:
    _BS_PARSER = "html.parser"

from config import (
    BASE_URL,
    MIRROR_DOMAINS,
    SITE_DOMAINS,
    TOPIC_URL_PATTERN,
    FORUM_URL_PATTERN,
    STREAMING_PROVIDERS,
    EXCLUDED_STREAMING_DOMAINS,
    DEFAULT_PRIORITY,
    REQUEST_TIMEOUT,
    CONNECT_TIMEOUT,
    MAX_TITLE_LENGTH,
    MAX_LINKS_PER_POST,
    MAX_RANGE_PAGES,
    ADMIN_MAX_RANGE_PAGES,
    FORUM_CACHE_TTL,
    PROXIES,
    SCRAPER_PROXIES,
)
from time_filters import FilterSpec, parse_iso_to_ist, parse_relative_to_ist

logger = logging.getLogger(__name__)


# ===============================================================
# THREAD-SAFE HTTP TRANSPORT (requests + curl_cffi + cloudscraper)
# ===============================================================

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9,hi;q=0.8",
    "Connection": "keep-alive",
}

_thread_local = threading.local()
_mirror_lock = threading.Lock()
_working_mirror: str | None = None
_failed_mirrors: dict[str, float] = {}
_MIRROR_FAIL_TTL = 300.0  # seconds

_thumb_cache_lock = threading.Lock()
_failed_thumb_hosts: dict[str, float] = {}
_failed_thumb_roots: dict[str, tuple[int, float]] = {}
_THUMB_FAIL_TTL = 120.0  # seconds
_THUMB_ROOT_STRIKES = 2
_THUMB_CONNECT_TIMEOUT = 3
_THUMB_READ_TIMEOUT = 5

_post_cache_lock = threading.Lock()
_post_details_cache: dict[str, tuple[float, dict]] = {}
_POST_DETAILS_CACHE_TTL = 120.0  # seconds
_POST_DETAILS_CACHE_MAX = 256

_ANTIBOT_STATUSES = (403, 429, 503)
_CF_BROWSERS = ("chrome131", "chrome124", "chrome120")
_MAX_THUMB_BYTES = 5 * 1024 * 1024  # 5 MB Telegram photo limit guard

_RELATIVE_TIME_RE = re.compile(
    r"^(?:\d+\s+(?:second|minute|hour|day|week|month|year)s?\s+ago|yesterday|just now)$",
    re.I,
)
_URL_TEXT_RE = re.compile(r"https?://[^\s<>\"']+", re.I)


def _clean_extracted_text_url(raw_url: str) -> str:
    """Strip trailing punctuation while preserving balanced parentheses in filenames like record_(3).mp4."""
    u = (raw_url or "").strip().rstrip(".,;:!?")
    while u and (
        (u.endswith(")") and u.count(")") > u.count("("))
        or (u.endswith("]") and u.count("]") > u.count("["))
        or (u.endswith("}") and u.count("}") > u.count("{"))
    ):
        u = u[:-1].rstrip(".,;:!?")
    return u
_TOPIC_ID_RE = re.compile(r"/topic/(\d+)(?:-|/|$)", re.I)

_IMAGE_HOST_KEYWORDS = (
    "postimg",
    "pixhost",
    "imgbox",
    "imagebam",
    "ibb.co",
    "turboimagehost",
    "imx.to",
    "picbaron",
    "imagetwist",
)

_THUMB_BLACKLIST = (
    "blank.gif",
    "blank.png",
    "spacer",
    "transparent",
    "1x1",
    "pixel.gif",
    "default_og",
    "default_avatar",
    "default_photo",
    "avatar",
    "userphoto",
    "ipsuserphoto",
    "emoticon",
    "emoji",
    "smilies",
    "twemoji",
    "site_logo",
    "logo.png",
    "logo.jpg",
    "logo.svg",
    "loading.gif",
    "placeholder",
    "svg+xml",
    "attachment-icon",
    "theme_logo",
    "favicon",
    "ad_banner",
    "ad_overlay",
)


def _get_session() -> requests.Session:
    """Har thread ke liye alag requests.Session return karein (thread-safe)."""
    session = getattr(_thread_local, "session", None)
    if session is None:
        session = requests.Session()
        session.headers.update(HEADERS)
        if PROXIES:
            session.proxies.update(PROXIES)

        retries = Retry(
            total=1,
            connect=1,
            read=0,
            status=1,
            backoff_factor=0.5,
            status_forcelist=[429, 500, 502, 503, 504],
            raise_on_status=False,
        )
        adapter = HTTPAdapter(max_retries=retries, pool_connections=10, pool_maxsize=20)
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        _thread_local.session = session
    return session


def _get_thumb_session() -> requests.Session:
    """Thumbnails ke liye zero-retry fast requests.Session return karein."""
    session = getattr(_thread_local, "thumb_session", None)
    if session is None:
        session = requests.Session()
        session.headers.update(HEADERS)
        if PROXIES:
            session.proxies.update(PROXIES)

        adapter = HTTPAdapter(max_retries=Retry(total=0), pool_connections=10, pool_maxsize=20)
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        _thread_local.thumb_session = session
    return session


def _get_cffi_session(use_proxy: bool = False):
    """Thread-local curl_cffi Session return karein (Cloudflare fallback ke liye)."""
    if not HAS_CURL_CFFI or cffi_requests is None:
        return None
    if use_proxy and not SCRAPER_PROXIES:
        return None

    attr = "cffi_proxy_session" if use_proxy else "cffi_session"
    sess = getattr(_thread_local, attr, None)
    if sess is None:
        try:
            target_proxies = SCRAPER_PROXIES if use_proxy else (PROXIES or None)
            sess = cffi_requests.Session(impersonate="chrome131", proxies=target_proxies)
            setattr(_thread_local, attr, sess)
        except Exception as e:
            logger.debug(f"Could not create curl_cffi session (proxy={use_proxy}): {e}")
            return None
    return sess


def _try_cf_get(url: str, fetch_headers: dict, timeout: int, use_proxy: bool = False):
    """Cloudflare-aware transport try karein: curl_cffi -> cloudscraper."""
    last_resp = None
    sess = _get_cffi_session(use_proxy=use_proxy)
    browsers = _CF_BROWSERS[:1] if use_proxy else _CF_BROWSERS

    if sess is not None:
        cf_headers = {
            k: v
            for k, v in fetch_headers.items()
            if k.lower()
            not in (
                "connection",
                "user-agent",
                "accept",
                "accept-encoding",
                "sec-ch-ua",
                "sec-ch-ua-mobile",
                "sec-ch-ua-platform",
            )
        }
        warmed_origin = False
        for browser in browsers:
            try:
                resp = sess.get(url, headers=cf_headers, impersonate=browser, timeout=timeout)
                last_resp = resp
                if resp.status_code < 400 or resp.status_code in (400, 404, 410):
                    return resp
                if resp.status_code == 403 and not warmed_origin:
                    warmed_origin = True
                    parsed = urlparse(url)
                    if parsed.scheme and parsed.netloc:
                        origin = f"{parsed.scheme}://{parsed.netloc}/"
                        if url.rstrip("/") != origin.rstrip("/"):
                            try:
                                warm = sess.get(origin, headers=cf_headers, impersonate=browser, timeout=timeout)
                                if warm.status_code < 400:
                                    retry_headers = dict(cf_headers)
                                    retry_headers["Referer"] = origin
                                    retry_resp = sess.get(
                                        url, headers=retry_headers, impersonate=browser, timeout=timeout
                                    )
                                    last_resp = retry_resp
                                    if retry_resp.status_code < 400 or retry_resp.status_code in (400, 404, 410):
                                        return retry_resp
                            except Exception as warm_err:
                                logger.debug(f"Origin warm-up note for {origin}: {warm_err}")
            except Exception as e:
                logger.debug(f"curl_cffi ({browser}, proxy={use_proxy}) note for {url}: {e}")

    if HAS_CLOUDSCRAPER and cloudscraper is not None and (not use_proxy or last_resp is None):
        try:
            scraper_inst = getattr(_thread_local, "cloudscraper", None)
            if scraper_inst is None:
                scraper_inst = cloudscraper.create_scraper()
                _thread_local.cloudscraper = scraper_inst
            target_proxies = SCRAPER_PROXIES if use_proxy else (PROXIES or None)
            resp = scraper_inst.get(
                url,
                headers=fetch_headers,
                timeout=timeout,
                proxies=target_proxies,
            )
            if resp.status_code < 400 or resp.status_code in (400, 404, 410):
                return resp
            if last_resp is None:
                last_resp = resp
        except Exception as e:
            logger.debug(f"cloudscraper note (proxy={use_proxy}) for {url}: {e}")

    return last_resp


def _http_get(
    url: str,
    *,
    headers: dict | None = None,
    timeout: int = REQUEST_TIMEOUT,
    connect_timeout: int | None = None,
    allow_proxy: bool = True,
    use_thumb_session: bool = False,
    antibot_fallback: bool = True,
):
    """
    Multi-tier GET:
      1) Fast direct requests.Session (or zero-retry thumb session)
      2) Anti-bot status (403/429/503) par curl_cffi -> cloudscraper fallback
      3) Optional SCRAPER_PROXIES fallback agar direct block ho
    """
    fetch_headers = dict(HEADERS)
    parsed = urlparse(url)
    if parsed.scheme and parsed.netloc:
        fetch_headers["Referer"] = f"{parsed.scheme}://{parsed.netloc}/"
    if headers:
        fetch_headers.update(headers)

    session = _get_thumb_session() if use_thumb_session else _get_session()
    c_timeout = min(connect_timeout or CONNECT_TIMEOUT, timeout)
    resp = session.get(url, headers=fetch_headers, timeout=(c_timeout, timeout))
    if antibot_fallback and resp.status_code in _ANTIBOT_STATUSES:
        cf_resp = _try_cf_get(url, fetch_headers, timeout=timeout, use_proxy=False)
        if cf_resp is not None and cf_resp.status_code < 400:
            return cf_resp
        if allow_proxy and SCRAPER_PROXIES:
            proxy_resp = _try_cf_get(url, fetch_headers, timeout=timeout, use_proxy=True)
            if proxy_resp is not None and proxy_resp.status_code < 400:
                return proxy_resp
            if proxy_resp is not None:
                return proxy_resp
        if cf_resp is not None:
            return cf_resp
    return resp


# ===============================================================
# URL & DOMAIN HELPERS
# ===============================================================

def _extract_hostname(url: str) -> str:
    """URL se clean lowercase hostname nikaalein (without port/userinfo)."""
    try:
        return (urlparse(url).hostname or "").lower().rstrip(".")
    except Exception:
        return ""


def _is_domain_match(host: str, domain: str) -> bool:
    """Exact domain ya subdomain match check karein."""
    domain = domain.lower().lstrip(".")
    return bool(host) and (host == domain or host.endswith("." + domain))


def _matches_provider_rule(domain: str, rule: str) -> bool:
    """Domain ko exact, prefix ('dood.'), ya brand token rule se match karein."""
    rule = rule.lower().strip()
    if not rule or not domain:
        return False
    if rule.endswith("."):
        return domain.startswith(rule) or ("." + rule) in domain
    if "." in rule:
        return _is_domain_match(domain, rule)
    return rule in domain


def _is_mirror_host(host: str) -> bool:
    """Check karein ki host IPS mirror list mein hai ya nahi."""
    return any(_is_domain_match(host, d) for d in MIRROR_DOMAINS)


def _replace_host(url: str, new_host: str) -> str:
    """URL ka scheme=https aur netloc=new_host replace karein, path/query wahi rakhein."""
    parsed = urlparse(url)
    return urlunparse(("https", new_host, parsed.path, parsed.params, parsed.query, ""))


def _candidate_urls(url: str) -> list[str]:
    """
    Request ke liye candidate URLs build karein (mirror fallback ke saath).
    Agar primary host recently fail hua hai toh working mirror ko pehle try karega.
    """
    host = _extract_hostname(url)
    if not _is_mirror_host(host):
        return [url]

    now = time.monotonic()
    with _mirror_lock:
        expired = [h for h, ts in _failed_mirrors.items() if now - ts >= _MIRROR_FAIL_TTL]
        for h in expired:
            _failed_mirrors.pop(h, None)

        preferred = _working_mirror
        recently_failed = host in _failed_mirrors

    ordered_hosts: list[str] = []
    if not recently_failed:
        ordered_hosts.append(host)
    if preferred and preferred not in ordered_hosts:
        ordered_hosts.append(preferred)

    base_host = _extract_hostname(BASE_URL)
    if base_host and base_host not in ordered_hosts:
        ordered_hosts.append(base_host)

    for mirror in MIRROR_DOMAINS:
        m = mirror.lower()
        if m not in ordered_hosts:
            ordered_hosts.append(m)

    if host not in ordered_hosts:
        ordered_hosts.append(host)

    candidates = []
    for h in ordered_hosts:
        candidate = url if h == host else _replace_host(url, h)
        if candidate not in candidates:
            candidates.append(candidate)
    return candidates


def _mark_mirror_failed(host: str) -> None:
    if not host:
        return
    with _mirror_lock:
        _failed_mirrors[host] = time.monotonic()
        global _working_mirror
        if _working_mirror == host:
            _working_mirror = None


def _mark_mirror_working(host: str) -> None:
    if not host or not _is_mirror_host(host):
        return
    with _mirror_lock:
        _failed_mirrors.pop(host, None)
        global _working_mirror
        _working_mirror = host


def _fetch_single(url: str) -> tuple[BeautifulSoup, str]:
    """Ek single URL fetch karein aur (BeautifulSoup, final_url) return karein."""
    try:
        resp = _http_get(url, timeout=REQUEST_TIMEOUT, allow_proxy=True)
        resp.raise_for_status()
        return BeautifulSoup(resp.text, _BS_PARSER), str(resp.url)
    except requests.exceptions.Timeout as e:
        raise RuntimeError(f"Connection timeout ({REQUEST_TIMEOUT}s)") from e
    except requests.exceptions.ConnectionError as e:
        raise RuntimeError("Website connection failed") from e
    except requests.exceptions.HTTPError as e:
        status = e.response.status_code if e.response is not None else 0
        err = RuntimeError(f"HTTP Error {status or '?'}")
        err.status_code = status  # type: ignore[attr-defined]
        raise err from e
    except Exception as e:
        if "timed out" in str(e).lower() or "timeout" in type(e).__name__.lower():
            raise RuntimeError(f"Connection timeout ({REQUEST_TIMEOUT}s)") from e
        err_resp = getattr(e, "response", None)
        status = getattr(err_resp, "status_code", 0) or 0
        if status:
            err = RuntimeError(f"HTTP Error {status}")
            err.status_code = status  # type: ignore[attr-defined]
            raise err from e
        raise RuntimeError(f"Website connection failed: {e}") from e


def _fetch_soup(url: str) -> tuple[BeautifulSoup, str]:
    """
    URL se HTML fetch karke (BeautifulSoup, resolved_url) return karein.
    Known-working mirror par transient blip hone par 1 quick retry karta hai,
    phir timeout/connection/5xx/403 par next mirror try karta hai.
    """
    candidates = _candidate_urls(url)
    last_error: Exception | None = None
    with _mirror_lock:
        known_live = _working_mirror or _extract_hostname(BASE_URL)

    for candidate in candidates:
        host = _extract_hostname(candidate)
        attempts = 2 if (host and host == known_live) else 1
        for attempt in range(attempts):
            try:
                soup, final_url = _fetch_single(candidate)
                _mark_mirror_working(_extract_hostname(final_url) or host)
                return soup, final_url
            except RuntimeError as e:
                status = getattr(e, "status_code", 0)
                if status and status not in (403, 429) and status < 500:
                    logger.error(f"HTTP {status}: {candidate}")
                    raise
                last_error = e
                if attempt + 1 < attempts:
                    logger.debug(f"Retrying live mirror after transient error ({e}): {candidate}")
                    time.sleep(0.8)
                    continue
                logger.warning(f"Mirror failed ({e}): {candidate}")
                _mark_mirror_failed(host)

    raise last_error or RuntimeError("Website connection failed")


def _clean_topic_url(url: str) -> str:
    """Topic URL se query string, fragment, aur pagination hata dein."""
    parsed = urlparse(url)
    path = re.sub(r"/page/\d+/?$", "/", parsed.path)
    if not path.endswith("/"):
        path += "/"
    return urlunparse((parsed.scheme, parsed.netloc, path, "", "", ""))


def _get_provider_key(url: str) -> str | None:
    """URL ka provider key return karein (streamtape, doodstream, direct_mp4, etc.) ya None."""
    if not url or not isinstance(url, str):
        return None
    domain = _extract_hostname(url)
    if not domain:
        return None
    if domain.startswith("www."):
        domain = domain[4:]

    if any(_is_domain_match(domain, excl) for excl in EXCLUDED_STREAMING_DOMAINS):
        return None

    for provider, rules in STREAMING_PROVIDERS.items():
        for rule in rules:
            if _matches_provider_rule(domain, rule):
                return provider

    path_low = urlparse(url).path.lower()
    if path_low.endswith(".mp4"):
        return "direct_mp4"

    return None


_BLOCK_CONTAINER_TAGS = {"div", "section", "article", "main", "ul", "ol", "table", "tbody"}
_BLOCK_LEAF_TAGS = {"p", "h1", "h2", "h3", "h4", "h5", "h6", "li", "blockquote", "pre"}
_SECTION_BOILERPLATE_RE = re.compile(
    r"^(?:"
    r"watch(?:\s+(?:now|online|here|hd|video|links?))?"
    r"|play(?:\s+(?:now|online|here|video))?"
    r"|stream(?:ing)?(?:\s+links?)?"
    r"|download(?:\s*\(?zip\)?|\s+(?:links?|now|here|file|full))?"
    r"|(?:mirror|server|link|option|source|player|host|backup|part|quality)s?\s*(?:#?\d+)?"
    r"|(?:screenshots?|screens?|thumbs?|thumbnails?|preview|info|password|pass)"
    r"|(?:\d{3,4}p|hd|sd|full\s*hd|4k|uhd|fhd|mp4|mkv|zip)"
    r")$",
    re.I,
)


def _is_known_host_label(text: str) -> bool:
    """Return True when text is just a streaming provider or filelocker label (not a video title)."""
    low = re.sub(r"[\s:|\-\(\)#\d]+", "", (text or "").lower())
    if not low:
        return True
    for prov, rules in STREAMING_PROVIDERS.items():
        if low == prov or low.rstrip("s") == prov:
            return True
        for r in rules:
            r_clean = re.sub(r"[^a-z0-9]", "", r.split(".")[0].lower())
            if r_clean and (low == r_clean or low.rstrip("s") == r_clean):
                return True
    for dom in EXCLUDED_STREAMING_DOMAINS:
        d_clean = re.sub(r"[^a-z0-9]", "", dom.split(".")[0].lower())
        if d_clean and len(d_clean) >= 3 and low == d_clean:
            return True
    return low in {"lulu", "luluvideo", "luluvid", "lulustream", "filelocker", "directmp4"}


def _clean_section_heading(raw_text: str) -> str:
    """Normalize candidate sub-title text; return empty string for boilerplate/URLs/host labels."""
    clean = " ".join((raw_text or "").split()).strip(" :-•|»")
    if not clean or len(clean) < 3 or len(clean) > 180:
        return ""
    if "http://" in clean.lower() or "https://" in clean.lower():
        return ""
    if not re.search(r"[a-zA-Z]{2}", clean):
        return ""
    if _SECTION_BOILERPLATE_RE.match(clean):
        return ""
    if _is_known_host_label(clean):
        return ""
    return clean


def _canonical_provider_link_key(provider: str, url: str) -> str:
    """Build canonical dedup key so mirror aliases or escaped/unescaped titles don't duplicate videos."""
    try:
        parsed = urlparse(url)
        parts = [p for p in parsed.path.split("/") if p and p.lower() not in ("e", "v", "d", "f", "embed", "watch", "view", "play")]
        if provider in ("streamtape", "vidara", "streamfiles", "lplaygo", "doodstream", "streamwish", "filelions", "mixdrop") and parts and not parsed.query:
            code = re.sub(r"\.(?:html?|mp4)$", "", parts[0], flags=re.I)
            if len(code) >= 6:
                return f"{provider}:{code.lower()}"
        norm_path = unquote(parsed.path).rstrip("/").lower()
        return f"{provider}:{(parsed.netloc or '').lower()}{norm_path}?{parsed.query}"
    except Exception:
        return f"{provider}:{url}"


def _add_grouped_link(
    grouped: dict,
    candidate_url: str,
    post_url: str,
    seen_keys: set[str] | None = None,
) -> tuple[str | None, str | None]:
    full_url = urljoin(post_url, _clean_extracted_text_url(candidate_url))
    provider = _get_provider_key(full_url)
    if not provider:
        return None, None
    key = _canonical_provider_link_key(provider, full_url)
    if seen_keys is not None:
        if key in seen_keys:
            return None, None
        seen_keys.add(key)
    grouped.setdefault(provider, [])
    if full_url not in grouped[provider]:
        grouped[provider].append(full_url)
    return provider, full_url


def _iter_inline_events(node, post_url: str):
    """Yield ordered ('link', url) and ('heading', text) events from a BeautifulSoup scope."""
    buf: list[str] = []

    def _flush_buf():
        nonlocal buf
        joined = " ".join("".join(buf).split())
        buf = []
        if joined:
            return ("heading", joined)
        return None

    for child in node.children:
        name = getattr(child, "name", None)
        if name is None:
            txt = str(child)
            if txt:
                buf.append(txt)
            continue

        tag = name.lower()
        if tag == "br":
            ev = _flush_buf()
            if ev:
                yield ev
        elif tag == "a":
            ev = _flush_buf()
            if ev:
                yield ev
            for attr in ("href", "data-href"):
                val = child.get(attr)
                if val:
                    yield ("link", val)
        elif tag in ("iframe", "embed", "source", "video"):
            ev = _flush_buf()
            if ev:
                yield ev
            for attr in ("src", "data-src", "data-lazy-src"):
                val = child.get(attr)
                if val:
                    yield ("link", val)
        elif tag == "img":
            continue
        elif tag in _BLOCK_CONTAINER_TAGS or tag in _BLOCK_LEAF_TAGS:
            has_nested_blocks = tag in _BLOCK_CONTAINER_TAGS and bool(
                child.find(_BLOCK_CONTAINER_TAGS | _BLOCK_LEAF_TAGS)
            )
            ev = _flush_buf()
            if ev:
                yield ev
            if has_nested_blocks:
                yield from _iter_inline_events(child, post_url)
            else:
                yield from _iter_inline_events(child, post_url)
                ev2 = _flush_buf()
                if ev2:
                    yield ev2
        else:
            yield from _iter_inline_events(child, post_url)

    ev_end = _flush_buf()
    if ev_end:
        yield ev_end


def _extract_links_from_scope(
    scope,
    post_url: str,
    *,
    exclude_keys: set[str] | None = None,
) -> tuple[dict, list[dict], set[str]]:
    """
    BeautifulSoup tag/document se streaming links aur section-wise video groups nikaalein.
    Returns: (all_grouped, video_sections, seen_keys)
    """
    grouped: dict[str, list[str]] = {}
    sections: list[dict] = []
    seen_keys: set[str] = set(exclude_keys or ())
    cur_sec: dict | None = None
    pending_title = ""

    for ev_kind, ev_val in _iter_inline_events(scope, post_url):
        if ev_kind == "heading":
            heading = _clean_section_heading(ev_val)
            if heading:
                pending_title = heading
        elif ev_kind == "link":
            prov, full_url = _add_grouped_link(grouped, ev_val, post_url, seen_keys=seen_keys)
            if prov and full_url:
                if cur_sec is None or (pending_title and pending_title != cur_sec["title"] and cur_sec["grouped"]):
                    cur_sec = {"title": pending_title, "grouped": {}}
                    sections.append(cur_sec)
                elif pending_title and not cur_sec["title"]:
                    cur_sec["title"] = pending_title
                cur_sec["grouped"].setdefault(prov, [])
                if full_url not in cur_sec["grouped"][prov]:
                    cur_sec["grouped"][prov].append(full_url)

    # Catch any plain-text raw URLs strictly outside <a> tags (never re-scrape anchor display text)
    plain_chunks = [
        str(txt_node)
        for txt_node in scope.find_all(string=True)
        if not txt_node.find_parent(("a", "script", "style"))
    ]
    raw_text = " ".join(plain_chunks)
    for match in _URL_TEXT_RE.findall(raw_text):
        cleaned = _clean_extracted_text_url(match)
        prov, full_url = _add_grouped_link(grouped, cleaned, post_url, seen_keys=seen_keys)
        if prov and full_url and cur_sec is not None:
            already_seen = any(full_url in (s["grouped"].get(prov) or []) for s in sections)
            if not already_seen:
                cur_sec["grouped"].setdefault(prov, []).append(full_url)

    titled_sections = [s for s in sections if s.get("title") and s.get("grouped")]
    video_sections = titled_sections if len(titled_sections) >= 2 else []
    return grouped, video_sections, seen_keys


def _normalize_related_topic_url(candidate_url: str, post_url: str) -> tuple[str | None, str | None]:
    """Return (topic_id, normalized_live_mirror_url) for valid related site topics, excluding self-links."""
    full_url = urljoin(post_url, _clean_extracted_text_url(candidate_url))
    host = _extract_hostname(full_url)
    if not host or not any(_is_domain_match(host, d) for d in SITE_DOMAINS):
        return None, None
    parsed = urlparse(full_url)
    m = _TOPIC_ID_RE.search((parsed.path or "") + "/")
    if not m:
        return None, None
    tid = m.group(1)
    self_m = _TOPIC_ID_RE.search((urlparse(post_url).path or "") + "/")
    if self_m and self_m.group(1) == tid:
        return None, None
    base_parsed = urlparse(post_url)
    clean_path = re.sub(r"/page/\d+/?$", "/", parsed.path or "/")
    if not clean_path.endswith("/"):
        clean_path += "/"
    live_url = urlunparse((base_parsed.scheme or parsed.scheme or "https", base_parsed.netloc or parsed.netloc, clean_path, "", "", ""))
    return tid, live_url


def _extract_comment_extras(
    reply_nodes: list,
    post_url: str,
    main_seen_keys: set[str],
) -> tuple[dict, list[dict]]:
    """
    Page-1 non-quoted reply comments se:
      1. Naye unique streaming links (main post & quoted replies exclude karke)
      2. Related / previous site topic links (self-topic exclude karke, clickable links only)
    """
    comment_grouped: dict[str, list[str]] = {}
    seen_stream_keys: set[str] = set(main_seen_keys or ())
    related_topics: list[dict] = []
    seen_topic_ids: set[str] = set()

    for node in (reply_nodes or [])[:25]:
        clean_node = BeautifulSoup(str(node), "lxml")
        for bq in clean_node.find_all("blockquote"):
            bq.decompose()

        c_grouped, _, seen_stream_keys = _extract_links_from_scope(
            clean_node, post_url, exclude_keys=seen_stream_keys
        )
        for prov, urls in c_grouped.items():
            comment_grouped.setdefault(prov, [])
            for u in urls:
                if u not in comment_grouped[prov]:
                    comment_grouped[prov].append(u)

        for a in clean_node.find_all("a", href=True):
            tid, norm_url = _normalize_related_topic_url(a.get("href", ""), post_url)
            if tid and norm_url and tid not in seen_topic_ids:
                seen_topic_ids.add(tid)
                related_topics.append({"id": tid, "url": norm_url, "label": f"Topic #{tid}"})

        plain_chunks = [
            str(txt_node)
            for txt_node in clean_node.find_all(string=True)
            if not txt_node.find_parent(("a", "script", "style"))
        ]
        for match in _URL_TEXT_RE.findall(" ".join(plain_chunks)):
            tid, norm_url = _normalize_related_topic_url(match, post_url)
            if tid and norm_url and tid not in seen_topic_ids:
                seen_topic_ids.add(tid)
                related_topics.append({"id": tid, "url": norm_url, "label": f"Topic #{tid}"})

    return comment_grouped, related_topics


def _extract_streaming_links(soup: BeautifulSoup, post_url: str) -> tuple[dict, list[dict], dict, list[dict]]:
    """
    Post page se main streaming links + multi-section groups + page-1 comment extras nikaalein.
    Returns: (all_grouped, video_sections, comment_all_grouped, related_topics)
    """
    comments = soup.find_all("div", attrs={"data-role": "commentContent"})
    if comments:
        grouped, sections, main_seen_keys = _extract_links_from_scope(comments[0], post_url)
        comment_grouped, related_topics = _extract_comment_extras(comments[1:], post_url, main_seen_keys)
        return grouped, sections, comment_grouped, related_topics

    main_scope = soup.find("main") or soup.find("div", id="ipsLayout_mainArea") or soup
    grouped, sections, _ = _extract_links_from_scope(main_scope, post_url)
    return grouped, sections, {}, []


def has_post_actionable_content(details: dict | None) -> bool:
    """Return True if post has any main stream link, comment stream link, or related topic link."""
    if not details:
        return False
    return bool(
        details.get("streaming_links")
        or details.get("all_grouped")
        or details.get("comment_streaming_links")
        or details.get("comment_all_grouped")
        or details.get("related_topics")
    )


def _select_sections_by_priority(sections: list[dict], priority: list) -> list[dict]:
    """Har video section ke liye caller ke priority order ke hisaab se best provider links select karein."""
    selected: list[dict] = []
    for sec in sections or []:
        sec_grouped = _copy_grouped_links(sec.get("grouped") or {})
        prov, links = _select_links_by_priority(sec_grouped, priority)
        if links:
            selected.append({
                "title": sec.get("title") or "",
                "provider": prov,
                "links": links,
                "grouped": sec_grouped,
            })
    return selected


def _select_links_by_priority(grouped: dict, priority: list) -> tuple[str | None, list]:
    """
    Priority order ke hisaab se links select karein.
    Agar priority wala provider nahi mila, toh next provider try karega (fallback).
    MAX_LINKS_PER_POST <= 0 hone par selected provider ke saare links return hote hain.
    """
    if not grouped:
        return None, []

    def _apply_cap(items: list) -> list:
        if MAX_LINKS_PER_POST and MAX_LINKS_PER_POST > 0:
            return items[:MAX_LINKS_PER_POST]
        return list(items)

    for provider in priority:
        if provider in grouped and grouped[provider]:
            return provider, _apply_cap(grouped[provider])

    for provider, links in grouped.items():
        if links:
            return provider, _apply_cap(links)

    return None, []


def _shorten_forum_name(raw_name: str | None, max_len: int = 28) -> str:
    """Forum name ko clean aur short readable label mein badlein."""
    if not raw_name:
        return ""
    s = re.sub(r"[^\w\s/&|+\-.]", " ", raw_name)
    s = re.sub(r"\([^)]*\)", " ", s)
    s = re.sub(r"\bvideoz\b", "Videos", s, flags=re.I)
    s = re.sub(r"\bvideoss\b", "Videos", s, flags=re.I)
    s = re.sub(r"\bmoviess\b", "Movies", s, flags=re.I)
    s = re.sub(r"\bhd\s*/\s*sd\b", " ", s, flags=re.I)
    s = re.sub(r"\s*(?:/|and)\s*pics?\b", " ", s, flags=re.I)
    s = re.sub(r"\b(?:section|here)\b\.?", " ", s, flags=re.I)
    s = " ".join(s.split()).strip(" /-|")
    if not s:
        s = " ".join(raw_name.split())
    if len(s) > max_len:
        s = s[: max_len - 1].rstrip() + "…"
    return s


def _extract_forum_name(soup: BeautifulSoup) -> str | None:
    """Topic page ke breadcrumb se leaf forum name nikaalein."""
    bc = soup.select_one("nav.ipsBreadcrumb") or soup
    links = bc.find_all("a", href=re.compile(r"/forum/", re.I))
    if not links:
        return None
    raw = " ".join(links[-1].get_text(" ", strip=True).split())
    cleaned = _shorten_forum_name(raw)
    return cleaned or None


def _extract_post_datetime_ist(soup: BeautifulSoup):
    """Topic page ke first post se upload datetime (IST) nikaalein."""
    first_post = soup.select_one("article.cPost, div.cPost, [data-role='comment']") or soup
    time_el = first_post.find("time")
    if not time_el:
        return None
    dt = parse_iso_to_ist(time_el.get("datetime"))
    if dt is not None:
        return dt
    return parse_relative_to_ist(time_el.get_text(strip=True))


# ===============================================================
# TITLE + MULTI-CANDIDATE THUMBNAIL PIPELINE
# ===============================================================

def _extract_title(soup: BeautifulSoup) -> str:
    """Post ka title nikaalein (h1 ya <title> se)."""
    title = None
    h1 = soup.find("h1")
    if h1:
        h1_text = " ".join(h1.get_text(" ", strip=True).split())
        if h1_text:
            title = h1_text
    if not title and soup.title:
        title_text = " ".join(soup.title.get_text(" ", strip=True).split())
        if title_text:
            title = re.sub(r"\s*[-|]\s*DropMMS.*$", "", title_text, flags=re.I).strip()

    if not title:
        return "Untitled Post"

    title = re.sub(r"^(Topic:\s*|Post:\s*)", "", title, flags=re.I).strip()

    if len(title) > MAX_TITLE_LENGTH:
        title = title[:MAX_TITLE_LENGTH].rstrip() + "..."
    return title


def _is_valid_thumb_url(src: str | None) -> bool:
    """Filter out spacer, emoticon, data URI, logos, aur avatar images."""
    if not src or not isinstance(src, str):
        return False
    low = src.strip().lower()
    if not low or low.startswith("data:"):
        return False
    return not any(tok in low for tok in _THUMB_BLACKLIST)


def _clean_highres_image_url(url: str) -> str:
    """Thumbnail / scaled image-host URLs ko original high-res URL mein convert karein."""
    if not url or not isinstance(url, str):
        return url

    cleaned = url.strip()
    cleaned = re.sub(r"\.thumb\.(jpg|jpeg|png|webp)(\.[a-f0-9]+)?$", r".\1", cleaned, flags=re.I)
    cleaned = re.sub(r"\.thumb\.", ".", cleaned, flags=re.I)

    if "pixhost.to/thumbs/" in cleaned:
        cleaned = cleaned.replace("/thumbs/", "/images/")
        cleaned = re.sub(r"https?://t(\d+)\.pixhost\.to", r"https://img\1.pixhost.to", cleaned)

    if "imgbox.com" in cleaned and "thumbs" in cleaned:
        cleaned = cleaned.replace("thumbs", "images").replace("_t.", "_o.")

    if "postimg.cc" in cleaned and "/t/" in cleaned:
        cleaned = cleaned.replace("/t/", "/")

    cleaned = re.sub(r"-\d+x\d+\.(jpg|jpeg|png|webp)$", r".\1", cleaned, flags=re.I)
    return cleaned


def _extract_thumbnail_candidates(soup: BeautifulSoup, post_url: str) -> list[str]:
    """Post se saare valid thumbnail candidates priority order mein extract karein."""
    candidates: list[str] = []
    seen: set[str] = set()

    def add_candidate(raw_url: str | None) -> None:
        if not _is_valid_thumb_url(raw_url):
            return
        cleaned = _clean_highres_image_url(raw_url)  # type: ignore[arg-type]
        full = urljoin(post_url, cleaned)
        if full.startswith(("http://", "https://")) and _is_valid_thumb_url(full) and full not in seen:
            seen.add(full)
            candidates.append(full)

    comments = soup.find_all("div", attrs={"data-role": "commentContent"})
    scopes = [comments[0]] if comments else []
    viewer_candidates: list[str] = []
    seen_viewers: set[str] = set()

    def add_viewer_candidate(raw_url: str | None) -> None:
        if not _is_valid_thumb_url(raw_url):
            return
        cleaned = _clean_highres_image_url(raw_url)  # type: ignore[arg-type]
        full = urljoin(post_url, cleaned)
        if full.startswith(("http://", "https://")) and _is_valid_thumb_url(full) and full not in seen and full not in seen_viewers:
            seen_viewers.add(full)
            viewer_candidates.append(full)

    for post_body in scopes:
        # 1. Direct CDN <img> attributes first (so HTML viewer links never starve direct images)
        for img in post_body.find_all("img", class_=re.compile(r"ipsImage", re.I)):
            for attr in ("data-highres", "data-src", "data-original", "data-lazy-src", "data-image", "src"):
                add_candidate(img.get(attr))
            parent = img.parent
            if parent and parent.name == "a" and parent.get("href"):
                add_viewer_candidate(parent["href"])

        for img in post_body.find_all("img"):
            for attr in ("data-highres", "data-src", "data-original", "data-lazy-src", "data-image", "src"):
                add_candidate(img.get(attr))
            parent = img.parent
            if parent and parent.name == "a" and parent.get("href"):
                add_viewer_candidate(parent["href"])

        # 2. IPS attachment links & external image-host viewer links as fallback
        for a in post_body.find_all("a", class_=re.compile(r"ipsAttachLink", re.I)):
            add_viewer_candidate(a.get("href"))

        for a in post_body.find_all("a", href=True):
            href = a["href"].strip()
            low_href = href.lower().split("?")[0]
            if low_href.endswith((".jpg", ".jpeg", ".png", ".webp", ".bmp")):
                add_viewer_candidate(href)
            elif any(ih in low_href for ih in _IMAGE_HOST_KEYWORDS):
                add_viewer_candidate(href)

    # 3. Append viewer fallback links after all direct CDN image candidates
    for vc in viewer_candidates:
        if vc not in seen:
            seen.add(vc)
            candidates.append(vc)

    # 4. Meta tags fallback (og:image / twitter:image)
    for attrs in ({"property": "og:image"}, {"name": "og:image"}, {"name": "twitter:image"}):
        meta = soup.find("meta", attrs=attrs)
        if meta and meta.get("content"):
            add_candidate(meta["content"])

    return candidates


def is_valid_image_bytes(data: bytes) -> bool:
    """Verify magic bytes taaki HTML error pages ya broken files image na maani jayein."""
    if not data or len(data) < 512:
        return False
    prefix = data[:32].strip()
    if prefix.startswith(b"<") or b"<!doc" in prefix.lower() or b"<html" in prefix.lower():
        return False
    if data[:3] == b"\xff\xd8\xff":
        return True
    if data[:8] == b"\x89PNG\r\n\x1a\n":
        return True
    if data[:4] == b"RIFF" and len(data) >= 12 and data[8:12] == b"WEBP":
        return True
    if data[:6] in (b"GIF87a", b"GIF89a"):
        return True
    if data[:2] == b"BM":
        return True
    return False


def is_valid_thumbnail_image(data: bytes, min_width: int = 100, min_height: int = 100) -> bool:
    """Pillow se verify karein ki image tiny icon/avatar se badi hai."""
    if not data or len(data) < 512:
        return False
    if not HAS_PILLOW or Image is None:
        return True
    try:
        with Image.open(io.BytesIO(data)) as im:
            w, h = im.size
            if w < min_width and h < min_height:
                logger.info(f"Rejected tiny candidate thumbnail ({w}x{h} px)")
                return False
            return True
    except Exception:
        return True


def optimize_image_for_telegram(data: bytes) -> bytes:
    """Very tall vertical images ko dark padding dekar Telegram chat crop hone se bachayein."""
    if not HAS_PILLOW or Image is None:
        return data
    try:
        with Image.open(io.BytesIO(data)) as im:
            w, h = im.size
            if w > 0 and (h / w) > 1.7:
                im = im.convert("RGB")
                target_w = int(h * 0.67)
                pad_left = max(0, (target_w - w) // 2)
                new_im = Image.new("RGB", (target_w, h), (18, 18, 18))
                new_im.paste(im, (pad_left, 0))
                out_buf = io.BytesIO()
                new_im.save(out_buf, format="JPEG", quality=92)
                optimized = out_buf.getvalue()
                if len(optimized) <= _MAX_THUMB_BYTES:
                    return optimized
            return data
    except Exception as e:
        logger.debug(f"Image optimization note: {e}")
        return data


def _resolve_image_viewer_url(viewer_url: str, html_text: str) -> str | None:
    """Image-host viewer webpage se direct image URL extract karein."""
    try:
        soup = BeautifulSoup(html_text, _BS_PARSER)
        for attrs in ({"property": "og:image"}, {"name": "og:image"}, {"name": "twitter:image"}):
            tag = soup.find("meta", attrs=attrs)
            if tag and tag.get("content"):
                c = tag["content"].strip()
                if _is_valid_thumb_url(c) and c.lower().split("?")[0].endswith((".jpg", ".jpeg", ".png", ".webp")):
                    return urljoin(viewer_url, c)

        main_img = (
            soup.find("img", class_=re.compile(r"\b(pic|img|centred|main-image|main_image)\b", re.I))
            or soup.find("img", id=re.compile(r"^(main-image|image|show_image|img_obj|pic)$", re.I))
        )
        if main_img and main_img.get("src") and _is_valid_thumb_url(main_img["src"]):
            return urljoin(viewer_url, main_img["src"].strip())

        for img in soup.find_all("img", src=True):
            src = img["src"].strip()
            if src.lower().split("?")[0].endswith((".jpg", ".jpeg", ".png", ".webp")) and _is_valid_thumb_url(src):
                return urljoin(viewer_url, src)
    except Exception:
        pass
    return None


def _thumb_root_domain(host: str) -> str:
    """Hostname se normalized root domain nikaalein (multi-part TLD guard ke saath)."""
    parts = [p for p in host.split(".") if p]
    if len(parts) <= 2:
        return host
    if len(parts) >= 3 and parts[-2] in ("co", "com", "net", "org", "edu", "gov") and len(parts[-1]) == 2:
        return ".".join(parts[-3:])
    return ".".join(parts[-2:])


def _is_thumb_host_blocked(url: str) -> bool:
    """Recently failed image host ya multi-strike root domain ko fast-skip karein."""
    host = _extract_hostname(url)
    if not host:
        return False
    root = _thumb_root_domain(host)
    now = time.monotonic()
    with _thumb_cache_lock:
        ts = _failed_thumb_hosts.get(host)
        if ts is not None:
            if (now - ts) < _THUMB_FAIL_TTL:
                return True
            _failed_thumb_hosts.pop(host, None)
        root_entry = _failed_thumb_roots.get(root)
        if root_entry is not None:
            strikes, rts = root_entry
            if (now - rts) >= _THUMB_FAIL_TTL:
                _failed_thumb_roots.pop(root, None)
            elif strikes >= _THUMB_ROOT_STRIKES:
                return True
    return False


def _record_thumb_host_result(url: str, ok: bool) -> None:
    """Image host success/failure track karein taaki dead CDNs par 96s waste na ho."""
    host = _extract_hostname(url)
    if not host:
        return
    root = _thumb_root_domain(host)
    now = time.monotonic()
    with _thumb_cache_lock:
        if ok:
            _failed_thumb_hosts.pop(host, None)
            _failed_thumb_roots.pop(root, None)
            return
        _failed_thumb_hosts[host] = now
        # Bare HTML viewer host (e.g. imagetwist.com) failures should not block img*.imagetwist.com CDNs
        if host == root:
            return
        prev = _failed_thumb_roots.get(root)
        if prev is None or (now - prev[1]) >= _THUMB_FAIL_TTL:
            _failed_thumb_roots[root] = (1, now)
        else:
            _failed_thumb_roots[root] = (prev[0] + 1, now)


def _fetch_thumb_url(url: str, referer: str | None = None):
    """Fast zero-retry thumbnail fetch with fail-TTL host tracking & 403 TLS recovery."""
    if _is_thumb_host_blocked(url):
        return None
    req_headers = {"Referer": referer} if referer else None
    try:
        resp = _http_get(
            url,
            headers=req_headers,
            timeout=_THUMB_READ_TIMEOUT,
            connect_timeout=_THUMB_CONNECT_TIMEOUT,
            allow_proxy=False,
            use_thumb_session=True,
            antibot_fallback=False,
        )
    except Exception as e:
        _record_thumb_host_result(url, False)
        logger.debug(f"Thumbnail fetch error for {url}: {e}")
        return None

    if resp.status_code in (403, 429):
        cf_headers = dict(HEADERS)
        if referer:
            cf_headers["Referer"] = referer
        cf_resp = _try_cf_get(url, cf_headers, timeout=_THUMB_READ_TIMEOUT, use_proxy=False)
        if cf_resp is not None and cf_resp.status_code == 200 and cf_resp.content:
            return cf_resp
        _record_thumb_host_result(url, False)
        return None

    if resp.status_code >= 500:
        _record_thumb_host_result(url, False)
        return None
    return resp


def download_image_bytes(image_url: str, referer: str | None = None) -> bytes | None:
    """
    Thumbnail URL ko memory mein download karke validate aur optimize karein.
    Agar viewer HTML page mile toh direct image URL resolve karke dubara fetch karega.
    """
    if not image_url or not isinstance(image_url, str):
        return None

    try:
        resp = _fetch_thumb_url(image_url, referer=referer)
        if resp is None or resp.status_code != 200 or not resp.content:
            return None

        if len(resp.content) <= _MAX_THUMB_BYTES and is_valid_image_bytes(resp.content):
            if is_valid_thumbnail_image(resp.content):
                _record_thumb_host_result(image_url, True)
                return optimize_image_for_telegram(resp.content)
            return None

        content_type = resp.headers.get("Content-Type", "").lower()
        if "text/html" in content_type or resp.content[:1] == b"<":
            direct_url = _resolve_image_viewer_url(image_url, resp.text)
            if direct_url and direct_url != image_url:
                direct_resp = _fetch_thumb_url(direct_url, referer=image_url)
                if (
                    direct_resp is not None
                    and direct_resp.status_code == 200
                    and len(direct_resp.content) <= _MAX_THUMB_BYTES
                    and is_valid_image_bytes(direct_resp.content)
                    and is_valid_thumbnail_image(direct_resp.content)
                ):
                    _record_thumb_host_result(direct_url, True)
                    _record_thumb_host_result(image_url, True)
                    return optimize_image_for_telegram(direct_resp.content)
    except Exception as e:
        logger.debug(f"Could not download thumbnail bytes from {image_url}: {e}")
    return None


# ===============================================================
# PUBLIC FUNCTIONS
# ===============================================================

def _extract_candidate_title(a_tag) -> str:
    """<a> tag se clean post title nikaalein; timestamp/navigation links ignore karein."""
    attr_title = " ".join((a_tag.get("title") or "").split())
    text_title = " ".join(a_tag.get_text(" ", strip=True).split())

    low_attr = attr_title.lower()
    if low_attr.startswith(("go to ", "view ", "jump to ")):
        attr_title = ""

    if text_title and _RELATIVE_TIME_RE.match(text_title):
        text_title = ""

    if attr_title and (not text_title or len(attr_title) >= len(text_title)):
        return attr_title
    return text_title


def _build_forum_page_url(forum_url: str, page: int = 1) -> str:
    """Forum URL ko pagination aur start_date descending sort ke saath normalize karein."""
    parsed = urlparse(forum_url)
    path = re.sub(r"/page/\d+/?$", "/", parsed.path)
    if not path.endswith("/"):
        path += "/"
    if page > 1:
        path = f"{path}page/{page}/"

    qs = parse_qs(parsed.query, keep_blank_values=False)
    qs.pop("page", None)
    qs["sortby"] = ["forums_topics.start_date"]
    qs["sortdirection"] = ["desc"]
    query = urlencode(qs, doseq=True)
    return urlunparse((parsed.scheme or "https", parsed.netloc, path, "", query, ""))


def _is_pinned_card(container) -> bool:
    """Detect pinned/sticky topic cards taaki old pinned posts filter scan na rokein."""
    if not container:
        return False
    if container.has_attr("data-pinned"):
        return True
    classes = " ".join(container.get("class") or []).lower()
    if "pinned" in classes or "sticky" in classes:
        return True
    if container.find(class_=re.compile(r"fa-thumb-tack|pinned|ipsBadge_pinned", re.I)):
        return True
    return container.find(attrs={"title": re.compile(r"\bpinned\b", re.I)}) is not None


def _extract_card_timestamp_ist(container):
    """Topic card ke <time datetime=...> ya fallback relative text se IST datetime nikaalein."""
    if not container:
        return None
    time_elem = None
    for t in container.find_all("time"):
        if not t.find_parent(class_=re.compile(r"ipsDataItem_lastPoster", re.I)):
            time_elem = t
            break
    if time_elem is None:
        time_elem = container.find("time")
    if time_elem is None:
        return None

    dt = parse_iso_to_ist(time_elem.get("datetime"))
    if dt is not None:
        return dt
    return parse_relative_to_ist(time_elem.get_text(strip=True))


def _extract_card_thumb_url(card, resolved_url: str) -> str | None:
    """Extract forum grid card poster (.tthumbGridview_img or VideMMS .tthumb_gal_item_img img) as fallback."""
    if not card:
        return None
    thumb_div = card.select_one(".tthumbGridview_img")
    if thumb_div:
        raw = (thumb_div.get("data-background-src") or "").strip()
        if not raw:
            style = str(thumb_div.get("style") or "")
            m = re.search(r"url\(['\"]?([^'\")]+)", style)
            raw = m.group(1).strip() if m else ""
        if raw and _is_valid_thumb_url(raw):
            return _clean_highres_image_url(urljoin(resolved_url, raw))
    gal_img = card.select_one(".tthumb_gal_item_img img")
    if gal_img:
        raw = (gal_img.get("data-src") or gal_img.get("src") or "").strip()
        if raw and _is_valid_thumb_url(raw):
            return _clean_highres_image_url(urljoin(resolved_url, raw))
    return None


def _extract_forum_items_from_soup(soup: BeautifulSoup, resolved_url: str) -> list[dict]:
    """
    Forum page se structured topic items extract karein (title, url, dt_ist, is_pinned).
    tthumb_grid_item + classic ipsDataItem + anchor fallback sabhi handle karta hai.
    """
    items: list[dict] = []
    seen: set[str] = set()

    cards = soup.select("div.tthumb_grid_item")
    if not cards:
        cards = soup.find_all(
            ["li", "div", "article", "tr"],
            class_=re.compile(r"\b(ipsDataItem|cForumRow|cTopic)\b", re.I),
        )

    for card in cards:
        if card.find_parent(["aside", "header", "footer"]) or card.find_parent(id="ipsLayout_sidebar"):
            continue

        title_container = (
            card.find(class_=re.compile(r"tthumb_gal_title|ipsDataItem_title|ipsType_break|cForumRow_title", re.I))
            or card.find("h4")
        )
        link_elem = None
        if title_container:
            link_elem = title_container.find("a", href=re.compile(r"/topic/", re.I))
        if link_elem is None:
            for cand_a in card.find_all("a", href=re.compile(r"/topic/", re.I)):
                if _extract_candidate_title(cand_a):
                    link_elem = cand_a
                    break
        if link_elem is None:
            link_elem = card.find("a", href=re.compile(r"/topic/", re.I))
        if link_elem is None:
            continue

        full_url = urljoin(resolved_url, link_elem["href"].strip())
        if not is_valid_dropmms_url(full_url) or not is_topic_url(full_url):
            continue

        clean_url = _clean_topic_url(full_url)
        if clean_url in seen:
            continue
        seen.add(clean_url)

        title = _extract_candidate_title(link_elem) or "Untitled Post"
        item = {
            "title": title,
            "url": clean_url,
            "dt_ist": _extract_card_timestamp_ist(card),
            "is_pinned": _is_pinned_card(card),
        }
        card_thumb = _extract_card_thumb_url(card, resolved_url)
        if card_thumb:
            item["card_thumb"] = card_thumb
        items.append(item)

    if items:
        return items

    # Fallback: general anchor scan (jab unknown theme ho)
    posts_by_url: dict[str, dict] = {}
    for a in soup.find_all("a", href=True):
        if a.find_parent(["aside", "header", "footer"]) or a.find_parent(id="ipsLayout_sidebar"):
            continue
        full_url = urljoin(resolved_url, a["href"].strip())
        if not is_valid_dropmms_url(full_url) or not is_topic_url(full_url):
            continue
        clean_url = _clean_topic_url(full_url)
        cand_title = _extract_candidate_title(a)
        if clean_url not in posts_by_url:
            parent_card = a.find_parent(["li", "div", "article", "tr"])
            posts_by_url[clean_url] = {
                "title": cand_title or "Untitled Post",
                "url": clean_url,
                "dt_ist": _extract_card_timestamp_ist(parent_card),
                "is_pinned": _is_pinned_card(parent_card),
            }
        else:
            existing = posts_by_url[clean_url]["title"]
            if cand_title and (existing == "Untitled Post" or len(cand_title) > len(existing)):
                posts_by_url[clean_url]["title"] = cand_title

    return list(posts_by_url.values())


def get_post_links_from_forum(forum_url: str, limit: int = 5) -> list:
    """
    Forum page se latest upload links nikaalein (start_date descending order mein).
    Returns: list of {"title": ..., "url": ...}
    """
    sorted_url = _build_forum_page_url(forum_url, page=1)
    soup, resolved_url = _fetch_soup(sorted_url)
    items = _extract_forum_items_from_soup(soup, resolved_url)
    non_pinned = [it for it in items if not it["is_pinned"]] or items
    return [{"title": it["title"], "url": it["url"]} for it in non_pinned[:limit]]


def _extract_total_pages(soup: BeautifulSoup | None) -> int | None:
    """Forum pagination se total pages count nikaalein (agar ipsPagination mile)."""
    if soup is None:
        return None
    pages: list[int] = []
    for ul in soup.select("ul.ipsPagination"):
        dp = ul.get("data-pages")
        if dp and str(dp).isdigit():
            pages.append(int(dp))
        for a in ul.select("a[data-page]"):
            val = a.get("data-page")
            if val and str(val).isdigit():
                pages.append(int(val))
    return max(pages) if pages else None


def _page_oldest_dt(items: list[dict]):
    """Page ke non-pinned items mein se sabse purana timestamp return karein."""
    dts = [it["dt_ist"] for it in items if not it["is_pinned"] and it["dt_ist"] is not None]
    return min(dts) if dts else None


def split_search_terms(raw_query: str) -> tuple[str, list[str]]:
    """
    Separate positive search terms (preserving "exact phrases") from -excluded keywords.
    Returns: (ips_query_str, exclude_words_lower)
    """
    text = (raw_query or "").strip()
    if not text:
        return "", []
    # Tokenize keeping quoted phrases intact (including -"phrase" exclusions)
    tokens = re.findall(r'-?"[^"]+"|\S+', text)
    pos_tokens: list[str] = []
    excludes: list[str] = []
    for tok in tokens:
        if tok.startswith("-") and len(tok) > 1:
            ex = tok[1:].strip('"').strip().lower()
            if ex:
                excludes.append(ex)
        else:
            pos_tokens.append(tok)
    return " ".join(pos_tokens).strip(), excludes


def _extract_search_items_from_soup(soup: BeautifulSoup, resolved_url: str) -> list[dict]:
    """Parse native IPS /search/ result rows into normalized post item dicts."""
    items: list[dict] = []
    seen_ids: set[str] = set()
    rows = soup.select('li[data-role="activityItem"], ol.ipsStream li.ipsStreamItem')
    for row in rows:
        link = row.select_one('h2.ipsStreamItem_title a[href*="/topic/"]') or row.select_one('a[href*="/topic/"]')
        if not link:
            continue
        href = (link.get("href") or "").strip()
        if not href:
            continue
        full_url = _clean_topic_url(urljoin(resolved_url, href))
        ckey = _post_cache_key(full_url)
        if ckey in seen_ids:
            continue
        seen_ids.add(ckey)

        title = " ".join(link.get_text(" ", strip=True).split()) or _extract_candidate_title(link)
        if not title:
            continue

        forum_a = row.select_one('p.ipsStreamItem_status a[href*="/forum/"]')
        forum_name = _shorten_forum_name(" ".join(forum_a.get_text(" ", strip=True).split())) if forum_a else None

        dt_ist = None
        time_el = row.find("time")
        if time_el and time_el.get("datetime"):
            dt_ist = parse_iso_to_ist(time_el.get("datetime"))
        if dt_ist is None:
            raw_ts = row.get("data-timestamp")
            if raw_ts and str(raw_ts).isdigit():
                try:
                    dt_ist = parse_iso_to_ist(datetime.fromtimestamp(int(raw_ts), tz=timezone.utc).isoformat())
                except Exception:
                    dt_ist = None
        if dt_ist is None and time_el:
            dt_ist = parse_relative_to_ist(time_el.get_text(strip=True))

        items.append({
            "title": title,
            "url": full_url,
            "dt_ist": dt_ist,
            "forum_name": forum_name,
            "is_pinned": False,
        })
    return items


def search_site_topics(
    query: str,
    *,
    node_ids: list[str] | None = None,
    search_in: str = "titles",
    match_mode: str = "and",
    sortby: str = "newest",
    start_dt: datetime | None = None,
    end_dt: datetime | None = None,
    exclude_words: list[str] | None = None,
    limit: int = 50,
    max_pages: int = 12,
    exclude_url_fn=None,
    on_progress=None,
    cancel_check=None,
) -> dict:
    """
    Native IPS /search/ engine wrapper across one forum, multiple forums (nodes=2,20), or whole site.
    Returns: {"posts": [...], "pages_scanned": int, "total_pages": int | None, "truncated": bool, "cancelled": bool}
    """
    pos_query, parsed_excludes = split_search_terms(query)
    if not pos_query:
        return {"posts": [], "pages_scanned": 0, "total_pages": 0, "truncated": False, "cancelled": False}

    all_excludes = list(dict.fromkeys([e.lower() for e in (exclude_words or []) if e] + parsed_excludes))
    clean_nodes = [str(n).strip() for n in (node_ids or []) if str(n).strip().isdigit()]
    search_in_norm = "titles" if search_in == "titles" else "all"
    is_exact = (match_mode or "").strip().lower() == "exact"
    exact_phrase = pos_query.strip('"').strip().lower() if is_exact else ""
    if is_exact and exact_phrase:
        ips_query = f'"{exact_phrase}"'
        match_norm = "and"
    else:
        ips_query = pos_query
        match_norm = "or" if match_mode == "or" else "and"
    sort_norm = "relevancy" if sortby == "relevancy" else "newest"
    eff_max_pages = min(max(1, int(max_pages)), max(MAX_RANGE_PAGES, ADMIN_MAX_RANGE_PAGES))
    has_limit = bool(limit and int(limit) > 0)

    params: dict[str, str] = {
        "q": ips_query,
        "type": "forums_topic",
        "search_and_or": match_norm,
        "sortby": sort_norm,
    }
    if search_in_norm == "titles":
        params["search_in"] = "titles"
    if clean_nodes:
        params["nodes"] = ",".join(clean_nodes)
    if start_dt is not None:
        # Pad 1 day back server-side to avoid TZ mismatch; enforce exact IST boundary client-side
        params["start_after"] = str(max(0, int(start_dt.timestamp()) - 86400))
    if end_dt is not None:
        params["start_before"] = str(int(end_dt.timestamp()) + 86400)

    matched: list[dict] = []
    seen_keys: set[str] = set()
    pages_scanned = 0
    total_pages: int | None = None
    truncated = False
    cancelled = False

    raw_origin = _working_mirror or BASE_URL
    base_origin = (
        raw_origin.strip("/").split("/")[0]
        if "://" not in raw_origin
        else (_extract_hostname(raw_origin) or _extract_hostname(BASE_URL))
    )
    base_search_url = f"https://{base_origin}/search/"

    for page_num in range(1, eff_max_pages + 1):
        if cancel_check and cancel_check():
            cancelled = True
            break
        if on_progress:
            try:
                on_progress(page_num, len(matched), total_pages or eff_max_pages)
            except Exception:
                pass

        p = dict(params)
        if page_num > 1:
            p["page"] = str(page_num)
        url = f"{base_search_url}?{urlencode(p)}"
        soup, resolved_url = _fetch_soup(url)
        pages_scanned += 1
        if total_pages is None:
            total_pages = _extract_total_pages(soup)

        page_items = _extract_search_items_from_soup(soup, resolved_url)
        if not page_items:
            break

        new_raw_on_page = 0
        for it in page_items:
            ckey = _post_cache_key(it["url"])
            if ckey in seen_keys:
                continue
            seen_keys.add(ckey)
            new_raw_on_page += 1

            t_low = (it.get("title") or "").lower()
            if is_exact and exact_phrase and search_in_norm == "titles" and exact_phrase not in t_low:
                continue
            if all_excludes and any(ex in t_low for ex in all_excludes):
                continue

            dt_val = it.get("dt_ist")
            if start_dt is not None and dt_val is not None and dt_val < start_dt:
                continue
            if end_dt is not None and dt_val is not None and dt_val > end_dt:
                continue
            if (start_dt is not None or end_dt is not None) and dt_val is None:
                continue

            if exclude_url_fn and exclude_url_fn(it["url"]):
                continue

            matched.append(it)
            if has_limit and len(matched) >= int(limit):
                truncated = True
                break

        if truncated:
            break
        if total_pages is not None and page_num >= total_pages:
            break
        if total_pages is None and (len(page_items) < 25 or new_raw_on_page == 0):
            break

    if not truncated and total_pages is not None and pages_scanned < total_pages and pages_scanned >= eff_max_pages:
        truncated = True

    return {
        "posts": matched,
        "pages_scanned": pages_scanned,
        "total_pages": total_pages,
        "truncated": truncated,
        "cancelled": cancelled,
    }


def get_filtered_forum_posts(
    forum_url: str,
    filter_spec: FilterSpec,
    on_progress=None,
    cancel_check=None,
) -> dict:
    """
    Forum pages ko start_date descending order mein scan karke FilterSpec ke hisaab se posts nikaalein.
    Search queries ke liye native IPS /search/?nodes=<id> use karta hai (fast + archive-complete).
    Purani date ranges ke liye Binary Search se seedha target page par jump karta hai.
    Returns: {"posts": [...], "pages_scanned": int, "truncated": bool, "cancelled": bool}
    """
    if filter_spec.kind == "search" and (filter_spec.query or "").strip():
        m_fid = _FORUM_ID_RE.search(forum_url or "")
        if m_fid:
            try:
                res = search_site_topics(
                    filter_spec.query,
                    node_ids=[m_fid.group(1)],
                    search_in="titles",
                    match_mode="and",
                    sortby="newest",
                    start_dt=filter_spec.start_dt,
                    end_dt=filter_spec.end_dt,
                    limit=filter_spec.limit,
                    max_pages=min(max(1, filter_spec.max_pages), 15),
                    on_progress=on_progress,
                    cancel_check=cancel_check,
                )
                return {
                    "posts": res["posts"],
                    "pages_scanned": res["pages_scanned"],
                    "truncated": res["truncated"],
                    "cancelled": res["cancelled"],
                }
            except Exception as e:
                logger.warning(f"Native IPS search failed for forum {m_fid.group(1)} ({e}); falling back to page scan.")
    matched: list[dict] = []
    seen: set[str] = set()
    page_cache: dict[int, list[dict]] = {}
    pages_fetched = 0
    truncated = False
    cancelled = False
    consecutive_older = 0
    max_pages = min(max(1, filter_spec.max_pages), max(MAX_RANGE_PAGES, ADMIN_MAX_RANGE_PAGES))

    def _get_page(p: int) -> tuple[list[dict], BeautifulSoup | None]:
        nonlocal pages_fetched
        if p in page_cache:
            return page_cache[p], None
        page_url = _build_forum_page_url(forum_url, page=p)
        soup, resolved_url = _fetch_soup(page_url)
        items = _extract_forum_items_from_soup(soup, resolved_url)
        page_cache[p] = items
        pages_fetched += 1
        return items, soup

    def _report(page_num: int, total_p: int) -> None:
        if on_progress:
            try:
                on_progress(page_num, len(matched), total_p)
            except Exception:
                pass

    if cancel_check and cancel_check():
        return {"posts": [], "pages_scanned": 0, "truncated": False, "cancelled": True}

    _report(1, max_pages)
    p1_items, p1_soup = _get_page(1)
    if not p1_items:
        return {"posts": [], "pages_scanned": pages_fetched, "truncated": False, "cancelled": False}

    total_pages = _extract_total_pages(p1_soup)
    start_page = 1

    # Binary search jump jab page 1 ke sabhi non-pinned posts target end_dt se naye hon
    p1_oldest = _page_oldest_dt(p1_items)
    if (
        filter_spec.kind not in ("latest_n", "search")
        and filter_spec.end_dt is not None
        and total_pages is not None
        and total_pages > 1
        and p1_oldest is not None
        and p1_oldest > filter_spec.end_dt
    ):
        # Page 1 par koi pinned post range match kare toh miss na ho
        for item in p1_items:
            if item["is_pinned"] and item["url"] not in seen and filter_spec.matches(item["dt_ist"], title=item.get("title")):
                seen.add(item["url"])
                matched.append(item)

        lo, hi = 2, total_pages
        best_page = total_pages
        while lo <= hi:
            if cancel_check and cancel_check():
                cancelled = True
                break
            mid = (lo + hi) // 2
            _report(mid, total_pages)
            mid_items, _ = _get_page(mid)
            mid_oldest = _page_oldest_dt(mid_items)
            if mid_oldest is None:
                hi = mid - 1
                continue
            if mid_oldest > filter_spec.end_dt:
                lo = mid + 1
            else:
                best_page = mid
                hi = mid - 1

        if cancelled:
            return {"posts": matched, "pages_scanned": pages_fetched, "truncated": False, "cancelled": True}

        # Agar forum ka sabse purana page bhi end_dt se naya hai toh koi matching post nahi
        last_oldest = _page_oldest_dt(page_cache.get(best_page, []))
        if best_page == total_pages and last_oldest is not None and last_oldest > filter_spec.end_dt:
            return {"posts": matched, "pages_scanned": pages_fetched, "truncated": False, "cancelled": False}

        start_page = best_page

    end_scan_page = start_page + max_pages - 1
    if total_pages is not None:
        end_scan_page = min(total_pages, end_scan_page)

    for page in range(start_page, end_scan_page + 1):
        if cancel_check and cancel_check():
            cancelled = True
            break

        if page != start_page or start_page > 1:
            _report(page, end_scan_page)

        items, _ = _get_page(page)
        if not items:
            break

        hit_stop = False
        new_on_page = 0
        for item in items:
            if cancel_check and cancel_check():
                cancelled = True
                hit_stop = True
                break

            if item["url"] in seen:
                continue
            seen.add(item["url"])
            new_on_page += 1

            if item["is_pinned"] and filter_spec.kind != "latest_n":
                if filter_spec.matches(item["dt_ist"], title=item.get("title")):
                    matched.append(item)
                    if filter_spec.limit > 0 and len(matched) >= filter_spec.limit:
                        truncated = True
                        hit_stop = True
                        break
                continue

            if filter_spec.should_stop_scanning(item["dt_ist"]):
                consecutive_older += 1
                if consecutive_older >= 2:
                    hit_stop = True
                    break
                continue
            else:
                consecutive_older = 0

            if filter_spec.matches(item["dt_ist"], title=item.get("title")):
                matched.append(item)
                if filter_spec.limit > 0 and len(matched) >= filter_spec.limit:
                    truncated = filter_spec.kind != "latest_n"
                    hit_stop = True
                    break

        if hit_stop or new_on_page == 0:
            break

    return {
        "posts": matched,
        "pages_scanned": pages_fetched,
        "truncated": truncated,
        "cancelled": cancelled,
    }


_forums_cache_lock = threading.Lock()
_forums_cache_data: list[dict] = []
_forums_cache_ts: float = 0.0

_FORUM_ID_RE = re.compile(r"/forum/(\d+)(?:-|/|$)", re.I)
_NON_USABLE_FORUM_TOKENS = (
    "announcement",
    "posting guide",
    "bookmark",
    "private dns",
    "unblock",
    "dmca",
    "support",
    "request",
)
_VIDEO_FORUM_HINTS = (
    "video",
    "movi",
    "live",
    "stream",
    "onlyfans",
    "patreon",
    "faphouse",
    "hollywood",
    "anime",
    "hentai",
    "global nude",
    "exclusive leaks",
    "paid collections",
)


def _is_usable_video_forum(title: str, url: str, stats_text: str) -> bool:
    """Filter out announcements, DMCA, bookmarks, requests, aur photo-only sections."""
    combined = f"{title} {url}".lower()
    if any(tok in combined for tok in _NON_USABLE_FORUM_TOKENS):
        return False
    if "📸" in title:
        return False
    has_photo_word = any(w in title.lower() for w in ("picture", "photo", "pics"))
    has_video_word = any(w in title.lower() for w in _VIDEO_FORUM_HINTS)
    if has_photo_word and not has_video_word:
        return False
    if stats_text is not None and not stats_text.strip():
        return False
    return True


def get_usable_forums(force_refresh: bool = False) -> list[dict]:
    """
    Site homepage se usable video forums ki clean deduplicated list return karein (cached).
    Returns: [{"id": str, "title": str, "url": str, "stats": str}, ...]
    """
    global _forums_cache_data, _forums_cache_ts
    now = time.monotonic()
    with _forums_cache_lock:
        if not force_refresh and _forums_cache_data and (now - _forums_cache_ts) < FORUM_CACHE_TTL:
            return [dict(item) for item in _forums_cache_data]

    soup, resolved_url = _fetch_soup(f"{BASE_URL}/")
    forums_by_id: dict[str, dict] = {}

    for row in soup.select("li.cForumRow"):
        title_a = row.select_one("h4 a[href*='/forum/']") or row.find("a", href=re.compile(r"/forum/", re.I))
        if not title_a:
            continue
        full_url = urljoin(resolved_url, title_a["href"].strip()).split("?")[0].split("#")[0]
        if not full_url.endswith("/"):
            full_url += "/"
        if not is_valid_dropmms_url(full_url):
            continue

        m_id = _FORUM_ID_RE.search(full_url)
        if not m_id:
            continue
        fid = m_id.group(1)

        title = " ".join(title_a.get_text(" ", strip=True).split())
        stats_el = row.select_one(".ipsDataItem_stats")
        stats_txt = " ".join(stats_el.get_text(" ", strip=True).split()) if stats_el else ""

        if not _is_usable_video_forum(title, full_url, stats_txt):
            continue

        if fid not in forums_by_id:
            forums_by_id[fid] = {
                "id": fid,
                "title": title,
                "url": full_url,
                "stats": stats_txt,
            }

    if not forums_by_id:
        for a in soup.find_all("a", href=re.compile(r"/forum/\d+", re.I)):
            full_url = urljoin(resolved_url, a["href"].strip()).split("?")[0].split("#")[0]
            if not full_url.endswith("/"):
                full_url += "/"
            if not is_valid_dropmms_url(full_url):
                continue
            m_id = _FORUM_ID_RE.search(full_url)
            if not m_id:
                continue
            fid = m_id.group(1)
            title = " ".join(a.get_text(" ", strip=True).split())
            if title and _is_usable_video_forum(title, full_url, "1"):
                forums_by_id.setdefault(fid, {"id": fid, "title": title, "url": full_url, "stats": ""})

    result = list(forums_by_id.values())
    if result:
        with _forums_cache_lock:
            _forums_cache_data = [dict(item) for item in result]
            _forums_cache_ts = time.monotonic()
    return result


def get_site_recent_posts(
    *,
    limit: int = 10,
    per_forum_limit: int = 5,
    concurrency: int = 5,
    fallback_forum_url: str | None = None,
) -> list[dict]:
    """
    Website ke sabhi usable video forums se parallel latest posts nikaalein (chronological sorted).
    First-run setup aur initial whole-site poll ke liye use hota hai.
    """
    forums = get_usable_forums(force_refresh=True)
    if not forums and fallback_forum_url:
        forums = [{"id": "default", "title": "Default Forum", "url": fallback_forum_url}]
    if not forums:
        return []

    def _scan_one(f: dict) -> list[dict]:
        sorted_url = _build_forum_page_url(f["url"], page=1)
        soup, resolved_url = _fetch_soup(sorted_url)
        items = _extract_forum_items_from_soup(soup, resolved_url)
        non_pinned = [it for it in items if not it["is_pinned"]] or items
        out = []
        for it in non_pinned[:per_forum_limit]:
            out.append({
                "title": it["title"],
                "url": it["url"],
                "dt_ist": it.get("dt_ist"),
                "is_pinned": bool(it.get("is_pinned", False)),
                "forum_title": f.get("title", ""),
            })
        return out

    all_items: list[dict] = []
    seen_keys: set[str] = set()
    errors = 0
    last_err: Exception | None = None
    workers = max(1, min(concurrency, len(forums)))

    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(_scan_one, f) for f in forums]
        for fut in as_completed(futs):
            try:
                for it in fut.result():
                    ckey = _post_cache_key(it["url"])
                    if ckey not in seen_keys:
                        seen_keys.add(ckey)
                        all_items.append(it)
            except Exception as e:
                errors += 1
                last_err = e
                logger.warning(f"Site poll forum scan failed: {e}")

    if not all_items and errors == len(forums) and last_err is not None:
        raise last_err

    min_dt = datetime.min.replace(tzinfo=timezone.utc)
    all_items.sort(key=lambda p: p.get("dt_ist") or min_dt, reverse=True)
    if limit > 0:
        return all_items[:limit]
    return all_items


def get_site_filtered_posts(
    filter_spec: FilterSpec,
    *,
    max_pages_per_forum: int = 8,
    concurrency: int = 5,
    fallback_forum_url: str | None = None,
) -> dict:
    """
    Catch-up/time-filtered window ke hisaab se website ke sabhi usable forums parallel scan karein.
    Returns: {"posts": [...newest->oldest...], "forums_scanned": int, "errors": int}
    """
    forums = get_usable_forums(force_refresh=True)
    if not forums and fallback_forum_url:
        forums = [{"id": "default", "title": "Default Forum", "url": fallback_forum_url}]
    if not forums:
        return {"posts": [], "forums_scanned": 0, "errors": 0}

    scoped_spec = replace(
        filter_spec,
        limit=0,
        max_pages=min(max(1, filter_spec.max_pages), max_pages_per_forum),
    )

    def _scan_one(f: dict) -> list[dict]:
        res = get_filtered_forum_posts(f["url"], scoped_spec)
        items = res.get("posts") or []
        for it in items:
            if not it.get("forum_title"):
                it["forum_title"] = f.get("title", "")
        return items

    merged: list[dict] = []
    seen_keys: set[str] = set()
    errors = 0
    last_err: Exception | None = None
    workers = max(1, min(concurrency, len(forums)))

    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(_scan_one, f) for f in forums]
        for fut in as_completed(futs):
            try:
                for it in fut.result():
                    ckey = _post_cache_key(it["url"])
                    if ckey not in seen_keys:
                        seen_keys.add(ckey)
                        merged.append(it)
            except Exception as e:
                errors += 1
                last_err = e
                logger.warning(f"Site catchup forum scan failed: {e}")

    if not merged and errors == len(forums) and last_err is not None:
        raise last_err

    min_dt = datetime.min.replace(tzinfo=timezone.utc)
    merged.sort(key=lambda p: p.get("dt_ist") or min_dt, reverse=True)
    return {
        "posts": merged,
        "forums_scanned": len(forums),
        "errors": errors,
    }


def _post_cache_key(post_url: str) -> str:
    """Mirror-agnostic cache key (topic ID ya normalized path)."""
    try:
        path = (urlparse(post_url).path or "").rstrip("/").lower()
    except Exception:
        return post_url
    m = _TOPIC_ID_RE.search(path + "/")
    if m:
        return f"topic:{m.group(1)}"
    return path or post_url


def _copy_grouped_links(grouped: dict) -> dict:
    """Shallow-copy grouped provider dict lists so callers cannot mutate cached lists."""
    return {k: list(v) for k, v in grouped.items()}


def _copy_sections(sections: list[dict]) -> list[dict]:
    """Deep-copy extracted section list so callers cannot mutate cached payloads."""
    return [
        {
            "title": s.get("title") or "",
            "grouped": _copy_grouped_links(s.get("grouped") or {}),
        }
        for s in (sections or [])
    ]


def _build_post_details_payload(
    base: dict,
    priority: list,
    forum_name: str | None,
    dt_ist,
) -> dict:
    """Cached parsed post payload par caller ki priority aur metadata apply karein."""
    final_forum = base["forum_name"] or (_shorten_forum_name(forum_name) if forum_name else None)
    final_dt = base["dt_ist"] or dt_ist
    date_str = final_dt.strftime("%d %b %Y") if final_dt else None
    time_str = (final_dt.strftime("%I:%M %p").lstrip("0") + " IST") if final_dt else None
    grouped = _copy_grouped_links(base["all_grouped"])
    sections_raw = _copy_sections(base.get("video_sections") or [])
    video_sections = _select_sections_by_priority(sections_raw, priority)
    provider, selected_links = _select_links_by_priority(grouped, priority)
    comment_grouped = _copy_grouped_links(base.get("comment_all_grouped") or {})
    comment_provider, comment_links = _select_links_by_priority(comment_grouped, priority)
    related_topics = [dict(rt) for rt in (base.get("related_topics") or [])]
    return {
        "title": base["title"],
        "forum_name": final_forum,
        "dt_ist": final_dt,
        "date_str": date_str,
        "time_str": time_str,
        "thumbnail": base["thumbnail"],
        "thumbnail_candidates": list(base["thumbnail_candidates"]),
        "post_url": base["post_url"],
        "provider": provider,
        "streaming_links": selected_links,
        "all_grouped": grouped,
        "video_sections": video_sections,
        "comment_provider": comment_provider,
        "comment_streaming_links": comment_links,
        "comment_all_grouped": comment_grouped,
        "related_topics": related_topics,
    }


def get_post_details(
    post_url: str,
    priority: list = None,
    forum_name: str | None = None,
    dt_ist=None,
    force_refresh: bool = False,
    _follow_wrapper: bool = True,
) -> dict:
    """
    Post page se details nikaalein (short TTL cache ke saath).
    Returns:
    {
      "title": str,
      "forum_name": str | None,
      "dt_ist": datetime | None,
      "date_str": str | None,
      "time_str": str | None,
      "thumbnail": str | None,
      "thumbnail_candidates": list[str],
      "post_url": str,
      "provider": str | None,
      "streaming_links": list,
      "all_grouped": dict,
    }
    """
    if priority is None:
        priority = DEFAULT_PRIORITY

    cache_key = _post_cache_key(post_url)
    now = time.monotonic()
    if not force_refresh:
        with _post_cache_lock:
            entry = _post_details_cache.get(cache_key)
            if entry is not None:
                ts, cached_base = entry
                if (now - ts) < _POST_DETAILS_CACHE_TTL:
                    return _build_post_details_payload(cached_base, priority, forum_name, dt_ist)
                _post_details_cache.pop(cache_key, None)

    soup, resolved_url = _fetch_soup(post_url)

    title = _extract_title(soup)
    extracted_forum = _extract_forum_name(soup)
    final_dt = _extract_post_datetime_ist(soup)
    thumbnail_candidates = _extract_thumbnail_candidates(soup, resolved_url)
    thumbnail = thumbnail_candidates[0] if thumbnail_candidates else None
    grouped, video_sections, comment_grouped, related_topics = _extract_streaming_links(soup, resolved_url)

    # 1-hop wrapper topic follow: agar main + comment links 0 hon lekin first post / comment mein topic link diya ho
    if _follow_wrapper and not grouped and not comment_grouped:
        wrapper_ref_url = str(related_topics[0].get("url") or "").strip() if related_topics else ""
        if not wrapper_ref_url:
            first_content = soup.find("div", attrs={"data-role": "commentContent"}) or soup.find("main") or soup
            for a_tag in first_content.find_all("a", href=True):
                if a_tag.find_parent("blockquote"):
                    continue
                tid, norm_ref = _normalize_related_topic_url(a_tag["href"], resolved_url)
                if tid and norm_ref:
                    wrapper_ref_url = norm_ref
                    break
        if wrapper_ref_url and _post_cache_key(wrapper_ref_url) != cache_key:
            try:
                ref_det = get_post_details(
                    wrapper_ref_url,
                    priority=priority,
                    force_refresh=False,
                    _follow_wrapper=False,
                )
                ref_grouped = ref_det.get("all_grouped") or {}
                if ref_grouped:
                    grouped = _copy_grouped_links(ref_grouped)
                    video_sections = _copy_sections(ref_det.get("video_sections") or [])
                    if not thumbnail_candidates and ref_det.get("thumbnail_candidates"):
                        thumbnail_candidates = list(ref_det["thumbnail_candidates"])
                        thumbnail = thumbnail_candidates[0] if thumbnail_candidates else None
                    logger.info(f"Followed 1-hop wrapper topic: {resolved_url} -> {wrapper_ref_url}")
            except Exception as we:
                logger.debug(f"Wrapper topic follow failed ({wrapper_ref_url}): {we}")

    base_payload = {
        "title": title,
        "forum_name": extracted_forum,
        "dt_ist": final_dt,
        "thumbnail": thumbnail,
        "thumbnail_candidates": list(thumbnail_candidates),
        "post_url": resolved_url,
        "all_grouped": _copy_grouped_links(grouped),
        "video_sections": _copy_sections(video_sections),
        "comment_all_grouped": _copy_grouped_links(comment_grouped),
        "related_topics": [dict(rt) for rt in related_topics],
    }
    now = time.monotonic()
    with _post_cache_lock:
        expired = [k for k, (ts, _) in _post_details_cache.items() if (now - ts) >= _POST_DETAILS_CACHE_TTL]
        for k in expired:
            _post_details_cache.pop(k, None)
        while len(_post_details_cache) >= _POST_DETAILS_CACHE_MAX:
            oldest_key = min(_post_details_cache, key=lambda k: _post_details_cache[k][0])
            _post_details_cache.pop(oldest_key, None)
        _post_details_cache[cache_key] = (now, base_payload)

    return _build_post_details_payload(base_payload, priority, forum_name, dt_ist)


def is_topic_url(url: str) -> bool:
    """Check karein ki URL post (/topic/...) ka hai."""
    try:
        path = urlparse(url).path.lower()
        return TOPIC_URL_PATTERN in path and path.rstrip("/") != TOPIC_URL_PATTERN.rstrip("/")
    except Exception:
        return False


def is_forum_url(url: str) -> bool:
    """Check karein ki URL forum (/forum/...) page ka hai."""
    if is_topic_url(url):
        return False
    try:
        path = urlparse(url).path.lower()
        return FORUM_URL_PATTERN in path and path.rstrip("/") != FORUM_URL_PATTERN.rstrip("/")
    except Exception:
        return False


def is_valid_dropmms_url(url: str) -> bool:
    """Check karein ki URL dropmms ya kisi configured mirror domain ka hai."""
    try:
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https"):
            return False
        host = _extract_hostname(url)
        return any(_is_domain_match(host, domain) for domain in SITE_DOMAINS)
    except Exception:
        return False
