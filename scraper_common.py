# scraper_common.py
# ---------------------------------------------------------------
# Shared IPS forum scraping helpers reused by site adapters:
#   - dropmms_scraper.py (DropMMS)
#   - videmms_scraper.py (VideMMS24)
#
# Includes:
#   - Thread-safe multi-tier HTTP transport (requests -> curl_cffi -> cloudscraper)
#   - Streaming provider matching, section/comment-extra extraction, priority selection
#   - Thumbnail cleaning, viewer resolution, validation, Telegram optimization
#   - Shared card/pagination/search-term/forum-filter helpers
# ---------------------------------------------------------------

from datetime import datetime, timezone
import io
import re
import time
import logging
import threading
from urllib.parse import urljoin, urlparse, urlunparse, unquote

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
    SITE_DOMAINS,
    STREAMING_PROVIDERS,
    EXCLUDED_STREAMING_DOMAINS,
    REQUEST_TIMEOUT,
    CONNECT_TIMEOUT,
    MAX_TITLE_LENGTH,
    MAX_LINKS_PER_POST,
    PROXIES,
    SCRAPER_PROXIES,
)
from time_filters import parse_iso_to_ist, parse_relative_to_ist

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

_thumb_cache_lock = threading.Lock()
_failed_thumb_hosts: dict[str, float] = {}
_failed_thumb_roots: dict[str, tuple[int, float]] = {}
_THUMB_FAIL_TTL = 120.0  # seconds
_THUMB_ROOT_STRIKES = 2
_THUMB_CONNECT_TIMEOUT = 3
_THUMB_READ_TIMEOUT = 5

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


def _extract_topic_slug(path: str) -> str:
    """Return normalized slug after /topic/<id>- for duplicate-repost filtering."""
    clean_p = re.sub(r"/page/\d+/?$", "/", (path or "")).rstrip("/")
    m = re.search(r"/topic/\d+-([^/?#]+)", clean_p, re.I)
    return m.group(1).lower().strip("-") if m else ""


def _normalize_related_topic_url(candidate_url: str, post_url: str) -> tuple[str | None, str | None]:
    """Return (topic_id, normalized_live_mirror_url) for valid related site topics, excluding self/lightbox/same-slug."""
    cleaned_raw = _clean_extracted_text_url(candidate_url)
    if not cleaned_raw or cleaned_raw.rstrip().endswith("#"):
        return None, None
    full_url = urljoin(post_url, cleaned_raw)
    host = _extract_hostname(full_url)
    if not host or not any(_is_domain_match(host, d) for d in SITE_DOMAINS):
        return None, None
    parsed = urlparse(full_url)
    m = _TOPIC_ID_RE.search((parsed.path or "") + "/")
    if not m:
        return None, None
    tid = m.group(1)
    base_parsed = urlparse(post_url)
    self_m = _TOPIC_ID_RE.search((base_parsed.path or "") + "/")
    if self_m and self_m.group(1) == tid:
        return None, None
    # Skip copy-pasted old repost anchors sharing the exact same title slug
    cand_slug = _extract_topic_slug(parsed.path)
    self_slug = _extract_topic_slug(base_parsed.path)
    if cand_slug and self_slug and cand_slug == self_slug:
        return None, None
    clean_path = re.sub(r"/page/\d+/?$", "/", parsed.path or "/")
    if not clean_path.endswith("/"):
        clean_path += "/"
    live_url = urlunparse((base_parsed.scheme or parsed.scheme or "https", base_parsed.netloc or parsed.netloc, clean_path, "", "", ""))
    return tid, live_url


def _is_lightbox_or_hidden_topic_link(a_tag) -> bool:
    """Return True for IPS image-lightbox wrappers or empty anchors masquerading as topic links."""
    if a_tag.find("img") is not None:
        return True
    title_attr = str(a_tag.get("title") or "").lower()
    if "enlarge image" in title_attr:
        return True
    if "data-ipslightbox" in a_tag.attrs or "data-fullurl" in a_tag.attrs:
        return True
    if not a_tag.get_text(strip=True):
        return True
    href = str(a_tag.get("href") or "").strip()
    if not href or href.endswith("#"):
        return True
    return False


def _extract_related_topics_from_node(
    clean_node: BeautifulSoup,
    post_url: str,
    seen_topic_ids: set[str],
    related_topics: list[dict],
) -> None:
    """Append deduplicated visible site topic links (<a> or raw text) from a blockquote-stripped node."""
    for a in clean_node.find_all("a", href=True):
        if _is_lightbox_or_hidden_topic_link(a):
            continue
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


def _extract_comment_extras(
    reply_nodes: list,
    post_url: str,
    main_seen_keys: set[str],
    *,
    seen_topic_ids: set[str] | None = None,
    related_topics: list[dict] | None = None,
) -> tuple[dict, list[dict]]:
    """
    Page-1 non-quoted reply comments se:
      1. Naye unique streaming links (main post & quoted replies exclude karke)
      2. Related / previous site topic links (self-topic exclude karke, clickable links only)
    """
    comment_grouped: dict[str, list[str]] = {}
    seen_stream_keys: set[str] = set(main_seen_keys or ())
    rel_out: list[dict] = related_topics if related_topics is not None else []
    seen_tids: set[str] = seen_topic_ids if seen_topic_ids is not None else set()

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

        _extract_related_topics_from_node(clean_node, post_url, seen_tids, rel_out)

    return comment_grouped, rel_out


def _extract_streaming_links(soup: BeautifulSoup, post_url: str) -> tuple[dict, list[dict], dict, list[dict]]:
    """
    Post page se main streaming links + multi-section groups + main/comment related topics nikaalein.
    Returns: (all_grouped, video_sections, comment_all_grouped, related_topics)
    """
    comments = soup.find_all("div", attrs={"data-role": "commentContent"})
    if comments:
        grouped, sections, main_seen_keys = _extract_links_from_scope(comments[0], post_url)
        related_topics: list[dict] = []
        seen_topic_ids: set[str] = set()
        first_clean = BeautifulSoup(str(comments[0]), "lxml")
        for bq in first_clean.find_all("blockquote"):
            bq.decompose()
        _extract_related_topics_from_node(first_clean, post_url, seen_topic_ids, related_topics)
        comment_grouped, related_topics = _extract_comment_extras(
            comments[1:],
            post_url,
            main_seen_keys,
            seen_topic_ids=seen_topic_ids,
            related_topics=related_topics,
        )
        return grouped, sections, comment_grouped, related_topics

    main_scope = soup.find("main") or soup.find("div", id="ipsLayout_mainArea") or soup
    grouped, sections, _ = _extract_links_from_scope(main_scope, post_url)
    related_topics = []
    _extract_related_topics_from_node(main_scope, post_url, set(), related_topics)
    return grouped, sections, {}, related_topics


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
    """Image-host viewer webpage se direct full-res image URL extract karein."""
    try:
        v_low = (viewer_url or "").lower()
        if "imagetwist.com" in v_low:
            m = re.search(
                r'(https?://img\w+\.imagetwist\.com/i/[^\s"\'<>]+\.(?:jpg|jpeg|png|webp|gif))',
                html_text,
                re.IGNORECASE,
            )
            if m and _is_valid_thumb_url(m.group(1)):
                return m.group(1)
        elif "imagenimage.com" in v_low:
            m = re.search(
                r'(https?://img\w+\.imagenimage\.com/i/[^\s"\'<>]+\.(?:jpg|jpeg|png|webp|gif))',
                html_text,
                re.IGNORECASE,
            )
            if m and _is_valid_thumb_url(m.group(1)):
                return m.group(1)
        elif "pixhost.to" in v_low:
            m = re.search(
                r'(https?://img\d*\.pixhost\.to/images/[^\s"\'<>]+)',
                html_text,
                re.IGNORECASE,
            )
            if m and _is_valid_thumb_url(m.group(1)):
                return m.group(1)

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
