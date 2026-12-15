# scraper.py
# ---------------------------------------------------------------
# Yeh file dropmms aur uske mirror sites se data nikaalti hai:
#   1. Forum page se post links (polling aur /forum links ke liye)
#   2. Post page se title, thumbnail, aur streaming links (priority/fallback ke saath)
#
# Features:
#   - Thread-safe per-thread requests.Session (asyncio.to_thread ke saath safe)
#   - Automatic mirror fallback agar koi domain timeout / 5xx de
#   - IPS grid + classic list dono layouts ka proper title extraction
#   - Lazy-loaded images (data-src) aur plain-text streaming links support
# ---------------------------------------------------------------

import re
import time
import logging
import threading
from urllib.parse import urljoin, urlparse, urlunparse
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from bs4 import BeautifulSoup

from config import (
    BASE_URL,
    MIRROR_DOMAINS,
    SITE_DOMAINS,
    TOPIC_URL_PATTERN,
    FORUM_URL_PATTERN,
    STREAMING_PROVIDERS,
    DEFAULT_PRIORITY,
    REQUEST_TIMEOUT,
    CONNECT_TIMEOUT,
    MAX_TITLE_LENGTH,
    MAX_LINKS_PER_POST,
    PROXIES,
)

logger = logging.getLogger(__name__)


# ===============================================================
# THREAD-SAFE HTTP SESSION + MIRROR STATE
# ===============================================================

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9,hi;q=0.8",
    "Connection": "keep-alive",
}

_thread_local = threading.local()
_mirror_lock = threading.Lock()
_working_mirror: str | None = None
_failed_mirrors: dict[str, float] = {}
_MIRROR_FAIL_TTL = 300.0  # seconds

_RELATIVE_TIME_RE = re.compile(
    r"^(?:\d+\s+(?:second|minute|hour|day|week|month|year)s?\s+ago|yesterday|just now)$",
    re.I,
)
_URL_TEXT_RE = re.compile(r"https?://[^\s<>\"'\]\)]+", re.I)
_TOPIC_ID_RE = re.compile(r"/topic/(\d+)(?:-|/|$)", re.I)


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
        # Expired failures saaf karein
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
    session = _get_session()
    try:
        resp = session.get(url, timeout=(CONNECT_TIMEOUT, REQUEST_TIMEOUT))
        resp.raise_for_status()
        return BeautifulSoup(resp.text, "html.parser"), resp.url
    except requests.exceptions.Timeout as e:
        raise RuntimeError(f"Connection timeout ({REQUEST_TIMEOUT}s)") from e
    except requests.exceptions.ConnectionError as e:
        raise RuntimeError("Website connection failed") from e
    except requests.exceptions.HTTPError as e:
        status = e.response.status_code if e.response is not None else 0
        err = RuntimeError(f"HTTP Error {status or '?'}")
        err.status_code = status  # type: ignore[attr-defined]
        raise err from e


def _fetch_soup(url: str) -> tuple[BeautifulSoup, str]:
    """
    URL se HTML fetch karke (BeautifulSoup, resolved_url) return karein.
    Mirror URLs par timeout/connection/5xx/403 aane par automatically next mirror try karega.
    """
    candidates = _candidate_urls(url)
    last_error: Exception | None = None

    for candidate in candidates:
        host = _extract_hostname(candidate)
        try:
            soup, final_url = _fetch_single(candidate)
            _mark_mirror_working(_extract_hostname(final_url) or host)
            return soup, final_url
        except RuntimeError as e:
            status = getattr(e, "status_code", 0)
            # 404 par fallback na karein (post delete ho sakta hai); network/5xx/403 par mirror try karein
            if status and status not in (403, 429) and status < 500:
                logger.error(f"HTTP {status}: {candidate}")
                raise
            logger.warning(f"Mirror failed ({e}): {candidate}")
            _mark_mirror_failed(host)
            last_error = e

    raise last_error or RuntimeError("Website connection failed")


def _clean_topic_url(url: str) -> str:
    """Topic URL se query string, fragment, aur pagination hata dein."""
    parsed = urlparse(url)
    path = re.sub(r"/page/\d+/?$", "/", parsed.path)
    if not path.endswith("/"):
        path += "/"
    return urlunparse((parsed.scheme, parsed.netloc, path, "", "", ""))


def get_post_key(url: str) -> str:
    """
    Post ka mirror-independent canonical key banayein (duplicate rokne ke liye).
    Example: https://dropmms.wtf/topic/411450-title/ -> "topic:411450"
    """
    path = urlparse(url).path
    match = _TOPIC_ID_RE.search(path)
    if match:
        return f"topic:{match.group(1)}"
    return path.rstrip("/") or url


# ===============================================================
# STREAMING LINK DETECTION (priority/fallback ke saath)
# ===============================================================

def _get_provider_key(url: str) -> str | None:
    """URL ka provider key return karein (streamtape, streamfiles, etc.) ya None."""
    if not url:
        return None
    domain = _extract_hostname(url)
    if not domain:
        return None
    if domain.startswith("www."):
        domain = domain[4:]
    for provider, mirrors in STREAMING_PROVIDERS.items():
        for mirror in mirrors:
            if _is_domain_match(domain, mirror):
                return provider
    return None


def _is_streaming_link(url: str) -> bool:
    """Check karein ki URL streaming provider ka hai ya nahi."""
    return _get_provider_key(url) is not None


def _add_grouped_link(grouped: dict, candidate_url: str, post_url: str) -> None:
    full_url = urljoin(post_url, candidate_url.strip())
    provider = _get_provider_key(full_url)
    if not provider:
        return
    grouped.setdefault(provider, [])
    if full_url not in grouped[provider]:
        grouped[provider].append(full_url)


def _extract_links_from_scope(scope, post_url: str) -> dict:
    """Given BeautifulSoup tag/document se streaming links extract karein."""
    grouped: dict[str, list[str]] = {}

    for a in scope.find_all("a"):
        for attr in ("href", "data-href"):
            val = a.get(attr)
            if val:
                _add_grouped_link(grouped, val, post_url)

    for tag in scope.find_all(["iframe", "embed", "source", "video"]):
        for attr in ("src", "data-src", "data-lazy-src"):
            val = tag.get(attr)
            if val:
                _add_grouped_link(grouped, val, post_url)

    # Plain-text URLs (agar kisi ne <a> tag ke bina link paste kiya ho)
    raw_text = scope.get_text(" ")
    for match in _URL_TEXT_RE.findall(raw_text):
        cleaned = match.rstrip(".,;:!?)]}")
        _add_grouped_link(grouped, cleaned, post_url)

    return grouped


def _extract_streaming_links(soup: BeautifulSoup, post_url: str) -> dict:
    """
    Post page se saare streaming links nikaalein, provider ke hisaab se group karke.
    Pehle main post (commentContent[0]) check karta hai, warna fallback full page par.
    Returns: {"streamtape": [url1, url2], "vidara": [url3], ...}
    """
    comments = soup.find_all("div", attrs={"data-role": "commentContent"})
    if comments:
        grouped = _extract_links_from_scope(comments[0], post_url)
        if grouped:
            return grouped

    # Fallback: main content ya full page (sidebar/header/footer chhodkar)
    main_scope = soup.find("main") or soup.find("div", id="ipsLayout_mainArea") or soup
    return _extract_links_from_scope(main_scope, post_url)


def _select_links_by_priority(grouped: dict, priority: list) -> tuple[str | None, list]:
    """
    Priority order ke hisaab se links select karein.
    Agar priority wala provider nahi mila, toh next provider try karega (fallback).
    Returns: (selected_provider, list_of_links)
    """
    if not grouped:
        return None, []

    for provider in priority:
        if provider in grouped and grouped[provider]:
            return provider, grouped[provider][:MAX_LINKS_PER_POST]

    for provider, links in grouped.items():
        if links:
            return provider, links[:MAX_LINKS_PER_POST]

    return None, []


# ===============================================================
# TITLE + THUMBNAIL EXTRACTION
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
    """Filter out spacer, emoticon, data URI, aur avatar images."""
    if not src:
        return False
    low = src.strip().lower()
    if not low or low.startswith("data:"):
        return False
    skip_tokens = ("spacer", "emoticon", "emoji", "smilies", "twemoji", "default_photo")
    return not any(tok in low for tok in skip_tokens)


def _extract_thumbnail(soup: BeautifulSoup, post_url: str) -> str | None:
    """Post ka thumbnail nikaalein (og:image ya post body ke pehle valid image se)."""
    for prop in (("meta", {"property": "og:image"}), ("meta", {"name": "twitter:image"})):
        meta = soup.find(prop[0], attrs=prop[1])
        if meta and meta.get("content"):
            cand = urljoin(post_url, meta["content"].strip())
            if cand.startswith(("http://", "https://")) and _is_valid_thumb_url(cand):
                return cand

    comments = soup.find_all("div", attrs={"data-role": "commentContent"})
    for post_body in comments:
        for img in post_body.find_all("img"):
            for attr in ("data-src", "data-lazy-src", "data-original", "src"):
                src = img.get(attr)
                if _is_valid_thumb_url(src):
                    full = urljoin(post_url, src.strip())
                    if full.startswith(("http://", "https://")):
                        return full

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


def get_post_links_from_forum(forum_url: str, limit: int = 5) -> list:
    """
    Forum page se post links nikaalein (polling ke liye).
    Returns: list of {"title": ..., "url": ...}
    """
    soup, resolved_url = _fetch_soup(forum_url)
    posts_by_url: dict[str, dict] = {}

    for a in soup.find_all("a", href=True):
        # Sidebar widgets (e.g. Recent Topics) skip karein
        if a.find_parent(["aside", "header", "footer"]) or a.find_parent(id="ipsLayout_sidebar"):
            continue

        href = a["href"].strip()
        full_url = urljoin(resolved_url, href)
        if not is_valid_dropmms_url(full_url) or not is_topic_url(full_url):
            continue

        clean_url = _clean_topic_url(full_url)
        candidate_title = _extract_candidate_title(a)

        if clean_url not in posts_by_url:
            if len(posts_by_url) >= limit:
                continue
            posts_by_url[clean_url] = {
                "title": candidate_title or "Untitled Post",
                "url": clean_url,
            }
        else:
            existing = posts_by_url[clean_url]["title"]
            if candidate_title and (
                existing == "Untitled Post" or len(candidate_title) > len(existing)
            ):
                posts_by_url[clean_url]["title"] = candidate_title

    return list(posts_by_url.values())[:limit]


def get_post_details(post_url: str, priority: list = None) -> dict:
    """
    Post page se details nikaalein.
    Returns:
    {
      "title": str,
      "thumbnail": str | None,
      "post_url": str,
      "provider": str | None,
      "streaming_links": list,
      "all_grouped": dict,
    }
    """
    soup, resolved_url = _fetch_soup(post_url)

    title = _extract_title(soup)
    thumbnail = _extract_thumbnail(soup, resolved_url)
    grouped = _extract_streaming_links(soup, resolved_url)

    if priority is None:
        priority = DEFAULT_PRIORITY

    provider, selected_links = _select_links_by_priority(grouped, priority)

    return {
        "title": title,
        "thumbnail": thumbnail,
        "post_url": resolved_url,
        "provider": provider,
        "streaming_links": selected_links,
        "all_grouped": grouped,
    }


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
