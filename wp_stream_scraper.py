# wp_stream_scraper.py
# ---------------------------------------------------------------
# Shared WordPress / RetroTube streaming adapter for:
#   - mmsmaza   (https://mmsmaza.watch) — RetroTube
#   - desijugar (https://desijugar.me)  — RetroTube (YYYY/MM/DD permalinks)
#   - omaal63   (https://omaal63.net)   — WordPress
# Reuses scraper_common.py transport, streaming-link grouper & thumb helpers.
# ---------------------------------------------------------------

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import logging
import re
import threading
import time
from urllib.parse import quote_plus, urljoin, urlparse, urlunparse

from bs4 import BeautifulSoup

from config import (
    ADMIN_MAX_RANGE_PAGES,
    DEFAULT_PRIORITY,
    DESIJUGAR_BASE_URL,
    DESIJUGAR_MIRROR_DOMAINS,
    MAX_RANGE_PAGES,
    MMSMAZA_BASE_URL,
    MMSMAZA_MIRROR_DOMAINS,
    OMAAL63_BASE_URL,
    OMAAL63_MIRROR_DOMAINS,
)
import scraper_common as _base
from time_filters import FilterSpec, parse_iso_to_ist

logger = logging.getLogger(__name__)

WP_STREAM_SITES: dict[str, dict] = {
    "mmsmaza": {
        "label": "MmsMaza",
        "base_url": MMSMAZA_BASE_URL,
        "domains": MMSMAZA_MIRROR_DOMAINS,
    },
    "desijugar": {
        "label": "DesiJugar",
        "base_url": DESIJUGAR_BASE_URL,
        "domains": DESIJUGAR_MIRROR_DOMAINS,
    },
    "omaal63": {
        "label": "Omaal63",
        "base_url": OMAAL63_BASE_URL,
        "domains": OMAAL63_MIRROR_DOMAINS,
    },
}

_PAGE_SUFFIX_RE = re.compile(r"/page/\d+/?$", re.I)
_SKIP_PATH_SEGMENTS = (
    "/category/",
    "/tag/",
    "/author/",
    "/actors/",
    "/page/",
    "/wp-",
    "/feed/",
    "/contact",
    "/dmca",
    "/privacy",
    "/terms",
    "/about",
)
_ROOT_SLUG_RE = re.compile(r"^/[A-Za-z0-9%][A-Za-z0-9%._-]*/?$")
_DATE_SLUG_RE = re.compile(r"^/\d{4}/\d{2}/\d{2}/[A-Za-z0-9%][A-Za-z0-9%._-]*/?$")
_BADGE_PREFIX_RE = re.compile(
    r"^(?:HD\s*)?(?:\d+\s+)?(?:\d{1,2}:\d{2}(?::\d{2})?\s+)?(?:\d+%\s+)?",
    re.I,
)

_post_cache_lock = threading.Lock()
_post_details_cache: dict[str, tuple[float, dict]] = {}
_POST_CACHE_TTL = 1800.0
_POST_CACHE_MAX = 400


def detect_wp_stream_site_key(url: str) -> str | None:
    """Return 'mmsmaza', 'desijugar', or 'omaal63' if URL belongs to a configured WP stream site."""
    try:
        parsed = urlparse(str(url or ""))
        if parsed.scheme not in ("http", "https"):
            return None
        host = _base._extract_hostname(url)
        for sk, meta in WP_STREAM_SITES.items():
            if any(_base._is_domain_match(host, d) for d in meta["domains"]):
                return sk
    except Exception:
        pass
    return None


def is_valid_wp_stream_url(url: str, site_key: str | None = None) -> bool:
    sk = detect_wp_stream_site_key(url)
    return bool(sk and (site_key is None or sk == site_key))


def is_wp_stream_category_url(url: str) -> bool:
    if not detect_wp_stream_site_key(url):
        return False
    return "/category/" in (urlparse(url).path or "").lower()


def is_wp_stream_post_url(url: str) -> bool:
    if not detect_wp_stream_site_key(url):
        return False
    parsed = urlparse(url)
    path = (parsed.path or "").strip()
    if not path or path == "/":
        return False
    if (parsed.query or "").startswith(("s=", "filter=")) and path == "/":
        return False
    low = path.lower()
    if any(seg in low for seg in _SKIP_PATH_SEGMENTS):
        return False
    return bool(_ROOT_SLUG_RE.fullmatch(path) or _DATE_SLUG_RE.fullmatch(path))


def _wp_cache_key(site_key: str, post_url: str) -> str:
    parsed = urlparse(str(post_url or "").strip())
    path = _PAGE_SUFFIX_RE.sub("/", parsed.path or "/").strip("/").lower()
    return f"{site_key}:{path}"


def _clean_wp_url(url: str) -> str:
    parsed = urlparse(url)
    path = _PAGE_SUFFIX_RE.sub("/", parsed.path or "/")
    if not path.startswith("/"):
        path = "/" + path
    if not path.endswith("/"):
        path += "/"
    return urlunparse((parsed.scheme or "https", parsed.netloc, path, "", "", ""))


def _build_page_url(base_url: str, page: int = 1) -> str:
    clean = _clean_wp_url(base_url)
    if page <= 1:
        return clean
    return f"{clean.rstrip('/')}/page/{page}/"


def _build_search_url(site_key: str, query: str, page: int = 1) -> str:
    base = WP_STREAM_SITES[site_key]["base_url"].rstrip("/")
    q = quote_plus(query.strip())
    if page <= 1:
        return f"{base}/?s={q}"
    return f"{base}/page/{page}/?s={q}"


def _fetch_wp_soup(url: str, *, max_attempts: int = 3) -> tuple[BeautifulSoup, str]:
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
            return BeautifulSoup(resp.text or "", _base._BS_PARSER), str(resp.url)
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
    label = WP_STREAM_SITES[site_key]["label"]
    items: list[dict] = []
    seen: set[str] = set()
    root = soup.find("main") or soup.find(id="main") or soup.find(id="content") or soup
    for art in root.select("article"):
        a = (
            art.select_one("h2.entry-title a[href]")
            or art.select_one("h3.entry-title a[href]")
            or art.select_one("header a[href]")
            or art.select_one("a[href]")
        )
        if not a:
            continue
        full_url = urljoin(resolved_url, (a.get("href") or "").strip()).split("#")[0]
        if not is_valid_wp_stream_url(full_url, site_key) or not is_wp_stream_post_url(full_url):
            continue
        clean_url = _clean_wp_url(full_url)
        ckey = _wp_cache_key(site_key, clean_url)
        if ckey in seen:
            continue
        seen.add(ckey)

        title = " ".join((a.get("title") or a.get_text(" ", strip=True) or "").split())
        if not title:
            img_t = art.select_one("img[alt]")
            if img_t:
                title = " ".join(str(img_t.get("alt") or "").split())
        title = _BADGE_PREFIX_RE.sub("", title).strip() or title or "Untitled Post"

        dt_ist = None
        t_el = art.select_one("time[datetime]")
        if t_el and t_el.get("datetime"):
            dt_ist = parse_iso_to_ist(str(t_el["datetime"]))

        card_thumb = ""
        img = art.select_one("img")
        if img:
            raw_src = (img.get("data-src") or img.get("data-lazy-src") or img.get("src") or "").strip()
            if raw_src and not raw_src.startswith("data:"):
                card_thumb = urljoin(resolved_url, raw_src)

        item: dict = {
            "title": title,
            "url": clean_url,
            "dt_ist": dt_ist,
            "is_pinned": False,
            "forum_name": label,
        }
        if card_thumb and card_thumb.startswith(("http://", "https://")):
            item["card_thumb"] = card_thumb
        items.append(item)
    return items


def _attach_dates(site_key: str, items: list[dict], *, concurrency: int = 3) -> None:
    targets = [it for it in items if it.get("dt_ist") is None]
    if not targets:
        return
    workers = max(1, min(concurrency, len(targets)))

    def _one(it: dict) -> tuple[dict, datetime | None]:
        det = get_wp_stream_post_details(site_key, it["url"])
        return it, det.get("dt_ist")

    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(_one, it) for it in targets]
        for fut in as_completed(futs):
            try:
                it, dt = fut.result()
                it["dt_ist"] = dt
            except Exception as e:
                logger.debug(f"{site_key} date fetch failed: {e}")


def get_wp_stream_usable_forums(site_key: str, force_refresh: bool = False) -> list[dict]:
    meta = WP_STREAM_SITES[site_key]
    return [{
        "id": "latest",
        "title": f"{meta['label']} Latest",
        "url": f"{meta['base_url'].rstrip('/')}/",
        "stats": "",
    }]


def get_wp_stream_post_details(
    site_key: str,
    post_url: str,
    priority: list | None = None,
    forum_name: str | None = None,
    dt_ist=None,
    force_refresh: bool = False,
) -> dict:
    """Fetch and parse a WordPress / RetroTube streaming post page."""
    if priority is None:
        priority = DEFAULT_PRIORITY
    meta = WP_STREAM_SITES[site_key]

    cache_key = _wp_cache_key(site_key, post_url)
    now = time.monotonic()
    if not force_refresh:
        with _post_cache_lock:
            entry = _post_details_cache.get(cache_key)
            if entry is not None:
                ts, cached_base = entry
                if (now - ts) < _POST_CACHE_TTL:
                    return _base._build_post_details_payload(cached_base, priority, forum_name, dt_ist)
                _post_details_cache.pop(cache_key, None)

    soup, resolved_url = _fetch_wp_soup(post_url)

    h1 = soup.select_one("h1.entry-title") or soup.select_one("h1")
    title = " ".join(h1.get_text(" ", strip=True).split()) if h1 else _base._extract_title(soup)
    title = title or "Untitled Post"

    final_dt = None
    pub = soup.select_one('meta[property="article:published_time"]')
    if pub and pub.get("content"):
        final_dt = parse_iso_to_ist(str(pub["content"]).strip())
    if final_dt is None:
        t_el = soup.select_one("time.entry-date[datetime], time[datetime]")
        if t_el and t_el.get("datetime"):
            final_dt = parse_iso_to_ist(str(t_el["datetime"]).strip())

    thumb_cands: list[str] = []
    og = soup.select_one('meta[property="og:image"]')
    if og and og.get("content"):
        u = urljoin(resolved_url, str(og["content"]).strip())
        if u.startswith(("http://", "https://")) and _base._is_valid_thumb_url(u):
            thumb_cands.append(u)

    content_root = (
        soup.select_one(".entry-content")
        or soup.select_one(".video-player")
        or soup.select_one("article")
        or soup
    )
    grouped, _sections, _comment_grouped, _related = _base._extract_streaming_links(content_root, resolved_url)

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


def get_wp_stream_filtered_forum_posts(
    site_key: str,
    forum_url: str,
    filter_spec: FilterSpec,
    *,
    on_progress=None,
    cancel_check=None,
) -> dict:
    matched: list[dict] = []
    seen: set[str] = set()
    pages_fetched = 0
    truncated = False
    cancelled = False
    consecutive_older = 0
    max_pages = min(max(1, filter_spec.max_pages), max(MAX_RANGE_PAGES, ADMIN_MAX_RANGE_PAGES))
    need_dates = filter_spec.kind not in ("latest_n", "search")
    base_url = forum_url or f"{WP_STREAM_SITES[site_key]['base_url'].rstrip('/')}/"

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
            soup, resolved_url = _fetch_wp_soup(_build_page_url(base_url, page))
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
            ckey = _wp_cache_key(site_key, it["url"])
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


def search_wp_stream_topics(
    site_key: str,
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
    max_pages: int = 6,
    exclude_url_fn=None,
    on_progress=None,
    cancel_check=None,
) -> dict:
    """Native WordPress /?s=<query> search across mmsmaza / desijugar / omaal63."""
    q = " ".join((query or "").split())
    if not q:
        return {"posts": [], "pages_scanned": 0, "total_pages": 0, "truncated": False, "cancelled": False}

    matched: list[dict] = []
    seen: set[str] = set()
    pages_fetched = 0
    truncated = False
    cancelled = False
    excl = [w.lower() for w in (exclude_words or []) if w]

    for page in range(1, max(1, max_pages) + 1):
        if cancel_check and cancel_check():
            cancelled = True
            break
        if on_progress:
            try:
                on_progress(page, len(matched), max_pages)
            except Exception:
                pass
        try:
            soup, resolved_url = _fetch_wp_soup(_build_search_url(site_key, q, page))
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
            ckey = _wp_cache_key(site_key, it["url"])
            if ckey in seen:
                continue
            seen.add(ckey)
            if exclude_url_fn and exclude_url_fn(it["url"]):
                continue
            tlow = (it.get("title") or "").lower()
            if excl and any(w in tlow for w in excl):
                continue
            page_new.append(it)
        if not page_new:
            break

        if start_dt is not None or end_dt is not None:
            _attach_dates(site_key, page_new, concurrency=3)

        for it in page_new:
            dt_val = it.get("dt_ist")
            if start_dt is not None and (dt_val is None or dt_val < start_dt):
                continue
            if end_dt is not None and (dt_val is None or dt_val > end_dt):
                continue
            matched.append(it)
            if limit and len(matched) >= limit:
                truncated = True
                break
        if truncated:
            break
        if page == max_pages:
            truncated = True

    return {
        "posts": matched,
        "pages_scanned": pages_fetched,
        "total_pages": pages_fetched,
        "truncated": truncated,
        "cancelled": cancelled,
    }


def get_wp_stream_site_recent_posts(
    site_key: str,
    *,
    limit: int = 24,
    per_forum_limit: int = 24,
) -> list[dict]:
    """Fetch page-1 feed in a single HTTP request."""
    base = f"{WP_STREAM_SITES[site_key]['base_url'].rstrip('/')}/"
    soup, resolved_url = _fetch_wp_soup(base)
    items = _extract_listing_items(soup, resolved_url, site_key)
    cap = limit if limit and limit > 0 else len(items)
    if per_forum_limit and per_forum_limit > 0:
        cap = min(cap, per_forum_limit) if limit and limit > 0 else per_forum_limit
    return items[:cap]


def get_wp_stream_site_filtered_posts(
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
    res = get_wp_stream_filtered_forum_posts(
        site_key, f"{WP_STREAM_SITES[site_key]['base_url'].rstrip('/')}/", scoped
    )
    posts = res.get("posts") or []
    min_dt = datetime.min.replace(tzinfo=timezone.utc)
    posts.sort(key=lambda p: p.get("dt_ist") or min_dt, reverse=True)
    return {"posts": posts, "forums_scanned": 1, "errors": 0}
