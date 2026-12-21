# mmsbee_scraper.py
# ---------------------------------------------------------------
# Dedicated WordPress (RetroTube) adapter for MmsBee (https://mmsbee42.run)
#   - Homepage feed ("All Latest") + /category/<slug>/ browsing
#   - Native WordPress search (/?s=<query>, /page/N/?s=<query>)
#   - Exact published timestamps from post meta[property="article:published_time"]
#   - Reuses scraper_common.py transport, streaming-link grouper, and thumb helpers
# ---------------------------------------------------------------

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import hashlib
import logging
import re
import threading
import time
from urllib.parse import quote_plus, urljoin, urlparse, urlunparse

from bs4 import BeautifulSoup

from config import (
    ADMIN_MAX_RANGE_PAGES,
    DEFAULT_PRIORITY,
    FORUM_CACHE_TTL,
    MAX_RANGE_PAGES,
    MMSBEE_BASE_URL,
    MMSBEE_MIRROR_DOMAINS,
)
import scraper_common as _base
from time_filters import FilterSpec, parse_iso_to_ist

logger = logging.getLogger(__name__)

_PAGE_SUFFIX_RE = re.compile(r"/page/\d+/?$", re.I)
_BADGE_PREFIX_RE = re.compile(
    r"^(?:HD\s*)?(?:\d+\s+)?(?:\d{1,2}:\d{2}(?::\d{2})?\s+)?(?:\d+%\s+)?",
    re.I,
)
_CAT_SLUG_CLASS_RE = re.compile(r"^category-([a-z0-9-]+)$", re.I)
_SKIP_PATH_SEGMENTS = ("/category/", "/tag/", "/author/", "/actors/", "/page/", "/wp-", "/feed/")

_forums_cache_lock = threading.Lock()
_forums_cache_data: list[dict] = []
_forums_cache_ts: float = 0.0

_post_cache_lock = threading.Lock()
_post_details_cache: dict[str, tuple[float, dict]] = {}
_POST_CACHE_TTL = 1800.0
_POST_CACHE_MAX = 400


def _mmsbee_cache_key(post_url: str) -> str:
    parsed = urlparse(str(post_url or "").strip())
    path = _PAGE_SUFFIX_RE.sub("/", parsed.path or "/").strip("/").lower()
    return f"mmsbee:{path}"


def is_valid_mmsbee_url(url: str) -> bool:
    """Return True if URL belongs to mmsbee42.run (or configured MmsBee mirror)."""
    try:
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https"):
            return False
        host = _base._extract_hostname(url)
        return any(_base._is_domain_match(host, d) for d in MMSBEE_MIRROR_DOMAINS)
    except Exception:
        return False


def is_mmsbee_category_url(url: str) -> bool:
    if not is_valid_mmsbee_url(url):
        return False
    path = (urlparse(url).path or "").lower()
    return "/category/" in path


def is_mmsbee_post_url(url: str) -> bool:
    if not is_valid_mmsbee_url(url):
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
    # Single WordPress video post slug (e.g. /sexy-indian-wife-.../)
    return bool(re.fullmatch(r"/[A-Za-z0-9][A-Za-z0-9._-]*/?", path))


def _clean_mmsbee_url(url: str) -> str:
    parsed = urlparse(url)
    path = _PAGE_SUFFIX_RE.sub("/", parsed.path or "/")
    if not path.startswith("/"):
        path = "/" + path
    if not path.endswith("/"):
        path += "/"
    return urlunparse((parsed.scheme or "https", parsed.netloc, path, "", "", ""))


def _build_mmsbee_page_url(base_url: str, page: int = 1) -> str:
    clean = _clean_mmsbee_url(base_url or f"{MMSBEE_BASE_URL}/")
    if page <= 1:
        return clean
    return f"{clean.rstrip('/')}/page/{page}/"


def _build_mmsbee_search_url(query: str, page: int = 1) -> str:
    base = MMSBEE_BASE_URL.rstrip("/")
    q = quote_plus(query.strip())
    if page <= 1:
        return f"{base}/?s={q}"
    return f"{base}/page/{page}/?s={q}"


def _fetch_mmsbee_soup(url: str, *, max_attempts: int = 3) -> tuple[BeautifulSoup, str]:
    last_err: Exception | None = None
    for attempt in range(max_attempts):
        try:
            return _base._fetch_single(url)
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
    raise last_err or RuntimeError(f"MmsBee connection failed: {url}")


def _extract_cat_slug_from_url(url: str) -> str:
    m = re.search(r"/category/([^/?#]+)", (urlparse(url).path or "").lower())
    return m.group(1).strip() if m else ""


def _extract_mmsbee_articles(soup: BeautifulSoup, resolved_url: str) -> list[dict]:
    items: list[dict] = []
    seen: set[str] = set()
    for art in soup.select("article"):
        if art.find_parent(["aside", "footer"]) or art.find_parent(id="secondary"):
            continue
        a = art.select_one("a[href]")
        if not a:
            continue
        full_url = urljoin(resolved_url, (a.get("href") or "").strip()).split("#")[0]
        if not is_mmsbee_post_url(full_url):
            continue
        clean_url = _clean_mmsbee_url(full_url)
        ckey = _mmsbee_cache_key(clean_url)
        if ckey in seen:
            continue
        seen.add(ckey)

        t_el = art.select_one("h2, h3, .entry-title, header")
        raw_title = (
            a.get("title")
            or (t_el.get_text(" ", strip=True) if t_el else "")
            or a.get_text(" ", strip=True)
        )
        raw_title = _BADGE_PREFIX_RE.sub("", raw_title).strip()
        title = " ".join(raw_title.split()) or "Untitled Post"

        img = art.select_one("img")
        card_thumb = ""
        if img:
            for attr in ("data-src", "data-lazy-src", "data-original", "src"):
                val = (img.get(attr) or "").strip()
                if val and _base._is_valid_thumb_url(val):
                    card_thumb = urljoin(resolved_url, val)
                    break

        cat_slugs: list[str] = []
        for cls in art.get("class") or []:
            mc = _CAT_SLUG_CLASS_RE.match(str(cls))
            if mc:
                cat_slugs.append(mc.group(1).lower())
        forum_name = cat_slugs[0].replace("-", " ").title() if cat_slugs else ""

        item: dict = {
            "title": title,
            "url": clean_url,
            "dt_ist": None,
            "is_pinned": False,
            "forum_name": forum_name,
            "cat_slugs": cat_slugs,
        }
        if card_thumb:
            item["card_thumb"] = card_thumb
        items.append(item)
    return items


def _extract_mmsbee_total_pages(soup: BeautifulSoup | None) -> int | None:
    if soup is None:
        return None
    nums: list[int] = []
    for a in soup.select(".pagination a, .page-numbers a, .page-numbers span"):
        txt = a.get_text(strip=True).replace(",", "")
        if txt.isdigit():
            nums.append(int(txt))
        href = a.get("href") or ""
        m = re.search(r"/page/(\d+)/?", href)
        if m:
            nums.append(int(m.group(1)))
    return max(nums) if nums else None


def _short_cat_id(slug: str) -> str:
    if slug == "all":
        return "all"
    return hashlib.md5(slug.encode("utf-8")).hexdigest()[:6]


def get_mmsbee_usable_forums(force_refresh: bool = False) -> list[dict]:
    """Return 'All Latest' homepage feed plus WordPress categories (cached)."""
    global _forums_cache_data, _forums_cache_ts
    now = time.monotonic()
    with _forums_cache_lock:
        if not force_refresh and _forums_cache_data and (now - _forums_cache_ts) < FORUM_CACHE_TTL:
            return [dict(item) for item in _forums_cache_data]

    base = MMSBEE_BASE_URL.rstrip("/") + "/"
    result: list[dict] = [{"id": "all", "title": "All Latest", "url": base, "stats": ""}]
    seen_slugs: set[str] = set()
    try:
        soup, resolved_url = _fetch_mmsbee_soup(base)
        for a in soup.select('a[href*="/category/"]'):
            full_url = urljoin(resolved_url, (a.get("href") or "").strip()).split("#")[0]
            if not is_mmsbee_category_url(full_url):
                continue
            clean_url = _clean_mmsbee_url(full_url)
            slug = _extract_cat_slug_from_url(clean_url)
            title = " ".join(a.get_text(" ", strip=True).split())
            if not slug or slug in seen_slugs or not title or len(title) < 2:
                continue
            seen_slugs.add(slug)
            result.append({
                "id": _short_cat_id(slug),
                "title": title,
                "url": clean_url,
                "stats": "",
            })
    except Exception as e:
        logger.warning(f"MmsBee category fetch failed (keeping All Latest): {e}")

    with _forums_cache_lock:
        _forums_cache_data = [dict(item) for item in result]
        _forums_cache_ts = time.monotonic()
    return result


def get_mmsbee_forum_posts(forum_url: str, limit: int = 5) -> list[dict]:
    soup, resolved_url = _fetch_mmsbee_soup(_build_mmsbee_page_url(forum_url, 1))
    items = _extract_mmsbee_articles(soup, resolved_url)
    return [{"title": it["title"], "url": it["url"]} for it in items[:limit]]


def _extract_post_published_ist(soup: BeautifulSoup) -> datetime | None:
    for sel in ('meta[property="article:published_time"]', 'meta[name="article:published_time"]', 'time[datetime]'):
        el = soup.select_one(sel)
        if not el:
            continue
        raw = el.get("content") or el.get("datetime") or ""
        dt = parse_iso_to_ist(raw)
        if dt is not None:
            return dt
    return None


def _attach_published_dates(items: list[dict], *, concurrency: int = 3) -> None:
    """Populate dt_ist on candidate listing items via cached get_mmsbee_post_details."""
    targets = [it for it in items if it.get("dt_ist") is None]
    if not targets:
        return
    workers = max(1, min(concurrency, len(targets)))

    def _one(it: dict) -> tuple[dict, datetime | None]:
        det = get_mmsbee_post_details(it["url"])
        return it, det.get("dt_ist")

    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(_one, it) for it in targets]
        for fut in as_completed(futs):
            try:
                it, dt = fut.result()
                it["dt_ist"] = dt
            except Exception as e:
                logger.debug(f"MmsBee date fetch failed: {e}")


def get_mmsbee_post_details(
    post_url: str,
    priority: list | None = None,
    forum_name: str | None = None,
    dt_ist=None,
    force_refresh: bool = False,
) -> dict:
    """Fetch and parse an MmsBee video post page reusing scraper_common link grouper."""
    if priority is None:
        priority = DEFAULT_PRIORITY

    cache_key = _mmsbee_cache_key(post_url)
    now = time.monotonic()
    if not force_refresh:
        with _post_cache_lock:
            entry = _post_details_cache.get(cache_key)
            if entry is not None:
                ts, cached_base = entry
                if (now - ts) < _POST_CACHE_TTL:
                    return _base._build_post_details_payload(cached_base, priority, forum_name, dt_ist)
                _post_details_cache.pop(cache_key, None)

    soup, resolved_url = _fetch_mmsbee_soup(post_url)

    h1 = soup.select_one("h1")
    title = " ".join(h1.get_text(" ", strip=True).split()) if h1 else ""
    if not title:
        title = _base._extract_title(soup)
    title = re.sub(r"\s*[-|]\s*mmsbee[a-z0-9.]*\s*$", "", title, flags=re.I).strip() or title or "Untitled Post"

    final_dt = _extract_post_published_ist(soup)

    # Prefer category badge inside the main article (skip top-nav menu links)
    article = soup.select_one("article.type-post, article.hentry, article") or soup
    extracted_forum = None
    cat_a = article.select_one('a[rel="category tag"], .post-categories a, .entry-categories a')
    if cat_a:
        extracted_forum = _base._shorten_forum_name(" ".join(cat_a.get_text(" ", strip=True).split()))
    if not extracted_forum:
        for cls in article.get("class") or []:
            mc = _CAT_SLUG_CLASS_RE.match(str(cls))
            if mc:
                extracted_forum = _base._shorten_forum_name(mc.group(1).replace("-", " ").title())
                break

    # Thumbnails: og:image first, then article <img> tags
    thumb_cands: list[str] = []
    seen_thumbs: set[str] = set()

    def _add_thumb(raw: str | None) -> None:
        if not raw or not _base._is_valid_thumb_url(raw):
            return
        full = urljoin(resolved_url, _base._clean_highres_image_url(raw))
        if full.startswith(("http://", "https://")) and full not in seen_thumbs:
            seen_thumbs.add(full)
            thumb_cands.append(full)

    og = soup.select_one('meta[property="og:image"]')
    if og:
        _add_thumb(og.get("content"))
    for img in article.select("img"):
        for attr in ("data-src", "data-lazy-src", "data-original", "src"):
            _add_thumb(img.get(attr))
        if len(thumb_cands) >= 6:
            break

    # Clean clone of article/entry body (remove related videos, share bars, sidebars)
    entry_src = article.select_one(".entry-content, .post-content") or article
    clean_scope = BeautifulSoup(str(entry_src), _base._BS_PARSER)
    for bad_sel in (
        ".related-posts",
        ".yarpp-related",
        ".videos-list",
        ".under-video-block",
        ".share",
        ".social-share",
        ".sharedaddy",
        "aside",
        "footer",
        "nav",
        "script",
        "style",
    ):
        for tag in clean_scope.select(bad_sel):
            tag.decompose()

    grouped, video_sections, _ = _base._extract_links_from_scope(clean_scope, resolved_url)

    base_payload = {
        "title": title,
        "forum_name": extracted_forum,
        "dt_ist": final_dt,
        "thumbnail": thumb_cands[0] if thumb_cands else None,
        "thumbnail_candidates": list(thumb_cands),
        "post_url": resolved_url,
        "all_grouped": _base._copy_grouped_links(grouped),
        "video_sections": _base._copy_sections(video_sections),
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


def search_mmsbee_topics(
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
    category_slug: str = "",
) -> dict:
    """Native WordPress /?s= search wrapper for mmsbee42.run."""
    pos_query, parsed_excludes = _base.split_search_terms(query)
    if not pos_query:
        return {"posts": [], "pages_scanned": 0, "total_pages": 0, "truncated": False, "cancelled": False}

    all_excludes = list(dict.fromkeys([e.lower() for e in (exclude_words or []) if e] + parsed_excludes))
    allowed_cat_slugs: set[str] = {category_slug.lower()} if category_slug else set()
    if not allowed_cat_slugs and node_ids:
        clean_nids = {str(n).strip() for n in node_ids if str(n).strip() and str(n).strip() != "all"}
        if clean_nids:
            try:
                for f in get_mmsbee_usable_forums():
                    if str(f.get("id")) in clean_nids:
                        slug = _extract_cat_slug_from_url(f.get("url", ""))
                        if slug:
                            allowed_cat_slugs.add(slug)
            except Exception:
                pass
    is_exact = (match_mode or "").strip().lower() == "exact"
    exact_phrase = pos_query.strip('"').strip().lower() if is_exact else ""
    tokens = [t.lower() for t in re.split(r"\s+", pos_query.strip('"')) if t]
    eff_max_pages = min(max(1, int(max_pages)), max(MAX_RANGE_PAGES, ADMIN_MAX_RANGE_PAGES))
    has_limit = bool(limit and int(limit) > 0)
    need_dates = start_dt is not None or end_dt is not None

    matched: list[dict] = []
    seen_keys: set[str] = set()
    pages_scanned = 0
    total_pages: int | None = None
    truncated = False
    cancelled = False

    for page_num in range(1, eff_max_pages + 1):
        if cancel_check and cancel_check():
            cancelled = True
            break
        if on_progress:
            try:
                on_progress(page_num, len(matched), total_pages or eff_max_pages)
            except Exception:
                pass

        soup, resolved_url = _fetch_mmsbee_soup(_build_mmsbee_search_url(pos_query.strip('"'), page=page_num))
        pages_scanned += 1
        if total_pages is None:
            total_pages = _extract_mmsbee_total_pages(soup)

        page_items = _extract_mmsbee_articles(soup, resolved_url)
        if not page_items:
            break

        cands: list[dict] = []
        new_raw = 0
        for it in page_items:
            ckey = _mmsbee_cache_key(it["url"])
            if ckey in seen_keys:
                continue
            seen_keys.add(ckey)
            new_raw += 1

            if allowed_cat_slugs and not allowed_cat_slugs.intersection(it.get("cat_slugs") or []):
                continue
            t_low = (it.get("title") or "").lower()
            if is_exact and exact_phrase and exact_phrase not in t_low:
                continue
            if not is_exact and search_in == "titles" and tokens:
                if match_mode == "or":
                    if not any(tok in t_low for tok in tokens):
                        continue
                else:
                    if not all(tok in t_low for tok in tokens):
                        continue
            if all_excludes and any(ex in t_low for ex in all_excludes):
                continue
            if exclude_url_fn and exclude_url_fn(it["url"]):
                continue
            cands.append(it)

        if need_dates and cands:
            _attach_published_dates(cands, concurrency=3)

        for it in cands:
            dt_val = it.get("dt_ist")
            if start_dt is not None and (dt_val is None or dt_val < start_dt):
                continue
            if end_dt is not None and (dt_val is None or dt_val > end_dt):
                continue
            matched.append(it)
            if has_limit and len(matched) >= limit:
                truncated = True
                break

        if has_limit and len(matched) >= limit:
            break
        if total_pages is not None and page_num >= total_pages:
            break
        if new_raw == 0:
            break
        if page_num == eff_max_pages:
            truncated = True

    return {
        "posts": matched,
        "pages_scanned": pages_scanned,
        "total_pages": total_pages,
        "truncated": truncated,
        "cancelled": cancelled,
    }


def get_mmsbee_filtered_forum_posts(
    forum_url: str,
    filter_spec: FilterSpec,
    *,
    on_progress=None,
    cancel_check=None,
) -> dict:
    """Paginated filtered scan for MmsBee homepage or category feed."""
    if filter_spec.kind == "search" and filter_spec.query:
        cat_slug = _extract_cat_slug_from_url(forum_url)
        res = search_mmsbee_topics(
            filter_spec.query,
            search_in="titles",
            match_mode="and",
            sortby="newest",
            limit=filter_spec.limit or 0,
            max_pages=filter_spec.max_pages,
            on_progress=on_progress,
            cancel_check=cancel_check,
            category_slug=cat_slug,
        )
        return {
            "posts": res["posts"],
            "pages_scanned": res["pages_scanned"],
            "truncated": res["truncated"],
            "cancelled": res["cancelled"],
        }

    matched: list[dict] = []
    seen: set[str] = set()
    pages_fetched = 0
    total_pages: int | None = None
    truncated = False
    cancelled = False
    consecutive_older = 0
    max_pages = min(max(1, filter_spec.max_pages), max(MAX_RANGE_PAGES, ADMIN_MAX_RANGE_PAGES))
    need_dates = filter_spec.kind != "latest_n"

    for page in range(1, max_pages + 1):
        if cancel_check and cancel_check():
            cancelled = True
            break
        if on_progress:
            try:
                on_progress(page, len(matched), total_pages or max_pages)
            except Exception:
                pass

        soup, resolved_url = _fetch_mmsbee_soup(_build_mmsbee_page_url(forum_url, page))
        pages_fetched += 1
        if total_pages is None:
            total_pages = _extract_mmsbee_total_pages(soup)

        raw_items = _extract_mmsbee_articles(soup, resolved_url)
        if not raw_items:
            break

        page_new: list[dict] = []
        for it in raw_items:
            ckey = _mmsbee_cache_key(it["url"])
            if ckey in seen:
                continue
            seen.add(ckey)
            page_new.append(it)

        if not page_new:
            break

        if not need_dates:
            for it in page_new:
                matched.append(it)
                if filter_spec.limit and len(matched) >= filter_spec.limit:
                    return {
                        "posts": matched,
                        "pages_scanned": pages_fetched,
                        "truncated": False,
                        "cancelled": False,
                    }
        else:
            _attach_published_dates(page_new, concurrency=3)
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

        if total_pages is not None and page >= total_pages:
            break
        if page == max_pages and (total_pages is None or max_pages < total_pages):
            truncated = True

    return {
        "posts": matched,
        "pages_scanned": pages_fetched,
        "truncated": truncated,
        "cancelled": cancelled,
    }


def get_mmsbee_site_recent_posts(
    *,
    limit: int = 10,
    per_forum_limit: int = 32,
    fallback_forum_url: str | None = None,
) -> list[dict]:
    """Fetch latest posts from MmsBee homepage feed in a single HTTP request (newest-first)."""
    url = f"{MMSBEE_BASE_URL.rstrip('/')}/"
    soup, resolved_url = _fetch_mmsbee_soup(url)
    items = _extract_mmsbee_articles(soup, resolved_url)
    cap = limit if limit and limit > 0 else len(items)
    if per_forum_limit and per_forum_limit > 0:
        cap = min(cap, per_forum_limit) if limit and limit > 0 else per_forum_limit
    return items[:cap]


def get_mmsbee_site_filtered_posts(
    filter_spec: FilterSpec,
    *,
    max_pages_per_forum: int = 3,
    fallback_forum_url: str | None = None,
) -> dict:
    """Scan MmsBee homepage feed for catch-up posts within filter_spec window."""
    scoped = FilterSpec(
        kind=filter_spec.kind,
        label=filter_spec.label,
        start_dt=filter_spec.start_dt,
        end_dt=filter_spec.end_dt,
        query=filter_spec.query,
        limit=0,
        max_pages=min(max(1, filter_spec.max_pages), max_pages_per_forum),
    )
    res = get_mmsbee_filtered_forum_posts(f"{MMSBEE_BASE_URL.rstrip('/')}/", scoped)
    posts = res.get("posts") or []
    min_dt = datetime.min.replace(tzinfo=timezone.utc)
    posts.sort(key=lambda p: p.get("dt_ist") or min_dt, reverse=True)
    return {"posts": posts, "forums_scanned": 1, "errors": 0}
