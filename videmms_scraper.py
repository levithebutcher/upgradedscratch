# videmms_scraper.py
# ---------------------------------------------------------------
# Dedicated scraper adapter for VideMMS24 (https://videmms24.com)
#   - Uses /index.php?/ query-style IPS URLs (forums, topics, search)
#   - Own retry/backoff fetcher (handles transient TLS/curl 35 resets)
#   - Low default concurrency (2-3 workers) to avoid origin resets
#   - Reuses shared extraction helpers from scraper_common.py (no duplicate logic)
# ---------------------------------------------------------------

from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import replace
from datetime import datetime, timezone
import logging
import re
import threading
import time
from urllib.parse import urlencode, urljoin, urlparse, urlunparse

from bs4 import BeautifulSoup

from config import (
    ADMIN_MAX_RANGE_PAGES,
    DEFAULT_PRIORITY,
    FORUM_CACHE_TTL,
    MAX_RANGE_PAGES,
    VIDEMMS_BASE_URL,
    VIDEMMS_MIRROR_DOMAINS,
)
import scraper_common as _base
from time_filters import FilterSpec, parse_iso_to_ist, parse_relative_to_ist

logger = logging.getLogger(__name__)

_TOPIC_ID_RE = re.compile(r"/topic/(\d+)(?:-|/|$)", re.I)
_FORUM_ID_RE = re.compile(r"/forum/(\d+)(?:-|/|$)", re.I)
_PAGE_SUFFIX_RE = re.compile(r"/page/\d+/?", re.I)

# Guest-blocked (HTTP 403 / 1F176/3) and non-video admin/rule forums on videmms24.com
_EXCLUDED_FORUM_IDS = {"20", "21", "38", "40", "41"}
_EXCLUDED_TITLE_TOKENS = ("recycle bin", "guidelines and rules", "posting tutorials")
_forbidden_lock = threading.Lock()
_forbidden_forum_ids: set[str] = set()

_forums_cache_lock = threading.Lock()
_forums_cache_data: list[dict] = []
_forums_cache_ts: float = 0.0

_post_cache_lock = threading.Lock()
_post_details_cache: dict[str, tuple[float, dict]] = {}
_POST_CACHE_TTL = 1800.0
_POST_CACHE_MAX = 400


def _split_index_php_url(url: str) -> tuple[str, str, str, str]:
    """
    Split an IPS index.php?/ route URL into (scheme, netloc, route_path, extra_qs).
    Example:
      'https://videmms24.com/index.php?/forum/84-desi-new-videos-hd-sd/page/2/&sortby=x'
      -> ('https', 'videmms24.com', '/forum/84-desi-new-videos-hd-sd/page/2/', 'sortby=x')
    """
    parsed = urlparse(str(url or "").strip())
    scheme = parsed.scheme or "https"
    netloc = parsed.netloc or (urlparse(VIDEMMS_BASE_URL).netloc or "videmms24.com")
    query = parsed.query or ""
    if query.startswith("/"):
        if "&" in query:
            route, extra_qs = query.split("&", 1)
        else:
            route, extra_qs = query, ""
        return scheme, netloc, route, extra_qs
    return scheme, netloc, parsed.path or "/", query


def _videmms_cache_key(post_url: str) -> str:
    _, _, route, _ = _split_index_php_url(post_url)
    m = _TOPIC_ID_RE.search(route + "/")
    if m:
        return f"videmms:topic:{m.group(1)}"
    return f"videmms:{route.rstrip('/').lower()}"


def is_valid_videmms_url(url: str) -> bool:
    """Return True if URL belongs to videmms24.com (or configured VideMMS mirror)."""
    try:
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https"):
            return False
        host = _base._extract_hostname(url)
        return any(_base._is_domain_match(host, d) for d in VIDEMMS_MIRROR_DOMAINS)
    except Exception:
        return False


def is_videmms_topic_url(url: str) -> bool:
    if not is_valid_videmms_url(url):
        return False
    _, _, route, _ = _split_index_php_url(url)
    return bool(_TOPIC_ID_RE.search(route + "/"))


def _clean_videmms_topic_url(url: str) -> str:
    """Normalize topic URL preserving index.php?/topic/<id>-<slug>/ (drops page/N and extra query params)."""
    scheme, netloc, route, _ = _split_index_php_url(url)
    route = _PAGE_SUFFIX_RE.sub("/", route)
    if not route.startswith("/"):
        route = "/" + route
    if not route.endswith("/"):
        route += "/"
    return f"{scheme}://{netloc}/index.php?{route}"


def _clean_videmms_forum_url(url: str) -> str:
    scheme, netloc, route, _ = _split_index_php_url(url)
    route = _PAGE_SUFFIX_RE.sub("/", route)
    if not route.startswith("/"):
        route = "/" + route
    if not route.endswith("/"):
        route += "/"
    return f"{scheme}://{netloc}/index.php?{route}"


def _build_videmms_forum_page_url(forum_url: str, page: int = 1) -> str:
    """
    Build verified VideMMS24 paginated forum URL:
      https://videmms24.com/index.php?/forum/84-.../page/2/&sortby=forums_topics.start_date&sortdirection=desc
    """
    scheme, netloc, route, _ = _split_index_php_url(forum_url)
    route = _PAGE_SUFFIX_RE.sub("/", route)
    if not route.startswith("/"):
        route = "/" + route
    if not route.endswith("/"):
        route += "/"
    if page > 1:
        route = f"{route}page/{page}/"
    return f"{scheme}://{netloc}/index.php?{route}&sortby=forums_topics.start_date&sortdirection=desc"


def _fetch_videmms_soup(url: str, *, max_attempts: int = 4) -> tuple[BeautifulSoup, str]:
    """
    Fetch HTML from videmms24.com with retry/backoff to survive transient curl(35) TLS resets.
    """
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
                wait_s = 1.0 * (attempt + 1)
                logger.debug(f"VideMMS retry {attempt + 1}/{max_attempts} after ({e}): {url}")
                time.sleep(wait_s)
                continue
        except Exception as e:
            last_err = e
            if attempt + 1 < max_attempts:
                time.sleep(1.0 * (attempt + 1))
                continue
    raise last_err or RuntimeError(f"VideMMS connection failed: {url}")


def _extract_videmms_forum_items(soup: BeautifulSoup, resolved_url: str) -> list[dict]:
    """Extract topic items from a VideMMS24 forum page (preserving index.php?/topic/... URLs)."""
    items: list[dict] = []
    seen: set[str] = set()

    cards = (
        soup.select("div.tthumb_gal_item")
        or soup.select("div.tthumb_gal_border")
        or soup.select("div.tthumb_grid_item")
    )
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
        link_elem = title_container.find("a", href=re.compile(r"/topic/", re.I)) if title_container else None
        if link_elem is None:
            for cand_a in card.find_all("a", href=re.compile(r"/topic/", re.I)):
                if _base._extract_candidate_title(cand_a):
                    link_elem = cand_a
                    break
        if link_elem is None:
            link_elem = card.find("a", href=re.compile(r"/topic/", re.I))
        if link_elem is None:
            continue

        full_url = urljoin(resolved_url, link_elem["href"].strip())
        if not is_videmms_topic_url(full_url):
            continue
        clean_url = _clean_videmms_topic_url(full_url)
        ckey = _videmms_cache_key(clean_url)
        if ckey in seen:
            continue
        seen.add(ckey)

        title = _base._extract_candidate_title(link_elem) or "Untitled Post"
        item = {
            "title": title,
            "url": clean_url,
            "dt_ist": _base._extract_card_timestamp_ist(card),
            "is_pinned": _base._is_pinned_card(card),
        }
        card_thumb = _base._extract_card_thumb_url(card, resolved_url)
        if card_thumb:
            item["card_thumb"] = card_thumb
        items.append(item)

    if items:
        return items

    # Fallback anchor scan
    by_key: dict[str, dict] = {}
    for a in soup.find_all("a", href=True):
        if a.find_parent(["aside", "header", "footer"]) or a.find_parent(id="ipsLayout_sidebar"):
            continue
        full_url = urljoin(resolved_url, a["href"].strip())
        if not is_videmms_topic_url(full_url):
            continue
        clean_url = _clean_videmms_topic_url(full_url)
        ckey = _videmms_cache_key(clean_url)
        cand_title = _base._extract_candidate_title(a)
        if ckey not in by_key:
            parent_card = a.find_parent(class_=re.compile(r"tthumb_gal_item|tthumb_gal_border|tthumb_grid_item|ipsDataItem", re.I))
            if parent_card is None:
                cur = a.parent
                while cur is not None and getattr(cur, "name", "") not in ("ol", "ul", "main", "body", "[document]"):
                    if cur.find("time"):
                        parent_card = cur
                        break
                    cur = cur.parent
            by_key[ckey] = {
                "title": cand_title or "Untitled Post",
                "url": clean_url,
                "dt_ist": _base._extract_card_timestamp_ist(parent_card),
                "is_pinned": _base._is_pinned_card(parent_card),
            }
        elif cand_title and (by_key[ckey]["title"] == "Untitled Post" or len(cand_title) > len(by_key[ckey]["title"])):
            by_key[ckey]["title"] = cand_title
    return list(by_key.values())


def _is_excluded_videmms_forum(fid: str, title: str) -> bool:
    if str(fid) in _EXCLUDED_FORUM_IDS:
        return True
    t_low = (title or "").strip().lower()
    if any(tok in t_low for tok in _EXCLUDED_TITLE_TOKENS):
        return True
    with _forbidden_lock:
        return str(fid) in _forbidden_forum_ids


def _mark_forum_forbidden(fid: str, title: str, url: str) -> None:
    with _forbidden_lock:
        if str(fid) in _forbidden_forum_ids:
            return
        _forbidden_forum_ids.add(str(fid))
    logger.info(f"VideMMS forum {fid} ({title!r}) returned HTTP 403 (restricted); skipping for this session: {url}")


def get_videmms_usable_forums(force_refresh: bool = False) -> list[dict]:
    """Fetch usable video forums from videmms24.com homepage (cached)."""
    global _forums_cache_data, _forums_cache_ts
    now = time.monotonic()
    with _forums_cache_lock:
        if not force_refresh and _forums_cache_data and (now - _forums_cache_ts) < FORUM_CACHE_TTL:
            return [dict(item) for item in _forums_cache_data]

    soup, resolved_url = _fetch_videmms_soup(f"{VIDEMMS_BASE_URL}/")
    forums_by_id: dict[str, dict] = {}

    for row in soup.select("li.cForumRow"):
        title_a = row.select_one("h4 a[href*='/forum/']") or row.find("a", href=re.compile(r"/forum/", re.I))
        if not title_a:
            continue
        full_url = urljoin(resolved_url, title_a["href"].strip()).split("#")[0]
        if not is_valid_videmms_url(full_url):
            continue
        clean_url = _clean_videmms_forum_url(full_url)
        m_id = _FORUM_ID_RE.search(clean_url)
        if not m_id:
            continue
        fid = m_id.group(1)
        title = " ".join(title_a.get_text(" ", strip=True).split())
        stats_el = row.select_one(".ipsDataItem_stats")
        stats_txt = " ".join(stats_el.get_text(" ", strip=True).split()) if stats_el else ""
        if _is_excluded_videmms_forum(fid, title) or not _base._is_usable_video_forum(title, clean_url, stats_txt):
            continue
        forums_by_id.setdefault(fid, {"id": fid, "title": title, "url": clean_url, "stats": stats_txt})

    if not forums_by_id:
        for a in soup.find_all("a", href=re.compile(r"/forum/\d+", re.I)):
            full_url = urljoin(resolved_url, a["href"].strip()).split("#")[0]
            if not is_valid_videmms_url(full_url):
                continue
            clean_url = _clean_videmms_forum_url(full_url)
            m_id = _FORUM_ID_RE.search(clean_url)
            if not m_id:
                continue
            fid = m_id.group(1)
            title = " ".join(a.get_text(" ", strip=True).split())
            if title and not _is_excluded_videmms_forum(fid, title) and _base._is_usable_video_forum(title, clean_url, "1"):
                forums_by_id.setdefault(fid, {"id": fid, "title": title, "url": clean_url, "stats": ""})

    result = list(forums_by_id.values())
    if result:
        with _forums_cache_lock:
            _forums_cache_data = [dict(item) for item in result]
            _forums_cache_ts = time.monotonic()
    return result


def get_videmms_forum_posts(forum_url: str, limit: int = 5) -> list[dict]:
    sorted_url = _build_videmms_forum_page_url(forum_url, page=1)
    soup, resolved_url = _fetch_videmms_soup(sorted_url)
    items = _extract_videmms_forum_items(soup, resolved_url)
    non_pinned = [it for it in items if not it["is_pinned"]] or items
    return [{"title": it["title"], "url": it["url"]} for it in non_pinned[:limit]]


def _extract_videmms_search_items(soup: BeautifulSoup, resolved_url: str) -> list[dict]:
    """Parse native IPS /index.php?/search/ rows while preserving index.php?/topic/... URLs."""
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
        full_url = urljoin(resolved_url, href)
        if not is_videmms_topic_url(full_url):
            continue
        clean_url = _clean_videmms_topic_url(full_url)
        ckey = _videmms_cache_key(clean_url)
        if ckey in seen_ids:
            continue
        seen_ids.add(ckey)

        title = " ".join(link.get_text(" ", strip=True).split()) or _base._extract_candidate_title(link)
        if not title:
            continue

        forum_a = row.select_one('p.ipsStreamItem_status a[href*="/forum/"]')
        forum_name = _base._shorten_forum_name(" ".join(forum_a.get_text(" ", strip=True).split())) if forum_a else None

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
            "url": clean_url,
            "dt_ist": dt_ist,
            "forum_name": forum_name,
            "is_pinned": False,
        })
    return items


def search_videmms_topics(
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
    """Native IPS /index.php?/search/ wrapper for videmms24.com."""
    pos_query, parsed_excludes = _base.split_search_terms(query)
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
        params["start_after"] = str(max(0, int(start_dt.timestamp()) - 86400))
    if end_dt is not None:
        params["start_before"] = str(int(end_dt.timestamp()) + 86400)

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

        p = dict(params)
        if page_num > 1:
            p["page"] = str(page_num)
        url = f"{VIDEMMS_BASE_URL}/index.php?/search/&{urlencode(p)}"
        soup, resolved_url = _fetch_videmms_soup(url)
        pages_scanned += 1
        if total_pages is None:
            total_pages = _base._extract_total_pages(soup)

        page_items = _extract_videmms_search_items(soup, resolved_url)
        if not page_items:
            break

        new_raw_on_page = 0
        for it in page_items:
            ckey = _videmms_cache_key(it["url"])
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
            if has_limit and len(matched) >= limit:
                truncated = True
                break

        if has_limit and len(matched) >= limit:
            break
        if total_pages is not None and page_num >= total_pages:
            break
        if total_pages is None and (len(page_items) < 25 or new_raw_on_page == 0):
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


def get_videmms_filtered_forum_posts(
    forum_url: str,
    filter_spec: FilterSpec,
    *,
    on_progress=None,
    cancel_check=None,
) -> dict:
    """Paginated filtered scan for a single VideMMS24 forum."""
    if filter_spec.kind == "search" and filter_spec.query:
        _, _, route, _ = _split_index_php_url(forum_url)
        m_fid = _FORUM_ID_RE.search(route + "/")
        if m_fid:
            try:
                res = search_videmms_topics(
                    filter_spec.query,
                    node_ids=[m_fid.group(1)],
                    search_in="titles",
                    match_mode="and",
                    sortby="newest",
                    limit=filter_spec.limit or 0,
                    max_pages=filter_spec.max_pages,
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
                logger.warning(f"VideMMS native search failed for forum {m_fid.group(1)} ({e}); falling back to page scan.")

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
        page_url = _build_videmms_forum_page_url(forum_url, page=p)
        soup, resolved_url = _fetch_videmms_soup(page_url)
        items = _extract_videmms_forum_items(soup, resolved_url)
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

    total_pages = _base._extract_total_pages(p1_soup)
    start_page = 1

    # Binary search jump when page 1's non-pinned posts are all newer than end_dt
    p1_oldest = _base._page_oldest_dt(p1_items)
    if (
        filter_spec.kind not in ("latest_n", "search")
        and filter_spec.end_dt is not None
        and total_pages is not None
        and total_pages > 1
        and p1_oldest is not None
        and p1_oldest > filter_spec.end_dt
    ):
        for item in p1_items:
            ckey = _videmms_cache_key(item["url"])
            if item["is_pinned"] and ckey not in seen and filter_spec.matches(item["dt_ist"], title=item.get("title")):
                seen.add(ckey)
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
            mid_oldest = _base._page_oldest_dt(mid_items)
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

        last_oldest = _base._page_oldest_dt(page_cache.get(best_page, []))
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
            ckey = _videmms_cache_key(item["url"])
            if ckey in seen:
                continue
            seen.add(ckey)
            new_on_page += 1

            dt_val = item.get("dt_ist")
            is_pinned = bool(item.get("is_pinned"))

            if filter_spec.kind == "latest_n":
                if not is_pinned:
                    matched.append(item)
                    if filter_spec.limit and len(matched) >= filter_spec.limit:
                        hit_stop = True
                        break
                continue

            if filter_spec.matches(dt_val, title=item.get("title")):
                matched.append(item)
                consecutive_older = 0
                if filter_spec.limit and len(matched) >= filter_spec.limit:
                    truncated = True
                    hit_stop = True
                    break
            elif (
                not is_pinned
                and filter_spec.start_dt is not None
                and dt_val is not None
                and dt_val < filter_spec.start_dt
            ):
                consecutive_older += 1
                if consecutive_older >= 5:
                    hit_stop = True
                    break

        if hit_stop:
            break
        if new_on_page == 0:
            break
        if total_pages is not None and page >= total_pages:
            break
        if page == end_scan_page and (total_pages is None or end_scan_page < total_pages):
            truncated = True

    return {
        "posts": matched,
        "pages_scanned": pages_fetched,
        "truncated": truncated,
        "cancelled": cancelled,
    }


def get_videmms_site_recent_posts(
    *,
    limit: int = 10,
    per_forum_limit: int = 5,
    concurrency: int = 2,
    fallback_forum_url: str | None = None,
) -> list[dict]:
    """Scan usable VideMMS24 forums at low concurrency to avoid curl(35) resets."""
    forums = get_videmms_usable_forums(force_refresh=False)
    if not forums and fallback_forum_url:
        forums = [{"id": "default", "title": "VideMMS Forum", "url": fallback_forum_url}]
    if not forums:
        return []

    def _scan_one(f: dict) -> list[dict]:
        sorted_url = _build_videmms_forum_page_url(f["url"], page=1)
        soup, resolved_url = _fetch_videmms_soup(sorted_url)
        items = _extract_videmms_forum_items(soup, resolved_url)
        non_pinned = [it for it in items if not it["is_pinned"]] or items
        return [
            {
                "title": it["title"],
                "url": it["url"],
                "dt_ist": it.get("dt_ist"),
                "is_pinned": bool(it.get("is_pinned", False)),
                "forum_title": f.get("title", ""),
            }
            for it in non_pinned[:per_forum_limit]
        ]

    all_items: list[dict] = []
    seen_keys: set[str] = set()
    errors = 0
    last_err: Exception | None = None
    workers = max(1, min(concurrency, len(forums)))

    with ThreadPoolExecutor(max_workers=workers) as ex:
        fut_to_f = {ex.submit(_scan_one, f): f for f in forums}
        for fut in as_completed(fut_to_f):
            f = fut_to_f[fut]
            try:
                for it in fut.result():
                    ckey = _videmms_cache_key(it["url"])
                    if ckey not in seen_keys:
                        seen_keys.add(ckey)
                        all_items.append(it)
            except Exception as e:
                if getattr(e, "status_code", 0) == 403:
                    _mark_forum_forbidden(f["id"], f.get("title", ""), f["url"])
                    continue
                errors += 1
                last_err = e
                logger.warning(f"VideMMS poll forum {f['id']} ({f.get('title', '')}) scan failed: {e}")

    if not all_items and errors == len(forums) and last_err is not None:
        raise last_err

    min_dt = datetime.min.replace(tzinfo=timezone.utc)
    all_items.sort(key=lambda p: p.get("dt_ist") or min_dt, reverse=True)
    return all_items[:limit] if limit > 0 else all_items


def get_videmms_site_filtered_posts(
    filter_spec: FilterSpec,
    *,
    max_pages_per_forum: int = 5,
    concurrency: int = 2,
    fallback_forum_url: str | None = None,
) -> dict:
    """Scan usable VideMMS24 forums for catch-up posts within filter_spec window."""
    forums = get_videmms_usable_forums(force_refresh=False)
    if not forums and fallback_forum_url:
        forums = [{"id": "default", "title": "VideMMS Forum", "url": fallback_forum_url}]
    if not forums:
        return {"posts": [], "forums_scanned": 0, "errors": 0}

    scoped_spec = replace(
        filter_spec,
        limit=0,
        max_pages=min(max(1, filter_spec.max_pages), max_pages_per_forum),
    )

    def _scan_one(f: dict) -> list[dict]:
        res = get_videmms_filtered_forum_posts(f["url"], scoped_spec)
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
        fut_to_f = {ex.submit(_scan_one, f): f for f in forums}
        for fut in as_completed(fut_to_f):
            f = fut_to_f[fut]
            try:
                for it in fut.result():
                    ckey = _videmms_cache_key(it["url"])
                    if ckey not in seen_keys:
                        seen_keys.add(ckey)
                        merged.append(it)
            except Exception as e:
                if getattr(e, "status_code", 0) == 403:
                    _mark_forum_forbidden(f["id"], f.get("title", ""), f["url"])
                    continue
                errors += 1
                last_err = e
                logger.warning(f"VideMMS catchup forum {f['id']} ({f.get('title', '')}) scan failed: {e}")

    if not merged and errors == len(forums) and last_err is not None:
        raise last_err

    min_dt = datetime.min.replace(tzinfo=timezone.utc)
    merged.sort(key=lambda p: p.get("dt_ist") or min_dt, reverse=True)
    return {"posts": merged, "forums_scanned": len(forums), "errors": errors}


def get_videmms_post_details(
    post_url: str,
    priority: list | None = None,
    forum_name: str | None = None,
    dt_ist=None,
    force_refresh: bool = False,
) -> dict:
    """Fetch and parse a VideMMS24 topic page reusing shared extraction logic."""
    if priority is None:
        priority = DEFAULT_PRIORITY

    cache_key = _videmms_cache_key(post_url)
    now = time.monotonic()
    if not force_refresh:
        with _post_cache_lock:
            entry = _post_details_cache.get(cache_key)
            if entry is not None:
                ts, cached_base = entry
                if (now - ts) < _POST_CACHE_TTL:
                    return _base._build_post_details_payload(cached_base, priority, forum_name, dt_ist)
                _post_details_cache.pop(cache_key, None)

    soup, resolved_url = _fetch_videmms_soup(post_url)

    title = _base._extract_title(soup)
    title = re.sub(r"\s*[-|]\s*VideMMS\d*.*$", "", title, flags=re.I).strip() or title
    extracted_forum = _base._extract_forum_name(soup)
    final_dt = _base._extract_post_datetime_ist(soup)
    thumbnail_candidates = _base._extract_thumbnail_candidates(soup, resolved_url)
    thumbnail = thumbnail_candidates[0] if thumbnail_candidates else None
    grouped, video_sections, comment_grouped, related_topics = _base._extract_streaming_links(soup, resolved_url)

    base_payload = {
        "title": title,
        "forum_name": extracted_forum,
        "dt_ist": final_dt,
        "thumbnail": thumbnail,
        "thumbnail_candidates": list(thumbnail_candidates),
        "post_url": resolved_url,
        "all_grouped": _base._copy_grouped_links(grouped),
        "video_sections": _base._copy_sections(video_sections),
        "comment_all_grouped": _base._copy_grouped_links(comment_grouped),
        "related_topics": [dict(rt) for rt in related_topics],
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
