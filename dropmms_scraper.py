# dropmms_scraper.py
# ---------------------------------------------------------------
# Dedicated DropMMS IPS forum scraper & mirror fallback pool.
# Reuses shared transport/parsing/thumbnail helpers from scraper_common.py.
# ---------------------------------------------------------------

from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import replace
from datetime import datetime, timezone
import logging
import re
import threading
import time
from urllib.parse import parse_qs, urlencode, urljoin, urlparse, urlunparse

from bs4 import BeautifulSoup

from config import (
    ADMIN_MAX_RANGE_PAGES,
    BASE_URL,
    DEFAULT_PRIORITY,
    FORUM_CACHE_TTL,
    FORUM_URL_PATTERN,
    MAX_RANGE_PAGES,
    MIRROR_DOMAINS,
    SITE_DOMAINS,
    TOPIC_URL_PATTERN,
)
from scraper_common import (
    _FORUM_ID_RE,
    _TOPIC_ID_RE,
    _build_post_details_payload,
    _copy_grouped_links,
    _copy_sections,
    _extract_candidate_title,
    _extract_card_thumb_url,
    _extract_card_timestamp_ist,
    _extract_forum_name,
    _extract_hostname,
    _extract_post_datetime_ist,
    _extract_streaming_links,
    _extract_thumbnail_candidates,
    _extract_title,
    _extract_total_pages,
    _fetch_single,
    _is_domain_match,
    _is_pinned_card,
    _is_usable_video_forum,
    _normalize_related_topic_url,
    _page_oldest_dt,
    _shorten_forum_name,
    split_search_terms,
)
from time_filters import FilterSpec, parse_iso_to_ist, parse_relative_to_ist

logger = logging.getLogger(__name__)

_mirror_lock = threading.Lock()
_working_mirror: str | None = None
_failed_mirrors: dict[str, float] = {}
_MIRROR_FAIL_TTL = 300.0  # seconds

_post_cache_lock = threading.Lock()
_post_details_cache: dict[str, tuple[float, dict]] = {}
_POST_DETAILS_CACHE_TTL = 120.0  # seconds
_POST_DETAILS_CACHE_MAX = 256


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
