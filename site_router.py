# site_router.py
# ---------------------------------------------------------------
# Lightweight multi-site dispatcher routing between:
#   - "dropmms"  -> dropmms_scraper.py
#   - "videmms"  -> videmms_scraper.py
#   - "mmstown"  -> mmstown_scraper.py
#   - "mmsbee"   -> mmsbee_scraper.py
#   - "desihub"  -> next_direct_scraper.py
#   - "desibabe" -> next_direct_scraper.py
# ---------------------------------------------------------------

from datetime import datetime

from config import (
    DESIBABE_ENABLED,
    DESIHUB_ENABLED,
    DESIJUGAR_ENABLED,
    MMSBEE_ENABLED,
    MMSMAZA_ENABLED,
    MMSTOWN_ENABLED,
    OMAAL63_ENABLED,
    VIDEMMS_ENABLED,
)
import dropmms_scraper as _dropmms
import mmsbee_scraper as _mmsbee
import mmstown_scraper as _mmstown
import next_direct_scraper as _next_direct
import videmms_scraper as _videmms
import wp_stream_scraper as _wp_stream
from time_filters import FilterSpec

SITE_LABELS = {
    "dropmms": "DropMMS",
    "videmms": "VideMMS24",
    "mmstown": "MMSTown",
    "mmsbee": "MmsBee",
    "desihub": "DesiHub",
    "desibabe": "DesiBabe",
    "mmsmaza": "MmsMaza",
    "desijugar": "DesiJugar",
    "omaal63": "Omaal63",
}

SUPPORTED_SITES = tuple(
    k
    for k, en in (
        ("dropmms", True),
        ("videmms", VIDEMMS_ENABLED),
        ("mmstown", MMSTOWN_ENABLED),
        ("mmsbee", MMSBEE_ENABLED),
        ("desihub", DESIHUB_ENABLED),
        ("desibabe", DESIBABE_ENABLED),
        ("mmsmaza", MMSMAZA_ENABLED),
        ("desijugar", DESIJUGAR_ENABLED),
        ("omaal63", OMAAL63_ENABLED),
    )
    if en
)

# Sites that provide a real search endpoint (DesiHub / DesiBabe have no search)
SEARCHABLE_SITES = tuple(k for k in SUPPORTED_SITES if k not in ("desihub", "desibabe"))


def detect_site_key(url: str) -> str | None:
    """Detect site key from a pasted topic/post/forum URL."""
    if not url or not isinstance(url, str):
        return None
    if _videmms.is_valid_videmms_url(url):
        return "videmms"
    if _mmstown.is_valid_mmstown_url(url):
        return "mmstown"
    if _mmsbee.is_valid_mmsbee_url(url):
        return "mmsbee"
    next_sk = _next_direct.detect_next_site_key(url)
    if next_sk:
        return next_sk
    wp_sk = _wp_stream.detect_wp_stream_site_key(url)
    if wp_sk:
        return wp_sk
    if _dropmms.is_valid_dropmms_url(url):
        return "dropmms"
    return None


def is_valid_any_site_url(url: str) -> bool:
    return detect_site_key(url) is not None


def get_usable_forums_for_site(site_key: str = "dropmms", force_refresh: bool = False) -> list[dict]:
    if site_key == "videmms":
        return _videmms.get_videmms_usable_forums(force_refresh=force_refresh)
    if site_key == "mmstown":
        return _mmstown.get_mmstown_usable_forums(force_refresh=force_refresh)
    if site_key == "mmsbee":
        return _mmsbee.get_mmsbee_usable_forums(force_refresh=force_refresh)
    if site_key in _next_direct.NEXT_SITES:
        return _next_direct.get_next_usable_forums(site_key, force_refresh=force_refresh)
    if site_key in _wp_stream.WP_STREAM_SITES:
        return _wp_stream.get_wp_stream_usable_forums(site_key, force_refresh=force_refresh)
    return _dropmms.get_usable_forums(force_refresh=force_refresh)


def get_filtered_forum_posts_for_site(
    forum_url: str,
    filter_spec: FilterSpec,
    *,
    site_key: str | None = None,
    on_progress=None,
    cancel_check=None,
) -> dict:
    sk = site_key or detect_site_key(forum_url) or "dropmms"
    if sk == "videmms":
        return _videmms.get_videmms_filtered_forum_posts(
            forum_url, filter_spec, on_progress=on_progress, cancel_check=cancel_check
        )
    if sk == "mmstown":
        return _mmstown.get_mmstown_filtered_forum_posts(
            forum_url, filter_spec, on_progress=on_progress, cancel_check=cancel_check
        )
    if sk == "mmsbee":
        return _mmsbee.get_mmsbee_filtered_forum_posts(
            forum_url, filter_spec, on_progress=on_progress, cancel_check=cancel_check
        )
    if sk in _next_direct.NEXT_SITES:
        return _next_direct.get_next_filtered_forum_posts(
            sk, forum_url, filter_spec, on_progress=on_progress, cancel_check=cancel_check
        )
    if sk in _wp_stream.WP_STREAM_SITES:
        return _wp_stream.get_wp_stream_filtered_forum_posts(
            sk, forum_url, filter_spec, on_progress=on_progress, cancel_check=cancel_check
        )
    return _dropmms.get_filtered_forum_posts(
        forum_url, filter_spec, on_progress=on_progress, cancel_check=cancel_check
    )


def get_post_details_for_site(
    post_url: str,
    priority: list | None = None,
    forum_name: str | None = None,
    dt_ist=None,
    force_refresh: bool = False,
    site_key: str | None = None,
) -> dict:
    sk = site_key or detect_site_key(post_url) or "dropmms"
    if sk == "videmms":
        return _videmms.get_videmms_post_details(
            post_url,
            priority=priority,
            forum_name=forum_name,
            dt_ist=dt_ist,
            force_refresh=force_refresh,
        )
    if sk == "mmstown":
        return _mmstown.get_mmstown_post_details(
            post_url,
            priority=priority,
            forum_name=forum_name,
            dt_ist=dt_ist,
            force_refresh=force_refresh,
        )
    if sk == "mmsbee":
        return _mmsbee.get_mmsbee_post_details(
            post_url,
            priority=priority,
            forum_name=forum_name,
            dt_ist=dt_ist,
            force_refresh=force_refresh,
        )
    if sk in _next_direct.NEXT_SITES:
        return _next_direct.get_next_post_details(
            sk,
            post_url,
            priority=priority,
            forum_name=forum_name,
            dt_ist=dt_ist,
            force_refresh=force_refresh,
        )
    if sk in _wp_stream.WP_STREAM_SITES:
        return _wp_stream.get_wp_stream_post_details(
            sk,
            post_url,
            priority=priority,
            forum_name=forum_name,
            dt_ist=dt_ist,
            force_refresh=force_refresh,
        )
    return _dropmms.get_post_details(
        post_url,
        priority=priority,
        forum_name=forum_name,
        dt_ist=dt_ist,
        force_refresh=force_refresh,
    )


def search_site_topics_for_site(
    query: str,
    *,
    site_key: str = "dropmms",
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
    if site_key in _next_direct.NEXT_SITES:
        return {"posts": [], "pages_scanned": 0, "total_pages": 0, "truncated": False, "cancelled": False}
    if site_key in _wp_stream.WP_STREAM_SITES:
        return _wp_stream.search_wp_stream_topics(
            site_key,
            query,
            node_ids=node_ids,
            search_in=search_in,
            match_mode=match_mode,
            sortby=sortby,
            start_dt=start_dt,
            end_dt=end_dt,
            exclude_words=exclude_words,
            limit=limit,
            max_pages=max_pages,
            exclude_url_fn=exclude_url_fn,
            on_progress=on_progress,
            cancel_check=cancel_check,
        )
    if site_key == "videmms":
        fn = _videmms.search_videmms_topics
    elif site_key == "mmstown":
        fn = _mmstown.search_mmstown_topics
    elif site_key == "mmsbee":
        fn = _mmsbee.search_mmsbee_topics
    else:
        fn = _dropmms.search_site_topics
    return fn(
        query,
        node_ids=node_ids,
        search_in=search_in,
        match_mode=match_mode,
        sortby=sortby,
        start_dt=start_dt,
        end_dt=end_dt,
        exclude_words=exclude_words,
        limit=limit,
        max_pages=max_pages,
        exclude_url_fn=exclude_url_fn,
        on_progress=on_progress,
        cancel_check=cancel_check,
    )


def get_site_recent_posts_for_site(
    site_key: str = "dropmms",
    *,
    limit: int = 10,
    per_forum_limit: int = 5,
    fallback_forum_url: str | None = None,
) -> list[dict]:
    if site_key == "videmms":
        return _videmms.get_videmms_site_recent_posts(
            limit=limit, per_forum_limit=per_forum_limit, fallback_forum_url=fallback_forum_url
        )
    if site_key == "mmstown":
        return _mmstown.get_mmstown_site_recent_posts(
            limit=limit, per_forum_limit=per_forum_limit, fallback_forum_url=fallback_forum_url
        )
    if site_key == "mmsbee":
        return _mmsbee.get_mmsbee_site_recent_posts(
            limit=limit, per_forum_limit=max(per_forum_limit, 32), fallback_forum_url=fallback_forum_url
        )
    if site_key in _next_direct.NEXT_SITES:
        return _next_direct.get_next_site_recent_posts(
            site_key, limit=limit, per_forum_limit=max(per_forum_limit, 12)
        )
    if site_key in _wp_stream.WP_STREAM_SITES:
        return _wp_stream.get_wp_stream_site_recent_posts(
            site_key, limit=limit, per_forum_limit=max(per_forum_limit, 24)
        )
    return _dropmms.get_site_recent_posts(
        limit=limit, per_forum_limit=per_forum_limit, fallback_forum_url=fallback_forum_url
    )


def get_site_filtered_posts_for_site(
    site_key: str,
    filter_spec: FilterSpec,
    *,
    fallback_forum_url: str | None = None,
) -> dict:
    if site_key == "videmms":
        return _videmms.get_videmms_site_filtered_posts(
            filter_spec, fallback_forum_url=fallback_forum_url
        )
    if site_key == "mmstown":
        return _mmstown.get_mmstown_site_filtered_posts(
            filter_spec, fallback_forum_url=fallback_forum_url
        )
    if site_key == "mmsbee":
        return _mmsbee.get_mmsbee_site_filtered_posts(
            filter_spec, fallback_forum_url=fallback_forum_url
        )
    if site_key in _next_direct.NEXT_SITES:
        return _next_direct.get_next_site_filtered_posts(site_key, filter_spec)
    if site_key in _wp_stream.WP_STREAM_SITES:
        return _wp_stream.get_wp_stream_site_filtered_posts(site_key, filter_spec)
    return _dropmms.get_site_filtered_posts(
        filter_spec, fallback_forum_url=fallback_forum_url
    )
