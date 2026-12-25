# polling.py
# ---------------------------------------------------------------
# RSS-jaisa polling system + shared post delivery helper.
# Features:
#   - Multi-candidate thumbnail download + validation + optimization
#   - Detached photo + full text links jab caption > 1024 chars ho
#   - Chunked HTML text delivery (>4096 chars safe) + RetryAfter handling
#   - Cancellation-aware delivery support (/stop ke liye)
# ---------------------------------------------------------------

import asyncio
from datetime import timedelta
import html
import logging
import time
from io import BytesIO
from typing import Callable

from telegram import Bot
from telegram.constants import ParseMode
from telegram.error import RetryAfter, TelegramError

from config import (
    DESIBABE_ENABLED,
    DESIHUB_ENABLED,
    DESIJUGAR_ENABLED,
    MMSBEE_ENABLED,
    MMSMAZA_ENABLED,
    MMSTOWN_ENABLED,
    OMAAL63_ENABLED,
    OWNER_ID,
    POLL_DESIBABE_THREAD_ID,
    POLL_DESIHUB_THREAD_ID,
    POLL_DESIJUGAR_THREAD_ID,
    POLL_DROPMMS_THREAD_ID,
    POLL_FORUM_CHAT_ID,
    POLL_FORUM_URL,
    POLL_INTERVAL_SECONDS,
    POLL_MAX_POSTS,
    POLL_MMSBEE_THREAD_ID,
    POLL_MMSMAZA_THREAD_ID,
    POLL_MMSTOWN_THREAD_ID,
    POLL_OMAAL63_THREAD_ID,
    POLL_SCOPE,
    POLL_TARGET_CHAT_ID,
    POLL_VIDEMMS_THREAD_ID,
    VIDEMMS_ENABLED,
)
from keyboards import build_stop_keyboard
from dropmms_scraper import (
    get_filtered_forum_posts,
    get_post_links_from_forum,
)
from scraper_common import (
    download_image_bytes,
    has_post_actionable_content,
)
from site_router import (
    SITE_LABELS,
    get_post_details_for_site,
    get_site_filtered_posts_for_site,
    get_site_recent_posts_for_site,
)
from storage import (
    get_site_poll_stats,
    get_watchlist,
    is_duplicate_media_ids,
    is_duplicate_title,
    is_post_sent,
    is_site_polling_enabled,
    mark_post_sent,
    record_sent_fingerprint,
    get_user_settings,
    get_polling_state,
    record_poll_result,
)
from transfer_coordinator import (
    acquire_direct_slot,
    finish_poll_runtime,
    is_direct_busy,
    make_direct_stage_callback,
    register_poll_cancel,
    start_poll_runtime,
    unregister_poll_cancel,
    update_poll_runtime,
)
from time_filters import make_catchup_filter, now_ist, parse_iso_to_ist
from formatter import (
    format_post,
    format_short_caption,
    split_html_chunks,
    MAX_TELEGRAM_CAPTION,
)

logger = logging.getLogger(__name__)


# ===============================================================
# SHARED POST DELIVERY HELPER (bot.py + polling.py dono use karte hain)
# ===============================================================

async def _call_with_retry_after(coro_factory, max_retries: int = 3):
    """Telegram RetryAfter (flood limit) aane par wait karke retry karein."""
    for attempt in range(max_retries + 1):
        try:
            return await coro_factory()
        except RetryAfter as e:
            if attempt >= max_retries:
                raise
            wait_s = int(getattr(e, "retry_after", 3)) + 1
            logger.warning(f"Telegram FloodWait: sleeping {wait_s}s (retry {attempt + 1}/{max_retries})")
            await asyncio.sleep(wait_s)


def _thread_kwargs(message_thread_id: int | None) -> dict:
    if message_thread_id is None:
        return {}
    try:
        tid = int(message_thread_id)
        return {"message_thread_id": tid} if tid > 0 else {}
    except (TypeError, ValueError):
        return {}


def _resolve_site_thread_id(target_chat_id: int | str, site_key: str) -> int | None:
    """Return forum topic thread_id only when target chat is the configured forum supergroup."""
    if not POLL_FORUM_CHAT_ID or str(target_chat_id) != str(POLL_FORUM_CHAT_ID):
        return None
    if site_key == "videmms":
        return POLL_VIDEMMS_THREAD_ID
    if site_key == "mmstown":
        return POLL_MMSTOWN_THREAD_ID
    if site_key == "mmsbee":
        return POLL_MMSBEE_THREAD_ID
    if site_key == "desihub":
        return POLL_DESIHUB_THREAD_ID
    if site_key == "desibabe":
        return POLL_DESIBABE_THREAD_ID
    if site_key == "mmsmaza":
        return POLL_MMSMAZA_THREAD_ID
    if site_key == "desijugar":
        return POLL_DESIJUGAR_THREAD_ID
    if site_key == "omaal63":
        return POLL_OMAAL63_THREAD_ID
    return POLL_DROPMMS_THREAD_ID


def _collect_detail_media_urls(details: dict) -> list[str]:
    """Gather every streaming link in a parsed post for exact media-ID cross-site dedup."""
    urls: list[str] = []
    seen: set[str] = set()

    def _add(u: str):
        if u and isinstance(u, str) and u not in seen:
            seen.add(u)
            urls.append(u)

    for u in details.get("streaming_links") or []:
        _add(u)
    for grp_dict in (details.get("all_grouped") or {}, details.get("comment_all_grouped") or {}):
        if isinstance(grp_dict, dict):
            for lst in grp_dict.values():
                for u in lst or []:
                    _add(u)
    for sec in details.get("video_sections") or []:
        if isinstance(sec, dict):
            for lst in (sec.get("grouped") or {}).values():
                for u in lst or []:
                    _add(u)
    return urls


async def _send_photo_bytes(
    bot: Bot,
    chat_id: int | str,
    image_bytes: bytes,
    caption: str,
    reply_to_message_id: int | None = None,
    message_thread_id: int | None = None,
) -> None:
    """BytesIO har retry par naya banakar photo bhejein (stream EOF se bachne ke liye)."""
    t_kw = _thread_kwargs(message_thread_id)

    async def _attempt():
        bio = BytesIO(image_bytes)
        bio.name = "poster.jpg"
        return await bot.send_photo(
            chat_id=chat_id,
            photo=bio,
            caption=caption,
            parse_mode=ParseMode.HTML,
            reply_to_message_id=reply_to_message_id,
            **t_kw,
        )

    await _call_with_retry_after(_attempt)


async def _send_text_chunks(
    bot: Bot,
    chat_id: int | str,
    text: str,
    reply_to_message_id: int | None = None,
    cancel_check: Callable[[], bool] | None = None,
    message_thread_id: int | None = None,
) -> None:
    """Lambi message ko safe HTML chunks mein bhejein."""
    t_kw = _thread_kwargs(message_thread_id)
    for idx, chunk in enumerate(split_html_chunks(text)):
        if cancel_check and cancel_check():
            return
        reply_id = reply_to_message_id if idx == 0 else None
        await _call_with_retry_after(
            lambda c=chunk, r=reply_id: bot.send_message(
                chat_id=chat_id,
                text=c,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
                reply_to_message_id=r,
                **t_kw,
            )
        )


_IMAGE_NOT_PREFETCHED = object()
_MAX_THUMB_CANDIDATES = 4


async def prefetch_post_thumbnail(
    details: dict,
    cancel_check: Callable[[], bool] | None = None,
) -> bytes | None:
    """Post ke top thumbnail candidates ko fast sequential fallback se prefetch karein."""
    post_url = details.get("post_url")
    candidates = list(details.get("thumbnail_candidates") or [])
    if not candidates and details.get("thumbnail"):
        candidates = [details["thumbnail"]]

    for cand_url in candidates[:_MAX_THUMB_CANDIDATES]:
        if cancel_check and cancel_check():
            return None
        try:
            image_bytes = await asyncio.to_thread(download_image_bytes, cand_url, post_url)
            if image_bytes:
                return image_bytes
        except Exception:
            continue
    return None


async def send_formatted_post(
    bot: Bot,
    chat_id: int | str,
    details: dict,
    mode: str = "poster",
    reply_to_message_id: int | None = None,
    cancel_check: Callable[[], bool] | None = None,
    prefetched_image: bytes | None | object = _IMAGE_NOT_PREFETCHED,
    message_thread_id: int | None = None,
) -> None:
    """
    Formatted post ko validated thumbnail ke saath (ya detached photo + text chunks) bhejein.
    """
    if cancel_check and cancel_check():
        return

    text = format_post(details, mode=mode)
    if prefetched_image is _IMAGE_NOT_PREFETCHED:
        image_bytes = await prefetch_post_thumbnail(details, cancel_check=cancel_check)
    else:
        image_bytes = prefetched_image

    if cancel_check and cancel_check():
        return

    if image_bytes and len(text) <= MAX_TELEGRAM_CAPTION:
        try:
            await _send_photo_bytes(
                bot,
                chat_id,
                image_bytes,
                text,
                reply_to_message_id=reply_to_message_id,
                message_thread_id=message_thread_id,
            )
            return
        except TelegramError as e:
            logger.warning(f"Thumbnail photo send failed ({e}); falling back to text.")

    if image_bytes and len(text) > MAX_TELEGRAM_CAPTION:
        try:
            await _send_photo_bytes(
                bot,
                chat_id,
                image_bytes,
                format_short_caption(details),
                reply_to_message_id=reply_to_message_id,
                message_thread_id=message_thread_id,
            )
            reply_to_message_id = None  # Text message turant neeche bhejein
        except TelegramError as e:
            logger.warning(f"Detached thumbnail send failed ({e}); sending text only.")

    await _send_text_chunks(
        bot,
        chat_id,
        text,
        reply_to_message_id=reply_to_message_id,
        cancel_check=cancel_check,
        message_thread_id=message_thread_id,
    )


def resolve_polling_chat_id() -> int | str | None:
    """Active polling target chat ID resolve karein."""
    state = get_polling_state()
    raw = (state.get("chat_id") or POLL_TARGET_CHAT_ID or "").strip()
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError:
        return raw


_poll_running = False
_POLL_PREFETCH_CONCURRENCY = 4
_DIRECT_PREFETCH_CONCURRENCY = 8
_POLL_DIRECT_CHUNK = 10


def _resolve_poll_settings(target_chat_id: int | str) -> dict:
    """Group/channel (-100...) targets inherit OWNER_ID's live Direct/Poster mode & priority."""
    if OWNER_ID is not None and str(target_chat_id) != str(OWNER_ID) and str(target_chat_id).startswith("-"):
        return get_user_settings(OWNER_ID)
    return get_user_settings(target_chat_id)


def _adaptive_post_delay(total_posts: int) -> float:
    """Batch size ke hisaab se Telegram FloodWait-safe gap (seconds) choose karein."""
    if total_posts <= 5:
        return 0.5
    if total_posts <= 20:
        return 1.5
    return 2.8


def _append_card_thumb_fallback(details: dict, post: dict) -> dict:
    """Append forum grid poster (card_thumb) as lowest-priority thumbnail fallback."""
    ct = (post or {}).get("card_thumb")
    if not ct or not isinstance(ct, str) or not isinstance(details, dict):
        return details
    cands = list(details.get("thumbnail_candidates") or [])
    if ct not in cands:
        cands.append(ct)
        details["thumbnail_candidates"] = cands
    if not details.get("thumbnail"):
        details["thumbnail"] = ct
    return details


async def _prefetch_poll_item(
    sem: asyncio.Semaphore,
    post: dict,
    *,
    priority: list | None,
    site_key: str = "dropmms",
) -> dict:
    """Poll post ke details + thumbnail bounded concurrency se fetch karein."""
    post_url = post["url"]
    async with sem:
        try:
            details = await asyncio.to_thread(
                get_post_details_for_site,
                post_url,
                priority=priority,
                dt_ist=post.get("dt_ist"),
                site_key=site_key,
            )
            _append_card_thumb_fallback(details, post)
            has_links = has_post_actionable_content(details)
            image_bytes = await prefetch_post_thumbnail(details) if has_links else None
            return {
                "url": post_url,
                "title": post.get("title", "Untitled"),
                "details": details,
                "image_bytes": image_bytes,
                "error": None,
            }
        except Exception as e:
            return {
                "url": post_url,
                "title": post.get("title", "Untitled"),
                "details": None,
                "image_bytes": None,
                "error": e,
            }


async def _deliver_poll_batch(
    bot: Bot,
    target_chat_id: int | str,
    posts: list[dict],
    *,
    site_key: str = "dropmms",
    message_thread_id: int | None = None,
) -> tuple[int, int, int, int]:
    """New/catch-up posts ko fast prefetch, Layer-2 media-ID dedup, aur adaptive delay ke saath bhejein."""
    settings = _resolve_poll_settings(target_chat_id)
    mode = settings.get("mode", "poster")
    priority = settings.get("priority")

    conc = 2 if site_key in ("videmms", "mmstown") else _POLL_PREFETCH_CONCURRENCY
    sem = asyncio.Semaphore(conc)
    tasks = [
        asyncio.create_task(_prefetch_poll_item(sem, post, priority=priority, site_key=site_key))
        for post in posts
    ]

    sent_count = 0
    failed_count = 0
    ignored_count = 0
    dups_skipped = 0
    delay_s = _adaptive_post_delay(len(posts))

    try:
        for i, task in enumerate(tasks):
            bundle = await task
            post_url = bundle["url"]
            title = bundle["title"]
            err = bundle["error"]

            if err is not None:
                failed_count += 1
                status = getattr(err, "status_code", 0)
                logger.error(f"Polling [{site_key}]: scrape failed for {post_url}: {err}")
                if isinstance(err, RuntimeError) and status and 400 <= status < 500 and status not in (403, 429):
                    mark_post_sent(post_url)
                continue

            det = bundle["details"]
            if not has_post_actionable_content(det):
                ignored_count += 1
                mark_post_sent(post_url)
                logger.info(f"Polling [{site_key}]: ignoring post with no supported links '{title}' ({post_url})")
                continue

            media_urls = _collect_detail_media_urls(det)
            if is_duplicate_media_ids(media_urls):
                dups_skipped += 1
                mark_post_sent(post_url)
                logger.info(f"Polling [{site_key}]: skipped cross-site duplicate (media ID) '{title}' ({post_url})")
                continue

            try:
                await send_formatted_post(
                    bot,
                    target_chat_id,
                    det,
                    mode=mode,
                    prefetched_image=bundle["image_bytes"],
                    message_thread_id=message_thread_id,
                )
                mark_post_sent(post_url)
                record_sent_fingerprint(det.get("title") or title, media_urls)
                sent_count += 1
                logger.info(f"Polling [{site_key}]: sent post '{title}' ({post_url})")
            except TelegramError as e:
                failed_count += 1
                logger.error(f"Polling [{site_key}]: Telegram send failed for {post_url}: {e}")
            except Exception as e:
                failed_count += 1
                logger.error(f"Polling [{site_key}]: unexpected send error for {post_url}: {e}")

            if i < len(tasks) - 1:
                await asyncio.sleep(delay_s)
    finally:
        pending = [t for t in tasks if not t.done()]
        for t in pending:
            t.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    return sent_count, failed_count, ignored_count, dups_skipped


async def prefetch_post_details_batch(
    posts: list[dict],
    *,
    priority: list | None,
    forum_title: str | None = None,
    site_key: str | None = None,
    cancel_check: Callable[[], bool] | None = None,
    concurrency: int = _POLL_PREFETCH_CONCURRENCY,
    on_progress: Callable[[int, int], object] | None = None,
) -> tuple[list[dict], list[tuple[str, Exception]]]:
    """Bounded concurrency se post details batch fetch karein (order preserved)."""
    sem = asyncio.Semaphore(max(1, concurrency))
    total = len(posts)
    completed = 0

    async def _one(post: dict):
        nonlocal completed
        async with sem:
            if cancel_check and cancel_check():
                return None, None
            try:
                det = await asyncio.to_thread(
                    get_post_details_for_site,
                    post["url"],
                    priority=priority,
                    forum_name=forum_title,
                    dt_ist=post.get("dt_ist"),
                    site_key=site_key,
                )
                _append_card_thumb_fallback(det, post)
                return det, None
            except Exception as e:
                return None, (post["url"], e)
            finally:
                if not (cancel_check and cancel_check()):
                    completed += 1
                    if on_progress is not None:
                        try:
                            res = on_progress(completed, total)
                            if asyncio.iscoroutine(res):
                                await res
                        except Exception:
                            pass

    tasks = [asyncio.create_task(_one(p)) for p in posts]
    details_list: list[dict] = []
    errors: list[tuple[str, Exception]] = []
    try:
        for task in tasks:
            if cancel_check and cancel_check():
                break
            det, err = await task
            if err is not None:
                errors.append(err)
            elif det is not None:
                details_list.append(det)
    finally:
        pending = [t for t in tasks if not t.done()]
        for t in pending:
            t.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    return details_list, errors


def _format_combined_poll_line(res: dict) -> str:
    label = html.escape(str(res.get("site_label") or res.get("site_key") or "Site"))
    sent = int(res.get("sent_count") or 0)
    tot = int(res.get("total_found") or sent)
    dups = int(res.get("dups_skipped") or 0)
    d_vids = res.get("direct_videos")
    d_skip = int(res.get("direct_skipped") or 0)
    failed = bool(res.get("failed"))

    parts: list[str] = []
    if sent > 0:
        parts.append(f"<code>{sent}/{tot}</code> post(s)")
        if d_vids is not None:
            skip_txt = f" ({d_skip} skipped)" if d_skip else ""
            parts.append(f"<code>{d_vids}</code> video(s){skip_txt}")
    elif failed:
        parts.append("<code>Error</code>")
    else:
        parts.append("<code>0</code> new")

    if dups > 0:
        parts.append(f"<code>{dups}</code> dup skipped")
    lo = int(res.get("link_only") or 0)
    if lo > 0:
        parts.append(f"<code>{lo}</code> link-only")
    return f"• {label}: " + " • ".join(parts)


async def _send_combined_poll_completion_notice(
    bot: Bot,
    target_chat_id: int | str,
    site_results: list[dict],
    *,
    run_start,
) -> None:
    """Cycle complete hone par General mein sirf 1 combined summary card bhejein."""
    if not site_results:
        return
    if not any(int(r.get("sent_count") or 0) > 0 or int(r.get("dups_skipped") or 0) > 0 for r in site_results):
        return

    has_direct = any(r.get("direct_videos") is not None for r in site_results)
    is_catchup = any(bool(r.get("is_catchup")) for r in site_results)
    tags = []
    if has_direct:
        tags.append("Direct Mode")
    if is_catchup:
        tags.append("Catch-Up")
    suffix = f" • {' • '.join(tags)}" if tags else ""
    lines = [f"✅ <b>Poll Complete{suffix}</b>"]
    for res in site_results:
        lines.append(_format_combined_poll_line(res))

    catchup_dts = [r.get("last_poll_dt") for r in site_results if r.get("is_catchup") and r.get("last_poll_dt") is not None]
    if catchup_dts:
        win_start = min(catchup_dts).strftime("%d %b %I:%M %p").lstrip("0")
        win_end = run_start.strftime("%I:%M %p").lstrip("0")
        lines.append(f"• Window: <code>{win_start} → {win_end} IST</code>")

    next_dt = now_ist() + timedelta(seconds=POLL_INTERVAL_SECONDS)
    next_str = next_dt.strftime("%I:%M %p").lstrip("0") + " IST"
    lines.append(f"• Next check: <code>{next_str}</code>")
    text = "<blockquote>" + "\n".join(lines) + "</blockquote>"
    try:
        await _call_with_retry_after(
            lambda: bot.send_message(chat_id=target_chat_id, text=text, parse_mode=ParseMode.HTML)
        )
    except TelegramError as e:
        logger.warning(f"Polling completion notice failed: {e}")


# ===============================================================
# MAIN POLLING FUNCTION (Single 30-min cycle: DropMMS -> VideMMS24)
# ===============================================================

def _make_site_poll_result(
    site_key: str,
    site_label: str,
    *,
    sent_count: int = 0,
    total_found: int = 0,
    dups_skipped: int = 0,
    direct_videos: int | None = None,
    direct_skipped: int = 0,
    is_catchup: bool = False,
    last_poll_dt=None,
    cancelled: bool = False,
    failed: bool = False,
) -> dict:
    return {
        "site_key": site_key,
        "site_label": site_label,
        "sent_count": int(sent_count),
        "total_found": int(total_found),
        "dups_skipped": int(dups_skipped),
        "direct_videos": direct_videos,
        "direct_skipped": int(direct_skipped),
        "is_catchup": bool(is_catchup),
        "last_poll_dt": last_poll_dt,
        "cancelled": bool(cancelled),
        "failed": bool(failed),
    }


async def _poll_single_site(
    bot: Bot,
    target_chat_id: int | str,
    *,
    site_key: str,
    poll_scope: str,
    state: dict,
    run_start,
) -> dict:
    """
    Poll one site ('dropmms', 'videmms', 'mmstown', or 'mmsbee'):
      - Posts go to that site's Telegram Forum Topic (393 / 391 / 891 / 899)
      - Progress & combined completion notice stay in General (message_thread_id=None)
      - 2-layer cross-site duplicate filter skips already-sent titles & media IDs
    """
    site_label = SITE_LABELS.get(site_key, site_key)
    thread_id = _resolve_site_thread_id(target_chat_id, site_key)
    t0 = time.monotonic()
    site_stats = get_site_poll_stats(state, site_key)
    last_iso = site_stats.get("last_poll_at") or ""
    last_poll_dt = parse_iso_to_ist(last_iso)
    is_catchup = False
    dups_skipped = 0

    try:
        if site_key in ("mmsbee", "desihub", "desibabe", "mmsmaza", "desijugar", "omaal63"):
            # Single-feed sites list newest posts newest-first in 1 HTTP call (no card timestamps).
            # Avoid extra post-page fetches when 0 new posts exist.
            page_cap = 32 if site_key in ("mmsbee", "mmsmaza", "desijugar", "omaal63") else 12
            gap_s = (run_start - last_poll_dt).total_seconds() if last_poll_dt is not None else 0.0
            is_catchup = last_poll_dt is not None and gap_s > (POLL_INTERVAL_SECONDS * 1.5)
            posts = await asyncio.to_thread(
                get_site_recent_posts_for_site,
                site_key,
                limit=page_cap if last_poll_dt is not None else POLL_MAX_POSTS * 2,
                per_forum_limit=page_cap,
            )
            unseen = [p for p in (posts or []) if not is_post_sent(p["url"])]
            raw_new = unseen if last_poll_dt is not None else unseen[:POLL_MAX_POSTS]
            raw_new.reverse()
        elif last_poll_dt is not None:
            gap_s = (run_start - last_poll_dt).total_seconds()
            is_catchup = gap_s > (POLL_INTERVAL_SECONDS * 1.5)
            catchup_start = last_poll_dt - timedelta(minutes=2)
            filter_spec = make_catchup_filter(catchup_start, run_start + timedelta(minutes=1))
            if poll_scope == "site" or site_key in ("videmms", "mmstown"):
                res = await asyncio.to_thread(
                    get_site_filtered_posts_for_site,
                    site_key,
                    filter_spec,
                    fallback_forum_url=POLL_FORUM_URL if site_key == "dropmms" else None,
                )
            else:
                res = await asyncio.to_thread(get_filtered_forum_posts, POLL_FORUM_URL, filter_spec)
            posts = res.get("posts") or []
            raw_new = [p for p in posts if not is_post_sent(p["url"])]
            raw_new.reverse()  # Oldest -> newest chronological order
        else:
            if poll_scope == "site" or site_key in ("videmms", "mmstown"):
                posts = await asyncio.to_thread(
                    get_site_recent_posts_for_site,
                    site_key,
                    limit=POLL_MAX_POSTS * 2,
                    per_forum_limit=3,
                    fallback_forum_url=POLL_FORUM_URL if site_key == "dropmms" else None,
                )
            else:
                posts = await asyncio.to_thread(
                    get_post_links_from_forum, POLL_FORUM_URL, limit=POLL_MAX_POSTS * 2
                )
            raw_new = [p for p in (posts or []) if not is_post_sent(p["url"])][:POLL_MAX_POSTS]
            raw_new.reverse()

        # Layer 1 cross-site dedup: skip exact normalized title match BEFORE fetching topic HTML
        new_posts: list[dict] = []
        for p in raw_new:
            if is_duplicate_title(p.get("title", "")):
                dups_skipped += 1
                mark_post_sent(p["url"])
                logger.info(f"Polling [{site_key}]: skipped cross-site duplicate (title) '{p.get('title', '')}' ({p['url']})")
                continue
            new_posts.append(p)

        if not new_posts:
            record_poll_result(
                status="ok",
                poll_started_iso=run_start.isoformat(),
                new_count=0,
                duration_s=time.monotonic() - t0,
                site_key=site_key,
                dups_skipped=dups_skipped,
            )
            logger.info(f"Polling [{site_key}]: no new posts (dups_skipped={dups_skipped}).")
            return _make_site_poll_result(
                site_key,
                site_label,
                dups_skipped=dups_skipped,
                is_catchup=is_catchup,
                last_poll_dt=last_poll_dt,
            )

        logger.info(
            f"Polling [{site_key}]: found {len(new_posts)} new post(s) "
            f"(scope={poll_scope}, catchup={is_catchup}, dups_skipped={dups_skipped})."
        )
        poll_settings = _resolve_poll_settings(target_chat_id)
        poll_mode = poll_settings.get("mode", "poster")
        poll_priority = poll_settings.get("priority")

        if poll_mode == "direct":
            from media_engine.direct_runner import run_direct_job
            from media_engine.staging import partition_direct_posts

            cancel_ev = asyncio.Event()
            register_poll_cancel(cancel_ev, target_chat_id)
            update_poll_runtime(
                stage=f"[{site_label}] Waiting" if is_direct_busy() else f"[{site_label}] Gathering links",
                total_posts=len(new_posts),
            )
            queued_txt = (
                f"<blockquote>⏳ <b>Poll • {html.escape(site_label)} • Direct Mode</b>\n"
                f"📦 Found <code>{len(new_posts)}</code> post(s) — auto-pausing manual job after current post...</blockquote>"
                if is_direct_busy()
                else f"<blockquote>📦 <b>Poll • {html.escape(site_label)} • Direct Mode</b>\n⏳ Preparing {len(new_posts)} post(s)...</blockquote>"
            )
            progress_msg = None
            try:
                progress_msg = await _call_with_retry_after(
                    lambda: bot.send_message(
                        chat_id=target_chat_id,
                        text=queued_txt,
                        parse_mode=ParseMode.HTML,
                        reply_markup=build_stop_keyboard("pstop"),
                    )
                )
            except TelegramError:
                progress_msg = None

            sent_count = 0
            failed_count = 0
            ignored_count = 0
            dispatched_offset = 0
            direct_videos = 0
            direct_skipped = 0
            was_cancelled = False
            direct_dups = 0
            url_meta: dict[str, tuple[str, list[str]]] = {}
            batches = [
                new_posts[i : i + _POLL_DIRECT_CHUNK]
                for i in range(0, len(new_posts), _POLL_DIRECT_CHUNK)
            ]

            try:
                async with acquire_direct_slot(
                    kind="polling",
                    chat_id=target_chat_id,
                    label=f"Polling {site_label}",
                    cancel_event=cancel_ev,
                ):
                    for b_idx, batch in enumerate(batches):
                        if cancel_ev.is_set():
                            was_cancelled = True
                            break
                        prefetch_conc = 2 if site_key in ("videmms", "mmstown") else _DIRECT_PREFETCH_CONCURRENCY
                        details_list, detail_errs = await prefetch_post_details_batch(
                            batch,
                            priority=poll_priority,
                            site_key=site_key,
                            cancel_check=lambda: cancel_ev.is_set(),
                            concurrency=prefetch_conc,
                        )
                        for err_url, err in detail_errs:
                            status = getattr(err, "status_code", 0)
                            logger.error(f"Polling [{site_key}]: scrape failed for {err_url}: {err}")
                            failed_count += 1
                            if isinstance(err, RuntimeError) and status and 400 <= status < 500 and status not in (403, 429):
                                mark_post_sent(err_url)

                        if cancel_ev.is_set():
                            was_cancelled = True
                            break

                        # Layer 2 cross-site dedup: check exact streaming media IDs BEFORE download/upload
                        deduped_details: list[dict] = []
                        for det in details_list:
                            d_url = det.get("post_url") or ""
                            d_title = det.get("title") or ""
                            media_urls = _collect_detail_media_urls(det)
                            if is_duplicate_media_ids(media_urls):
                                dups_skipped += 1
                                direct_dups += 1
                                if d_url:
                                    mark_post_sent(d_url)
                                logger.info(f"Polling [{site_key}]: skipped cross-site duplicate (media ID) '{d_title}' ({d_url})")
                                continue
                            if d_url:
                                url_meta[d_url] = (d_title, media_urls)
                            deduped_details.append(det)

                        actionable_details, ignored_details = partition_direct_posts(deduped_details, poll_priority)
                        for ig_det in ignored_details:
                            ig_url = ig_det.get("post_url") or ""
                            ignored_count += 1
                            if ig_url:
                                mark_post_sent(ig_url)
                            logger.info(f"Polling [{site_key}]: ignoring post without supported links ({ig_url})")

                        if not actionable_details:
                            continue

                        def _on_done(u: str, up: int, fail: int) -> None:
                            mark_post_sent(u)
                            if u in url_meta:
                                mt, mu = url_meta[u]
                                record_sent_fingerprint(mt, mu)

                        b_tag = f" ({b_idx + 1}/{len(batches)})" if len(batches) > 1 else ""
                        update_poll_runtime(stage=f"[{site_label}] Direct transfers")
                        on_poll_stage = make_direct_stage_callback(target_chat_id, kind="polling")
                        batch_overall = max(
                            dispatched_offset + len(actionable_details),
                            len(new_posts) - ignored_count,
                        )

                        run_res = await run_direct_job(
                            bot,
                            target_chat_id,
                            actionable_details,
                            poll_priority,
                            label=f"Polling {site_label}{b_tag}",
                            status_msg=progress_msg,
                            reply_markup=build_stop_keyboard("pstop"),
                            cancel_check=lambda: cancel_ev.is_set(),
                            on_post_done=_on_done,
                            on_user_skip=lambda u: _on_done(u, 0, 0),
                            on_post_ignore=lambda u: mark_post_sent(u),
                            on_status_update=on_poll_stage,
                            skip_related_fn=is_post_sent,
                            on_related_done=mark_post_sent,
                            post_offset=dispatched_offset,
                            overall_total=batch_overall,
                            inter_video_delay=_adaptive_post_delay(batch_overall),
                            message_thread_id=thread_id,
                        )
                        dispatched_offset += len(actionable_details)
                        sent_count += int(run_res.get("posts_succeeded", 0))
                        failed_count += int(run_res.get("posts_failed", 0))
                        ignored_count += int(run_res.get("posts_ignored", 0))
                        direct_videos += int(run_res.get("videos_uploaded", 0))
                        direct_skipped += int(run_res.get("videos_skipped", 0))
                        if run_res.get("cancelled") or cancel_ev.is_set():
                            was_cancelled = True
                            break
            except asyncio.CancelledError:
                was_cancelled = True
            finally:
                unregister_poll_cancel(cancel_ev)
                if progress_msg is not None:
                    try:
                        await progress_msg.delete()
                    except Exception:
                        pass

            duration_s = time.monotonic() - t0
            actionable_total = max(sent_count, len(new_posts) - ignored_count - direct_dups)
            if was_cancelled:
                record_poll_result(
                    status="error",
                    poll_started_iso=run_start.isoformat(),
                    duration_s=duration_s,
                    error="Polling stopped by user",
                    site_key=site_key,
                    dups_skipped=dups_skipped,
                )
                try:
                    await _call_with_retry_after(
                        lambda: bot.send_message(
                            chat_id=target_chat_id,
                            text=(
                                f"<blockquote>🛑 <b>Polling Stopped • {html.escape(site_label)}</b> • "
                                f"{direct_videos} video(s) uploaded ({sent_count}/{actionable_total} posts)</blockquote>"
                            ),
                            parse_mode=ParseMode.HTML,
                        )
                    )
                except TelegramError:
                    pass
                return _make_site_poll_result(
                    site_key,
                    site_label,
                    sent_count=sent_count,
                    total_found=actionable_total,
                    dups_skipped=dups_skipped,
                    direct_videos=direct_videos,
                    direct_skipped=direct_skipped,
                    is_catchup=is_catchup,
                    last_poll_dt=last_poll_dt,
                    cancelled=True,
                )

            if sent_count == 0 and failed_count > 0:
                record_poll_result(
                    status="error",
                    poll_started_iso=run_start.isoformat(),
                    duration_s=duration_s,
                    error=f"All {failed_count} post(s) failed to upload",
                    site_key=site_key,
                    dups_skipped=dups_skipped,
                )
                return _make_site_poll_result(
                    site_key,
                    site_label,
                    dups_skipped=dups_skipped,
                    direct_videos=direct_videos,
                    direct_skipped=direct_skipped,
                    is_catchup=is_catchup,
                    last_poll_dt=last_poll_dt,
                    failed=True,
                )

            record_poll_result(
                status="ok",
                poll_started_iso=run_start.isoformat(),
                new_count=sent_count,
                duration_s=duration_s,
                site_key=site_key,
                dups_skipped=dups_skipped,
            )
            if sent_count == 0 and (ignored_count or dups_skipped):
                logger.info(f"Polling [{site_key}]: ignored={ignored_count}, dups_skipped={dups_skipped}.")
            return _make_site_poll_result(
                site_key,
                site_label,
                sent_count=sent_count,
                total_found=actionable_total,
                dups_skipped=dups_skipped,
                direct_videos=direct_videos,
                direct_skipped=direct_skipped,
                is_catchup=is_catchup,
                last_poll_dt=last_poll_dt,
            )

        # Mode 1 (Poster)
        update_poll_runtime(stage=f"[{site_label}] Mode-1 posts", total_posts=len(new_posts))
        sent_count, failed_count, ignored_count, m1_dups = await _deliver_poll_batch(
            bot,
            target_chat_id,
            new_posts,
            site_key=site_key,
            message_thread_id=thread_id,
        )
        dups_skipped += m1_dups
        duration_s = time.monotonic() - t0
        actionable_total = max(sent_count, len(new_posts) - ignored_count - m1_dups)

        if sent_count == 0 and failed_count > 0:
            record_poll_result(
                status="error",
                poll_started_iso=run_start.isoformat(),
                duration_s=duration_s,
                error=f"All {failed_count} post(s) failed to deliver",
                site_key=site_key,
                dups_skipped=dups_skipped,
            )
            return _make_site_poll_result(
                site_key,
                site_label,
                dups_skipped=dups_skipped,
                is_catchup=is_catchup,
                last_poll_dt=last_poll_dt,
                failed=True,
            )

        record_poll_result(
            status="ok",
            poll_started_iso=run_start.isoformat(),
            new_count=sent_count,
            duration_s=duration_s,
            site_key=site_key,
            dups_skipped=dups_skipped,
        )
        if sent_count == 0 and (ignored_count or dups_skipped):
            logger.info(f"Polling [{site_key}]: ignored={ignored_count}, dups_skipped={dups_skipped}.")
        return _make_site_poll_result(
            site_key,
            site_label,
            sent_count=sent_count,
            total_found=actionable_total,
            dups_skipped=dups_skipped,
            is_catchup=is_catchup,
            last_poll_dt=last_poll_dt,
        )

    except Exception as e:
        duration_s = time.monotonic() - t0
        record_poll_result(
            status="error",
            poll_started_iso=run_start.isoformat(),
            duration_s=duration_s,
            error=str(e),
            site_key=site_key,
            dups_skipped=dups_skipped,
        )
        err_str = str(e)
        is_waf_403 = getattr(e, "status_code", 0) == 403 or "HTTP Error 403" in err_str
        if is_waf_403:
            logger.warning(f"Polling [{site_key}]: blocked by host WAF/Cloudflare (HTTP 403); skipping this cycle.")
        else:
            logger.exception(f"Polling [{site_key}] error: {e}")
            try:
                err_msg = (
                    f"<blockquote>⚠️ <b>Poll Error • {html.escape(site_label)}</b>\n"
                    f"<code>{html.escape(err_str[:250])}</code>\n"
                    "<i>Will retry from last checkpoint next cycle.</i></blockquote>"
                )
                await _call_with_retry_after(
                    lambda: bot.send_message(chat_id=target_chat_id, text=err_msg, parse_mode=ParseMode.HTML)
                )
            except TelegramError:
                pass
        return _make_site_poll_result(
            site_key,
            site_label,
            dups_skipped=dups_skipped,
            is_catchup=is_catchup,
            last_poll_dt=last_poll_dt,
            failed=True,
        )


async def poll_new_posts(context) -> None:
    """
    Single 30-min JobQueue cycle: sequentially polls all enabled sites (zero clash).
    Topics: DropMMS 393, VideMMS24 391, MMSTown 891, MmsBee 899, DesiHub 907, DesiBabe 908.
    Progress/notices -> General.
    """
    global _poll_running
    target_chat_id = resolve_polling_chat_id()
    if not target_chat_id:
        logger.debug("Polling skipped: target chat ID not set.")
        return
    if _poll_running:
        logger.info("Polling skipped: previous poll cycle still running.")
        return

    _poll_running = True
    run_start = now_ist()
    state = get_polling_state()
    bot: Bot = context.bot
    poll_scope = str(state.get("scope") or POLL_SCOPE or "site").lower()

    candidates = [("dropmms", poll_scope)]
    if VIDEMMS_ENABLED:
        candidates.append(("videmms", "site"))
    if MMSTOWN_ENABLED:
        candidates.append(("mmstown", "site"))
    if MMSBEE_ENABLED:
        candidates.append(("mmsbee", "site"))
    if DESIHUB_ENABLED:
        candidates.append(("desihub", "site"))
    if DESIBABE_ENABLED:
        candidates.append(("desibabe", "site"))
    if MMSMAZA_ENABLED:
        candidates.append(("mmsmaza", "site"))
    if DESIJUGAR_ENABLED:
        candidates.append(("desijugar", "site"))
    if OMAAL63_ENABLED:
        candidates.append(("omaal63", "site"))
    poll_plan = [(sk, sk_scope) for sk, sk_scope in candidates if is_site_polling_enabled(sk, state)]
    watchlist_items = get_watchlist() if is_site_polling_enabled("watchlist", state) else []
    watchlist_on = bool(watchlist_items)
    if not poll_plan and not watchlist_on:
        logger.info("Polling skipped: all sites and watchlist toggled OFF (or empty).")
        _poll_running = False
        return

    logger.info(
        "Polling started: checking %d site(s)%s...",
        len(poll_plan),
        f" + watchlist ({len(watchlist_items)} model(s))" if watchlist_on else "",
    )
    start_poll_runtime("Checking posts", target_chat_id=target_chat_id)
    site_results: list[dict] = []

    try:
        for sk, sk_scope in poll_plan:
            res = await _poll_single_site(
                bot,
                target_chat_id,
                site_key=sk,
                poll_scope=sk_scope,
                state=state,
                run_start=run_start,
            )
            site_results.append(res)
            if res.get("cancelled"):
                break
        if watchlist_on and not any(r.get("cancelled") for r in site_results):
            wl_t0 = time.monotonic()
            wl_started_iso = now_ist().isoformat()
            logger.info("Polling [watchlist]: checking %d followed model(s)...", len(watchlist_items))
            try:
                from watchlist_handlers import poll_watchlist
                wl_res = await poll_watchlist(
                    bot,
                    target_chat_id,
                    suppress_summary=True,
                    respect_site_toggles=True,
                )
                wl_sent = int(wl_res.get("sent_count") or 0)
                wl_total = int(wl_res.get("total_found") or wl_sent)
                wl_dups = int(wl_res.get("dups_skipped") or 0)
                wl_links = int(wl_res.get("link_only") or 0)
                wl_dur = time.monotonic() - wl_t0
                logger.info(
                    "Polling [watchlist]: done (sent=%d, dups=%d, links=%d, %.1fs).",
                    wl_sent, wl_dups, wl_links, wl_dur,
                )
                record_poll_result(
                    status="ok",
                    poll_started_iso=wl_started_iso,
                    new_count=wl_sent,
                    duration_s=wl_dur,
                    dups_skipped=wl_dups,
                    site_key="watchlist",
                )
                site_results.append({
                    "site_key": "watchlist",
                    "site_label": "Watchlist",
                    "sent_count": wl_sent,
                    "total_found": wl_total,
                    "dups_skipped": wl_dups,
                    "link_only": wl_links,
                    "failed": False,
                    "cancelled": False,
                })
            except Exception as wl_err:
                logger.warning(f"Polling [watchlist] error: {wl_err}")
                record_poll_result(
                    status="error",
                    poll_started_iso=wl_started_iso,
                    new_count=0,
                    duration_s=time.monotonic() - wl_t0,
                    error=str(wl_err)[:180],
                    site_key="watchlist",
                )
                site_results.append({
                    "site_key": "watchlist",
                    "site_label": "Watchlist",
                    "sent_count": 0,
                    "total_found": 0,
                    "dups_skipped": 0,
                    "failed": True,
                    "cancelled": False,
                })
        if site_results and not any(r.get("cancelled") for r in site_results):
            await _send_combined_poll_completion_notice(
                bot,
                target_chat_id,
                site_results,
                run_start=run_start,
            )
    finally:
        finish_poll_runtime()
        _poll_running = False


# ===============================================================
# FIRST-RUN SETUP: Purane posts mark karna
# ===============================================================

def mark_existing_posts_as_sent(limit: int = 20) -> None:
    """
    Bot ke pehli baar chalne par sabhi enabled sites ke existing posts ko 'sent' mark kar dein.
    Isse polling pehli baar mein hi purane posts ka backlog nahi bhejegi.
    """
    logger.info("Marking existing posts as sent (first-run setup)...")
    try:
        state = get_polling_state()
        scope = str(state.get("scope") or POLL_SCOPE or "site").lower()
        sites_to_seed = [("dropmms", scope)]
        if VIDEMMS_ENABLED:
            sites_to_seed.append(("videmms", "site"))
        if MMSTOWN_ENABLED:
            sites_to_seed.append(("mmstown", "site"))
        if MMSBEE_ENABLED:
            sites_to_seed.append(("mmsbee", "site"))
        if DESIHUB_ENABLED:
            sites_to_seed.append(("desihub", "site"))
        if DESIBABE_ENABLED:
            sites_to_seed.append(("desibabe", "site"))
        if MMSMAZA_ENABLED:
            sites_to_seed.append(("mmsmaza", "site"))
        if DESIJUGAR_ENABLED:
            sites_to_seed.append(("desijugar", "site"))
        if OMAAL63_ENABLED:
            sites_to_seed.append(("omaal63", "site"))

        total_marked = 0
        for site_key, s_scope in sites_to_seed:
            try:
                if s_scope == "site":
                    posts = get_site_recent_posts_for_site(
                        site_key,
                        limit=0,
                        per_forum_limit=limit,
                        fallback_forum_url=POLL_FORUM_URL if site_key == "dropmms" else None,
                    )
                else:
                    posts = get_post_links_from_forum(POLL_FORUM_URL, limit=limit)
                for post in posts:
                    if not is_post_sent(post["url"]):
                        mark_post_sent(post["url"])
                        record_sent_fingerprint(post.get("title") or "", None)
                        total_marked += 1
                logger.info(f"Seeded {len(posts)} existing post(s) for {SITE_LABELS.get(site_key, site_key)}.")
            except Exception as se:
                logger.warning(f"Failed to seed existing posts for {site_key}: {se}")
        logger.info(f"Marked {total_marked} new existing post(s) as sent.")
    except Exception as e:
        logger.error(f"Failed to mark existing posts: {e}")
