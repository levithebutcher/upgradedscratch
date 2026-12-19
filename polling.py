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
    OWNER_ID,
    POLL_FORUM_URL,
    POLL_INTERVAL_SECONDS,
    POLL_MAX_POSTS,
    POLL_SCOPE,
    POLL_TARGET_CHAT_ID,
)
from keyboards import build_stop_keyboard
from scraper import (
    get_filtered_forum_posts,
    get_post_links_from_forum,
    get_site_filtered_posts,
    get_site_recent_posts,
    get_post_details,
    download_image_bytes,
)
from storage import (
    is_post_sent,
    mark_post_sent,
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


async def _send_photo_bytes(
    bot: Bot,
    chat_id: int | str,
    image_bytes: bytes,
    caption: str,
    reply_to_message_id: int | None = None,
) -> None:
    """BytesIO har retry par naya banakar photo bhejein (stream EOF se bachne ke liye)."""
    async def _attempt():
        bio = BytesIO(image_bytes)
        bio.name = "poster.jpg"
        return await bot.send_photo(
            chat_id=chat_id,
            photo=bio,
            caption=caption,
            parse_mode=ParseMode.HTML,
            reply_to_message_id=reply_to_message_id,
        )

    await _call_with_retry_after(_attempt)


async def _send_text_chunks(
    bot: Bot,
    chat_id: int | str,
    text: str,
    reply_to_message_id: int | None = None,
    cancel_check: Callable[[], bool] | None = None,
) -> None:
    """Lambi message ko safe HTML chunks mein bhejein."""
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
                bot, chat_id, image_bytes, text, reply_to_message_id=reply_to_message_id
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


async def _prefetch_poll_item(
    sem: asyncio.Semaphore,
    post: dict,
    *,
    priority: list | None,
) -> dict:
    """Poll post ke details + thumbnail bounded concurrency se fetch karein."""
    post_url = post["url"]
    async with sem:
        try:
            details = await asyncio.to_thread(
                get_post_details,
                post_url,
                priority=priority,
                dt_ist=post.get("dt_ist"),
            )
            has_links = bool(details.get("streaming_links") or details.get("all_grouped"))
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
) -> tuple[int, int, int]:
    """New/catch-up posts ko fast prefetch aur adaptive delay ke saath bhejein."""
    settings = _resolve_poll_settings(target_chat_id)
    mode = settings.get("mode", "poster")
    priority = settings.get("priority")

    sem = asyncio.Semaphore(_POLL_PREFETCH_CONCURRENCY)
    tasks = [
        asyncio.create_task(_prefetch_poll_item(sem, post, priority=priority))
        for post in posts
    ]

    sent_count = 0
    failed_count = 0
    ignored_count = 0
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
                logger.error(f"Polling: scrape failed for {post_url}: {err}")
                if isinstance(err, RuntimeError) and status and 400 <= status < 500 and status not in (403, 429):
                    mark_post_sent(post_url)
                continue

            det = bundle["details"]
            if not (det.get("streaming_links") or det.get("all_grouped")):
                ignored_count += 1
                mark_post_sent(post_url)
                logger.info(f"Polling: ignoring post with no supported links '{title}' ({post_url})")
                continue

            try:
                await send_formatted_post(
                    bot,
                    target_chat_id,
                    det,
                    mode=mode,
                    prefetched_image=bundle["image_bytes"],
                )
                mark_post_sent(post_url)
                sent_count += 1
                logger.info(f"Polling: sent post '{title}' ({post_url})")
            except TelegramError as e:
                failed_count += 1
                logger.error(f"Polling: Telegram send failed for {post_url}: {e}")
            except Exception as e:
                failed_count += 1
                logger.error(f"Polling: unexpected send error for {post_url}: {e}")

            if i < len(tasks) - 1:
                await asyncio.sleep(delay_s)
    finally:
        pending = [t for t in tasks if not t.done()]
        for t in pending:
            t.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    return sent_count, failed_count, ignored_count


async def prefetch_post_details_batch(
    posts: list[dict],
    *,
    priority: list | None,
    forum_title: str | None = None,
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
                    get_post_details,
                    post["url"],
                    priority=priority,
                    forum_name=forum_title,
                    dt_ist=post.get("dt_ist"),
                )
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


async def _send_poll_completion_notice(
    bot: Bot,
    target_chat_id: int | str,
    *,
    sent_count: int,
    total_found: int,
    is_catchup: bool,
    last_poll_dt,
    run_start,
    direct_videos: int | None = None,
    direct_skipped: int = 0,
) -> None:
    """New posts deliver hone ke baad minimal quoted summary card bhejein."""
    tags = []
    if direct_videos is not None:
        tags.append("Direct Mode")
    if is_catchup:
        tags.append("Catch-Up")
    suffix = f" • {' • '.join(tags)}" if tags else ""
    header = f"✅ <b>Poll Complete{suffix}</b>"

    if direct_videos is not None:
        skip_txt = f" ({direct_skipped} skipped)" if direct_skipped else ""
        stat_line = f"• Sent: <code>{sent_count}/{total_found}</code> post(s) • <code>{direct_videos}</code> video(s){skip_txt}"
    else:
        stat_line = f"• Sent: <code>{sent_count}/{total_found}</code> new post(s)"

    lines = [header, stat_line]
    if is_catchup and last_poll_dt is not None:
        win_start = last_poll_dt.strftime("%d %b %I:%M %p").lstrip("0")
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
# MAIN POLLING FUNCTION (JobQueue se call hoga)
# ===============================================================

async def poll_new_posts(context) -> None:
    """
    JobQueue se har POLL_INTERVAL_SECONDS par call hoga.
    Agar bot pehle band tha aur last_poll_at saved hai, toh wahan se bina limit ke catch-up karta hai.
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
    t0 = time.monotonic()
    run_start = now_ist()
    state = get_polling_state()
    last_poll_dt = parse_iso_to_ist(state.get("last_poll_at"))
    is_catchup = False
    bot: Bot = context.bot

    logger.info("Polling started: checking for new posts...")
    poll_scope = str(state.get("scope") or POLL_SCOPE or "site").lower()
    start_poll_runtime("Checking posts", target_chat_id=target_chat_id)

    try:
        if last_poll_dt is not None:
            gap_s = (run_start - last_poll_dt).total_seconds()
            is_catchup = gap_s > (POLL_INTERVAL_SECONDS * 1.5)
            catchup_start = last_poll_dt - timedelta(minutes=2)
            filter_spec = make_catchup_filter(catchup_start, run_start + timedelta(minutes=1))
            if poll_scope == "site":
                res = await asyncio.to_thread(
                    get_site_filtered_posts,
                    filter_spec,
                    fallback_forum_url=POLL_FORUM_URL,
                )
            else:
                res = await asyncio.to_thread(get_filtered_forum_posts, POLL_FORUM_URL, filter_spec)
            posts = res.get("posts") or []
            new_posts = [p for p in posts if not is_post_sent(p["url"])]
            new_posts.reverse()  # Oldest -> newest chronological order
        else:
            if poll_scope == "site":
                posts = await asyncio.to_thread(
                    get_site_recent_posts,
                    limit=POLL_MAX_POSTS * 2,
                    per_forum_limit=3,
                    fallback_forum_url=POLL_FORUM_URL,
                )
            else:
                posts = await asyncio.to_thread(
                    get_post_links_from_forum, POLL_FORUM_URL, limit=POLL_MAX_POSTS * 2
                )
            new_posts = [p for p in (posts or []) if not is_post_sent(p["url"])][:POLL_MAX_POSTS]
            new_posts.reverse()

        if not new_posts:
            record_poll_result(
                status="ok",
                poll_started_iso=run_start.isoformat(),
                new_count=0,
                duration_s=time.monotonic() - t0,
            )
            logger.info("Polling: no new posts.")
            return

        logger.info(f"Polling: found {len(new_posts)} new post(s) (scope={poll_scope}, catchup={is_catchup}).")
        poll_settings = _resolve_poll_settings(target_chat_id)
        poll_mode = poll_settings.get("mode", "poster")
        poll_priority = poll_settings.get("priority")

        if poll_mode == "direct":
            from media_engine.direct_runner import run_direct_job
            from media_engine.staging import partition_direct_posts

            cancel_ev = asyncio.Event()
            register_poll_cancel(cancel_ev, target_chat_id)
            update_poll_runtime(
                stage="Waiting for current post" if is_direct_busy() else "Gathering links",
                total_posts=len(new_posts),
            )
            queued_txt = (
                f"<blockquote>⏳ <b>Poll • Direct Mode</b>\n"
                f"📦 Found <code>{len(new_posts)}</code> post(s) — auto-pausing manual job after current post...</blockquote>"
                if is_direct_busy()
                else f"<blockquote>📦 <b>Poll • Direct Mode</b>\n⏳ Preparing {len(new_posts)} post(s)...</blockquote>"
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
            batches = [
                new_posts[i : i + _POLL_DIRECT_CHUNK]
                for i in range(0, len(new_posts), _POLL_DIRECT_CHUNK)
            ]

            try:
                async with acquire_direct_slot(
                    kind="polling",
                    chat_id=target_chat_id,
                    label=f"Polling ({poll_scope})",
                    cancel_event=cancel_ev,
                ):
                    for b_idx, batch in enumerate(batches):
                        if cancel_ev.is_set():
                            was_cancelled = True
                            break
                        details_list, detail_errs = await prefetch_post_details_batch(
                            batch,
                            priority=poll_priority,
                            cancel_check=lambda: cancel_ev.is_set(),
                            concurrency=_DIRECT_PREFETCH_CONCURRENCY,
                        )
                        for err_url, err in detail_errs:
                            status = getattr(err, "status_code", 0)
                            logger.error(f"Polling: scrape failed for {err_url}: {err}")
                            failed_count += 1
                            if isinstance(err, RuntimeError) and status and 400 <= status < 500 and status not in (403, 429):
                                mark_post_sent(err_url)

                        if cancel_ev.is_set():
                            was_cancelled = True
                            break

                        actionable_details, ignored_details = partition_direct_posts(details_list, poll_priority)
                        for ig_det in ignored_details:
                            ig_url = ig_det.get("post_url") or ""
                            ignored_count += 1
                            if ig_url:
                                mark_post_sent(ig_url)
                            logger.info(f"Polling: ignoring post without supported links ({ig_url})")

                        if not actionable_details:
                            continue

                        b_tag = f" ({b_idx + 1}/{len(batches)})" if len(batches) > 1 else ""
                        update_poll_runtime(stage="Processing direct transfers")
                        on_poll_stage = make_direct_stage_callback(target_chat_id, kind="polling")
                        batch_overall = max(dispatched_offset + len(actionable_details), len(new_posts) - ignored_count)

                        run_res = await run_direct_job(
                            bot,
                            target_chat_id,
                            actionable_details,
                            poll_priority,
                            label=f"Polling{b_tag}",
                            status_msg=progress_msg,
                            reply_markup=build_stop_keyboard("pstop"),
                            cancel_check=lambda: cancel_ev.is_set(),
                            on_post_done=lambda u, up, fail: mark_post_sent(u),
                            on_post_ignore=lambda u: mark_post_sent(u),
                            on_status_update=on_poll_stage,
                            post_offset=dispatched_offset,
                            overall_total=batch_overall,
                            inter_video_delay=_adaptive_post_delay(batch_overall),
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
            actionable_total = max(sent_count, len(new_posts) - ignored_count)
            if was_cancelled:
                record_poll_result(
                    status="error",
                    poll_started_iso=run_start.isoformat(),
                    duration_s=duration_s,
                    error="Polling stopped by user",
                )
                try:
                    await _call_with_retry_after(
                        lambda: bot.send_message(
                            chat_id=target_chat_id,
                            text=f"<blockquote>🛑 <b>Polling Stopped</b> • {direct_videos} video(s) uploaded ({sent_count}/{actionable_total} posts)</blockquote>",
                            parse_mode=ParseMode.HTML,
                        )
                    )
                except TelegramError:
                    pass
                return

            if sent_count == 0 and failed_count > 0:
                record_poll_result(
                    status="error",
                    poll_started_iso=run_start.isoformat(),
                    duration_s=duration_s,
                    error=f"All {failed_count} post(s) failed to upload",
                )
                return

            record_poll_result(
                status="ok",
                poll_started_iso=run_start.isoformat(),
                new_count=sent_count,
                duration_s=duration_s,
            )
            if sent_count > 0:
                await _send_poll_completion_notice(
                    bot,
                    target_chat_id,
                    sent_count=sent_count,
                    total_found=actionable_total,
                    is_catchup=is_catchup,
                    last_poll_dt=last_poll_dt,
                    run_start=run_start,
                    direct_videos=direct_videos,
                    direct_skipped=direct_skipped,
                )
            elif ignored_count:
                logger.info(f"Polling: silently ignored {ignored_count} post(s) with no supported links.")
            return

        update_poll_runtime(stage="Delivering Mode-1 posts", total_posts=len(new_posts))
        sent_count, failed_count, ignored_count = await _deliver_poll_batch(bot, target_chat_id, new_posts)
        duration_s = time.monotonic() - t0
        actionable_total = max(sent_count, len(new_posts) - ignored_count)

        if sent_count == 0 and failed_count > 0:
            record_poll_result(
                status="error",
                poll_started_iso=run_start.isoformat(),
                duration_s=duration_s,
                error=f"All {failed_count} post(s) failed to deliver",
            )
            return

        record_poll_result(
            status="ok",
            poll_started_iso=run_start.isoformat(),
            new_count=sent_count,
            duration_s=duration_s,
        )
        if sent_count > 0:
            await _send_poll_completion_notice(
                bot,
                target_chat_id,
                sent_count=sent_count,
                total_found=actionable_total,
                is_catchup=is_catchup,
                last_poll_dt=last_poll_dt,
                run_start=run_start,
            )
        elif ignored_count:
            logger.info(f"Polling: silently ignored {ignored_count} post(s) with no supported links.")

    except Exception as e:
        duration_s = time.monotonic() - t0
        record_poll_result(
            status="error",
            poll_started_iso=run_start.isoformat(),
            duration_s=duration_s,
            error=str(e),
        )
        logger.exception(f"Polling error: {e}")
        try:
            err_msg = (
                "<blockquote>⚠️ <b>Poll Error</b>\n"
                f"<code>{html.escape(str(e)[:250])}</code>\n"
                "<i>Will retry from last checkpoint next cycle.</i></blockquote>"
            )
            await _call_with_retry_after(
                lambda: bot.send_message(chat_id=target_chat_id, text=err_msg, parse_mode=ParseMode.HTML)
            )
        except TelegramError:
            pass
    finally:
        finish_poll_runtime()
        _poll_running = False


# ===============================================================
# FIRST-RUN SETUP: Purane posts mark karna
# ===============================================================

def mark_existing_posts_as_sent(limit: int = 20) -> None:
    """
    Bot ke pehli baar chalne par site/forum ke existing posts ko 'sent' mark kar dein.
    Isse polling pehli baar mein hi purane posts ka backlog nahi bhejegi.
    """
    logger.info("Marking existing posts as sent (first-run setup)...")
    try:
        state = get_polling_state()
        scope = str(state.get("scope") or POLL_SCOPE or "site").lower()
        if scope == "site":
            posts = get_site_recent_posts(
                limit=0,
                per_forum_limit=limit,
                fallback_forum_url=POLL_FORUM_URL,
            )
        else:
            posts = get_post_links_from_forum(POLL_FORUM_URL, limit=limit)
        for post in posts:
            if not is_post_sent(post["url"]):
                mark_post_sent(post["url"])
        logger.info(f"Marked {len(posts)} existing post(s) as sent.")
    except Exception as e:
        logger.error(f"Failed to mark existing posts: {e}")
