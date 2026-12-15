# media_engine/direct_runner.py
# ---------------------------------------------------------------
# Orchestrates Mode 2 (direct):
#   1. Local temporary priority-only queue staging (no raw links in chat)
#   2. Multi-tier server-side extraction + priority provider fallback
#   3. Download/remux + FFmpeg metadata + hybrid Bot API / MTProto upload
#   4. Single FloodWait-safe throttled Progress Card + clean error/skip notices
# ---------------------------------------------------------------

import asyncio
import html
import logging
from pathlib import Path
import time
from typing import Callable

from telegram import Bot
from telegram.constants import ParseMode
from telegram.error import BadRequest, RetryAfter, TelegramError

from media_engine.cleaner import remove_path
from media_engine.config_bridge import DOWNLOAD_DIR
from media_engine.extractors.manager import extract_media_link
from media_engine.media_prep import (
    build_direct_caption,
    download_extracted_media,
    prepare_video_for_upload,
)
from media_engine.mtproto_uploader import upload_video_hybrid
from media_engine.splitter import SAFE_SPLIT_LIMIT_BYTES, split_video_file
from media_engine.staging import (
    cleanup_staging_job,
    create_staging_job,
    update_staging_post,
)
from scraper import download_image_bytes

logger = logging.getLogger(__name__)

_PROGRESS_MIN_INTERVAL = 4.5


def _fmt_bytes(n: int | float) -> str:
    val = max(0.0, float(n or 0.0))
    for unit in ("B", "KB", "MB", "GB"):
        if val < 1024.0 or unit == "GB":
            return f"{val:.1f} {unit}" if unit != "B" else f"{int(val)} B"
        val /= 1024.0
    return f"{val:.1f} GB"


def _fmt_eta(seconds: float) -> str:
    s = max(0, int(round(seconds)))
    if s < 60:
        return f"{s}s"
    m, sec = divmod(s, 60)
    if m < 60:
        return f"{m}m {sec}s"
    h, mins = divmod(m, 60)
    return f"{h}h {mins}m"


def _progress_bar(current: int, total: int, width: int = 12) -> str:
    if total <= 0:
        return "░" * width
    ratio = max(0.0, min(1.0, current / total))
    filled = int(round(ratio * width))
    return ("█" * filled) + ("░" * (width - filled))


class ProgressCard:
    """Single FloodWait-safe live edited progress card on Telegram."""

    def __init__(
        self,
        bot: Bot,
        chat_id: int | str,
        status_msg=None,
        reply_markup=None,
        interval: float = _PROGRESS_MIN_INTERVAL,
    ) -> None:
        self.bot = bot
        self.chat_id = chat_id
        self.status_msg = status_msg
        self.reply_markup = reply_markup
        self.interval = interval
        self._last_edit_ts = 0.0
        self._last_text = ""
        self._stage_start_ts = time.monotonic()
        self._lock = asyncio.Lock()

    def reset_stage_clock(self) -> None:
        self._stage_start_ts = time.monotonic()

    async def set_text(self, text: str, *, force: bool = False) -> None:
        if self.status_msg is None:
            return
        async with self._lock:
            now = time.monotonic()
            if not force and (now - self._last_edit_ts) < self.interval:
                return
            if text == self._last_text:
                return
            try:
                await self.status_msg.edit_text(
                    text,
                    parse_mode=ParseMode.HTML,
                    reply_markup=self.reply_markup,
                    disable_web_page_preview=True,
                )
                self._last_text = text
                self._last_edit_ts = now
            except RetryAfter as fw:
                wait_s = int(getattr(fw, "retry_after", 3)) + 1
                self._last_edit_ts = now + wait_s
            except BadRequest as e:
                if "Message is not modified" in str(e):
                    self._last_text = text
                    self._last_edit_ts = now
            except TelegramError:
                pass

    async def update_transfer(
        self,
        *,
        stage_icon: str,
        stage_label: str,
        title: str,
        post_idx: int,
        total_posts: int,
        vid_idx: int,
        total_vids: int,
        provider: str,
        current: int,
        total: int,
    ) -> None:
        now = time.monotonic()
        if (now - self._last_edit_ts) < self.interval:
            return
        elapsed = max(0.25, now - self._stage_start_ts)
        speed = current / elapsed
        short_title = html.escape((title or "Untitled")[:55])
        if total > 0:
            pct = min(100.0, (current / total) * 100.0)
            bar = _progress_bar(current, total)
            eta_s = (total - current) / speed if speed > 1024 else 0
            stats = (
                f"[{bar}] <code>{pct:.1f}%</code>\n"
                f"📦 <code>{_fmt_bytes(current)} / {_fmt_bytes(total)}</code> • "
                f"⚡ <code>{_fmt_bytes(speed)}/s</code> • ⏳ <code>{_fmt_eta(eta_s)}</code>"
            )
        else:
            stats = f"📦 <code>{_fmt_bytes(current)}</code> • ⚡ <code>{_fmt_bytes(speed)}/s</code>"

        text = (
            f"<blockquote>{stage_icon} <b>ButcherScraper • {html.escape(stage_label)}</b>\n"
            f"🎬 {short_title}\n"
            f"📍 Post <code>{post_idx}/{total_posts}</code> • Video <code>{vid_idx}/{total_vids}</code> • "
            f"<code>{html.escape(provider)}</code>\n\n"
            f"{stats}</blockquote>"
        )
        await self.set_text(text, force=False)


async def _fetch_post_thumb_file(post: dict, dest_dir: Path) -> Path | None:
    """Download post's scraped poster image locally to reuse as video thumbnail."""
    cands = list(post.get("thumbnail_candidates") or [])
    if not cands and post.get("thumbnail"):
        cands = [post["thumbnail"]]
    post_url = post.get("post_url")
    for u in cands[:2]:
        try:
            raw = await asyncio.to_thread(download_image_bytes, u, post_url)
            if raw:
                t_path = dest_dir / "post_thumb.jpg"
                t_path.write_bytes(raw)
                return t_path
        except Exception:
            continue
    return None


async def _send_notice(bot: Bot, chat_id: int | str, text: str) -> None:
    try:
        await bot.send_message(
            chat_id=chat_id,
            text=text,
            parse_mode=ParseMode.HTML,
            disable_web_page_preview=True,
        )
    except RetryAfter as e:
        await asyncio.sleep(int(getattr(e, "retry_after", 3)) + 1)
        try:
            await bot.send_message(
                chat_id=chat_id,
                text=text,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )
        except TelegramError:
            pass
    except TelegramError:
        pass


def _short_reason(exc: Exception) -> str:
    msg = str(exc or type(exc).__name__).strip()
    return msg[:140] if msg else type(exc).__name__


async def run_direct_job(
    bot: Bot,
    chat_id: int | str,
    post_details_list: list[dict],
    priority: list[str],
    *,
    label: str = "",
    status_msg=None,
    reply_markup=None,
    cancel_check: Callable[[], bool] | None = None,
    on_post_done: Callable[[str, int, int], None] | None = None,
    inter_video_delay: float = 0.5,
) -> dict:
    """
    Execute Mode 2 server-side pipeline using local temp staging (zero link cards in chat).
    Downloads ALL links of first working priority provider, with priority fallback if provider fails.
    """
    job = create_staging_job(chat_id, post_details_list, priority, label=label)
    posts = job["posts"]
    job_dir = Path(job["job_dir"])
    total_posts = len(posts)

    card = ProgressCard(bot, chat_id, status_msg=status_msg, reply_markup=reply_markup)
    cancel_event = asyncio.Event()

    async def _poll_cancel_watch():
        while not cancel_event.is_set():
            if cancel_check and cancel_check():
                cancel_event.set()
                return
            await asyncio.sleep(0.5)

    watcher = asyncio.create_task(_poll_cancel_watch()) if cancel_check else None

    posts_succeeded = 0
    posts_failed = 0
    videos_uploaded = 0
    videos_skipped = 0
    succeeded_urls: list[str] = []
    permanently_failed_urls: list[str] = []

    try:
        await card.set_text(
            f"<blockquote>📦 <b>ButcherScraper • Server Queue</b>\n"
            f"🔗 Queued: <code>{total_posts}</code> post(s) • "
            f"<code>{job['total_links']}</code> priority link(s)\n"
            "⏳ <i>Starting server extraction...</i></blockquote>",
            force=True,
        )

        for p_idx, post in enumerate(posts):
            if cancel_check and cancel_check():
                cancel_event.set()
                break

            post_num = p_idx + 1
            title = post.get("title") or "Untitled"
            title_esc = html.escape(title[:70])
            groups = post.get("priority_groups") or []
            post_dir = job_dir / f"p_{p_idx}"
            post_dir.mkdir(parents=True, exist_ok=True)

            if not groups:
                update_staging_post(job, p_idx, "failed")
                posts_failed += 1
                permanently_failed_urls.append(post.get("post_url", ""))
                await _send_notice(
                    bot,
                    chat_id,
                    f"<blockquote>❌ <b>Skipped Post</b> • <i>{title_esc}</i>\n"
                    "• Reason: <code>No priority provider links found</code></blockquote>",
                )
                continue

            update_staging_post(job, p_idx, "processing")
            post_thumb = await _fetch_post_thumb_file(post, post_dir)
            post_uploaded_count = 0
            post_cancelled = False
            last_group_error = "Extraction failed"

            for g_idx, grp in enumerate(groups):
                if cancel_check and cancel_check():
                    cancel_event.set()
                    post_cancelled = True
                    break

                provider = grp["provider"]
                links = grp["links"]
                total_vids = len(links)
                has_fallback = g_idx < (len(groups) - 1)
                fb_tag = " (fallback)" if g_idx > 0 else ""

                grp_uploaded = 0
                pending_skips: list[tuple[int, str]] = []

                for v_idx, link_url in enumerate(links, 1):
                    if cancel_check and cancel_check():
                        cancel_event.set()
                        post_cancelled = True
                        break

                    await card.set_text(
                        f"<blockquote>🔎 <b>ButcherScraper • Resolving</b>\n"
                        f"🎬 {title_esc}\n"
                        f"📍 Post <code>{post_num}/{total_posts}</code> • "
                        f"Video <code>{v_idx}/{total_vids}</code> • "
                        f"<code>{html.escape(provider)}{fb_tag}</code>\n"
                        "⏳ <i>Resolving media stream on server...</i></blockquote>",
                        force=True,
                    )

                    dl_path: Path | None = None
                    split_parts: list[Path] = []
                    gen_thumbs: list[Path] = []
                    try:
                        extracted = await extract_media_link(link_url)
                        if not extracted or not extracted.get("url"):
                            raise RuntimeError("Could not extract direct video URL")

                        card.reset_stage_clock()

                        async def _dl_prog(cur: int, tot: int):
                            await card.update_transfer(
                                stage_icon="📥",
                                stage_label="Downloading",
                                title=title,
                                post_idx=post_num,
                                total_posts=total_posts,
                                vid_idx=v_idx,
                                total_vids=total_vids,
                                provider=provider,
                                current=cur,
                                total=tot,
                            )

                        dl_path = await download_extracted_media(
                            extracted,
                            post_dir,
                            f"p{post_num}_v{v_idx}",
                            progress_callback=_dl_prog,
                            cancel_event=cancel_event,
                        )

                        split_parts = await split_video_file(dl_path, SAFE_SPLIT_LIMIT_BYTES)
                        total_parts_overall = total_vids if len(split_parts) == 1 else len(split_parts)

                        for part_no, part_path in enumerate(split_parts, 1):
                            if cancel_check and cancel_check():
                                cancel_event.set()
                                post_cancelled = True
                                break

                            prep_path, dur, w, h, prep_thumb = await prepare_video_for_upload(
                                part_path, custom_thumb_path=post_thumb
                            )
                            if prep_thumb and prep_thumb != post_thumb:
                                gen_thumbs.append(prep_thumb)

                            caption = build_direct_caption(
                                post,
                                part_idx=part_no if len(split_parts) > 1 else v_idx,
                                total_parts=total_parts_overall,
                            )

                            card.reset_stage_clock()
                            fsize = prep_path.stat().st_size
                            if fsize <= 49 * 1024 * 1024:
                                await card.set_text(
                                    f"<blockquote>📤 <b>ButcherScraper • Uploading</b>\n"
                                    f"🎬 {title_esc}\n"
                                    f"📍 Post <code>{post_num}/{total_posts}</code> • "
                                    f"Video <code>{v_idx}/{total_vids}</code> • "
                                    f"<code>{_fmt_bytes(fsize)}</code></blockquote>",
                                    force=True,
                                )

                            async def _up_prog(cur: int, tot: int):
                                await card.update_transfer(
                                    stage_icon="📤",
                                    stage_label="Uploading",
                                    title=title,
                                    post_idx=post_num,
                                    total_posts=total_posts,
                                    vid_idx=v_idx,
                                    total_vids=total_vids,
                                    provider=provider,
                                    current=cur,
                                    total=tot,
                                )

                            await upload_video_hybrid(
                                bot,
                                chat_id,
                                prep_path,
                                caption=caption,
                                duration=dur,
                                width=w,
                                height=h,
                                thumb_path=prep_thumb,
                                progress_callback=_up_prog,
                                cancel_event=cancel_event,
                            )

                        grp_uploaded += 1
                        videos_uploaded += 1

                        # Flush any earlier buffered skip notices once this provider proved alive
                        for skipped_idx, reason_txt in pending_skips:
                            videos_skipped += 1
                            await _send_notice(
                                bot,
                                chat_id,
                                f"<blockquote>⚠️ <b>Skipped Video {skipped_idx}/{total_vids}</b> • <i>{title_esc}</i>\n"
                                f"• Host: <code>{html.escape(provider)}</code> • <code>{html.escape(reason_txt)}</code></blockquote>",
                            )
                        pending_skips.clear()

                        if v_idx < total_vids and inter_video_delay > 0 and not (cancel_check and cancel_check()):
                            await asyncio.sleep(inter_video_delay)

                    except asyncio.CancelledError:
                        cancel_event.set()
                        post_cancelled = True
                        break
                    except Exception as e:
                        reason_txt = _short_reason(e)
                        last_group_error = f"{provider}: {reason_txt}"
                        logger.warning(f"Mode 2 link failed ({link_url}): {e}")
                        if grp_uploaded > 0 or not has_fallback:
                            videos_skipped += 1
                            await _send_notice(
                                bot,
                                chat_id,
                                f"<blockquote>⚠️ <b>Skipped Video {v_idx}/{total_vids}</b> • <i>{title_esc}</i>\n"
                                f"• Host: <code>{html.escape(provider)}</code> • <code>{html.escape(reason_txt)}</code></blockquote>",
                            )
                        else:
                            pending_skips.append((v_idx, reason_txt))
                    finally:
                        for p_item in split_parts:
                            remove_path(p_item)
                        if dl_path is not None:
                            remove_path(dl_path)
                        for t_item in gen_thumbs:
                            remove_path(t_item)

                if post_cancelled:
                    break

                if grp_uploaded > 0:
                    post_uploaded_count = grp_uploaded
                    break
                # All links of this priority provider failed; if fallback remains, try next silently
                logger.info(
                    f"Provider {provider} failed for all {total_vids} link(s); "
                    + ("switching to next priority fallback." if has_fallback else "no fallback providers left.")
                )

            remove_path(post_dir)

            if post_cancelled:
                update_staging_post(job, p_idx, "cancelled")
                break

            if post_uploaded_count > 0:
                update_staging_post(job, p_idx, "done")
                posts_succeeded += 1
                succeeded_urls.append(post.get("post_url", ""))
                if on_post_done:
                    res_cb = on_post_done(post.get("post_url", ""), post_uploaded_count, 0)
                    if asyncio.iscoroutine(res_cb):
                        await res_cb
            else:
                update_staging_post(job, p_idx, "failed")
                posts_failed += 1
                permanently_failed_urls.append(post.get("post_url", ""))
                if videos_skipped == 0 or last_group_error:
                    await _send_notice(
                        bot,
                        chat_id,
                        f"<blockquote>❌ <b>Skipped Post</b> • <i>{title_esc}</i>\n"
                        f"• Reason: <code>{html.escape(last_group_error)}</code></blockquote>",
                    )

        return {
            "posts_total": total_posts,
            "posts_succeeded": posts_succeeded,
            "posts_failed": posts_failed,
            "videos_uploaded": videos_uploaded,
            "videos_skipped": videos_skipped,
            "cancelled": cancel_event.is_set(),
            "succeeded_post_urls": succeeded_urls,
            "permanently_failed_urls": permanently_failed_urls,
        }
    finally:
        if watcher is not None:
            watcher.cancel()
            try:
                await watcher
            except asyncio.CancelledError:
                pass
        await cleanup_staging_job(job)
