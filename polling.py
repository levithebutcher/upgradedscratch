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
import logging
from io import BytesIO
from typing import Callable

from telegram import Bot
from telegram.constants import ParseMode
from telegram.error import RetryAfter, TelegramError

from config import (
    POLL_FORUM_URL,
    POLL_MAX_POSTS,
    POLL_TARGET_CHAT_ID,
)
from scraper import (
    get_post_links_from_forum,
    get_post_details,
    download_image_bytes,
)
from storage import (
    is_post_sent,
    mark_post_sent,
    get_user_settings,
    get_polling_state,
)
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

async def _call_with_retry_after(coro_factory):
    """Telegram RetryAfter (flood limit) aane par wait karke ek baar retry karein."""
    try:
        return await coro_factory()
    except RetryAfter as e:
        wait_s = int(getattr(e, "retry_after", 3)) + 1
        logger.warning(f"Telegram FloodWait: sleeping {wait_s}s")
        await asyncio.sleep(wait_s)
        return await coro_factory()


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


# ===============================================================
# MAIN POLLING FUNCTION (JobQueue se call hoga)
# ===============================================================

async def poll_new_posts(context) -> None:
    """
    JobQueue se har POLL_INTERVAL_SECONDS par call hoga.
    Naye posts dhoondh kar target chat par bhejega.
    """
    target_chat_id = resolve_polling_chat_id()
    if not target_chat_id:
        logger.debug("Polling skipped: target chat ID not set.")
        return

    logger.info("Polling started: checking for new posts...")

    try:
        posts = await asyncio.to_thread(
            get_post_links_from_forum, POLL_FORUM_URL, limit=POLL_MAX_POSTS * 2
        )
        if not posts:
            logger.info("Polling: no posts found on forum page.")
            return

        new_posts = [p for p in posts if not is_post_sent(p["url"])]
        if not new_posts:
            logger.info("Polling: no new posts.")
            return

        new_posts = new_posts[:POLL_MAX_POSTS]
        logger.info(f"Polling: found {len(new_posts)} new post(s).")

        bot: Bot = context.bot
        for i, post in enumerate(new_posts):
            await _send_post(bot, target_chat_id, post)
            if i < len(new_posts) - 1:
                await asyncio.sleep(0.5)

    except Exception as e:
        logger.exception(f"Polling error: {e}")


# ===============================================================
# INTERNAL: Ek post ko process karke bhejna
# ===============================================================

async def _send_post(bot: Bot, target_chat_id: int | str, post: dict) -> None:
    """
    Ek post ko scrape karke target_chat_id par bhejein.
    Bhejne ke baad sent_posts.json mein mark karein.
    """
    post_url = post["url"]
    title = post.get("title", "Untitled")

    settings = get_user_settings(target_chat_id)
    mode = settings.get("mode", "poster")
    priority = settings.get("priority")

    try:
        details = await asyncio.to_thread(get_post_details, post_url, priority=priority)
    except RuntimeError as e:
        status = getattr(e, "status_code", 0)
        logger.error(f"Polling: scrape failed for {post_url}: {e}")
        if status and 400 <= status < 500 and status not in (403, 429):
            mark_post_sent(post_url)
        return
    except Exception as e:
        logger.error(f"Polling: unexpected scrape error for {post_url}: {e}")
        return

    try:
        await send_formatted_post(bot, target_chat_id, details, mode=mode)
        mark_post_sent(post_url)
        logger.info(f"Polling: sent post '{title}' ({post_url})")
    except TelegramError as e:
        logger.error(f"Polling: Telegram send failed for {post_url}: {e}")
    except Exception as e:
        logger.error(f"Polling: unexpected send error for {post_url}: {e}")


# ===============================================================
# FIRST-RUN SETUP: Purane posts mark karna
# ===============================================================

def mark_existing_posts_as_sent(limit: int = 20) -> None:
    """
    Bot ke pehli baar chalne par, forum ke existing posts ko 'sent' mark kar dein.
    Isse polling pehli baar mein hi purane posts ka backlog nahi bhejegi.
    """
    logger.info("Marking existing posts as sent (first-run setup)...")
    try:
        posts = get_post_links_from_forum(POLL_FORUM_URL, limit=limit)
        for post in posts:
            if not is_post_sent(post["url"]):
                mark_post_sent(post["url"])
        logger.info(f"Marked {len(posts)} existing post(s) as sent.")
    except Exception as e:
        logger.error(f"Failed to mark existing posts: {e}")
