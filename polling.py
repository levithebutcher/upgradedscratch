# polling.py
# ---------------------------------------------------------------
# RSS-jaisa polling system + shared post delivery helper.
# Bot har POLL_INTERVAL_SECONDS seconds mein forum check karega,
# naye posts dhoondhega (sent_posts.json se compare karke),
# aur target chat par bhejega.
#
# JobQueue se trigger hota hai (bot.py mein setup hoga).
# ---------------------------------------------------------------

import asyncio
import logging
from io import BytesIO

import requests
from telegram import Bot
from telegram.constants import ParseMode
from telegram.error import RetryAfter, TelegramError

from config import (
    POLL_FORUM_URL,
    POLL_MAX_POSTS,
    POLL_TARGET_CHAT_ID,
    REQUEST_TIMEOUT,
)
from scraper import get_post_links_from_forum, get_post_details, HEADERS
from storage import (
    is_post_sent,
    mark_post_sent,
    get_user_settings,
    get_polling_state,
)
from formatter import format_post

logger = logging.getLogger(__name__)

_MAX_THUMB_BYTES = 5 * 1024 * 1024  # 5 MB Telegram photo limit guard


# ===============================================================
# SHARED POST DELIVERY HELPER (bot.py + polling.py dono use karte hain)
# ===============================================================

def _download_thumbnail_bytes(thumbnail_url: str, referer: str | None = None) -> BytesIO | None:
    """Agar Telegram remote image URL fetch na kar sake, toh in-memory download try karein."""
    try:
        headers = dict(HEADERS)
        if referer:
            headers["Referer"] = referer
        resp = requests.get(thumbnail_url, headers=headers, timeout=REQUEST_TIMEOUT)
        resp.raise_for_status()
        content_type = resp.headers.get("Content-Type", "").lower()
        if "image" not in content_type and not thumbnail_url.lower().endswith((".jpg", ".jpeg", ".png", ".webp")):
            return None
        if len(resp.content) > _MAX_THUMB_BYTES or len(resp.content) == 0:
            return None
        bio = BytesIO(resp.content)
        bio.name = "thumb.jpg"
        return bio
    except Exception as e:
        logger.debug(f"Thumbnail download fallback failed for {thumbnail_url}: {e}")
        return None


async def _call_with_retry_after(coro_factory):
    """Telegram RetryAfter (flood limit) aane par wait karke ek baar retry karein."""
    try:
        return await coro_factory()
    except RetryAfter as e:
        wait_s = int(getattr(e, "retry_after", 3)) + 1
        logger.warning(f"Telegram FloodWait: sleeping {wait_s}s")
        await asyncio.sleep(wait_s)
        return await coro_factory()


async def send_formatted_post(
    bot: Bot,
    chat_id: int | str,
    details: dict,
    mode: str = "poster",
    reply_to_message_id: int | None = None,
) -> None:
    """
    Formatted post ko thumbnail ke saath (ya text fallback ke saath) Telegram par bhejein.
    """
    text = format_post(details, mode=mode)
    thumbnail = details.get("thumbnail")
    post_url = details.get("post_url")

    if thumbnail and len(text) <= 1024:
        try:
            await _call_with_retry_after(
                lambda: bot.send_photo(
                    chat_id=chat_id,
                    photo=thumbnail,
                    caption=text,
                    parse_mode=ParseMode.HTML,
                    reply_to_message_id=reply_to_message_id,
                )
            )
            return
        except TelegramError as e:
            logger.warning(f"Remote thumbnail failed ({e}); trying direct image upload...")
            thumb_bytes = await asyncio.to_thread(_download_thumbnail_bytes, thumbnail, post_url)
            if thumb_bytes is not None:
                try:
                    await _call_with_retry_after(
                        lambda: bot.send_photo(
                            chat_id=chat_id,
                            photo=thumb_bytes,
                            caption=text,
                            parse_mode=ParseMode.HTML,
                            reply_to_message_id=reply_to_message_id,
                        )
                    )
                    return
                except TelegramError as e2:
                    logger.warning(f"Uploaded thumbnail failed ({e2}); sending text only.")

    await _call_with_retry_after(
        lambda: bot.send_message(
            chat_id=chat_id,
            text=text,
            parse_mode=ParseMode.HTML,
            disable_web_page_preview=True,
            reply_to_message_id=reply_to_message_id,
        )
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
        # Sirf 404/permanent HTTP client errors par sent mark karein; network/5xx par retry hone dein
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
