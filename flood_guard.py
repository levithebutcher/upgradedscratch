# flood_guard.py
# ---------------------------------------------------------------
# Global per-chat Telegram FloodWait gate & upload serializer.
#   - Keeps parallel downloads running at full speed while serializing
#     Telegram uploads (MTProto + Bot API) to prevent SaveBigFilePart
#     and send_media_group FloodWait storms.
#   - Shares flood_until[chat_id] across MTProto and PTB Bot API calls.
# ---------------------------------------------------------------

import asyncio
from contextlib import asynccontextmanager
import logging
import time

from telegram.error import RetryAfter, TimedOut, NetworkError

logger = logging.getLogger(__name__)

_flood_until: dict[str, float] = {}
_upload_locks: dict[str, asyncio.Lock] = {}
_upload_lock_loop: asyncio.AbstractEventLoop | None = None


def _chat_key(chat_id: int | str) -> str:
    return str(chat_id)


def note_flood_wait(chat_id: int | str, wait_seconds: float) -> float:
    """Record a per-chat FloodWait/RetryAfter cooldown and return the deadline monotonic ts."""
    key = _chat_key(chat_id)
    secs = max(1.0, float(wait_seconds or 1.0)) + 1.5
    deadline = time.monotonic() + secs
    prev = _flood_until.get(key, 0.0)
    if deadline > prev:
        _flood_until[key] = deadline
    return _flood_until[key]


def flood_remaining(chat_id: int | str) -> float:
    """Seconds remaining in active per-chat FloodWait cooldown (0.0 if none)."""
    rem = _flood_until.get(_chat_key(chat_id), 0.0) - time.monotonic()
    return rem if rem > 0.0 else 0.0


async def wait_if_flood_active(chat_id: int | str, cancel_event: asyncio.Event | None = None) -> None:
    """Sleep cleanly while a per-chat FloodWait cooldown is active."""
    while True:
        rem = flood_remaining(chat_id)
        if rem <= 0.0:
            return
        if cancel_event and cancel_event.is_set():
            raise asyncio.CancelledError("Cancelled while waiting for FloodWait cooldown.")
        await asyncio.sleep(min(rem, 1.0))


def _get_upload_lock(chat_id: int | str) -> asyncio.Lock:
    global _upload_lock_loop
    loop = asyncio.get_running_loop()
    if _upload_lock_loop is not loop:
        _upload_locks.clear()
        _upload_lock_loop = loop
    key = _chat_key(chat_id)
    lock = _upload_locks.get(key)
    if lock is None:
        lock = asyncio.Lock()
        _upload_locks[key] = lock
    return lock


@asynccontextmanager
async def acquire_upload_slot(
    chat_id: int | str,
    *,
    cancel_event: asyncio.Event | None = None,
    pacing: float = 1.5,
):
    """Serialize Telegram uploads per chat and wait out any active FloodWait cooldown."""
    lock = _get_upload_lock(chat_id)
    async with lock:
        await wait_if_flood_active(chat_id, cancel_event=cancel_event)
        try:
            yield
        finally:
            if pacing > 0 and not (cancel_event and cancel_event.is_set()):
                await asyncio.sleep(pacing)


async def send_message_safe(bot, chat_id: int | str, text: str, **kwargs):
    """Send a Telegram message with automatic FloodWait/RetryAfter handling."""
    for attempt in range(1, 4):
        await wait_if_flood_active(chat_id)
        try:
            return await bot.send_message(chat_id=chat_id, text=text, **kwargs)
        except RetryAfter as e:
            wait_s = float(getattr(e, "retry_after", 5) or 5)
            note_flood_wait(chat_id, wait_s)
            logger.warning(f"Bot API send_message RetryAfter {wait_s}s (attempt {attempt}/3)")
            if attempt >= 3:
                raise
            await asyncio.sleep(wait_s + 1.5)
        except (TimedOut, NetworkError):
            if attempt >= 3:
                raise
            await asyncio.sleep(1.5)


async def edit_message_safe(msg_obj, text: str, **kwargs) -> bool:
    """Edit a Telegram status message; silently skips if FloodWait is active."""
    if msg_obj is None:
        return False
    chat_id = getattr(msg_obj, "chat_id", None)
    if chat_id is not None and flood_remaining(chat_id) > 1.0:
        return False
    try:
        await msg_obj.edit_text(text, **kwargs)
        return True
    except RetryAfter as e:
        if chat_id is not None:
            note_flood_wait(chat_id, float(getattr(e, "retry_after", 5) or 5))
        return False
    except Exception:
        return False


async def send_photo_safe(bot, chat_id: int | str, photo_factory, **kwargs):
    """Send a photo (via fresh BytesIO factory on retry) with FloodWait handling."""
    for attempt in range(1, 4):
        await wait_if_flood_active(chat_id)
        try:
            return await bot.send_photo(chat_id=chat_id, photo=photo_factory(), **kwargs)
        except RetryAfter as e:
            wait_s = float(getattr(e, "retry_after", 5) or 5)
            note_flood_wait(chat_id, wait_s)
            logger.warning(f"Bot API send_photo RetryAfter {wait_s}s (attempt {attempt}/3)")
            if attempt >= 3:
                raise
            await asyncio.sleep(wait_s + 1.5)


async def send_media_group_safe(bot, chat_id: int | str, media_factory, **kwargs):
    """Send a media group (via fresh media list factory on retry) with FloodWait handling."""
    for attempt in range(1, 4):
        await wait_if_flood_active(chat_id)
        try:
            return await bot.send_media_group(chat_id=chat_id, media=media_factory(), **kwargs)
        except RetryAfter as e:
            wait_s = float(getattr(e, "retry_after", 5) or 5)
            note_flood_wait(chat_id, wait_s)
            logger.warning(f"Bot API send_media_group RetryAfter {wait_s}s (attempt {attempt}/3)")
            if attempt >= 3:
                raise
            await asyncio.sleep(wait_s + 1.5)
