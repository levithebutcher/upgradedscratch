# media_engine/mtproto_uploader.py
# ---------------------------------------------------------------
# Hybrid Telegram Video Uploader:
#   - <= 45 MiB: fast python-telegram-bot send_video / send_media_group
#   - > 45 MiB (or HTTP transient fallback): Kurigram MTProto bot client
#     (in_memory, no_updates=True) supporting up to 2 GB videos & 10-video albums.
# ---------------------------------------------------------------

import asyncio
from contextlib import ExitStack
import inspect
import logging
from pathlib import Path

from telegram import Bot, InputMediaVideo as PtbInputMediaVideo
from telegram.constants import ParseMode
from telegram.error import (
    BadRequest as PtbBadRequest,
    NetworkError as PtbNetworkError,
    RetryAfter as PtbRetryAfter,
    TelegramError,
    TimedOut as PtbTimedOut,
)

try:
    import httpx
except ImportError:
    httpx = None

from media_engine.config_bridge import API_HASH, API_ID, BOT_TOKEN

logger = logging.getLogger(__name__)

_BOT_API_SAFE_BYTES = 45 * 1024 * 1024  # 45 MiB safe under 50 MB Bot API limit
_MAX_ALBUM_SIZE = 10

_TRANSIENT_BOT_ERRORS: tuple[type[BaseException], ...] = (PtbTimedOut, PtbNetworkError, OSError)
if httpx is not None:
    _TRANSIENT_BOT_ERRORS = _TRANSIENT_BOT_ERRORS + (httpx.HTTPError,)

_mtproto_client = None
_mtproto_loop = None
_mtproto_lock: asyncio.Lock | None = None
_mtproto_lock_loop = None


def _get_mtproto_lock() -> asyncio.Lock:
    global _mtproto_lock, _mtproto_lock_loop
    loop = asyncio.get_running_loop()
    if _mtproto_lock is None or _mtproto_lock_loop is not loop:
        _mtproto_lock = asyncio.Lock()
        _mtproto_lock_loop = loop
    return _mtproto_lock


def _filter_client_kwargs(client_cls, kwargs: dict) -> dict:
    try:
        sig = inspect.signature(client_cls.__init__)
        if any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()):
            return kwargs
        return {k: v for k, v in kwargs.items() if k in sig.parameters}
    except Exception:
        return kwargs


async def get_mtproto_client():
    """Return active Kurigram MTProto bot client (in_memory, no_updates=True)."""
    global _mtproto_client, _mtproto_loop
    if not (API_ID and API_HASH and BOT_TOKEN):
        raise RuntimeError("API_ID, API_HASH, or BOT_TOKEN missing for MTProto upload.")

    loop = asyncio.get_running_loop()
    async with _get_mtproto_lock():
        if _mtproto_client is not None and _mtproto_loop is loop:
            if getattr(_mtproto_client, "is_connected", False):
                return _mtproto_client
            _mtproto_client = None

        if _mtproto_client is not None:
            try:
                await _mtproto_client.stop()
            except Exception:
                pass
            _mtproto_client = None

        from pyrogram import Client, enums

        raw_kwargs = dict(
            name="butcher_mtproto",
            api_id=API_ID,
            api_hash=API_HASH,
            bot_token=BOT_TOKEN,
            in_memory=True,
            no_updates=True,
            workers=8,
            max_concurrent_transmissions=4,
            sleep_threshold=60,
            parse_mode=enums.ParseMode.HTML,
        )
        client = Client(**_filter_client_kwargs(Client, raw_kwargs))
        await client.start()
        _mtproto_client = client
        _mtproto_loop = loop
        logger.info("Kurigram MTProto upload client started (in_memory, no_updates=True).")
        return client


async def close_mtproto_client() -> None:
    """Stop MTProto client cleanly on shutdown."""
    global _mtproto_client, _mtproto_loop
    if _mtproto_client is not None:
        try:
            await _mtproto_client.stop()
        except Exception:
            pass
        _mtproto_client = None
        _mtproto_loop = None


async def _ptb_send_with_retry(coro_factory, max_retries: int = 2):
    for attempt in range(max_retries + 1):
        try:
            return await coro_factory()
        except PtbRetryAfter as e:
            if attempt >= max_retries:
                raise
            wait_s = int(getattr(e, "retry_after", 3)) + 1
            logger.warning(f"Telegram Bot API FloodWait: sleeping {wait_s}s")
            await asyncio.sleep(wait_s)
        except PtbBadRequest:
            raise
        except _TRANSIENT_BOT_ERRORS as e:
            if attempt >= max_retries:
                raise
            delay = 2 * (attempt + 1)
            logger.warning(f"Bot API transient error ({type(e).__name__}: {e}); retrying in {delay}s...")
            await asyncio.sleep(delay)


async def _upload_via_bot_api(
    bot: Bot,
    chat_id: int | str,
    file_path: Path,
    *,
    caption: str,
    duration: int,
    width: int,
    height: int,
    thumb_path: Path | None,
) -> None:
    """Upload <= 45 MiB video via standard Telegram Bot API with retries."""
    async def _send_video_once():
        with ExitStack() as stack:
            vf = stack.enter_context(open(file_path, "rb"))
            tf = stack.enter_context(open(thumb_path, "rb")) if (thumb_path and thumb_path.exists()) else None
            return await bot.send_video(
                chat_id=chat_id,
                video=vf,
                caption=caption[:1024],
                parse_mode=ParseMode.HTML,
                duration=duration or None,
                width=width or None,
                height=height or None,
                thumbnail=tf,
                supports_streaming=True,
                read_timeout=180,
                write_timeout=180,
                connect_timeout=30,
            )

    async def _send_doc_once():
        with ExitStack() as stack:
            df = stack.enter_context(open(file_path, "rb"))
            tf = stack.enter_context(open(thumb_path, "rb")) if (thumb_path and thumb_path.exists()) else None
            return await bot.send_document(
                chat_id=chat_id,
                document=df,
                caption=caption[:1024],
                parse_mode=ParseMode.HTML,
                thumbnail=tf,
                read_timeout=180,
                write_timeout=180,
                connect_timeout=30,
            )

    try:
        await _ptb_send_with_retry(_send_video_once)
    except PtbBadRequest as e:
        logger.warning(f"Bot API send_video BadRequest ({e}); falling back to document.")
        await _ptb_send_with_retry(_send_doc_once)


async def _upload_via_mtproto(
    chat_id: int | str,
    file_path: Path,
    *,
    caption: str,
    duration: int,
    width: int,
    height: int,
    thumb_path: Path | None,
    progress_callback=None,
    cancel_event: asyncio.Event | None = None,
) -> None:
    """Upload video via Kurigram MTProto up to ~2 GB with auto-retry."""
    from pyrogram import enums
    from pyrogram.errors import BadRequest, FloodWait

    try:
        target_id = int(chat_id)
    except (ValueError, TypeError):
        target_id = chat_id

    loop = asyncio.get_running_loop()
    thumb_arg = str(thumb_path) if (thumb_path and thumb_path.exists()) else None

    for attempt in range(1, 4):
        if cancel_event and cancel_event.is_set():
            raise asyncio.CancelledError("Upload cancelled by user")

        client = await get_mtproto_client()

        def _progress_hook(current: int, total: int):
            if cancel_event and cancel_event.is_set():
                client.stop_transmission()
                return
            if progress_callback is not None:
                res = progress_callback(current, total)
                if asyncio.iscoroutine(res):
                    asyncio.run_coroutine_threadsafe(res, loop)

        try:
            await client.send_video(
                chat_id=target_id,
                video=str(file_path),
                caption=caption[:1024],
                parse_mode=enums.ParseMode.HTML,
                duration=duration,
                width=width,
                height=height,
                thumb=thumb_arg,
                supports_streaming=True,
                progress=_progress_hook,
            )
            return
        except FloodWait as fw:
            wait_s = int(getattr(fw, "value", 5) or 5) + 2
            logger.warning(f"MTProto FloodWait in send_video: sleeping {wait_s}s")
            await asyncio.sleep(wait_s)
        except BadRequest as br:
            logger.warning(f"MTProto send_video BadRequest ({br}); falling back to send_document.")
            await client.send_document(
                chat_id=target_id,
                document=str(file_path),
                caption=caption[:1024],
                parse_mode=enums.ParseMode.HTML,
                thumb=thumb_arg,
                progress=_progress_hook,
            )
            return
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if attempt >= 3:
                raise
            logger.warning(f"MTProto send_video retry {attempt}/3 after error: {e}")
            await asyncio.sleep(3)


async def upload_video_hybrid(
    bot: Bot | None,
    chat_id: int | str,
    file_path: Path,
    *,
    caption: str,
    duration: int,
    width: int,
    height: int,
    thumb_path: Path | None = None,
    progress_callback=None,
    cancel_event: asyncio.Event | None = None,
) -> str:
    """
    Upload single video: Bot API for <= 45 MiB, falling back to Kurigram MTProto
    for larger files OR when Bot API HTTP encounters transient network drops.
    """
    if not file_path.exists() or file_path.stat().st_size <= 0:
        raise FileNotFoundError(f"Empty or missing file: {file_path}")

    size = file_path.stat().st_size
    if bot is not None and size <= _BOT_API_SAFE_BYTES:
        try:
            await _upload_via_bot_api(
                bot,
                chat_id,
                file_path,
                caption=caption,
                duration=duration,
                width=width,
                height=height,
                thumb_path=thumb_path,
            )
            return "bot_api"
        except (TelegramError, *_TRANSIENT_BOT_ERRORS) as e:
            logger.warning(f"Bot API upload failed ({type(e).__name__}: {e}); switching to MTProto.")

    await _upload_via_mtproto(
        chat_id,
        file_path,
        caption=caption,
        duration=duration,
        width=width,
        height=height,
        thumb_path=thumb_path,
        progress_callback=progress_callback,
        cancel_event=cancel_event,
    )
    return "mtproto"


async def _upload_group_via_bot_api(
    bot: Bot,
    chat_id: int | str,
    items: list[dict],
    caption: str,
) -> None:
    """Send 2..10 videos as one Telegram album via Bot API."""
    async def _send_group_once():
        with ExitStack() as stack:
            media = []
            for idx, it in enumerate(items):
                vf = stack.enter_context(open(it["path"], "rb"))
                tp = it.get("thumb")
                tf = stack.enter_context(open(tp, "rb")) if (tp and Path(tp).exists()) else None
                media.append(
                    PtbInputMediaVideo(
                        media=vf,
                        caption=caption[:1024] if idx == 0 else None,
                        parse_mode=ParseMode.HTML if idx == 0 else None,
                        width=it.get("width") or None,
                        height=it.get("height") or None,
                        duration=it.get("duration") or None,
                        thumbnail=tf,
                        supports_streaming=True,
                    )
                )
            return await bot.send_media_group(
                chat_id=chat_id,
                media=media,
                read_timeout=300,
                write_timeout=300,
                connect_timeout=30,
            )

    await _ptb_send_with_retry(_send_group_once)


async def _upload_group_via_mtproto(
    chat_id: int | str,
    items: list[dict],
    caption: str,
    cancel_event: asyncio.Event | None = None,
) -> None:
    """Send 2..10 videos as one Telegram album via Kurigram MTProto."""
    from pyrogram import enums
    from pyrogram.errors import FloodWait
    from pyrogram.types import InputMediaVideo as PyroInputMediaVideo

    try:
        target_id = int(chat_id)
    except (ValueError, TypeError):
        target_id = chat_id

    for attempt in range(1, 4):
        if cancel_event and cancel_event.is_set():
            raise asyncio.CancelledError("Upload cancelled by user")

        client = await get_mtproto_client()
        media = []
        for idx, it in enumerate(items):
            tp = it.get("thumb")
            thumb_arg = str(tp) if (tp and Path(tp).exists()) else None
            media.append(
                PyroInputMediaVideo(
                    media=str(it["path"]),
                    thumb=thumb_arg,
                    caption=caption[:1024] if idx == 0 else "",
                    parse_mode=enums.ParseMode.HTML if idx == 0 else None,
                    width=int(it.get("width") or 0),
                    height=int(it.get("height") or 0),
                    duration=int(it.get("duration") or 0),
                    supports_streaming=True,
                )
            )
        try:
            await client.send_media_group(chat_id=target_id, media=media)
            return
        except FloodWait as fw:
            wait_s = int(getattr(fw, "value", 5) or 5) + 2
            logger.warning(f"MTProto FloodWait in send_media_group: sleeping {wait_s}s")
            await asyncio.sleep(wait_s)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if attempt >= 3:
                raise
            logger.warning(f"MTProto send_media_group retry {attempt}/3 after error: {e}")
            await asyncio.sleep(3)


async def upload_video_group_hybrid(
    bot: Bot | None,
    chat_id: int | str,
    items: list[dict],
    *,
    caption: str,
    progress_callback=None,
    cancel_event: asyncio.Event | None = None,
) -> str:
    """
    Upload 1 video cleanly via upload_video_hybrid, OR 2..10 videos together
    as a Telegram Video Group (send_media_group), with automatic individual fallback.
    """
    if not items:
        return "none"
    if len(items) == 1:
        it = items[0]
        return await upload_video_hybrid(
            bot,
            chat_id,
            it["path"],
            caption=caption,
            duration=int(it.get("duration") or 0),
            width=int(it.get("width") or 0),
            height=int(it.get("height") or 0),
            thumb_path=it.get("thumb"),
            progress_callback=progress_callback,
            cancel_event=cancel_event,
        )

    chunk = items[:_MAX_ALBUM_SIZE]
    total_bytes = sum(Path(it["path"]).stat().st_size for it in chunk if Path(it["path"]).exists())

    if bot is not None and total_bytes <= _BOT_API_SAFE_BYTES:
        try:
            await _upload_group_via_bot_api(bot, chat_id, chunk, caption)
            return "bot_api_group"
        except (TelegramError, *_TRANSIENT_BOT_ERRORS) as e:
            logger.warning(f"Bot API album upload failed ({type(e).__name__}: {e}); switching to MTProto album.")

    try:
        await _upload_group_via_mtproto(chat_id, chunk, caption, cancel_event=cancel_event)
        return "mtproto_group"
    except asyncio.CancelledError:
        raise
    except Exception as e:
        logger.warning(f"Album send_media_group failed ({e}); falling back to individual uploads.")
        for idx, it in enumerate(chunk):
            if cancel_event and cancel_event.is_set():
                raise asyncio.CancelledError("Upload cancelled by user")
            await upload_video_hybrid(
                bot,
                chat_id,
                it["path"],
                caption=caption if idx == 0 else "",
                duration=int(it.get("duration") or 0),
                width=int(it.get("width") or 0),
                height=int(it.get("height") or 0),
                thumb_path=it.get("thumb"),
                progress_callback=progress_callback,
                cancel_event=cancel_event,
            )
        return "fallback_individual"
