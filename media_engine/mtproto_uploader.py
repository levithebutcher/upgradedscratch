# media_engine/mtproto_uploader.py
# ---------------------------------------------------------------
# Hybrid Telegram Video Uploader:
#   - < 4 MiB: fast python-telegram-bot send_video / send_media_group
#   - >= 4 MiB (or HTTP transient fallback): wzgram MTProto bot client
#     (local session, no_updates=True) supporting up to 2 GB videos & 10-video albums.
# ---------------------------------------------------------------

import asyncio
from contextlib import ExitStack
from hashlib import md5
import inspect
import logging
import math
import os
from pathlib import Path
import time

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

from media_engine.config_bridge import (
    API_HASH,
    API_ID,
    BOT_TOKEN,
    DIRECT_SESSION_DIR,
    TELEGRAM_DC_ID,
)

logger = logging.getLogger(__name__)

_BOT_API_SAFE_BYTES = 4 * 1024 * 1024   # Only < 4 MiB uses HTTP Bot API; >= 4 MiB uses fast MTProto pool
_FAST_UPLOAD_MIN_BYTES = 4 * 1024 * 1024
_MTPROTO_POOL_SIZE = 6
_MAX_ALBUM_SIZE = 10
MTPROTO_WAIT_TIMEOUT = 45
_MTPROTO_STALL_TIMEOUT = 90.0

# Keep wzgram bot upload rate below Telegram's SaveBigFilePart 420 FLOOD_WAIT burst threshold
os.environ.setdefault("WZGRAM_UPLOAD_RATE_BOT", "14")

_DC_ADDRESSES = {
    1: "149.154.175.53",
    2: "149.154.167.51",
    3: "149.154.175.100",
    4: "149.154.167.91",
    5: "91.108.56.165",
}

_TRANSIENT_BOT_ERRORS: tuple[type[BaseException], ...] = (PtbTimedOut, PtbNetworkError, OSError)
if httpx is not None:
    _TRANSIENT_BOT_ERRORS = _TRANSIENT_BOT_ERRORS + (httpx.HTTPError,)

try:
    import warpcrypto as _warpcrypto  # noqa: F401
    _HAS_WARPCRYPTO = True
except ImportError:
    _HAS_WARPCRYPTO = False

_mtproto_client = None
_mtproto_loop = None
_mtproto_lock: asyncio.Lock | None = None
_mtproto_lock_loop = None
_media_pool: list = []
_media_pool_owner = None
_media_pool_dc: int | None = None
_media_pool_lock: asyncio.Lock | None = None
_media_pool_lock_loop = None

_telethon_client = None
_telethon_loop = None
_telethon_lock: asyncio.Lock | None = None
_telethon_lock_loop = None


def _get_mtproto_lock() -> asyncio.Lock:
    global _mtproto_lock, _mtproto_lock_loop
    loop = asyncio.get_running_loop()
    if _mtproto_lock is None or _mtproto_lock_loop is not loop:
        _mtproto_lock = asyncio.Lock()
        _mtproto_lock_loop = loop
    return _mtproto_lock


def _get_telethon_lock() -> asyncio.Lock:
    global _telethon_lock, _telethon_lock_loop
    loop = asyncio.get_running_loop()
    if _telethon_lock is None or _telethon_lock_loop is not loop:
        _telethon_lock = asyncio.Lock()
        _telethon_lock_loop = loop
    return _telethon_lock


def _session_dir() -> Path:
    d = Path(DIRECT_SESSION_DIR)
    d.mkdir(parents=True, exist_ok=True)
    return d


def _cleanup_session_files(base_name: str) -> None:
    sdir = _session_dir()
    for p in sdir.glob(f"{base_name}.session*"):
        try:
            p.unlink(missing_ok=True)
        except OSError:
            pass


def _configure_pyrogram_timeouts() -> None:
    try:
        from pyrogram.session.session import Session
        Session.WAIT_TIMEOUT = MTPROTO_WAIT_TIMEOUT
    except Exception:
        pass


_pyrogram_shadow_checked = False


def _warn_if_pyrogram_shadowed() -> None:
    """Detect stale kurigram pyrogram/utils/ package directory shadowing wzgram's pyrogram/utils.py."""
    global _pyrogram_shadow_checked
    if _pyrogram_shadow_checked:
        return
    _pyrogram_shadow_checked = True
    try:
        import pyrogram.utils as _pu

        mod_file = Path(getattr(_pu, "__file__", "") or "")
        if mod_file.name == "__init__.py":
            logger.error(
                "STALE KURIGRAM DETECTED: '%s' is shadowing wzgram's pyrogram/utils.py! "
                "This causes BufferedReader upload crashes and slow Telethon fallback. "
                "Run: pip uninstall -y kurigram tgcrypto wzgram && delete site-packages/pyrogram && "
                "pip install -r requirements.txt && restart runtime.",
                mod_file,
            )
    except Exception:
        pass


def _patch_pyrogram_initial_dc(app, target_dc: int = TELEGRAM_DC_ID) -> None:
    """Initialize empty MTProto session directly on target DC (avoids DC2->DC5 churn)."""
    orig_load_session = app.load_session

    async def custom_load_session():
        await app.storage.open()
        session_empty = any(
            [
                await app.storage.test_mode() is None,
                await app.storage.auth_key() is None,
                await app.storage.user_id() is None,
                await app.storage.is_bot() is None,
            ]
        )
        if session_empty:
            dc_ip = _DC_ADDRESSES.get(target_dc, "91.108.56.165")
            logger.info(f"Initializing fresh MTProto session directly on DC{target_dc} ({dc_ip})...")
            from pyrogram.session.auth import Auth

            await app.storage.api_id(app.api_id)
            await app.storage.dc_id(target_dc)
            await app.storage.server_address(dc_ip)
            await app.storage.port(443)
            await app.storage.date(0)
            await app.storage.test_mode(False)
            auth_key = await Auth(app, target_dc, dc_ip, 443, False).create()
            await app.storage.auth_key(auth_key)
            await app.storage.user_id(None)
            await app.storage.is_bot(None)
        else:
            # Close first so orig_load_session()'s own storage.open() does not double-lock .session.lock
            try:
                await app.storage.close()
            except Exception:
                pass
            await orig_load_session()

    app.load_session = custom_load_session


def _filter_client_kwargs(client_cls, kwargs: dict) -> dict:
    try:
        sig = inspect.signature(client_cls.__init__)
        if any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()):
            return kwargs
        return {k: v for k, v in kwargs.items() if k in sig.parameters}
    except Exception:
        return kwargs


async def _stop_media_pool() -> None:
    """Close all persistent pooled MTProto media sockets cleanly."""
    global _media_pool, _media_pool_owner, _media_pool_dc
    sessions = list(_media_pool)
    _media_pool.clear()
    _media_pool_owner = None
    _media_pool_dc = None
    if sessions:
        await asyncio.gather(*[s.stop() for s in sessions], return_exceptions=True)


async def _reset_mtproto_client(*, delete_session: bool = False) -> None:
    """Stop and clear Kurigram client + persistent media pool so next call reconnects cleanly."""
    global _mtproto_client, _mtproto_loop
    async with _get_mtproto_lock():
        await _stop_media_pool()
        if _mtproto_client is not None:
            try:
                await _mtproto_client.stop()
            except Exception:
                pass
            _mtproto_client = None
            _mtproto_loop = None
        if delete_session:
            _cleanup_session_files("butcher_mtproto")


async def _reset_telethon_client(*, delete_session: bool = False) -> None:
    """Stop and clear Telethon client on failure or shutdown."""
    global _telethon_client, _telethon_loop
    async with _get_telethon_lock():
        if _telethon_client is not None:
            try:
                await _telethon_client.disconnect()
            except Exception:
                pass
            _telethon_client = None
            _telethon_loop = None
        if delete_session:
            _cleanup_session_files("butcher_telethon")


async def get_mtproto_client():
    """Return active Kurigram MTProto bot client with persistent local session + DC5 init."""
    global _mtproto_client, _mtproto_loop
    if not (API_ID and API_HASH and BOT_TOKEN):
        raise RuntimeError("API_ID, API_HASH, or BOT_TOKEN missing for MTProto upload.")

    _configure_pyrogram_timeouts()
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

        _warn_if_pyrogram_shadowed()
        sdir = _session_dir()
        raw_kwargs = dict(
            name="butcher_mtproto",
            workdir=str(sdir),
            api_id=API_ID,
            api_hash=API_HASH,
            bot_token=BOT_TOKEN,
            in_memory=False,
            no_updates=True,
            workers=16,
            max_concurrent_transmissions=10,
            sleep_threshold=60,
            parse_mode=enums.ParseMode.HTML,
        )
        filtered = _filter_client_kwargs(Client, raw_kwargs)
        client = Client(**filtered)
        _patch_pyrogram_initial_dc(client, target_dc=TELEGRAM_DC_ID)
        try:
            await client.start()
        except Exception as e:
            logger.warning(f"Direct DC{TELEGRAM_DC_ID} Kurigram init failed ({e}); retrying standard init.")
            try:
                await client.stop()
            except Exception:
                pass
            _cleanup_session_files("butcher_mtproto")
            client = Client(**filtered)
            await client.start()

        _mtproto_client = client
        _mtproto_loop = loop
        crypto_lbl = "warpcrypto" if _HAS_WARPCRYPTO else "tgcrypto/fallback"
        logger.info(
            f"MTProto upload client started ({crypto_lbl}, WAIT_TIMEOUT={MTPROTO_WAIT_TIMEOUT}s, max_tx=10, pool={_MTPROTO_POOL_SIZE})."
        )
        return client


async def get_telethon_client():
    """Return active persistent Telethon client (lazy failover engine)."""
    global _telethon_client, _telethon_loop
    if not (API_ID and API_HASH and BOT_TOKEN):
        raise RuntimeError("API_ID, API_HASH, or BOT_TOKEN missing for Telethon upload.")

    loop = asyncio.get_running_loop()
    async with _get_telethon_lock():
        if _telethon_client is not None and _telethon_loop is loop:
            try:
                if _telethon_client.is_connected():
                    return _telethon_client
            except Exception:
                pass
            _telethon_client = None

        if _telethon_client is not None:
            try:
                await _telethon_client.disconnect()
            except Exception:
                pass
            _telethon_client = None

        from telethon import TelegramClient

        session_path = str(_session_dir() / "butcher_telethon")
        client = TelegramClient(
            session_path,
            int(API_ID),
            API_HASH,
            connection_retries=5,
            retry_delay=2,
            timeout=MTPROTO_WAIT_TIMEOUT,
        )
        await client.start(bot_token=BOT_TOKEN)
        _telethon_client = client
        _telethon_loop = loop
        logger.info("Telethon MTProto failover client started.")
        return client


async def close_mtproto_client() -> None:
    """Stop Kurigram & Telethon MTProto clients cleanly on shutdown."""
    await _reset_mtproto_client(delete_session=False)
    await _reset_telethon_client(delete_session=False)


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


def _thread_kwargs(message_thread_id: int | None) -> dict:
    """Return {'message_thread_id': int} when targeting a Telegram Forum Topic, else {}."""
    if message_thread_id is None:
        return {}
    try:
        tid = int(message_thread_id)
        return {"message_thread_id": tid} if tid > 0 else {}
    except (TypeError, ValueError):
        return {}


def _raw_reply_to_kwargs(raw, message_thread_id: int | None) -> dict:
    """Return raw MTProto reply_to kwarg for Forum Topics (supports newer Kurigram/Pyrogram layers)."""
    if message_thread_id is None:
        return {}
    try:
        tid = int(message_thread_id)
    except (TypeError, ValueError):
        return {}
    if tid <= 0:
        return {}
    cls = getattr(raw.types, "InputReplyToMessage", None)
    if cls is None:
        return {}
    try:
        params = inspect.signature(cls).parameters
        if "top_msg_id" in params:
            return {"reply_to": cls(reply_to_msg_id=tid, top_msg_id=tid)}
        return {"reply_to": cls(reply_to_msg_id=tid)}
    except Exception:
        return {}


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
    message_thread_id: int | None = None,
) -> None:
    """Upload <= 45 MiB video via standard Telegram Bot API with retries."""
    t_kw = _thread_kwargs(message_thread_id)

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
                **t_kw,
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
                **t_kw,
            )

    try:
        await _ptb_send_with_retry(_send_video_once)
    except PtbBadRequest as e:
        logger.warning(f"Bot API send_video BadRequest ({e}); falling back to document.")
        await _ptb_send_with_retry(_send_doc_once)


async def _await_with_stall_guard(
    coro,
    *,
    last_activity_fn,
    stall_timeout: float,
    max_total_timeout: float,
    cancel_event: asyncio.Event | None = None,
):
    """Run an upload coroutine while enforcing cancellation, total cap, and no-progress stall detection."""
    task = asyncio.create_task(coro)
    start_ts = time.monotonic()
    try:
        while not task.done():
            await asyncio.wait({task}, timeout=2.0)
            if task.done():
                break
            if cancel_event and cancel_event.is_set():
                raise asyncio.CancelledError("Upload cancelled by user")
            now = time.monotonic()
            if (now - start_ts) > max_total_timeout:
                raise TimeoutError(f"Upload exceeded total cap ({int(max_total_timeout)}s)")
            if (now - last_activity_fn()) > stall_timeout:
                raise TimeoutError(f"Upload stalled without progress for {int(stall_timeout)}s")
        return task.result()
    finally:
        if not task.done():
            task.cancel()
            try:
                await task
            except BaseException:
                pass


async def _upload_via_telethon(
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
    message_thread_id: int | None = None,
) -> None:
    """Telethon single-video failover uploader."""
    from telethon.errors import FloodWaitError
    from telethon.tl.types import DocumentAttributeVideo

    try:
        target_id = int(chat_id)
    except (ValueError, TypeError):
        target_id = chat_id

    file_size = file_path.stat().st_size if file_path.exists() else 0
    max_total = min(7200.0, max(300.0, (file_size / (50 * 1024)) + 120.0))
    thumb_arg = str(thumb_path) if (thumb_path and thumb_path.exists()) else None
    attrs = None
    if width > 0 or height > 0 or duration > 0:
        attrs = [
            DocumentAttributeVideo(
                duration=float(max(0, int(duration))),
                w=int(width or 0),
                h=int(height or 0),
                supports_streaming=True,
            )
        ]

    loop = asyncio.get_running_loop()
    for attempt in range(1, 3):
        if cancel_event and cancel_event.is_set():
            raise asyncio.CancelledError("Upload cancelled by user")

        client = await get_telethon_client()
        last_activity = [time.monotonic()]
        last_bytes = [0]

        def _tele_prog(cur: int, tot: int):
            if cur > last_bytes[0] or last_bytes[0] == 0:
                last_bytes[0] = cur
                last_activity[0] = time.monotonic()
            if progress_callback is not None:
                res = progress_callback(cur, tot)
                if asyncio.iscoroutine(res):
                    loop.create_task(res)

        try:
            await _await_with_stall_guard(
                client.send_file(
                    target_id,
                    str(file_path),
                    caption=caption[:1024],
                    parse_mode="html",
                    thumb=thumb_arg,
                    supports_streaming=True,
                    attributes=attrs,
                    progress_callback=_tele_prog,
                    reply_to=int(message_thread_id) if message_thread_id else None,
                ),
                last_activity_fn=lambda: last_activity[0],
                stall_timeout=max(_MTPROTO_STALL_TIMEOUT, 120.0),
                max_total_timeout=max_total,
                cancel_event=cancel_event,
            )
            return
        except FloodWaitError as fw:
            wait_s = int(getattr(fw, "seconds", 5) or 5) + 2
            logger.warning(f"Telethon FloodWait in send_file: sleeping {wait_s}s")
            await asyncio.sleep(wait_s)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if attempt >= 2:
                raise
            logger.warning(f"Telethon send_file retry {attempt}/2 after error: {e}")
            await _reset_telethon_client()
            await asyncio.sleep(2)


def _is_real_pyro_client(client) -> bool:
    try:
        from pyrogram import Client as PyroClient
        return isinstance(client, PyroClient) and callable(getattr(client, "get_session", None))
    except Exception:
        return False


def _get_media_pool_lock() -> asyncio.Lock:
    global _media_pool_lock, _media_pool_lock_loop
    loop = asyncio.get_running_loop()
    if _media_pool_lock is None or _media_pool_lock_loop is not loop:
        _media_pool_lock = asyncio.Lock()
        _media_pool_lock_loop = loop
    return _media_pool_lock


async def _acquire_media_sessions(
    client,
    dc_id: int,
    count: int,
    *,
    pool_offset: int = 0,
) -> tuple[list, bool]:
    """
    Return (sessions, stop_after).
    Reuses persistent warm DC media sockets for the active Kurigram singleton
    to eliminate per-video TCP/MTProto handshake latency; creates ephemeral sessions
    for standalone/test clients so callers clean them up in finally.
    """
    global _media_pool_owner, _media_pool_dc
    desired = max(2, int(count or 2))

    if not callable(getattr(client, "get_session", None)):
        return [], True

    if _mtproto_client is not None and client is _mtproto_client:
        async with _get_media_pool_lock():
            if _media_pool_owner is not client or _media_pool_dc != dc_id:
                await _stop_media_pool()
                _media_pool_owner = client
                _media_pool_dc = dc_id
            alive = [s for s in _media_pool if getattr(s, "is_connected", True) is not False]
            _media_pool[:] = alive
            target_total = min(_MTPROTO_POOL_SIZE, max(desired, len(alive)))
            missing = max(0, target_total - len(alive))
            if missing > 0:
                created = await asyncio.gather(
                    *[client.get_session(dc_id, is_media=True, temporary=True) for _ in range(missing)],
                    return_exceptions=True,
                )
                for s in created:
                    if not isinstance(s, BaseException) and s is not None:
                        _media_pool.append(s)
            if _media_pool:
                take_n = min(desired, len(_media_pool))
                selected = [_media_pool[(pool_offset + i) % len(_media_pool)] for i in range(take_n)]
                return selected, False

    raw_sessions = await asyncio.gather(
        *[client.get_session(dc_id, is_media=True, temporary=True) for _ in range(desired)],
        return_exceptions=True,
    )
    return [s for s in raw_sessions if not isinstance(s, BaseException) and s is not None], True


async def _resolve_target_peer(client, target_id: int | str):
    """Resolve user/group/channel peer, warming up channel access_hash if uncached."""
    try:
        return await client.resolve_peer(target_id)
    except Exception:
        try:
            await client.get_chat(target_id)
        except Exception:
            pass
        return await client.resolve_peer(target_id)


async def _fast_save_file_kurigram(
    client,
    file_path: Path,
    *,
    conn_count: int = _MTPROTO_POOL_SIZE,
    pool_offset: int = 0,
    progress=None,
    cancel_event: asyncio.Event | None = None,
):
    """
    Multi-socket parallel file uploader using persistent Kurigram media sessions.
    Uses SaveBigFilePart (>10 MiB) or SaveFilePart+MD5 (4..10 MiB) over 2..8 DC sockets.
    """
    from pyrogram import raw

    file_size = file_path.stat().st_size if file_path.exists() else 0
    if file_size <= 0:
        raise FileNotFoundError(f"Empty or missing file: {file_path}")

    if _HAS_WARPCRYPTO or file_size < _FAST_UPLOAD_MIN_BYTES or not _is_real_pyro_client(client):
        return await client.save_file(str(file_path), progress=progress)

    is_big = file_size > 10 * 1024 * 1024
    part_size = 512 * 1024
    total_parts = int(math.ceil(file_size / part_size))
    workers_n = min(max(2, conn_count), max(2, total_parts // 3))
    dc_id = await client.storage.dc_id()
    file_id = client.rnd_id()

    sessions, stop_after = await _acquire_media_sessions(
        client, dc_id, workers_n, pool_offset=pool_offset
    )
    if not sessions:
        return await client.save_file(str(file_path), progress=progress)

    queue: asyncio.Queue = asyncio.Queue(maxsize=max(workers_n * 2, len(sessions) * 2))
    uploaded_bytes = [0]
    abort_err: list[BaseException] = []
    md5_sum = None if is_big else md5()

    async def _worker(sess) -> None:
        while True:
            item = await queue.get()
            try:
                if item is None:
                    break
                if abort_err or (cancel_event and cancel_event.is_set()):
                    continue
                part_idx, chunk_bytes = item
                if is_big:
                    rpc = raw.functions.upload.SaveBigFilePart(
                        file_id=file_id,
                        file_part=part_idx,
                        file_total_parts=total_parts,
                        bytes=chunk_bytes,
                    )
                else:
                    rpc = raw.functions.upload.SaveFilePart(
                        file_id=file_id,
                        file_part=part_idx,
                        bytes=chunk_bytes,
                    )
                for attempt_i in range(2):
                    try:
                        await sess.invoke(rpc)
                        break
                    except Exception:
                        if attempt_i >= 1 or (cancel_event and cancel_event.is_set()):
                            raise
                        await asyncio.sleep(0.4)
                uploaded_bytes[0] += len(chunk_bytes)
                if progress is not None:
                    res = progress(min(uploaded_bytes[0], file_size), file_size)
                    if asyncio.iscoroutine(res):
                        await res
            except BaseException as exc:
                if not abort_err:
                    abort_err.append(exc)
            finally:
                queue.task_done()

    worker_count = max(workers_n, len(sessions))
    workers = [asyncio.create_task(_worker(sessions[i % len(sessions)])) for i in range(worker_count)]
    try:
        with open(file_path, "rb") as fp:
            part_idx = 0
            while True:
                if abort_err or (cancel_event and cancel_event.is_set()):
                    break
                chunk = await asyncio.to_thread(fp.read, part_size)
                if not chunk:
                    break
                if md5_sum is not None:
                    md5_sum.update(chunk)
                await queue.put((part_idx, chunk))
                part_idx += 1

        for _ in workers:
            await queue.put(None)
        await queue.join()
        await asyncio.gather(*workers, return_exceptions=True)

        if cancel_event and cancel_event.is_set():
            raise asyncio.CancelledError("Upload cancelled by user")
        if abort_err:
            if not stop_after:
                async with _get_media_pool_lock():
                    await _stop_media_pool()
            raise abort_err[0]

        if is_big:
            return raw.types.InputFileBig(id=file_id, parts=total_parts, name=file_path.name)
        return raw.types.InputFile(
            id=file_id,
            parts=total_parts,
            name=file_path.name,
            md5_checksum=md5_sum.hexdigest(),
        )
    finally:
        for w in workers:
            if not w.done():
                w.cancel()
        await asyncio.gather(*workers, return_exceptions=True)
        if stop_after:
            await asyncio.gather(*[s.stop() for s in sessions], return_exceptions=True)


async def _send_video_fast_kurigram(
    client,
    target_id: int | str,
    file_path: Path,
    *,
    caption: str,
    duration: int,
    width: int,
    height: int,
    thumb_arg: str | None,
    progress_hook,
    cancel_event: asyncio.Event | None,
    message_thread_id: int | None = None,
) -> None:
    """Upload single video using multi-socket _fast_save_file_kurigram + raw SendMedia."""
    from pyrogram import enums, raw, utils
    from pyrogram.errors import FilePartMissing

    peer = await _resolve_target_peer(client, target_id)
    thumb_ref = await client.save_file(thumb_arg) if thumb_arg else None
    file_ref = await _fast_save_file_kurigram(
        client,
        file_path,
        conn_count=_MTPROTO_POOL_SIZE,
        progress=progress_hook,
        cancel_event=cancel_event,
    )
    media = raw.types.InputMediaUploadedDocument(
        mime_type=client.guess_mime_type(str(file_path)) or "video/mp4",
        file=file_ref,
        thumb=thumb_ref,
        attributes=[
            raw.types.DocumentAttributeVideo(
                supports_streaming=True,
                duration=duration,
                w=width,
                h=height,
            ),
            raw.types.DocumentAttributeFilename(file_name=file_path.name),
        ],
    )
    cap_kwargs = await utils.parse_text_entities(client, caption[:1024], enums.ParseMode.HTML, None)
    reply_kw = _raw_reply_to_kwargs(raw, message_thread_id)
    while True:
        try:
            rpc = raw.functions.messages.SendMedia(
                peer=peer,
                media=media,
                random_id=client.rnd_id(),
                **reply_kw,
                **cap_kwargs,
            )
            await client.invoke(rpc)
            return
        except FilePartMissing as e:
            if e.file_part is None:
                raise
            await client.save_file(str(file_path), file_id=file_ref.id, file_part=e.file_part)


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
    message_thread_id: int | None = None,
) -> None:
    """Upload video via Kurigram MTProto (multi-socket w/ stall guard) then Telethon failover."""
    from pyrogram import enums
    from pyrogram.errors import BadRequest, FloodWait

    try:
        target_id = int(chat_id)
    except (ValueError, TypeError):
        target_id = chat_id

    loop = asyncio.get_running_loop()
    thumb_arg = str(thumb_path) if (thumb_path and thumb_path.exists()) else None
    file_size = file_path.stat().st_size if file_path.exists() else 0
    max_total = min(7200.0, max(300.0, (file_size / (50 * 1024)) + 120.0))

    kurigram_err: Exception | None = None
    flood_retries = 0
    attempt = 1

    while attempt <= 2:
        if cancel_event and cancel_event.is_set():
            raise asyncio.CancelledError("Upload cancelled by user")

        client = await get_mtproto_client()
        last_activity = [time.monotonic()]
        last_bytes = [0]

        def _progress_hook(current: int, total: int):
            if cancel_event and cancel_event.is_set():
                try:
                    client.stop_transmission()
                except Exception:
                    pass
                return
            if current > last_bytes[0] or last_bytes[0] == 0:
                last_bytes[0] = current
                last_activity[0] = time.monotonic()
            if progress_callback is not None:
                res = progress_callback(current, total)
                if asyncio.iscoroutine(res):
                    try:
                        cur_loop = asyncio.get_running_loop()
                    except RuntimeError:
                        cur_loop = None
                    if cur_loop is loop:
                        loop.create_task(res)
                    else:
                        asyncio.run_coroutine_threadsafe(res, loop)

        try:
            if _is_real_pyro_client(client) and file_size >= _FAST_UPLOAD_MIN_BYTES:
                upload_coro = _send_video_fast_kurigram(
                    client,
                    target_id,
                    file_path,
                    caption=caption,
                    duration=duration,
                    width=width,
                    height=height,
                    thumb_arg=thumb_arg,
                    progress_hook=_progress_hook,
                    cancel_event=cancel_event,
                    message_thread_id=message_thread_id,
                )
            else:
                upload_coro = client.send_video(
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
                    **_thread_kwargs(message_thread_id),
                )
            await _await_with_stall_guard(
                upload_coro,
                last_activity_fn=lambda: last_activity[0],
                stall_timeout=_MTPROTO_STALL_TIMEOUT,
                max_total_timeout=max_total,
                cancel_event=cancel_event,
            )
            return
        except FloodWait as fw:
            flood_retries += 1
            if flood_retries > 2:
                kurigram_err = fw
                break
            wait_s = int(getattr(fw, "value", 5) or 5) + 2
            logger.warning(f"MTProto FloodWait in send_video: sleeping {wait_s}s")
            await asyncio.sleep(wait_s)
        except BadRequest as br:
            logger.warning(f"MTProto send_video BadRequest ({br}); falling back to send_document.")
            last_activity[0] = time.monotonic()
            try:
                await _await_with_stall_guard(
                    client.send_document(
                        chat_id=target_id,
                        document=str(file_path),
                        caption=caption[:1024],
                        parse_mode=enums.ParseMode.HTML,
                        thumb=thumb_arg,
                        progress=_progress_hook,
                    ),
                    last_activity_fn=lambda: last_activity[0],
                    stall_timeout=_MTPROTO_STALL_TIMEOUT,
                    max_total_timeout=max_total,
                    cancel_event=cancel_event,
                )
                return
            except Exception as doc_err:
                kurigram_err = doc_err
                break
        except asyncio.CancelledError:
            raise
        except Exception as e:
            kurigram_err = e
            logger.warning(f"Kurigram send_video attempt {attempt}/2 failed ({e}); resetting session...")
            await _reset_mtproto_client()
            attempt += 1
            if attempt <= 2:
                await asyncio.sleep(2)

    logger.warning(f"Kurigram MTProto upload failed ({kurigram_err}); failing over to Telethon.")
    await _upload_via_telethon(
        chat_id,
        file_path,
        caption=caption,
        duration=duration,
        width=width,
        height=height,
        thumb_path=thumb_path,
        progress_callback=progress_callback,
        cancel_event=cancel_event,
        message_thread_id=message_thread_id,
    )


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
    message_thread_id: int | None = None,
) -> str:
    """
    Upload single video: Bot API for <= 45 MiB, falling back to Kurigram MTProto
    for larger files OR when Bot API HTTP encounters transient network drops.
    """
    if not file_path.exists() or file_path.stat().st_size <= 0:
        raise FileNotFoundError(f"Empty or missing file: {file_path}")

    from flood_guard import acquire_upload_slot

    async with acquire_upload_slot(chat_id, cancel_event=cancel_event, pacing=1.5):
        return await _upload_video_hybrid_unlocked(
            bot,
            chat_id,
            file_path,
            caption=caption,
            duration=duration,
            width=width,
            height=height,
            thumb_path=thumb_path,
            progress_callback=progress_callback,
            cancel_event=cancel_event,
            message_thread_id=message_thread_id,
        )


async def _upload_video_hybrid_unlocked(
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
    message_thread_id: int | None = None,
) -> str:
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
                message_thread_id=message_thread_id,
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
        message_thread_id=message_thread_id,
    )
    return "mtproto"


async def _upload_group_via_bot_api(
    bot: Bot,
    chat_id: int | str,
    items: list[dict],
    caption: str,
    message_thread_id: int | None = None,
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
                **_thread_kwargs(message_thread_id),
            )

    await _ptb_send_with_retry(_send_group_once)


async def _upload_group_via_telethon(
    chat_id: int | str,
    items: list[dict],
    caption: str,
    *,
    progress_callback=None,
    cancel_event: asyncio.Event | None = None,
    message_thread_id: int | None = None,
) -> None:
    """Telethon failover album uploader (preserves per-video thumbnails + byte progress callbacks)."""
    from telethon import TelegramClient
    from telethon.errors import FloodWaitError
    from telethon.tl.types import (
        DocumentAttributeFilename,
        DocumentAttributeVideo,
        InputMediaUploadedDocument,
    )

    try:
        target_id = int(chat_id)
    except (ValueError, TypeError):
        target_id = chat_id

    files = [str(it["path"]) for it in items]
    has_thumbs = any(it.get("thumb") and Path(it["thumb"]).exists() for it in items)
    captions = [caption[:1024]] + [""] * max(0, len(files) - 1)
    total_bytes = sum(Path(it["path"]).stat().st_size for it in items if Path(it["path"]).exists())
    max_total = min(7200.0, max(300.0, (total_bytes / (50 * 1024)) + 120.0))
    loop = asyncio.get_running_loop()

    for attempt in range(1, 3):
        if cancel_event and cancel_event.is_set():
            raise asyncio.CancelledError("Upload cancelled by user")

        client = await get_telethon_client()
        last_activity = [time.monotonic()]
        last_progress = [0.0]

        def _emit_tele_prog(cur_bytes: float, tot_bytes: float):
            if cur_bytes > last_progress[0] or last_progress[0] == 0.0:
                last_progress[0] = cur_bytes
                last_activity[0] = time.monotonic()
            if progress_callback is not None:
                res = progress_callback(int(cur_bytes), int(tot_bytes))
                if asyncio.iscoroutine(res):
                    loop.create_task(res)

        def _tele_group_prog(cur, tot):
            cur_f = float(cur or 0.0)
            tot_f = float(tot or 1.0)
            # Telethon _send_album emits (sent_count + s/t, len(files)) instead of raw bytes
            if total_bytes > len(files) and tot_f <= len(files) + 0.1:
                byte_cur = min(1.0, cur_f / max(1.0, tot_f)) * total_bytes
                byte_tot = float(total_bytes)
            else:
                byte_cur, byte_tot = cur_f, tot_f
            _emit_tele_prog(byte_cur, byte_tot)

        async def _send_tele_album():
            if has_thumbs and isinstance(client, TelegramClient):
                media_docs = []
                uploaded_acc = 0
                for it in items:
                    if cancel_event and cancel_event.is_set():
                        raise asyncio.CancelledError("Upload cancelled by user")
                    p = Path(it["path"])
                    fsize = p.stat().st_size if p.exists() else 0
                    up_file = await client.upload_file(
                        str(p),
                        progress_callback=lambda c, t, off=uploaded_acc: _emit_tele_prog(
                            off + float(c or 0), float(total_bytes or t or 1)
                        ),
                    )
                    uploaded_acc += fsize
                    tp = it.get("thumb")
                    up_thumb = (
                        await client.upload_file(str(tp))
                        if (tp and Path(tp).exists())
                        else None
                    )
                    media_docs.append(
                        InputMediaUploadedDocument(
                            file=up_file,
                            thumb=up_thumb,
                            mime_type="video/mp4",
                            attributes=[
                                DocumentAttributeVideo(
                                    duration=float(max(0, int(it.get("duration") or 0))),
                                    w=int(it.get("width") or 0),
                                    h=int(it.get("height") or 0),
                                    supports_streaming=True,
                                ),
                                DocumentAttributeFilename(file_name=p.name),
                            ],
                        )
                    )
                return await client.send_file(
                    target_id,
                    media_docs,
                    caption=captions,
                    parse_mode="html",
                    supports_streaming=True,
                    reply_to=int(message_thread_id) if message_thread_id else None,
                )

            return await client.send_file(
                target_id,
                files,
                caption=captions,
                parse_mode="html",
                supports_streaming=True,
                progress_callback=_tele_group_prog,
                reply_to=int(message_thread_id) if message_thread_id else None,
            )

        try:
            await _await_with_stall_guard(
                _send_tele_album(),
                last_activity_fn=lambda: last_activity[0],
                stall_timeout=max(_MTPROTO_STALL_TIMEOUT, 120.0),
                max_total_timeout=max_total,
                cancel_event=cancel_event,
            )
            return
        except FloodWaitError as fw:
            wait_s = int(getattr(fw, "seconds", 5) or 5) + 2
            logger.warning(f"Telethon FloodWait in send_file album: sleeping {wait_s}s")
            await asyncio.sleep(wait_s)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if attempt >= 2:
                raise
            logger.warning(f"Telethon album retry {attempt}/2 after error: {e}")
            await _reset_telethon_client()
            await asyncio.sleep(2)


async def _upload_group_parallel_kurigram(
    client,
    target_id: int | str,
    items: list[dict],
    caption: str,
    *,
    progress_callback=None,
    cancel_event: asyncio.Event | None = None,
    last_activity: list[float] | None = None,
    message_thread_id: int | None = None,
) -> None:
    """Upload 2..10 album videos concurrently via multi-socket save_file + SendMultiMedia."""
    from pyrogram import enums, raw, utils
    from pyrogram.errors import FilePartMissing

    peer = await _resolve_target_peer(client, target_id)
    n_items = len(items)
    total_bytes = sum(Path(it["path"]).stat().st_size for it in items if Path(it["path"]).exists())
    item_prog = [0] * n_items
    concurrent_vids = min(4, n_items)
    conn_per_vid = max(2, _MTPROTO_POOL_SIZE // max(1, concurrent_vids))
    sem = asyncio.Semaphore(concurrent_vids)

    async def _prep_and_upload_item(idx: int, it: dict):
        p = Path(it["path"])
        tp = it.get("thumb")
        thumb_arg = str(tp) if (tp and Path(tp).exists()) else None

        async def _item_prog(cur: int, tot: int):
            item_prog[idx] = int(cur or 0)
            if last_activity is not None:
                last_activity[0] = time.monotonic()
            if progress_callback is not None and total_bytes > 0:
                res = progress_callback(min(sum(item_prog), total_bytes), total_bytes)
                if asyncio.iscoroutine(res):
                    await res

        async with sem:
            if cancel_event and cancel_event.is_set():
                raise asyncio.CancelledError("Upload cancelled by user")
            thumb_ref = await client.save_file(thumb_arg) if thumb_arg else None
            file_ref = await _fast_save_file_kurigram(
                client,
                p,
                conn_count=conn_per_vid,
                pool_offset=idx * conn_per_vid,
                progress=_item_prog,
                cancel_event=cancel_event,
            )
            item_size = p.stat().st_size if p.exists() else 0
            if item_size > 0 and item_prog[idx] < item_size:
                await _item_prog(item_size, item_size)
            input_doc = raw.types.InputMediaUploadedDocument(
                mime_type=client.guess_mime_type(str(p)) or "video/mp4",
                file=file_ref,
                thumb=thumb_ref,
                attributes=[
                    raw.types.DocumentAttributeVideo(
                        supports_streaming=True,
                        duration=int(it.get("duration") or 0),
                        w=int(it.get("width") or 0),
                        h=int(it.get("height") or 0),
                    ),
                    raw.types.DocumentAttributeFilename(file_name=p.name),
                ],
            )
            while True:
                try:
                    uploaded_media = await client.invoke(
                        raw.functions.messages.UploadMedia(peer=peer, media=input_doc)
                    )
                    break
                except FilePartMissing as e:
                    if e.file_part is None:
                        raise
                    await client.save_file(str(p), file_id=file_ref.id, file_part=e.file_part)

            media_doc = raw.types.InputMediaDocument(
                id=raw.types.InputDocument(
                    id=uploaded_media.document.id,
                    access_hash=uploaded_media.document.access_hash,
                    file_reference=uploaded_media.document.file_reference,
                )
            )
            cap_str = caption[:1024] if idx == 0 else ""
            cap_mode = enums.ParseMode.HTML if idx == 0 else None
            cap_kwargs = await utils.parse_text_entities(client, cap_str, cap_mode, None)
            return raw.types.InputSingleMedia(
                media=media_doc,
                random_id=client.rnd_id(),
                **cap_kwargs,
            )

    multi_media = list(
        await asyncio.gather(*[_prep_and_upload_item(idx, it) for idx, it in enumerate(items)])
    )
    reply_kw = _raw_reply_to_kwargs(raw, message_thread_id)
    await client.invoke(
        raw.functions.messages.SendMultiMedia(peer=peer, multi_media=multi_media, **reply_kw),
        sleep_threshold=60,
    )


async def _upload_group_via_mtproto(
    chat_id: int | str,
    items: list[dict],
    caption: str,
    progress_callback=None,
    cancel_event: asyncio.Event | None = None,
    message_thread_id: int | None = None,
) -> None:
    """Send 2..10 videos as one Telegram album via parallel Kurigram MTProto (w/ Telethon failover)."""
    from pyrogram import enums
    from pyrogram.errors import FloodWait
    from pyrogram.types import InputMediaVideo as PyroInputMediaVideo

    try:
        target_id = int(chat_id)
    except (ValueError, TypeError):
        target_id = chat_id

    total_bytes = sum(Path(it["path"]).stat().st_size for it in items if Path(it["path"]).exists())
    group_total_cap = min(3600.0, max(180.0, (total_bytes / (60 * 1024)) + 90.0))

    kurigram_err: Exception | None = None
    flood_retries = 0
    attempt = 1

    while attempt <= 2:
        if cancel_event and cancel_event.is_set():
            raise asyncio.CancelledError("Upload cancelled by user")

        client = await get_mtproto_client()
        last_activity = [time.monotonic()]
        try:
            if _is_real_pyro_client(client):
                await _await_with_stall_guard(
                    _upload_group_parallel_kurigram(
                        client,
                        target_id,
                        items,
                        caption,
                        progress_callback=progress_callback,
                        cancel_event=cancel_event,
                        last_activity=last_activity,
                        message_thread_id=message_thread_id,
                    ),
                    last_activity_fn=lambda: last_activity[0],
                    stall_timeout=_MTPROTO_STALL_TIMEOUT,
                    max_total_timeout=group_total_cap,
                    cancel_event=cancel_event,
                )
            else:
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
                await _await_with_stall_guard(
                    client.send_media_group(
                        chat_id=target_id,
                        media=media,
                        **_thread_kwargs(message_thread_id),
                    ),
                    last_activity_fn=lambda: last_activity[0],
                    stall_timeout=group_total_cap,
                    max_total_timeout=group_total_cap,
                    cancel_event=cancel_event,
                )
            return
        except FloodWait as fw:
            flood_retries += 1
            if flood_retries > 2:
                kurigram_err = fw
                break
            wait_s = int(getattr(fw, "value", 5) or 5) + 2
            from flood_guard import note_flood_wait
            note_flood_wait(chat_id, wait_s)
            logger.warning(f"MTProto FloodWait in send_media_group: sleeping {wait_s}s")
            await asyncio.sleep(wait_s)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            kurigram_err = e
            logger.warning(f"Kurigram send_media_group attempt {attempt}/2 failed ({e}); resetting session...")
            await _reset_mtproto_client()
            attempt += 1
            if attempt <= 2:
                await asyncio.sleep(2)

    logger.warning(f"Kurigram album upload failed ({kurigram_err}); failing over to Telethon album.")
    await _upload_group_via_telethon(
        chat_id,
        items,
        caption,
        progress_callback=progress_callback,
        cancel_event=cancel_event,
        message_thread_id=message_thread_id,
    )


async def upload_video_group_hybrid(
    bot: Bot | None,
    chat_id: int | str,
    items: list[dict],
    *,
    caption: str,
    progress_callback=None,
    cancel_event: asyncio.Event | None = None,
    message_thread_id: int | None = None,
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
            message_thread_id=message_thread_id,
        )

    chunk = items[:_MAX_ALBUM_SIZE]
    total_bytes = sum(Path(it["path"]).stat().st_size for it in chunk if Path(it["path"]).exists())

    from flood_guard import acquire_upload_slot

    async with acquire_upload_slot(chat_id, cancel_event=cancel_event, pacing=1.5):
        if bot is not None and total_bytes <= _BOT_API_SAFE_BYTES:
            try:
                await _upload_group_via_bot_api(bot, chat_id, chunk, caption, message_thread_id=message_thread_id)
                return "bot_api_group"
            except (TelegramError, *_TRANSIENT_BOT_ERRORS) as e:
                logger.warning(f"Bot API album upload failed ({type(e).__name__}: {e}); switching to MTProto album.")

        try:
            await _upload_group_via_mtproto(
                chat_id,
                chunk,
                caption,
                progress_callback=progress_callback,
                cancel_event=cancel_event,
                message_thread_id=message_thread_id,
            )
            return "mtproto_group"
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning(f"Album send_media_group failed ({e}); falling back to individual uploads.")
            for idx, it in enumerate(chunk):
                if cancel_event and cancel_event.is_set():
                    raise asyncio.CancelledError("Upload cancelled by user")
                await _upload_video_hybrid_unlocked(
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
                    message_thread_id=message_thread_id,
                )
            return "fallback_individual"
