# transfer_coordinator.py
# ---------------------------------------------------------------
# Global FIFO coordination lock between Manual Mode-2 scrapes
# and Background Direct-Mode Polling so both never collide on the
# shared MTProto session, aria2c daemon, or Telegram FloodWait limits.
# ---------------------------------------------------------------

import asyncio
from contextlib import asynccontextmanager
import logging
import time

logger = logging.getLogger(__name__)

_direct_lock: asyncio.Lock | None = None
_direct_lock_loop = None

_active_direct_job: dict | None = None
_poll_cancel_events: set[asyncio.Event] = set()
_poll_target_by_event: dict[asyncio.Event, str] = {}


def _get_direct_lock() -> asyncio.Lock:
    global _direct_lock, _direct_lock_loop
    loop = asyncio.get_running_loop()
    if _direct_lock is None or _direct_lock_loop is not loop:
        _direct_lock = asyncio.Lock()
        _direct_lock_loop = loop
    return _direct_lock


def is_direct_busy() -> bool:
    """Return True if either a manual or polling direct job currently holds the transfer lock."""
    return _active_direct_job is not None


def get_active_direct_info() -> dict | None:
    """Return snapshot of the active direct transfer job, or None."""
    return dict(_active_direct_job) if _active_direct_job else None


def register_poll_cancel(cancel_event: asyncio.Event, target_chat_id: int | str) -> None:
    _poll_cancel_events.add(cancel_event)
    _poll_target_by_event[cancel_event] = str(target_chat_id)


def unregister_poll_cancel(cancel_event: asyncio.Event) -> None:
    _poll_cancel_events.discard(cancel_event)
    _poll_target_by_event.pop(cancel_event, None)


def request_stop_polling_jobs(chat_id: int | str | None = None, *, is_admin_caller: bool = False) -> bool:
    """Signal active direct-mode polling jobs to stop (matching chat_id or all when admin)."""
    cancelled_any = False
    cid_str = str(chat_id) if chat_id is not None else None
    for ev in list(_poll_cancel_events):
        ev_target = _poll_target_by_event.get(ev, "")
        if cid_str is None or is_admin_caller or ev_target == cid_str:
            if not ev.is_set():
                ev.set()
            cancelled_any = True
    return cancelled_any


@asynccontextmanager
async def acquire_direct_slot(
    *,
    kind: str,
    chat_id: int | str,
    label: str = "",
    cancel_event: asyncio.Event | None = None,
):
    """Acquire exclusive FIFO transfer slot with instant cancellation while queued."""
    global _active_direct_job
    lock = _get_direct_lock()
    if cancel_event is not None and cancel_event.is_set():
        raise asyncio.CancelledError("Cancelled before acquiring transfer slot")

    acquired = False
    try:
        if cancel_event is None:
            await lock.acquire()
            acquired = True
        else:
            acq_task = asyncio.create_task(lock.acquire())
            stop_task = asyncio.create_task(cancel_event.wait())
            try:
                await asyncio.wait({acq_task, stop_task}, return_when=asyncio.FIRST_COMPLETED)
                if acq_task.done() and not acq_task.cancelled() and acq_task.exception() is None:
                    acquired = True
                if cancel_event.is_set():
                    raise asyncio.CancelledError("Cancelled while waiting in transfer queue")
                if not acquired:
                    await acq_task
                    acquired = True
            finally:
                if not stop_task.done():
                    stop_task.cancel()
                if not acq_task.done():
                    acq_task.cancel()
                    try:
                        await acq_task
                        acquired = True
                    except BaseException:
                        pass

        _active_direct_job = {
            "kind": kind,
            "chat_id": str(chat_id),
            "label": label,
            "started_at": time.monotonic(),
        }
        yield
    finally:
        if _active_direct_job and _active_direct_job.get("kind") == kind and _active_direct_job.get("chat_id") == str(chat_id):
            _active_direct_job = None
        if acquired and lock.locked():
            lock.release()


@asynccontextmanager
async def acquire_manual_direct_slot(
    chat_id: int | str,
    *,
    label: str = "",
    is_cancelled_fn=None,
):
    """Acquire FIFO transfer slot for manual scrapes with /stop cancellation while queued."""
    cancel_ev = asyncio.Event()

    async def _watch():
        while not cancel_ev.is_set():
            if is_cancelled_fn and is_cancelled_fn():
                cancel_ev.set()
                return
            await asyncio.sleep(0.3)

    watcher = asyncio.create_task(_watch()) if is_cancelled_fn else None
    try:
        async with acquire_direct_slot(
            kind="manual", chat_id=chat_id, label=label, cancel_event=cancel_ev
        ):
            if watcher is not None and not watcher.done():
                watcher.cancel()
            yield
    finally:
        if watcher is not None:
            if not watcher.done():
                watcher.cancel()
            try:
                await watcher
            except BaseException:
                pass
