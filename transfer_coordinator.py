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

_polling_pending: int = 0
_polling_idle_event: asyncio.Event | None = None
_polling_idle_loop = None

_poll_runtime: dict | None = None
_manual_jobs: dict[str, dict] = {}
_last_manual_by_chat: dict[str, dict] = {}
_last_manual_global: dict | None = None
_manual_skip_chats: set[str] = set()
_polling_skip_chats: set[str] = set()


def _get_direct_lock() -> asyncio.Lock:
    global _direct_lock, _direct_lock_loop
    loop = asyncio.get_running_loop()
    if _direct_lock is None or _direct_lock_loop is not loop:
        _direct_lock = asyncio.Lock()
        _direct_lock_loop = loop
    return _direct_lock


def _get_polling_idle_event() -> asyncio.Event:
    global _polling_idle_event, _polling_idle_loop
    loop = asyncio.get_running_loop()
    if _polling_idle_event is None or _polling_idle_loop is not loop:
        _polling_idle_event = asyncio.Event()
        _polling_idle_loop = loop
        if _polling_pending <= 0:
            _polling_idle_event.set()
    return _polling_idle_event


def is_polling_pending() -> bool:
    """Return True while background polling is queued or holding the transfer slot."""
    return _polling_pending > 0


async def wait_for_polling_idle(is_cancelled_fn=None) -> bool:
    """Wait until queued/active polling transfers finish; return False if cancelled."""
    while is_polling_pending():
        if is_cancelled_fn and is_cancelled_fn():
            return False
        ev = _get_polling_idle_event()
        if not is_polling_pending():
            break
        try:
            await asyncio.wait_for(ev.wait(), timeout=0.4)
        except asyncio.TimeoutError:
            pass
    return not (is_cancelled_fn and is_cancelled_fn())


def is_direct_busy() -> bool:
    """Return True if either a manual or polling direct job currently holds the transfer lock."""
    return _active_direct_job is not None


def get_active_direct_info() -> dict | None:
    """Return snapshot of the active direct transfer job, or None."""
    return dict(_active_direct_job) if _active_direct_job else None


def update_active_direct_info(**fields) -> None:
    """Update live telemetry fields on the active direct transfer job."""
    if _active_direct_job is not None:
        _active_direct_job.update(fields)


def start_poll_runtime(stage: str = "Checking posts", *, target_chat_id: int | str = "") -> None:
    global _poll_runtime
    _poll_runtime = {
        "stage": str(stage),
        "target_chat_id": str(target_chat_id),
        "started_mono": time.monotonic(),
        "total_posts": 0,
        "current_post": 0,
        "post_title": "",
    }


def update_poll_runtime(**fields) -> None:
    if _poll_runtime is not None:
        _poll_runtime.update(fields)


def finish_poll_runtime() -> None:
    global _poll_runtime
    _poll_runtime = None


def get_poll_runtime() -> dict | None:
    return dict(_poll_runtime) if _poll_runtime else None


def start_manual_status(
    chat_id: int | str,
    *,
    source: str,
    filter_label: str = "",
    mode: str = "poster",
    total_posts: int = 0,
    stage: str = "Starting",
) -> None:
    now_mono = time.monotonic()
    _manual_jobs[str(chat_id)] = {
        "chat_id": str(chat_id),
        "source": str(source or "Scrape"),
        "filter_label": str(filter_label or ""),
        "mode": str(mode or "poster"),
        "stage": str(stage),
        "total_posts": int(total_posts or 0),
        "current_post": 0,
        "post_title": "",
        "done_ok": 0,
        "skipped": 0,
        "videos_uploaded": 0,
        "yielded": False,
        "started_mono": now_mono,
        "updated_mono": now_mono,
    }


def update_manual_status(chat_id: int | str, **fields) -> None:
    job = _manual_jobs.get(str(chat_id))
    if job is not None:
        job.update(fields)
        job["updated_mono"] = time.monotonic()


def make_direct_stage_callback(chat_id: int | str, *, kind: str):
    """Build a shared stage callback updating live transfer info and job status."""
    def _on_stage(stage: str, post_title: str, cur_post: int, total_posts: int) -> None:
        update_active_direct_info(
            stage=stage,
            post_title=post_title,
            current_post=cur_post,
            total_posts=total_posts,
        )
        if kind == "polling":
            update_poll_runtime(
                stage=stage,
                post_title=post_title,
                current_post=cur_post,
                total_posts=total_posts,
            )
        else:
            update_manual_status(
                chat_id,
                stage=stage,
                post_title=post_title,
                current_post=cur_post,
                total_posts=total_posts,
                yielded=False,
            )

    return _on_stage


def finish_manual_status(
    chat_id: int | str,
    *,
    outcome: str = "done",
    done_ok: int | None = None,
    skipped: int | None = None,
    videos_uploaded: int | None = None,
    total_posts: int | None = None,
    error: str = "",
) -> None:
    global _last_manual_global
    ckey = str(chat_id)
    job = _manual_jobs.pop(ckey, None)
    if job is None:
        return
    now_mono = time.monotonic()
    if done_ok is not None:
        job["done_ok"] = int(done_ok)
    if skipped is not None:
        job["skipped"] = int(skipped)
    if videos_uploaded is not None:
        job["videos_uploaded"] = int(videos_uploaded)
    if total_posts is not None:
        job["total_posts"] = int(total_posts)
    snap = dict(job)
    snap["outcome"] = str(outcome)
    snap["error"] = str(error or "")
    snap["duration_s"] = max(0.0, now_mono - float(job.get("started_mono") or now_mono))
    snap["finished_at"] = time.time()
    snap["finished_mono"] = now_mono
    _last_manual_by_chat[ckey] = snap
    _last_manual_global = snap


def get_manual_status(chat_id: int | str) -> dict | None:
    job = _manual_jobs.get(str(chat_id))
    return dict(job) if job else None


def list_active_manual_statuses() -> list[dict]:
    return [dict(v) for v in _manual_jobs.values()]


def get_last_manual_status(chat_id: int | str | None = None) -> dict | None:
    if chat_id is not None:
        snap = _last_manual_by_chat.get(str(chat_id))
        if snap:
            return dict(snap)
        return None
    return dict(_last_manual_global) if _last_manual_global else None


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


def request_skip_manual(chat_id: int | str) -> bool:
    """Signal the active manual direct-mode job for chat_id to skip its current post."""
    cid_str = str(chat_id)
    active_manual = (
        _active_direct_job is not None
        and _active_direct_job.get("kind") != "polling"
        and _active_direct_job.get("chat_id") == cid_str
    )
    if active_manual or cid_str in _manual_jobs:
        _manual_skip_chats.add(cid_str)
        return True
    return False


def request_skip_polling(chat_id: int | str | None = None, *, is_admin_caller: bool = False) -> bool:
    """Signal active direct-mode polling job(s) to skip their current post."""
    skipped_any = False
    cid_str = str(chat_id) if chat_id is not None else None
    for ev in list(_poll_cancel_events):
        ev_target = _poll_target_by_event.get(ev, "")
        if cid_str is None or is_admin_caller or ev_target == cid_str:
            if ev_target:
                _polling_skip_chats.add(ev_target)
            skipped_any = True
    if _active_direct_job and _active_direct_job.get("kind") == "polling":
        active_cid = str(_active_direct_job.get("chat_id") or "")
        if active_cid and (cid_str is None or is_admin_caller or active_cid == cid_str):
            _polling_skip_chats.add(active_cid)
            skipped_any = True
    return skipped_any


def consume_skip_for_chat(chat_id: int | str) -> bool:
    """Pop and return True if a post-skip was requested for the active job on chat_id."""
    cid_str = str(chat_id)
    if _active_direct_job and _active_direct_job.get("chat_id") == cid_str:
        if _active_direct_job.get("kind") == "polling":
            if cid_str in _polling_skip_chats:
                _polling_skip_chats.discard(cid_str)
                return True
            return False
        if cid_str in _manual_skip_chats:
            _manual_skip_chats.discard(cid_str)
            return True
        return False
    if cid_str in _manual_skip_chats:
        _manual_skip_chats.discard(cid_str)
        return True
    if cid_str in _polling_skip_chats:
        _polling_skip_chats.discard(cid_str)
        return True
    return False


def clear_skip_for_chat(chat_id: int | str) -> None:
    """Clear any pending skip flags for chat_id when a job finishes."""
    cid_str = str(chat_id)
    _manual_skip_chats.discard(cid_str)
    _polling_skip_chats.discard(cid_str)


@asynccontextmanager
async def acquire_direct_slot(
    *,
    kind: str,
    chat_id: int | str,
    label: str = "",
    cancel_event: asyncio.Event | None = None,
):
    """Acquire exclusive FIFO transfer slot with instant cancellation and polling priority."""
    global _active_direct_job, _polling_pending
    lock = _get_direct_lock()
    if cancel_event is not None and cancel_event.is_set():
        raise asyncio.CancelledError("Cancelled before acquiring transfer slot")

    is_poll = kind == "polling"
    if is_poll:
        _polling_pending += 1
        _get_polling_idle_event().clear()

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
            "stage": "Active",
            "current_post": 0,
            "total_posts": 0,
            "post_title": "",
            "started_at": time.monotonic(),
        }
        yield
    finally:
        if _active_direct_job and _active_direct_job.get("kind") == kind and _active_direct_job.get("chat_id") == str(chat_id):
            _active_direct_job = None
        if acquired and lock.locked():
            lock.release()
        if is_poll:
            _polling_pending = max(0, _polling_pending - 1)
            if _polling_pending == 0:
                _get_polling_idle_event().set()


@asynccontextmanager
async def acquire_manual_direct_slot(
    chat_id: int | str,
    *,
    label: str = "",
    is_cancelled_fn=None,
):
    """Acquire FIFO transfer slot for manual scrapes, yielding to pending polling first."""
    ok_idle = await wait_for_polling_idle(is_cancelled_fn)
    if not ok_idle:
        raise asyncio.CancelledError("Cancelled while waiting for polling")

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
