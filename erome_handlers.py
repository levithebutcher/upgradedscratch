# erome_handlers.py
# ---------------------------------------------------------------
# Manual-only Erome profile scraping & saved-profile checks (/erome).
#   - NEVER included in APScheduler auto-polling (prevents blocking fast sites).
#   - Supports both:
#       A) Direct profile URL paste -> Latest 1 / 5 / 10 / All / custom count + Save
#       B) /erome hub -> Saved profiles with manual "Check Latest" & "Fetch Latest 5"
#   - Works in both Mode 1 (poster) & Mode 2 (direct upload).
# ---------------------------------------------------------------

import asyncio
import html
import io
import logging
import uuid

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, InputMediaPhoto, Update
from telegram.constants import ParseMode
from telegram.ext import ContextTypes

from config import is_admin
from erome_adapter import (
    extract_erome_album_id,
    extract_erome_username,
    get_erome_post_details,
    get_erome_profile_albums,
    is_erome_profile_url,
)
from flood_guard import (
    acquire_upload_slot,
    edit_message_safe,
    send_media_group_safe,
    send_message_safe,
    send_photo_safe,
)
from forum_handlers import (
    cleanup_ephemeral_msg,
    delete_message_safe,
)
from keyboards import build_stop_keyboard
from media_engine.direct_runner import run_direct_job
from polling import send_formatted_post
from scraper_common import has_post_actionable_content
from storage import (
    add_erome_profile,
    clear_erome_job_checkpoints,
    get_erome_profiles,
    get_erome_seen_ids,
    get_user_settings,
    is_erome_duplicate,
    list_erome_job_checkpoints,
    mark_erome_seen_ids,
    record_erome_fingerprint,
    remove_erome_job_checkpoint,
    remove_erome_profile,
    save_erome_job_checkpoint,
)
from transfer_coordinator import (
    make_direct_stage_callback,
)

logger = logging.getLogger(__name__)

_EROME_PENDING_KEY = "erome_pending"
_EROME_AWAIT_ADD_KEY = "erome_await_add"
_EROME_ALBUM_PENDING_KEY = "erome_album_pending"
_EROME_INCLUDE_PHOTOS_KEY = "erome_include_photos"

_EROME_MAX_PARALLEL = 4
_erome_sem_loop: asyncio.AbstractEventLoop | None = None
_erome_sem: asyncio.Semaphore | None = None
_erome_active_jobs: dict[str, dict] = {}
_erome_queue_order: list[str] = []


def _get_erome_sem() -> asyncio.Semaphore:
    global _erome_sem_loop, _erome_sem
    loop = asyncio.get_running_loop()
    if _erome_sem is None or _erome_sem_loop is not loop:
        _erome_sem_loop = loop
        _erome_sem = asyncio.Semaphore(_EROME_MAX_PARALLEL)
    return _erome_sem


def request_stop_erome_jobs(chat_id: int) -> int:
    """Cancel all queued and running Erome jobs in this chat."""
    stopped = 0
    for job in list(_erome_active_jobs.values()):
        if job.get("chat_id") == chat_id and not job.get("cancelled"):
            job["cancelled"] = True
            stopped += 1
    return stopped


def get_erome_pool_counts() -> tuple[int, int]:
    """Return (running_count, queued_count)."""
    running = sum(1 for j in _erome_active_jobs.values() if j.get("status") == "running")
    queued = sum(1 for j in _erome_active_jobs.values() if j.get("status") == "queued")
    return running, queued


def clear_awaiting_erome(context: ContextTypes.DEFAULT_TYPE) -> None:
    context.user_data.pop(_EROME_PENDING_KEY, None)
    context.user_data.pop(_EROME_AWAIT_ADD_KEY, None)
    context.user_data.pop(_EROME_ALBUM_PENDING_KEY, None)


def _get_include_photos(context: ContextTypes.DEFAULT_TYPE) -> bool:
    return bool(context.user_data.get(_EROME_INCLUDE_PHOTOS_KEY, False))


def _profile_filter_keyboard(include_photos: bool = False) -> InlineKeyboardMarkup:
    ph_lbl = "🖼️ Include Photos: ON" if include_photos else "🖼️ Include Photos: OFF"
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("Latest 1", callback_data="er:run:1"),
            InlineKeyboardButton("Latest 5", callback_data="er:run:5"),
            InlineKeyboardButton("Latest 10", callback_data="er:run:10"),
        ],
        [
            InlineKeyboardButton("All (up to 40)", callback_data="er:run:40"),
            InlineKeyboardButton("➕ Save Profile", callback_data="er:save"),
        ],
        [
            InlineKeyboardButton(ph_lbl, callback_data="er:tph:pf"),
            InlineKeyboardButton("❌ Cancel", callback_data="er:cancel"),
        ],
    ])


def _hub_text_and_keyboard(include_photos: bool = False) -> tuple[str, InlineKeyboardMarkup]:
    profiles = get_erome_profiles()
    ph_lbl = "🖼️ Include Photos: ON" if include_photos else "🖼️ Include Photos: OFF"
    lines = [
        "🔥 <b>Erome Profiles (Manual Only)</b>",
        "<i>Excluded from auto-polling so slow Erome CDN never blocks other sites.</i>",
        "",
    ]
    rows: list[list[InlineKeyboardButton]] = []
    if not profiles:
        lines.append("No saved profiles yet. Tap <b>Add Profile</b> or paste any <code>erome.com/&lt;user&gt;</code> link.")
    else:
        lines.append(f"Saved profiles: <b>{len(profiles)}</b>")
        for p in profiles:
            chk = (p.get("last_checked_at") or "")[:16].replace("T", " ") or "never"
            lines.append(f"• <code>{html.escape(p['username'])}</code> <i>(checked: {html.escape(chk)})</i>")
            rows.append([InlineKeyboardButton(f"👤 {p['username']}", callback_data=f"er:prof:{p['id']}")])
        rows.append([InlineKeyboardButton("🔄 Check All Latest", callback_data="er:chkall")])

    rows.append([InlineKeyboardButton(ph_lbl, callback_data="er:tph:hub")])
    rows.append([
        InlineKeyboardButton("➕ Add Profile", callback_data="er:addprompt"),
        InlineKeyboardButton("❌ Close", callback_data="er:close"),
    ])
    return f"<blockquote>{chr(10).join(lines)}</blockquote>", InlineKeyboardMarkup(rows)


def _profile_detail_text_and_keyboard(prof: dict) -> tuple[str, InlineKeyboardMarkup]:
    chk = (prof.get("last_checked_at") or "")[:16].replace("T", " ") or "never"
    seen_cnt = len(get_erome_seen_ids(prof["username"]))
    txt = (
        f"<blockquote>👤 <b>{html.escape(prof['username'])}</b>\n"
        f"🔗 {html.escape(prof['url'])}\n"
        f"🕒 Last checked: <code>{html.escape(chk)}</code> • Seen albums: <b>{seen_cnt}</b>\n"
        f"<i>Manual only — never runs in auto-polling.</i></blockquote>"
    )
    kb = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🔄 Check Latest (New)", callback_data=f"er:chk:{prof['id']}"),
            InlineKeyboardButton("📥 Latest 5", callback_data=f"er:pfetch:{prof['id']}:5"),
        ],
        [
            InlineKeyboardButton("🗑 Remove", callback_data=f"er:del:{prof['id']}"),
            InlineKeyboardButton("🔙 Back", callback_data="er:hub"),
        ],
    ])
    return txt, kb


def _find_profile_by_id(pid: str) -> dict | None:
    for p in get_erome_profiles():
        if p["id"] == pid:
            return p
    return None


async def _fetch_photo_bytes(session, url: str) -> bytes | None:
    try:
        r = await session.get(
            url,
            headers={"Referer": "https://www.erome.com/"},
            timeout=30,
            allow_redirects=True,
        )
        ct = (r.headers.get("content-type") or "").lower()
        if r.status_code == 200 and r.content and "text/html" not in ct:
            return bytes(r.content)
    except Exception as e:
        logger.debug(f"Erome photo fetch failed ({url}): {e}")
    return None


async def send_erome_photos_for_posts(
    bot,
    chat_id: int,
    details_list: list[dict],
    *,
    reply_to: int | None = None,
    cancel_check=None,
) -> tuple[int, list[str]]:
    """Download and send Erome album photos first (batches of 10), returning (sent_count, delivered_album_ids)."""
    posts_with_photos = [d for d in details_list if d.get("photos")]
    if not posts_with_photos:
        return 0, []

    from curl_cffi.requests import AsyncSession

    total_sent = 0
    delivered_ids: list[str] = []
    async with AsyncSession(impersonate="chrome124", max_clients=8) as session:
        for det in posts_with_photos:
            if cancel_check and cancel_check():
                break
            photo_urls = list(det.get("photos") or [])
            title = str(det.get("title") or "Erome Album")[:160]
            post_url = str(det.get("post_url") or "")
            caption_txt = f"🖼️ <b>{html.escape(title)}</b>\n🔗 {html.escape(post_url)}" if post_url else f"🖼️ <b>{html.escape(title)}</b>"

            downloaded: list[bytes] = []
            for idx in range(0, len(photo_urls), 6):
                if cancel_check and cancel_check():
                    break
                chunk_urls = photo_urls[idx : idx + 6]
                results = await asyncio.gather(*(_fetch_photo_bytes(session, u) for u in chunk_urls))
                for b in results:
                    if b:
                        downloaded.append(b)

            if not downloaded:
                continue

            post_sent = 0
            async with acquire_upload_slot(chat_id, pacing=1.5):
                for b_idx in range(0, len(downloaded), 10):
                    if cancel_check and cancel_check():
                        break
                    batch = downloaded[b_idx : b_idx + 10]
                    if len(batch) == 1:
                        try:
                            await send_photo_safe(
                                bot,
                                chat_id,
                                lambda raw_b=batch[0]: io.BytesIO(raw_b),
                                caption=caption_txt if b_idx == 0 else None,
                                parse_mode=ParseMode.HTML if b_idx == 0 else None,
                                reply_to_message_id=reply_to if b_idx == 0 else None,
                            )
                            post_sent += 1
                        except Exception as e:
                            logger.warning(f"Erome single send_photo failed: {e}")
                        continue

                    def _make_media(b=batch, bi=b_idx):
                        return [
                            InputMediaPhoto(
                                media=io.BytesIO(raw_b),
                                caption=caption_txt if (bi == 0 and i == 0) else None,
                                parse_mode=ParseMode.HTML if (bi == 0 and i == 0) else None,
                            )
                            for i, raw_b in enumerate(b)
                        ]

                    try:
                        await send_media_group_safe(
                            bot,
                            chat_id,
                            _make_media,
                            reply_to_message_id=reply_to if b_idx == 0 else None,
                        )
                        post_sent += len(batch)
                    except Exception as e:
                        logger.warning(f"Erome photo send_media_group failed ({e}); falling back individually.")
                        for i, raw_b in enumerate(batch):
                            try:
                                await send_photo_safe(
                                    bot,
                                    chat_id,
                                    lambda rb=raw_b: io.BytesIO(rb),
                                    caption=caption_txt if (b_idx == 0 and i == 0) else None,
                                    parse_mode=ParseMode.HTML if (b_idx == 0 and i == 0) else None,
                                )
                                post_sent += 1
                            except Exception:
                                pass

            total_sent += post_sent
            if post_sent > 0 and post_url:
                aid = extract_erome_album_id(post_url)
                if aid:
                    delivered_ids.append(aid)

    return total_sent, delivered_ids


async def _save_and_baseline_profile(profile_url: str) -> tuple[bool, dict, int]:
    username = extract_erome_username(profile_url)
    if not username:
        raise ValueError("Invalid Erome profile URL.")
    canonical = f"https://www.erome.com/{username}"
    added, prof = add_erome_profile(canonical, username)
    seeded = 0
    if added:
        try:
            res = await asyncio.to_thread(get_erome_profile_albums, canonical, 1, 40)
            aids = [a["id"] for a in res.get("albums", []) if a.get("id")]
            if aids:
                seeded = mark_erome_seen_ids(username, aids, update_checked_at=True)
        except Exception as e:
            logger.warning(f"Erome baseline seed failed for {username}: {e}")
    return added, prof, seeded


async def _run_erome_job_worker(
    job_id: str,
    bot,
    chat_id: int,
    user_id: int,
    albums: list[dict],
    *,
    label: str,
    username_for_seen: str | None = None,
    reply_to: int | None = None,
    include_photos: bool = False,
    include_videos: bool = True,
    preloaded_details: list[dict] | None = None,
    force_dedup: bool = False,
) -> dict:
    job = _erome_active_jobs[job_id]
    sem = _get_erome_sem()
    settings = get_user_settings(user_id)
    mode = settings["mode"]
    priority = list(settings["priority"])
    if "erome" not in priority:
        priority.append("erome")

    total_count = len(preloaded_details) if preloaded_details is not None else len(albums)
    status_msg = None
    cancel_fn = lambda jid=job_id: bool(_erome_active_jobs.get(jid, {}).get("cancelled", True))
    stop_kb = build_stop_keyboard(f"er:jstop:{job_id}")
    outcome = {"done_ok": 0, "skipped": 0, "dup_skipped": 0, "videos": 0}
    cancelled_flag = False
    acquired = False

    remaining_albums: list[dict] = (
        [
            {
                "id": extract_erome_album_id(d.get("post_url", "")),
                "url": d.get("post_url", ""),
                "title": d.get("title", ""),
            }
            for d in preloaded_details
            if d.get("post_url")
        ]
        if preloaded_details is not None
        else [dict(a) for a in albums if a.get("url")]
    )

    def _drop_checkpoint_album(album_url_or_id: str) -> None:
        nonlocal remaining_albums
        target_id = extract_erome_album_id(album_url_or_id) or str(album_url_or_id or "")
        if not target_id:
            return
        remaining_albums = [
            a for a in remaining_albums
            if (a.get("id") or extract_erome_album_id(a.get("url", ""))) != target_id
        ]
        save_erome_job_checkpoint(
            job_id,
            chat_id,
            user_id,
            label,
            remaining_albums,
            include_photos=include_photos,
            include_videos=include_videos,
            username_for_seen=username_for_seen,
        )

    try:
        q_pos = (_erome_queue_order.index(job_id) + 1) if job_id in _erome_queue_order else 1
        running_now, _ = get_erome_pool_counts()
        if sem.locked() or running_now >= _EROME_MAX_PARALLEL:
            init_txt = (
                f"<blockquote>⌛ <b>Queued (#{q_pos})</b> • <b>{html.escape(label)}</b>\n"
                f"<i>{_EROME_MAX_PARALLEL}/{_EROME_MAX_PARALLEL} Erome slots active — auto-starts next.</i></blockquote>"
            )
        else:
            init_txt = f"<blockquote>⏳ Preparing <b>{total_count}</b> Erome album(s) for <b>{html.escape(label)}</b>...</blockquote>"

        status_msg = await send_message_safe(
            bot,
            chat_id,
            init_txt,
            parse_mode=ParseMode.HTML,
            reply_markup=stop_kb,
        )

        # Wait for one of the 4 parallel Erome slots (cancellable while queued)
        while True:
            if cancel_fn():
                cancelled_flag = True
                break
            try:
                await asyncio.wait_for(sem.acquire(), timeout=0.4)
                acquired = True
                break
            except asyncio.TimeoutError:
                continue

        if job_id in _erome_queue_order:
            _erome_queue_order.remove(job_id)

        if cancelled_flag:
            remove_erome_job_checkpoint(job_id)
            await delete_message_safe(status_msg)
            await send_message_safe(
                bot,
                chat_id,
                f"<blockquote>🛑 <b>Cancelled queued job:</b> {html.escape(label)}</blockquote>",
                parse_mode=ParseMode.HTML,
            )
            return {"ok": 0, "skipped": 0, "videos": 0, "cancelled": True}

        job["status"] = "running"
        await edit_message_safe(
            status_msg,
            f"<blockquote>⚡ Running <b>{html.escape(label)}</b> ({total_count} album(s))...</blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=stop_kb,
        )

        if preloaded_details is not None:
            details_list = list(preloaded_details)
        else:
            details_list = []
            for alb in albums:
                if cancel_fn():
                    cancelled_flag = True
                    break
                aid_pre = alb.get("id") or extract_erome_album_id(alb.get("url", ""))
                if not force_dedup and aid_pre:
                    is_dup, _reason = is_erome_duplicate(aid_pre, alb.get("title", ""))
                    if is_dup:
                        outcome["dup_skipped"] += 1
                        _drop_checkpoint_album(aid_pre)
                        continue
                try:
                    det = await asyncio.to_thread(get_erome_post_details, alb["url"], priority=priority)
                    aid_post = extract_erome_album_id(det.get("post_url", "")) or aid_pre
                    if not force_dedup:
                        is_dup, _reason = is_erome_duplicate(
                            aid_post,
                            det.get("title", ""),
                            (det.get("all_grouped") or {}).get("erome"),
                        )
                        if is_dup:
                            outcome["dup_skipped"] += 1
                            _drop_checkpoint_album(aid_post or alb["url"])
                            continue
                    if (include_videos and has_post_actionable_content(det)) or (include_photos and bool(det.get("photos"))):
                        details_list.append(det)
                    else:
                        outcome["skipped"] += 1
                        _drop_checkpoint_album(alb["url"])
                except Exception as e:
                    logger.warning(f"Erome album scrape failed ({alb['url']}): {e}")
                    outcome["skipped"] += 1

        if cancelled_flag:
            remove_erome_job_checkpoint(job_id)
            await delete_message_safe(status_msg)
            await bot.send_message(
                chat_id,
                f"<blockquote>🛑 <b>Stopped</b> • {html.escape(label)}</blockquote>",
                parse_mode=ParseMode.HTML,
            )
            return {"ok": 0, "skipped": outcome["skipped"], "videos": 0, "cancelled": True}

        if not details_list:
            remove_erome_job_checkpoint(job_id)
            await delete_message_safe(status_msg)
            dup_note = f" ({outcome['dup_skipped']} duplicate skipped)" if outcome["dup_skipped"] else ""
            await bot.send_message(
                chat_id,
                f"<blockquote>{'⏭️ All skipped as duplicate' if outcome['dup_skipped'] else '⚠️ No matching media found'} in <b>{html.escape(label)}</b>{dup_note}.</blockquote>",
                parse_mode=ParseMode.HTML,
            )
            return {"ok": 0, "skipped": outcome["skipped"], "videos": 0, "cancelled": False}

        details_by_url = {str(d.get("post_url") or ""): d for d in details_list}

        if mode == "direct":
            delivered_ids: list[str] = []
            photos_sent = 0
            if include_photos and any(d.get("photos") for d in details_list):
                photos_sent, photo_aids = await send_erome_photos_for_posts(
                    bot,
                    chat_id,
                    details_list,
                    reply_to=reply_to,
                    cancel_check=cancel_fn,
                )
                for aid in photo_aids:
                    if aid not in delivered_ids:
                        delivered_ids.append(aid)

            video_details = [d for d in details_list if include_videos and has_post_actionable_content(d)]
            video_urls = {str(d.get("post_url") or "") for d in video_details}

            # Photo-only albums are already done if photos were sent
            for d in details_list:
                pu = str(d.get("post_url") or "")
                aid = extract_erome_album_id(pu)
                if aid in delivered_ids and pu not in video_urls:
                    record_erome_fingerprint(aid, d.get("title", ""), [])
                    _drop_checkpoint_album(pu)

            def _on_done(post_url: str, _v_ok: int, _v_skip: int) -> None:
                aid = extract_erome_album_id(post_url)
                det_done = details_by_url.get(post_url, {})
                record_erome_fingerprint(
                    aid,
                    det_done.get("title", ""),
                    (det_done.get("all_grouped") or {}).get("erome"),
                )
                if aid and aid not in delivered_ids:
                    delivered_ids.append(aid)
                _drop_checkpoint_album(post_url)

            run_res = {"posts_succeeded": 0, "posts_failed": 0, "videos_uploaded": 0, "cancelled": cancel_fn()}
            if video_details and not cancel_fn():
                run_res = await run_direct_job(
                    bot,
                    chat_id,
                    video_details,
                    priority,
                    label=label,
                    status_msg=status_msg,
                    reply_markup=stop_kb,
                    cancel_check=cancel_fn,
                    on_post_done=_on_done,
                    on_status_update=make_direct_stage_callback(chat_id, kind="manual"),
                )

            if username_for_seen and delivered_ids:
                mark_erome_seen_ids(username_for_seen, delivered_ids, update_checked_at=True)

            outcome["done_ok"] = int(run_res.get("posts_succeeded", 0)) or (1 if photos_sent > 0 and not video_details else 0)
            outcome["skipped"] += int(run_res.get("posts_failed", 0))
            outcome["videos"] = int(run_res.get("videos_uploaded", 0))
            cancelled_flag = bool(run_res.get("cancelled") or cancel_fn())
            remove_erome_job_checkpoint(job_id)
            await delete_message_safe(status_msg)
            if cancelled_flag:
                await send_message_safe(
                    bot,
                    chat_id,
                    f"<blockquote>🛑 <b>Stopped</b> • {html.escape(label)} ({photos_sent} photo(s), {outcome['videos']} video(s))</blockquote>",
                    parse_mode=ParseMode.HTML,
                )
            elif len(details_list) > 1 or (photos_sent > 0 and not video_details) or outcome["dup_skipped"]:
                dup_str = f" • Dup skipped: <b>{outcome['dup_skipped']}</b>" if outcome["dup_skipped"] else ""
                await send_message_safe(
                    bot,
                    chat_id,
                    (
                        f"<blockquote>✅ <b>{html.escape(label)}</b> complete\n"
                        f"Albums: <b>{len(delivered_ids)}/{len(details_list)}</b> • Photos: <b>{photos_sent}</b> • Videos: <b>{outcome['videos']}</b>{dup_str}</blockquote>"
                    ),
                    parse_mode=ParseMode.HTML,
                )
        else:
            delivered_ids = []
            for det in details_list:
                if cancel_fn():
                    cancelled_flag = True
                    break
                await send_formatted_post(
                    bot,
                    chat_id,
                    det,
                    mode=mode,
                    reply_to_message_id=reply_to,
                )
                outcome["done_ok"] += 1
                pu = str(det.get("post_url") or "")
                aid = extract_erome_album_id(pu)
                record_erome_fingerprint(
                    aid,
                    det.get("title", ""),
                    (det.get("all_grouped") or {}).get("erome"),
                )
                if aid:
                    delivered_ids.append(aid)
                _drop_checkpoint_album(pu)

            if username_for_seen and delivered_ids:
                mark_erome_seen_ids(username_for_seen, delivered_ids, update_checked_at=True)

            remove_erome_job_checkpoint(job_id)
            await delete_message_safe(status_msg)
            if cancelled_flag:
                await bot.send_message(
                    chat_id,
                    f"<blockquote>🛑 <b>Stopped</b> • {outcome['done_ok']} poster(s) sent.</blockquote>",
                    parse_mode=ParseMode.HTML,
                )
    except asyncio.CancelledError:
        cancelled_flag = True
        if cancel_fn():
            remove_erome_job_checkpoint(job_id)
        await delete_message_safe(status_msg)
    except Exception as e:
        logger.exception(f"Erome job failed ({label}): {e}")
        remove_erome_job_checkpoint(job_id)
        try:
            if status_msg:
                await status_msg.edit_text(
                    f"<blockquote>❌ <b>{html.escape(label)}</b> error: <code>{html.escape(str(e)[:350])}</code></blockquote>",
                    parse_mode=ParseMode.HTML,
                )
        except Exception:
            pass
    finally:
        if acquired:
            sem.release()
        if job_id in _erome_queue_order:
            _erome_queue_order.remove(job_id)
        _erome_active_jobs.pop(job_id, None)

    return {
        "ok": outcome["done_ok"],
        "skipped": outcome["skipped"],
        "videos": outcome["videos"],
        "cancelled": cancelled_flag,
    }


def enqueue_erome_job(
    bot,
    chat_id: int,
    user_id: int,
    albums: list[dict],
    *,
    label: str,
    username_for_seen: str | None = None,
    reply_to: int | None = None,
    include_photos: bool = False,
    include_videos: bool = True,
    preloaded_details: list[dict] | None = None,
    force_dedup: bool = False,
) -> asyncio.Task:
    """Spawn a background Erome job using the 4-slot parallel pool + FIFO queue (with Drive checkpoint)."""
    job_id = uuid.uuid4().hex[:8]
    ckpt_albums = (
        [
            {
                "id": extract_erome_album_id(d.get("post_url", "")),
                "url": d.get("post_url", ""),
                "title": d.get("title", ""),
            }
            for d in preloaded_details
            if d.get("post_url")
        ]
        if preloaded_details is not None
        else albums
    )
    save_erome_job_checkpoint(
        job_id,
        chat_id,
        user_id,
        label,
        ckpt_albums,
        include_photos=include_photos,
        include_videos=include_videos,
        username_for_seen=username_for_seen,
    )
    _erome_active_jobs[job_id] = {
        "id": job_id,
        "chat_id": chat_id,
        "label": label,
        "status": "queued",
        "cancelled": False,
        "task": None,
    }
    _erome_queue_order.append(job_id)
    task = asyncio.create_task(
        _run_erome_job_worker(
            job_id,
            bot,
            chat_id,
            user_id,
            albums,
            label=label,
            username_for_seen=username_for_seen,
            reply_to=reply_to,
            include_photos=include_photos,
            include_videos=include_videos,
            preloaded_details=preloaded_details,
            force_dedup=force_dedup,
        )
    )
    _erome_active_jobs[job_id]["task"] = task
    return task


async def send_erome_resume_prompts(bot) -> None:
    """On bot restart, prompt each chat with interrupted Erome jobs to Resume All or Discard."""
    checkpoints = list_erome_job_checkpoints()
    if not checkpoints:
        return
    by_chat: dict[int, list[dict]] = {}
    for cp in checkpoints:
        cid = int(cp.get("chat_id", 0))
        if cid:
            by_chat.setdefault(cid, []).append(cp)

    for cid, jobs in by_chat.items():
        labels = [html.escape(str(j.get("label") or j.get("id") or "Erome")) for j in jobs[:6]]
        extra = f" (+{len(jobs) - 6} more)" if len(jobs) > 6 else ""
        kb = InlineKeyboardMarkup([[
            InlineKeyboardButton(f"▶️ Resume All ({len(jobs)})", callback_data="er:resall"),
            InlineKeyboardButton("🗑 Discard", callback_data="er:resdrop"),
        ]])
        msg_txt = (
            f"<blockquote>🔄 <b>Interrupted Erome Jobs Found ({len(jobs)})</b>\n"
            f"• {', '.join(labels)}{extra}</blockquote>"
        )
        try:
            await bot.send_message(
                cid,
                msg_txt,
                parse_mode=ParseMode.HTML,
                reply_markup=kb,
            )
        except Exception as e:
            retry_s = getattr(e, "retry_after", None)
            if retry_s:
                logger.warning(f"Erome resume prompt for {cid} hit FloodWait ({retry_s}s); scheduling background retry.")
                async def _delayed_resume(c=cid, t=msg_txt, k=kb, wait_s=float(retry_s)):
                    try:
                        await asyncio.sleep(wait_s + 2.0)
                        await send_message_safe(bot, c, t, parse_mode=ParseMode.HTML, reply_markup=k)
                    except Exception as ex:
                        logger.warning(f"Delayed Erome resume prompt failed for {c}: {ex}")
                asyncio.create_task(_delayed_resume())
            else:
                logger.warning(f"Could not send Erome resume prompt to {cid}: {e}")


async def _deliver_erome_albums(
    bot,
    chat_id: int,
    user_id: int,
    albums: list[dict],
    *,
    label: str,
    username_for_seen: str | None = None,
    reply_to: int | None = None,
    include_photos: bool = False,
    include_videos: bool = True,
    preloaded_details: list[dict] | None = None,
) -> dict:
    if not albums and not preloaded_details:
        return {"ok": 0, "skipped": 0, "videos": 0, "cancelled": False}
    enqueue_erome_job(
        bot,
        chat_id,
        user_id,
        albums,
        label=label,
        username_for_seen=username_for_seen,
        reply_to=reply_to,
        include_photos=include_photos,
        include_videos=include_videos,
        preloaded_details=preloaded_details,
    )
    return {"ok": 0, "skipped": 0, "videos": 0, "cancelled": False, "queued": True}


async def handle_erome_album_urls_batch(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    urls: list[str],
    *,
    priority: list[str],
    reply_to: int | None = None,
) -> None:
    """Queue multiple Erome album URLs from one message into the 4-slot parallel pool."""
    msg = update.effective_message
    user = update.effective_user
    if not msg or not user or not urls:
        return
    inc_ph = _get_include_photos(context)
    for idx, u in enumerate(urls, 1):
        aid = extract_erome_album_id(u) or f"Album {idx}"
        enqueue_erome_job(
            context.bot,
            msg.chat_id,
            user.id,
            [{"id": aid, "url": u, "title": aid}],
            label=f"Erome {aid}",
            reply_to=reply_to if idx == 1 else None,
            include_photos=inc_ph,
            include_videos=True,
        )


async def handle_erome_album_direct(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    url: str,
    *,
    priority: list[str],
    reply_to: int | None = None,
) -> None:
    msg = update.effective_message
    user = update.effective_user
    if not msg or not user:
        return
    chat_id = msg.chat_id
    await cleanup_ephemeral_msg(context, chat_id)
    scan_msg = await msg.reply_text(
        "<blockquote>⏳ Scanning Erome album (photos &amp; videos)...</blockquote>",
        parse_mode=ParseMode.HTML,
    )
    try:
        details = await asyncio.to_thread(get_erome_post_details, url, priority=priority)
    except Exception as e:
        await scan_msg.edit_text(
            f"<blockquote>❌ Error: <code>{html.escape(str(e)[:400])}</code></blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    photo_cnt = len(details.get("photos") or [])
    video_cnt = len((details.get("all_grouped") or {}).get("erome") or [])
    if photo_cnt == 0 and video_cnt == 0:
        await scan_msg.edit_text(
            "<blockquote>⚠️ No downloadable photos or videos found in this Erome album.</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    aid = extract_erome_album_id(details.get("post_url") or url)
    is_dup, dup_reason = is_erome_duplicate(
        aid,
        details.get("title", ""),
        (details.get("all_grouped") or {}).get("erome"),
    )
    if is_dup:
        context.user_data[_EROME_ALBUM_PENDING_KEY] = {
            "details": details,
            "reply_to": reply_to,
            "force_dedup": True,
        }
        dup_kb = InlineKeyboardMarkup([[
            InlineKeyboardButton("🔄 Re-download Anyway", callback_data="er:alb:force"),
            InlineKeyboardButton("❌ Cancel", callback_data="er:alb:cancel"),
        ]])
        await scan_msg.edit_text(
            (
                f"<blockquote>⚠️ <b>Already Downloaded Earlier</b> ({html.escape(dup_reason)})\n"
                f"🔥 <b>{html.escape(str(details.get('title') or 'Erome Album'))}</b>\n"
                f"🖼️ Photos: <b>{photo_cnt}</b>  •  🎬 Videos: <b>{video_cnt}</b></blockquote>"
            ),
            parse_mode=ParseMode.HTML,
            reply_markup=dup_kb,
        )
        return

    if photo_cnt == 0 and video_cnt > 0:
        await delete_message_safe(scan_msg)
        await _deliver_erome_albums(
            context.bot,
            chat_id,
            user.id,
            [],
            label=details.get("title") or url,
            reply_to=reply_to,
            include_photos=False,
            include_videos=True,
            preloaded_details=[details],
        )
        return

    context.user_data[_EROME_ALBUM_PENDING_KEY] = {
        "details": details,
        "reply_to": reply_to,
        "force_dedup": False,
    }
    rows: list[list[InlineKeyboardButton]] = []
    if video_cnt > 0:
        rows.append([InlineKeyboardButton(f"🎬 Videos Only ({video_cnt})", callback_data="er:alb:vid")])
        rows.append([InlineKeyboardButton(f"🖼️ Photos + 🎬 Videos ({photo_cnt} + {video_cnt})", callback_data="er:alb:both")])
    rows.append([
        InlineKeyboardButton(f"🖼️ Photos Only ({photo_cnt})", callback_data="er:alb:pic"),
        InlineKeyboardButton("❌ Cancel", callback_data="er:alb:cancel"),
    ])
    title = str(details.get("title") or "Erome Album")
    post_url = str(details.get("post_url") or url)
    await scan_msg.edit_text(
        (
            f"<blockquote>🔥 <b>{html.escape(title)}</b>\n"
            f"🔗 {html.escape(post_url)}\n"
            f"🖼️ Photos: <b>{photo_cnt}</b>  •  🎬 Videos: <b>{video_cnt}</b></blockquote>"
        ),
        parse_mode=ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup(rows),
    )


async def cmd_erome(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    clear_awaiting_erome(context)
    await cleanup_ephemeral_msg(context, msg.chat_id)
    txt, kb = _hub_text_and_keyboard(_get_include_photos(context))
    await msg.reply_text(txt, parse_mode=ParseMode.HTML, reply_markup=kb)


async def handle_erome_profile_url(
    update: Update, context: ContextTypes.DEFAULT_TYPE, url: str
) -> None:
    msg = update.effective_message
    user = update.effective_user
    if not msg or not user or not is_admin(user.id):
        return
    username = extract_erome_username(url)
    if not username:
        return
    clear_awaiting_erome(context)
    canonical = f"https://www.erome.com/{username}"
    context.user_data[_EROME_PENDING_KEY] = {"url": canonical, "username": username}
    await cleanup_ephemeral_msg(context, msg.chat_id)
    await msg.reply_text(
        (
            f"<blockquote>🔥 <b>Erome Profile:</b> <code>{html.escape(username)}</code>\n"
            f"Select how many latest albums to fetch, type a custom number (e.g. <code>3</code>), "
            f"or save for manual <b>Check Latest</b>.</blockquote>"
        ),
        parse_mode=ParseMode.HTML,
        reply_markup=_profile_filter_keyboard(_get_include_photos(context)),
    )


async def try_handle_erome_text(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> bool:
    msg = update.effective_message
    user = update.effective_user
    if not msg or not user or not msg.text:
        return False

    raw = msg.text.strip()
    if context.user_data.get(_EROME_AWAIT_ADD_KEY):
        if is_erome_profile_url(raw):
            context.user_data.pop(_EROME_AWAIT_ADD_KEY, None)
            wait_msg = await msg.reply_text(
                "<blockquote>⏳ Saving profile &amp; marking baseline...</blockquote>",
                parse_mode=ParseMode.HTML,
            )
            try:
                added, prof, seeded = await _save_and_baseline_profile(raw)
                txt, kb = _profile_detail_text_and_keyboard(prof)
                prefix = (
                    f"✅ Saved <code>{html.escape(prof['username'])}</code> (baseline: {seeded} album(s)).\n\n"
                    if added
                    else f"ℹ️ <code>{html.escape(prof['username'])}</code> is already saved.\n\n"
                )
                await wait_msg.edit_text(prefix + txt, parse_mode=ParseMode.HTML, reply_markup=kb)
            except Exception as e:
                await wait_msg.edit_text(
                    f"<blockquote>❌ Failed: <code>{html.escape(str(e)[:200])}</code></blockquote>",
                    parse_mode=ParseMode.HTML,
                )
            return True
        if raw.lower() in ("cancel", "/cancel"):
            clear_awaiting_erome(context)
            await msg.reply_text("<blockquote>❌ Cancelled.</blockquote>", parse_mode=ParseMode.HTML)
            return True
        await msg.reply_text(
            "<blockquote>❌ Send a valid Erome profile URL (e.g. <code>https://www.erome.com/username</code>) or <code>cancel</code>.</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return True

    pending = context.user_data.get(_EROME_PENDING_KEY)
    if pending and raw.isdigit():
        count = max(1, min(100, int(raw)))
        context.user_data.pop(_EROME_PENDING_KEY, None)
        res = await asyncio.to_thread(
            get_erome_profile_albums, pending["url"], 6, count
        )
        albums = res.get("albums", [])[:count]
        await _deliver_erome_albums(
            context.bot,
            msg.chat_id,
            user.id,
            albums,
            label=f"Erome @{pending['username']}",
            username_for_seen=pending["username"],
            include_photos=_get_include_photos(context),
        )
        return True

    return False


async def handle_erome_callback(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
    query = update.callback_query
    user = update.effective_user
    if not query or not user:
        return
    if not is_admin(user.id):
        await query.answer("Admin only.", show_alert=True)
        return

    data = query.data or ""
    await query.answer()

    if data in ("er:cancel", "er:close", "er:alb:cancel"):
        clear_awaiting_erome(context)
        await delete_message_safe(query.message)
        return

    if data.startswith("er:jstop:"):
        jid = data.split(":", 2)[2]
        job = _erome_active_jobs.get(jid)
        if job:
            job["cancelled"] = True
        return

    if data.startswith("er:tph:"):
        new_val = not _get_include_photos(context)
        context.user_data[_EROME_INCLUDE_PHOTOS_KEY] = new_val
        if data.endswith(":pf"):
            await query.edit_message_reply_markup(reply_markup=_profile_filter_keyboard(new_val))
        else:
            txt, kb = _hub_text_and_keyboard(new_val)
            await query.edit_message_text(txt, parse_mode=ParseMode.HTML, reply_markup=kb)
        return

    if data == "er:resdrop":
        clear_erome_job_checkpoints(query.message.chat_id)
        await delete_message_safe(query.message)
        return

    if data == "er:resall":
        cps = list_erome_job_checkpoints(query.message.chat_id)
        clear_erome_job_checkpoints(query.message.chat_id)
        await delete_message_safe(query.message)
        for cp in cps:
            enqueue_erome_job(
                context.bot,
                int(cp["chat_id"]),
                int(cp.get("user_id") or user.id),
                list(cp.get("remaining_albums") or []),
                label=str(cp.get("label") or "Erome"),
                username_for_seen=cp.get("username_for_seen"),
                include_photos=bool(cp.get("include_photos", False)),
                include_videos=bool(cp.get("include_videos", True)),
            )
        return

    if data.startswith("er:alb:"):
        choice = data.split(":")[-1]
        if choice == "force":
            alb_pend = context.user_data.get(_EROME_ALBUM_PENDING_KEY)
            if not alb_pend:
                await query.edit_message_text("<blockquote>⚠️ Session expired. Paste album URL again.</blockquote>", parse_mode=ParseMode.HTML)
                return
            details = alb_pend["details"]
            reply_to = alb_pend.get("reply_to")
            photo_cnt = len(details.get("photos") or [])
            video_cnt = len((details.get("all_grouped") or {}).get("erome") or [])
            if photo_cnt == 0 and video_cnt > 0:
                context.user_data.pop(_EROME_ALBUM_PENDING_KEY, None)
                await delete_message_safe(query.message)
                enqueue_erome_job(
                    context.bot,
                    query.message.chat_id,
                    user.id,
                    [],
                    label=details.get("title") or details.get("post_url") or "Erome Album",
                    reply_to=reply_to,
                    include_photos=False,
                    include_videos=True,
                    preloaded_details=[details],
                    force_dedup=True,
                )
                return
            rows = []
            if video_cnt > 0:
                rows.append([InlineKeyboardButton(f"🎬 Videos Only ({video_cnt})", callback_data="er:alb:vid")])
                rows.append([InlineKeyboardButton(f"🖼️ Photos + 🎬 Videos ({photo_cnt} + {video_cnt})", callback_data="er:alb:both")])
            rows.append([
                InlineKeyboardButton(f"🖼️ Photos Only ({photo_cnt})", callback_data="er:alb:pic"),
                InlineKeyboardButton("❌ Cancel", callback_data="er:alb:cancel"),
            ])
            await query.edit_message_text(
                (
                    f"<blockquote>🔥 <b>{html.escape(str(details.get('title') or 'Erome Album'))}</b>\n"
                    f"🔗 {html.escape(str(details.get('post_url') or ''))}\n"
                    f"🖼️ Photos: <b>{photo_cnt}</b>  •  🎬 Videos: <b>{video_cnt}</b></blockquote>"
                ),
                parse_mode=ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup(rows),
            )
            return

        alb_pend = context.user_data.pop(_EROME_ALBUM_PENDING_KEY, None)
        if not alb_pend:
            await query.edit_message_text("<blockquote>⚠️ Session expired. Paste album URL again.</blockquote>", parse_mode=ParseMode.HTML)
            return
        details = alb_pend["details"]
        reply_to = alb_pend.get("reply_to")
        force_dedup = bool(alb_pend.get("force_dedup", False))
        await delete_message_safe(query.message)
        enqueue_erome_job(
            context.bot,
            query.message.chat_id,
            user.id,
            [],
            label=details.get("title") or details.get("post_url") or "Erome Album",
            reply_to=reply_to,
            include_photos=(choice in ("both", "pic")),
            include_videos=(choice in ("both", "vid")),
            preloaded_details=[details],
            force_dedup=force_dedup,
        )
        return

    if data == "er:hub":
        clear_awaiting_erome(context)
        txt, kb = _hub_text_and_keyboard(_get_include_photos(context))
        await query.edit_message_text(txt, parse_mode=ParseMode.HTML, reply_markup=kb)
        return

    if data == "er:addprompt":
        clear_awaiting_erome(context)
        context.user_data[_EROME_AWAIT_ADD_KEY] = True
        await query.edit_message_text(
            "<blockquote>🔗 Send the Erome profile URL to save (e.g. <code>https://www.erome.com/dadyboy28</code>).\n"
            "Type <code>cancel</code> to abort.</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    if data == "er:save":
        pending = context.user_data.pop(_EROME_PENDING_KEY, None)
        if not pending:
            await query.edit_message_text("<blockquote>⚠️ Session expired. Paste profile URL again.</blockquote>", parse_mode=ParseMode.HTML)
            return
        await query.edit_message_text(
            f"<blockquote>⏳ Saving <code>{html.escape(pending['username'])}</code> &amp; marking baseline...</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        added, prof, seeded = await _save_and_baseline_profile(pending["url"])
        txt, kb = _profile_detail_text_and_keyboard(prof)
        prefix = (
            f"✅ Saved (baseline: {seeded} album(s)).\n\n"
            if added
            else "ℹ️ Already saved.\n\n"
        )
        await query.edit_message_text(prefix + txt, parse_mode=ParseMode.HTML, reply_markup=kb)
        return

    if data.startswith("er:run:"):
        pending = context.user_data.pop(_EROME_PENDING_KEY, None)
        if not pending:
            await query.edit_message_text("<blockquote>⚠️ Session expired. Paste profile URL again.</blockquote>", parse_mode=ParseMode.HTML)
            return
        count = max(1, min(100, int(data.split(":")[-1])))
        await delete_message_safe(query.message)
        try:
            res = await asyncio.to_thread(
                get_erome_profile_albums, pending["url"], 4, count
            )
            albums = res.get("albums", [])[:count]
        except Exception as e:
            await context.bot.send_message(
                query.message.chat_id,
                f"<blockquote>❌ Failed to load profile: <code>{html.escape(str(e)[:250])}</code></blockquote>",
                parse_mode=ParseMode.HTML,
            )
            return
        await _deliver_erome_albums(
            context.bot,
            query.message.chat_id,
            user.id,
            albums,
            label=f"Erome @{pending['username']}",
            username_for_seen=pending["username"],
            include_photos=_get_include_photos(context),
        )
        return

    if data.startswith("er:prof:"):
        pid = data.split(":", 2)[2]
        prof = _find_profile_by_id(pid)
        if not prof:
            txt, kb = _hub_text_and_keyboard(_get_include_photos(context))
            await query.edit_message_text(txt, parse_mode=ParseMode.HTML, reply_markup=kb)
            return
        txt, kb = _profile_detail_text_and_keyboard(prof)
        await query.edit_message_text(txt, parse_mode=ParseMode.HTML, reply_markup=kb)
        return

    if data.startswith("er:del:"):
        pid = data.split(":", 2)[2]
        remove_erome_profile(pid)
        txt, kb = _hub_text_and_keyboard(_get_include_photos(context))
        await query.edit_message_text(txt, parse_mode=ParseMode.HTML, reply_markup=kb)
        return

    if data.startswith("er:pfetch:"):
        _, _, pid, cnt_s = data.split(":", 3)
        prof = _find_profile_by_id(pid)
        if not prof:
            return
        count = max(1, min(50, int(cnt_s)))
        await delete_message_safe(query.message)
        res = await asyncio.to_thread(get_erome_profile_albums, prof["url"], 3, count)
        albums = res.get("albums", [])[:count]
        await _deliver_erome_albums(
            context.bot,
            query.message.chat_id,
            user.id,
            albums,
            label=f"Erome @{prof['username']}",
            username_for_seen=prof["username"],
            include_photos=_get_include_photos(context),
        )
        return

    if data.startswith("er:chk:"):
        pid = data.split(":", 2)[2]
        prof = _find_profile_by_id(pid)
        if not prof:
            return
        await query.edit_message_text(
            f"<blockquote>🔍 Checking latest albums for <code>{html.escape(prof['username'])}</code>...</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        try:
            res = await asyncio.to_thread(get_erome_profile_albums, prof["url"], 2, 40)
            seen = get_erome_seen_ids(prof["username"])
            new_albums = [a for a in res.get("albums", []) if a["id"] not in seen]
            if not new_albums:
                mark_erome_seen_ids(prof["username"], [], update_checked_at=True)
                txt, kb = _profile_detail_text_and_keyboard(_find_profile_by_id(pid) or prof)
                await query.edit_message_text(
                    f"✅ No new albums for <code>{html.escape(prof['username'])}</code>.\n\n" + txt,
                    parse_mode=ParseMode.HTML,
                    reply_markup=kb,
                )
                return
            await delete_message_safe(query.message)
            await _deliver_erome_albums(
                context.bot,
                query.message.chat_id,
                user.id,
                new_albums,
                label=f"Erome @{prof['username']} (New)",
                username_for_seen=prof["username"],
                include_photos=_get_include_photos(context),
            )
        except Exception as e:
            await query.edit_message_text(
                f"<blockquote>❌ Check failed: <code>{html.escape(str(e)[:250])}</code></blockquote>",
                parse_mode=ParseMode.HTML,
            )
        return

    if data == "er:chkall":
        profiles = get_erome_profiles()
        if not profiles:
            txt, kb = _hub_text_and_keyboard(_get_include_photos(context))
            await query.edit_message_text(txt, parse_mode=ParseMode.HTML, reply_markup=kb)
            return
        await query.edit_message_text(
            f"<blockquote>🔍 Checking <b>{len(profiles)}</b> saved Erome profile(s) for new albums...</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        any_found = False
        for prof in profiles:
            try:
                res = await asyncio.to_thread(get_erome_profile_albums, prof["url"], 2, 40)
                seen = get_erome_seen_ids(prof["username"])
                new_albums = [a for a in res.get("albums", []) if a["id"] not in seen]
                if not new_albums:
                    mark_erome_seen_ids(prof["username"], [], update_checked_at=True)
                    continue
                any_found = True
                del_res = await _deliver_erome_albums(
                    context.bot,
                    query.message.chat_id,
                    user.id,
                    new_albums,
                    label=f"Erome @{prof['username']} (New)",
                    username_for_seen=prof["username"],
                    include_photos=_get_include_photos(context),
                )
                if del_res.get("cancelled") or del_res.get("busy"):
                    break
            except Exception as e:
                logger.warning(f"Erome check-all failed for {prof['username']}: {e}")
        if not any_found:
            txt, kb = _hub_text_and_keyboard(_get_include_photos(context))
            await query.edit_message_text(
                "✅ No new albums across saved profiles.\n\n" + txt,
                parse_mode=ParseMode.HTML,
                reply_markup=kb,
            )
        else:
            await delete_message_safe(query.message)
