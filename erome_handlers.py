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
from forum_handlers import (
    cleanup_ephemeral_msg,
    delete_message_safe,
    end_scrape,
    is_chat_busy,
    is_scrape_cancelled,
    start_scrape,
)
from keyboards import build_stop_keyboard
from media_engine.direct_runner import run_direct_job
from polling import send_formatted_post
from scraper_common import has_post_actionable_content
from storage import (
    add_erome_profile,
    get_erome_profiles,
    get_erome_seen_ids,
    get_user_settings,
    mark_erome_seen_ids,
    remove_erome_profile,
)
from transfer_coordinator import (
    acquire_manual_direct_slot,
    finish_manual_status,
    is_direct_busy,
    is_polling_pending,
    make_direct_stage_callback,
    start_manual_status,
    update_manual_status,
)

logger = logging.getLogger(__name__)

_EROME_PENDING_KEY = "erome_pending"
_EROME_AWAIT_ADD_KEY = "erome_await_add"
_EROME_ALBUM_PENDING_KEY = "erome_album_pending"
_EROME_INCLUDE_PHOTOS_KEY = "erome_include_photos"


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
            for b_idx in range(0, len(downloaded), 10):
                if cancel_check and cancel_check():
                    break
                batch = downloaded[b_idx : b_idx + 10]
                if len(batch) == 1:
                    try:
                        await bot.send_photo(
                            chat_id=chat_id,
                            photo=io.BytesIO(batch[0]),
                            caption=caption_txt if b_idx == 0 else None,
                            parse_mode=ParseMode.HTML if b_idx == 0 else None,
                            reply_to_message_id=reply_to if b_idx == 0 else None,
                        )
                        post_sent += 1
                    except Exception as e:
                        logger.warning(f"Erome single send_photo failed: {e}")
                    continue

                media = [
                    InputMediaPhoto(
                        media=io.BytesIO(raw_b),
                        caption=caption_txt if (b_idx == 0 and i == 0) else None,
                        parse_mode=ParseMode.HTML if (b_idx == 0 and i == 0) else None,
                    )
                    for i, raw_b in enumerate(batch)
                ]
                try:
                    await bot.send_media_group(
                        chat_id=chat_id,
                        media=media,
                        reply_to_message_id=reply_to if b_idx == 0 else None,
                    )
                    post_sent += len(batch)
                except Exception as e:
                    logger.warning(f"Erome photo send_media_group failed ({e}); falling back individually.")
                    for i, raw_b in enumerate(batch):
                        try:
                            await bot.send_photo(
                                chat_id=chat_id,
                                photo=io.BytesIO(raw_b),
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

    if is_chat_busy(chat_id):
        await bot.send_message(
            chat_id,
            "<blockquote>⚠️ Scrape already running in this chat. Use /stop first.</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return {"ok": 0, "skipped": 0, "videos": 0, "cancelled": False, "busy": True}

    settings = get_user_settings(user_id)
    mode = settings["mode"]
    priority = list(settings["priority"])
    if "erome" not in priority:
        priority.append("erome")

    total_count = len(preloaded_details) if preloaded_details is not None else len(albums)
    start_scrape(chat_id)
    start_manual_status(
        chat_id,
        source=label,
        filter_label=f"{total_count} Erome album(s)",
        mode=mode,
        total_posts=total_count,
        stage="Preparing albums" if preloaded_details is not None else "Fetching albums",
    )
    status_msg = None
    cancel_fn = lambda cid=chat_id: is_scrape_cancelled(cid)
    outcome = {"outcome": "done", "done_ok": 0, "skipped": 0, "videos": 0, "error": ""}
    cancelled_flag = False

    try:
        status_msg = await bot.send_message(
            chat_id,
            f"<blockquote>⏳ Preparing <b>{total_count}</b> Erome album(s) for <b>{html.escape(label)}</b>...</blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=build_stop_keyboard(),
        )

        if preloaded_details is not None:
            details_list = list(preloaded_details)
        else:
            details_list = []
            for idx, alb in enumerate(albums, 1):
                if cancel_fn():
                    cancelled_flag = True
                    break
                update_manual_status(
                    chat_id,
                    source=label,
                    post_title=alb.get("title") or alb["url"],
                    stage=f"Scraping album {idx}/{len(albums)}",
                    current_post=idx,
                    total_posts=len(albums),
                )
                try:
                    det = await asyncio.to_thread(get_erome_post_details, alb["url"], priority=priority)
                    if (include_videos and has_post_actionable_content(det)) or (include_photos and bool(det.get("photos"))):
                        details_list.append(det)
                    else:
                        outcome["skipped"] += 1
                except Exception as e:
                    logger.warning(f"Erome album scrape failed ({alb['url']}): {e}")
                    outcome["skipped"] += 1

        if cancelled_flag:
            outcome["outcome"] = "stopped"
            await delete_message_safe(status_msg)
            await bot.send_message(
                chat_id,
                "<blockquote>🛑 <b>Stopped</b> Erome fetch.</blockquote>",
                parse_mode=ParseMode.HTML,
            )
            return {"ok": 0, "skipped": outcome["skipped"], "videos": 0, "cancelled": True}

        if not details_list:
            await delete_message_safe(status_msg)
            await bot.send_message(
                chat_id,
                f"<blockquote>⚠️ No matching media found in <b>{html.escape(label)}</b>.</blockquote>",
                parse_mode=ParseMode.HTML,
            )
            return {"ok": 0, "skipped": outcome["skipped"], "videos": 0, "cancelled": False}

        if mode == "direct":
            on_stage = make_direct_stage_callback(chat_id, kind="manual")
            if is_direct_busy() or is_polling_pending():
                update_manual_status(chat_id, stage="Queued (polling finishing)")

            delivered_ids: list[str] = []
            photos_sent = 0
            if include_photos and any(d.get("photos") for d in details_list):
                update_manual_status(chat_id, stage="Sending photos first")
                photos_sent, photo_aids = await send_erome_photos_for_posts(
                    bot,
                    chat_id,
                    details_list,
                    reply_to=reply_to,
                    cancel_check=cancel_fn,
                )
                delivered_ids.extend(photo_aids)

            video_details = [d for d in details_list if include_videos and has_post_actionable_content(d)]

            def _on_done(post_url: str, _v_ok: int, _v_skip: int) -> None:
                aid = extract_erome_album_id(post_url)
                if aid and aid not in delivered_ids:
                    delivered_ids.append(aid)

            run_res = {"posts_succeeded": 0, "posts_failed": 0, "videos_uploaded": 0, "cancelled": cancel_fn()}
            if video_details and not cancel_fn():
                async with acquire_manual_direct_slot(
                    chat_id, label=label, is_cancelled_fn=cancel_fn
                ):
                    run_res = await run_direct_job(
                        bot,
                        chat_id,
                        video_details,
                        priority,
                        label=label,
                        status_msg=status_msg,
                        reply_markup=build_stop_keyboard(),
                        cancel_check=cancel_fn,
                        on_post_done=_on_done,
                        on_status_update=on_stage,
                    )

            if username_for_seen and delivered_ids:
                mark_erome_seen_ids(username_for_seen, delivered_ids, update_checked_at=True)

            outcome["done_ok"] = int(run_res.get("posts_succeeded", 0)) or (1 if photos_sent > 0 and not video_details else 0)
            outcome["skipped"] += int(run_res.get("posts_failed", 0))
            outcome["videos"] = int(run_res.get("videos_uploaded", 0))
            cancelled_flag = bool(run_res.get("cancelled") or cancel_fn())
            await delete_message_safe(status_msg)
            if cancelled_flag:
                outcome["outcome"] = "stopped"
                await bot.send_message(
                    chat_id,
                    f"<blockquote>🛑 <b>Stopped</b> • {photos_sent} photo(s), {outcome['videos']} video(s) uploaded.</blockquote>",
                    parse_mode=ParseMode.HTML,
                )
            elif len(details_list) > 1 or (photos_sent > 0 and not video_details):
                await bot.send_message(
                    chat_id,
                    (
                        f"<blockquote>✅ <b>{html.escape(label)}</b> complete\n"
                        f"Albums: <b>{len(delivered_ids)}/{len(details_list)}</b> • Photos: <b>{photos_sent}</b> • Videos: <b>{outcome['videos']}</b></blockquote>"
                    ),
                    parse_mode=ParseMode.HTML,
                )
        else:
            delivered_ids = []
            for idx, det in enumerate(details_list, 1):
                if cancel_fn():
                    cancelled_flag = True
                    break
                update_manual_status(
                    chat_id,
                    source=label,
                    post_title=det.get("title") or label,
                    stage=f"Sending poster {idx}/{len(details_list)}",
                    current_post=idx,
                    total_posts=len(details_list),
                )
                await send_formatted_post(
                    bot,
                    chat_id,
                    det,
                    mode=mode,
                    reply_to_message_id=reply_to,
                )
                outcome["done_ok"] += 1
                aid = extract_erome_album_id(det.get("post_url", ""))
                if aid:
                    delivered_ids.append(aid)

            if username_for_seen and delivered_ids:
                mark_erome_seen_ids(username_for_seen, delivered_ids, update_checked_at=True)

            await delete_message_safe(status_msg)
            if cancelled_flag:
                outcome["outcome"] = "stopped"
                await bot.send_message(
                    chat_id,
                    f"<blockquote>🛑 <b>Stopped</b> • {outcome['done_ok']} poster(s) sent.</blockquote>",
                    parse_mode=ParseMode.HTML,
                )
    except asyncio.CancelledError:
        cancelled_flag = True
        outcome["outcome"] = "stopped"
        await delete_message_safe(status_msg)
        await bot.send_message(
            chat_id,
            "<blockquote>🛑 <b>Stopped</b> • Cancelled while queued.</blockquote>",
            parse_mode=ParseMode.HTML,
        )
    except Exception as e:
        outcome["outcome"] = "error"
        outcome["error"] = str(e)[:180]
        logger.exception(f"Erome profile delivery failed: {e}")
        try:
            if status_msg:
                await status_msg.edit_text(
                    f"<blockquote>❌ Error: <code>{html.escape(str(e)[:400])}</code></blockquote>",
                    parse_mode=ParseMode.HTML,
                )
        except Exception:
            pass
    finally:
        finish_manual_status(
            chat_id,
            outcome=outcome["outcome"],
            done_ok=outcome["done_ok"],
            skipped=outcome["skipped"],
            videos_uploaded=outcome["videos"],
            total_posts=len(albums),
            error=outcome["error"],
        )
        end_scrape(chat_id)

    return {
        "ok": outcome["done_ok"],
        "skipped": outcome["skipped"],
        "videos": outcome["videos"],
        "cancelled": cancelled_flag,
    }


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
    if is_chat_busy(chat_id):
        await msg.reply_text(
            "<blockquote>⚠️ Scrape already running in this chat. Use /stop first.</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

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

    if data.startswith("er:tph:"):
        new_val = not _get_include_photos(context)
        context.user_data[_EROME_INCLUDE_PHOTOS_KEY] = new_val
        if data.endswith(":pf"):
            await query.edit_message_reply_markup(reply_markup=_profile_filter_keyboard(new_val))
        else:
            txt, kb = _hub_text_and_keyboard(new_val)
            await query.edit_message_text(txt, parse_mode=ParseMode.HTML, reply_markup=kb)
        return

    if data.startswith("er:alb:"):
        choice = data.split(":")[-1]
        alb_pend = context.user_data.pop(_EROME_ALBUM_PENDING_KEY, None)
        if not alb_pend:
            await query.edit_message_text("<blockquote>⚠️ Session expired. Paste album URL again.</blockquote>", parse_mode=ParseMode.HTML)
            return
        details = alb_pend["details"]
        reply_to = alb_pend.get("reply_to")
        await delete_message_safe(query.message)
        await _deliver_erome_albums(
            context.bot,
            query.message.chat_id,
            user.id,
            [],
            label=details.get("title") or details.get("post_url") or "Erome Album",
            reply_to=reply_to,
            include_photos=(choice in ("both", "pic")),
            include_videos=(choice in ("both", "vid")),
            preloaded_details=[details],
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
