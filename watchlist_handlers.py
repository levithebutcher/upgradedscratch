# watchlist_handlers.py
# ---------------------------------------------------------------
# Admin-only English button-driven /watch hub for the 6 model/KVS sites:
#   HornySapiens, ViralXXXPorn, X-Video.tube, LeakedZone, RipCams, ThotChicks
# Features:
#   - 2x3 site picker + [Following (N)] + [Cancel]
#   - Per-site menu: [Search] -> [Search Model | Search Videos]
#                    [Add by URL] (auto-detects model profile vs single video)
#                    [Following (n)] (Bot API 10.5 Rich Message list + Fetch/Unfollow)
#   - Search Videos UX: send keyword FIRST -> show match count -> pick limit (5/10/All/Custom)
#   - Full transfer_coordinator locking + working Stop button + per-post sent tracking
#   - Respects user's saved Mode 1 (rich card) & Mode 2 (direct download + upload)
#   - Auto-alerts routed to Models Watchlist forum topic (POLL_WATCHLIST_THREAD_ID)
# ---------------------------------------------------------------

import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
import html
import logging
import re
import uuid

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ParseMode
from telegram.ext import ContextTypes

from config import OWNER_ID, POLL_FORUM_CHAT_ID, POLL_WATCHLIST_THREAD_ID, is_admin
from flood_guard import send_message_safe
from forum_handlers import end_scrape, is_chat_busy, is_scrape_cancelled, start_scrape
from keyboards import build_stop_keyboard
from media_engine.direct_runner import run_direct_job
from rich_messages import (
    SHORT_TO_SITE_KEY,
    SITE_SHORT_CODES,
    format_watchlist_rich_markdown,
    group_watchlist_items,
    send_rich_message_with_id,
)
from storage import (
    add_watchlist_item,
    clear_watchlist_job_checkpoints,
    extract_wl_media_id,
    get_user_settings,
    get_watchlist,
    is_post_sent,
    is_watchlist_duplicate,
    list_watchlist_job_checkpoints,
    mark_post_sent,
    normalize_wl_title,
    record_watchlist_fingerprint,
    remove_watchlist_item,
    remove_watchlist_job_checkpoint,
    save_watchlist_job_checkpoint,
    update_watchlist_item_health,
)
from time_filters import parse_iso_to_ist
from transfer_coordinator import (
    acquire_direct_slot,
    acquire_manual_direct_slot,
    register_poll_cancel,
    unregister_poll_cancel,
)
from watchlist_adapters import (
    SORT_LABELS,
    WATCHLIST_SITES,
    WATCHLIST_SITE_ORDER,
    compute_head_hash,
    detect_watchlist_site_key,
    get_watchlist_model_inventory,
    get_watchlist_model_posts,
    get_watchlist_model_range,
    get_watchlist_post_details,
    is_watchlist_video_url,
    search_watchlist_models,
    search_watchlist_videos,
)

logger = logging.getLogger(__name__)

_CACHE_MAX = 100


def _stable_key(prefix: str, raw: str) -> str:
    digest = hashlib.md5(raw.encode("utf-8", errors="ignore")).hexdigest()[:10]
    return f"{prefix}:{digest}"


def _put_cache(context: ContextTypes.DEFAULT_TYPE, bucket: str, key: str, value: dict) -> None:
    store = context.bot_data.setdefault(bucket, {})
    store[key] = value
    while len(store) > _CACHE_MAX:
        oldest = next(iter(store))
        store.pop(oldest, None)


def _resolve_watchlist_thread_id(target_chat_id: int | str) -> int | None:
    if not POLL_FORUM_CHAT_ID or str(target_chat_id) != str(POLL_FORUM_CHAT_ID):
        return None
    try:
        tid = int(POLL_WATCHLIST_THREAD_ID)
        return tid if tid > 0 else None
    except (TypeError, ValueError):
        return None


def _clear_watch_input(context: ContextTypes.DEFAULT_TYPE | None) -> None:
    if context is not None and getattr(context, "user_data", None) is not None:
        context.user_data.pop("awaiting_watch", None)


def _site_label(sk: str) -> str:
    return WATCHLIST_SITES.get(sk, {}).get("label", sk)


def _site_emoji(sk: str) -> str:
    return WATCHLIST_SITES.get(sk, {}).get("emoji", "👁")


def _main_text(items: list[dict]) -> str:
    return (
        f"<blockquote>👁 <b>Model Watchlist</b>\n"
        f"Total following: <b>{len(items)}</b>\n"
        f"Select a site to search models, search videos, or add by URL.</blockquote>"
    )


def _main_keyboard(items: list[dict]) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = [
        [InlineKeyboardButton(f"🔎 Search Creator (All {len(WATCHLIST_SITE_ORDER)} Sites)", callback_data="wl:sall")]
    ]
    btns = [
        InlineKeyboardButton(f"{_site_emoji(sk)} {_site_label(sk)}", callback_data=f"wl:site:{sk}")
        for sk in WATCHLIST_SITE_ORDER
    ]
    for i in range(0, len(btns), 2):
        rows.append(btns[i : i + 2])
    rows.append([
        InlineKeyboardButton(f"📋 Following ({len(items)})", callback_data="wl:list:all"),
        InlineKeyboardButton("❌ Cancel", callback_data="wl:close"),
    ])
    return InlineKeyboardMarkup(rows)


def _multi_search_keyboard(mk: str, entry: dict) -> InlineKeyboardMarkup:
    matches = entry.get("matches") or []
    sel = set(entry.get("selected") or [])
    rows: list[list[InlineKeyboardButton]] = []
    for idx, m in enumerate(matches):
        sk = m["site_key"]
        mark = "☑️" if idx in sel else "⬜"
        rows.append([
            InlineKeyboardButton(
                f"{mark} {_site_emoji(sk)} {_site_label(sk)} — {m['label'][:20]}",
                callback_data=f"wl:mtog:{mk}:{idx}",
            )
        ])
    rows.append([
        InlineKeyboardButton(f"➕ Follow Selected ({len(sel)})", callback_data=f"wl:mfol:{mk}:sel"),
        InlineKeyboardButton(f"⚡ Follow All ({len(matches)})", callback_data=f"wl:mfol:{mk}:all"),
    ])
    rows.append([InlineKeyboardButton("🔙 Back", callback_data="wl:home")])
    return InlineKeyboardMarkup(rows)


def _site_text(sk: str, count: int) -> str:
    return (
        f"<blockquote>{_site_emoji(sk)} <b>{html.escape(_site_label(sk))}</b>\n"
        f"Following on this site: <b>{count}</b></blockquote>"
    )


def _site_keyboard(sk: str, count: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🔎 Search", callback_data=f"wl:smenu:{sk}"),
            InlineKeyboardButton("🔗 Add by URL", callback_data=f"wl:url:{sk}"),
        ],
        [
            InlineKeyboardButton("🔙 Back", callback_data="wl:home"),
            InlineKeyboardButton(f"📋 Following ({count})", callback_data=f"wl:list:{sk}"),
        ],
    ])


def _search_menu_keyboard(sk: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("👤 Search Model", callback_data=f"wl:smod:{sk}"),
            InlineKeyboardButton("🌐 Search Videos", callback_data=f"wl:svid:{sk}"),
        ],
        [InlineKeyboardButton("🔙 Back", callback_data=f"wl:site:{sk}")],
    ])


def _model_action_keyboard(ck: str, sk: str, is_followed: bool = False) -> InlineKeyboardMarkup:
    fol_btn = (
        InlineKeyboardButton("🗑 Unfollow", callback_data=f"wl:unfol:{ck}")
        if is_followed
        else InlineKeyboardButton("➕ Follow (Auto)", callback_data=f"wl:add:{ck}")
    )
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton(SORT_LABELS["newest"], callback_data=f"wl:flt:{ck}:newest"),
            InlineKeyboardButton(SORT_LABELS["views"], callback_data=f"wl:flt:{ck}:views"),
        ],
        [
            InlineKeyboardButton(SORT_LABELS["longest"], callback_data=f"wl:flt:{ck}:longest"),
            InlineKeyboardButton(SORT_LABELS["oldest"], callback_data=f"wl:flt:{ck}:oldest"),
        ],
        [
            fol_btn,
            InlineKeyboardButton("🔙 Back", callback_data=f"wl:site:{sk}"),
        ],
    ])


def _is_model_followed(site_key: str, url: str) -> bool:
    u_low = str(url or "").strip().rstrip("/").lower()
    return any(
        it["site_key"] == site_key and it["url"].strip().rstrip("/").lower() == u_low
        for it in get_watchlist()
    )


def _format_health_badge(it: dict) -> str:
    err = (it.get("last_error") or "").strip()
    if err:
        return f"⚠️ {err[:22]}"
    chk = it.get("last_checked_at") or ""
    if not chk:
        return "🆕 pending"
    dt = parse_iso_to_ist(chk)
    if not dt:
        return "✅"
    mins = max(0, int((datetime.now(dt.tzinfo) - dt).total_seconds() // 60))
    if mins < 60:
        return f"✅ {mins}m ago"
    hrs = mins // 60
    return f"✅ {hrs}h ago" if hrs < 48 else f"✅ {hrs // 24}d ago"


def _parse_range_input(raw: str) -> tuple[int, int, int | None] | None:
    s = (raw or "").strip().lower()
    m_p = re.fullmatch(r"p\s*(\d+)", s)
    if m_p:
        pg = max(1, min(500, int(m_p.group(1))))
        return (1, 60, pg)
    m_rng = re.fullmatch(r"(\d+)\s*[-:]\s*(\d+)", s)
    if m_rng:
        a, b = int(m_rng.group(1)), int(m_rng.group(2))
        if a >= 1 and b >= a:
            return (a, min(a + 99, b), None)
    if s.isdigit() and int(s) >= 1:
        return (1, min(100, int(s)), None)
    return None


def _result_limit_keyboard(cache_key: str, total: int, back_cb: str) -> InlineKeyboardMarkup:
    btns: list[InlineKeyboardButton] = []
    for n in (5, 10, 20):
        if total >= n:
            btns.append(InlineKeyboardButton(f"Top {n}", callback_data=f"wl:send:{cache_key}:{n}"))
    btns.append(InlineKeyboardButton(f"All ({total})", callback_data=f"wl:send:{cache_key}:{total}"))
    rows: list[list[InlineKeyboardButton]] = [btns[i : i + 3] for i in range(0, len(btns), 3)]
    rows.append([
        InlineKeyboardButton("Custom N", callback_data=f"wl:send:{cache_key}:custom"),
        InlineKeyboardButton("🔙 Back", callback_data=back_cb),
    ])
    return InlineKeyboardMarkup(rows)


async def _delete_msg_quiet(bot, chat_id: int | str | None, msg_id: int | None) -> None:
    if not chat_id or not msg_id:
        return
    try:
        await bot.delete_message(chat_id=chat_id, message_id=msg_id)
    except Exception:
        pass


async def _edit_card_or_reply(
    bot,
    msg,
    card_chat_id: int | str | None,
    card_msg_id: int | None,
    text: str,
    *,
    reply_markup: InlineKeyboardMarkup | None = None,
):
    """Edit the existing single /watch card in-place, falling back to reply_text."""
    if card_chat_id and card_msg_id:
        try:
            edited = await bot.edit_message_text(
                chat_id=card_chat_id,
                message_id=card_msg_id,
                text=text,
                parse_mode=ParseMode.HTML,
                reply_markup=reply_markup,
            )
            if edited is True:
                class _MsgRef:
                    def __init__(self, cid, mid):
                        self.chat_id = cid
                        self.message_id = mid
                    async def edit_text(self, t, **kw):
                        return await bot.edit_message_text(chat_id=self.chat_id, message_id=self.message_id, text=t, **kw)
                    async def delete(self):
                        return await _delete_msg_quiet(bot, self.chat_id, self.message_id)
                return _MsgRef(card_chat_id, card_msg_id)
            return edited
        except Exception:
            pass
    return await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=reply_markup)


async def _deliver_watchlist_posts(
    bot,
    chat_id: int | str,
    posts: list[dict],
    user_id: int,
    *,
    title: str,
    site_label: str,
    site_key: str = "",
    model_name: str = "",
    message_thread_id: int | None = None,
    is_polling: bool = False,
    suppress_summary: bool = False,
    model_cache_key: str | None = None,
) -> dict:
    """
    Deliver watchlist posts respecting user's saved Mode 1 (card) or Mode 2 (download+upload).
    - Videos go to `message_thread_id` (e.g. Models Watchlist topic 1066).
    - Progress bar & final completion card go to General (thread=None) when inside POLL_FORUM_CHAT_ID.
    - Isolated 3-layer Watchlist dedup (media_id -> title -> duration+title) runs before upload.
    """
    empty_res = {"delivered": 0, "done_urls": set(), "dups_skipped": 0, "link_only": 0}
    if not posts:
        return empty_res
    settings = get_user_settings(user_id)
    mode = settings.get("mode", "link")
    priority = list(settings.get("priority") or ["streamtape", "streamfiles", "vidara", "lplaygo"])
    # Ensure dedicated watchlist provider keys are always accepted by staging.order_priority_groups()
    # even when user_settings.json has an older saved priority list.
    for _wl_prov in ("xvideotube", "leakedzone", "thotplay", "livecamrips", "dataraid", "uqload", "embed", "direct_mp4"):
        if _wl_prov not in priority:
            priority.append(_wl_prov)
    video_tkw = {"message_thread_id": message_thread_id} if message_thread_id else {}
    in_forum_group = bool(POLL_FORUM_CHAT_ID and str(chat_id) == str(POLL_FORUM_CHAT_ID))
    notif_tkw = {} if in_forum_group else video_tkw

    if mode == "direct" and not is_polling and isinstance(chat_id, int) and is_chat_busy(chat_id):
        try:
            await bot.send_message(
                chat_id=chat_id,
                text="<blockquote>⚠️ Another scrape/upload is already running in this chat. Use /stop first.</blockquote>",
                parse_mode=ParseMode.HTML,
                **notif_tkw,
            )
        except Exception:
            pass
        return empty_res

    details_list: list[dict] = []
    fallback_links: list[dict] = []
    done_urls: set[str] = set()
    dups_skipped = 0
    batch_ids: set[str] = set()
    batch_entries: list[dict] = []
    norm_m = re.sub(r"[^a-z0-9]+", "", str(model_name or "").lower())

    for p in posts:
        sk_eff = site_key or detect_watchlist_site_key(p["url"]) or ""
        try:
            det = await asyncio.to_thread(
                get_watchlist_post_details,
                p["url"],
                priority,
                p.get("forum_name") or site_label,
                p.get("dt_ist"),
            )
            dur_s = int(det.get("duration_s") or p.get("duration_s") or 0)
            eff_title = det.get("title") or p.get("title") or ""
            if is_polling:
                dup_layer = is_watchlist_duplicate(
                    sk_eff,
                    p["url"],
                    eff_title,
                    model_name=model_name,
                    duration_s=dur_s,
                    extra_ids=batch_ids,
                    extra_entries=batch_entries,
                )
                if dup_layer:
                    dups_skipped += 1
                    done_urls.add(p["url"])
                    logger.info(
                        "Watchlist [%s]: skipped dup (%s) '%s'",
                        sk_eff,
                        dup_layer,
                        eff_title[:80],
                    )
                    continue
                mid = extract_wl_media_id(sk_eff, p["url"])
                if mid:
                    batch_ids.add(mid)
                norm_t = normalize_wl_title(eff_title, model_name)
                if norm_t or dur_s > 0:
                    batch_entries.append({"t": norm_t[:140], "m": norm_m[:40], "d": dur_s})
            det["_wl_orig_url"] = p["url"]
            det["_wl_site_key"] = sk_eff
            det["_wl_model_name"] = model_name
            det["_wl_duration_s"] = dur_s
            if det.get("all_grouped"):
                det.setdefault("post_url", p["url"])
                details_list.append(det)
            else:
                # Preserve parsed date/time on fallback link card too
                p_copy = dict(p)
                if det.get("date_str"):
                    p_copy["date_str"] = det["date_str"]
                if det.get("time_str"):
                    p_copy["time_str"] = det["time_str"]
                p_copy["_wl_site_key"] = sk_eff
                p_copy["_wl_duration_s"] = dur_s
                if det.get("title"):
                    p_copy["title"] = det["title"]
                fallback_links.append(p_copy)
        except Exception as e:
            logger.debug(f"Watchlist details fetch failed ({p['url']}): {e}")
            fallback_links.append(p)

    det_by_url = {str(d.get("post_url") or ""): d for d in details_list}
    delivered = 0
    link_only = 0
    summary_text: str | None = None

    def _mark_cb(post_url: str, *_args) -> None:
        det_ref = det_by_url.get(str(post_url or ""))
        orig = str((det_ref or {}).get("_wl_orig_url") or post_url or "")
        if orig:
            done_urls.add(orig)
        if det_ref and is_polling:
            record_watchlist_fingerprint(
                det_ref.get("_wl_site_key") or site_key,
                orig,
                det_ref.get("title") or "",
                model_name=det_ref.get("_wl_model_name") or model_name,
                duration_s=int(det_ref.get("_wl_duration_s") or 0),
            )

    if details_list:
        if mode == "direct":
            status_msg = None
            was_stopped = False
            sent_n = 0
            vids_n = 0
            skip_n = 0

            async def _run_direct(cancel_fn) -> dict:
                nonlocal status_msg
                try:
                    # Progress bar goes to General (notif_tkw), NOT the video topic!
                    status_msg = await bot.send_message(
                        chat_id=chat_id,
                        text=(
                            f"<blockquote>⚡ <b>{html.escape(site_label)}</b>: {html.escape(title)}\n"
                            f"Preparing <b>{len(details_list)}</b> video(s) for upload...</blockquote>"
                        ),
                        parse_mode=ParseMode.HTML,
                        reply_markup=build_stop_keyboard("pstop" if is_polling else "fstop"),
                        **notif_tkw,
                    )
                except Exception as e:
                    logger.debug(f"Watchlist status_msg send failed: {e}")
                return await run_direct_job(
                    bot,
                    chat_id,
                    details_list,
                    priority,
                    label=f"{site_label}: {title}",
                    status_msg=status_msg,
                    reply_markup=build_stop_keyboard("pstop" if is_polling else "fstop"),
                    cancel_check=cancel_fn,
                    # Only record delivered or user-skipped posts — never block transient failures permanently.
                    on_post_done=_mark_cb,
                    on_user_skip=lambda u: _mark_cb(u, 0, 0),
                    message_thread_id=message_thread_id,
                )

            if is_polling:
                cancel_ev = asyncio.Event()
                register_poll_cancel(cancel_ev, chat_id)
                try:
                    async with acquire_direct_slot(
                        kind="polling",
                        chat_id=chat_id,
                        label=f"Watchlist: {site_label}",
                        cancel_event=cancel_ev,
                    ):
                        res = await _run_direct(cancel_ev.is_set)
                except asyncio.CancelledError:
                    res = {"posts_succeeded": 0, "videos_uploaded": 0, "videos_skipped": 0, "cancelled": True}
                finally:
                    unregister_poll_cancel(cancel_ev)
            else:
                if isinstance(chat_id, int):
                    start_scrape(chat_id)
                cancel_fn = (lambda: is_scrape_cancelled(chat_id)) if isinstance(chat_id, int) else (lambda: False)
                try:
                    async with acquire_manual_direct_slot(
                        chat_id,
                        label=f"Watchlist: {site_label}",
                        is_cancelled_fn=cancel_fn,
                    ):
                        res = await _run_direct(cancel_fn)
                except asyncio.CancelledError:
                    res = {"posts_succeeded": 0, "videos_uploaded": 0, "videos_skipped": 0, "cancelled": True}
                finally:
                    if isinstance(chat_id, int):
                        end_scrape(chat_id)

            sent_n = int(res.get("posts_succeeded", 0) or 0)
            vids_n = int(res.get("videos_uploaded", 0) or 0)
            skip_n = int(res.get("videos_skipped", 0) or 0)
            was_stopped = bool(res.get("cancelled", False))
            delivered += sent_n
            if status_msg is not None:
                try:
                    await status_msg.delete()
                except Exception:
                    pass
            if not suppress_summary:
                head = "🛑 <b>Watchlist Upload Stopped</b>" if was_stopped else "✅ <b>Watchlist Upload Complete</b>"
                skip_part = f" • Skipped: <code>{skip_n}</code>" if skip_n else ""
                dup_part = f" • Dup: <code>{dups_skipped}</code>" if dups_skipped else ""
                summary_text = (
                    f"<blockquote>{head}\n"
                    f"📂 <b>{html.escape(site_label)}</b> • <code>{html.escape(title[:60])}</code>\n"
                    f"📊 Posts: <code>{sent_n}/{len(details_list)}</code> • Videos: <code>{vids_n}</code>{skip_part}{dup_part}</blockquote>"
                )
        else:
            # Lazy import avoids polling <-> watchlist_handlers circular import
            from polling import send_formatted_post
            for det in details_list:
                try:
                    await send_formatted_post(
                        bot,
                        chat_id,
                        det,
                        mode=mode,
                        message_thread_id=message_thread_id,
                    )
                    delivered += 1
                    _mark_cb(det.get("post_url", ""))
                except Exception as e:
                    logger.warning(f"Watchlist Mode 1 send failed: {e}")
                    fallback_links.append({
                        "title": det.get("title") or "Video",
                        "url": det.get("_wl_orig_url") or det.get("post_url") or "",
                        "date_str": det.get("date_str"),
                        "time_str": det.get("time_str"),
                    })
            if not suppress_summary:
                dup_part = f" • Dup: <code>{dups_skipped}</code>" if dups_skipped else ""
                summary_text = (
                    f"<blockquote>✅ <b>Watchlist Job Complete</b>\n"
                    f"📂 <b>{html.escape(site_label)}</b> • <code>{html.escape(title[:60])}</code>\n"
                    f"📊 Posts: <code>{delivered}/{len(details_list)}</code>{dup_part}</blockquote>"
                )

    if fallback_links:
        lines = [f"<blockquote>👁 <b>{html.escape(title)}</b> • <code>{html.escape(site_label)}</code>"]
        for i, p in enumerate(fallback_links[:10], 1):
            u = html.escape(p["url"], quote=True)
            t = html.escape((p.get("title") or "Video")[:90])
            dt_bits = [x for x in (p.get("date_str"), p.get("time_str")) if x]
            dt_suffix = f"\n   📅 <code>{' • '.join(dt_bits)}</code>" if dt_bits else ""
            lines.append(f"{i}. <a href=\"{u}\">{t}</a>{dt_suffix}")
        lines.append("<i>Direct stream not found — opened as links.</i></blockquote>")
        try:
            await bot.send_message(
                chat_id=chat_id,
                text="\n".join(lines),
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
                **video_tkw,
            )
            link_only = len(fallback_links[:10])
            delivered += link_only
            for p in fallback_links[:10]:
                if p.get("url"):
                    done_urls.add(p["url"])
                    if is_polling:
                        record_watchlist_fingerprint(
                            p.get("_wl_site_key") or site_key,
                            p["url"],
                            p.get("title") or "",
                            model_name=model_name,
                            duration_s=int(p.get("_wl_duration_s") or 0),
                        )
        except Exception as e:
            logger.warning(f"Watchlist fallback send failed: {e}")

    if not summary_text and not suppress_summary and fallback_links:
        dup_part = f" • Dup: <code>{dups_skipped}</code>" if dups_skipped else ""
        summary_text = (
            f"<blockquote>✅ <b>Watchlist Job Complete</b>\n"
            f"📂 <b>{html.escape(site_label)}</b> • <code>{html.escape(title[:60])}</code>\n"
            f"🔗 Links: <code>{link_only}</code>{dup_part}</blockquote>"
        )

    if summary_text:
        summary_kb = None
        if not is_polling:
            kb_rows: list[list[InlineKeyboardButton]] = []
            if model_cache_key:
                kb_rows.append([InlineKeyboardButton(f"🔁 Back to {title[:22]}", callback_data=f"wl:mpick:{model_cache_key}")])
            kb_rows.append([
                InlineKeyboardButton("🏠 /watch", callback_data="wl:home"),
                InlineKeyboardButton("✖ Close", callback_data="wl:close"),
            ])
            summary_kb = InlineKeyboardMarkup(kb_rows)
        try:
            await send_message_safe(
                bot,
                chat_id=chat_id,
                text=summary_text,
                parse_mode=ParseMode.HTML,
                reply_markup=summary_kb,
                **notif_tkw,
            )
        except Exception as e:
            logger.debug(f"Watchlist completion card failed: {e}")

    return {
        "delivered": delivered,
        "done_urls": done_urls,
        "dups_skipped": dups_skipped,
        "link_only": link_only,
    }


async def _send_ephemeral_toast(
    bot,
    chat_id: int | str,
    text: str,
    *,
    delay_s: float = 4.0,
    thread_id: int | None = None,
) -> None:
    """Send a temporary HTML toast message that auto-deletes after delay_s seconds."""
    tkw = {"message_thread_id": thread_id} if thread_id else {}
    try:
        m = await bot.send_message(
            chat_id=chat_id,
            text=text,
            parse_mode=ParseMode.HTML,
            disable_web_page_preview=True,
            **tkw,
        )
    except Exception:
        return
    mid = getattr(m, "message_id", None)
    if not mid:
        return

    async def _del_later() -> None:
        await asyncio.sleep(delay_s)
        await _delete_msg_quiet(bot, chat_id, mid)

    try:
        asyncio.create_task(_del_later())
    except Exception:
        pass


def _schedule_rich_card_autodelete(
    bot,
    context: ContextTypes.DEFAULT_TYPE,
    chat_id: int | str,
    card_msg_id: int | None,
    *,
    delay_s: float = 60.0,
) -> None:
    """Auto-delete a Rich Text /watch Following card after delay_s seconds if still active."""
    if not card_msg_id:
        return

    async def _auto_del() -> None:
        await asyncio.sleep(delay_s)
        await _delete_msg_quiet(bot, chat_id, card_msg_id)
        ud = getattr(context, "user_data", None)
        if isinstance(ud, dict):
            pend = ud.get("awaiting_watch")
            if isinstance(pend, dict) and pend.get("kind") == "following_cmd" and pend.get("card_msg_id") == card_msg_id:
                ud.pop("awaiting_watch", None)

    try:
        asyncio.create_task(_auto_del())
    except Exception:
        pass


def _resolve_following_targets(
    arg: str,
    items_list: list[dict],
    groups: list[dict] | None = None,
) -> list[dict]:
    """Parse group indices (1 3, 1-3), optional site codes (1 lc), 'all', or name fragments."""
    raw = (arg or "").strip().lower()
    if not raw or not items_list:
        return []
    if raw == "all":
        return list(items_list)

    grp_list = groups if groups is not None else group_watchlist_items(items_list)
    tokens = [t.strip() for t in re.split(r"[\s,]+", raw) if t.strip()]

    idx_set: list[int] = []
    site_filter: set[str] = set()
    name_tokens: list[str] = []

    for tok in tokens:
        m_rng = re.fullmatch(r"(\d+)\s*[-:]\s*(\d+)", tok)
        if m_rng:
            a, b = int(m_rng.group(1)), int(m_rng.group(2))
            lo, hi = min(a, b), max(a, b)
            for idx in range(max(1, lo), min(len(grp_list), hi) + 1):
                if idx not in idx_set:
                    idx_set.append(idx)
            continue
        if tok.isdigit():
            idx = int(tok)
            if 1 <= idx <= len(grp_list) and idx not in idx_set:
                idx_set.append(idx)
            continue
        if tok in SHORT_TO_SITE_KEY:
            site_filter.add(SHORT_TO_SITE_KEY[tok])
            continue
        name_tokens.append(tok)

    chosen: list[dict] = []
    seen_ids: set[str] = set()

    def _add(it: dict) -> None:
        if site_filter and it.get("site_key") not in site_filter:
            return
        wid = str(it.get("id") or it.get("url") or "")
        if wid not in seen_ids:
            seen_ids.add(wid)
            chosen.append(it)

    if idx_set:
        for idx in idx_set:
            for it in grp_list[idx - 1]["entries"]:
                _add(it)
    if name_tokens:
        for tok in name_tokens:
            for it in items_list:
                if tok in str(it.get("label") or "").lower() or tok in _site_label(it.get("site_key", "")).lower():
                    _add(it)
    elif not idx_set and site_filter:
        for it in items_list:
            _add(it)
    return chosen


async def _show_following_rich(chat_id: int | str, context: ContextTypes.DEFAULT_TYPE, scope_sk: str) -> None:
    ud = getattr(context, "user_data", None)
    if isinstance(ud, dict):
        old_p = ud.get("awaiting_watch")
        if isinstance(old_p, dict) and old_p.get("kind") == "following_cmd":
            await _delete_msg_quiet(context.bot, old_p.get("card_chat_id"), old_p.get("card_msg_id"))

    all_items = get_watchlist()
    if scope_sk == "all":
        filtered = all_items
        counts = [
            (f"{_site_emoji(sk)} {_site_label(sk)}", sum(1 for it in all_items if it["site_key"] == sk))
            for sk in WATCHLIST_SITE_ORDER
        ]
    else:
        filtered = [it for it in all_items if it["site_key"] == scope_sk]
        counts = [(f"{_site_emoji(scope_sk)} {_site_label(scope_sk)}", len(filtered))]

    groups = group_watchlist_items(filtered)
    if scope_sk == "all":
        if len(groups) == len(filtered):
            title = f"Followed Creators ({len(filtered)})"
        else:
            title = f"Followed Creators ({len(groups)} models • {len(filtered)} links)"
    else:
        title = f"{_site_label(scope_sk)} — Followed ({len(filtered)})"

    enriched = [
        {**it, "site_label": f"{_site_emoji(it['site_key'])} {_site_label(it['site_key'])}"}
        for it in filtered
    ]
    md = format_watchlist_rich_markdown(title, counts, enriched)

    fallback_lines = [f"<blockquote>📋 <b>{html.escape(title)}</b>"]
    if groups:
        for i, grp in enumerate(groups[:25], 1):
            badges = " • ".join(
                f"<a href=\"{html.escape(it['url'], quote=True)}\">{SITE_SHORT_CODES.get(it['site_key'], (it['site_key'][:2].upper(), ''))[0]}</a>"
                for it in grp["entries"]
            )
            cnt_v = grp.get("total_count") or 0
            cnt_s = str(cnt_v) if cnt_v > 0 else "-"
            fallback_lines.append(
                f"{i}. <b>{html.escape(grp['label'][:20])}</b> | {badges} | <b>{cnt_s}</b>"
            )
        fallback_lines.append(
            "\n<i>Cmds: <code>1 3</code> / <code>1-3</code> / <code>1 lc</code> / name • <code>all</code> • <code>del 1 3</code> • <code>cancel</code> (60s)</i>"
        )
    else:
        fallback_lines.append("<i>No followed models yet.</i>")
    fallback_lines.append("</blockquote>")

    sent_rich, card_msg_id = await send_rich_message_with_id(context.bot, chat_id, md)
    if not sent_rich:
        sent_msg = await context.bot.send_message(
            chat_id=chat_id,
            text="\n".join(fallback_lines),
            parse_mode=ParseMode.HTML,
            disable_web_page_preview=True,
        )
        card_msg_id = getattr(sent_msg, "message_id", None)

    if isinstance(ud, dict):
        ud["awaiting_watch"] = {
            "kind": "following_cmd",
            "scope_sk": scope_sk,
            "items": filtered,
            "groups": groups,
            "card_chat_id": chat_id,
            "card_msg_id": card_msg_id,
        }
    _schedule_rich_card_autodelete(context.bot, context, chat_id, card_msg_id, delay_s=60.0)


def _model_cutoff_dt(it: dict):
    """Return cutoff IST datetime = max(today 00:00 IST, last_new_dt) - 2m buffer."""
    ist = timezone(timedelta(hours=5, minutes=30))
    today_floor = datetime.now(ist).replace(hour=0, minute=0, second=0, microsecond=0)
    cands = [today_floor]
    last_dt = parse_iso_to_ist(it.get("last_new_dt") or "")
    if last_dt is not None:
        cands.append(last_dt)
    return max(cands) - timedelta(minutes=2)


async def _poll_single_watchlist_item(
    bot,
    target_chat_id: int | str,
    it: dict,
    *,
    thread_id: int | None,
    uid: int,
    suppress_summary: bool = True,
    pre_posts: list[dict] | None = None,
    fetch_err: str | None = None,
) -> dict:
    """Date-wise incremental poll for one followed model (no baseline URL marking required)."""
    sk = it["site_key"]
    murl = it["url"]
    mlabel = it["label"]

    if fetch_err:
        update_watchlist_item_health(it["id"], last_error=fetch_err)
        return {"sent": 0, "found": 0, "dups": 0, "links": 0, "error": fetch_err}

    posts = pre_posts
    if posts is None:
        try:
            posts = await asyncio.to_thread(get_watchlist_model_posts, sk, murl, 12, sort_key="newest")
        except Exception as e:
            err_s = str(e)[:120]
            logger.warning(f"Watchlist fetch failed ({sk} {mlabel}): {err_s}")
            update_watchlist_item_health(it["id"], last_error=err_s)
            return {"sent": 0, "found": 0, "dups": 0, "links": 0, "error": err_s}

    if not posts:
        update_watchlist_item_health(it["id"], last_error="")
        return {"sent": 0, "found": 0, "dups": 0, "links": 0, "error": ""}

    new_hash = compute_head_hash(posts)
    if it.get("head_hash") and new_hash == it.get("head_hash"):
        update_watchlist_item_health(it["id"], last_error="", head_hash=new_hash)
        return {"sent": 0, "found": 0, "dups": 0, "links": 0, "error": ""}

    cutoff_dt = _model_cutoff_dt(it)
    is_first_poll = not it.get("head_hash") and not it.get("last_new_dt")
    dups_skipped = 0
    new_posts: list[dict] = []
    max_dt_seen = None
    detail_checked = 0
    undated_count = 0
    saw_unseen_undated = False

    for p in posts:
        key = f"wl:{sk}:{p['url']}"
        if is_post_sent(key):
            if saw_unseen_undated:
                # Reached previously sent watermark on an undated feed; stop before old backlog
                break
            continue

        p_dt = p.get("dt_ist")
        if p_dt is None and detail_checked < 12:
            detail_checked += 1
            try:
                det = await asyncio.to_thread(get_watchlist_post_details, p["url"])
                p_dt = det.get("dt_ist")
                if p_dt is not None:
                    p["dt_ist"] = p_dt
                if det.get("duration_s") and not p.get("duration_s"):
                    p["duration_s"] = det["duration_s"]
            except Exception:
                pass

        if p_dt is not None:
            if p_dt <= cutoff_dt:
                # Date-wise early stop: older than today's 00:00 IST / last-new anchor
                break
            if max_dt_seen is None or p_dt > max_dt_seen:
                max_dt_seen = p_dt
        else:
            undated_count += 1
            if is_first_poll and undated_count > 2:
                # One-time first-poll cap for sites with no dates: max 2 latest videos once
                break
            saw_unseen_undated = True

        dup_layer = is_watchlist_duplicate(sk, p["url"], p.get("title", ""), model_name=mlabel)
        if dup_layer:
            dups_skipped += 1
            mark_post_sent(key)
            logger.info("Watchlist [%s]: skipped dup (%s) '%s'", sk, dup_layer, (p.get("title") or "")[:80])
            continue
        new_posts.append(p)

    if not new_posts and not it.get("head_hash") and not it.get("last_new_dt"):
        # One-time first-poll fallback: if 0 posts today, deliver latest 2 unseen videos once
        for p in posts[:2]:
            key = f"wl:{sk}:{p['url']}"
            if not is_post_sent(key):
                new_posts.append(p)

    if not new_posts:
        update_watchlist_item_health(
            it["id"],
            last_new_dt=max_dt_seen.isoformat() if max_dt_seen else None,
            last_error="",
            head_hash=new_hash,
            post_count=len(posts) if not it.get("post_count") else None,
        )
        return {"sent": 0, "found": 0, "dups": dups_skipped, "links": 0, "error": ""}

    batch = list(new_posts)
    batch.reverse()  # Oldest -> newest chronological order
    res = await _deliver_watchlist_posts(
        bot,
        target_chat_id,
        batch,
        uid,
        title=mlabel,
        site_label=_site_label(sk),
        site_key=sk,
        model_name=mlabel,
        message_thread_id=thread_id,
        is_polling=True,
        suppress_summary=suppress_summary,
    )
    for u in res["done_urls"]:
        mark_post_sent(f"wl:{sk}:{u}")
    delivered_n = int(res["delivered"] or 0)
    update_watchlist_item_health(
        it["id"],
        last_new_dt=max_dt_seen.isoformat() if (max_dt_seen and delivered_n > 0) else None,
        last_error="",
        head_hash=new_hash if (delivered_n > 0 or not res.get("link_only")) else None,
    )
    return {
        "sent": delivered_n,
        "found": len(batch),
        "dups": dups_skipped + int(res["dups_skipped"] or 0),
        "links": int(res["link_only"] or 0),
        "error": "",
    }


async def poll_watchlist(
    bot,
    target_chat_id: int | str,
    *,
    suppress_summary: bool = False,
    respect_site_toggles: bool = False,
) -> dict:
    """Check all followed models/creators in parallel (4x) using date-wise anchors & 3-layer dedup."""
    items = get_watchlist()
    if respect_site_toggles and items:
        from storage import get_polling_state, is_site_polling_enabled
        pstate = get_polling_state()
        items = [it for it in items if is_site_polling_enabled(f"wl_{it['site_key']}", pstate)]
    if not items:
        return {"sent_count": 0, "total_found": 0, "dups_skipped": 0, "link_only": 0}
    thread_id = _resolve_watchlist_thread_id(target_chat_id)
    uid = int(OWNER_ID or 0)

    # Parallel HTML fetch across followed models (2x concurrency, 25s timeout each)
    sem = asyncio.Semaphore(2)

    async def _fetch_one(it: dict) -> tuple[dict, list[dict] | None, str | None]:
        async with sem:
            try:
                posts = await asyncio.wait_for(
                    asyncio.to_thread(get_watchlist_model_posts, it["site_key"], it["url"], 12, sort_key="newest"),
                    timeout=25.0,
                )
                return it, posts, None
            except Exception as e:
                err_s = str(e)[:120] or type(e).__name__
                logger.warning(f"Watchlist fetch failed ({it['site_key']} {it['label']}): {err_s}")
                return it, None, err_s

    fetched = await asyncio.gather(*(_fetch_one(it) for it in items))

    sent_count = 0
    total_found = 0
    dups_skipped = 0
    link_only = 0
    summary_text: str | None = None
    for it, posts, ferr in fetched:
        r = await _poll_single_watchlist_item(
            bot,
            target_chat_id,
            it,
            thread_id=thread_id,
            uid=uid,
            suppress_summary=suppress_summary,
            pre_posts=posts,
            fetch_err=ferr,
        )
        sent_count += r["sent"]
        total_found += r["found"]
        dups_skipped += r["dups"]
        link_only += r["links"]

    return {
        "sent_count": sent_count,
        "total_found": total_found,
        "dups_skipped": dups_skipped,
        "link_only": link_only,
    }


async def _run_watchlist_manual_job(
    bot,
    chat_id: int | str,
    posts: list[dict],
    user_id: int,
    *,
    title: str,
    site_key: str,
    job_id: str | None = None,
    model_cache_key: str | None = None,
) -> dict:
    """Deliver a manual /watch job with restart checkpointing."""
    jid = job_id or uuid.uuid4().hex[:8]
    save_watchlist_job_checkpoint(jid, int(chat_id), int(user_id), title, site_key, posts)
    res = await _deliver_watchlist_posts(
        bot,
        chat_id,
        posts,
        user_id,
        title=title,
        site_label=_site_label(site_key),
        site_key=site_key,
        model_name=title,
        model_cache_key=model_cache_key,
    )
    remove_watchlist_job_checkpoint(jid)
    return res


async def send_watchlist_resume_prompts(bot) -> None:
    """On bot restart, prompt each chat with interrupted /watch manual jobs to Resume or Discard."""
    cps = list_watchlist_job_checkpoints()
    if not cps:
        return
    by_chat: dict[int, list[dict]] = {}
    for cp in cps:
        cid = int(cp.get("chat_id", 0))
        if cid:
            by_chat.setdefault(cid, []).append(cp)
    for cid, jobs in by_chat.items():
        labels = [html.escape(str(j.get("label") or "Watchlist")) for j in jobs[:5]]
        kb = InlineKeyboardMarkup([[
            InlineKeyboardButton(f"▶️ Resume All ({len(jobs)})", callback_data="wl:resall"),
            InlineKeyboardButton("🗑 Discard", callback_data="wl:resdrop"),
        ]])
        try:
            await send_message_safe(
                bot,
                cid,
                (
                    f"<blockquote>🔄 <b>Interrupted /watch Jobs Found ({len(jobs)})</b>\n"
                    f"• {', '.join(labels)}</blockquote>"
                ),
                parse_mode=ParseMode.HTML,
                reply_markup=kb,
            )
        except Exception as e:
            logger.warning(f"Could not send watchlist resume prompt to {cid}: {e}")


async def handle_direct_watchlist_url(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    url: str,
    site_key: str,
    *,
    card_chat_id: int | str | None = None,
    card_msg_id: int | None = None,
) -> None:
    """Handle a watchlist-site URL pasted directly in chat (video or model profile)."""
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        if msg:
            await msg.reply_text(
                "<blockquote>🔒 Watchlist URLs are admin-only. Use <code>/forums</code> for public sites.</blockquote>",
                parse_mode=ParseMode.HTML,
            )
        return
    if is_watchlist_video_url(site_key, url):
        await _delete_msg_quiet(context.bot, card_chat_id, card_msg_id)
        try:
            await _deliver_watchlist_posts(
                context.bot,
                msg.chat_id,
                [{"title": "Video", "url": url, "forum_name": _site_label(site_key)}],
                user.id,
                title=_site_label(site_key),
                site_label=_site_label(site_key),
                site_key=site_key,
            )
        except Exception as e:
            await msg.reply_text(
                f"<blockquote>❌ Could not load video: <code>{html.escape(str(e)[:120])}</code></blockquote>",
                parse_mode=ParseMode.HTML,
            )
        return
    if site_key == "lexotic":
        from urllib.parse import urlparse as _up
        _host = (_up(url).netloc or "").split(":")[0]
        _slug = _host[:-len(".lexotic.com")] if _host.endswith(".lexotic.com") else _host
        label = _slug.replace("-", " ").replace("_", " ").title()[:50] or "Model"
    else:
        label = url.rstrip("/").split("/")[-1].replace("-", " ").replace("_", " ").title()[:50] or "Model"
    ck = _stable_key("u", f"{site_key}:{url}")
    _put_cache(context, "wl_cache", ck, {"site_key": site_key, "label": label, "url": url})
    await _edit_card_or_reply(
        context.bot,
        msg,
        card_chat_id,
        card_msg_id,
        f"<blockquote>👤 <b>{html.escape(label)}</b> • <code>{html.escape(_site_label(site_key))}</code>\n"
        f"Choose a sort filter for manual job, or Follow:</blockquote>",
        reply_markup=_model_action_keyboard(ck, site_key, _is_model_followed(site_key, url)),
    )


async def cmd_watch(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        if msg:
            await msg.reply_text("<blockquote>🔒 Admin only command.</blockquote>", parse_mode=ParseMode.HTML)
        return
    _clear_watch_input(context)
    items = get_watchlist()
    await msg.reply_text(
        _main_text(items),
        parse_mode=ParseMode.HTML,
        reply_markup=_main_keyboard(items),
    )


async def try_handle_watchlist_input(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    """Handle pending text/URL input initiated from the /watch button menu."""
    pending = (getattr(context, "user_data", None) or {}).get("awaiting_watch")
    if not pending:
        return False
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id) or not msg.text:
        return False

    text = msg.text.strip()
    kind = pending.get("kind")
    sk = pending.get("site_key", "")
    card_chat_id = pending.get("card_chat_id")
    card_msg_id = pending.get("card_msg_id")
    _clear_watch_input(context)

    if kind == "url":
        try:
            await msg.delete()
        except Exception:
            pass
        detected = detect_watchlist_site_key(text) or sk
        if not text.startswith(("http://", "https://")) or detected not in WATCHLIST_SITES:
            context.user_data["awaiting_watch"] = pending
            await _edit_card_or_reply(
                context.bot,
                msg,
                card_chat_id,
                card_msg_id,
                "<blockquote>⚠️ Invalid URL. Send a valid URL from one of the supported watchlist sites:</blockquote>",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data=f"wl:site:{sk}" if sk in WATCHLIST_SITES else "wl:home")]]),
            )
            return True
        await handle_direct_watchlist_url(
            update,
            context,
            text,
            detected,
            card_chat_id=card_chat_id,
            card_msg_id=card_msg_id,
        )
        return True

    if kind == "search_model":
        if sk not in WATCHLIST_SITES:
            return False
        try:
            await msg.delete()
        except Exception:
            pass
        status = await _edit_card_or_reply(
            context.bot,
            msg,
            card_chat_id,
            card_msg_id,
            f"<blockquote>🔎 Searching models on <b>{html.escape(_site_label(sk))}</b> for <code>{html.escape(text)}</code>...</blockquote>",
        )
        results = await asyncio.to_thread(search_watchlist_models, sk, text, 6)
        if not results:
            await status.edit_text(
                "<blockquote>❌ No matching models found. Try <b>Add by URL</b>.</blockquote>",
                parse_mode=ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data=f"wl:site:{sk}")]]),
            )
            return True
        rows: list[list[InlineKeyboardButton]] = []
        for idx, r in enumerate(results):
            ck = _stable_key(f"m{idx}", f"{sk}:{r['url']}")
            _put_cache(context, "wl_cache", ck, r)
            rows.append([InlineKeyboardButton(f"👤 {r['label'][:36]}", callback_data=f"wl:mpick:{ck}")])
        rows.append([InlineKeyboardButton("🔙 Back", callback_data=f"wl:site:{sk}")])
        await status.edit_text(
            f"<blockquote>👤 <b>{html.escape(_site_label(sk))}</b> model matches for <code>{html.escape(text)}</code>:</blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup(rows),
        )
        return True

    if kind == "search_videos":
        if sk not in WATCHLIST_SITES:
            return False
        try:
            await msg.delete()
        except Exception:
            pass
        status = await _edit_card_or_reply(
            context.bot,
            msg,
            card_chat_id,
            card_msg_id,
            f"<blockquote>🌐 Searching <b>{html.escape(_site_label(sk))}</b> for <code>{html.escape(text)}</code>...</blockquote>",
        )
        try:
            posts = await asyncio.to_thread(search_watchlist_videos, sk, text, 30)
        except Exception as e:
            await status.edit_text(
                f"<blockquote>❌ Search failed: <code>{html.escape(str(e)[:120])}</code></blockquote>",
                parse_mode=ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data=f"wl:smenu:{sk}")]]),
            )
            return True
        if not posts:
            await status.edit_text(
                f"<blockquote>❌ No videos found for <code>{html.escape(text)}</code> on <b>{html.escape(_site_label(sk))}</b>.</blockquote>",
                parse_mode=ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data=f"wl:smenu:{sk}")]]),
            )
            return True
        ck = _stable_key("v", f"{sk}:{text.lower()}")
        _put_cache(context, "wl_results", ck, {"site_key": sk, "query": text, "posts": posts})
        await status.edit_text(
            f"<blockquote>🌐 <b>{html.escape(_site_label(sk))}</b>\n"
            f"Keyword: <code>{html.escape(text)}</code>\n"
            f"Found: <b>{len(posts)}</b> videos — choose how many to send:</blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=_result_limit_keyboard(ck, len(posts), f"wl:smenu:{sk}"),
        )
        return True

    if kind == "model_range":
        ck = pending.get("cache_key", "")
        skey = pending.get("sort_key", "newest")
        try:
            await msg.delete()
        except Exception:
            pass
        entry = (context.bot_data.get("wl_cache") or {}).get(ck)
        if not entry:
            await _edit_card_or_reply(
                context.bot,
                msg,
                card_chat_id,
                card_msg_id,
                "<blockquote>⚠️ Session expired — please search again.</blockquote>",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🏠 /watch", callback_data="wl:home")]]),
            )
            return True
        parsed = _parse_range_input(text)
        if not parsed:
            context.user_data["awaiting_watch"] = pending
            await _edit_card_or_reply(
                context.bot,
                msg,
                card_chat_id,
                card_msg_id,
                "<blockquote>⚠️ Send a number (<code>10</code>), range (<code>11-25</code>), or page (<code>p2</code>).</blockquote>",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data=f"wl:mpick:{ck}")]]),
            )
            return True
        start_i, end_i, page_only = parsed
        sk_e = entry["site_key"]
        status = await _edit_card_or_reply(
            context.bot,
            msg,
            card_chat_id,
            card_msg_id,
            f"<blockquote>⏳ Fetching <b>{html.escape(entry['label'])}</b> ({html.escape(SORT_LABELS.get(skey, skey))})...</blockquote>",
        )
        try:
            posts = await asyncio.to_thread(
                get_watchlist_model_range,
                sk_e,
                entry["url"],
                sort_key=skey,
                start=start_i,
                end=end_i,
                page_only=page_only,
            )
        except Exception as e:
            await status.edit_text(
                f"<blockquote>❌ Could not load posts: <code>{html.escape(str(e)[:180])}</code></blockquote>",
                parse_mode=ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data=f"wl:mpick:{ck}")]]),
            )
            return True
        if not posts:
            await status.edit_text(
                "<blockquote>⚠️ No posts found for that range.</blockquote>",
                parse_mode=ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data=f"wl:mpick:{ck}")]]),
            )
            return True
        try:
            await status.delete()
        except Exception:
            pass
        await _run_watchlist_manual_job(
            context.bot,
            msg.chat_id,
            posts,
            user.id,
            title=entry["label"],
            site_key=sk_e,
            model_cache_key=ck,
        )
        return True

    if kind == "following_cmd":
        items_list = pending.get("items") or get_watchlist()
        groups_list = pending.get("groups") or group_watchlist_items(items_list)
        scope_sk = pending.get("scope_sk", "all")
        low = text.lower().strip()
        try:
            await msg.delete()
        except Exception:
            pass

        if low in ("cancel", "done", "exit", "/cancel"):
            _clear_watch_input(context)
            await _delete_msg_quiet(context.bot, card_chat_id, card_msg_id)
            return True

        if low in ("all", "check all", "poll all"):
            _clear_watch_input(context)
            await _delete_msg_quiet(context.bot, card_chat_id, card_msg_id)
            status = await context.bot.send_message(
                chat_id=msg.chat_id,
                text="<blockquote>🔄 Polling all followed models...</blockquote>",
                parse_mode=ParseMode.HTML,
            )
            res = await poll_watchlist(context.bot, msg.chat_id)
            try:
                await status.delete()
            except Exception:
                pass
            dup_txt = f" • <b>{res['dups_skipped']}</b> dup skipped" if res.get("dups_skipped") else ""
            if int(res.get("sent_count", 0) or 0) == 0:
                await _send_ephemeral_toast(
                    context.bot,
                    msg.chat_id,
                    f"<blockquote>👁 Watchlist check complete: <b>0</b> new video(s){dup_txt}.</blockquote>",
                    delay_s=6.0,
                )
            else:
                await send_message_safe(
                    context.bot,
                    chat_id=msg.chat_id,
                    text=f"<blockquote>👁 Watchlist check complete: <b>{res['sent_count']}</b> new video(s){dup_txt}.</blockquote>",
                    parse_mode=ParseMode.HTML,
                    reply_markup=InlineKeyboardMarkup([[
                        InlineKeyboardButton("🏠 /watch", callback_data="wl:home"),
                        InlineKeyboardButton("✖ Close", callback_data="wl:close"),
                    ]]),
                )
            return True

        if low.startswith(("unfollow ", "del ", "remove ")):
            arg = low.split(None, 1)[1].strip()
            targets_del = _resolve_following_targets(arg, items_list, groups_list)
            removed_labels: list[str] = []
            for it in targets_del:
                if remove_watchlist_item(it["id"]):
                    removed_labels.append(it.get("label") or "Model")
            if removed_labels:
                await _delete_msg_quiet(context.bot, card_chat_id, card_msg_id)
                preview = ", ".join(html.escape(x) for x in removed_labels[:4])
                more = f" (+{len(removed_labels) - 4})" if len(removed_labels) > 4 else ""
                await _send_ephemeral_toast(
                    context.bot,
                    msg.chat_id,
                    f"<blockquote>🗑 Unfollowed <b>{len(removed_labels)}</b>: {preview}{more}</blockquote>",
                    delay_s=4.0,
                )
                await _show_following_rich(msg.chat_id, context, scope_sk)
                return True
            context.user_data["awaiting_watch"] = pending
            await _send_ephemeral_toast(
                context.bot,
                msg.chat_id,
                "<blockquote>⚠️ No matching model to unfollow (e.g. <code>del 1 3</code> or <code>del 1-3</code>).</blockquote>",
                delay_s=4.0,
            )
            return True

        targets = _resolve_following_targets(low, items_list, groups_list)
        if not targets:
            context.user_data["awaiting_watch"] = pending
            await _send_ephemeral_toast(
                context.bot,
                msg.chat_id,
                "<blockquote>⚠️ Type <code>1 3</code>, <code>1-3</code>, <code>all</code>, <code>del 1 3</code>, or <code>cancel</code>.</blockquote>",
                delay_s=4.0,
            )
            return True

        _clear_watch_input(context)
        await _delete_msg_quiet(context.bot, card_chat_id, card_msg_id)
        uid = int(user.id or OWNER_ID or 0)
        thread_id = _resolve_watchlist_thread_id(msg.chat_id)
        status = await context.bot.send_message(
            chat_id=msg.chat_id,
            text=f"<blockquote>🔄 Checking <b>{len(targets)}</b> selected model(s)...</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        tot_sent, tot_dups = 0, 0
        for it in targets:
            r = await _poll_single_watchlist_item(
                context.bot,
                msg.chat_id,
                it,
                thread_id=thread_id,
                uid=uid,
                suppress_summary=True,
            )
            tot_sent += r["sent"]
            tot_dups += r["dups"]
        try:
            await status.delete()
        except Exception:
            pass
        dup_txt = f" • {tot_dups} dup skipped" if tot_dups else ""
        if tot_sent == 0:
            await _send_ephemeral_toast(
                context.bot,
                msg.chat_id,
                f"<blockquote>✅ Manual poll done ({len(targets)} model): <b>0</b> new video(s){dup_txt}.</blockquote>",
                delay_s=6.0,
            )
        else:
            await send_message_safe(
                context.bot,
                chat_id=msg.chat_id,
                text=f"<blockquote>✅ Manual poll done ({len(targets)} model): <b>{tot_sent}</b> new video(s){dup_txt}.</blockquote>",
                parse_mode=ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("📋 Following", callback_data="wl:list:all"),
                    InlineKeyboardButton("🏠 /watch", callback_data="wl:home"),
                    InlineKeyboardButton("✖ Close", callback_data="wl:close"),
                ]]),
            )
        return True

    if kind == "search_all_models":
        _clear_watch_input(context)
        try:
            await msg.delete()
        except Exception:
            pass
        status = await _edit_card_or_reply(
            context.bot,
            msg,
            card_chat_id,
            card_msg_id,
            f"<blockquote>🔎 Searching <code>{html.escape(text)}</code> across all {len(WATCHLIST_SITE_ORDER)} sites...</blockquote>",
        )

        async def _s_one(site_k: str) -> list[dict]:
            try:
                res = await asyncio.wait_for(asyncio.to_thread(search_watchlist_models, site_k, text, 2), timeout=10.0)
                return res[:1] if res else []
            except Exception:
                return []

        per_site = await asyncio.gather(*(_s_one(sk_i) for sk_i in WATCHLIST_SITE_ORDER))
        matches = [m for sub in per_site for m in sub]
        if not matches:
            await status.edit_text(
                f"<blockquote>❌ No creators found for <code>{html.escape(text)}</code> across any site.</blockquote>",
                parse_mode=ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="wl:home")]]),
            )
            return True

        mk = _stable_key("ms", text.lower()).split(":", 1)[1]
        default_sel = [i for i, m in enumerate(matches) if not _is_model_followed(m["site_key"], m["url"])]
        if not default_sel:
            default_sel = list(range(len(matches)))
        entry = {"query": text, "matches": matches, "selected": default_sel}
        _put_cache(context, "wl_multi", mk, entry)
        await status.edit_text(
            f"<blockquote>🔎 <b>{html.escape(text)}</b> — Found on <b>{len(matches)}</b> site(s)\n"
            f"Tap sites to toggle, then tap <b>Follow Selected</b> or <b>Follow All</b>:</blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=_multi_search_keyboard(mk, entry),
        )
        return True

    if kind == "custom_send":
        ck = pending.get("cache_key", "")
        try:
            await msg.delete()
        except Exception:
            pass
        entry = (context.bot_data.get("wl_results") or {}).get(ck)
        if not entry:
            await _edit_card_or_reply(
                context.bot,
                msg,
                card_chat_id,
                card_msg_id,
                "<blockquote>⚠️ Search expired — please search again.</blockquote>",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🏠 /watch", callback_data="wl:home")]]),
            )
            return True
        digits = "".join(ch for ch in text if ch.isdigit())
        n = int(digits) if digits else 0
        if n <= 0:
            context.user_data["awaiting_watch"] = pending
            await _edit_card_or_reply(
                context.bot,
                msg,
                card_chat_id,
                card_msg_id,
                f"<blockquote>⚠️ Send a valid number (1–{len(entry['posts'])}):</blockquote>",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data=f"wl:smenu:{entry['site_key']}")]]),
            )
            return True
        selected = entry["posts"][: min(n, len(entry["posts"]))]
        sk_e = entry["site_key"]
        await _delete_msg_quiet(context.bot, card_chat_id, card_msg_id)
        await _deliver_watchlist_posts(
            context.bot,
            msg.chat_id,
            selected,
            user.id,
            title=entry["query"],
            site_label=_site_label(sk_e),
            site_key=sk_e,
        )
        return True

    return False


async def handle_watchlist_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    user = update.effective_user
    if not query or not user or not is_admin(user.id):
        if query:
            await query.answer("Admin only", show_alert=True)
        return

    data = query.data or ""
    if data == "wl:close":
        _clear_watch_input(context)
        await query.answer()
        try:
            await query.message.delete()
        except Exception:
            pass
        return

    if data == "wl:home":
        _clear_watch_input(context)
        items = get_watchlist()
        await query.answer()
        await query.message.edit_text(
            _main_text(items),
            parse_mode=ParseMode.HTML,
            reply_markup=_main_keyboard(items),
        )
        return

    if data.startswith("wl:site:"):
        _clear_watch_input(context)
        sk = data.split(":", 2)[2]
        if sk not in WATCHLIST_SITES:
            await query.answer("Unknown site", show_alert=True)
            return
        cnt = sum(1 for it in get_watchlist() if it["site_key"] == sk)
        await query.answer()
        await query.message.edit_text(
            _site_text(sk, cnt),
            parse_mode=ParseMode.HTML,
            reply_markup=_site_keyboard(sk, cnt),
        )
        return

    if data.startswith("wl:smenu:"):
        sk = data.split(":", 2)[2]
        if sk not in WATCHLIST_SITES:
            await query.answer("Unknown site", show_alert=True)
            return
        await query.answer()
        await query.message.edit_text(
            f"<blockquote>🔎 <b>{html.escape(_site_label(sk))} Search</b>\nChoose what you want to search:</blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=_search_menu_keyboard(sk),
        )
        return

    if data.startswith("wl:smod:"):
        sk = data.split(":", 2)[2]
        if sk not in WATCHLIST_SITES:
            await query.answer("Unknown site", show_alert=True)
            return
        context.user_data["awaiting_watch"] = {
            "kind": "search_model",
            "site_key": sk,
            "card_chat_id": query.message.chat_id,
            "card_msg_id": query.message.message_id,
        }
        await query.answer()
        await query.message.edit_text(
            f"<blockquote>👤 Send the model/creator name to search on <b>{html.escape(_site_label(sk))}</b>:</blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data=f"wl:smenu:{sk}")]]),
        )
        return

    if data.startswith("wl:svid:"):
        sk = data.split(":", 2)[2]
        if sk not in WATCHLIST_SITES:
            await query.answer("Unknown site", show_alert=True)
            return
        context.user_data["awaiting_watch"] = {
            "kind": "search_videos",
            "site_key": sk,
            "card_chat_id": query.message.chat_id,
            "card_msg_id": query.message.message_id,
        }
        await query.answer()
        await query.message.edit_text(
            f"<blockquote>🌐 Send the keyword to search on <b>{html.escape(_site_label(sk))}</b>:</blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data=f"wl:smenu:{sk}")]]),
        )
        return

    if data == "wl:sall":
        context.user_data["awaiting_watch"] = {
            "kind": "search_all_models",
            "card_chat_id": query.message.chat_id,
            "card_msg_id": query.message.message_id,
        }
        await query.answer()
        await query.message.edit_text(
            f"<blockquote>🔎 Send the creator/model name to search across all <b>{len(WATCHLIST_SITE_ORDER)}</b> sites:</blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="wl:home")]]),
        )
        return

    if data.startswith("wl:mtog:"):
        _, _, mk, idx_s = data.split(":", 3)
        entry = (context.bot_data.get("wl_multi") or {}).get(mk)
        if not entry:
            await query.answer("Search expired — search again", show_alert=True)
            return
        idx = int(idx_s)
        sel = set(entry.get("selected") or [])
        if idx in sel:
            sel.remove(idx)
        else:
            sel.add(idx)
        entry["selected"] = sorted(sel)
        await query.answer()
        await query.message.edit_reply_markup(reply_markup=_multi_search_keyboard(mk, entry))
        return

    if data.startswith("wl:mfol:"):
        _, _, mk, mode_s = data.split(":", 3)
        entry = (context.bot_data.get("wl_multi") or {}).get(mk)
        if not entry:
            await query.answer("Search expired — search again", show_alert=True)
            return
        matches = entry.get("matches") or []
        indices = list(range(len(matches))) if mode_s == "all" else list(entry.get("selected") or [])
        added_n = 0
        for idx in indices:
            if 0 <= idx < len(matches):
                m = matches[idx]
                if add_watchlist_item(m["site_key"], m["url"], label=m["label"]):
                    added_n += 1
        await query.answer(f"Followed {added_n} creator(s)!" if added_n else "Already following selected", show_alert=True)
        return

    if data.startswith("wl:send:"):
        prefix_ck, raw_n = data.rsplit(":", 1)
        ck = prefix_ck.split(":", 2)[2]
        entry = (context.bot_data.get("wl_results") or {}).get(ck)
        if not entry:
            await query.answer("Search expired — please search again", show_alert=True)
            return
        if raw_n == "custom":
            context.user_data["awaiting_watch"] = {
                "kind": "custom_send",
                "cache_key": ck,
                "card_chat_id": query.message.chat_id,
                "card_msg_id": query.message.message_id,
            }
            await query.answer()
            await query.message.edit_text(
                f"<blockquote>🔢 Send how many videos to fetch (1–{len(entry['posts'])}):</blockquote>",
                parse_mode=ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data=f"wl:smenu:{entry['site_key']}")]]),
            )
            return
        if not raw_n.isdigit() or int(raw_n) <= 0:
            await query.answer("Invalid count", show_alert=True)
            return
        n = min(int(raw_n), len(entry["posts"]))
        selected = entry["posts"][:n]
        sk_e = entry["site_key"]
        await query.answer(f"Fetching {n} video(s)...")
        try:
            await query.message.delete()
        except Exception:
            pass
        await _deliver_watchlist_posts(
            context.bot,
            query.message.chat_id,
            selected,
            user.id,
            title=entry["query"],
            site_label=_site_label(sk_e),
            site_key=sk_e,
        )
        return

    if data.startswith("wl:url:"):
        sk = data.split(":", 2)[2]
        if sk not in WATCHLIST_SITES:
            await query.answer("Unknown site", show_alert=True)
            return
        context.user_data["awaiting_watch"] = {
            "kind": "url",
            "site_key": sk,
            "card_chat_id": query.message.chat_id,
            "card_msg_id": query.message.message_id,
        }
        await query.answer()
        await query.message.edit_text(
            f"<blockquote>🔗 Send a <b>model profile URL</b> or <b>single video URL</b> from <b>{html.escape(_site_label(sk))}</b>:</blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data=f"wl:site:{sk}")]]),
        )
        return

    if data.startswith("wl:mpick:"):
        ck = data.split(":", 2)[2]
        entry = (context.bot_data.get("wl_cache") or {}).get(ck)
        if not entry:
            await query.answer("Expired — search again", show_alert=True)
            return
        sk = entry["site_key"]
        await query.answer()
        await query.message.edit_text(
            f"<blockquote>👤 <b>{html.escape(entry['label'])}</b> • <code>{html.escape(_site_label(sk))}</code>\n"
            f"Choose a sort filter for manual job, or Follow:</blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=_model_action_keyboard(ck, sk, _is_model_followed(sk, entry["url"])),
        )
        return

    if data.startswith("wl:flt:"):
        prefix_ck, skey = data.rsplit(":", 1)
        ck = prefix_ck.split(":", 2)[2]
        entry = (context.bot_data.get("wl_cache") or {}).get(ck)
        if not entry:
            await query.answer("Expired — search again", show_alert=True)
            return
        sk = entry["site_key"]
        await query.answer("Loading pages & post count...")
        try:
            inv = await asyncio.to_thread(get_watchlist_model_inventory, sk, entry["url"], skey)
        except Exception as e:
            await query.message.edit_text(
                f"<blockquote>❌ Could not load feed: <code>{html.escape(str(e)[:180])}</code></blockquote>",
                parse_mode=ParseMode.HTML,
            )
            return
        context.user_data["awaiting_watch"] = {
            "kind": "model_range",
            "cache_key": ck,
            "sort_key": skey,
            "card_chat_id": query.message.chat_id,
            "card_msg_id": query.message.message_id,
        }
        await query.message.edit_text(
            (
                f"<blockquote>👤 <b>{html.escape(entry['label'])}</b> • <b>{html.escape(SORT_LABELS.get(skey, skey))}</b>\n"
                f"📄 Pages: <b>{inv['total_pages']}</b> (<b>{inv['per_page']}/page</b>)  •  🎬 Posts: <b>~{inv['est_total']}</b>\n\n"
                f"✍️ Type in chat:\n"
                f"• Number: <code>10</code> (top 10 posts)\n"
                f"• Range: <code>11-25</code> (posts 11 to 25)\n"
                f"• Page: <code>p2</code> (page 2 only)</blockquote>"
            ),
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data=f"wl:mpick:{ck}")]]),
        )
        return

    if data.startswith("wl:unfol:"):
        ck = data.split(":", 2)[2]
        entry = (context.bot_data.get("wl_cache") or {}).get(ck)
        if not entry:
            await query.answer("Expired", show_alert=True)
            return
        remove_watchlist_item(entry["url"])
        await query.answer("Unfollowed")
        await query.message.edit_reply_markup(
            reply_markup=_model_action_keyboard(ck, entry["site_key"], False)
        )
        return

    if data.startswith("wl:add:"):
        ck = data.split(":", 2)[2]
        entry = (context.bot_data.get("wl_cache") or {}).get(ck)
        if not entry:
            await query.answer("Expired — try again", show_alert=True)
            return
        sk = entry["site_key"]
        added = add_watchlist_item(sk, entry["url"], label=entry["label"])
        if not added:
            await query.answer("Already following")
            return
        # Date-wise polling uses added_at timestamp (no baseline URL marking needed).
        await query.answer(f"Following {entry['label']} (date-wise polling from now)", show_alert=True)
        try:
            await query.message.edit_reply_markup(reply_markup=_model_action_keyboard(ck, sk, True))
        except Exception:
            pass
        return

    if data == "wl:resdrop":
        clear_watchlist_job_checkpoints(query.message.chat_id)
        await query.answer("Discarded")
        try:
            await query.message.delete()
        except Exception:
            pass
        return

    if data == "wl:resall":
        cps = list_watchlist_job_checkpoints(query.message.chat_id)
        clear_watchlist_job_checkpoints(query.message.chat_id)
        await query.answer(f"Resuming {len(cps)} job(s)...")
        try:
            await query.message.delete()
        except Exception:
            pass
        for cp in cps:
            await _run_watchlist_manual_job(
                context.bot,
                cp["chat_id"],
                list(cp.get("remaining_items") or []),
                int(cp.get("user_id") or user.id),
                title=str(cp.get("label") or "Watchlist"),
                site_key=str(cp.get("site_key") or ""),
            )
        return

    if data.startswith("wl:mf:"):
        ck = data.split(":", 2)[2]
        entry = (context.bot_data.get("wl_cache") or {}).get(ck)
        if not entry:
            await query.answer("Expired — try again", show_alert=True)
            return
        await query.answer("Fetching latest 5...")
        posts = await asyncio.to_thread(get_watchlist_model_posts, entry["site_key"], entry["url"], 5)
        await _deliver_watchlist_posts(
            context.bot,
            query.message.chat_id,
            posts,
            user.id,
            title=entry["label"],
            site_label=_site_label(entry["site_key"]),
        )
        return

    if data.startswith("wl:list:"):
        scope_sk = data.split(":", 2)[2]
        if scope_sk != "all" and scope_sk not in WATCHLIST_SITES:
            await query.answer("Unknown site", show_alert=True)
            return
        await query.answer()
        await _show_following_rich(query.message.chat_id, context, scope_sk)
        return

    if data.startswith("wl:fetch:"):
        wid = data.split(":", 2)[2]
        it = next((x for x in get_watchlist() if x["id"] == wid), None)
        if not it:
            await query.answer("Model not found", show_alert=True)
            return
        await query.answer("Fetching latest 5...")
        posts = await asyncio.to_thread(get_watchlist_model_posts, it["site_key"], it["url"], 5)
        await _deliver_watchlist_posts(
            context.bot,
            query.message.chat_id,
            posts,
            user.id,
            title=it["label"],
            site_label=_site_label(it["site_key"]),
        )
        return

    if data.startswith("wl:del:"):
        parts = data.split(":")
        if len(parts) < 3:
            await query.answer("Invalid request", show_alert=True)
            return
        wid = parts[2]
        scope_sk = parts[3] if len(parts) > 3 else "all"
        removed = remove_watchlist_item(wid)
        await query.answer("Unfollowed" if removed else "Not found", show_alert=not removed)
        await _show_following_rich(query.message.chat_id, context, scope_sk)
        return

    if data == "wl:check":
        await query.answer("Checking followed models...")
        res = await poll_watchlist(context.bot, query.message.chat_id)
        dup_txt = f" • <b>{res['dups_skipped']}</b> dup skipped" if res.get("dups_skipped") else ""
        await query.message.reply_text(
            f"<blockquote>👁 Watchlist check complete: <b>{res['sent_count']}</b> new video(s){dup_txt}.</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    await query.answer()
