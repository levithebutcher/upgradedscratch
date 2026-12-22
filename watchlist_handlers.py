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
import hashlib
import html
import logging
import re

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ParseMode
from telegram.ext import ContextTypes

from config import OWNER_ID, POLL_FORUM_CHAT_ID, POLL_WATCHLIST_THREAD_ID, is_admin
from forum_handlers import end_scrape, is_chat_busy, is_scrape_cancelled, start_scrape
from keyboards import build_stop_keyboard
from media_engine.direct_runner import run_direct_job
from rich_messages import format_watchlist_rich_markdown, send_rich_message_safe
from storage import (
    add_watchlist_item,
    extract_wl_media_id,
    get_user_settings,
    get_watchlist,
    is_post_sent,
    is_watchlist_duplicate,
    mark_post_sent,
    normalize_wl_title,
    record_watchlist_fingerprint,
    remove_watchlist_item,
)
from transfer_coordinator import (
    acquire_direct_slot,
    acquire_manual_direct_slot,
    register_poll_cancel,
    unregister_poll_cancel,
)
from watchlist_adapters import (
    WATCHLIST_SITES,
    WATCHLIST_SITE_ORDER,
    detect_watchlist_site_key,
    get_watchlist_model_posts,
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
    rows: list[list[InlineKeyboardButton]] = []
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
    for _wl_prov in ("xvideotube", "leakedzone", "thotplay", "uqload", "embed", "direct_mp4"):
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
            dur_s = int(det.get("duration_s") or 0)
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
                    # Only record delivered posts — never block skipped/failed downloads permanently.
                    on_post_done=_mark_cb,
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
                try:
                    head = "🛑 <b>Watchlist Upload Stopped</b>" if was_stopped else "✅ <b>Watchlist Upload Complete</b>"
                    skip_part = f" • Skipped: <code>{skip_n}</code>" if skip_n else ""
                    dup_part = f" • Dup: <code>{dups_skipped}</code>" if dups_skipped else ""
                    await bot.send_message(
                        chat_id=chat_id,
                        text=(
                            f"<blockquote>{head}\n"
                            f"📂 <b>{html.escape(site_label)}</b> • <code>{html.escape(title[:60])}</code>\n"
                            f"📊 Posts: <code>{sent_n}/{len(details_list)}</code> • Videos: <code>{vids_n}</code>{skip_part}{dup_part}</blockquote>"
                        ),
                        parse_mode=ParseMode.HTML,
                        **notif_tkw,
                    )
                except Exception as e:
                    logger.debug(f"Watchlist completion card failed: {e}")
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

    return {
        "delivered": delivered,
        "done_urls": done_urls,
        "dups_skipped": dups_skipped,
        "link_only": link_only,
    }


async def _show_following_rich(chat_id: int | str, context: ContextTypes.DEFAULT_TYPE, scope_sk: str) -> None:
    all_items = get_watchlist()
    if scope_sk == "all":
        filtered = all_items
        counts = [
            (f"{_site_emoji(sk)} {_site_label(sk)}", sum(1 for it in all_items if it["site_key"] == sk))
            for sk in WATCHLIST_SITE_ORDER
        ]
        title = f"Followed Models ({len(filtered)} total)"
        back_cb = "wl:home"
    else:
        filtered = [it for it in all_items if it["site_key"] == scope_sk]
        counts = [(f"{_site_emoji(scope_sk)} {_site_label(scope_sk)}", len(filtered))]
        title = f"{_site_label(scope_sk)} — Followed Models ({len(filtered)})"
        back_cb = f"wl:site:{scope_sk}"

    enriched = [{**it, "site_label": _site_label(it["site_key"])} for it in filtered]
    md = format_watchlist_rich_markdown(title, counts, enriched)

    rows: list[list[InlineKeyboardButton]] = []
    for it in filtered[:10]:
        lbl = it["label"][:18]
        rows.append([
            InlineKeyboardButton(f"📥 {lbl}", callback_data=f"wl:fetch:{it['id']}"),
            InlineKeyboardButton("🗑 Unfollow", callback_data=f"wl:del:{it['id']}:{scope_sk}"),
        ])
    nav = [InlineKeyboardButton("🔙 Back", callback_data=back_cb)]
    if filtered:
        nav.insert(0, InlineKeyboardButton("🔄 Check All", callback_data="wl:check"))
    rows.append(nav)
    markup = InlineKeyboardMarkup(rows)

    fallback_lines = [f"<blockquote>📋 <b>{html.escape(title)}</b>"]
    if scope_sk == "all":
        for lbl, cnt in counts:
            fallback_lines.append(f"• {html.escape(lbl)}: <b>{cnt}</b>")
        fallback_lines.append("")
    if enriched:
        for i, it in enumerate(enriched[:25], 1):
            fallback_lines.append(
                f"{i}. <a href=\"{html.escape(it['url'], quote=True)}\">{html.escape(it['label'][:40])}</a>"
                f" — <code>{html.escape(it['site_label'])}</code>"
            )
    else:
        fallback_lines.append("<i>No followed models yet.</i>")
    fallback_lines.append("</blockquote>")

    sent_rich = await send_rich_message_safe(
        context.bot,
        chat_id,
        md,
        reply_markup=markup,
    )
    if not sent_rich:
        await context.bot.send_message(
            chat_id=chat_id,
            text="\n".join(fallback_lines),
            parse_mode=ParseMode.HTML,
            disable_web_page_preview=True,
            reply_markup=markup,
        )


async def poll_watchlist(
    bot,
    target_chat_id: int | str,
    *,
    suppress_summary: bool = False,
) -> dict:
    """Check all followed models/creators using isolated 3-layer Watchlist dedup."""
    items = get_watchlist()
    if not items:
        return {"sent_count": 0, "total_found": 0, "dups_skipped": 0, "link_only": 0}
    thread_id = _resolve_watchlist_thread_id(target_chat_id)
    uid = int(OWNER_ID or 0)
    sent_count = 0
    total_found = 0
    dups_skipped = 0
    link_only = 0

    for it in items:
        sk = it["site_key"]
        murl = it["url"]
        mlabel = it["label"]
        try:
            posts = await asyncio.to_thread(get_watchlist_model_posts, sk, murl, 12)
        except Exception as e:
            logger.debug(f"Watchlist fetch failed ({sk} {mlabel}): {e}")
            continue
        new_posts: list[dict] = []
        for p in posts:
            key = f"wl:{sk}:{p['url']}"
            if is_post_sent(key):
                continue
            # Pre-download fast dedup: Layer 0 (shared KVS/site ID) & Layer 1 (normalized title)
            dup_layer = is_watchlist_duplicate(sk, p["url"], p.get("title", ""), model_name=mlabel)
            if dup_layer:
                dups_skipped += 1
                mark_post_sent(key)
                logger.info(
                    "Watchlist [%s]: skipped dup (%s) '%s'",
                    sk,
                    dup_layer,
                    (p.get("title") or "")[:80],
                )
                continue
            new_posts.append(p)
        if not new_posts:
            continue
        batch = new_posts[:5]
        batch.reverse()  # Oldest -> newest chronological order
        total_found += len(batch)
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
        sent_count += int(res["delivered"] or 0)
        dups_skipped += int(res["dups_skipped"] or 0)
        link_only += int(res["link_only"] or 0)

    return {
        "sent_count": sent_count,
        "total_found": total_found,
        "dups_skipped": dups_skipped,
        "link_only": link_only,
    }


async def handle_direct_watchlist_url(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    url: str,
    site_key: str,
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
        status = await msg.reply_text("<blockquote>⏳ Fetching video...</blockquote>", parse_mode=ParseMode.HTML)
        try:
            await _deliver_watchlist_posts(
                context.bot,
                msg.chat_id,
                [{"title": "Video", "url": url, "forum_name": _site_label(site_key)}],
                user.id,
                title=_site_label(site_key),
                site_label=_site_label(site_key),
            )
            try:
                await status.delete()
            except Exception:
                pass
        except Exception as e:
            await status.edit_text(
                f"<blockquote>❌ Could not load video: <code>{html.escape(str(e)[:120])}</code></blockquote>",
                parse_mode=ParseMode.HTML,
            )
        return
    label = url.rstrip("/").split("/")[-1].replace("-", " ").replace("_", " ").title()[:50] or "Model"
    ck = _stable_key("u", f"{site_key}:{url}")
    _put_cache(context, "wl_cache", ck, {"site_key": site_key, "label": label, "url": url})
    await msg.reply_text(
        f"<blockquote>👤 <b>{html.escape(label)}</b> • <code>{html.escape(_site_label(site_key))}</code>\nChoose an action:</blockquote>",
        parse_mode=ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup([
            [
                InlineKeyboardButton("➕ Follow (Auto)", callback_data=f"wl:add:{ck}"),
                InlineKeyboardButton("📥 Fetch Latest 5", callback_data=f"wl:mf:{ck}"),
            ],
            [InlineKeyboardButton("🔙 Back", callback_data=f"wl:site:{site_key}")],
        ]),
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
    _clear_watch_input(context)

    if kind == "url":
        detected = detect_watchlist_site_key(text) or sk
        if not text.startswith(("http://", "https://")) or detected not in WATCHLIST_SITES:
            await msg.reply_text(
                "<blockquote>⚠️ Please send a valid URL from one of the supported watchlist sites.</blockquote>",
                parse_mode=ParseMode.HTML,
            )
            return True
        await handle_direct_watchlist_url(update, context, text, detected)
        return True

    if kind == "search_model":
        if sk not in WATCHLIST_SITES:
            return False
        status = await msg.reply_text(
            f"<blockquote>🔎 Searching models on <b>{html.escape(_site_label(sk))}</b> for <code>{html.escape(text)}</code>...</blockquote>",
            parse_mode=ParseMode.HTML,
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
        status = await msg.reply_text(
            f"<blockquote>🌐 Searching <b>{html.escape(_site_label(sk))}</b> for <code>{html.escape(text)}</code>...</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        try:
            posts = await asyncio.to_thread(search_watchlist_videos, sk, text, 30)
        except Exception as e:
            await status.edit_text(
                f"<blockquote>❌ Search failed: <code>{html.escape(str(e)[:120])}</code></blockquote>",
                parse_mode=ParseMode.HTML,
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

    if kind == "custom_send":
        ck = pending.get("cache_key", "")
        entry = (context.bot_data.get("wl_results") or {}).get(ck)
        if not entry:
            await msg.reply_text("<blockquote>⚠️ Search expired — please search again.</blockquote>", parse_mode=ParseMode.HTML)
            return True
        digits = "".join(ch for ch in text if ch.isdigit())
        n = int(digits) if digits else 0
        if n <= 0:
            await msg.reply_text("<blockquote>⚠️ Please send a valid number (e.g. 7).</blockquote>", parse_mode=ParseMode.HTML)
            return True
        selected = entry["posts"][: min(n, len(entry["posts"]))]
        sk_e = entry["site_key"]
        status = await msg.reply_text(
            f"<blockquote>⏳ Preparing <b>{len(selected)}</b> video(s) from <b>{html.escape(_site_label(sk_e))}</b>...</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        await _deliver_watchlist_posts(
            context.bot,
            msg.chat_id,
            selected,
            user.id,
            title=entry["query"],
            site_label=_site_label(sk_e),
        )
        try:
            await status.delete()
        except Exception:
            pass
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
        context.user_data["awaiting_watch"] = {"kind": "search_model", "site_key": sk}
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
        context.user_data["awaiting_watch"] = {"kind": "search_videos", "site_key": sk}
        await query.answer()
        await query.message.edit_text(
            f"<blockquote>🌐 Send the keyword to search on <b>{html.escape(_site_label(sk))}</b>:</blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data=f"wl:smenu:{sk}")]]),
        )
        return

    if data.startswith("wl:send:"):
        parts = data.split(":", 3)
        if len(parts) != 4:
            await query.answer("Invalid request", show_alert=True)
            return
        ck, raw_n = parts[2], parts[3]
        entry = (context.bot_data.get("wl_results") or {}).get(ck)
        if not entry:
            await query.answer("Search expired — please search again", show_alert=True)
            return
        if raw_n == "custom":
            context.user_data["awaiting_watch"] = {"kind": "custom_send", "cache_key": ck}
            await query.answer()
            await query.message.edit_text(
                f"<blockquote>🔢 Send how many videos to fetch (1–{len(entry['posts'])}):</blockquote>",
                parse_mode=ParseMode.HTML,
            )
            return
        if not raw_n.isdigit() or int(raw_n) <= 0:
            await query.answer("Invalid count", show_alert=True)
            return
        n = min(int(raw_n), len(entry["posts"]))
        selected = entry["posts"][:n]
        sk_e = entry["site_key"]
        await query.answer(f"Fetching {n} video(s)...")
        await _deliver_watchlist_posts(
            context.bot,
            query.message.chat_id,
            selected,
            user.id,
            title=entry["query"],
            site_label=_site_label(sk_e),
        )
        return

    if data.startswith("wl:url:"):
        sk = data.split(":", 2)[2]
        if sk not in WATCHLIST_SITES:
            await query.answer("Unknown site", show_alert=True)
            return
        context.user_data["awaiting_watch"] = {"kind": "url", "site_key": sk}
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
            f"<blockquote>👤 <b>{html.escape(entry['label'])}</b> • <code>{html.escape(_site_label(sk))}</code>\nChoose an action:</blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [
                    InlineKeyboardButton("➕ Follow (Auto)", callback_data=f"wl:add:{ck}"),
                    InlineKeyboardButton("📥 Fetch Latest 5", callback_data=f"wl:mf:{ck}"),
                ],
                [InlineKeyboardButton("🔙 Back", callback_data=f"wl:site:{sk}")],
            ]),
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
        # Mark existing videos as baseline so polling only sends FUTURE new uploads.
        baseline_cnt = 0
        try:
            existing = await asyncio.to_thread(get_watchlist_model_posts, sk, entry["url"], 12)
            for p in existing:
                mark_post_sent(f"wl:{sk}:{p['url']}")
                baseline_cnt += 1
        except Exception as e:
            logger.debug(f"Watchlist baseline seed failed ({sk} {entry['label']}): {e}")
        await query.answer(
            f"Following {entry['label']} (baseline: {baseline_cnt} skipped)"
            if baseline_cnt
            else f"Following {entry['label']}",
            show_alert=True,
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
