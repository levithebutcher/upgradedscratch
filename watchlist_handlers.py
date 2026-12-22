# watchlist_handlers.py
# ---------------------------------------------------------------
# Admin-only English button-driven /watch hub for the 6 model/KVS sites:
#   HornySapiens, ViralXXXPorn, X-Video.tube, LeakedZone, RipCams, ThotChicks
# Features:
#   - 2x3 site picker + [Following (N)] + [Cancel]
#   - Per-site menu: [Search] -> [Search Model | Search Videos (Latest 5/10/20/Custom)]
#                    [Add by URL] (auto-detects model profile vs single video)
#                    [Following (n)] (Bot API 10.5 Rich Message list + Fetch/Unfollow)
#   - Auto-alerts routed to Models Watchlist forum topic (POLL_WATCHLIST_THREAD_ID)
# ---------------------------------------------------------------

import asyncio
import html
import logging

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ParseMode
from telegram.ext import ContextTypes

from config import POLL_FORUM_CHAT_ID, POLL_WATCHLIST_THREAD_ID, is_admin
from rich_messages import format_watchlist_rich_markdown, send_rich_message_safe
from storage import (
    add_watchlist_item,
    get_watchlist,
    is_post_sent,
    mark_post_sent,
    remove_watchlist_item,
)
from watchlist_adapters import (
    WATCHLIST_SITES,
    WATCHLIST_SITE_ORDER,
    detect_watchlist_site_key,
    get_watchlist_model_posts,
    get_watchlist_video_info,
    is_watchlist_video_url,
    search_watchlist_models,
    search_watchlist_videos,
)

logger = logging.getLogger(__name__)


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


def _limit_keyboard(sk: str, mode: str, back_cb: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("Latest 5", callback_data=f"wl:lim:{mode}:{sk}:5"),
            InlineKeyboardButton("Latest 10", callback_data=f"wl:lim:{mode}:{sk}:10"),
            InlineKeyboardButton("Latest 20", callback_data=f"wl:lim:{mode}:{sk}:20"),
        ],
        [
            InlineKeyboardButton("Custom N", callback_data=f"wl:lim:{mode}:{sk}:custom"),
            InlineKeyboardButton("🔙 Back", callback_data=back_cb),
        ],
    ])


async def _send_video_list_card(target_msg, title: str, site_label: str, posts: list[dict]) -> None:
    if not posts:
        await target_msg.reply_text(
            f"<blockquote>❌ No videos found on <b>{html.escape(site_label)}</b>.</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return
    lines = [f"<blockquote>🎬 <b>{html.escape(title)}</b> • <code>{html.escape(site_label)}</code> ({len(posts)})"]
    for i, p in enumerate(posts, 1):
        u = html.escape(p["url"], quote=True)
        t = html.escape((p.get("title") or "Video")[:90])
        lines.append(f"{i}. <a href=\"{u}\">{t}</a>")
    lines.append("</blockquote>")
    await target_msg.reply_text(
        "\n".join(lines),
        parse_mode=ParseMode.HTML,
        disable_web_page_preview=True,
    )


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

    enriched = [
        {**it, "site_label": _site_label(it["site_key"])}
        for it in filtered
    ]
    md = format_watchlist_rich_markdown(title, counts, enriched)

    rows: list[list[InlineKeyboardButton]] = []
    for it in filtered[:10]:
        lbl = it["label"][:18]
        rows.append([
            InlineKeyboardButton(f"📥 {lbl}", callback_data=f"wl:fetch:{it['id']}"),
            InlineKeyboardButton(f"🗑 Unfollow", callback_data=f"wl:del:{it['id']}:{scope_sk}"),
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

    await send_rich_message_safe(
        context.bot,
        chat_id,
        md,
        fallback_html="\n".join(fallback_lines),
        reply_markup=markup,
    )


async def poll_watchlist(bot, target_chat_id: int | str) -> int:
    """Check all followed models/creators and send new videos to the Models Watchlist topic."""
    items = get_watchlist()
    if not items:
        return 0
    thread_id = _resolve_watchlist_thread_id(target_chat_id)
    tkw = {"message_thread_id": thread_id} if thread_id else {}
    sent_count = 0
    for it in items:
        sk = it["site_key"]
        murl = it["url"]
        mlabel = it["label"]
        try:
            posts = await asyncio.to_thread(get_watchlist_model_posts, sk, murl, 6)
        except Exception as e:
            logger.debug(f"Watchlist fetch failed ({sk} {mlabel}): {e}")
            continue
        new_posts = [p for p in posts if not is_post_sent(f"wl:{sk}:{p['url']}")]
        if not new_posts:
            continue
        site_lbl = _site_label(sk)
        lines = [f"<blockquote>👁 <b>{html.escape(mlabel)}</b> • <code>{html.escape(site_lbl)}</code>"]
        for p in new_posts[:5]:
            lines.append(
                f"• <a href=\"{html.escape(p['url'], quote=True)}\">{html.escape(p['title'][:85])}</a>"
            )
        lines.append("</blockquote>")
        try:
            await bot.send_message(
                chat_id=target_chat_id,
                text="\n".join(lines),
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
                **tkw,
            )
            for p in new_posts:
                mark_post_sent(f"wl:{sk}:{p['url']}")
            sent_count += len(new_posts)
        except Exception as e:
            logger.warning(f"Watchlist send failed ({sk} {mlabel}): {e}")
    return sent_count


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
        if is_watchlist_video_url(detected, text):
            status = await msg.reply_text("<blockquote>⏳ Fetching video details...</blockquote>", parse_mode=ParseMode.HTML)
            try:
                info = await asyncio.to_thread(get_watchlist_video_info, text)
                await status.edit_text(
                    f"<blockquote>🎬 <b>{html.escape(info['title'])}</b>\n"
                    f"• Site: <code>{html.escape(info['site_label'])}</code>\n"
                    f"• Link: <a href=\"{html.escape(info['url'], quote=True)}\">Open Video</a></blockquote>",
                    parse_mode=ParseMode.HTML,
                    disable_web_page_preview=False,
                )
            except Exception as e:
                await status.edit_text(
                    f"<blockquote>❌ Could not load video: <code>{html.escape(str(e)[:120])}</code></blockquote>",
                    parse_mode=ParseMode.HTML,
                )
            return True
        # Treat as model profile URL
        label = text.rstrip("/").split("/")[-1].replace("-", " ").replace("_", " ").title()[:50] or "Model"
        store = context.bot_data.setdefault("wl_cache", {})
        ck = f"u:{abs(hash(text)) % 1000000}"
        store[ck] = {"site_key": detected, "label": label, "url": text}
        await msg.reply_text(
            f"<blockquote>👤 <b>{html.escape(label)}</b> • <code>{html.escape(_site_label(detected))}</code>\n"
            f"Choose an action:</blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [
                    InlineKeyboardButton("➕ Follow (Auto)", callback_data=f"wl:add:{ck}"),
                    InlineKeyboardButton("📥 Fetch Latest", callback_data=f"wl:mf:{ck}"),
                ],
                [InlineKeyboardButton("🔙 Back", callback_data=f"wl:site:{detected}")],
            ]),
        )
        return True

    if kind == "search_model":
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
        store = context.bot_data.setdefault("wl_cache", {})
        rows: list[list[InlineKeyboardButton]] = []
        for idx, r in enumerate(results):
            ck = f"m:{sk}:{idx}:{abs(hash(r['url'])) % 100000}"
            store[ck] = r
            rows.append([InlineKeyboardButton(f"👤 {r['label'][:36]}", callback_data=f"wl:mpick:{ck}")])
        rows.append([InlineKeyboardButton("🔙 Back", callback_data=f"wl:site:{sk}")])
        await status.edit_text(
            f"<blockquote>👤 <b>{_site_label(sk)}</b> model matches for <code>{html.escape(text)}</code>:</blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup(rows),
        )
        return True

    if kind == "search_videos":
        limit = int(pending.get("limit") or 10)
        status = await msg.reply_text(
            f"<blockquote>🌐 Searching videos on <b>{html.escape(_site_label(sk))}</b> for <code>{html.escape(text)}</code> (limit {limit})...</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        try:
            posts = await asyncio.to_thread(search_watchlist_videos, sk, text, limit)
            await _send_video_list_card(msg, f"Search: {text}", _site_label(sk), posts)
            await status.delete()
        except Exception as e:
            await status.edit_text(
                f"<blockquote>❌ Search failed: <code>{html.escape(str(e)[:120])}</code></blockquote>",
                parse_mode=ParseMode.HTML,
            )
        return True

    if kind == "custom_limit":
        try:
            n = max(1, min(50, int(re_digits := "".join(ch for ch in text if ch.isdigit()) or "0")))
        except ValueError:
            n = 0
        if n <= 0:
            await msg.reply_text("<blockquote>⚠️ Please send a number between 1 and 50.</blockquote>", parse_mode=ParseMode.HTML)
            return True
        context.user_data["awaiting_watch"] = {"kind": "search_videos", "site_key": sk, "limit": n}
        await msg.reply_text(
            f"<blockquote>🌐 Send the keyword to search on <b>{html.escape(_site_label(sk))}</b> (Latest {n}):</blockquote>",
            parse_mode=ParseMode.HTML,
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
        await query.answer()
        await query.message.edit_text(
            f"<blockquote>🔎 <b>{html.escape(_site_label(sk))} Search</b>\nChoose what you want to search:</blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=_search_menu_keyboard(sk),
        )
        return

    if data.startswith("wl:smod:"):
        sk = data.split(":", 2)[2]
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
        await query.answer()
        await query.message.edit_text(
            f"<blockquote>🌐 <b>{html.escape(_site_label(sk))} — Video Search</b>\nChoose how many latest results to fetch:</blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=_limit_keyboard(sk, "vid", f"wl:smenu:{sk}"),
        )
        return

    if data.startswith("wl:lim:"):
        _, _, mode, sk, lim_raw = data.split(":", 4)
        await query.answer()
        if lim_raw == "custom":
            context.user_data["awaiting_watch"] = {"kind": "custom_limit", "site_key": sk}
            await query.message.edit_text(
                f"<blockquote>🔢 Send result count (1–50) for <b>{html.escape(_site_label(sk))}</b>:</blockquote>",
                parse_mode=ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data=f"wl:svid:{sk}")]]),
            )
            return
        lim = int(lim_raw)
        context.user_data["awaiting_watch"] = {"kind": "search_videos", "site_key": sk, "limit": lim}
        await query.message.edit_text(
            f"<blockquote>🌐 Send the keyword to search on <b>{html.escape(_site_label(sk))}</b> (Latest {lim}):</blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data=f"wl:svid:{sk}")]]),
        )
        return

    if data.startswith("wl:url:"):
        sk = data.split(":", 2)[2]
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
        added = add_watchlist_item(entry["site_key"], entry["url"], label=entry["label"])
        await query.answer(f"Following {entry['label']}" if added else "Already following")
        return

    if data.startswith("wl:mf:"):
        ck = data.split(":", 2)[2]
        entry = (context.bot_data.get("wl_cache") or {}).get(ck)
        if not entry:
            await query.answer("Expired — try again", show_alert=True)
            return
        await query.answer("Fetching latest 5...")
        posts = await asyncio.to_thread(get_watchlist_model_posts, entry["site_key"], entry["url"], 5)
        await _send_video_list_card(query.message, entry["label"], _site_label(entry["site_key"]), posts)
        return

    if data.startswith("wl:list:"):
        scope_sk = data.split(":", 2)[2]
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
        await _send_video_list_card(query.message, it["label"], _site_label(it["site_key"]), posts)
        return

    if data.startswith("wl:del:"):
        parts = data.split(":")
        wid = parts[2]
        scope_sk = parts[3] if len(parts) > 3 else "all"
        removed = remove_watchlist_item(wid)
        await query.answer("Unfollowed" if removed else "Not found", show_alert=not removed)
        await _show_following_rich(query.message.chat_id, context, scope_sk)
        return

    if data == "wl:check":
        await query.answer("Checking followed models...")
        cnt = await poll_watchlist(context.bot, query.message.chat_id)
        await query.message.reply_text(
            f"<blockquote>👁 Watchlist check complete: <b>{cnt}</b> new video(s).</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    await query.answer()
