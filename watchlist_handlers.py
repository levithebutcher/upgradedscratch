# watchlist_handlers.py
# ---------------------------------------------------------------
# Admin-only /watch command + interactive model watchlist menu
# + polling helper for followed models/creators across:
#   hornysapiens, viralxxxporn, xvideo, leakedzone, ripcams, thotchicks
# ---------------------------------------------------------------

import asyncio
import html
import logging

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ParseMode
from telegram.ext import ContextTypes

from config import is_admin
from state_backup import sync_state_to_pinned
from storage import (
    add_watchlist_item,
    get_watchlist,
    is_post_sent,
    mark_post_sent,
    remove_watchlist_item,
)
from watchlist_adapters import (
    WATCHLIST_SITES,
    detect_watchlist_site_key,
    get_watchlist_model_posts,
    search_watchlist_models,
)

logger = logging.getLogger(__name__)


def _watchlist_menu_text(items: list[dict]) -> str:
    if not items:
        return (
            "<blockquote>👁 <b>Model Watchlist</b> (0)\n"
            "• Koi model follow nahi kiya gaya.\n\n"
            "<b>Add karne ke 2 tarike:</b>\n"
            "• <code>/watch add &lt;model_url&gt;</code>\n"
            "• <code>/watch search &lt;site&gt; &lt;name&gt;</code>\n"
            f"<i>Sites: {', '.join(WATCHLIST_SITES.keys())}</i></blockquote>"
        )
    lines = [f"<blockquote>👁 <b>Model Watchlist</b> ({len(items)})"]
    for i, it in enumerate(items[:20], 1):
        lbl = html.escape(it["label"][:35])
        sk = html.escape(WATCHLIST_SITES.get(it["site_key"], {}).get("label", it["site_key"]))
        lines.append(f"{i}. <b>{lbl}</b> • <code>{sk}</code>")
    if len(items) > 20:
        lines.append(f"<i>+{len(items) - 20} more</i>")
    lines.append("\n<i>Tip: /watch add &lt;url&gt; • /watch search &lt;site&gt; &lt;name&gt;</i></blockquote>")
    return "\n".join(lines)


def _watchlist_keyboard(items: list[dict]) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    for it in items[:12]:
        lbl = it["label"][:24]
        rows.append([InlineKeyboardButton(f"🗑 {lbl}", callback_data=f"wl:del:{it['id']}")])
    rows.append([
        InlineKeyboardButton("🔄 Check Now", callback_data="wl:check"),
        InlineKeyboardButton("📌 Backup Now", callback_data="wl:backup"),
    ])
    rows.append([InlineKeyboardButton("❌ Close", callback_data="wl:close")])
    return InlineKeyboardMarkup(rows)


async def poll_watchlist(bot, target_chat_id: int | str) -> int:
    """Check all followed models/creators and send only brand-new video links."""
    items = get_watchlist()
    if not items:
        return 0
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
        # Mark oldest -> newest and send a single compact card per model per cycle
        site_lbl = WATCHLIST_SITES.get(sk, {}).get("label", sk)
        lines = [f"<blockquote>👁 <b>{html.escape(mlabel)}</b> • <code>{html.escape(site_lbl)}</code>"]
        for p in new_posts[:5]:
            lines.append(f"• <a href=\"{html.escape(p['url'], quote=True)}\">{html.escape(p['title'][:85])}</a>")
        lines.append("</blockquote>")
        try:
            await bot.send_message(
                chat_id=target_chat_id,
                text="\n".join(lines),
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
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

    args = list(context.args or [])
    if not args:
        items = get_watchlist()
        await msg.reply_text(
            _watchlist_menu_text(items),
            parse_mode=ParseMode.HTML,
            reply_markup=_watchlist_keyboard(items),
        )
        return

    sub = args[0].lower()
    if sub == "add" and len(args) >= 2:
        url = args[1].strip()
        sk = detect_watchlist_site_key(url)
        if not sk:
            await msg.reply_text(
                f"<blockquote>⚠️ Unsupported URL.\nSupported: <code>{', '.join(WATCHLIST_SITES.keys())}</code></blockquote>",
                parse_mode=ParseMode.HTML,
            )
            return
        label = " ".join(args[2:]).strip() or url.rstrip("/").split("/")[-1].replace("-", " ").title()
        added = add_watchlist_item(sk, url, label=label, item_type="model")
        if added:
            await sync_state_to_pinned(context.bot)
            await msg.reply_text(
                f"<blockquote>✅ Added <b>{html.escape(label)}</b> (<code>{sk}</code>) to watchlist!</blockquote>",
                parse_mode=ParseMode.HTML,
            )
        else:
            await msg.reply_text("<blockquote>ℹ️ Already in watchlist.</blockquote>", parse_mode=ParseMode.HTML)
        return

    if sub == "search" and len(args) >= 3:
        sk = args[1].lower()
        if sk not in WATCHLIST_SITES:
            await msg.reply_text(
                f"<blockquote>⚠️ Unknown site <code>{html.escape(sk)}</code>.\nSites: <code>{', '.join(WATCHLIST_SITES.keys())}</code></blockquote>",
                parse_mode=ParseMode.HTML,
            )
            return
        q = " ".join(args[2:]).strip()
        status = await msg.reply_text(f"<blockquote>🔎 Searching <b>{html.escape(sk)}</b> for <code>{html.escape(q)}</code>...</blockquote>", parse_mode=ParseMode.HTML)
        results = await asyncio.to_thread(search_watchlist_models, sk, q, 6)
        if not results:
            await status.edit_text("<blockquote>❌ No models found. Try direct <code>/watch add &lt;model_url&gt;</code>.</blockquote>", parse_mode=ParseMode.HTML)
            return
        store = context.bot_data.setdefault("wl_search_cache", {})
        btns = []
        for idx, r in enumerate(results):
            key = f"{sk}:{idx}:{abs(hash(r['url'])) % 100000}"
            store[key] = r
            btns.append([InlineKeyboardButton(f"➕ {r['label'][:36]}", callback_data=f"wl:add:{key}")])
        btns.append([InlineKeyboardButton("❌ Close", callback_data="wl:close")])
        await status.edit_text(
            f"<blockquote>👁 <b>{html.escape(WATCHLIST_SITES[sk]['label'])}</b> matches for <code>{html.escape(q)}</code></blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup(btns),
        )
        return

    items = get_watchlist()
    await msg.reply_text(
        _watchlist_menu_text(items),
        parse_mode=ParseMode.HTML,
        reply_markup=_watchlist_keyboard(items),
    )


async def handle_watchlist_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    user = update.effective_user
    if not query or not user or not is_admin(user.id):
        if query:
            await query.answer("Admin only", show_alert=True)
        return
    data = query.data or ""
    if data == "wl:close":
        await query.answer()
        try:
            await query.message.delete()
        except Exception:
            pass
        return

    if data == "wl:backup":
        ok = await sync_state_to_pinned(context.bot, force=True)
        await query.answer("Pinned backup synced ✅" if ok else "Backup skipped/failed", show_alert=not ok)
        return

    if data == "wl:check":
        await query.answer("Checking watchlist...")
        cnt = await poll_watchlist(context.bot, query.message.chat_id)
        await query.message.reply_text(
            f"<blockquote>👁 Watchlist check done: <b>{cnt}</b> new video(s).</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    if data.startswith("wl:del:"):
        wid = data.split(":", 2)[2]
        removed = remove_watchlist_item(wid)
        if removed:
            await sync_state_to_pinned(context.bot)
            await query.answer("Removed ✅")
        else:
            await query.answer("Not found", show_alert=True)
        items = get_watchlist()
        try:
            await query.message.edit_text(
                _watchlist_menu_text(items),
                parse_mode=ParseMode.HTML,
                reply_markup=_watchlist_keyboard(items),
            )
        except Exception:
            pass
        return

    if data.startswith("wl:add:"):
        key = data.split(":", 2)[2]
        entry = (context.bot_data.get("wl_search_cache") or {}).get(key)
        if not entry:
            await query.answer("Expired — search again", show_alert=True)
            return
        added = add_watchlist_item(entry["site_key"], entry["url"], label=entry["label"])
        if added:
            await sync_state_to_pinned(context.bot)
            await query.answer(f"Added {entry['label']} ✅")
        else:
            await query.answer("Already in watchlist")
        return

    await query.answer()
