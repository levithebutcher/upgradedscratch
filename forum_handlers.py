# forum_handlers.py
# ---------------------------------------------------------------
# /forums browser, inline button callbacks, hybrid chat-input
# filter parsing, live progress updates, aur /stop session state.
# ---------------------------------------------------------------

import asyncio
import hashlib
import html
import logging
import re
import time
from datetime import datetime, time as dt_time, timedelta
from urllib.parse import urlparse

from telegram import Update
from telegram.constants import ChatType, ParseMode
from telegram.ext import ContextTypes

from config import MAX_SCRAPE_RESULTS
from keyboards import (
    build_date_range_keyboard,
    build_filter_menu_keyboard,
    build_forum_picker_keyboard,
    build_latest_n_keyboard,
    build_relative_time_keyboard,
    build_stop_keyboard,
    build_time_range_keyboard,
)
from polling import send_formatted_post
from scraper import get_filtered_forum_posts, get_post_details, get_usable_forums
from storage import get_user_settings
from time_filters import (
    IST,
    FilterSpec,
    make_date_range_filter,
    make_latest_filter,
    make_relative_filter,
    make_time_range_filter,
    make_today_filter,
    now_ist,
    parse_filter_input,
)

logger = logging.getLogger(__name__)

# Per-chat scrape state
_active_scrapes: set[int] = set()
_cancelled_chats: set[int] = set()


def is_chat_busy(chat_id: int) -> bool:
    return chat_id in _active_scrapes


def start_scrape(chat_id: int) -> None:
    _cancelled_chats.discard(chat_id)
    _active_scrapes.add(chat_id)


def end_scrape(chat_id: int) -> None:
    _active_scrapes.discard(chat_id)
    _cancelled_chats.discard(chat_id)


def request_stop(chat_id: int) -> bool:
    """Stop request register karein; True return karta hai agar scrape active tha."""
    was_active = chat_id in _active_scrapes
    if was_active:
        _cancelled_chats.add(chat_id)
    return was_active


def is_scrape_cancelled(chat_id: int) -> bool:
    return chat_id in _cancelled_chats


# ===============================================================
# FORUM REGISTRY HELPERS (64-byte callback limit safe)
# ===============================================================

def _forum_store(context: ContextTypes.DEFAULT_TYPE) -> dict[str, dict]:
    bot_data = getattr(context, "bot_data", None)
    if not isinstance(bot_data, dict):
        return {}
    return bot_data.setdefault("forums_by_id", {})


def register_forums(context: ContextTypes.DEFAULT_TYPE, forums: list[dict]) -> None:
    store = _forum_store(context)
    for item in forums:
        store[str(item["id"])] = dict(item)


def register_custom_forum_url(context: ContextTypes.DEFAULT_TYPE, forum_url: str) -> dict:
    """Manually pasted /forum/ URL ko short forum ID ke saath register karein."""
    m = re.search(r"/forum/(\d+)(?:-|/|$)", forum_url, re.I)
    if m:
        fid = m.group(1)
    else:
        fid = "c" + hashlib.md5(forum_url.encode("utf-8")).hexdigest()[:8]

    store = _forum_store(context)
    existing = store.get(fid)
    if existing and existing.get("url") == forum_url:
        return existing

    slug = urlparse(forum_url).path.strip("/").split("/")[-1]
    slug_clean = re.sub(r"^\d+-", "", slug).replace("-", " ").strip()
    title = slug_clean.title() if slug_clean else "Custom Forum"
    info = {"id": fid, "title": title, "url": forum_url, "stats": ""}
    store[fid] = info
    return info


def get_registered_forum(context: ContextTypes.DEFAULT_TYPE, forum_id: str) -> dict | None:
    return _forum_store(context).get(str(forum_id))


def _set_awaiting_filter(
    context: ContextTypes.DEFAULT_TYPE,
    forum_id: str,
    expected_kind: str | None = None,
) -> None:
    user_data = getattr(context, "user_data", None)
    if isinstance(user_data, dict):
        user_data["awaiting_filter"] = {
            "forum_id": str(forum_id),
            "expected_kind": expected_kind,
        }


def clear_awaiting_filter(context: ContextTypes.DEFAULT_TYPE) -> None:
    user_data = getattr(context, "user_data", None)
    if isinstance(user_data, dict):
        user_data.pop("awaiting_filter", None)


# ===============================================================
# TEXT TEMPLATES
# ===============================================================

def _filter_menu_text(forum: dict) -> str:
    title = html.escape(forum.get("title") or "Selected Forum")
    stats = forum.get("stats")
    stats_line = f" ({html.escape(stats)})" if stats else ""
    return (
        f"📂 <b>Selected:</b> {title}{stats_line}\n"
        "🕒 <b>Timezone:</b> IST (UTC+05:30)\n\n"
        "Button chunein <b>YA</b> seedha chat mein type karein:\n"
        "• <code>5</code> / <code>last 10</code> — latest N posts\n"
        "• <code>today</code> / <code>aaj</code> — aaj ke posts\n"
        "• <code>last 2h</code> / <code>30m</code> — relative time\n"
        "• <code>10am - 6pm</code> / <code>10:00 - 18:00</code> — time range\n"
        "• <code>1 dec 2026 - 5 dec 2026</code> — date range"
    )


def _subprompt_text(forum: dict, kind: str) -> str:
    title = html.escape(forum.get("title") or "Selected Forum")
    if kind == "latest_n":
        return (
            f"📂 <b>{title}</b>\n\n"
            f"🔢 Kitne latest posts chahiye? (1–{MAX_SCRAPE_RESULTS})\n"
            "Button tap karein ya chat mein number bhejein (e.g. <code>12</code>):"
        )
    if kind == "relative":
        return (
            f"📂 <b>{title}</b>\n\n"
            "⏱️ Kitne ghante / minute pehle tak ke posts chahiye?\n"
            "Button tap karein ya type karein (e.g. <code>45m</code>, <code>3h</code>, <code>last 2 hours</code>):"
        )
    if kind == "time_range":
        today_str = now_ist().strftime("%d %b %Y")
        return (
            f"📂 <b>{title}</b>\n\n"
            f"🕒 Time Range chunein (<b>IST — {today_str}</b>):\n"
            "Preset tap karein ya chat mein type karein:\n"
            "• <code>10am - 6pm</code>\n"
            "• <code>10:00 - 18:00</code>\n"
            "• <code>subah 10 se shaam 6</code>\n"
            "• <code>14 dec 10pm - 15 dec 2am</code>"
        )
    return (
        f"📂 <b>{title}</b>\n\n"
        "🗓️ Date Range chunein (<b>IST</b>):\n"
        "Preset tap karein ya chat mein type karein:\n"
        "• <code>1 dec 2026 - 5 dec 2026</code>\n"
        "• <code>2026-12-01 to 2026-12-05</code>\n"
        "• <code>5 dec 2026</code> (single date)"
    )


def _invalid_input_hint(expected_kind: str | None) -> str:
    if expected_kind == "latest_n":
        return f"❌ Kripya <code>1</code> se <code>{MAX_SCRAPE_RESULTS}</code> ke beech number likhein (e.g. <code>10</code>)."
    if expected_kind == "relative":
        return "❌ Format samajh nahi aaya. Examples: <code>30m</code>, <code>2h</code>, <code>last 4 hours</code>"
    if expected_kind == "time_range":
        return "❌ Time format samajh nahi aaya. Examples: <code>10am - 6pm</code>, <code>10:00 - 18:00</code>, <code>subah 10 se shaam 6</code>"
    if expected_kind == "date_range":
        return "❌ Date format samajh nahi aaya. Examples: <code>1 dec 2026 - 5 dec 2026</code>, <code>2026-12-01 to 2026-12-05</code>"
    return (
        "❌ Input samajh nahi aaya. Examples:\n"
        "• <code>5</code> | <code>today</code> | <code>last 2h</code>\n"
        "• <code>10am - 6pm</code> | <code>1 dec 2026 - 5 dec 2026</code>"
    )


# ===============================================================
# ENTRY COMMAND: /forums
# ===============================================================

async def cmd_forums(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    if not message:
        return

    clear_awaiting_filter(context)
    status_msg = await message.reply_text("🔍 Usable video forums load kar raha hoon...")
    try:
        forums = await asyncio.to_thread(get_usable_forums)
    except Exception as e:
        logger.error(f"Failed to fetch forums list: {e}")
        await status_msg.edit_text(f"❌ Forums load nahi ho paaye: {str(e)[:300]}")
        return

    if not forums:
        await status_msg.edit_text("❌ Koi usable video forum nahi mila.")
        return

    register_forums(context, forums)
    markup, page, total_pages = build_forum_picker_keyboard(forums, page=0)
    await status_msg.edit_text(
        f"📂 <b>Usable Video Forums</b> (Page {page + 1}/{total_pages})\n\n"
        "Neeche se koi forum chunein (ya manually koi forum/topic URL bhej dein):",
        parse_mode=ParseMode.HTML,
        reply_markup=markup,
    )


async def show_filter_menu_for_url(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    forum_url: str,
) -> None:
    """Manually pasted /forum/ URL ke liye hybrid Filter Menu kholein."""
    message = update.effective_message
    if not message:
        return
    forum = register_custom_forum_url(context, forum_url)
    _set_awaiting_filter(context, forum["id"], expected_kind=None)
    await message.reply_text(
        _filter_menu_text(forum),
        parse_mode=ParseMode.HTML,
        reply_markup=build_filter_menu_keyboard(forum["id"], include_back=True),
    )


# ===============================================================
# FILTERED SCRAPE RUNNER
# ===============================================================

async def execute_filtered_scrape(
    bot,
    chat_id: int,
    user_id: int,
    forum: dict,
    filter_spec: FilterSpec,
    *,
    status_msg=None,
    reply_to_message_id: int | None = None,
) -> None:
    if is_chat_busy(chat_id):
        txt = "⚠️ Is chat mein pehle se ek scrape chal raha hai. Rokne ke liye /stop use karein."
        if status_msg:
            try:
                await status_msg.edit_text(txt)
                return
            except Exception:
                pass
        await bot.send_message(chat_id=chat_id, text=txt)
        return

    start_scrape(chat_id)
    forum_title = html.escape(forum.get("title") or "Forum")
    label_esc = html.escape(filter_spec.label)

    if status_msg is None:
        status_msg = await bot.send_message(
            chat_id=chat_id,
            text=f"🔍 <b>{forum_title}</b>\n⏳ Scanning: <code>{label_esc}</code>...",
            parse_mode=ParseMode.HTML,
            reply_markup=build_stop_keyboard(),
        )
    else:
        try:
            await status_msg.edit_text(
                f"🔍 <b>{forum_title}</b>\n⏳ Scanning: <code>{label_esc}</code>...",
                parse_mode=ParseMode.HTML,
                reply_markup=build_stop_keyboard(),
            )
        except Exception:
            pass

    loop = asyncio.get_running_loop()
    last_edit_ts = 0.0
    scan_done = False

    def _on_progress(page: int, found: int, max_pages: int) -> None:
        nonlocal last_edit_ts
        if scan_done or is_scrape_cancelled(chat_id):
            return
        now_t = time.monotonic()
        if page == 1 and now_t - last_edit_ts < 1.0:
            return
        if page > 1 and now_t - last_edit_ts < 2.5:
            return
        last_edit_ts = now_t

        async def _edit():
            if scan_done or is_scrape_cancelled(chat_id):
                return
            try:
                await status_msg.edit_text(
                    f"🔍 <b>{forum_title}</b> ({label_esc})\n"
                    f"📄 Page {page}/{max_pages} scan ho raha hai... ({found} matching post(s))",
                    parse_mode=ParseMode.HTML,
                    reply_markup=build_stop_keyboard(),
                )
            except Exception:
                pass

        asyncio.run_coroutine_threadsafe(_edit(), loop)

    settings = get_user_settings(user_id)
    mode = settings["mode"]
    priority = settings["priority"]
    cancel_fn = lambda cid=chat_id: is_scrape_cancelled(cid)

    try:
        result = await asyncio.to_thread(
            get_filtered_forum_posts,
            forum["url"],
            filter_spec,
            _on_progress,
            cancel_fn,
        )
        scan_done = True

        if result.get("cancelled") or cancel_fn():
            try:
                await status_msg.edit_text("🛑 Scraping rok di gayi.")
            except Exception:
                pass
            return

        posts = result.get("posts") or []
        if not posts:
            try:
                await status_msg.edit_text(
                    f"ℹ️ <b>{forum_title}</b> mein <code>{label_esc}</code> ke liye koi post nahi mila.",
                    parse_mode=ParseMode.HTML,
                )
            except Exception:
                pass
            return

        try:
            await status_msg.edit_text(
                f"✅ <b>{len(posts)} post(s) mile</b> ({label_esc}).\n"
                "Streaming links nikaal kar bhej raha hoon...",
                parse_mode=ParseMode.HTML,
                reply_markup=build_stop_keyboard(),
            )
        except Exception:
            pass

        sent_count = 0
        for i, post in enumerate(posts):
            if cancel_fn():
                break
            try:
                details = await asyncio.to_thread(
                    get_post_details, post["url"], priority=priority
                )
                if cancel_fn():
                    break
                await send_formatted_post(
                    bot,
                    chat_id,
                    details,
                    mode=mode,
                    reply_to_message_id=reply_to_message_id,
                    cancel_check=cancel_fn,
                )
                sent_count += 1
            except Exception as e:
                logger.error(f"Failed to process {post['url']}: {e}")
                if not cancel_fn():
                    await bot.send_message(chat_id=chat_id, text=f"❌ Failed: {post['url']}")
            if i < len(posts) - 1 and not cancel_fn():
                await asyncio.sleep(0.4)

        if cancel_fn():
            summary = f"🛑 Scraping roka gaya. ({sent_count}/{len(posts)} posts bheje gaye)"
        elif result.get("truncated"):
            summary = (
                f"✅ <b>{sent_count}/{len(posts)} posts bheje gaye</b> ({label_esc}).\n"
                f"ℹ️ Safety cap ({MAX_SCRAPE_RESULTS} posts) reach hua — baaki ke liye chhoti range chunein."
            )
        else:
            summary = f"✅ <b>Done!</b> {sent_count}/{len(posts)} posts bheje gaye ({label_esc})."

        try:
            await status_msg.edit_text(summary, parse_mode=ParseMode.HTML)
        except Exception:
            await bot.send_message(chat_id=chat_id, text=summary, parse_mode=ParseMode.HTML)

    except Exception as e:
        scan_done = True
        logger.exception(f"Filtered scrape failed: {e}")
        try:
            await status_msg.edit_text(f"❌ Error: {str(e)[:500]}")
        except Exception:
            pass
    finally:
        end_scrape(chat_id)


# ===============================================================
# HYBRID CHAT TEXT INPUT HANDLER
# ===============================================================

async def try_handle_filter_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    """
    Agar user forum select karke filter input state mein ho toh typed text parse karein.
    Returns True agar message handle ho gaya, False agar normal message flow chalna chahiye.
    """
    user_data = getattr(context, "user_data", None)
    if not isinstance(user_data, dict):
        return False
    awaiting = user_data.get("awaiting_filter")
    if not isinstance(awaiting, dict):
        return False

    message = update.effective_message
    user = update.effective_user
    if not message or not user or not message.text:
        return False

    forum = get_registered_forum(context, awaiting.get("forum_id", ""))
    if not forum:
        clear_awaiting_filter(context)
        return False

    expected_kind = awaiting.get("expected_kind")
    spec = parse_filter_input(message.text, expected_kind=expected_kind)
    if spec is None:
        await message.reply_text(
            _invalid_input_hint(expected_kind),
            parse_mode=ParseMode.HTML,
        )
        return True

    clear_awaiting_filter(context)
    reply_to = (
        message.message_id
        if update.effective_chat and update.effective_chat.type != ChatType.PRIVATE
        else None
    )
    await execute_filtered_scrape(
        context.bot,
        message.chat_id,
        user.id,
        forum,
        spec,
        reply_to_message_id=reply_to,
    )
    return True


# ===============================================================
# CALLBACK QUERY ROUTER
# ===============================================================

def _preset_to_filter_spec(preset: str) -> FilterSpec | None:
    now = now_ist()
    if preset.startswith("n_"):
        try:
            return make_latest_filter(int(preset[2:]))
        except ValueError:
            return None
    if preset == "rel_30m":
        return make_relative_filter(minutes=30, ref_now=now)
    if preset == "rel_2h":
        return make_relative_filter(hours=2, ref_now=now)
    if preset == "rel_6h":
        return make_relative_filter(hours=6, ref_now=now)
    if preset == "rel_12h":
        return make_relative_filter(hours=12, ref_now=now)
    if preset == "rel_24h":
        return make_relative_filter(hours=24, ref_now=now)

    today = now.date()
    if preset == "tr_6_12":
        return make_time_range_filter(
            datetime.combine(today, dt_time(6, 0), tzinfo=IST),
            datetime.combine(today, dt_time(12, 0), tzinfo=IST),
        )
    if preset == "tr_12_18":
        return make_time_range_filter(
            datetime.combine(today, dt_time(12, 0), tzinfo=IST),
            datetime.combine(today, dt_time(18, 0), tzinfo=IST),
        )
    if preset == "tr_18_24":
        return make_time_range_filter(
            datetime.combine(today, dt_time(18, 0), tzinfo=IST),
            datetime.combine(today, dt_time(23, 59, 59), tzinfo=IST),
        )
    if preset == "tr_10_18":
        return make_time_range_filter(
            datetime.combine(today, dt_time(10, 0), tzinfo=IST),
            datetime.combine(today, dt_time(18, 0), tzinfo=IST),
        )

    if preset == "dr_yday":
        y = today - timedelta(days=1)
        return make_date_range_filter(y, y)
    if preset == "dr_3d":
        return make_date_range_filter(today - timedelta(days=2), today)
    if preset == "dr_7d":
        return make_date_range_filter(today - timedelta(days=6), today)
    return None


async def handle_forum_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    if not query or not query.data:
        return

    data = query.data
    user = update.effective_user
    message = query.message
    if not user or not message:
        await query.answer()
        return

    if data == "noop":
        await query.answer()
        return

    if data == "fcancel":
        clear_awaiting_filter(context)
        await query.answer("Cancelled")
        try:
            await query.edit_message_text("❌ Cancelled.")
        except Exception:
            pass
        return

    if data == "fstop":
        clear_awaiting_filter(context)
        was_active = request_stop(message.chat_id)
        await query.answer("Stopping..." if was_active else "No active scrape")
        return

    # Paginated forum list: fp:<page>
    if data.startswith("fp:"):
        clear_awaiting_filter(context)
        try:
            page = int(data.split(":", 1)[1])
        except ValueError:
            page = 0
        await query.answer()
        try:
            forums = await asyncio.to_thread(get_usable_forums)
        except Exception as e:
            await query.edit_message_text(f"❌ Forums load nahi ho paaye: {str(e)[:300]}")
            return
        if not forums:
            await query.edit_message_text("❌ Koi usable video forum nahi mila.")
            return
        register_forums(context, forums)
        markup, page, total_pages = build_forum_picker_keyboard(forums, page=page)
        await query.edit_message_text(
            f"📂 <b>Usable Video Forums</b> (Page {page + 1}/{total_pages})\n\n"
            "Neeche se koi forum chunein (ya manually koi forum/topic URL bhej dein):",
            parse_mode=ParseMode.HTML,
            reply_markup=markup,
        )
        return

    # Forum selected: fs:<forum_id>
    if data.startswith("fs:"):
        fid = data.split(":", 1)[1]
        forum = get_registered_forum(context, fid)
        if not forum:
            # Try refreshing forum list once agar cache/restart hua ho
            try:
                forums = await asyncio.to_thread(get_usable_forums)
                register_forums(context, forums)
                forum = get_registered_forum(context, fid)
            except Exception:
                forum = None
        if not forum:
            await query.answer("Forum expire ho gaya — /forums dubara chalayein.", show_alert=True)
            return

        await query.answer()
        _set_awaiting_filter(context, fid, expected_kind=None)
        await query.edit_message_text(
            _filter_menu_text(forum),
            parse_mode=ParseMode.HTML,
            reply_markup=build_filter_menu_keyboard(fid, include_back=True),
        )
        return

    # Filter menu action: fm:<forum_id>:<action>
    if data.startswith("fm:"):
        parts = data.split(":", 2)
        if len(parts) != 3:
            await query.answer()
            return
        _, fid, action = parts
        forum = get_registered_forum(context, fid)
        if not forum:
            await query.answer("Session expire ho gaya — /forums chalayein.", show_alert=True)
            return

        await query.answer()
        if action == "latest5":
            clear_awaiting_filter(context)
            await execute_filtered_scrape(
                context.bot, message.chat_id, user.id, forum, make_latest_filter(5), status_msg=message
            )
            return
        if action == "today":
            clear_awaiting_filter(context)
            await execute_filtered_scrape(
                context.bot, message.chat_id, user.id, forum, make_today_filter(), status_msg=message
            )
            return
        if action == "latestn":
            _set_awaiting_filter(context, fid, expected_kind="latest_n")
            await query.edit_message_text(
                _subprompt_text(forum, "latest_n"),
                parse_mode=ParseMode.HTML,
                reply_markup=build_latest_n_keyboard(fid),
            )
            return
        if action == "rel":
            _set_awaiting_filter(context, fid, expected_kind="relative")
            await query.edit_message_text(
                _subprompt_text(forum, "relative"),
                parse_mode=ParseMode.HTML,
                reply_markup=build_relative_time_keyboard(fid),
            )
            return
        if action == "trange":
            _set_awaiting_filter(context, fid, expected_kind="time_range")
            await query.edit_message_text(
                _subprompt_text(forum, "time_range"),
                parse_mode=ParseMode.HTML,
                reply_markup=build_time_range_keyboard(fid),
            )
            return
        if action == "drange":
            _set_awaiting_filter(context, fid, expected_kind="date_range")
            await query.edit_message_text(
                _subprompt_text(forum, "date_range"),
                parse_mode=ParseMode.HTML,
                reply_markup=build_date_range_keyboard(fid),
            )
            return

    # Quick preset execution: fq:<forum_id>:<preset>
    if data.startswith("fq:"):
        parts = data.split(":", 2)
        if len(parts) != 3:
            await query.answer()
            return
        _, fid, preset = parts
        forum = get_registered_forum(context, fid)
        if not forum:
            await query.answer("Session expire ho gaya — /forums chalayein.", show_alert=True)
            return

        spec = _preset_to_filter_spec(preset)
        if spec is None:
            await query.answer("Invalid preset", show_alert=True)
            return

        await query.answer()
        clear_awaiting_filter(context)
        await execute_filtered_scrape(
            context.bot, message.chat_id, user.id, forum, spec, status_msg=message
        )
        return

    await query.answer()
