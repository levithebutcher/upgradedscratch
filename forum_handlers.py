# forum_handlers.py
# ---------------------------------------------------------------
# /forums browser, inline button callbacks, hybrid chat-input
# filter parsing, ephemeral UI cleanup, re-surfaced menu, and /stop state.
# ---------------------------------------------------------------

import asyncio
import hashlib
import html
import logging
import re
import time
from datetime import datetime, time as dt_time, timedelta
from urllib.parse import urlparse

from telegram import CallbackQuery, Update
from telegram.constants import ChatType, ParseMode
from telegram.error import BadRequest, TelegramError
from telegram.ext import ContextTypes

from config import ADMIN_MAX_LATEST_N, MAX_SCRAPE_RESULTS, is_admin
from keyboards import (
    build_conflict_resume_keyboard,
    build_date_range_keyboard,
    build_filter_menu_keyboard,
    build_forum_picker_keyboard,
    build_latest_n_keyboard,
    build_search_keyboard,
    build_site_picker_keyboard,
    build_stop_keyboard,
    build_today_keyboard,
)
from polling import (
    _adaptive_post_delay,
    _append_card_thumb_fallback,
    _call_with_retry_after,
    prefetch_post_details_batch,
    prefetch_post_thumbnail,
    send_formatted_post,
)
from scraper_common import has_post_actionable_content
from site_router import (
    SITE_LABELS,
    SUPPORTED_SITES,
    detect_site_key,
    get_filtered_forum_posts_for_site,
    get_post_details_for_site,
    get_usable_forums_for_site,
)
from storage import (
    _canonical_forum_key,
    clear_manual_job,
    get_manual_job,
    get_user_settings,
    mark_manual_job_post_done,
    restore_manual_job_posts,
    save_manual_job_checkpoint,
)
from time_filters import (
    IST,
    FilterSpec,
    apply_admin_filter_limits,
    deserialize_filter_spec,
    make_date_range_filter,
    make_latest_filter,
    make_relative_filter,
    make_time_range_filter,
    make_today_filter,
    now_ist,
    parse_filter_input,
    serialize_filter_spec,
)
from transfer_coordinator import (
    acquire_manual_direct_slot,
    finish_manual_status,
    is_direct_busy,
    is_polling_pending,
    make_direct_stage_callback,
    request_skip_manual,
    request_skip_polling,
    request_stop_polling_jobs,
    start_manual_status,
    update_manual_status,
    wait_for_polling_idle,
)

logger = logging.getLogger(__name__)

# Per-chat scrape state
_active_scrapes: set[int] = set()
_cancelled_chats: set[int] = set()
_PREFETCH_CONCURRENCY = 4
_MODE1_STREAM_BATCH = 15
_MODE2_STREAM_BATCH = 10


async def _send_post_error(bot, chat_id: int | str, url: str) -> None:
    """Single post failure notice safely bhejein."""
    try:
        await _call_with_retry_after(
            lambda u=url: bot.send_message(
                chat_id=chat_id,
                text=f"<blockquote>❌ Failed: <code>{html.escape(u)}</code></blockquote>",
                parse_mode=ParseMode.HTML,
            )
        )
    except TelegramError:
        pass


async def _prefetch_single_post(
    sem: asyncio.Semaphore,
    post: dict,
    *,
    priority: list,
    forum_title: str | None,
    site_key: str = "dropmms",
    cancel_check,
) -> dict:
    """Bounded concurrency ke saath single post ke details aur thumbnail prefetch karein."""
    async with sem:
        if cancel_check():
            return {"cancelled": True, "url": post["url"]}
        try:
            details = await asyncio.to_thread(
                get_post_details_for_site,
                post["url"],
                priority=priority,
                forum_name=forum_title,
                dt_ist=post.get("dt_ist"),
                site_key=site_key,
            )
            _append_card_thumb_fallback(details, post)
            if cancel_check():
                return {"cancelled": True, "url": post["url"]}
            has_links = has_post_actionable_content(details)
            image_bytes = await prefetch_post_thumbnail(details, cancel_check=cancel_check) if has_links else None
            return {
                "cancelled": False,
                "url": post["url"],
                "details": details,
                "image_bytes": image_bytes,
                "error": None,
            }
        except Exception as e:
            return {
                "cancelled": False,
                "url": post["url"],
                "details": None,
                "image_bytes": None,
                "error": e,
            }


def is_chat_busy(chat_id: int) -> bool:
    return chat_id in _active_scrapes


def start_scrape(chat_id: int) -> None:
    _cancelled_chats.discard(chat_id)
    _active_scrapes.add(chat_id)


def end_scrape(chat_id: int) -> None:
    _active_scrapes.discard(chat_id)
    _cancelled_chats.discard(chat_id)


def request_stop(chat_id: int) -> bool:
    """Register stop request strictly for this chat's manual scrape (never polling)."""
    was_active = chat_id in _active_scrapes
    if was_active:
        _cancelled_chats.add(chat_id)
    return was_active


def is_scrape_cancelled(chat_id: int) -> bool:
    return chat_id in _cancelled_chats


# ===============================================================
# SAFE TELEGRAM & EPHEMERAL HELPERS
# ===============================================================

async def _answer_query_safe(query, text: str | None = None, show_alert: bool = False) -> None:
    """Best-effort callback query answer (expired/old queries par crash na ho)."""
    if not query:
        return
    try:
        if text is not None:
            await query.answer(text, show_alert=show_alert)
        else:
            await query.answer()
    except BadRequest as e:
        logger.debug(f"Callback answer skipped: {e}")
    except TelegramError as e:
        logger.debug(f"Callback answer TelegramError: {e}")


async def _edit_message_safe(target, text: str, reply_markup=None, parse_mode=ParseMode.HTML) -> bool:
    """Safely edit a Message or CallbackQuery (handles Message not modified / deleted)."""
    if target is None:
        return False
    try:
        if isinstance(target, CallbackQuery) or "edit_message_text" in getattr(target, "__dict__", {}):
            await target.edit_message_text(text, parse_mode=parse_mode, reply_markup=reply_markup)
        else:
            await target.edit_text(text, parse_mode=parse_mode, reply_markup=reply_markup)
        return True
    except BadRequest as e:
        msg = str(e)
        if "Message is not modified" in msg:
            return True
        logger.debug(f"Safe edit skipped ({msg})")
        return False
    except TelegramError as e:
        logger.debug(f"Safe edit TelegramError: {e}")
        return False


async def delete_message_safe(msg_obj) -> None:
    """Best-effort ephemeral deletion for Message objects."""
    if msg_obj is None:
        return
    try:
        await msg_obj.delete()
    except Exception:
        pass


async def delete_message_id_safe(bot, chat_id: int | str, message_id: int | None) -> None:
    """Best-effort ephemeral deletion by chat_id and message_id."""
    if not bot or not message_id:
        return
    try:
        await bot.delete_message(chat_id=chat_id, message_id=message_id)
    except Exception:
        pass


def track_ephemeral_msg(
    context: ContextTypes.DEFAULT_TYPE,
    chat_id: int,
    message_id: int | None,
) -> None:
    """Track latest interactive menu/progress message so stale prompts can be cleaned."""
    user_data = getattr(context, "user_data", None)
    if isinstance(user_data, dict) and message_id:
        user_data[f"ephemeral_msg_{chat_id}"] = message_id


def clear_ephemeral_tracking(context: ContextTypes.DEFAULT_TYPE, chat_id: int) -> int | None:
    user_data = getattr(context, "user_data", None)
    if isinstance(user_data, dict):
        return user_data.pop(f"ephemeral_msg_{chat_id}", None)
    return None


async def cleanup_ephemeral_msg(
    context: ContextTypes.DEFAULT_TYPE,
    chat_id: int,
    *,
    exclude_msg_id: int | None = None,
) -> None:
    """Delete previously tracked ephemeral prompt/progress message if present."""
    old_id = clear_ephemeral_tracking(context, chat_id)
    if old_id and old_id != exclude_msg_id:
        await delete_message_id_safe(getattr(context, "bot", None), chat_id, old_id)


# ===============================================================
# FORUM REGISTRY HELPERS (64-byte callback limit safe)
# ===============================================================

def _forum_store(context: ContextTypes.DEFAULT_TYPE) -> dict[str, dict]:
    bot_data = getattr(context, "bot_data", None)
    if not isinstance(bot_data, dict):
        return {}
    return bot_data.setdefault("forums_by_id", {})


def _site_forum_cb_id(raw_id: str, site_key: str) -> str:
    rid = str(raw_id)
    prefixes = {
        "videmms": "v",
        "mmstown": "m",
        "mmsbee": "b",
        "desihub": "h",
        "desibabe": "d",
        "mmsmaza": "z",
        "desijugar": "j",
        "omaal63": "o",
    }
    pref = prefixes.get(site_key, "")
    if pref and not rid.startswith(pref):
        return f"{pref}{rid}"
    return rid


def register_forums(
    context: ContextTypes.DEFAULT_TYPE,
    forums: list[dict],
    site_key: str = "dropmms",
) -> list[dict]:
    store = _forum_store(context)
    out: list[dict] = []
    for item in forums:
        entry = dict(item)
        entry["site_key"] = site_key
        cb_id = _site_forum_cb_id(entry["id"], site_key)
        entry["id"] = cb_id
        store[cb_id] = entry
        out.append(entry)
    return out


def register_custom_forum_url(context: ContextTypes.DEFAULT_TYPE, forum_url: str) -> dict:
    """Register manually pasted /forum/ or /category/ URL under a short callback ID."""
    site_key = detect_site_key(forum_url) or "dropmms"
    m = re.search(r"/forum/(\d+)(?:-|/|$)", forum_url, re.I)
    if m:
        fid = _site_forum_cb_id(m.group(1), site_key)
    else:
        prefix = {
            "videmms": "vc",
            "mmstown": "mc",
            "mmsbee": "bc",
            "desihub": "hc",
            "desibabe": "dc",
            "mmsmaza": "zc",
            "desijugar": "jc",
            "omaal63": "oc",
        }.get(site_key, "c")
        fid = prefix + hashlib.md5(forum_url.encode("utf-8")).hexdigest()[:8]

    store = _forum_store(context)
    existing = store.get(fid)
    if existing and existing.get("url") == forum_url:
        return existing

    parsed = urlparse(forum_url)
    route_src = parsed.query if (parsed.query and "index.php" in (parsed.path or "").lower()) else (parsed.path or "")
    slug = route_src.strip("/").split("/")[-1]
    slug_clean = re.sub(r"^\d+-", "", slug).replace("-", " ").strip()
    title = slug_clean.title() if slug_clean else "Custom Forum"
    info = {"id": fid, "title": title, "url": forum_url, "stats": "", "site_key": site_key}
    store[fid] = info
    return info


def get_registered_forum(context: ContextTypes.DEFAULT_TYPE, forum_id: str) -> dict | None:
    return _forum_store(context).get(str(forum_id))


def _set_awaiting_filter(
    context: ContextTypes.DEFAULT_TYPE,
    forum_id: str,
    expected_kind: str | None = None,
    menu_msg_id: int | None = None,
) -> None:
    user_data = getattr(context, "user_data", None)
    if isinstance(user_data, dict):
        user_data["awaiting_filter"] = {
            "forum_id": str(forum_id),
            "expected_kind": expected_kind,
            "menu_msg_id": menu_msg_id,
        }


def clear_awaiting_filter(context: ContextTypes.DEFAULT_TYPE) -> None:
    user_data = getattr(context, "user_data", None)
    if isinstance(user_data, dict):
        user_data.pop("awaiting_filter", None)


# ===============================================================
# MINIMAL QUOTED ENGLISH TEMPLATES
# ===============================================================

def _filter_menu_text(forum: dict) -> str:
    title = html.escape(forum.get("title") or "Selected Forum")
    stats = forum.get("stats")
    stats_line = f" ({html.escape(stats)})" if stats else ""
    return (
        f"<blockquote>📂 <b>{title}</b>{stats_line}\n"
        "🕒 <i>IST (UTC+05:30)</i></blockquote>\n\n"
        "<blockquote><i>Tap a filter or type in chat:</i>\n"
        "<code>5</code> • <code>today</code> • <code>2h</code> • "
        "<code>10am-6pm</code> • <code>1 dec - 5 dec</code></blockquote>"
    )


def _completion_with_filter_menu(status_quote: str, forum: dict) -> str:
    """Combine completion status quote with same-forum filter menu below it."""
    return f"{status_quote}\n\n{_filter_menu_text(forum)}"


def _subprompt_text(forum: dict, kind: str, *, is_admin_user: bool = False) -> str:
    title = html.escape(forum.get("title") or "Selected Forum")
    if kind == "search":
        return (
            f"<blockquote>📂 <b>{title}</b> • Search\n"
            "🔍 Type keyword(s) in chat to search posts:\n"
            "<i>Example:</i> <code>viral</code> • <code>part 2</code> • <code>1080p</code></blockquote>"
        )
    if kind == "latest_n":
        max_n = ADMIN_MAX_LATEST_N if is_admin_user else MAX_SCRAPE_RESULTS
        ex = "<code>10</code> • <code>50</code> • <code>100</code>" if is_admin_user else "<code>3</code> • <code>10</code> • <code>18</code>"
        return (
            f"<blockquote>📂 <b>{title}</b> • Latest N\n"
            f"🔢 Tap preset or type <code>1–{max_n}</code> in chat:\n"
            f"<i>Example:</i> {ex}</blockquote>"
        )
    if kind == "today":
        today_str = now_ist().strftime("%d %b %Y")
        return (
            f"<blockquote>📂 <b>{title}</b> • <i>{today_str} IST</i>\n"
            "📅 Tap preset, or type <code>today</code> / hours / time range:\n"
            "<i>Example:</i> <code>today</code> • <code>30m</code> • <code>6h</code> • <code>10am - 6pm</code></blockquote>"
        )
    return (
        f"<blockquote>📂 <b>{title}</b> • Date Range (<i>IST</i>)\n"
        "🗓️ Tap preset or type dates / <code>today</code> in chat:\n"
        "<i>Example:</i> <code>today</code> • <code>yesterday</code> • <code>1 dec 2026 - 5 dec 2026</code></blockquote>"
    )


def _invalid_input_hint(expected_kind: str | None, *, is_admin_user: bool = False) -> str:
    max_n = ADMIN_MAX_LATEST_N if is_admin_user else MAX_SCRAPE_RESULTS
    if expected_kind == "search":
        return "<blockquote>❌ Enter keyword(s) to search. Example: <code>viral</code></blockquote>"
    if expected_kind == "latest_n":
        return f"<blockquote>❌ Enter a number between <code>1</code> and <code>{max_n}</code>. Example: <code>10</code></blockquote>"
    if expected_kind == "today":
        return "<blockquote>❌ Invalid time input. Try: <code>today</code>, <code>30m</code>, <code>6h</code>, <code>10am - 6pm</code></blockquote>"
    if expected_kind == "relative":
        return "<blockquote>❌ Invalid duration. Try: <code>30m</code>, <code>2h</code>, <code>last 4 hours</code></blockquote>"
    if expected_kind == "time_range":
        return "<blockquote>❌ Invalid time range. Try: <code>10am - 6pm</code>, <code>10:00 - 18:00</code></blockquote>"
    if expected_kind == "date_range":
        return "<blockquote>❌ Invalid date. Try: <code>today</code>, <code>yesterday</code>, <code>1 dec 2026 - 5 dec 2026</code></blockquote>"
    return (
        "<blockquote>❌ Invalid input. Try:\n"
        "<code>5</code> • <code>today</code> • <code>2h</code> • "
        "<code>10am-6pm</code> • <code>1 dec 2026 - 5 dec 2026</code></blockquote>"
    )


# ===============================================================
# ENTRY COMMAND: /forums
# ===============================================================

def _site_picker_text() -> str:
    return (
        "<blockquote>🌐 <b>ButcherScraper • Video Sites</b>\n"
        "<i>Choose a site to browse forums, or paste any topic/forum URL:</i></blockquote>"
    )


def _site_picker_markup():
    sites = tuple((k, SITE_LABELS.get(k, k)) for k in SUPPORTED_SITES)
    return build_site_picker_keyboard(sites)


async def _show_site_forums(
    target_msg,
    context: ContextTypes.DEFAULT_TYPE,
    chat_id: int,
    site_key: str,
    page: int = 0,
) -> None:
    sk = site_key if site_key in SUPPORTED_SITES else "dropmms"
    label = SITE_LABELS.get(sk, sk)
    if getattr(context, "user_data", None) is not None:
        context.user_data["forums_active_site"] = sk
    try:
        raw_forums = await asyncio.to_thread(get_usable_forums_for_site, sk)
    except Exception as e:
        logger.error(f"Failed to fetch {sk} forums list: {e}")
        clear_ephemeral_tracking(context, chat_id)
        await _edit_message_safe(
            target_msg,
            f"<blockquote>❌ Could not load <b>{html.escape(label)}</b> forums: <code>{html.escape(str(e)[:250])}</code></blockquote>",
            reply_markup=_site_picker_markup() if len(SUPPORTED_SITES) > 1 else None,
        )
        return
    if not raw_forums:
        clear_ephemeral_tracking(context, chat_id)
        await _edit_message_safe(
            target_msg,
            f"<blockquote>❌ No usable video forums found on <b>{html.escape(label)}</b>.</blockquote>",
            reply_markup=_site_picker_markup() if len(SUPPORTED_SITES) > 1 else None,
        )
        return
    forums = register_forums(context, raw_forums, site_key=sk)
    if len(forums) == 1 and sk in ("desihub", "desibabe", "mmsmaza", "desijugar", "omaal63"):
        sole = forums[0]
        track_ephemeral_msg(context, chat_id, getattr(target_msg, "message_id", None) or getattr(getattr(target_msg, "message", None), "message_id", None))
        _set_awaiting_filter(context, sole["id"], expected_kind=None, menu_msg_id=getattr(getattr(target_msg, "message", target_msg), "message_id", None))
        await _edit_message_safe(
            target_msg,
            _filter_menu_text(sole),
            reply_markup=build_filter_menu_keyboard(sole["id"], include_back=True),
        )
        return
    markup, page, total_pages = build_forum_picker_keyboard(
        forums,
        page=page,
        site_key=sk,
        show_sites_back=(len(SUPPORTED_SITES) > 1),
    )
    await _edit_message_safe(
        target_msg,
        f"<blockquote>📂 <b>{html.escape(label)} Forums</b> • Page {page + 1}/{total_pages}\n"
        "<i>Select a forum or send any link:</i></blockquote>",
        reply_markup=markup,
    )


async def cmd_forums(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    if not message:
        return

    chat_id = message.chat_id
    clear_awaiting_filter(context)
    if getattr(context, "user_data", None) is not None:
        context.user_data.pop("awaiting_poll_target", None)
    if not is_chat_busy(chat_id):
        await cleanup_ephemeral_msg(context, chat_id)

    if len(SUPPORTED_SITES) > 1:
        msg = await message.reply_text(
            _site_picker_text(),
            parse_mode=ParseMode.HTML,
            reply_markup=_site_picker_markup(),
        )
        if not is_chat_busy(chat_id):
            track_ephemeral_msg(context, chat_id, getattr(msg, "message_id", None))
        return

    status_msg = await message.reply_text(
        "<blockquote>⏳ Loading forums...</blockquote>",
        parse_mode=ParseMode.HTML,
    )
    if not is_chat_busy(chat_id):
        track_ephemeral_msg(context, chat_id, getattr(status_msg, "message_id", None))
    await _show_site_forums(status_msg, context, chat_id, "dropmms", page=0)


async def show_filter_menu_for_url(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    forum_url: str,
) -> None:
    """Open hybrid Filter Menu for a manually pasted /forum/ URL."""
    message = update.effective_message
    if not message:
        return
    chat_id = message.chat_id
    if not is_chat_busy(chat_id):
        await cleanup_ephemeral_msg(context, chat_id)

    forum = register_custom_forum_url(context, forum_url)
    menu_msg = await message.reply_text(
        _filter_menu_text(forum),
        parse_mode=ParseMode.HTML,
        reply_markup=build_filter_menu_keyboard(forum["id"], include_back=True),
    )
    msg_id = getattr(menu_msg, "message_id", None)
    track_ephemeral_msg(context, chat_id, msg_id)
    _set_awaiting_filter(context, forum["id"], expected_kind=None, menu_msg_id=msg_id)


# ===============================================================
# FILTERED SCRAPE RUNNER (Ephemeral Progress + Re-surfaced Card)
# ===============================================================

def _activate_resurfaced_menu(
    context: ContextTypes.DEFAULT_TYPE | None,
    chat_id: int,
    forum: dict,
    menu_msg_id: int | None,
) -> None:
    if context is not None and menu_msg_id:
        track_ephemeral_msg(context, chat_id, menu_msg_id)
        _set_awaiting_filter(context, forum["id"], expected_kind=None, menu_msg_id=menu_msg_id)


async def execute_filtered_scrape(
    bot,
    chat_id: int,
    user_id: int,
    forum: dict,
    filter_spec: FilterSpec,
    *,
    status_msg=None,
    reply_to_message_id: int | None = None,
    context: ContextTypes.DEFAULT_TYPE | None = None,
    resume_posts: list[dict] | None = None,
    skip_conflict_check: bool = False,
) -> None:
    if is_chat_busy(chat_id):
        txt = "<blockquote>⚠️ Scrape already running in this chat. Use /stop first.</blockquote>"
        if status_msg and await _edit_message_safe(status_msg, txt):
            return
        await bot.send_message(chat_id=chat_id, text=txt, parse_mode=ParseMode.HTML)
        return

    admin_user = is_admin(user_id)
    filter_spec = apply_admin_filter_limits(filter_spec, admin_user)

    if resume_posts is None and not skip_conflict_check:
        existing_job = get_manual_job(chat_id)
        if (
            existing_job
            and existing_job.get("pending")
            and (existing_job.get("forum") or {}).get("forum_key") == _canonical_forum_key(forum.get("url", ""))
            and (existing_job.get("filter_spec") or {}).get("kind") == filter_spec.kind
            and (existing_job.get("filter_spec") or {}).get("label") == filter_spec.label
        ):
            if context is not None:
                _f_sk = forum.get("site_key") or detect_site_key(forum.get("url", "")) or "dropmms"
                register_forums(context, [forum], site_key=_f_sk)
                context.bot_data.setdefault("pending_fresh_scrapes", {})[str(chat_id)] = {
                    "forum": dict(forum),
                    "spec": filter_spec,
                    "reply_to": reply_to_message_id,
                }
                clear_awaiting_filter(context)
            rem_n = len(existing_job["pending"])
            tot_n = int(existing_job.get("total") or rem_n)
            done_n = int(existing_job.get("done_count") or max(0, tot_n - rem_n))
            prompt_txt = (
                f"<blockquote>♻️ <b>Interrupted Scrape Found</b>\n"
                f"📂 <b>{html.escape(forum.get('title') or 'Forum')}</b> • <code>{html.escape(filter_spec.label)}</code>\n"
                f"📊 Done: <code>{done_n}/{tot_n}</code> • Remaining: <code>{rem_n}</code>\n\n"
                "<i>Resume remaining posts with zero rescan, or start fresh?</i></blockquote>"
            )
            markup = build_conflict_resume_keyboard(chat_id, rem_n, tot_n)
            if status_msg is not None and await _edit_message_safe(status_msg, prompt_txt, reply_markup=markup):
                if context is not None:
                    track_ephemeral_msg(context, chat_id, getattr(status_msg, "message_id", None))
                return
            msg_out = await _call_with_retry_after(
                lambda: bot.send_message(
                    chat_id=chat_id,
                    text=prompt_txt,
                    parse_mode=ParseMode.HTML,
                    reply_markup=markup,
                )
            )
            if context is not None:
                track_ephemeral_msg(context, chat_id, getattr(msg_out, "message_id", None))
            return

    start_scrape(chat_id)
    forum_title = html.escape(forum.get("title") or "Forum")
    label_esc = html.escape(filter_spec.label)
    menu_markup = build_filter_menu_keyboard(forum["id"], include_back=True)

    initial_action = "♻️ Resuming remaining posts..." if resume_posts is not None else "📄 Scanning..."
    try:
        if status_msg is None:
            status_msg = await _call_with_retry_after(
                lambda: bot.send_message(
                    chat_id=chat_id,
                    text=f"<blockquote>⏳ <b>{forum_title}</b> • <code>{label_esc}</code>\n{initial_action}</blockquote>",
                    parse_mode=ParseMode.HTML,
                    reply_markup=build_stop_keyboard(),
                )
            )
        else:
            await _edit_message_safe(
                status_msg,
                f"<blockquote>⏳ <b>{forum_title}</b> • <code>{label_esc}</code>\n{initial_action}</blockquote>",
                reply_markup=build_stop_keyboard(),
            )
    except Exception:
        end_scrape(chat_id)
        raise

    if context is not None:
        track_ephemeral_msg(context, chat_id, getattr(status_msg, "message_id", None))

    loop = asyncio.get_running_loop()
    last_edit_ts = 0.0
    scan_done = False
    status_msg_deleted = False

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
            update_manual_status(
                chat_id,
                stage=f"Scanning page {page}/{max_pages} ({found} found)",
            )
            await _edit_message_safe(
                status_msg,
                f"<blockquote>⏳ <b>{forum_title}</b> • <code>{label_esc}</code>\n"
                f"📄 Page {page}/{max_pages} • Found: {found}</blockquote>",
                reply_markup=build_stop_keyboard(),
            )

        fut = asyncio.run_coroutine_threadsafe(_edit(), loop)
        fut.add_done_callback(
            lambda f: logger.debug(f"Progress edit failed: {f.exception()}") if not f.cancelled() and f.exception() else None
        )

    settings = get_user_settings(user_id)
    mode = settings["mode"]
    priority = settings["priority"]
    cancel_fn = lambda cid=chat_id: is_scrape_cancelled(cid)
    raw_forum_title = str(forum.get("title") or "Forum")
    start_manual_status(
        chat_id,
        source=raw_forum_title,
        filter_label=filter_spec.label,
        mode=mode,
        total_posts=len(resume_posts) if resume_posts is not None else 0,
        stage="Resuming posts" if resume_posts is not None else "Scanning pages",
    )
    job_outcome = {
        "outcome": "done",
        "done_ok": 0,
        "skipped": 0,
        "videos_uploaded": 0,
        "total": len(resume_posts) if resume_posts is not None else 0,
        "error": "",
    }

    try:
        if resume_posts is not None:
            result = {
                "posts": list(resume_posts),
                "pages_scanned": 0,
                "truncated": False,
                "cancelled": cancel_fn(),
            }
        else:
            result = await asyncio.to_thread(
                get_filtered_forum_posts_for_site,
                forum["url"],
                filter_spec,
                site_key=forum.get("site_key") or detect_site_key(forum["url"]) or "dropmms",
                on_progress=_on_progress,
                cancel_check=cancel_fn,
            )
        scan_done = True

        if result.get("cancelled") or cancel_fn():
            job_outcome["outcome"] = "stopped"
            text_out = _completion_with_filter_menu(
                "<blockquote>🛑 <b>Scraping stopped.</b></blockquote>", forum
            )
            await _edit_message_safe(status_msg, text_out, reply_markup=menu_markup)
            _activate_resurfaced_menu(context, chat_id, forum, getattr(status_msg, "message_id", None))
            return

        posts = result.get("posts") or []
        if not posts:
            clear_manual_job(chat_id)
            job_outcome["outcome"] = "empty"
            text_out = _completion_with_filter_menu(
                f"<blockquote>ℹ️ <b>No posts found</b> • <code>{label_esc}</code></blockquote>",
                forum,
            )
            await _edit_message_safe(status_msg, text_out, reply_markup=menu_markup)
            _activate_resurfaced_menu(context, chat_id, forum, getattr(status_msg, "message_id", None))
            return

        job_outcome["total"] = len(posts)
        update_manual_status(chat_id, total_posts=len(posts))

        if resume_posts is None:
            save_manual_job_checkpoint(
                chat_id,
                user_id=user_id,
                forum=forum,
                filter_spec_dict=serialize_filter_spec(filter_spec),
                mode=mode,
                posts=posts,
            )

        if mode == "direct":
            from media_engine.direct_runner import run_direct_job
            from media_engine.staging import partition_direct_posts
            from polling import _DIRECT_PREFETCH_CONCURRENCY

            total_posts = len(posts)
            batches = [
                posts[i : i + _MODE2_STREAM_BATCH]
                for i in range(0, total_posts, _MODE2_STREAM_BATCH)
            ]
            num_batches = len(batches)

            async def _gather_direct_batch(batch_posts: list[dict], batch_idx: int, show_flag: list[bool]):
                last_gather_ts = [0.0]
                b_total = len(batch_posts)
                b_tag = f" (Batch {batch_idx + 1}/{num_batches})" if num_batches > 1 else ""
                if show_flag[0]:
                    last_gather_ts[0] = time.monotonic()
                    await _edit_message_safe(
                        status_msg,
                        f"<blockquote>🔎 <b>{forum_title}</b> • <code>{label_esc}</code>\n"
                        f"🔗 Gathering video links: <code>0/{b_total}</code>{b_tag}...</blockquote>",
                        reply_markup=build_stop_keyboard(),
                    )

                async def _on_gather_prog(done: int, tot: int):
                    if not show_flag[0] or cancel_fn():
                        return
                    now_t = time.monotonic()
                    if (now_t - last_gather_ts[0]) < 2.5 and done < tot:
                        return
                    last_gather_ts[0] = now_t
                    await _edit_message_safe(
                        status_msg,
                        f"<blockquote>🔎 <b>{forum_title}</b> • <code>{label_esc}</code>\n"
                        f"🔗 Gathering video links: <code>{done}/{tot}</code>{b_tag}...</blockquote>",
                        reply_markup=build_stop_keyboard(),
                    )

                return await prefetch_post_details_batch(
                    batch_posts,
                    priority=priority,
                    forum_title=forum.get("title"),
                    site_key=forum.get("site_key") or detect_site_key(forum["url"]) or "dropmms",
                    cancel_check=cancel_fn,
                    concurrency=2 if (forum.get("site_key") or detect_site_key(forum["url"])) in ("videmms", "mmstown") else _DIRECT_PREFETCH_CONCURRENCY,
                    on_progress=_on_gather_prog,
                )

            v_up = 0
            v_skip = 0
            p_ok = 0
            p_skip_posts = 0
            p_ignored = 0
            was_cancelled = False
            next_gather_task: asyncio.Task | None = None
            next_show_flag: list[bool] = [False]
            on_direct_stage = make_direct_stage_callback(chat_id, kind="manual")

            def _mark_done_cb(u: str, up: int, fail: int) -> None:
                nonlocal p_ok, v_up
                p_ok += 1
                v_up += int(up or 0)
                mark_manual_job_post_done(chat_id, u, succeeded=True)
                update_manual_status(chat_id, done_ok=p_ok, videos_uploaded=v_up)

            def _mark_skip_cb(u: str) -> None:
                nonlocal p_skip_posts
                p_skip_posts += 1
                mark_manual_job_post_done(chat_id, u, succeeded=False)
                update_manual_status(chat_id, skipped=p_skip_posts)

            def _mark_ignore_cb(u: str) -> None:
                nonlocal p_ignored
                p_ignored += 1
                mark_manual_job_post_done(chat_id, u, succeeded=False)

            try:
                b_idx = 0
                rem_details: list[dict] | None = None
                dispatched_offset = 0

                while b_idx < num_batches and not cancel_fn():
                    if is_direct_busy() or is_polling_pending():
                        wait_lbl = (
                            "Waiting for polling to finish..."
                            if is_polling_pending()
                            else "Waiting for active transfer to finish..."
                        )
                        update_manual_status(chat_id, stage=f"Queued ({wait_lbl[:-3]})", yielded=is_polling_pending())
                        await _edit_message_safe(
                            status_msg,
                            f"<blockquote>⏳ <b>{forum_title}</b> • <code>{label_esc}</code>\n"
                            f"⌛ {html.escape(wait_lbl)}</blockquote>",
                            reply_markup=build_stop_keyboard(),
                        )

                    yielded_for_poll = False
                    async with acquire_manual_direct_slot(
                        chat_id, label=forum.get("title") or "Forum", is_cancelled_fn=cancel_fn
                    ):
                        while b_idx < num_batches:
                            if cancel_fn():
                                was_cancelled = True
                                break

                            if rem_details is not None:
                                details_list = rem_details
                                rem_details = None
                            else:
                                batch_posts = batches[b_idx]
                                update_manual_status(chat_id, stage="Gathering links", yielded=False)
                                if next_gather_task is not None:
                                    next_show_flag[0] = True
                                    cur_task = next_gather_task
                                    next_gather_task = None
                                    details_list, detail_errs = await cur_task
                                else:
                                    details_list, detail_errs = await _gather_direct_batch(
                                        batch_posts, b_idx, [True]
                                    )

                                for err_url, err in detail_errs:
                                    logger.error(f"Failed to scrape {err_url}: {err}")
                                    if not cancel_fn():
                                        p_skip_posts += 1
                                        await _send_post_error(bot, chat_id, err_url)
                                        mark_manual_job_post_done(chat_id, err_url, succeeded=False)
                                        update_manual_status(chat_id, skipped=p_skip_posts)

                                if cancel_fn():
                                    was_cancelled = True
                                    break

                                # Gather next 10-post batch in background unless polling needs the slot next
                                if (b_idx + 1) < num_batches and not cancel_fn() and not is_polling_pending():
                                    next_show_flag = [False]
                                    next_gather_task = asyncio.create_task(
                                        _gather_direct_batch(batches[b_idx + 1], b_idx + 1, next_show_flag)
                                    )

                            batch_label = (
                                f"{filter_spec.label} ({b_idx + 1}/{num_batches})"
                                if num_batches > 1
                                else filter_spec.label
                            )
                            actionable_details, ignored_details = partition_direct_posts(details_list, priority)
                            for ig_det in ignored_details:
                                ig_url = ig_det.get("post_url") or ""
                                _mark_ignore_cb(ig_url)
                                logger.info(f"Manual scrape: ignoring post without supported links ({ig_url})")
                            if actionable_details:
                                batch_overall = max(dispatched_offset + len(actionable_details), total_posts - p_ignored)
                                run_res = await run_direct_job(
                                    bot,
                                    chat_id,
                                    actionable_details,
                                    priority,
                                    label=batch_label,
                                    status_msg=status_msg,
                                    reply_markup=build_stop_keyboard(),
                                    cancel_check=cancel_fn,
                                    on_post_done=_mark_done_cb,
                                    on_post_skip=_mark_skip_cb,
                                    on_post_ignore=_mark_ignore_cb,
                                    on_status_update=on_direct_stage,
                                    should_yield_fn=is_polling_pending,
                                    post_offset=dispatched_offset,
                                    overall_total=batch_overall,
                                )
                                v_skip += run_res["videos_skipped"]
                                if run_res.get("cancelled") or cancel_fn():
                                    was_cancelled = True
                                    break
                                if run_res.get("yielded"):
                                    nxt = int(run_res.get("next_index") or len(actionable_details))
                                    dispatched_offset += nxt
                                    if nxt < len(actionable_details):
                                        rem_details = actionable_details[nxt:]
                                    else:
                                        b_idx += 1
                                    yielded_for_poll = True
                                    break
                                dispatched_offset += len(actionable_details)

                            b_idx += 1
                            if b_idx < num_batches and is_polling_pending() and not cancel_fn():
                                yielded_for_poll = True
                                break

                    if was_cancelled or cancel_fn():
                        break
                    if yielded_for_poll and is_polling_pending():
                        done_so_far = p_ok + p_skip_posts
                        update_manual_status(
                            chat_id,
                            stage="Paused for polling (auto-resume)",
                            yielded=True,
                        )
                        await _edit_message_safe(
                            status_msg,
                            f"<blockquote>⏸️ <b>Auto-paused for Polling</b>\n"
                            f"📂 <b>{forum_title}</b> • <code>{done_so_far}/{total_posts}</code> done\n"
                            "<i>Polling will finish first, then this job resumes automatically...</i></blockquote>",
                            reply_markup=build_stop_keyboard(),
                        )
                        if not await wait_for_polling_idle(cancel_fn):
                            was_cancelled = True
                            break
                        if b_idx < num_batches and not cancel_fn():
                            update_manual_status(chat_id, stage="Resuming after polling", yielded=False)
                            await _edit_message_safe(
                                status_msg,
                                f"<blockquote>♻️ <b>{forum_title}</b> • <code>{label_esc}</code>\n"
                                "<i>Polling finished — resuming manual scrape...</i></blockquote>",
                                reply_markup=build_stop_keyboard(),
                            )
            except asyncio.CancelledError:
                was_cancelled = True
            finally:
                if next_gather_task is not None and not next_gather_task.done():
                    next_gather_task.cancel()
                if next_gather_task is not None:
                    try:
                        await next_gather_task
                    except BaseException:
                        pass

            status_msg_deleted = True
            await delete_message_safe(status_msg)
            if context is not None:
                clear_ephemeral_tracking(context, chat_id)

            eff_total_d = max(p_ok, total_posts - p_ignored)
            job_outcome.update({
                "outcome": "stopped" if (cancel_fn() or was_cancelled) else "done",
                "done_ok": p_ok,
                "skipped": p_skip_posts,
                "videos_uploaded": v_up,
                "total": eff_total_d,
            })

            if cancel_fn() or was_cancelled:
                summary = f"<blockquote>🛑 <b>Stopped</b> • {v_up} video(s) uploaded ({p_ok}/{eff_total_d} posts)</blockquote>"
            else:
                clear_manual_job(chat_id)
                skip_part = f" • Skipped: {v_skip}" if v_skip else ""
                cap_note = (
                    f"\nℹ️ Cap ({MAX_SCRAPE_RESULTS}) reached — narrow range for more."
                    if result.get("truncated")
                    else ""
                )
                summary = (
                    f"<blockquote>✅ <b>Done</b> • {v_up} video(s) ({p_ok}/{eff_total_d} posts){skip_part} • <i>{label_esc}</i>"
                    f"{cap_note}</blockquote>"
                )

            bottom_msg = await _call_with_retry_after(
                lambda: bot.send_message(
                    chat_id=chat_id,
                    text=_completion_with_filter_menu(summary, forum),
                    parse_mode=ParseMode.HTML,
                    reply_markup=menu_markup,
                )
            )
            _activate_resurfaced_menu(context, chat_id, forum, getattr(bottom_msg, "message_id", None))
            return

        await _edit_message_safe(
            status_msg,
            f"<blockquote>⏳ <b>{forum_title}</b> • <code>{label_esc}</code>\n"
            f"📤 Delivering {len(posts)} post(s)...</blockquote>",
            reply_markup=build_stop_keyboard(),
        )

        sent_count = 0
        poster_skipped = 0
        poster_ignored = 0
        sem = asyncio.Semaphore(_PREFETCH_CONCURRENCY)
        forum_title_raw = forum.get("title")
        total_posts = len(posts)
        post_delay = _adaptive_post_delay(total_posts)
        update_manual_status(chat_id, stage="Sending posters", total_posts=total_posts)

        for batch_start in range(0, total_posts, _MODE1_STREAM_BATCH):
            if cancel_fn():
                break
            batch_posts = posts[batch_start : batch_start + _MODE1_STREAM_BATCH]
            fetch_tasks = [
                asyncio.create_task(
                    _prefetch_single_post(
                        sem,
                        post,
                        priority=priority,
                        forum_title=forum_title_raw,
                        site_key=forum.get("site_key") or detect_site_key(forum["url"]) or "dropmms",
                        cancel_check=cancel_fn,
                    )
                )
                for post in batch_posts
            ]
            try:
                for offset_idx, task in enumerate(fetch_tasks):
                    if cancel_fn():
                        break
                    global_idx = batch_start + offset_idx
                    update_manual_status(
                        chat_id,
                        stage="Sending posters",
                        current_post=global_idx + 1,
                        post_title=str(batch_posts[offset_idx].get("title") or ""),
                    )
                    bundle = await task
                    if cancel_fn() or bundle.get("cancelled"):
                        break
                    try:
                        if bundle.get("error") is not None:
                            raise bundle["error"]
                        det = bundle["details"]
                        if not has_post_actionable_content(det):
                            poster_ignored += 1
                            mark_manual_job_post_done(chat_id, bundle["url"], succeeded=False)
                            logger.info(f"Manual scrape: ignoring post without supported links ({bundle['url']})")
                            continue
                        await send_formatted_post(
                            bot,
                            chat_id,
                            det,
                            mode=mode,
                            reply_to_message_id=reply_to_message_id,
                            cancel_check=cancel_fn,
                            prefetched_image=bundle["image_bytes"],
                        )
                        sent_count += 1
                        mark_manual_job_post_done(chat_id, bundle["url"], succeeded=True)
                        update_manual_status(chat_id, done_ok=sent_count)
                    except Exception as e:
                        logger.error(f"Failed to process {bundle['url']}: {e}")
                        if not cancel_fn():
                            poster_skipped += 1
                            mark_manual_job_post_done(chat_id, bundle["url"], succeeded=False)
                            update_manual_status(chat_id, skipped=poster_skipped)
                            await _send_post_error(bot, chat_id, bundle["url"])
                    if global_idx < total_posts - 1 and not cancel_fn():
                        await asyncio.sleep(post_delay)
            finally:
                pending = [t for t in fetch_tasks if not t.done()]
                for t in pending:
                    t.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)

        # Ephemeral cleanup: delete top progress message so posts stay clean
        status_msg_deleted = True
        await delete_message_safe(status_msg)
        if context is not None:
            clear_ephemeral_tracking(context, chat_id)

        eff_total_m1 = max(sent_count, len(posts) - poster_ignored)
        job_outcome.update({
            "outcome": "stopped" if cancel_fn() else "done",
            "done_ok": sent_count,
            "skipped": poster_skipped,
            "total": eff_total_m1,
        })

        if cancel_fn():
            summary = f"<blockquote>🛑 <b>Stopped</b> • {sent_count}/{eff_total_m1} delivered</blockquote>"
        elif result.get("truncated"):
            clear_manual_job(chat_id)
            summary = (
                f"<blockquote>✅ <b>Done</b> • {sent_count}/{eff_total_m1} • <i>{label_esc}</i>\n"
                f"ℹ️ Cap ({MAX_SCRAPE_RESULTS}) reached — narrow range for more.</blockquote>"
            )
        else:
            clear_manual_job(chat_id)
            summary = f"<blockquote>✅ <b>Done</b> • {sent_count}/{eff_total_m1} • <i>{label_esc}</i></blockquote>"

        bottom_msg = await _call_with_retry_after(
            lambda: bot.send_message(
                chat_id=chat_id,
                text=_completion_with_filter_menu(summary, forum),
                parse_mode=ParseMode.HTML,
                reply_markup=menu_markup,
            )
        )
        _activate_resurfaced_menu(context, chat_id, forum, getattr(bottom_msg, "message_id", None))

    except Exception as e:
        scan_done = True
        job_outcome["outcome"] = "error"
        job_outcome["error"] = str(e)[:180]
        if context is not None:
            clear_ephemeral_tracking(context, chat_id)
        logger.exception(f"Filtered scrape failed: {e}")
        err_text = f"<blockquote>❌ Error: <code>{html.escape(str(e)[:400])}</code></blockquote>"
        if not status_msg_deleted and await _edit_message_safe(status_msg, err_text):
            return
        try:
            await bot.send_message(chat_id=chat_id, text=err_text, parse_mode=ParseMode.HTML)
        except TelegramError:
            pass
    finally:
        finish_manual_status(
            chat_id,
            outcome=job_outcome["outcome"],
            done_ok=job_outcome["done_ok"],
            skipped=job_outcome["skipped"],
            videos_uploaded=job_outcome["videos_uploaded"],
            total_posts=job_outcome["total"],
            error=job_outcome["error"],
        )
        end_scrape(chat_id)


# ===============================================================
# HYBRID CHAT TEXT INPUT HANDLER (Ephemeral Prompt Cleanup)
# ===============================================================

async def try_handle_filter_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    """
    Parse typed filter input when awaiting_filter state is active.
    Deletes valid raw user input + old prompt card for minimal clutter.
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

    admin_user = is_admin(user.id)
    expected_kind = awaiting.get("expected_kind")
    spec = parse_filter_input(message.text, expected_kind=expected_kind, unlimited=admin_user)
    if spec is None:
        await message.reply_text(
            _invalid_input_hint(expected_kind, is_admin_user=admin_user),
            parse_mode=ParseMode.HTML,
        )
        return True

    menu_msg_id = awaiting.get("menu_msg_id")
    clear_awaiting_filter(context)
    await delete_message_safe(message)
    if menu_msg_id:
        await delete_message_id_safe(context.bot, message.chat_id, menu_msg_id)
    await cleanup_ephemeral_msg(context, message.chat_id, exclude_msg_id=menu_msg_id)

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
        context=context,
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
    if preset == "rel_1h":
        return make_relative_filter(hours=1, ref_now=now)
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
        await _answer_query_safe(query)
        return

    chat_id = message.chat_id
    msg_id = getattr(message, "message_id", None)

    if data == "noop":
        await _answer_query_safe(query)
        return

    if data == "fcancel":
        clear_awaiting_filter(context)
        clear_ephemeral_tracking(context, chat_id)
        await _answer_query_safe(query, "Cancelled")
        await delete_message_safe(message)
        return

    if data == "fstop":
        clear_awaiting_filter(context)
        was_active = request_stop(chat_id)
        await _answer_query_safe(query, "Stopping manual scrape..." if was_active else "No active manual scrape")
        return

    if data == "pstop":
        poll_stopped = request_stop_polling_jobs(chat_id, is_admin_caller=is_admin(user.id))
        await _answer_query_safe(query, "Stopping polling..." if poll_stopped else "No active polling job")
        return

    if data == "fskip":
        was_active = request_skip_manual(chat_id)
        await _answer_query_safe(
            query,
            "Skipping current video/post..." if was_active else "No active manual scrape",
        )
        return

    if data == "pskip":
        poll_skipped = request_skip_polling(chat_id, is_admin_caller=is_admin(user.id))
        await _answer_query_safe(
            query,
            "Skipping current video/post..." if poll_skipped else "No active polling job",
        )
        return

    # Interrupted manual job resume / discard / fresh start
    if data.startswith("fresume:"):
        cid_str = data.split(":", 1)[1]
        saved_job = get_manual_job(cid_str)
        if not saved_job or not saved_job.get("pending"):
            await _answer_query_safe(query, "No pending job", show_alert=True)
            await _edit_message_safe(query, "<blockquote>ℹ️ Saved scrape already completed or cleared.</blockquote>")
            return
        spec = deserialize_filter_spec(saved_job.get("filter_spec") or {})
        rem_posts = restore_manual_job_posts(saved_job)
        if spec is None or not rem_posts:
            clear_manual_job(cid_str)
            await _answer_query_safe(query, "Invalid saved job", show_alert=True)
            return
        await _answer_query_safe(query, f"Resuming {len(rem_posts)} post(s)...")
        clear_awaiting_filter(context)
        forum_info = dict(saved_job.get("forum") or {})
        if forum_info:
            _f_sk = forum_info.get("site_key") or detect_site_key(forum_info.get("url", "")) or "dropmms"
            register_forums(context, [forum_info], site_key=_f_sk)
        await execute_filtered_scrape(
            context.bot,
            chat_id,
            int(saved_job.get("user_id") or user.id),
            forum_info,
            spec,
            status_msg=message,
            context=context,
            resume_posts=rem_posts,
        )
        return

    if data.startswith("fdiscard:"):
        cid_str = data.split(":", 1)[1]
        clear_manual_job(cid_str)
        clear_awaiting_filter(context)
        clear_ephemeral_tracking(context, chat_id)
        await _answer_query_safe(query, "Discarded")
        await _edit_message_safe(query, "<blockquote>🗑️ Interrupted scrape discarded.</blockquote>")
        return

    if data.startswith("ffresh:"):
        cid_str = data.split(":", 1)[1]
        clear_manual_job(cid_str)
        pending_map = context.bot_data.get("pending_fresh_scrapes") if isinstance(context.bot_data, dict) else None
        pending_item = pending_map.pop(cid_str, None) if isinstance(pending_map, dict) else None
        if not pending_item:
            await _answer_query_safe(query, "Session expired — run /forums", show_alert=True)
            return
        await _answer_query_safe(query, "Starting fresh...")
        await execute_filtered_scrape(
            context.bot,
            chat_id,
            user.id,
            pending_item["forum"],
            pending_item["spec"],
            status_msg=message,
            reply_to_message_id=pending_item.get("reply_to"),
            context=context,
            skip_conflict_check=True,
        )
        return

    # Site picker menu: fsites / fsite:<site_key>:<page>
    if data == "fsites":
        clear_awaiting_filter(context)
        await _answer_query_safe(query)
        track_ephemeral_msg(context, chat_id, msg_id)
        await _edit_message_safe(query, _site_picker_text(), reply_markup=_site_picker_markup())
        return

    if data.startswith("fsite:"):
        clear_awaiting_filter(context)
        parts = data.split(":")
        sk = parts[1] if len(parts) > 1 else "dropmms"
        try:
            page = int(parts[2]) if len(parts) > 2 else 0
        except ValueError:
            page = 0
        await _answer_query_safe(query)
        track_ephemeral_msg(context, chat_id, msg_id)
        await _edit_message_safe(query, f"<blockquote>⏳ Loading <b>{html.escape(SITE_LABELS.get(sk, sk))}</b> forums...</blockquote>")
        await _show_site_forums(query, context, chat_id, sk, page=page)
        return

    # Paginated forum list: fp:<page> (uses active site in user_data)
    if data.startswith("fp:"):
        clear_awaiting_filter(context)
        try:
            page = int(data.split(":", 1)[1])
        except ValueError:
            page = 0
        await _answer_query_safe(query)
        active_sk = (getattr(context, "user_data", None) or {}).get("forums_active_site") or "dropmms"
        track_ephemeral_msg(context, chat_id, msg_id)
        await _show_site_forums(query, context, chat_id, active_sk, page=page)
        return

    # Forum selected: fs:<forum_id>
    if data.startswith("fs:"):
        fid = data.split(":", 1)[1]
        await _answer_query_safe(query)
        forum = get_registered_forum(context, fid)
        if not forum:
            sk_guess = (
                "videmms" if fid.startswith("v")
                else "mmstown" if fid.startswith("m")
                else "mmsbee" if fid.startswith("b")
                else "desihub" if fid.startswith("h")
                else "desibabe" if fid.startswith("d")
                else "mmsmaza" if fid.startswith("z")
                else "desijugar" if fid.startswith("j")
                else "omaal63" if fid.startswith("o")
                else "dropmms"
            )
            try:
                raw_forums = await asyncio.to_thread(get_usable_forums_for_site, sk_guess)
                register_forums(context, raw_forums, site_key=sk_guess)
                forum = get_registered_forum(context, fid)
            except Exception:
                forum = None
        if not forum:
            await _edit_message_safe(
                query,
                "<blockquote>⚠️ Session expired — run /forums.</blockquote>",
            )
            return

        if getattr(context, "user_data", None) is not None:
            context.user_data["forums_active_site"] = forum.get("site_key") or "dropmms"
        track_ephemeral_msg(context, chat_id, msg_id)
        _set_awaiting_filter(context, fid, expected_kind=None, menu_msg_id=msg_id)
        await _edit_message_safe(
            query,
            _filter_menu_text(forum),
            reply_markup=build_filter_menu_keyboard(fid, include_back=True),
        )
        return

    # Filter menu action: fm:<forum_id>:<action>
    if data.startswith("fm:"):
        parts = data.split(":", 2)
        if len(parts) != 3:
            await _answer_query_safe(query)
            return
        _, fid, action = parts
        forum = get_registered_forum(context, fid)
        if not forum:
            await _answer_query_safe(query, "Session expired — run /forums", show_alert=True)
            return

        await _answer_query_safe(query)
        if action == "latest5":
            clear_awaiting_filter(context)
            await execute_filtered_scrape(
                context.bot,
                chat_id,
                user.id,
                forum,
                make_latest_filter(5),
                status_msg=message,
                context=context,
            )
            return
        if action == "today":
            clear_awaiting_filter(context)
            await execute_filtered_scrape(
                context.bot,
                chat_id,
                user.id,
                forum,
                make_today_filter(),
                status_msg=message,
                context=context,
            )
            return
        if action == "search":
            _set_awaiting_filter(context, fid, expected_kind="search", menu_msg_id=msg_id)
            await _edit_message_safe(
                query,
                _subprompt_text(forum, "search"),
                reply_markup=build_search_keyboard(fid),
            )
            return
        if action == "latestn":
            _set_awaiting_filter(context, fid, expected_kind="latest_n", menu_msg_id=msg_id)
            await _edit_message_safe(
                query,
                _subprompt_text(forum, "latest_n", is_admin_user=is_admin(user.id)),
                reply_markup=build_latest_n_keyboard(fid),
            )
            return
        if action in ("today_menu", "rel", "trange"):
            _set_awaiting_filter(context, fid, expected_kind="today", menu_msg_id=msg_id)
            await _edit_message_safe(
                query,
                _subprompt_text(forum, "today"),
                reply_markup=build_today_keyboard(fid),
            )
            return
        if action == "drange":
            _set_awaiting_filter(context, fid, expected_kind="date_range", menu_msg_id=msg_id)
            await _edit_message_safe(
                query,
                _subprompt_text(forum, "date_range"),
                reply_markup=build_date_range_keyboard(fid),
            )
            return

    # Quick preset execution: fq:<forum_id>:<preset>
    if data.startswith("fq:"):
        parts = data.split(":", 2)
        if len(parts) != 3:
            await _answer_query_safe(query)
            return
        _, fid, preset = parts
        forum = get_registered_forum(context, fid)
        if not forum:
            await _answer_query_safe(query, "Session expired — run /forums", show_alert=True)
            return

        spec = _preset_to_filter_spec(preset)
        if spec is None:
            await _answer_query_safe(query, "Invalid preset", show_alert=True)
            return

        await _answer_query_safe(query)
        clear_awaiting_filter(context)
        await execute_filtered_scrape(
            context.bot,
            chat_id,
            user.id,
            forum,
            spec,
            status_msg=message,
            context=context,
        )
        return

    await _answer_query_safe(query)
