# settings_handlers.py
# ---------------------------------------------------------------
# Interactive button-driven /settings hub + /status + legacy /mode,
# /priority, /polling command shortcuts.
# ---------------------------------------------------------------

from datetime import timezone
import html
import logging

from telegram import Update
from telegram.constants import ParseMode
from telegram.ext import ContextTypes

from config import DEFAULT_PRIORITY, POLL_INTERVAL_SECONDS, POLL_TARGET_CHAT_ID, is_admin
from forum_handlers import _answer_query_safe, _edit_message_safe, delete_message_safe
from keyboards import (
    build_polling_keyboard,
    build_priority_keyboard,
    build_resume_job_keyboard,
    build_settings_keyboard,
)
from polling import poll_new_posts, resolve_polling_chat_id
from storage import (
    get_manual_job,
    get_polling_state,
    get_sent_stats,
    get_user_settings,
    set_polling_state,
    set_user_mode,
    set_user_priority,
)
from time_filters import IST, now_ist, parse_iso_to_ist

logger = logging.getLogger(__name__)


def _polling_snapshot(context: ContextTypes.DEFAULT_TYPE) -> tuple[bool, bool, str | int | None]:
    """Return (jobqueue_ok, is_running, target_chat_id)."""
    job_queue = getattr(context.application, "job_queue", None)
    if job_queue is None:
        return False, False, resolve_polling_chat_id()
    jobs = job_queue.get_jobs_by_name("polling")
    return True, bool(jobs), resolve_polling_chat_id()


def _format_settings_text(user_id: int, context: ContextTypes.DEFAULT_TYPE) -> str:
    settings = get_user_settings(user_id)
    mode = settings["mode"]
    top_prio = " > ".join(settings["priority"][:4])
    jq_ok, poll_on, target = _polling_snapshot(context)

    lines = [
        "⚙️ <b>Settings</b>",
        f"• Mode: <code>{html.escape(mode)}</code>",
        f"• Priority: <code>{html.escape(top_prio)} ...</code>",
    ]
    if is_admin(user_id):
        poll_label = "UNAVAILABLE" if not jq_ok else ("ON" if poll_on else "OFF")
        lines.append(
            f"• Polling: <code>{poll_label}</code> ({POLL_INTERVAL_SECONDS // 60}m → "
            f"<code>{html.escape(str(target or 'Not set'))}</code>)"
        )
    if mode == "direct":
        lines.append("<i>Mode 2 active: Server download &amp; Telegram video upload.</i>")
    return "<blockquote>" + "\n".join(lines) + "</blockquote>"


def _format_priority_text(user_id: int, page: int, total_pages: int) -> str:
    settings = get_user_settings(user_id)
    prio = settings["priority"]
    order_str = " > ".join(prio[:5])
    return (
        f"<blockquote>🎯 <b>Provider Priority</b> • Page {page + 1}/{total_pages}\n"
        f"Current: <code>{html.escape(order_str)}</code>\n"
        "<i>Tap any host to set it as #1:</i></blockquote>"
    )


def _format_polling_text(context: ContextTypes.DEFAULT_TYPE) -> str:
    jq_ok, poll_on, target = _polling_snapshot(context)
    status = "UNAVAILABLE" if not jq_ok else ("ON" if poll_on else "OFF")
    return (
        f"<blockquote>📡 <b>Auto Polling</b>\n"
        f"• Status: <b>{status}</b>\n"
        f"• Interval: <code>{POLL_INTERVAL_SECONDS // 60}m</code>\n"
        f"• Target: <code>{html.escape(str(target or 'Not set'))}</code></blockquote>"
    )


def _settings_markup(user_id: int, context: ContextTypes.DEFAULT_TYPE):
    settings = get_user_settings(user_id)
    jq_ok, poll_on, _ = _polling_snapshot(context)
    return build_settings_keyboard(
        settings["mode"],
        settings["priority"][0],
        is_admin_user=is_admin(user_id),
        polling_on=poll_on,
        jobqueue_ok=jq_ok,
    )


def _enable_polling(
    context: ContextTypes.DEFAULT_TYPE,
    fallback_chat_id: int | str,
    *,
    force_here: bool = False,
) -> tuple[bool, str]:
    """Polling start/update karein; (ok, target_or_err) return karein."""
    job_queue = getattr(context.application, "job_queue", None)
    if job_queue is None:
        return False, "JobQueue unavailable"

    if force_here:
        target_chat_id = str(fallback_chat_id)
    else:
        saved_target = get_polling_state().get("chat_id")
        target_chat_id = saved_target or POLL_TARGET_CHAT_ID or str(fallback_chat_id)

    set_polling_state(True, chat_id=target_chat_id)
    if not job_queue.get_jobs_by_name("polling"):
        job_queue.run_repeating(
            poll_new_posts,
            interval=POLL_INTERVAL_SECONDS,
            first=10,
            name="polling",
        )
    return True, str(target_chat_id)


def _disable_polling(context: ContextTypes.DEFAULT_TYPE) -> bool:
    job_queue = getattr(context.application, "job_queue", None)
    set_polling_state(False)
    if job_queue is None:
        return False
    for job in job_queue.get_jobs_by_name("polling"):
        job.schedule_removal()
    return True


# ===============================================================
# SLASH COMMANDS: /settings, /status, + /mode /priority /polling
# ===============================================================

async def cmd_settings(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    user = update.effective_user
    if not message or not user:
        return
    await message.reply_text(
        _format_settings_text(user.id, context),
        parse_mode=ParseMode.HTML,
        reply_markup=_settings_markup(user.id, context),
    )


def _fmt_duration_short(seconds: float) -> str:
    secs = max(0, int(round(seconds)))
    if secs < 60:
        return f"{secs}s"
    mins, s = divmod(secs, 60)
    if mins < 60:
        return f"{mins}m"
    hrs, m = divmod(mins, 60)
    if hrs < 24:
        return f"{hrs}h {m}m" if m else f"{hrs}h"
    days, h = divmod(hrs, 24)
    return f"{days}d {h}h" if h else f"{days}d"


def _fmt_dt_short(dt_ist) -> str:
    return dt_ist.strftime("%d %b, %I:%M %p").replace(", 0", ", ") + " IST"


async def cmd_status(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    user = update.effective_user
    if not message or not user:
        return

    state = get_polling_state()
    jq_ok, poll_on, target = _polling_snapshot(context)
    polling_status = "UNAVAILABLE" if not jq_ok else ("ON" if poll_on else "OFF")
    now = now_ist()

    lines = [
        "📡 <b>ButcherScraper Status</b>",
        f"• Polling: <code>{polling_status}</code> (Every {POLL_INTERVAL_SECONDS // 60}m)",
    ]
    if is_admin(user.id):
        lines.append(f"• Target: <code>{html.escape(str(target or 'Not set'))}</code>")

    last_success_dt = parse_iso_to_ist(state.get("last_success_at"))
    checkpoint_dt = parse_iso_to_ist(state.get("last_poll_at"))

    if last_success_dt is not None:
        ago = _fmt_duration_short((now - last_success_dt).total_seconds())
        lines.append(f"• Last Run: <code>{_fmt_dt_short(last_success_dt)}</code> ({ago} ago)")
    elif state.get("last_status") == "error":
        lines.append("• Last Run: <code>Failed before first success</code>")
    else:
        lines.append("• Last Run: <code>Not run yet</code>")

    last_status = state.get("last_status")
    dur = state.get("last_duration_s", 0.0)
    if last_status == "ok":
        cnt = state.get("last_new_count", 0)
        lines.append(f"• Result: <code>✅ {cnt} new sent • {dur:.1f}s</code>")
    elif last_status == "error":
        err = state.get("last_error") or "Unknown error"
        lines.append(f"• Result: <code>❌ Error • {dur:.1f}s</code>")
        lines.append(f"• Error: <code>{html.escape(err[:180])}</code>")

    if checkpoint_dt is not None:
        lines.append(f"• Resume From: <code>{_fmt_dt_short(checkpoint_dt)}</code>")

    if not jq_ok:
        lines.append("• Next Check: <code>Unavailable</code>")
    elif poll_on:
        jobs = context.application.job_queue.get_jobs_by_name("polling")
        next_t = getattr(jobs[0], "next_t", None) if jobs else None
        if next_t is not None:
            if next_t.tzinfo is None:
                next_t = next_t.replace(tzinfo=timezone.utc)
            next_ist = next_t.astimezone(IST)
            rem = (next_ist - now).total_seconds()
            rem_str = f"in {_fmt_duration_short(rem)}" if rem > 0 else "due now"
            lines.append(f"• Next Check: <code>{_fmt_dt_short(next_ist)}</code> ({rem_str})")
        else:
            lines.append("• Next Check: <code>Scheduled</code>")
    else:
        lines.append("• Next Check: <code>Paused (Polling OFF)</code>")

    today_sent, total_tracked = get_sent_stats()
    lines.append(f"• Tracked: <code>{today_sent} today • {total_tracked} total</code>")

    pending_job = get_manual_job(message.chat_id)
    markup = None
    if pending_job and pending_job.get("pending"):
        rem_n = len(pending_job["pending"])
        tot_n = int(pending_job.get("total") or rem_n)
        f_lbl = (pending_job.get("filter_spec") or {}).get("label") or "Manual Scrape"
        f_name = (pending_job.get("forum") or {}).get("title") or "Forum"
        lines.append(
            f"• Paused Job: <code>{rem_n}/{tot_n} left</code> • <i>{html.escape(str(f_name))}</i> "
            f"(<code>{html.escape(str(f_lbl))}</code>)"
        )
        markup = build_resume_job_keyboard(message.chat_id)

    await message.reply_text(
        "<blockquote>" + "\n".join(lines) + "</blockquote>",
        parse_mode=ParseMode.HTML,
        reply_markup=markup,
    )


async def cmd_mode(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    user = update.effective_user
    if not message or not user:
        return

    args = context.args or []
    if args:
        mode = args[0].lower().strip()
        if mode not in ("poster", "direct"):
            await message.reply_text(
                "<blockquote>❌ Invalid mode. Use buttons below:</blockquote>",
                parse_mode=ParseMode.HTML,
                reply_markup=_settings_markup(user.id, context),
            )
            return
        set_user_mode(user.id, mode)

    await message.reply_text(
        _format_settings_text(user.id, context),
        parse_mode=ParseMode.HTML,
        reply_markup=_settings_markup(user.id, context),
    )


async def cmd_priority(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    user = update.effective_user
    if not message or not user:
        return

    args = context.args or []
    if args:
        valid_providers = set(DEFAULT_PRIORITY)
        new_priority: list[str] = []
        for raw_p in args:
            p = raw_p.lower().strip()
            if p not in valid_providers:
                await message.reply_text(
                    f"<blockquote>❌ Invalid provider: <code>{html.escape(p)}</code>\n"
                    "Tap a valid provider below:</blockquote>",
                    parse_mode=ParseMode.HTML,
                    reply_markup=build_priority_keyboard(DEFAULT_PRIORITY, get_user_settings(user.id)["priority"][0], page=0)[0],
                )
                return
            if p not in new_priority:
                new_priority.append(p)
        for p in DEFAULT_PRIORITY:
            if p not in new_priority:
                new_priority.append(p)
        set_user_priority(user.id, new_priority)

    prio = get_user_settings(user.id)["priority"]
    markup, page, total_pages = build_priority_keyboard(DEFAULT_PRIORITY, prio[0], page=0)
    await message.reply_text(
        _format_priority_text(user.id, page, total_pages),
        parse_mode=ParseMode.HTML,
        reply_markup=markup,
    )


async def cmd_polling(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    user = update.effective_user
    if not message or not user:
        return

    if not is_admin(user.id):
        await message.reply_text("<blockquote>⛔ Admin-only command.</blockquote>", parse_mode=ParseMode.HTML)
        return

    job_queue = getattr(context.application, "job_queue", None)
    if job_queue is None:
        await message.reply_text(
            "<blockquote>❌ JobQueue unavailable. Install <code>python-telegram-bot[job-queue]</code>.</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    args = context.args or []
    if args:
        action = args[0].lower().strip()
        if action == "on":
            use_here = len(args) > 1 and args[1].lower().strip() == "here"
            _enable_polling(context, message.chat_id, force_here=use_here)
        elif action == "off":
            _disable_polling(context)

    _, poll_on, _ = _polling_snapshot(context)
    await message.reply_text(
        _format_polling_text(context),
        parse_mode=ParseMode.HTML,
        reply_markup=build_polling_keyboard(poll_on),
    )


# ===============================================================
# SETTINGS CALLBACK ROUTER (stg:*)
# ===============================================================

async def handle_settings_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    if not query or not query.data or not query.data.startswith("stg:"):
        return

    data = query.data
    user = update.effective_user
    message = query.message
    if not user or not message:
        await _answer_query_safe(query)
        return

    if data == "stg:close":
        await _answer_query_safe(query, "Closed")
        await delete_message_safe(message)
        return

    if data == "stg:main":
        await _answer_query_safe(query)
        await _edit_message_safe(
            query,
            _format_settings_text(user.id, context),
            reply_markup=_settings_markup(user.id, context),
        )
        return

    if data == "stg:mode":
        current_mode = get_user_settings(user.id)["mode"]
        new_mode = "direct" if current_mode == "poster" else "poster"
        set_user_mode(user.id, new_mode)
        await _answer_query_safe(query, f"Mode: {new_mode}")
        await _edit_message_safe(
            query,
            _format_settings_text(user.id, context),
            reply_markup=_settings_markup(user.id, context),
        )
        return

    if data.startswith("stg:prio:"):
        try:
            page = int(data.split(":", 2)[2])
        except ValueError:
            page = 0
        await _answer_query_safe(query)
        prio = get_user_settings(user.id)["priority"]
        markup, page, total_pages = build_priority_keyboard(DEFAULT_PRIORITY, prio[0], page=page)
        await _edit_message_safe(
            query,
            _format_priority_text(user.id, page, total_pages),
            reply_markup=markup,
        )
        return

    if data == "stg:prio_reset":
        set_user_priority(user.id, list(DEFAULT_PRIORITY))
        await _answer_query_safe(query, f"Reset → #1 {DEFAULT_PRIORITY[0]}")
        markup, page, total_pages = build_priority_keyboard(DEFAULT_PRIORITY, DEFAULT_PRIORITY[0], page=0)
        await _edit_message_safe(
            query,
            _format_priority_text(user.id, page, total_pages),
            reply_markup=markup,
        )
        return

    if data.startswith("stg:p:"):
        provider = data.split(":", 2)[2].lower().strip()
        if provider not in DEFAULT_PRIORITY:
            await _answer_query_safe(query, "Unknown provider", show_alert=True)
            return
        current = get_user_settings(user.id)["priority"]
        new_prio = [provider] + [p for p in current if p != provider]
        set_user_priority(user.id, new_prio)
        page_idx = DEFAULT_PRIORITY.index(provider) // 10
        await _answer_query_safe(query, f"#1 → {provider}")
        markup, page, total_pages = build_priority_keyboard(DEFAULT_PRIORITY, provider, page=page_idx)
        await _edit_message_safe(
            query,
            _format_priority_text(user.id, page, total_pages),
            reply_markup=markup,
        )
        return

    if data in ("stg:poll_toggle", "stg:poll_on", "stg:poll_off", "stg:poll_here"):
        if not is_admin(user.id):
            await _answer_query_safe(query, "Admin only", show_alert=True)
            return
        jq_ok, poll_on, _ = _polling_snapshot(context)
        if not jq_ok:
            await _answer_query_safe(query, "JobQueue unavailable", show_alert=True)
            return

        if data == "stg:poll_toggle":
            if poll_on:
                _disable_polling(context)
                await _answer_query_safe(query, "Polling OFF")
            else:
                _, target = _enable_polling(context, message.chat_id)
                await _answer_query_safe(query, f"Polling ON → {target}")
            await _edit_message_safe(
                query,
                _format_settings_text(user.id, context),
                reply_markup=_settings_markup(user.id, context),
            )
            return

        if data == "stg:poll_here":
            if poll_on:
                _, target = _enable_polling(context, message.chat_id, force_here=True)
            else:
                set_polling_state(False, chat_id=str(message.chat_id))
                target = str(message.chat_id)
            await _answer_query_safe(query, f"Target → {target}")
            await _edit_message_safe(
                query,
                _format_settings_text(user.id, context),
                reply_markup=_settings_markup(user.id, context),
            )
            return

        if data == "stg:poll_on":
            _, target = _enable_polling(context, message.chat_id)
            await _answer_query_safe(query, f"Polling ON → {target}")
        else:
            _disable_polling(context)
            await _answer_query_safe(query, "Polling OFF")

        _, new_poll_on, _ = _polling_snapshot(context)
        await _edit_message_safe(
            query,
            _format_polling_text(context),
            reply_markup=build_polling_keyboard(new_poll_on),
        )
        return

    await _answer_query_safe(query)
