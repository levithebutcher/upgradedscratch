# settings_handlers.py
# ---------------------------------------------------------------
# Interactive button-driven /settings hub + /status + legacy /mode,
# /priority, /polling command shortcuts.
# ---------------------------------------------------------------

from datetime import timezone
import html
import logging
import re
import time

from telegram import Update
from telegram.constants import ParseMode
from telegram.ext import ContextTypes

from config import (
    DEFAULT_PRIORITY,
    DESIBABE_ENABLED,
    DESIHUB_ENABLED,
    DESIJUGAR_ENABLED,
    MMSBEE_ENABLED,
    MMSMAZA_ENABLED,
    MMSTOWN_ENABLED,
    OMAAL63_ENABLED,
    POLL_INTERVAL_SECONDS,
    POLL_SCOPE,
    POLL_TARGET_CHAT_ID,
    VIDEMMS_ENABLED,
    is_admin,
)
from rich_messages import format_status_rich_markdown, send_rich_message_safe
from forum_handlers import _answer_query_safe, _edit_message_safe, clear_awaiting_filter, delete_message_safe
from keyboards import (
    build_poll_target_prompt_keyboard,
    build_polling_keyboard,
    build_priority_keyboard,
    build_resume_job_keyboard,
    build_settings_keyboard,
    build_watchlist_polling_keyboard,
)
from polling import poll_new_posts, resolve_polling_chat_id
from site_router import SITE_LABELS
from storage import (
    get_manual_job,
    get_polling_state,
    get_sent_stats,
    get_user_settings,
    is_site_polling_enabled,
    set_polling_scope,
    set_polling_state,
    set_site_polling_enabled,
    set_user_mode,
    set_user_priority,
    toggle_site_polling,
)
from watchlist_adapters import WATCHLIST_SITE_ORDER, WATCHLIST_SITES
from time_filters import IST, now_ist, parse_iso_to_ist
from transfer_coordinator import (
    get_active_direct_info,
    get_last_manual_status,
    get_manual_status,
    get_poll_runtime,
    list_active_manual_statuses,
)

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
        scope_short = "Site" if _polling_scope() == "site" else "Single"
        lines.append(
            f"• Polling: <code>{poll_label}</code> ({POLL_INTERVAL_SECONDS // 60}m • {scope_short} → "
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


def _polling_scope() -> str:
    state = get_polling_state()
    sc = str(state.get("scope") or POLL_SCOPE or "site").lower()
    return "single" if sc == "single" else "site"


def clear_awaiting_poll_target(context: ContextTypes.DEFAULT_TYPE | None) -> None:
    if context is not None and getattr(context, "user_data", None) is not None:
        context.user_data.pop("awaiting_poll_target", None)


def _polling_site_env_enabled(site_key: str) -> bool:
    return {
        "dropmms": True,
        "videmms": bool(VIDEMMS_ENABLED),
        "mmstown": bool(MMSTOWN_ENABLED),
        "mmsbee": bool(MMSBEE_ENABLED),
        "desihub": bool(DESIHUB_ENABLED),
        "desibabe": bool(DESIBABE_ENABLED),
        "mmsmaza": bool(MMSMAZA_ENABLED),
        "desijugar": bool(DESIJUGAR_ENABLED),
        "omaal63": bool(OMAAL63_ENABLED),
        "watchlist": True,
    }.get(site_key, False)


def _polling_site_states() -> list[tuple[str, str, bool]]:
    state = get_polling_state()
    rows: list[tuple[str, str, bool]] = []
    for sk in ("dropmms", "videmms", "mmstown", "mmsbee", "desihub", "desibabe", "mmsmaza", "desijugar", "omaal63", "watchlist"):
        label = "Watchlist" if sk == "watchlist" else SITE_LABELS.get(sk, sk)
        env_on = _polling_site_env_enabled(sk)
        rows.append((sk, label, env_on and is_site_polling_enabled(sk, state)))
    return rows


def _wl_polling_site_states() -> list[tuple[str, str, bool]]:
    state = get_polling_state()
    rows: list[tuple[str, str, bool]] = []
    for sk in WATCHLIST_SITE_ORDER:
        meta = WATCHLIST_SITES.get(sk, {})
        label = f"{meta.get('emoji', '')} {meta.get('label', sk)}".strip()
        rows.append((sk, label, is_site_polling_enabled(f"wl_{sk}", state)))
    return rows


def _wl_polling_summary() -> tuple[int, int]:
    rows = _wl_polling_site_states()
    return sum(1 for _, _, on in rows if on), len(rows)


def _format_wl_polling_text() -> str:
    on_cnt, tot_cnt = _wl_polling_summary()
    return (
        f"<blockquote>👁 <b>Watchlist Polling Sites</b>\n"
        f"• Active Sites: <b>{on_cnt}/{tot_cnt} ON</b>\n"
        f"<i>Toggle which /watch sites run during auto-polling:</i></blockquote>"
    )


def _format_polling_text(context: ContextTypes.DEFAULT_TYPE) -> str:
    jq_ok, poll_on, target = _polling_snapshot(context)
    status = "UNAVAILABLE" if not jq_ok else ("ON" if poll_on else "OFF")
    scope = _polling_scope()
    scope_txt = "🌐 Whole Site (All Video Forums)" if scope == "site" else "📂 Single Default Forum"
    site_states = _polling_site_states()
    on_cnt = sum(1 for _, _, is_on in site_states if is_on)
    return (
        f"<blockquote>📡 <b>Auto Polling</b>\n"
        f"• Status: <b>{status}</b>\n"
        f"• Sites: <b>{on_cnt}/{len(site_states)} ON</b>\n"
        f"• Scope: <code>{scope_txt}</code>\n"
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
    mins, _ = divmod(secs, 60)
    if mins < 60:
        return f"{mins}m"
    hrs, m = divmod(mins, 60)
    if hrs < 24:
        return f"{hrs}h {m}m" if m else f"{hrs}h"
    days, h = divmod(hrs, 24)
    return f"{days}d {h}h" if h else f"{days}d"


def _fmt_dt_short(dt_ist) -> str:
    return dt_ist.strftime("%d %b, %I:%M %p").replace(", 0", ", ") + " IST"


def _fmt_stage_desc(stage: str, current: int, total: int, title: str = "") -> str:
    """Format a compact live stage + post progress description."""
    desc = f"{stage} {current}/{total}" if (total > 0 and current > 0) else stage
    if title:
        desc += f" • {title[:30]}"
    return desc


def _append_active_poll_line(lines: list[str], chat_id: int | str, user_id: int, target: str | int | None) -> None:
    """Append live polling transfer/check status when caller may view polling state."""
    if not (is_admin(user_id) or (target is not None and str(chat_id) == str(target))):
        return
    poll_rt = get_poll_runtime()
    active_tx = get_active_direct_info()
    is_tx_poll = bool(active_tx and active_tx.get("kind") == "polling")
    if poll_rt is None and not is_tx_poll:
        return

    src = active_tx if is_tx_poll else poll_rt
    started = float((active_tx.get("started_at") if is_tx_poll else poll_rt.get("started_mono")) or time.monotonic())
    elapsed = _fmt_duration_short(max(0.0, time.monotonic() - started))
    desc = _fmt_stage_desc(
        str(src.get("stage") or "Running"),
        int(src.get("current_post") or 0),
        int(src.get("total_posts") or 0),
        str(src.get("post_title") or ""),
    )
    lines.append(f"• Active Poll: <code>🔄 {html.escape(desc)} ({elapsed})</code>")


def _append_manual_status_lines(lines: list[str], chat_id: int | str, user_id: int):
    """Append active, interrupted, or last completed manual scrape status; return optional markup."""
    active_manual = get_manual_status(chat_id)
    diff_chat = False
    if active_manual is None and is_admin(user_id):
        all_manual = list_active_manual_statuses()
        if all_manual:
            active_manual = all_manual[0]
            diff_chat = str(active_manual.get("chat_id")) != str(chat_id)

    if active_manual is not None:
        elapsed_str = _fmt_duration_short(
            max(0.0, time.monotonic() - float(active_manual.get("started_mono") or time.monotonic()))
        )
        run_state = "⏸️ Paused for Polling" if active_manual.get("yielded") else "Running"
        m_mode = str(active_manual.get("mode") or "poster")
        src = str(active_manual.get("source") or "Scrape")[:42]
        flbl = str(active_manual.get("filter_label") or "")
        src_line = f"{html.escape(src)}" + (f" • <code>{html.escape(flbl)}</code>" if flbl else "")

        lines.append("───────────────")
        lines.append(f"⚙️ <b>Manual Job:</b> <code>{run_state} ({html.escape(m_mode)})</code>")
        lines.append(f"• Source: {src_line}")
        if diff_chat:
            lines.append(f"• Chat: <code>{html.escape(str(active_manual.get('chat_id')))}</code>")

        cur_p = int(active_manual.get("current_post") or 0)
        tot_p = int(active_manual.get("total_posts") or 0)
        stg_desc = _fmt_stage_desc(
            str(active_manual.get("stage") or "Working"),
            cur_p,
            tot_p,
            str(active_manual.get("post_title") or ""),
        )
        lines.append(f"• Stage: <code>{html.escape(stg_desc)} ({elapsed_str})</code>")

        done_ok = int(active_manual.get("done_ok") or 0)
        skipped = int(active_manual.get("skipped") or 0)
        v_up = int(active_manual.get("videos_uploaded") or 0)
        if tot_p > 0 or done_ok or skipped or v_up:
            prog_parts = [f"{done_ok} ok"]
            if skipped:
                prog_parts.append(f"{skipped} skipped")
            if v_up:
                prog_parts.append(f"{v_up} vid(s)")
            if tot_p > 0:
                prog_parts.append(f"{max(0, tot_p - (done_ok + skipped))} left")
            lines.append(f"• Progress: <code>{' • '.join(prog_parts)}</code>")
        return None

    pending_job = get_manual_job(chat_id)
    if pending_job and pending_job.get("pending"):
        rem_n = len(pending_job["pending"])
        tot_n = int(pending_job.get("total") or rem_n)
        f_lbl = (pending_job.get("filter_spec") or {}).get("label") or "Manual Scrape"
        f_name = (pending_job.get("forum") or {}).get("title") or "Forum"
        lines.append(
            f"• Paused Job: <code>{rem_n}/{tot_n} left</code> • <i>{html.escape(str(f_name))}</i> "
            f"(<code>{html.escape(str(f_lbl))}</code>)"
        )
        return build_resume_job_keyboard(chat_id)

    last_manual = get_last_manual_status(chat_id)
    if last_manual is None and is_admin(user_id):
        last_manual = get_last_manual_status(None)
    if last_manual is not None:
        icon_map = {"done": "✅", "stopped": "🛑", "error": "❌", "empty": "ℹ️"}
        icon = icon_map.get(str(last_manual.get("outcome")), "ℹ️")
        ago_s = max(0.0, time.monotonic() - float(last_manual.get("finished_mono") or time.monotonic()))
        src_short = str(last_manual.get("source") or "Scrape")[:30]
        d_ok = int(last_manual.get("done_ok") or 0)
        d_sk = int(last_manual.get("skipped") or 0)
        tot_m = int(last_manual.get("total_posts") or 0)
        cnt_txt = f"{d_ok}/{tot_m}" if tot_m > 0 else f"{d_ok} ok"
        if d_sk:
            cnt_txt += f", {d_sk} skipped"
        lines.append(
            f"• Last Manual: <code>{icon} {html.escape(src_short)} ({cnt_txt} • {_fmt_duration_short(ago_s)} ago)</code>"
        )
    return None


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

    _append_active_poll_line(lines, message.chat_id, user.id, target)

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
        lines.append(f"• DropMMS: <code>✅ {cnt} new sent • {dur:.1f}s</code>")
    elif last_status == "error":
        err = state.get("last_error") or "Unknown error"
        lines.append(f"• DropMMS: <code>❌ Error • {dur:.1f}s</code>")
        lines.append(f"• Error: <code>{html.escape(err[:180])}</code>")

    vm_ok_dt = parse_iso_to_ist(state.get("last_success_at_videmms"))
    vm_err = state.get("last_error_videmms") or ""
    if vm_err:
        lines.append(f"• VideMMS24: <code>❌ {html.escape(vm_err[:120])}</code>")
    elif vm_ok_dt is not None:
        vm_cnt = int(state.get("last_new_count_videmms") or 0)
        dups = int(state.get("last_dups_skipped") or 0)
        dup_txt = f" • {dups} dup skipped" if dups else ""
        lines.append(f"• VideMMS24: <code>✅ {vm_cnt} new sent{dup_txt}</code>")

    mt_ok_dt = parse_iso_to_ist(state.get("last_success_at_mmstown"))
    mt_err = state.get("last_error_mmstown") or ""
    if mt_err:
        lines.append(f"• MMSTown: <code>❌ {html.escape(mt_err[:120])}</code>")
    elif mt_ok_dt is not None:
        mt_cnt = int(state.get("last_new_count_mmstown") or 0)
        mt_dups = int(state.get("last_dups_skipped_mmstown") or 0)
        mt_dup_txt = f" • {mt_dups} dup skipped" if mt_dups else ""
        lines.append(f"• MMSTown: <code>✅ {mt_cnt} new sent{mt_dup_txt}</code>")

    from storage import get_site_poll_stats
    extra_site_rows: list[tuple[str, str]] = []
    for _sk, _lbl in (
        ("mmsbee", "MmsBee"),
        ("desihub", "DesiHub"),
        ("desibabe", "DesiBabe"),
        ("mmsmaza", "MmsMaza"),
        ("desijugar", "DesiJugar"),
        ("omaal63", "Omaal63"),
        ("watchlist", "Watchlist"),
    ):
        _st = get_site_poll_stats(state, _sk)
        _ok_dt = parse_iso_to_ist(_st.get("last_success_at"))
        _err = _st.get("last_error") or ""
        if _err:
            lines.append(f"• {_lbl}: <code>❌ {html.escape(_err[:120])}</code>")
            extra_site_rows.append((_lbl, f"❌ {_err[:80]}"))
        elif _ok_dt is not None:
            _cnt = int(_st.get("last_new_count") or 0)
            _dups = int(_st.get("last_dups_skipped") or 0)
            _dup_txt = f" • {_dups} dup skipped" if _dups else ""
            lines.append(f"• {_lbl}: <code>✅ {_cnt} new sent{_dup_txt}</code>")
            extra_site_rows.append((_lbl, f"✅ {_cnt} new" + (f" • {_dups} dup" if _dups else "")))
        else:
            extra_site_rows.append((_lbl, "Not run yet"))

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

    markup = _append_manual_status_lines(lines, message.chat_id, user.id)

    drop_cell = "Not run yet"
    if last_status == "ok":
        drop_cell = f"✅ {state.get('last_new_count', 0)} new • {dur:.1f}s"
    elif last_status == "error":
        drop_cell = f"❌ Error • {dur:.1f}s"
    vm_cell = "Not run yet"
    if vm_err:
        vm_cell = f"❌ {vm_err[:80]}"
    elif vm_ok_dt is not None:
        vm_cnt = int(state.get("last_new_count_videmms") or 0)
        dups = int(state.get("last_dups_skipped") or 0)
        vm_cell = f"✅ {vm_cnt} new" + (f" • {dups} dup" if dups else "")
    mt_cell = "Not run yet"
    if mt_err:
        mt_cell = f"❌ {mt_err[:80]}"
    elif mt_ok_dt is not None:
        mt_cnt = int(state.get("last_new_count_mmstown") or 0)
        mt_dups = int(state.get("last_dups_skipped_mmstown") or 0)
        mt_cell = f"✅ {mt_cnt} new" + (f" • {mt_dups} dup" if mt_dups else "")
    last_run_str = (
        f"`{_fmt_dt_short(last_success_dt)}` ({_fmt_duration_short((now - last_success_dt).total_seconds())} ago)"
        if last_success_dt is not None
        else ("Failed before first success" if state.get("last_status") == "error" else "Not run yet")
    )
    next_check_str = "Unavailable"
    if jq_ok and poll_on:
        jobs = context.application.job_queue.get_jobs_by_name("polling")
        next_t = getattr(jobs[0], "next_t", None) if jobs else None
        if next_t is not None:
            if next_t.tzinfo is None:
                next_t = next_t.replace(tzinfo=timezone.utc)
            next_ist = next_t.astimezone(IST)
            rem = (next_ist - now).total_seconds()
            next_check_str = f"`{_fmt_dt_short(next_ist)}` (" + (f"in {_fmt_duration_short(rem)}" if rem > 0 else "due now") + ")"
        else:
            next_check_str = "Scheduled"
    elif jq_ok:
        next_check_str = "Paused (Polling OFF)"
    extra_bullets = [
        re.sub(r"<[^>]+>", "", ln).lstrip("• ").strip()
        for ln in lines
        if any(k in ln for k in ("Active Poll:", "Manual Job:", "Paused Job:", "Last Manual:", "• Stage:", "• Progress:"))
    ]
    md_text = format_status_rich_markdown(
        polling_status=polling_status,
        poll_interval_min=POLL_INTERVAL_SECONDS // 60,
        target_str=str(target or "Not set") if is_admin(user.id) else None,
        last_run_str=last_run_str,
        next_check_str=next_check_str,
        dropmms_cell=drop_cell,
        videmms_cell=vm_cell,
        mmstown_cell=mt_cell,
        extra_site_rows=extra_site_rows,
        today_sent=today_sent,
        total_tracked=total_tracked,
        extra_bullets=extra_bullets or None,
    )
    if await send_rich_message_safe(
        context.bot,
        message.chat_id,
        md_text,
        reply_markup=markup,
        message_thread_id=getattr(message, "message_thread_id", None),
    ):
        return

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
        reply_markup=build_polling_keyboard(
            poll_on,
            scope=_polling_scope(),
            site_states=_polling_site_states(),
            wl_summary=_wl_polling_summary(),
        ),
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
        clear_awaiting_poll_target(context)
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

    if data == "stg:wl_sites":
        if not is_admin(user.id):
            await _answer_query_safe(query, "Admin only", show_alert=True)
            return
        await _answer_query_safe(query)
        await _edit_message_safe(
            query,
            _format_wl_polling_text(),
            reply_markup=build_watchlist_polling_keyboard(_wl_polling_site_states()),
        )
        return

    if data.startswith("stg:wlsite:"):
        if not is_admin(user.id):
            await _answer_query_safe(query, "Admin only", show_alert=True)
            return
        sk = data.split(":", 2)[2].strip().lower()
        if sk not in WATCHLIST_SITES:
            await _answer_query_safe(query, "Unknown site", show_alert=True)
            return
        new_val = toggle_site_polling(f"wl_{sk}")
        lbl = WATCHLIST_SITES[sk].get("label", sk)
        await _answer_query_safe(query, f"{lbl} auto-poll → {'ON' if new_val else 'OFF'}")
        await _edit_message_safe(
            query,
            _format_wl_polling_text(),
            reply_markup=build_watchlist_polling_keyboard(_wl_polling_site_states()),
        )
        return

    if data.startswith("stg:wlall:"):
        if not is_admin(user.id):
            await _answer_query_safe(query, "Admin only", show_alert=True)
            return
        enable_all = data.endswith(":1")
        for sk in WATCHLIST_SITE_ORDER:
            set_site_polling_enabled(f"wl_{sk}", enable_all)
        await _answer_query_safe(query, f"All watchlist sites → {'ON' if enable_all else 'OFF'}")
        await _edit_message_safe(
            query,
            _format_wl_polling_text(),
            reply_markup=build_watchlist_polling_keyboard(_wl_polling_site_states()),
        )
        return

    if data.startswith("stg:psite:"):
        if not is_admin(user.id):
            await _answer_query_safe(query, "Admin only", show_alert=True)
            return
        sk = data.split(":", 2)[2].strip().lower()
        if sk not in ("dropmms", "videmms", "mmstown", "mmsbee", "desihub", "desibabe", "mmsmaza", "desijugar", "omaal63", "watchlist"):
            await _answer_query_safe(query, "Unknown site", show_alert=True)
            return
        if not _polling_site_env_enabled(sk):
            await _answer_query_safe(query, f"{SITE_LABELS.get(sk, sk)} disabled in .env", show_alert=True)
            return
        new_val = toggle_site_polling(sk)
        _, poll_on, _ = _polling_snapshot(context)
        lbl = "Watchlist" if sk == "watchlist" else SITE_LABELS.get(sk, sk)
        await _answer_query_safe(query, f"{lbl} polling → {'ON' if new_val else 'OFF'}")
        await _edit_message_safe(
            query,
            _format_polling_text(context),
            reply_markup=build_polling_keyboard(
                poll_on,
                scope=_polling_scope(),
                site_states=_polling_site_states(),
                wl_summary=_wl_polling_summary(),
            ),
        )
        return

    if data in (
        "stg:poll_toggle",
        "stg:poll_on",
        "stg:poll_off",
        "stg:poll_here",
        "stg:poll_scope",
        "stg:poll_menu",
        "stg:poll_set_target",
    ):
        if not is_admin(user.id):
            await _answer_query_safe(query, "Admin only", show_alert=True)
            return

        if data == "stg:poll_set_target":
            clear_awaiting_filter(context)
            context.user_data["awaiting_poll_target"] = {
                "menu_chat_id": message.chat_id,
                "menu_msg_id": getattr(message, "message_id", None),
            }
            await _answer_query_safe(query)
            await _edit_message_safe(
                query,
                "<blockquote>📣 <b>Set Polling Channel / Group</b>\n"
                "1️⃣ Add this bot as <b>Admin</b> (with Post permission) in your Channel or Group.\n"
                "2️⃣ <b>Forward any message</b> from that Channel/Group here, <b>OR</b> send its Chat ID / username.\n\n"
                "<i>Examples: <code>-1001234567890</code> • <code>@mychannel</code></i></blockquote>",
                reply_markup=build_poll_target_prompt_keyboard(),
            )
            return

        if data == "stg:poll_menu":
            clear_awaiting_poll_target(context)
            _, poll_on, _ = _polling_snapshot(context)
            await _answer_query_safe(query)
            await _edit_message_safe(
                query,
                _format_polling_text(context),
                reply_markup=build_polling_keyboard(
                    poll_on,
                    scope=_polling_scope(),
                    site_states=_polling_site_states(),
                    wl_summary=_wl_polling_summary(),
                ),
            )
            return

        if data == "stg:poll_scope":
            clear_awaiting_poll_target(context)
            new_scope = set_polling_scope("single" if _polling_scope() == "site" else "site")
            _, poll_on, _ = _polling_snapshot(context)
            lbl = "Whole Site" if new_scope == "site" else "Single Forum"
            await _answer_query_safe(query, f"Scope → {lbl}")
            await _edit_message_safe(
                query,
                _format_polling_text(context),
                reply_markup=build_polling_keyboard(
                    poll_on,
                    scope=new_scope,
                    site_states=_polling_site_states(),
                    wl_summary=_wl_polling_summary(),
                ),
            )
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
            reply_markup=build_polling_keyboard(
                new_poll_on,
                scope=_polling_scope(),
                site_states=_polling_site_states(),
                wl_summary=_wl_polling_summary(),
            ),
        )
        return

    await _answer_query_safe(query)


def _extract_poll_target_candidate(message) -> int | str | None:
    """Resolve forwarded channel/group origin, numeric/-100 ID, Telegram Web #hash, or @username."""
    origin = getattr(message, "forward_origin", None)
    if origin is not None:
        chat_obj = getattr(origin, "chat", None) or getattr(origin, "sender_chat", None)
        if chat_obj is not None and getattr(chat_obj, "id", None) is not None:
            return int(chat_obj.id)
    fwd_chat = getattr(message, "forward_from_chat", None)
    if fwd_chat is not None and getattr(fwd_chat, "id", None) is not None:
        return int(fwd_chat.id)

    raw = (getattr(message, "text", None) or "").strip()
    if not raw:
        return None
    if raw.lstrip("-").isdigit():
        return int(raw)
    m_hash_id = re.search(r"(?:^|[#/=\s])(-100\d{6,})(?:$|\D)", raw)
    if m_hash_id:
        return int(m_hash_id.group(1))
    m_plain_neg = re.fullmatch(r"[#/]*(-\d{5,})", raw)
    if m_plain_neg:
        return int(m_plain_neg.group(1))
    if raw.startswith("@") and len(raw) > 2:
        return raw.split()[0]
    for prefix in ("https://t.me/", "http://t.me/", "t.me/"):
        if raw.lower().startswith(prefix):
            slug = raw[len(prefix):].split("/")[0].split("?")[0].strip()
            if slug and not slug.startswith("+") and slug.lower() != "c":
                return f"@{slug}"
    return None


async def try_handle_poll_target_input(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    """Handle forwarded channel/group message or ID when awaiting_poll_target is active."""
    message = update.effective_message
    user = update.effective_user
    if not message or not user or not getattr(context, "user_data", None):
        return False

    state = context.user_data.get("awaiting_poll_target")
    if not state:
        return False
    if not is_admin(user.id):
        clear_awaiting_poll_target(context)
        return False

    cand = _extract_poll_target_candidate(message)
    if cand is None:
        raw_txt = (getattr(message, "text", None) or "").strip().lower()
        invite_note = (
            "<i>Invite links (<code>t.me/+...</code>) cannot be resolved directly by bots.</i>\n"
            if "t.me/+" in raw_txt
            else ""
        )
        await message.reply_text(
            f"<blockquote>❌ Could not detect a Channel/Group.\n{invite_note}"
            "Forward a post from your Channel/Group, or send <code>-100...</code> / <code>@username</code>.</blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=build_poll_target_prompt_keyboard(),
        )
        return True

    try:
        chat_obj = await context.bot.get_chat(cand)
        await context.bot.send_message(
            chat_id=chat_obj.id,
            text=(
                "<blockquote>✅ <b>ButcherScraper Polling Linked</b>\n"
                "Auto-polling posts and Direct Mode videos will be delivered here.</blockquote>"
            ),
            parse_mode=ParseMode.HTML,
        )
    except Exception as e:
        await message.reply_text(
            f"<blockquote>❌ Could not post in target (<code>{html.escape(str(cand))}</code>):\n"
            f"<code>{html.escape(str(e)[:220])}</code>\n\n"
            "<i>Make sure the bot is added as Admin with Post Messages permission.</i></blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=build_poll_target_prompt_keyboard(),
        )
        return True

    clear_awaiting_poll_target(context)
    _, poll_on, _ = _polling_snapshot(context)
    set_polling_state(poll_on, chat_id=str(chat_obj.id))
    title = getattr(chat_obj, "title", None) or getattr(chat_obj, "username", None) or str(chat_obj.id)
    await message.reply_text(
        f"<blockquote>✅ <b>Target Updated:</b> <code>{html.escape(str(title))}</code> (<code>{chat_obj.id}</code>)</blockquote>\n\n"
        + _format_polling_text(context),
        parse_mode=ParseMode.HTML,
        reply_markup=build_polling_keyboard(
            poll_on,
            scope=_polling_scope(),
            site_states=_polling_site_states(),
            wl_summary=_wl_polling_summary(),
        ),
    )
    return True
