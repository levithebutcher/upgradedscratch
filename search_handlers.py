# search_handlers.py
# ---------------------------------------------------------------
# Standalone /search command with full native IPS site filters:
#   - Scope: Whole Site or Multi-Forum picker (nodes=2,20,...)
#   - Search In: Titles Only / Title + Body
#   - Match Mode: ALL (AND) / ANY (OR) + "exact phrase" + -exclude
#   - Sort: Newest / Relevancy
#   - Date: All / Today / 7d / 30d / custom from:... to:...
#   - New Only toggle (skips sent_posts.json)
#   - Query syntax: limit:N, host:<provider>, from:... to:...
#   - Preview Card with pagination, direct pick [1..5], Fetch All / First N
#   - Zero-result smart retry buttons
# ---------------------------------------------------------------

import asyncio
from datetime import datetime, time as dt_time, timedelta
import html
import logging
import re
import time

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ChatType, ParseMode
from telegram.ext import ContextTypes

from beta_features import (
    ensure_dm_topic,
    is_beta_enabled,
    make_draft_id,
    stream_search_draft_safe,
)

from config import (
    ADMIN_MAX_RANGE_PAGES,
    MAX_RANGE_PAGES,
    MAX_SCRAPE_RESULTS,
    STREAMING_PROVIDERS,
    is_admin,
)
from forum_handlers import (
    _answer_query_safe,
    _edit_message_safe,
    clear_awaiting_filter,
    cleanup_ephemeral_msg,
    delete_message_safe,
    end_scrape,
    is_chat_busy,
    is_scrape_cancelled,
    start_scrape,
    track_ephemeral_msg,
)
from keyboards import build_stop_keyboard
from polling import (
    _adaptive_post_delay,
    _call_with_retry_after,
    prefetch_post_details_batch,
    prefetch_post_thumbnail,
    send_formatted_post,
)
from scraper_common import has_post_actionable_content
from site_router import (
    SITE_LABELS,
    SUPPORTED_SITES,
    get_post_details_for_site,
    get_usable_forums_for_site,
    search_site_topics_for_site,
)
from storage import (
    get_user_settings,
    is_post_sent,
)
from time_filters import IST, _parse_single_date, now_ist
from transfer_coordinator import (
    acquire_manual_direct_slot,
    finish_manual_status,
    is_direct_busy,
    is_polling_pending,
    make_direct_stage_callback,
    start_manual_status,
    update_manual_status,
    wait_for_polling_idle,
)

logger = logging.getLogger(__name__)

_STATE_KEY = "adv_search_state"
_PREVIEW_PER_PAGE = 5
_FORUMS_PER_PAGE = 8
_DATE_CYCLE = ("all", "today", "7d", "30d")
_MATCH_CYCLE = ("and", "or", "exact")


def _match_label(mode: str, *, with_emoji: bool = False) -> str:
    m = (mode or "and").lower()
    if m == "or":
        return "🔗 ANY" if with_emoji else "ANY"
    if m == "exact":
        return "🎯 EXACT" if with_emoji else "EXACT"
    return "🔗 ALL" if with_emoji else "ALL"
_HOST_ALIASES = {
    "st": "streamtape",
    "tape": "streamtape",
    "sf": "streamfiles",
    "streamfile": "streamfiles",
    "vid": "vidara",
    "lulu": "lplaygo",
    "luluvid": "lplaygo",
    "luluvdo": "lplaygo",
    "lulust": "lplaygo",
    "lulustream": "lplaygo",
    "dood": "doodstream",
}
_FROM_TO_RE = re.compile(
    r"\bfrom:([^\s]+(?:\s+(?!limit:|host:|provider:|from:|to:)[a-zA-Z]{3,9}(?:\s+\d{4})?)?)"
    r"\s+to:([^\s]+(?:\s+(?!limit:|host:|provider:|from:|to:)[a-zA-Z]{3,9}(?:\s+\d{4})?)?)",
    re.I,
)
_LIMIT_RE = re.compile(r"\blimit:(\d+)\b", re.I)
_HOST_RE = re.compile(r"\b(?:host|provider):([a-zA-Z0-9_]+)\b", re.I)
_MODE2_BATCH = 10


def _default_state() -> dict:
    return {
        "awaiting_query": False,
        "menu_msg_id": None,
        "site_key": "dropmms",   # "dropmms" | "videmms"
        "search_in": "titles",   # "titles" | "all"
        "match_mode": "and",     # "and" | "or" | "exact"
        "sortby": "newest",      # "newest" | "relevancy"
        "date_preset": "all",    # "all" | "today" | "7d" | "30d"
        "new_only": False,
        "node_ids": [],          # [] = Whole Site
        "forums_list": [],
        "forum_picker_page": 0,
        "last_query": "",
        "last_limit": 0,
        "last_host_filter": "",
        "custom_start": None,
        "custom_end": None,
        "results": [],
        "page": 0,
        "truncated": False,
        "search_done": False,
    }


def _get_state(context: ContextTypes.DEFAULT_TYPE) -> dict:
    st = context.user_data.get(_STATE_KEY)
    if not isinstance(st, dict):
        st = _default_state()
        context.user_data[_STATE_KEY] = st
    return st


def clear_awaiting_search(context: ContextTypes.DEFAULT_TYPE) -> None:
    st = context.user_data.get(_STATE_KEY)
    if isinstance(st, dict):
        st["awaiting_query"] = False


def _normalize_host_filter(raw: str) -> str:
    low = (raw or "").strip().lower()
    if not low:
        return ""
    if low in STREAMING_PROVIDERS:
        return low
    mapped = _HOST_ALIASES.get(low, "")
    return mapped if mapped in STREAMING_PROVIDERS else ""


def parse_advanced_query(raw_text: str) -> dict:
    """
    Parse advanced search text flags while keeping "exact phrases" and -excludes intact.
    Supports: limit:N, host:<name>/provider:<name>, from:<date> to:<date>
    """
    text = " ".join((raw_text or "").strip().split())
    limit = 0
    host_filter = ""
    custom_start: datetime | None = None
    custom_end: datetime | None = None

    m_ft = _FROM_TO_RE.search(text)
    if m_ft:
        now = now_ist()
        d1 = _parse_single_date(m_ft.group(1), now.year, ref_date=now.date())
        d2 = _parse_single_date(m_ft.group(2), now.year, ref_date=now.date())
        if d1 and d2:
            if d2 < d1:
                d1, d2 = d2, d1
            custom_start = datetime.combine(d1, dt_time.min, tzinfo=IST)
            custom_end = datetime.combine(d2, dt_time.max, tzinfo=IST)
        text = (text[: m_ft.start()] + " " + text[m_ft.end() :]).strip()

    m_lim = _LIMIT_RE.search(text)
    if m_lim:
        try:
            limit = max(1, min(500, int(m_lim.group(1))))
        except ValueError:
            limit = 0
        text = (text[: m_lim.start()] + " " + text[m_lim.end() :]).strip()

    m_host = _HOST_RE.search(text)
    if m_host:
        host_filter = _normalize_host_filter(m_host.group(1))
        text = (text[: m_host.start()] + " " + text[m_host.end() :]).strip()

    cleaned_query = " ".join(text.split()).strip()
    return {
        "query": cleaned_query,
        "limit": limit,
        "host_filter": host_filter,
        "custom_start": custom_start,
        "custom_end": custom_end,
    }


def _resolve_date_bounds(st: dict) -> tuple[datetime | None, datetime | None, str]:
    if st.get("custom_start") or st.get("custom_end"):
        cs = st.get("custom_start")
        ce = st.get("custom_end")
        lbl = (
            f"{cs.strftime('%d %b')}–{ce.strftime('%d %b')}"
            if (cs and ce)
            else (f"From {cs.strftime('%d %b')}" if cs else f"Until {ce.strftime('%d %b')}")
        )
        return cs, ce, lbl
    preset = st.get("date_preset") or "all"
    now = now_ist()
    if preset == "today":
        return datetime.combine(now.date(), dt_time.min, tzinfo=IST), now, "Today"
    if preset == "7d":
        return now - timedelta(days=7), now, "7d"
    if preset == "30d":
        return now - timedelta(days=30), now, "30d"
    return None, None, "All"


def _scope_label(st: dict) -> str:
    nids = st.get("node_ids") or []
    if not nids:
        return "Whole Site"
    if len(nids) == 1:
        for f in st.get("forums_list") or []:
            if str(f.get("id")) == str(nids[0]):
                t = str(f.get("title") or "").strip()
                return (t[:18] + "…") if len(t) > 19 else (t or f"Forum {nids[0]}")
        return f"1 Forum"
    return f"{len(nids)} Forums"


def _build_setup_card(st: dict, user_id: int | str) -> tuple[str, InlineKeyboardMarkup]:
    sk = st.get("site_key") if st.get("site_key") in SUPPORTED_SITES else "dropmms"
    site_lbl = SITE_LABELS.get(sk, sk)
    scope_lbl = _scope_label(st)
    in_lbl = "Titles" if st["search_in"] == "titles" else "Title + Body"
    match_lbl = _match_label(st["match_mode"])
    sort_lbl = "Newest" if st["sortby"] == "newest" else "Relevant"
    _, _, date_lbl = _resolve_date_bounds(st)
    new_lbl = "On" if st["new_only"] else "Off"

    text = (
        f"<blockquote>🔍 <b>ButcherScraper • Advanced Search ({html.escape(site_lbl)})</b>\n"
        f"• Scope: <code>{html.escape(scope_lbl)}</code>  •  In: <code>{in_lbl}</code>\n"
        f"• Match: <code>{match_lbl}</code>  •  Sort: <code>{sort_lbl}</code>\n"
        f"• Date: <code>{date_lbl}</code>  •  New Only: <code>{new_lbl}</code>\n\n"
        "<i>Type query in chat:</i>\n"
        "<code>rashmixx</code> • <code>\"tamil wife\"</code> • <code>tamil -photo</code>\n"
        "<code>viral limit:10 host:streamtape</code>\n"
        "<code>desi from:1 dec to:10 dec</code></blockquote>"
    )

    nids = st.get("node_ids") or []
    scope_btn = f"🗂️ All Forums" if not nids else f"🗂️ {len(nids)} Forum(s)"
    in_btn = "📄 Titles" if st["search_in"] == "titles" else "📄 +Body"
    match_btn = _match_label(st["match_mode"], with_emoji=True)
    sort_btn = "🔃 Newest" if st["sortby"] == "newest" else "🔃 Relevant"
    date_btn = f"📅 {date_lbl}"
    new_btn = f"🆕 New: {new_lbl}"

    rows: list[list[InlineKeyboardButton]] = []
    if len(SUPPORTED_SITES) > 1:
        rows.append([InlineKeyboardButton(f"🌐 Site: {site_lbl} ⇄", callback_data="srch:tgl:site")])
    rows.extend([
        [
            InlineKeyboardButton(scope_btn, callback_data="srch:forums:0"),
            InlineKeyboardButton(in_btn, callback_data="srch:tgl:in"),
        ],
        [
            InlineKeyboardButton(match_btn, callback_data="srch:tgl:match"),
            InlineKeyboardButton(sort_btn, callback_data="srch:tgl:sort"),
        ],
        [
            InlineKeyboardButton(date_btn, callback_data="srch:tgl:date"),
            InlineKeyboardButton(new_btn, callback_data="srch:tgl:new"),
        ],
    ])

    rows.append([InlineKeyboardButton("❌ Cancel", callback_data="srch:cancel")])
    return text, InlineKeyboardMarkup(rows)


def _build_forum_picker(st: dict) -> tuple[str, InlineKeyboardMarkup]:
    forums = st.get("forums_list") or []
    selected = set(str(x) for x in (st.get("node_ids") or []))
    total_pages = max(1, (len(forums) + _FORUMS_PER_PAGE - 1) // _FORUMS_PER_PAGE)
    page = max(0, min(int(st.get("forum_picker_page") or 0), total_pages - 1))
    st["forum_picker_page"] = page
    slice_items = forums[page * _FORUMS_PER_PAGE : (page + 1) * _FORUMS_PER_PAGE]

    text = (
        f"<blockquote>🗂️ <b>Select Forum(s)</b> • Page <code>{page + 1}/{total_pages}</code>\n"
        f"Selected: <code>{len(selected)}</code>"
        + (" (<i>Whole Site</i>)" if not selected else "")
        + "</blockquote>"
    )
    rows: list[list[InlineKeyboardButton]] = []
    for f in slice_items:
        fid = str(f.get("id"))
        mark = "✅" if fid in selected else "⬜"
        title = str(f.get("title") or f"Forum {fid}")
        short_t = (title[:34] + "…") if len(title) > 35 else title
        rows.append([InlineKeyboardButton(f"{mark} {short_t}", callback_data=f"srch:ftgl:{fid}:{page}")])

    nav: list[InlineKeyboardButton] = []
    if page > 0:
        nav.append(InlineKeyboardButton("⬅️", callback_data=f"srch:forums:{page - 1}"))
    if page + 1 < total_pages:
        nav.append(InlineKeyboardButton("➡️", callback_data=f"srch:forums:{page + 1}"))
    if nav:
        rows.append(nav)

    rows.append([
        InlineKeyboardButton("🌐 Whole Site", callback_data="srch:fclear"),
        InlineKeyboardButton("✅ Done", callback_data="srch:edit"),
    ])
    return text, InlineKeyboardMarkup(rows)


def _build_preview_card(st: dict) -> tuple[str, InlineKeyboardMarkup]:
    results = st.get("results") or []
    q_esc = html.escape((st.get("last_query") or "")[:48])
    scope_lbl = _scope_label(st)
    in_lbl = "Titles" if st["search_in"] == "titles" else "+Body"
    match_lbl = _match_label(st["match_mode"])
    sort_lbl = "Newest" if st["sortby"] == "newest" else "Relevant"
    _, _, date_lbl = _resolve_date_bounds(st)
    meta_parts = [scope_lbl, in_lbl, match_lbl, sort_lbl, date_lbl]
    if st.get("new_only"):
        meta_parts.append("New Only")
    if st.get("last_host_filter"):
        meta_parts.append(f"host:{st['last_host_filter']}")
    meta_line = " • ".join(meta_parts)

    if not results:
        text = (
            f"<blockquote>🔍 <b>No results for</b> <code>{q_esc}</code>\n"
            f"<i>{html.escape(meta_line)}</i>\n\n"
            "Try loosening filters below:</blockquote>"
        )
        retry_row: list[InlineKeyboardButton] = []
        if st["match_mode"] == "exact":
            retry_row.append(InlineKeyboardButton("🔁 Retry: ALL", callback_data="srch:rtry:and"))
        elif st["match_mode"] == "and":
            retry_row.append(InlineKeyboardButton("🔁 Retry: ANY", callback_data="srch:rtry:or"))
        if st["search_in"] == "titles":
            retry_row.append(InlineKeyboardButton("📄 Retry: +Body", callback_data="srch:rtry:body"))
        rows: list[list[InlineKeyboardButton]] = []
        if retry_row:
            rows.append(retry_row)
        fix_row: list[InlineKeyboardButton] = []
        if st.get("date_preset") != "all" or st.get("custom_start") or st.get("custom_end"):
            fix_row.append(InlineKeyboardButton("📅 Clear Date", callback_data="srch:rtry:nodate"))
        if st.get("new_only"):
            fix_row.append(InlineKeyboardButton("🆕 Include Sent", callback_data="srch:rtry:allposts"))
        if fix_row:
            rows.append(fix_row)
        rows.append([
            InlineKeyboardButton("✏️ Edit Filters", callback_data="srch:edit"),
            InlineKeyboardButton("❌ Cancel", callback_data="srch:cancel"),
        ])
        return text, InlineKeyboardMarkup(rows)

    total = len(results)
    total_pages = max(1, (total + _PREVIEW_PER_PAGE - 1) // _PREVIEW_PER_PAGE)
    page = max(0, min(int(st.get("page") or 0), total_pages - 1))
    st["page"] = page
    start_i = page * _PREVIEW_PER_PAGE
    slice_items = results[start_i : start_i + _PREVIEW_PER_PAGE]

    lines = [
        f"🔍 <b>Results: <code>{q_esc}</code></b> • <code>{total}{'+' if st.get('truncated') else ''}</code> found",
        f"<i>{html.escape(meta_line)}</i>",
        "",
    ]
    pick_row: list[InlineKeyboardButton] = []
    for off, item in enumerate(slice_items):
        g_idx = start_i + off
        num = g_idx + 1
        title_s = html.escape((item.get("title") or "Untitled")[:58])
        dt_val = item.get("dt_ist")
        dt_txt = f" ({dt_val.strftime('%d %b')})" if dt_val else ""
        fn_txt = f" • {html.escape(item['forum_name'][:18])}" if item.get("forum_name") else ""
        lines.append(f"<b>{num}.</b> {title_s}<i>{dt_txt}{fn_txt}</i>")
        pick_row.append(InlineKeyboardButton(str(num), callback_data=f"srch:pick:{g_idx}"))

    text = "<blockquote>" + "\n".join(lines) + "</blockquote>"
    rows = [pick_row]

    if total_pages > 1:
        nav: list[InlineKeyboardButton] = []
        if page > 0:
            nav.append(InlineKeyboardButton("⬅️", callback_data=f"srch:pg:{page - 1}"))
        nav.append(InlineKeyboardButton(f"{page + 1}/{total_pages}", callback_data="srch:noop"))
        if page + 1 < total_pages:
            nav.append(InlineKeyboardButton("➡️", callback_data=f"srch:pg:{page + 1}"))
        rows.append(nav)

    run_row = [InlineKeyboardButton(f"▶️ Fetch All ({total})", callback_data="srch:run:all")]
    if total > 5:
        n_btn = 10 if total > 10 else 5
        run_row.append(InlineKeyboardButton(f"🔢 First {n_btn}", callback_data=f"srch:run:{n_btn}"))
    rows.append(run_row)
    rows.append([
        InlineKeyboardButton("✏️ Edit Filters", callback_data="srch:edit"),
        InlineKeyboardButton("❌ Cancel", callback_data="srch:cancel"),
    ])
    return text, InlineKeyboardMarkup(rows)


async def _run_search_query(
    message_or_query,
    context: ContextTypes.DEFAULT_TYPE,
    chat_id: int,
    user_id: int,
    raw_query_text: str,
    *,
    is_new_text: bool = False,
) -> None:
    st = _get_state(context)
    parsed = parse_advanced_query(raw_query_text)
    query_str = parsed["query"]
    if not query_str:
        err_txt = "<blockquote>❌ Enter keyword(s) to search. Example: <code>rashmixx</code></blockquote>"
        if is_new_text:
            await message_or_query.reply_text(err_txt, parse_mode=ParseMode.HTML)
        else:
            await _edit_message_safe(message_or_query, err_txt)
        return

    st["awaiting_query"] = False
    st["last_query"] = query_str
    st["last_limit"] = parsed["limit"]
    st["last_host_filter"] = parsed["host_filter"]
    if parsed["custom_start"] or parsed["custom_end"]:
        st["custom_start"] = parsed["custom_start"]
        st["custom_end"] = parsed["custom_end"]

    admin_user = is_admin(user_id)
    eff_limit = parsed["limit"] if parsed["limit"] > 0 else (100 if admin_user else MAX_SCRAPE_RESULTS)
    eff_pages = 15 if admin_user else min(8, MAX_RANGE_PAGES)
    eff_pages = min(eff_pages, max(MAX_RANGE_PAGES, ADMIN_MAX_RANGE_PAGES))
    start_dt, end_dt, _ = _resolve_date_bounds(st)

    loading_txt = f"<blockquote>⏳ Searching <code>{html.escape(query_str[:50])}</code>...</blockquote>"
    loop = asyncio.get_running_loop()
    eff_chat = getattr(message_or_query, "chat", None)
    is_private = bool(eff_chat and getattr(eff_chat, "type", None) == ChatType.PRIVATE)
    if not eff_chat and getattr(message_or_query, "message", None):
        mc = getattr(message_or_query.message, "chat", None)
        is_private = bool(mc and getattr(mc, "type", None) == ChatType.PRIVATE)

    existing_tid = getattr(message_or_query, "message_thread_id", None)
    if existing_tid is None and getattr(message_or_query, "message", None):
        existing_tid = getattr(message_or_query.message, "message_thread_id", None)

    dm_search_tid = None
    if is_private and is_beta_enabled("dm_topics"):
        dm_search_tid = await ensure_dm_topic(
            context.bot,
            chat_id,
            "search",
            chat_type=ChatType.PRIVATE,
            existing_thread_id=existing_tid,
        )

    use_draft = is_new_text and is_private and is_beta_enabled("streaming_drafts")
    draft_id = make_draft_id() if use_draft else 0
    draft_state = {"last_ts": 0.0, "ok": False}

    if use_draft:
        if not is_chat_busy(chat_id):
            await cleanup_ephemeral_msg(context, chat_id)
        draft_state["ok"] = await stream_search_draft_safe(
            context.bot,
            chat_id,
            draft_id,
            loading_txt,
            message_thread_id=dm_search_tid,
        )
        draft_state["last_ts"] = time.monotonic()

    status_msg = None
    if not draft_state["ok"]:
        if is_new_text:
            if not is_chat_busy(chat_id):
                await cleanup_ephemeral_msg(context, chat_id)
            if dm_search_tid and dm_search_tid != existing_tid:
                status_msg = await context.bot.send_message(
                    chat_id=chat_id,
                    text=loading_txt,
                    parse_mode=ParseMode.HTML,
                    message_thread_id=dm_search_tid,
                )
            else:
                status_msg = await message_or_query.reply_text(loading_txt, parse_mode=ParseMode.HTML)
            st["menu_msg_id"] = getattr(status_msg, "message_id", None)
            track_ephemeral_msg(context, chat_id, st["menu_msg_id"])
        else:
            status_msg = message_or_query
            await _edit_message_safe(status_msg, loading_txt)

    def _search_progress(page_num: int, matched_n: int, tot_p: int) -> None:
        if not draft_state["ok"]:
            return
        now_ts = time.monotonic()
        if (now_ts - draft_state["last_ts"]) < 1.2:
            return
        draft_state["last_ts"] = now_ts
        draft_txt = (
            f"<blockquote>🔎 Searching <code>{html.escape(query_str[:45])}</code>...\n"
            f"📄 Page <code>{page_num}/{max(page_num, tot_p)}</code> • "
            f"<code>{matched_n}</code> match(es) so far</blockquote>"
        )
        try:
            asyncio.run_coroutine_threadsafe(
                stream_search_draft_safe(
                    context.bot,
                    chat_id,
                    draft_id,
                    draft_txt,
                    message_thread_id=dm_search_tid,
                ),
                loop,
            )
        except Exception:
            pass

    exclude_fn = is_post_sent if st.get("new_only") else None
    sk = st.get("site_key") if st.get("site_key") in SUPPORTED_SITES else "dropmms"
    try:
        res = await asyncio.to_thread(
            search_site_topics_for_site,
            query_str,
            site_key=sk,
            node_ids=st.get("node_ids") or None,
            search_in=st["search_in"],
            match_mode=st["match_mode"],
            sortby=st["sortby"],
            start_dt=start_dt,
            end_dt=end_dt,
            limit=eff_limit,
            max_pages=eff_pages,
            exclude_url_fn=exclude_fn,
            on_progress=_search_progress if draft_state["ok"] else None,
        )
    except Exception as e:
        logger.warning(f"Advanced search failed for {query_str!r}: {e}")
        fail_txt = f"<blockquote>⚠️ Search failed: <code>{html.escape(str(e)[:200])}</code></blockquote>"
        fail_kb = InlineKeyboardMarkup([
            [InlineKeyboardButton("✏️ Edit Filters", callback_data="srch:edit"), InlineKeyboardButton("❌ Cancel", callback_data="srch:cancel")]
        ])
        if status_msg is not None:
            await _edit_message_safe(status_msg, fail_txt, reply_markup=fail_kb)
        else:
            sent_err = await context.bot.send_message(
                chat_id=chat_id,
                text=fail_txt,
                parse_mode=ParseMode.HTML,
                reply_markup=fail_kb,
                message_thread_id=dm_search_tid,
            )
            st["menu_msg_id"] = getattr(sent_err, "message_id", None)
            track_ephemeral_msg(context, chat_id, st["menu_msg_id"])
        return

    st["results"] = res.get("posts") or []
    st["truncated"] = bool(res.get("truncated"))
    st["page"] = 0
    st["search_done"] = True
    prev_txt, prev_kb = _build_preview_card(st)
    if status_msg is not None:
        await _edit_message_safe(status_msg, prev_txt, reply_markup=prev_kb)
    else:
        final_msg = await context.bot.send_message(
            chat_id=chat_id,
            text=prev_txt,
            parse_mode=ParseMode.HTML,
            reply_markup=prev_kb,
            message_thread_id=dm_search_tid,
        )
        st["menu_msg_id"] = getattr(final_msg, "message_id", None)
        track_ephemeral_msg(context, chat_id, st["menu_msg_id"])


def _matches_host_filter(details: dict, host_filter: str) -> bool:
    if not host_filter:
        return True
    if (details.get("all_grouped") or {}).get(host_filter):
        return True
    if (details.get("comment_all_grouped") or {}).get(host_filter):
        return True
    return False


async def _execute_search_delivery(
    bot,
    chat_id: int,
    user_id: int,
    posts: list[dict],
    st: dict,
    status_msg,
    context: ContextTypes.DEFAULT_TYPE,
) -> None:
    if is_chat_busy(chat_id):
        await _edit_message_safe(
            status_msg,
            "<blockquote>⚠️ Scrape already running in this chat. Use /stop first.</blockquote>",
        )
        return
    if not posts:
        await _edit_message_safe(status_msg, "<blockquote>ℹ️ No posts selected.</blockquote>")
        return

    settings = get_user_settings(user_id)
    mode = settings["mode"]
    priority = settings["priority"]
    host_filter = st.get("last_host_filter") or ""
    q_label = f"Search: {(st.get('last_query') or '')[:32]}"
    cancel_fn = lambda cid=chat_id: is_scrape_cancelled(cid)

    start_scrape(chat_id)
    start_manual_status(
        chat_id,
        source=q_label,
        filter_label=f"{len(posts)} post(s)",
        mode=mode,
        total_posts=len(posts),
        stage="Gathering links" if mode == "direct" else "Sending posters",
    )
    outcome = {"outcome": "done", "done_ok": 0, "skipped": 0, "videos_uploaded": 0, "error": ""}

    try:
        if mode == "direct":
            from media_engine.direct_runner import run_direct_job
            from media_engine.staging import partition_direct_posts
            from polling import _DIRECT_PREFETCH_CONCURRENCY

            v_up = 0
            v_skip = 0
            p_ok = 0
            p_skip = 0
            p_ign = 0
            was_cancelled = False
            batches = [posts[i : i + _MODE2_BATCH] for i in range(0, len(posts), _MODE2_BATCH)]
            on_stage = make_direct_stage_callback(chat_id, kind="manual")
            dispatched_off = 0

            def _on_done(u: str, up: int, fail: int) -> None:
                nonlocal p_ok, v_up
                p_ok += 1
                v_up += int(up or 0)
                update_manual_status(chat_id, done_ok=p_ok, videos_uploaded=v_up)

            def _on_skip(u: str) -> None:
                nonlocal p_skip
                p_skip += 1
                update_manual_status(chat_id, skipped=p_skip)

            def _on_ign(u: str) -> None:
                nonlocal p_ign
                p_ign += 1

            for b_idx, batch in enumerate(batches):
                if cancel_fn():
                    was_cancelled = True
                    break
                if is_direct_busy() or is_polling_pending():
                    await _edit_message_safe(
                        status_msg,
                        f"<blockquote>⏳ <b>{html.escape(q_label)}</b>\n⌛ Waiting for active transfer/polling...</blockquote>",
                        reply_markup=build_stop_keyboard(),
                    )
                async with acquire_manual_direct_slot(chat_id, label=q_label, is_cancelled_fn=cancel_fn):
                    sk = st.get("site_key") if st.get("site_key") in SUPPORTED_SITES else "dropmms"
                    details_list, detail_errs = await prefetch_post_details_batch(
                        batch,
                        priority=priority,
                        site_key=sk,
                        cancel_check=cancel_fn,
                        concurrency=2 if sk == "videmms" else _DIRECT_PREFETCH_CONCURRENCY,
                    )
                    for err_url, err in detail_errs:
                        logger.error(f"Search scrape failed for {err_url}: {err}")
                        if not cancel_fn():
                            p_skip += 1
                    if cancel_fn():
                        was_cancelled = True
                        break
                    if host_filter:
                        details_list = [d for d in details_list if _matches_host_filter(d, host_filter)]
                    act_list, ign_list = partition_direct_posts(details_list, priority)
                    p_ign += len(ign_list)
                    if act_list:
                        eff_tot = max(dispatched_off + len(act_list), len(posts) - p_ign)
                        run_res = await run_direct_job(
                            bot,
                            chat_id,
                            act_list,
                            priority,
                            label=q_label,
                            status_msg=status_msg,
                            reply_markup=build_stop_keyboard(),
                            cancel_check=cancel_fn,
                            on_post_done=_on_done,
                            on_post_skip=_on_skip,
                            on_post_ignore=_on_ign,
                            on_status_update=on_stage,
                            should_yield_fn=is_polling_pending,
                            post_offset=dispatched_off,
                            overall_total=eff_tot,
                        )
                        dispatched_off += len(act_list)
                        v_skip += int(run_res.get("videos_skipped") or 0)
                        if run_res.get("cancelled") or cancel_fn():
                            was_cancelled = True
                            break
                        if run_res.get("yielded") and is_polling_pending():
                            if not await wait_for_polling_idle(cancel_fn):
                                was_cancelled = True
                                break

            await delete_message_safe(status_msg)
            outcome.update({"outcome": "stopped" if was_cancelled else "done", "done_ok": p_ok, "skipped": p_skip, "videos_uploaded": v_up})
            eff_n = max(p_ok, len(posts) - p_ign)
            skip_txt = f" • Skipped: {v_skip}" if v_skip else ""
            summary = (
                f"<blockquote>🛑 <b>Stopped</b> • {v_up} video(s) ({p_ok}/{eff_n} posts)</blockquote>"
                if was_cancelled
                else f"<blockquote>✅ <b>Done</b> • {v_up} video(s) ({p_ok}/{eff_n} posts){skip_txt} • <i>{html.escape(q_label)}</i></blockquote>"
            )
        else:
            await _edit_message_safe(
                status_msg,
                f"<blockquote>⏳ <b>{html.escape(q_label)}</b>\n📤 Delivering {len(posts)} post(s)...</blockquote>",
                reply_markup=build_stop_keyboard(),
            )
            sent_n = 0
            skip_n = 0
            ign_n = 0
            delay_s = _adaptive_post_delay(len(posts))
            for idx, item in enumerate(posts):
                if cancel_fn():
                    break
                update_manual_status(chat_id, stage="Sending posters", current_post=idx + 1, post_title=item.get("title") or "")
                try:
                    sk = st.get("site_key") if st.get("site_key") in SUPPORTED_SITES else "dropmms"
                    det = await asyncio.to_thread(
                        get_post_details_for_site,
                        item["url"],
                        priority=priority,
                        forum_name=item.get("forum_name"),
                        dt_ist=item.get("dt_ist"),
                        site_key=sk,
                    )
                    if cancel_fn():
                        break
                    if not has_post_actionable_content(det) or not _matches_host_filter(det, host_filter):
                        ign_n += 1
                        continue
                    img = await prefetch_post_thumbnail(det, cancel_check=cancel_fn)
                    await send_formatted_post(bot, chat_id, det, mode="poster", cancel_check=cancel_fn, prefetched_image=img)
                    sent_n += 1
                    update_manual_status(chat_id, done_ok=sent_n)
                except Exception as e:
                    logger.error(f"Search delivery failed for {item['url']}: {e}")
                    if not cancel_fn():
                        skip_n += 1
                        update_manual_status(chat_id, skipped=skip_n)
                if idx < len(posts) - 1 and not cancel_fn():
                    await asyncio.sleep(delay_s)

            await delete_message_safe(status_msg)
            outcome.update({"outcome": "stopped" if cancel_fn() else "done", "done_ok": sent_n, "skipped": skip_n})
            eff_n = max(sent_n, len(posts) - ign_n)
            summary = (
                f"<blockquote>🛑 <b>Stopped</b> • {sent_n}/{eff_n} delivered</blockquote>"
                if cancel_fn()
                else f"<blockquote>✅ <b>Done</b> • {sent_n}/{eff_n} • <i>{html.escape(q_label)}</i></blockquote>"
            )

        end_msg = await _call_with_retry_after(
            lambda: bot.send_message(
                chat_id=chat_id,
                text=summary,
                parse_mode=ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("🔍 New Search", callback_data="srch:edit"), InlineKeyboardButton("❌ Close", callback_data="srch:cancel")]
                ]),
            )
        )
        track_ephemeral_msg(context, chat_id, getattr(end_msg, "message_id", None))
    except asyncio.CancelledError:
        outcome["outcome"] = "stopped"
        await delete_message_safe(status_msg)
    except Exception as e:
        outcome["outcome"] = "error"
        outcome["error"] = str(e)[:180]
        logger.exception(f"Search delivery error: {e}")
        await _edit_message_safe(
            status_msg,
            f"<blockquote>❌ Error: <code>{html.escape(str(e)[:250])}</code></blockquote>",
        )
    finally:
        finish_manual_status(
            chat_id,
            outcome=outcome["outcome"],
            done_ok=outcome["done_ok"],
            skipped=outcome["skipped"],
            videos_uploaded=outcome["videos_uploaded"],
            total_posts=len(posts),
            error=outcome["error"],
        )
        end_scrape(chat_id)


async def cmd_search(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Standalone /search command with full native IPS site filters."""
    message = update.effective_message
    user = update.effective_user
    if not message or not user:
        return

    chat_id = message.chat_id
    clear_awaiting_filter(context)
    if not is_chat_busy(chat_id):
        await cleanup_ephemeral_msg(context, chat_id)

    st = _default_state()
    context.user_data[_STATE_KEY] = st
    raw_args = " ".join(context.args or []).strip()
    if raw_args:
        await _run_search_query(message, context, chat_id, user.id, raw_args, is_new_text=True)
        return

    st["awaiting_query"] = True
    txt, kb = _build_setup_card(st, user.id)
    msg_out = await message.reply_text(txt, parse_mode=ParseMode.HTML, reply_markup=kb)
    st["menu_msg_id"] = getattr(msg_out, "message_id", None)
    track_ephemeral_msg(context, chat_id, st["menu_msg_id"])


async def try_handle_search_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    """Intercept chat text when /search card is waiting for a query."""
    st = context.user_data.get(_STATE_KEY)
    if not isinstance(st, dict) or not st.get("awaiting_query"):
        return False
    message = update.effective_message
    user = update.effective_user
    if not message or not user or not message.text:
        return False
    raw = message.text.strip()
    if not raw:
        return False
    await _run_search_query(message, context, message.chat_id, user.id, raw, is_new_text=True)
    return True


async def handle_search_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle all srch:* inline callbacks."""
    query = update.callback_query
    user = update.effective_user
    if not query or not user or not query.message:
        return
    data = query.data or ""
    chat_id = query.message.chat_id
    st = _get_state(context)

    if data == "srch:noop":
        await _answer_query_safe(query)
        return

    if data == "srch:cancel":
        st["awaiting_query"] = False
        await _answer_query_safe(query, "Closed")
        await delete_message_safe(query.message)
        return

    if data == "srch:edit":
        st["awaiting_query"] = True
        st["custom_start"] = None
        st["custom_end"] = None
        txt, kb = _build_setup_card(st, user.id)
        await _answer_query_safe(query)
        await _edit_message_safe(query, txt, reply_markup=kb)
        return

    if data.startswith("srch:tgl:"):
        field = data.split(":", 2)[2]
        if field == "site":
            cur_sk = st.get("site_key") if st.get("site_key") in SUPPORTED_SITES else "dropmms"
            nxt_sk = SUPPORTED_SITES[(SUPPORTED_SITES.index(cur_sk) + 1) % len(SUPPORTED_SITES)]
            st["site_key"] = nxt_sk
            st["node_ids"] = []
            st["forums_list"] = []
            st["forum_picker_page"] = 0
        elif field == "in":
            st["search_in"] = "all" if st["search_in"] == "titles" else "titles"
        elif field == "match":
            cur_m = st.get("match_mode") or "and"
            st["match_mode"] = _MATCH_CYCLE[(_MATCH_CYCLE.index(cur_m) + 1) % len(_MATCH_CYCLE)] if cur_m in _MATCH_CYCLE else "and"
        elif field == "sort":
            st["sortby"] = "relevancy" if st["sortby"] == "newest" else "newest"
        elif field == "date":
            st["custom_start"] = None
            st["custom_end"] = None
            cur = st.get("date_preset") or "all"
            nxt = _DATE_CYCLE[(_DATE_CYCLE.index(cur) + 1) % len(_DATE_CYCLE)] if cur in _DATE_CYCLE else "all"
            st["date_preset"] = nxt
        elif field == "new":
            st["new_only"] = not bool(st.get("new_only"))
        st["awaiting_query"] = True
        txt, kb = _build_setup_card(st, user.id)
        await _answer_query_safe(query)
        await _edit_message_safe(query, txt, reply_markup=kb)
        return

    if data.startswith("srch:forums:"):
        page = int(data.split(":", 2)[2] or 0)
        if not st.get("forums_list"):
            sk = st.get("site_key") if st.get("site_key") in SUPPORTED_SITES else "dropmms"
            try:
                st["forums_list"] = await asyncio.to_thread(get_usable_forums_for_site, sk)
            except Exception as e:
                await _answer_query_safe(query, f"Failed: {str(e)[:60]}", show_alert=True)
                return
        st["forum_picker_page"] = page
        txt, kb = _build_forum_picker(st)
        await _answer_query_safe(query)
        await _edit_message_safe(query, txt, reply_markup=kb)
        return

    if data.startswith("srch:ftgl:"):
        parts = data.split(":")
        fid = parts[2]
        page = int(parts[3]) if len(parts) > 3 else 0
        nids = list(st.get("node_ids") or [])
        if fid in nids:
            nids.remove(fid)
        else:
            nids.append(fid)
        st["node_ids"] = nids
        st["forum_picker_page"] = page
        txt, kb = _build_forum_picker(st)
        await _answer_query_safe(query)
        await _edit_message_safe(query, txt, reply_markup=kb)
        return

    if data == "srch:fclear":
        st["node_ids"] = []
        txt, kb = _build_forum_picker(st)
        await _answer_query_safe(query, "Whole Site")
        await _edit_message_safe(query, txt, reply_markup=kb)
        return

    if data.startswith("srch:rtry:"):
        act = data.split(":", 2)[2]
        if act == "and":
            st["match_mode"] = "and"
        elif act == "or":
            st["match_mode"] = "or"
        elif act == "body":
            st["search_in"] = "all"
        elif act == "nodate":
            st["date_preset"] = "all"
            st["custom_start"] = None
            st["custom_end"] = None
        elif act == "allposts":
            st["new_only"] = False
        q_raw = st.get("last_query") or ""
        if q_raw:
            await _answer_query_safe(query, "Retrying...")
            await _run_search_query(query, context, chat_id, user.id, q_raw, is_new_text=False)
        else:
            await _answer_query_safe(query)
        return

    if data.startswith("srch:pg:"):
        st["page"] = int(data.split(":", 2)[2] or 0)
        txt, kb = _build_preview_card(st)
        await _answer_query_safe(query)
        await _edit_message_safe(query, txt, reply_markup=kb)
        return

    if data.startswith("srch:pick:"):
        g_idx = int(data.split(":", 2)[2] or 0)
        results = st.get("results") or []
        if 0 <= g_idx < len(results):
            await _answer_query_safe(query, "Fetching selected post...")
            await _execute_search_delivery(context.bot, chat_id, user.id, [results[g_idx]], st, query.message, context)
            return
        await _answer_query_safe(query, "Post expired", show_alert=True)
        return

    if data.startswith("srch:run:"):
        arg = data.split(":", 2)[2]
        results = st.get("results") or []
        chosen = results if arg == "all" else results[: int(arg)]
        if not chosen:
            await _answer_query_safe(query, "No results", show_alert=True)
            return
        await _answer_query_safe(query, f"Starting ({len(chosen)} post(s))...")
        await _execute_search_delivery(context.bot, chat_id, user.id, chosen, st, query.message, context)
        return

    await _answer_query_safe(query)
