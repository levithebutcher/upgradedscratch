# keyboards.py
# ---------------------------------------------------------------
# Telegram InlineKeyboardMarkup factories (/forums, filter menu, presets, settings, stop/cancel).
# Sabhi callback_data strings <= 64 bytes limit ke andar rakhi gayi hain.
# ---------------------------------------------------------------

from telegram import InlineKeyboardButton, InlineKeyboardMarkup


def _short_label(text: str, max_len: int = 24) -> str:
    cleaned = " ".join((text or "").split())
    if len(cleaned) <= max_len:
        return cleaned
    return cleaned[: max_len - 1].rstrip() + "…"


def build_site_picker_keyboard(sites: tuple[tuple[str, str], ...]) -> InlineKeyboardMarkup:
    """Site picker shown on /forums (single row for <=3 sites, balanced 2-col grid for 4+)."""
    buttons = [
        InlineKeyboardButton(f"🌐 {label}", callback_data=f"fsite:{key}:0")
        for key, label in sites
    ]
    if len(buttons) >= 4:
        rows = [buttons[i : i + 2] for i in range(0, len(buttons), 2)]
    else:
        rows = [buttons]
    rows.append([InlineKeyboardButton("❌ Cancel", callback_data="fcancel")])
    return InlineKeyboardMarkup(rows)


def build_forum_picker_keyboard(
    forums: list[dict],
    page: int = 0,
    page_size: int = 8,
    *,
    site_key: str = "dropmms",
    show_sites_back: bool = False,
) -> tuple[InlineKeyboardMarkup, int, int]:
    """Paginated usable video forums keyboard return karein: (markup, page, total_pages)."""
    total_pages = max(1, (len(forums) + page_size - 1) // page_size)
    page = max(0, min(page, total_pages - 1))
    start = page * page_size
    slice_items = forums[start : start + page_size]

    rows: list[list[InlineKeyboardButton]] = []
    for i in range(0, len(slice_items), 2):
        row = []
        for item in slice_items[i : i + 2]:
            label = f"🎬 {_short_label(item['title'], 22)}"
            row.append(InlineKeyboardButton(label, callback_data=f"fs:{item['id']}"))
        rows.append(row)

    if total_pages > 1:
        nav_row = []
        if page > 0:
            nav_row.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"fsite:{site_key}:{page - 1}"))
        nav_row.append(InlineKeyboardButton(f"📄 {page + 1}/{total_pages}", callback_data="noop"))
        if page < total_pages - 1:
            nav_row.append(InlineKeyboardButton("Next ➡️", callback_data=f"fsite:{site_key}:{page + 1}"))
        rows.append(nav_row)

    footer = []
    if show_sites_back:
        footer.append(InlineKeyboardButton("🔙 Sites", callback_data="fsites"))
    footer.append(InlineKeyboardButton("❌ Cancel", callback_data="fcancel"))
    rows.append(footer)
    return InlineKeyboardMarkup(rows), page, total_pages


def build_filter_menu_keyboard(forum_id: str, include_back: bool = True) -> InlineKeyboardMarkup:
    rows = [
        [
            InlineKeyboardButton("🔍 Search", callback_data=f"fm:{forum_id}:search"),
            InlineKeyboardButton("🔢 Latest N", callback_data=f"fm:{forum_id}:latestn"),
        ],
        [
            InlineKeyboardButton("📅 Today", callback_data=f"fm:{forum_id}:today_menu"),
            InlineKeyboardButton("🗓️ Date Range", callback_data=f"fm:{forum_id}:drange"),
        ],
    ]
    footer = []
    if include_back:
        footer.append(InlineKeyboardButton("🔙 Forums", callback_data="fp:0"))
    footer.append(InlineKeyboardButton("❌ Cancel", callback_data="fcancel"))
    rows.append(footer)
    return InlineKeyboardMarkup(rows)


def build_search_keyboard(forum_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🔙 Back", callback_data=f"fs:{forum_id}"),
            InlineKeyboardButton("❌ Cancel", callback_data="fcancel"),
        ],
    ])


def build_latest_n_keyboard(forum_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("⚡ Latest 5", callback_data=f"fq:{forum_id}:n_5"),
            InlineKeyboardButton("🔢 Latest 24", callback_data=f"fq:{forum_id}:n_24"),
        ],
        [
            InlineKeyboardButton("🔙 Back", callback_data=f"fs:{forum_id}"),
            InlineKeyboardButton("❌ Cancel", callback_data="fcancel"),
        ],
    ])


def build_today_keyboard(forum_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("⏱️ Last Hour", callback_data=f"fq:{forum_id}:rel_1h"),
            InlineKeyboardButton("⏱️ Last 24h", callback_data=f"fq:{forum_id}:rel_24h"),
        ],
        [
            InlineKeyboardButton("🔙 Back", callback_data=f"fs:{forum_id}"),
            InlineKeyboardButton("❌ Cancel", callback_data="fcancel"),
        ],
    ])


def build_date_range_keyboard(forum_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("Last 3 Days", callback_data=f"fq:{forum_id}:dr_3d"),
            InlineKeyboardButton("Last 7 Days", callback_data=f"fq:{forum_id}:dr_7d"),
        ],
        [
            InlineKeyboardButton("🔙 Back", callback_data=f"fs:{forum_id}"),
            InlineKeyboardButton("❌ Cancel", callback_data="fcancel"),
        ],
    ])


def build_stop_keyboard(callback_data: str = "fstop") -> InlineKeyboardMarkup:
    skip_cb = "pskip" if callback_data == "pstop" else "fskip"
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("⏭ Skip", callback_data=skip_cb),
            InlineKeyboardButton("🛑 Stop", callback_data=callback_data),
        ],
    ])


def build_resume_job_keyboard(chat_id: int | str) -> InlineKeyboardMarkup:
    cid = str(chat_id)
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("▶️ Resume (Zero Rescan)", callback_data=f"fresume:{cid}"),
            InlineKeyboardButton("🗑️ Discard", callback_data=f"fdiscard:{cid}"),
        ],
    ])


def build_conflict_resume_keyboard(chat_id: int | str, remaining: int, total: int) -> InlineKeyboardMarkup:
    cid = str(chat_id)
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(f"▶️ Resume Remaining ({remaining})", callback_data=f"fresume:{cid}")],
        [
            InlineKeyboardButton(f"🔄 Start Fresh ({total})", callback_data=f"ffresh:{cid}"),
            InlineKeyboardButton("❌ Cancel", callback_data="fcancel"),
        ],
    ])


def build_settings_keyboard(
    mode: str,
    top_provider: str,
    *,
    is_admin_user: bool = False,
    polling_on: bool = False,
    jobqueue_ok: bool = True,
) -> InlineKeyboardMarkup:
    mode_label = "🎬 Mode: Poster ⇄" if mode == "poster" else "📥 Mode: Direct ⇄"
    rows: list[list[InlineKeyboardButton]] = [
        [InlineKeyboardButton(mode_label, callback_data="stg:mode")],
        [InlineKeyboardButton(f"🎯 Priority: #{1} {top_provider}", callback_data="stg:prio:0")],
    ]
    if is_admin_user and jobqueue_ok:
        poll_label = "📡 Polling: ON" if polling_on else "📡 Polling: OFF"
        rows.append([
            InlineKeyboardButton(poll_label, callback_data="stg:poll_toggle"),
            InlineKeyboardButton("🌐 Polling Setup", callback_data="stg:poll_menu"),
        ])
        rows.append([
            InlineKeyboardButton("📍 This Chat", callback_data="stg:poll_here"),
            InlineKeyboardButton("📣 Set Channel/Group", callback_data="stg:poll_set_target"),
        ])
    rows.append([InlineKeyboardButton("❌ Close", callback_data="stg:close")])
    return InlineKeyboardMarkup(rows)


def build_priority_keyboard(
    providers: list[str],
    top_provider: str,
    page: int = 0,
    page_size: int = 10,
) -> tuple[InlineKeyboardMarkup, int, int]:
    total_pages = max(1, (len(providers) + page_size - 1) // page_size)
    page = max(0, min(page, total_pages - 1))
    start = page * page_size
    slice_items = providers[start : start + page_size]

    rows: list[list[InlineKeyboardButton]] = []
    for i in range(0, len(slice_items), 2):
        row = []
        for p in slice_items[i : i + 2]:
            label = f"✅ {p}" if p == top_provider else p
            row.append(InlineKeyboardButton(label, callback_data=f"stg:p:{p}"))
        rows.append(row)

    if total_pages > 1:
        nav_row = []
        if page > 0:
            nav_row.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"stg:prio:{page - 1}"))
        nav_row.append(InlineKeyboardButton(f"📄 {page + 1}/{total_pages}", callback_data="noop"))
        if page < total_pages - 1:
            nav_row.append(InlineKeyboardButton("Next ➡️", callback_data=f"stg:prio:{page + 1}"))
        rows.append(nav_row)

    rows.append([
        InlineKeyboardButton("↺ Reset", callback_data="stg:prio_reset"),
        InlineKeyboardButton("🔙 Back", callback_data="stg:main"),
        InlineKeyboardButton("❌ Close", callback_data="stg:close"),
    ])
    return InlineKeyboardMarkup(rows), page, total_pages


def build_polling_keyboard(
    polling_on: bool,
    *,
    scope: str = "site",
    site_states: list[tuple[str, str, bool]] | None = None,
    wl_summary: tuple[int, int] | None = None,
) -> InlineKeyboardMarkup:
    on_label = "✅ Polling ON" if polling_on else "🟢 Turn ON"
    off_label = "✅ Polling OFF" if not polling_on else "🔴 Turn OFF"
    scope_label = "🌐 Scope: Whole Site" if scope == "site" else "📂 Scope: Single Forum"
    rows: list[list[InlineKeyboardButton]] = [
        [
            InlineKeyboardButton(on_label, callback_data="stg:poll_on"),
            InlineKeyboardButton(off_label, callback_data="stg:poll_off"),
        ],
        [InlineKeyboardButton(scope_label, callback_data="stg:poll_scope")],
    ]
    if site_states:
        site_btns = [
            InlineKeyboardButton(
                f"{'🟢' if is_on else '🔴'} {label}",
                callback_data=f"stg:psite:{sk}",
            )
            for sk, label, is_on in site_states
        ]
        for i in range(0, len(site_btns), 2):
            rows.append(site_btns[i : i + 2])
    if wl_summary is not None:
        wl_on, wl_tot = wl_summary
        rows.append([
            InlineKeyboardButton(
                f"⚙️ Watchlist Sites ({wl_on}/{wl_tot})",
                callback_data="stg:wl_sites",
            )
        ])
    rows.extend([
        [
            InlineKeyboardButton("📍 This Chat", callback_data="stg:poll_here"),
            InlineKeyboardButton("📣 Set Channel/Group", callback_data="stg:poll_set_target"),
        ],
        [
            InlineKeyboardButton("🔙 Settings", callback_data="stg:main"),
            InlineKeyboardButton("❌ Close", callback_data="stg:close"),
        ],
    ])
    return InlineKeyboardMarkup(rows)


def build_watchlist_polling_keyboard(
    wl_states: list[tuple[str, str, bool]],
) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    btns = [
        InlineKeyboardButton(f"{'🟢' if is_on else '🔴'} {label}", callback_data=f"stg:wlsite:{sk}")
        for sk, label, is_on in wl_states
    ]
    for i in range(0, len(btns), 2):
        rows.append(btns[i : i + 2])
    rows.append([
        InlineKeyboardButton("✅ All ON", callback_data="stg:wlall:1"),
        InlineKeyboardButton("❌ All OFF", callback_data="stg:wlall:0"),
    ])
    rows.append([
        InlineKeyboardButton("🔙 Back", callback_data="stg:poll_menu"),
        InlineKeyboardButton("❌ Close", callback_data="stg:close"),
    ])
    return InlineKeyboardMarkup(rows)


def build_poll_target_prompt_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🔙 Back", callback_data="stg:poll_menu"),
            InlineKeyboardButton("❌ Cancel", callback_data="stg:close"),
        ],
    ])
