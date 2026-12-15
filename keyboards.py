# keyboards.py
# ---------------------------------------------------------------
# Telegram InlineKeyboardMarkup factories (/forums, filter menu, presets, stop/cancel).
# Sabhi callback_data strings <= 64 bytes limit ke andar rakhi gayi hain.
# ---------------------------------------------------------------

from telegram import InlineKeyboardButton, InlineKeyboardMarkup


def _short_label(text: str, max_len: int = 24) -> str:
    cleaned = " ".join((text or "").split())
    if len(cleaned) <= max_len:
        return cleaned
    return cleaned[: max_len - 1].rstrip() + "…"


def build_start_menu_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📂 Browse Usable Forums", callback_data="fp:0")],
    ])


def build_forum_picker_keyboard(
    forums: list[dict],
    page: int = 0,
    page_size: int = 8,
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
            nav_row.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"fp:{page - 1}"))
        nav_row.append(InlineKeyboardButton(f"📄 {page + 1}/{total_pages}", callback_data="noop"))
        if page < total_pages - 1:
            nav_row.append(InlineKeyboardButton("Next ➡️", callback_data=f"fp:{page + 1}"))
        rows.append(nav_row)

    rows.append([InlineKeyboardButton("❌ Cancel", callback_data="fcancel")])
    return InlineKeyboardMarkup(rows), page, total_pages


def build_filter_menu_keyboard(forum_id: str, include_back: bool = True) -> InlineKeyboardMarkup:
    rows = [
        [
            InlineKeyboardButton("⚡ Latest 5", callback_data=f"fm:{forum_id}:latest5"),
            InlineKeyboardButton("🔢 Latest N", callback_data=f"fm:{forum_id}:latestn"),
        ],
        [
            InlineKeyboardButton("📅 Today (Aaj)", callback_data=f"fm:{forum_id}:today"),
            InlineKeyboardButton("⏱️ Last X Hours", callback_data=f"fm:{forum_id}:rel"),
        ],
        [
            InlineKeyboardButton("🕒 Time Range", callback_data=f"fm:{forum_id}:trange"),
            InlineKeyboardButton("🗓️ Date Range", callback_data=f"fm:{forum_id}:drange"),
        ],
    ]
    footer = []
    if include_back:
        footer.append(InlineKeyboardButton("🔙 Forums List", callback_data="fp:0"))
    footer.append(InlineKeyboardButton("❌ Cancel", callback_data="fcancel"))
    rows.append(footer)
    return InlineKeyboardMarkup(rows)


def build_latest_n_keyboard(forum_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("3", callback_data=f"fq:{forum_id}:n_3"),
            InlineKeyboardButton("5", callback_data=f"fq:{forum_id}:n_5"),
            InlineKeyboardButton("10", callback_data=f"fq:{forum_id}:n_10"),
        ],
        [
            InlineKeyboardButton("15", callback_data=f"fq:{forum_id}:n_15"),
            InlineKeyboardButton("20", callback_data=f"fq:{forum_id}:n_20"),
            InlineKeyboardButton("25", callback_data=f"fq:{forum_id}:n_25"),
        ],
        [
            InlineKeyboardButton("🔙 Back", callback_data=f"fs:{forum_id}"),
            InlineKeyboardButton("❌ Cancel", callback_data="fcancel"),
        ],
    ])


def build_relative_time_keyboard(forum_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("30 Mins", callback_data=f"fq:{forum_id}:rel_30m"),
            InlineKeyboardButton("2 Hours", callback_data=f"fq:{forum_id}:rel_2h"),
            InlineKeyboardButton("6 Hours", callback_data=f"fq:{forum_id}:rel_6h"),
        ],
        [
            InlineKeyboardButton("12 Hours", callback_data=f"fq:{forum_id}:rel_12h"),
            InlineKeyboardButton("24 Hours", callback_data=f"fq:{forum_id}:rel_24h"),
        ],
        [
            InlineKeyboardButton("🔙 Back", callback_data=f"fs:{forum_id}"),
            InlineKeyboardButton("❌ Cancel", callback_data="fcancel"),
        ],
    ])


def build_time_range_keyboard(forum_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🌅 6AM–12PM", callback_data=f"fq:{forum_id}:tr_6_12"),
            InlineKeyboardButton("☀️ 12PM–6PM", callback_data=f"fq:{forum_id}:tr_12_18"),
        ],
        [
            InlineKeyboardButton("🌆 6PM–12AM", callback_data=f"fq:{forum_id}:tr_18_24"),
            InlineKeyboardButton("🕙 10AM–6PM", callback_data=f"fq:{forum_id}:tr_10_18"),
        ],
        [
            InlineKeyboardButton("🔙 Back", callback_data=f"fs:{forum_id}"),
            InlineKeyboardButton("❌ Cancel", callback_data="fcancel"),
        ],
    ])


def build_date_range_keyboard(forum_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("Yesterday", callback_data=f"fq:{forum_id}:dr_yday"),
            InlineKeyboardButton("Last 3 Days", callback_data=f"fq:{forum_id}:dr_3d"),
            InlineKeyboardButton("Last 7 Days", callback_data=f"fq:{forum_id}:dr_7d"),
        ],
        [
            InlineKeyboardButton("🔙 Back", callback_data=f"fs:{forum_id}"),
            InlineKeyboardButton("❌ Cancel", callback_data="fcancel"),
        ],
    ])


def build_stop_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🛑 Stop", callback_data="fstop")],
    ])
