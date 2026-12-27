# rich_messages.py
# ---------------------------------------------------------------
# Permanent Telegram Bot API 10.5 Rich Messages helper (GFM Markdown)
# with clean fail-soft fallback to standard HTML sendMessage.
# ---------------------------------------------------------------

import html
import json
import logging
import re
from typing import Any

from telegram import Bot

logger = logging.getLogger(__name__)


def _serialize_markup(reply_markup: Any) -> str | None:
    if reply_markup is None:
        return None
    if hasattr(reply_markup, "to_dict"):
        return json.dumps(reply_markup.to_dict(), ensure_ascii=False)
    if isinstance(reply_markup, dict):
        return json.dumps(reply_markup, ensure_ascii=False)
    return None


async def send_rich_message_with_id(
    bot: Bot,
    chat_id: int | str,
    markdown_text: str,
    *,
    reply_markup: Any = None,
    message_thread_id: int | None = None,
) -> tuple[bool, int | None]:
    """Send a Bot API 10.5 Rich Message (GFM Markdown). Returns (ok, message_id)."""
    if not markdown_text:
        return False, None
    kwargs: dict[str, Any] = {
        "chat_id": chat_id,
        "rich_message": json.dumps({"markdown": markdown_text}, ensure_ascii=False),
    }
    if message_thread_id:
        kwargs["message_thread_id"] = int(message_thread_id)
    mk = _serialize_markup(reply_markup)
    if mk:
        kwargs["reply_markup"] = mk
    try:
        res = await bot.do_api_request("sendRichMessage", api_kwargs=kwargs)
        mid = res.get("message_id") if isinstance(res, dict) else getattr(res, "message_id", None)
        return True, int(mid) if mid else None
    except Exception as e:
        logger.warning(f"sendRichMessage failed (falling back to HTML): {e}")
        return False, None


async def send_rich_message_safe(
    bot: Bot,
    chat_id: int | str,
    markdown_text: str,
    *,
    reply_markup: Any = None,
    message_thread_id: int | None = None,
) -> bool:
    """Send a Bot API 10.5 Rich Message (GFM Markdown). Returns False on error for HTML fallback."""
    ok, _ = await send_rich_message_with_id(
        bot,
        chat_id,
        markdown_text,
        reply_markup=reply_markup,
        message_thread_id=message_thread_id,
    )
    return ok


def format_status_rich_markdown(
    *,
    polling_status: str,
    poll_interval_min: int,
    target_str: str | None,
    last_run_str: str,
    next_check_str: str,
    dropmms_cell: str,
    videmms_cell: str,
    mmstown_cell: str | None = None,
    extra_site_rows: list[tuple[str, str]] | None = None,
    today_sent: int,
    total_tracked: int,
    extra_bullets: list[str] | None = None,
) -> str:
    """Render clean GFM Markdown report for Bot API 10.5 sendRichMessage."""
    parts = [
        "### 📡 ButcherScraper Status",
        "",
        "| Field | Value |",
        "| --- | --- |",
        f"| **Polling** | `{polling_status}` (every `{poll_interval_min}m`) |",
    ]
    if target_str:
        parts.append(f"| **Target** | `{target_str}` |")
    parts.extend([
        f"| **Last Run** | {last_run_str} |",
        f"| **Next Check** | {next_check_str} |",
        f"| **Tracked** | `{today_sent}` today • `{total_tracked}` total |",
        "",
        "| Site | Last Result |",
        "| --- | --- |",
        f"| **DropMMS** | {dropmms_cell} |",
        f"| **VideMMS24** | {videmms_cell} |",
    ])
    if mmstown_cell is not None:
        parts.append(f"| **MMSTown** | {mmstown_cell} |")
    for label, cell in (extra_site_rows or []):
        parts.append(f"| **{label}** | {cell} |")
    if extra_bullets:
        parts.append("")
        for b in extra_bullets:
            parts.append(f"- {html.unescape(b)}")
    return "\n".join(parts)


def _escape_md_cell(val: Any) -> str:
    """Escape GFM Markdown special characters inside table cells / inline labels."""
    s = str(val or "")
    for ch in ("\\", "|", "`", "[", "]", "*"):
        s = s.replace(ch, f"\\{ch}")
    return s


SITE_SHORT_CODES: dict[str, tuple[str, str]] = {
    "hornysapiens": ("🔥HS", "hs"),
    "viralxxxporn": ("🔞VX", "vx"),
    "xvideo": ("🎬XV", "xv"),
    "leakedzone": ("💧LZ", "lz"),
    "ripcams": ("📹RC", "rc"),
    "thotchicks": ("🎀TC", "tc"),
    "livecamrips": ("🎥LC", "lc"),
    "lexotic": ("💎LX", "lx"),
}

SHORT_TO_SITE_KEY: dict[str, str] = {code: sk for sk, (_, code) in SITE_SHORT_CODES.items()}


def group_watchlist_items(items: list[dict]) -> list[dict]:
    """Group followed watchlist entries by normalized model label so one model takes one row."""
    groups: list[dict] = []
    by_key: dict[str, dict] = {}
    for it in items or []:
        lbl = str(it.get("label") or "Model").strip()
        norm = re.sub(r"[^a-z0-9]+", "", lbl.lower()) or lbl.lower()
        grp = by_key.get(norm)
        if grp is None:
            grp = {"label": lbl, "entries": [], "total_count": 0}
            by_key[norm] = grp
            groups.append(grp)
        grp["entries"].append(it)
        cnt_v = it.get("post_count")
        if isinstance(cnt_v, int) and cnt_v > 0:
            grp["total_count"] += cnt_v
    return groups


def format_watchlist_rich_markdown(
    title: str,
    site_counts: list[tuple[str, int]],
    items: list[dict],
) -> str:
    """Build compact 3-column Bot API 10.5 Rich Message markdown grouped by model."""
    groups = group_watchlist_items(items)
    parts = [f"### {_escape_md_cell(title)}"]
    if groups:
        parts.append("")
        parts.append("| # • Model | Sites | Cnt |")
        parts.append("| :--- | :--- | :---: |")
        for i, grp in enumerate(groups[:25], 1):
            lbl = _escape_md_cell((grp.get("label") or "Model")[:20])
            badges: list[str] = []
            for it in grp["entries"]:
                sk = str(it.get("site_key") or "")
                badge = SITE_SHORT_CODES.get(sk, (sk[:2].upper() or "WEB", ""))[0]
                url = str(it.get("url") or "").strip().replace(")", "%29").replace("(", "%28")
                if url.startswith(("http://", "https://")):
                    badges.append(f"[{badge}]({url})")
                else:
                    badges.append(badge)
            sites_cell = " • ".join(badges)
            cnt_val = grp.get("total_count") or 0
            cnt_str = str(cnt_val) if cnt_val > 0 else "-"
            parts.append(f"| {i}. **{lbl}** | {sites_cell} | {cnt_str} |")
        if len(groups) > 25:
            parts.append(f"\n_+{len(groups) - 25} more_")
        parts.extend([
            "",
            "`Cmds:` `1 3` / `1-3` / `1 lc` / `name` (poll) • `all` • `del 1 3` / `del 1 lc` • `cancel` _(60s)_",
        ])
    else:
        parts.append("")
        parts.append("_No followed models yet._")
    return "\n".join(parts)
