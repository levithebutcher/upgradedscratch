# formatter.py
# ---------------------------------------------------------------
# Yeh file Telegram post cards ka minimal & premium HTML format banati hai:
#   - Quoted header: Title, Date, Time (IST), Short Forum Name
#   - Clickable Original Post link
#   - Single link: direct monospace tap-to-copy
#   - Multiple links: native Telegram <blockquote expandable> (saare links, no limit)
# ---------------------------------------------------------------

import html
import logging
import re
from config import MAX_LINKS_PER_POST

logger = logging.getLogger(__name__)

MAX_TELEGRAM_TEXT = 4096
TELEGRAM_SAFE_CHUNK = 3850
MAX_TELEGRAM_CAPTION = 1024


def _update_blockquote_state(line: str, open_tag: str | None) -> str | None:
    """Line ke andar open/close <blockquote> tags track karein."""
    pos = 0
    state = open_tag
    while pos < len(line):
        next_exp = line.find("<blockquote expandable>", pos)
        next_blk = line.find("<blockquote>", pos)
        next_cls = line.find("</blockquote>", pos)

        candidates = []
        if next_exp != -1:
            candidates.append((next_exp, "exp", "<blockquote expandable>"))
        if next_blk != -1:
            candidates.append((next_blk, "blk", "<blockquote>"))
        if next_cls != -1:
            candidates.append((next_cls, "cls", None))

        if not candidates:
            break
        idx, kind, tag = min(candidates, key=lambda x: x[0])
        if kind in ("exp", "blk"):
            state = tag
            pos = idx + len(tag)
        else:
            state = None
            pos = idx + len("</blockquote>")
    return state


def split_html_chunks(text: str, max_len: int = TELEGRAM_SAFE_CHUNK) -> list[str]:
    """
    Lambi HTML message ko line boundaries par chunks mein split karein.
    Agar chunk ke beech mein <blockquote> ya <blockquote expandable> khula ho,
    toh chunk end par close aur next chunk start par reopen karta hai.
    """
    if len(text) <= MAX_TELEGRAM_TEXT:
        return [text]

    chunks: list[str] = []
    current = ""
    open_tag: str | None = None

    for line in text.splitlines():
        candidate_line = line
        reserve = len("\n</blockquote>") if open_tag else 0
        sep = "\n" if current else ""

        if current and (len(current) + len(sep) + len(candidate_line) + reserve) > max_len:
            chunk = current
            if open_tag:
                chunk += "\n</blockquote>"
            chunks.append(chunk)
            current = f"{open_tag}\n" if open_tag else ""
            sep = ""

        if not current and len(candidate_line) + reserve > max_len:
            candidate_line = candidate_line[: max_len - reserve]

        current = f"{current}{sep}{candidate_line}" if current else candidate_line
        open_tag = _update_blockquote_state(candidate_line, open_tag)

    if current:
        if open_tag:
            current += "\n</blockquote>"
        chunks.append(current)

    return chunks or [text[:max_len]]


def _format_header_quote(details: dict, max_total_len: int | None = None) -> str:
    """Title, date, time (IST), aur short forum name ko quoted text mein format karein."""
    raw_title = details.get("title") or "Untitled"
    date_str = details.get("date_str")
    time_str = details.get("time_str")
    forum_name = details.get("forum_name")

    if (not date_str or not time_str) and details.get("dt_ist"):
        dt = details["dt_ist"]
        date_str = date_str or dt.strftime("%d %b %Y")
        time_str = time_str or (dt.strftime("%I:%M %p").lstrip("0") + " IST")

    meta_lines: list[str] = []
    if date_str and time_str:
        meta_lines.append(f"📅 {html.escape(date_str)}  •  🕒 {html.escape(time_str)}")
    elif date_str:
        meta_lines.append(f"📅 {html.escape(date_str)}")
    if forum_name:
        meta_lines.append(f"📂 {html.escape(forum_name)}")

    title_esc = html.escape(raw_title)
    if max_total_len is not None:
        meta_len = sum(len(l) + 1 for l in meta_lines)
        overhead = len("<blockquote>🎬 <b></b></blockquote>\n") + meta_len
        allowed_title = max(24, max_total_len - overhead)
        if len(title_esc) > allowed_title:
            title_esc = re.sub(r"&[a-zA-Z0-9#]*$", "", title_esc[: allowed_title - 3]).rstrip() + "..."

    quote_lines = [f"🎬 <b>{title_esc}</b>"] + meta_lines
    return "<blockquote>" + "\n".join(quote_lines) + "</blockquote>"


def format_short_caption(details: dict) -> str:
    """Detached photo delivery ke liye <= 1024 char quoted header caption banayein."""
    return _format_header_quote(details, max_total_len=MAX_TELEGRAM_CAPTION)


# ===============================================================
# MODE 1: POSTER (Thumbnail + Quoted Header + Expandable Links)
# ===============================================================

def format_poster(details: dict) -> str:
    """
    Premium & minimal post card banayein.
    Multi-section topic hone par har video sub-title aur uske links alag section mein dikhte hain.
    Single link: direct monospace code block.
    Multiple links: saare links native <blockquote expandable> mein.
    """
    post_url = details.get("post_url") or ""
    provider = details.get("provider")
    links = list(details.get("streaming_links") or [])
    video_sections = list(details.get("video_sections") or [])
    if MAX_LINKS_PER_POST and MAX_LINKS_PER_POST > 0:
        links = links[:MAX_LINKS_PER_POST]

    lines = [_format_header_quote(details), ""]

    if post_url:
        lines.append(f'🔗 <a href="{html.escape(post_url)}">Original Post</a>')
        lines.append("")

    if len(video_sections) >= 2:
        for idx, sec in enumerate(video_sections, 1):
            sec_title = html.escape((sec.get("title") or f"Video {idx}")[:140])
            sec_prov_key = sec.get("provider")
            sec_prov = _provider_display_name(sec_prov_key) if sec_prov_key else "🎥 Streaming"
            sec_links = list(sec.get("links") or [])
            if MAX_LINKS_PER_POST and MAX_LINKS_PER_POST > 0:
                sec_links = sec_links[:MAX_LINKS_PER_POST]
            if not sec_links:
                continue
            if len(sec_links) == 1:
                lines.append(f"<b>{idx}. {sec_title}</b>  •  {sec_prov}")
                lines.append(f"<code>{html.escape(sec_links[0][:3500])}</code>")
            else:
                lines.append(f"<b>{idx}. {sec_title}</b>  •  {sec_prov} ({len(sec_links)} Links)")
                link_rows = [
                    f"{j}. <code>{html.escape(link[:3500])}</code>"
                    for j, link in enumerate(sec_links, 1)
                ]
                lines.append("<blockquote expandable>" + "\n".join(link_rows) + "</blockquote>")
            if idx < len(video_sections):
                lines.append("")
    elif links:
        provider_display = _provider_display_name(provider) if provider else "🎥 Streaming Links"
        if len(links) == 1:
            lines.append(f"<b>{provider_display}</b>")
            lines.append(f"<code>{html.escape(links[0][:3500])}</code>")
        else:
            lines.append(f"<b>{provider_display}</b> ({len(links)} Links)")
            link_rows = [
                f"{i}. <code>{html.escape(link[:3500])}</code>"
                for i, link in enumerate(links, 1)
            ]
            lines.append("<blockquote expandable>" + "\n".join(link_rows) + "</blockquote>")
    else:
        lines.append("❌ <b>Koi streaming link nahi mila</b>")

    return "\n".join(lines)


def _provider_display_name(provider_key: str) -> str:
    """Provider key ko sundar naam mein badlein."""
    names = {
        "streamtape": "🎬 Streamtape",
        "streamfiles": "📥 Streamfiles",
        "vidara": "⚡ Vidara",
        "lplaygo": "▶️ LPlayGo",
        "doodstream": "🎥 Doodstream",
        "streamwish": "✨ Streamwish",
        "filelions": "🦁 Filelions",
        "abstream": "📺 ABStream",
        "uqload": "⚡ Uqload",
        "streamcash": "💸 Streamcash",
        "dropload": "📦 Dropload",
        "mixdrop": "💧 Mixdrop",
        "streamruby": "💎 Streamruby",
        "cloudfam": "☁️ Cloudfam",
        "direct_mp4": "🎞️ Direct MP4",
    }
    return names.get(provider_key, f"🎥 {provider_key.capitalize()}")


# ===============================================================
# MODE 2: DIRECT VIDEO (Handled via media_engine.direct_runner)
# ===============================================================

def format_direct(details: dict) -> str:
    """Text fallback agar direct video mode mein link card formatter call ho."""
    return format_poster(details)


# ===============================================================
# MAIN DISPATCHER
# ===============================================================

def format_post(details: dict, mode: str = "poster") -> str:
    """Mode ke hisaab se format return karein."""
    if mode == "direct":
        return format_direct(details)
    return format_poster(details)
