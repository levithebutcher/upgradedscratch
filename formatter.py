# formatter.py
# ---------------------------------------------------------------
# Yeh file Telegram message ka format banati hai.
#
# Mode 1 (Poster): Thumbnail + title + streaming link(s)
# Mode 2 (Direct): Future plan (abhi Mode 1 fallback)
# ---------------------------------------------------------------

import html
import logging
from config import MAX_LINKS_PER_POST

logger = logging.getLogger(__name__)

MAX_TELEGRAM_TEXT = 4096
TELEGRAM_SAFE_CHUNK = 3900
MAX_TELEGRAM_CAPTION = 1024


def split_html_chunks(text: str, max_len: int = TELEGRAM_SAFE_CHUNK) -> list[str]:
    """
    Lambi HTML message ko line boundaries par chunks mein split karein
    taaki har chunk <= 4096 chars rahe aur HTML tags na toot-ein.
    """
    if len(text) <= MAX_TELEGRAM_TEXT:
        return [text]

    chunks: list[str] = []
    current = ""
    for line in text.splitlines(keepends=True):
        if len(current) + len(line) > max_len:
            if current:
                chunks.append(current.rstrip("\n"))
                current = ""
            if len(line) > max_len:
                chunks.append(line[:max_len].rstrip("\n"))
                continue
        current += line
    if current:
        chunks.append(current.rstrip("\n"))
    return chunks or [text[:max_len]]


def format_short_caption(details: dict) -> str:
    """Detached photo delivery ke liye concise <= 1024 char caption banayein."""
    raw_title = details.get("title") or "Untitled"
    escaped = html.escape(raw_title)
    max_escaped = MAX_TELEGRAM_CAPTION - 32
    if len(escaped) > max_escaped:
        escaped = escaped[:max_escaped].rstrip() + "..."
    return f"🎬 <b>{escaped}</b>"


# ===============================================================
# MODE 1: POSTER (Thumbnail + Title + Streaming Links)
# ===============================================================

def format_poster(details: dict) -> str:
    """
    Mode 1 ka message format banayein.
    Input: get_post_details() ka return dict
    Output: HTML string (Telegram ke liye)
    """
    title = html.escape(details.get("title") or "Untitled")
    post_url = details.get("post_url") or ""
    provider = details.get("provider")
    links = (details.get("streaming_links") or [])[:MAX_LINKS_PER_POST]

    lines = [f"🎬 <b>{title}</b>", ""]

    if post_url:
        lines.append(f'🔗 <a href="{html.escape(post_url)}">Original Post</a>')
        lines.append("")

    if links:
        if provider:
            provider_display = _provider_display_name(provider)
            lines.append(f"<b>{provider_display}</b>")
        else:
            lines.append("🎥 <b>Streaming Links</b>")

        for i, link in enumerate(links, 1):
            escaped_link = html.escape(link[:3500])
            if len(links) == 1:
                lines.append(f"<code>{escaped_link}</code>")
            else:
                lines.append(f"{i}. <code>{escaped_link}</code>")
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
# MODE 2: DIRECT VIDEO (Future — abhi implement nahi hua)
# ===============================================================

def format_direct(details: dict) -> str:
    """
    Mode 2 ka format — FUTURE.
    Abhi yeh function sirf Mode 1 jaisa fallback return karta hai.
    """
    logger.info("Mode 2 (direct) abhi implement nahi hua — Mode 1 fallback use ho raha hai.")
    return format_poster(details)


# ===============================================================
# MAIN DISPATCHER
# ===============================================================

def format_post(details: dict, mode: str = "poster") -> str:
    """
    Mode ke hisaab se format return karein.
    mode: "poster" ya "direct"
    """
    if mode == "direct":
        return format_direct(details)
    return format_poster(details)
