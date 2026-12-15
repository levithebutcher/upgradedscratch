# formatter.py
# ---------------------------------------------------------------
# Yeh file Telegram message ka format banati hai.
#
# Mode 1 (Poster): Thumbnail + title + streaming link(s) — ABHI KAAM KARTA HAI
# Mode 2 (Direct): Direct video Telegram mein — FUTURE (comment mein plan)
# ---------------------------------------------------------------

import html
import logging
from config import MAX_LINKS_PER_POST

logger = logging.getLogger(__name__)

MAX_TELEGRAM_TEXT = 4096


# ===============================================================
# MODE 1: POSTER (Thumbnail + Title + Streaming Links)
# ===============================================================

def format_poster(details: dict) -> str:
    """
    Mode 1 ka message format banayein.
    Input: get_post_details() ka return dict
    Output: HTML string (Telegram ke liye, <= 4096 chars)
    """
    title = html.escape(details.get("title") or "Untitled")
    post_url = details.get("post_url") or ""
    provider = details.get("provider")
    links = (details.get("streaming_links") or [])[:MAX_LINKS_PER_POST]

    header_lines = [f"🎬 <b>{title}</b>", ""]
    if post_url:
        header_lines.append(f'🔗 <a href="{html.escape(post_url)}">Original Post</a>')
        header_lines.append("")

    link_lines = []
    if links:
        if provider:
            provider_display = _provider_display_name(provider)
            link_lines.append(f"🎥 <b>{provider_display}</b>")
        else:
            link_lines.append("🎥 <b>Streaming Links</b>")

        for i, link in enumerate(links, 1):
            if len(links) == 1:
                link_lines.append(f"<code>{html.escape(link)}</code>")
            else:
                link_lines.append(f"{i}. <code>{html.escape(link)}</code>")
    else:
        link_lines.append("❌ <b>Koi streaming link nahi mila</b>")

    # Telegram 4096-char limit exceed na ho
    lines = header_lines + link_lines
    result = "\n".join(lines)
    while len(result) > MAX_TELEGRAM_TEXT and len(link_lines) > 2:
        link_lines.pop()
        result = "\n".join(header_lines + link_lines)

    if len(result) > MAX_TELEGRAM_TEXT:
        result = result[: MAX_TELEGRAM_TEXT - 3] + "..."

    return result


def _provider_display_name(provider_key: str) -> str:
    """Provider key ko sundar naam mein badlein."""
    names = {
        "streamtape": "🎬 Streamtape",
        "streamfiles": "📥 Streamfiles",
        "vidara": "⚡ Vidara",
        "lplaygo": "▶️ LPlayGo",
    }
    return names.get(provider_key, f"🎥 {provider_key.capitalize()}")


# ===============================================================
# MODE 2: DIRECT VIDEO (Future — abhi implement nahi hua)
# ===============================================================

# ---------------------------------------------------------------
# MODE 2 (DIRECT VIDEO) — FUTURE REFERENCE / TODO
# ---------------------------------------------------------------
# Abhi yeh feature implement NAHI hua. Jab karna ho, neeche diye gaye steps follow karein:
#
# 1. Post page se direct MP4 URL nikaalna:
#    - Kuch posts mein direct .mp4 link hota hai (jaise tapeadsenjoyer.com wala).
#    - Woh link Telegram ke sendVideo se bheja ja sakta hai.
#    - Streaming pages (streamtape/vidara) se direct MP4 nikaalna complex hai —
#      unke HTML/JS mein MP4 URL hidden hota hai. Har site ka alag logic chahiye.
#
# 2. Agar direct MP4 mile:
#    - bot.send_video(chat_id, video=mp4_url, caption=title)
#
# 3. Agar direct MP4 na mile:
#    - Fallback: streaming link text ke roop mein bhej dein (Mode 1 jaisa).
#
# 4. Telegram Bot API limitation:
#    - sendVideo sirf direct MP4 (ya Telegram server par uploaded file) leta hai.
#    - Streaming HTML pages ko video ki tarah nahi bhej sakte.
#    - Bade videos (50MB+) Telegram Bot API se nahi bhej sakte (limit hai).
#
# 5. Colab par test karte waqt dhyan rakhein:
#    - Local Bot API server use karna padega agar bada video bhejna ho.
# ---------------------------------------------------------------

def format_direct(details: dict) -> str:
    """
    Mode 2 ka format — FUTURE.
    Abhi yeh function sirf Mode 1 jaisa fallback return karta hai.
    Jab direct video implement ho jaye, tab isse update karein.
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
