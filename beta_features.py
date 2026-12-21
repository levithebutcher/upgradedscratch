# beta_features.py
# ---------------------------------------------------------------
# Optional Telegram Bot API 10.5 Beta Features (ALL default OFF):
#   1. dm_topics         -> Topics in Private Chats (setMySettings + createForumTopic)
#   2. rich_messages     -> Structured GFM Markdown reports via sendRichMessage
#   3. streaming_drafts  -> Ephemeral live search previews via sendMessageDraft
#   4. ephemeral_replies -> Group private whispers via ephemeral_message_parameters
#
# Every helper fails soft and returns False/None so callers automatically
# fall back to the proven standard Bot API flow on any error or when OFF.
# ---------------------------------------------------------------

import html
import json
import logging
import time
from typing import Any

from telegram import Bot
from telegram.constants import ChatType, ParseMode

from storage import (
    get_beta_features,
    get_dm_topic_id,
    set_dm_topic_id,
)

logger = logging.getLogger(__name__)

BETA_FEATURE_META: tuple[tuple[str, str, str], ...] = (
    ("dm_topics", "🗂 DM Topics", "Separate Search / Status / Manual tabs in bot DM"),
    ("rich_messages", "📊 Rich Messages", "Markdown tables for /status reports (sendRichMessage)"),
    ("streaming_drafts", "⚡ Streaming Drafts", "Live draft preview while /search scans pages"),
    ("ephemeral_replies", "👁 Ephemeral Replies", "Group /status & /settings visible only to you"),
)

_DM_TOPIC_SPECS: dict[str, tuple[str, int]] = {
    "search": ("🔎 Search", 0x6FB9F0),
    "status": ("📊 Status & Logs", 0xFFD67E),
    "manual": ("🎬 Manual Jobs", 0x8EEE98),
}


def is_beta_enabled(key: str) -> bool:
    """Return True if the specified beta feature flag is currently ON."""
    return bool(get_beta_features().get(key, False))


def _serialize_markup(reply_markup: Any) -> str | None:
    if reply_markup is None:
        return None
    if hasattr(reply_markup, "to_dict"):
        return json.dumps(reply_markup.to_dict(), ensure_ascii=False)
    if isinstance(reply_markup, dict):
        return json.dumps(reply_markup, ensure_ascii=False)
    return None


async def toggle_dm_topics_setting(bot: Bot, enabled: bool) -> tuple[bool, str]:
    """Enable/disable forum topic mode in private chats via Bot API 10.5 setMySettings."""
    try:
        res = await bot.do_api_request(
            "setMySettings",
            api_kwargs={
                "has_topics_enabled": bool(enabled),
                "has_topic_sidebar": bool(enabled),
            },
        )
        return bool(res), "OK" if res else "Returned False"
    except Exception as e:
        logger.warning(f"setMySettings(has_topics_enabled={enabled}) failed: {e}")
        return False, str(e)[:140]


async def ensure_dm_topic(
    bot: Bot,
    chat_id: int | str,
    slot: str,
    *,
    chat_type: str | None = None,
    existing_thread_id: int | None = None,
) -> int | None:
    """
    Return the cached or newly created DM forum topic ID for slot ('search'|'status'|'manual').
    Never creates topics when dm_topics is OFF, in group chats, or if user is already in a topic.
    """
    if existing_thread_id:
        return existing_thread_id
    if not is_beta_enabled("dm_topics"):
        return None
    if chat_type is not None and chat_type != ChatType.PRIVATE:
        return None
    if slot not in _DM_TOPIC_SPECS:
        return None
    cached = get_dm_topic_id(chat_id, slot)
    if cached:
        return cached
    name, color = _DM_TOPIC_SPECS[slot]
    try:
        topic = await bot.create_forum_topic(chat_id=chat_id, name=name, icon_color=color)
        tid = int(getattr(topic, "message_thread_id", 0) or 0)
        if tid > 0:
            set_dm_topic_id(chat_id, slot, tid)
            return tid
    except Exception as e:
        logger.warning(f"create_forum_topic({slot}) failed for {chat_id}: {e}")
    return None


def _ephemeral_params_json(*, user_id: int | None = None, callback_query_id: str | None = None) -> str | None:
    if callback_query_id:
        return json.dumps({"callback_query_id": str(callback_query_id)})
    if user_id is not None:
        return json.dumps({"receiver_user_id": int(user_id)})
    return None


async def send_rich_message_safe(
    bot: Bot,
    chat_id: int | str,
    markdown_text: str,
    *,
    reply_markup: Any = None,
    message_thread_id: int | None = None,
    ephemeral_user_id: int | None = None,
    callback_query_id: str | None = None,
) -> bool:
    """Send a Bot API 10.5 Rich Message (GFM Markdown). Returns False on error so caller falls back."""
    if not markdown_text:
        return False
    kwargs: dict[str, Any] = {
        "rich_message": json.dumps({"markdown": markdown_text}, ensure_ascii=False),
    }
    if not callback_query_id:
        kwargs["chat_id"] = chat_id
    if message_thread_id:
        kwargs["message_thread_id"] = int(message_thread_id)
    mk = _serialize_markup(reply_markup)
    if mk:
        kwargs["reply_markup"] = mk
    eph = _ephemeral_params_json(user_id=ephemeral_user_id, callback_query_id=callback_query_id)
    if eph:
        kwargs["ephemeral_message_parameters"] = eph
    try:
        await bot.do_api_request("sendRichMessage", api_kwargs=kwargs)
        return True
    except Exception as e:
        logger.warning(f"sendRichMessage failed (falling back to HTML): {e}")
        return False


async def send_ephemeral_html_safe(
    bot: Bot,
    chat_id: int | str,
    html_text: str,
    *,
    user_id: int | None = None,
    callback_query_id: str | None = None,
    reply_markup: Any = None,
    message_thread_id: int | None = None,
    disable_web_page_preview: bool = True,
) -> bool:
    """Send an HTML ephemeral reply (visible only to target user). Returns False on error."""
    eph = _ephemeral_params_json(user_id=user_id, callback_query_id=callback_query_id)
    if not eph:
        return False
    kwargs: dict[str, Any] = {
        "text": html_text,
        "parse_mode": ParseMode.HTML,
        "ephemeral_message_parameters": eph,
        "disable_web_page_preview": disable_web_page_preview,
    }
    if not callback_query_id:
        kwargs["chat_id"] = chat_id
    if message_thread_id:
        kwargs["message_thread_id"] = int(message_thread_id)
    mk = _serialize_markup(reply_markup)
    if mk:
        kwargs["reply_markup"] = mk
    try:
        await bot.do_api_request("sendMessage", api_kwargs=kwargs)
        return True
    except Exception as e:
        logger.warning(f"Ephemeral sendMessage failed (falling back to normal reply): {e}")
        return False


def make_draft_id() -> int:
    """Generate a non-zero positive draft_id for sendMessageDraft."""
    return max(1, int(time.time() * 1000) & 0x7FFFFFFF)


async def stream_search_draft_safe(
    bot: Bot,
    chat_id: int,
    draft_id: int,
    text_html: str,
    *,
    message_thread_id: int | None = None,
) -> bool:
    """Stream an ephemeral draft preview in private chats via PTB send_message_draft."""
    if not is_beta_enabled("streaming_drafts"):
        return False
    try:
        await bot.send_message_draft(
            chat_id=int(chat_id),
            draft_id=int(draft_id),
            text=text_html[:4000],
            parse_mode=ParseMode.HTML,
            message_thread_id=int(message_thread_id) if message_thread_id else None,
        )
        return True
    except Exception as e:
        logger.debug(f"send_message_draft unavailable/failed: {e}")
        return False


def format_status_rich_markdown(
    *,
    polling_status: str,
    poll_interval_min: int,
    target_str: str | None,
    last_run_str: str,
    next_check_str: str,
    dropmms_cell: str,
    videmms_cell: str,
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
    if extra_bullets:
        parts.append("")
        for b in extra_bullets:
            parts.append(f"- {html.unescape(b)}")
    return "\n".join(parts)
