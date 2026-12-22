# state_backup.py
# ---------------------------------------------------------------
# Pinned-message state backup/restore for Colab restart survival.
# Stores compact zlib+base64 JSON (polling toggles, watchlist,
# recent sent post keys) in ONE pinned message in General topic.
# ---------------------------------------------------------------

import base64
import hashlib
import json
import logging
import zlib

from telegram.error import BadRequest

from config import POLL_FORUM_CHAT_ID
from storage import (
    export_backup_state,
    get_polling_state,
    import_backup_state,
    set_state_backup_meta,
)

logger = logging.getLogger(__name__)

_HEADER = "BUTCHER_STATE_V1:"
_MAX_MSG_LEN = 3900
_last_synced_hash: str = ""


def _resolve_backup_chat_id() -> int | None:
    raw = str(POLL_FORUM_CHAT_ID or "").strip()
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def _encode_payload(payload: dict) -> str:
    raw = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    comp = zlib.compress(raw, level=9)
    b64 = base64.b64encode(comp).decode("ascii")
    return f"<code>{_HEADER}{b64}</code>"


def _decode_payload(text: str | None) -> dict | None:
    if not text or _HEADER not in text:
        return None
    try:
        after = text.split(_HEADER, 1)[1]
        b64 = after.split("<", 1)[0].split()[0].strip()
        raw = zlib.decompress(base64.b64decode(b64))
        data = json.loads(raw.decode("utf-8"))
        return data if isinstance(data, dict) else None
    except Exception as e:
        logger.debug(f"Pinned state decode failed: {e}")
        return None


def _fit_payload(payload: dict) -> tuple[str, str]:
    """Ensure encoded message fits inside Telegram's 4096-char limit by trimming oldest sent keys if needed."""
    candidate = dict(payload)
    sent_keys = list(candidate.get("sent") or [])
    while True:
        candidate["sent"] = sent_keys
        msg = _encode_payload(candidate)
        if len(msg) <= _MAX_MSG_LEN or not sent_keys:
            digest = hashlib.sha1(msg.encode("utf-8")).hexdigest()[:16]
            return msg, digest
        # Drop oldest 25% of sent keys to stay compact
        drop = max(1, len(sent_keys) // 4)
        sent_keys = sent_keys[drop:]


async def restore_state_from_pinned(bot) -> bool:
    """Restore polling toggles, watchlist, and recent sent keys from General's pinned message."""
    global _last_synced_hash
    chat_id = _resolve_backup_chat_id()
    if not chat_id:
        return False
    try:
        chat = await bot.get_chat(chat_id)
        pinned = getattr(chat, "pinned_message", None)
        if not pinned:
            return False
        raw_text = getattr(pinned, "text", None) or getattr(pinned, "caption", None)
        data = _decode_payload(raw_text)
        if not data:
            return False
        restored = import_backup_state(data)
        set_state_backup_meta(msg_id=int(pinned.message_id))
        if raw_text:
            _last_synced_hash = hashlib.sha1(raw_text.encode("utf-8")).hexdigest()[:16]
        logger.info(
            "♻️ Restored state backup from pinned msg %s (merged=%d item(s)).",
            pinned.message_id,
            restored,
        )
        return True
    except Exception as e:
        logger.debug(f"Pinned state restore skipped: {e}")
        return False


async def sync_state_to_pinned(bot, *, force: bool = False) -> bool:
    """Edit/create ONE pinned backup message in General topic when state changes."""
    global _last_synced_hash
    chat_id = _resolve_backup_chat_id()
    if not chat_id:
        return False
    try:
        payload = export_backup_state(max_sent=120)
        body, digest = _fit_payload(payload)
        if not force and digest == _last_synced_hash:
            return True

        pstate = get_polling_state()
        msg_id = int(pstate.get("backup_msg_id") or 0)
        if msg_id > 0:
            try:
                await bot.edit_message_text(
                    chat_id=chat_id,
                    message_id=msg_id,
                    text=body,
                    parse_mode="HTML",
                    disable_web_page_preview=True,
                )
                _last_synced_hash = digest
                return True
            except BadRequest as e:
                if "not modified" in str(e).lower():
                    _last_synced_hash = digest
                    return True
                logger.debug(f"Pinned state edit failed ({msg_id}): {e}")
            except Exception as e:
                logger.debug(f"Pinned state edit error ({msg_id}): {e}")

        sent = await bot.send_message(
            chat_id=chat_id,
            text=body,
            parse_mode="HTML",
            disable_web_page_preview=True,
        )
        set_state_backup_meta(msg_id=int(sent.message_id))
        try:
            await bot.pin_chat_message(
                chat_id=chat_id,
                message_id=sent.message_id,
                disable_notification=True,
            )
        except Exception as pin_err:
            logger.debug(f"Could not pin state backup msg in {chat_id}: {pin_err}")
        _last_synced_hash = digest
        logger.info("📌 Synced state backup to pinned message %s.", sent.message_id)
        return True
    except Exception as e:
        logger.warning(f"State backup sync failed: {e}")
        return False
