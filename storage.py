# storage.py
# ---------------------------------------------------------------
# Yeh file teen cheezein handle karti hai:
#   1. sent_posts.json    → polling mein duplicate posts rokne ke liye
#   2. user_settings.json → har user ka mode aur priority save karne ke liye
#   3. bot_state.json     → polling ON/OFF aur target chat persist karne ke liye
#
# Colab par Google Drive mount kiya ho toh DATA_DIR set karein (config.py mein),
# warna local folder mein files ban jayengi.
# ---------------------------------------------------------------

import os
import re
import copy
import json
import logging
from threading import Lock
from urllib.parse import urlparse
from datetime import datetime, timezone, timedelta

from config import (
    DATA_DIR,
    SENT_POSTS_FILE,
    USER_SETTINGS_FILE,
    BOT_STATE_FILE,
    DEFAULT_MODE,
    DEFAULT_PRIORITY,
)

logger = logging.getLogger(__name__)

# Thread safety ke liye lock (JobQueue aur message handler ek saath access kar sakte hain)
_lock = Lock()
_TOPIC_ID_RE = re.compile(r"/topic/(\d+)(?:-|/|$)", re.I)


# ===============================================================
# INTERNAL HELPERS
# ===============================================================

def _get_data_dir() -> str:
    """Data directory ka path return karein. Agar DATA_DIR set nahi hai toh current folder."""
    if DATA_DIR:
        os.makedirs(DATA_DIR, exist_ok=True)
        return DATA_DIR
    return os.path.dirname(os.path.abspath(__file__))


def _file_path(filename: str) -> str:
    """Kisi bhi file ka full path return karein."""
    return os.path.join(_get_data_dir(), filename)


def _load_json(filename: str, default):
    """JSON file load karein. Agar file nahi hai ya corrupt hai toh default return karein."""
    path = _file_path(filename)
    if not os.path.exists(path):
        return copy.deepcopy(default)
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(default, dict) and not isinstance(data, dict):
            logger.warning(f"Unexpected JSON structure in {filename}. Using default.")
            return copy.deepcopy(default)
        return data
    except (json.JSONDecodeError, OSError) as e:
        logger.warning(f"Could not load {filename}: {e}. Using default.")
        return copy.deepcopy(default)


def _save_json(filename: str, data) -> None:
    """JSON file save karein (atomic write ke saath)."""
    path = _file_path(filename)
    tmp_path = path + ".tmp"
    try:
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.replace(tmp_path, path)
    except OSError as e:
        logger.error(f"Could not save {filename}: {e}")
        try:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
        except OSError:
            pass


def _canonical_post_key(post_url: str) -> str:
    """Mirror-independent key banayein (taaki mirror badalne par duplicate na aaye)."""
    if post_url.startswith("topic:"):
        return post_url
    try:
        path = urlparse(post_url).path
    except Exception:
        path = post_url
    match = _TOPIC_ID_RE.search(path)
    if match:
        return f"topic:{match.group(1)}"
    return (path.rstrip("/") or post_url).lower()


# ===============================================================
# SENT POSTS (Polling ke liye)
# ===============================================================

def has_sent_posts_file() -> bool:
    """Check karein ki sent_posts.json pehle se exist karta hai ya nahi."""
    return os.path.isfile(_file_path(SENT_POSTS_FILE))


def load_sent_posts() -> dict:
    """sent_posts.json load karein."""
    with _lock:
        return _load_json(SENT_POSTS_FILE, {})


def is_post_sent(post_url: str) -> bool:
    """Check karein ki yeh post (kisi bhi mirror par) pehle bhej diya gaya hai ya nahi."""
    canonical = _canonical_post_key(post_url)
    with _lock:
        sent = _load_json(SENT_POSTS_FILE, {})
        if post_url in sent or canonical in sent:
            return True
        return any(_canonical_post_key(existing) == canonical for existing in sent)


def mark_post_sent(post_url: str, timestamp: str = None) -> None:
    """Post ko 'sent' mark karein (canonical key ke saath)."""
    if timestamp is None:
        ist = timezone(timedelta(hours=5, minutes=30))
        timestamp = datetime.now(ist).isoformat()

    canonical = _canonical_post_key(post_url)
    with _lock:
        sent = _load_json(SENT_POSTS_FILE, {})
        sent[canonical] = timestamp
        _cleanup_old_entries(sent)
        _save_json(SENT_POSTS_FILE, sent)


def get_sent_stats() -> tuple[int, int]:
    """Return (sent_today_ist_count, total_tracked_count) from sent_posts.json."""
    ist = timezone(timedelta(hours=5, minutes=30))
    today_d = datetime.now(ist).date()
    with _lock:
        sent = _load_json(SENT_POSTS_FILE, {})
        total = len(sent)
        today_count = 0
        for ts in sent.values():
            try:
                dt = datetime.fromisoformat(str(ts))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                if dt.astimezone(ist).date() == today_d:
                    today_count += 1
            except (ValueError, TypeError):
                continue
        return today_count, total


def _cleanup_old_entries(sent: dict, days: int = 30) -> None:
    """30 din se zyada purani entries hata dein (file size badhne se bachne ke liye)."""
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)
    to_remove = []
    for url, ts in sent.items():
        try:
            dt = datetime.fromisoformat(ts)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            if dt < cutoff:
                to_remove.append(url)
        except (ValueError, TypeError):
            to_remove.append(url)
    for url in to_remove:
        del sent[url]


# ===============================================================
# USER SETTINGS (Mode + Priority)
# ===============================================================

def _load_user_settings() -> dict:
    return _load_json(USER_SETTINGS_FILE, {})


def _save_user_settings(settings: dict) -> None:
    _save_json(USER_SETTINGS_FILE, settings)


def _normalize_priority(priority) -> list[str]:
    valid = set(DEFAULT_PRIORITY)
    cleaned: list[str] = []
    if isinstance(priority, list):
        for p in priority:
            if isinstance(p, str):
                p_low = p.lower().strip()
                if p_low in valid and p_low not in cleaned:
                    cleaned.append(p_low)
    for p in DEFAULT_PRIORITY:
        if p not in cleaned:
            cleaned.append(p)
    return cleaned


def get_user_settings(user_id: int | str) -> dict:
    """User ki settings return karein. Agar nahi hai toh defaults ke saath naya banayein."""
    with _lock:
        settings = _load_user_settings()
        key = str(user_id)
        changed = False
        if key not in settings or not isinstance(settings.get(key), dict):
            settings[key] = {
                "mode": DEFAULT_MODE,
                "priority": list(DEFAULT_PRIORITY),
            }
            changed = True

        user = settings[key]
        if user.get("mode") not in ("poster", "direct"):
            user["mode"] = DEFAULT_MODE
            changed = True

        normalized_prio = _normalize_priority(user.get("priority"))
        if user.get("priority") != normalized_prio:
            user["priority"] = normalized_prio
            changed = True

        if changed:
            _save_user_settings(settings)

        return {
            "mode": user["mode"],
            "priority": list(user["priority"]),
        }


def set_user_mode(user_id: int | str, mode: str) -> None:
    """User ka mode set karein ('poster' ya 'direct')."""
    if mode not in ("poster", "direct"):
        mode = DEFAULT_MODE
    with _lock:
        settings = _load_user_settings()
        key = str(user_id)
        if key not in settings or not isinstance(settings.get(key), dict):
            settings[key] = {"mode": DEFAULT_MODE, "priority": list(DEFAULT_PRIORITY)}
        settings[key]["mode"] = mode
        _save_user_settings(settings)


def set_user_priority(user_id: int | str, priority: list) -> None:
    """User ka priority order set karein."""
    normalized = _normalize_priority(priority)
    with _lock:
        settings = _load_user_settings()
        key = str(user_id)
        if key not in settings or not isinstance(settings.get(key), dict):
            settings[key] = {"mode": DEFAULT_MODE, "priority": list(DEFAULT_PRIORITY)}
        settings[key]["priority"] = normalized
        _save_user_settings(settings)


# ===============================================================
# BOT STATE (Polling persistence)
# ===============================================================

def _default_polling_state() -> dict:
    return {
        "enabled": False,
        "chat_id": "",
        "last_poll_at": "",
        "last_success_at": "",
        "last_new_count": 0,
        "last_duration_s": 0.0,
        "last_status": "",
        "last_error": "",
        "total_sent": 0,
    }


def _normalize_polling_dict(polling) -> dict:
    base = _default_polling_state()
    if not isinstance(polling, dict):
        return base
    base["enabled"] = bool(polling.get("enabled", False))
    base["chat_id"] = str(polling.get("chat_id", "") or "")
    base["last_poll_at"] = str(polling.get("last_poll_at", "") or "")
    base["last_success_at"] = str(polling.get("last_success_at", "") or "")
    try:
        base["last_new_count"] = int(polling.get("last_new_count", 0) or 0)
    except (ValueError, TypeError):
        base["last_new_count"] = 0
    try:
        base["last_duration_s"] = float(polling.get("last_duration_s", 0.0) or 0.0)
    except (ValueError, TypeError):
        base["last_duration_s"] = 0.0
    base["last_status"] = str(polling.get("last_status", "") or "")
    base["last_error"] = str(polling.get("last_error", "") or "")
    try:
        base["total_sent"] = int(polling.get("total_sent", 0) or 0)
    except (ValueError, TypeError):
        base["total_sent"] = 0
    return base


def get_polling_state() -> dict:
    """Saved polling state + telemetry return karein."""
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        return _normalize_polling_dict(state.get("polling"))


def set_polling_state(enabled: bool, chat_id: int | str | None = None) -> None:
    """Polling ON/OFF state aur target chat_id save karein (existing telemetry preserve karke)."""
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        polling = _normalize_polling_dict(state.get("polling"))
        polling["enabled"] = bool(enabled)
        if chat_id is not None:
            polling["chat_id"] = str(chat_id)
        state["polling"] = polling
        _save_json(BOT_STATE_FILE, state)


def record_poll_result(
    *,
    status: str,
    poll_started_iso: str,
    new_count: int = 0,
    duration_s: float = 0.0,
    error: str = "",
) -> dict:
    """Poll run ka result aur checkpoint save karein ('ok' ya 'error')."""
    ist = timezone(timedelta(hours=5, minutes=30))
    now_iso = datetime.now(ist).isoformat()
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        polling = _normalize_polling_dict(state.get("polling"))
        polling["last_status"] = status
        polling["last_duration_s"] = round(max(0.0, float(duration_s)), 2)
        if status == "ok":
            polling["last_poll_at"] = poll_started_iso
            polling["last_success_at"] = now_iso
            polling["last_new_count"] = int(new_count)
            polling["last_error"] = ""
            polling["total_sent"] = int(polling["total_sent"]) + max(0, int(new_count))
        else:
            polling["last_error"] = str(error or "")[:250]
        state["polling"] = polling
        _save_json(BOT_STATE_FILE, state)
        return dict(polling)
