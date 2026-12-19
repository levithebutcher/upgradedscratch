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
    POLL_SCOPE,
)

logger = logging.getLogger(__name__)

# Thread safety ke liye lock (JobQueue aur message handler ek saath access kar sakte hain)
_lock = Lock()
_TOPIC_ID_RE = re.compile(r"/topic/(\d+)(?:-|/|$)", re.I)
_sent_cache: dict | None = None


def _sent_file_sig(path: str) -> tuple[int, int] | None:
    """Return (mtime_ns, size) for cache validation, or None if missing."""
    try:
        st = os.stat(path)
        return (int(st.st_mtime_ns), int(st.st_size))
    except OSError:
        return None


def _build_sent_keys(sent: dict) -> set[str]:
    keys: set[str] = set()
    for existing in sent:
        keys.add(existing)
        keys.add(_canonical_post_key(existing))
    return keys


def _load_sent_cached() -> tuple[dict, set[str]]:
    """Load sent_posts.json using mtime+size validation to avoid repeated Drive JSON reads."""
    global _sent_cache
    path = _file_path(SENT_POSTS_FILE)
    sig = _sent_file_sig(path)
    if (
        sig is not None
        and _sent_cache is not None
        and _sent_cache["path"] == path
        and _sent_cache["sig"] == sig
    ):
        return _sent_cache["data"], _sent_cache["keys"]
    data = _load_json(SENT_POSTS_FILE, {})
    keys = _build_sent_keys(data)
    sig_after = _sent_file_sig(path)
    if sig_after is not None:
        _sent_cache = {"path": path, "sig": sig_after, "data": data, "keys": keys}
    else:
        _sent_cache = None
    return data, keys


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


def is_post_sent(post_url: str) -> bool:
    """Check karein ki yeh post (kisi bhi mirror par) pehle bhej diya gaya hai ya nahi."""
    canonical = _canonical_post_key(post_url)
    with _lock:
        sent, keys = _load_sent_cached()
        return post_url in sent or canonical in keys


def mark_post_sent(post_url: str, timestamp: str = None) -> None:
    """Post ko 'sent' mark karein (canonical key ke saath)."""
    global _sent_cache
    if timestamp is None:
        ist = timezone(timedelta(hours=5, minutes=30))
        timestamp = datetime.now(ist).isoformat()

    canonical = _canonical_post_key(post_url)
    with _lock:
        sent_cur, _ = _load_sent_cached()
        sent = dict(sent_cur)
        sent[canonical] = timestamp
        _cleanup_old_entries(sent)
        _save_json(SENT_POSTS_FILE, sent)
        path = _file_path(SENT_POSTS_FILE)
        sig_after = _sent_file_sig(path)
        if sig_after is not None:
            _sent_cache = {
                "path": path,
                "sig": sig_after,
                "data": sent,
                "keys": _build_sent_keys(sent),
            }
        else:
            _sent_cache = None


def get_sent_stats() -> tuple[int, int]:
    """Return (sent_today_ist_count, total_tracked_count) from sent_posts.json."""
    ist = timezone(timedelta(hours=5, minutes=30))
    today_d = datetime.now(ist).date()
    with _lock:
        sent, _ = _load_sent_cached()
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


def get_recent_searches(user_id: int | str, max_items: int = 4) -> list[str]:
    """User ki recent /search queries return karein (newest first)."""
    with _lock:
        settings = _load_user_settings()
        user = settings.get(str(user_id))
        if not isinstance(user, dict):
            return []
        raw = user.get("recent_searches")
        if not isinstance(raw, list):
            return []
        out: list[str] = []
        for item in raw:
            if isinstance(item, str):
                cleaned = " ".join(item.split()).strip()
                if cleaned and cleaned not in out:
                    out.append(cleaned)
            if len(out) >= max_items:
                break
        return out


def add_recent_search(user_id: int | str, query: str, max_items: int = 4) -> None:
    """User ki recent search query save karein (deduped, capped, Drive-safe atomic)."""
    cleaned = " ".join((query or "").split()).strip()
    if not cleaned:
        return
    cleaned = cleaned[:90]
    with _lock:
        settings = _load_user_settings()
        key = str(user_id)
        if key not in settings or not isinstance(settings.get(key), dict):
            settings[key] = {"mode": DEFAULT_MODE, "priority": list(DEFAULT_PRIORITY)}
        existing = settings[key].get("recent_searches")
        items = [x for x in existing if isinstance(x, str)] if isinstance(existing, list) else []
        deduped = [cleaned] + [x for x in items if x.lower() != cleaned.lower()]
        settings[key]["recent_searches"] = deduped[:max_items]
        _save_user_settings(settings)


# ===============================================================
# BOT STATE (Polling persistence)
# ===============================================================

def _default_polling_state() -> dict:
    return {
        "enabled": False,
        "chat_id": "",
        "last_env_target": "",
        "scope": POLL_SCOPE,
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
    base["last_env_target"] = str(polling.get("last_env_target", "") or "")
    raw_scope = str(polling.get("scope", POLL_SCOPE) or POLL_SCOPE).strip().lower()
    base["scope"] = raw_scope if raw_scope in ("site", "single") else POLL_SCOPE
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


def set_polling_scope(scope: str) -> str:
    """Polling scope ('site' ya 'single') persist karein aur saved value return karein."""
    norm = "single" if str(scope or "").strip().lower() == "single" else "site"
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        polling = _normalize_polling_dict(state.get("polling"))
        polling["scope"] = norm
        state["polling"] = polling
        _save_json(BOT_STATE_FILE, state)
    return norm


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


def sync_env_polling_target(env_target: str) -> str | None:
    """
    Agar .env / Colab POLL_TARGET_CHAT_ID explicitly badla gaya ho toh Drive bot_state.json
    ka chat_id startup par update karein (lekin manual UI changes tab tak preserve rahein jab tak env na badle).
    """
    clean_env = (env_target or "").strip()
    if not clean_env:
        return None
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        polling = _normalize_polling_dict(state.get("polling"))
        if clean_env != polling.get("last_env_target"):
            polling["chat_id"] = clean_env
            polling["last_env_target"] = clean_env
            state["polling"] = polling
            _save_json(BOT_STATE_FILE, state)
            return clean_env
    return None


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


# ===============================================================
# MANUAL SCRAPE JOB CHECKPOINTS (Zero-Rescan Crash Resume)
# ===============================================================

def _canonical_forum_key(forum_url: str) -> str:
    try:
        path = urlparse(forum_url or "").path
    except Exception:
        path = forum_url or ""
    path = re.sub(r"/page/\d+/?$", "/", path).rstrip("/").lower()
    return path or (forum_url or "").strip().lower()


def serialize_manual_posts(posts: list[dict]) -> list[dict]:
    """Filtered post dicts ko compact Drive-storable entries mein convert karein."""
    items: list[dict] = []
    seen_keys: set[str] = set()
    for p in posts or []:
        u = str(p.get("url") or "").strip()
        if not u:
            continue
        ckey = _canonical_post_key(u)
        if ckey in seen_keys:
            continue
        seen_keys.add(ckey)
        dt_val = p.get("dt_ist")
        dt_iso = dt_val.isoformat() if hasattr(dt_val, "isoformat") else (p.get("dt_iso") or None)
        items.append({
            "url": u,
            "title": str(p.get("title") or ""),
            "dt_iso": dt_iso,
            "is_pinned": bool(p.get("is_pinned", False)),
        })
    return items


def restore_manual_job_posts(job: dict | None) -> list[dict]:
    """Saved manual checkpoint entries ko runtime post dicts mein convert karein."""
    if not isinstance(job, dict):
        return []
    from time_filters import parse_iso_to_ist

    restored: list[dict] = []
    for entry in job.get("pending") or []:
        if not isinstance(entry, dict) or not entry.get("url"):
            continue
        restored.append({
            "url": entry["url"],
            "title": entry.get("title") or "",
            "dt_ist": parse_iso_to_ist(entry.get("dt_iso")),
            "is_pinned": bool(entry.get("is_pinned", False)),
        })
    return restored


def save_manual_job_checkpoint(
    chat_id: int | str,
    *,
    user_id: int,
    forum: dict,
    filter_spec_dict: dict,
    mode: str,
    posts: list[dict],
) -> dict:
    """Persist scanned /forums queue on Drive (DATA_DIR) so restarts resume with zero rescan."""
    ist = timezone(timedelta(hours=5, minutes=30))
    now_iso = datetime.now(ist).isoformat()
    pending = serialize_manual_posts(posts)
    ckey = str(chat_id)
    entry = {
        "chat_id": ckey,
        "user_id": int(user_id),
        "forum": {
            "id": str(forum.get("id") or ""),
            "title": str(forum.get("title") or "Forum"),
            "url": str(forum.get("url") or ""),
            "forum_key": _canonical_forum_key(str(forum.get("url") or "")),
        },
        "filter_spec": dict(filter_spec_dict or {}),
        "mode": str(mode or "poster"),
        "started_at": now_iso,
        "updated_at": now_iso,
        "total": len(pending),
        "done_count": 0,
        "pending": pending,
    }
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        jobs = state.get("manual_jobs")
        if not isinstance(jobs, dict):
            jobs = {}
        jobs[ckey] = entry
        state["manual_jobs"] = jobs
        _save_json(BOT_STATE_FILE, state)
    return entry


def mark_manual_job_post_done(
    chat_id: int | str,
    post_url: str,
    *,
    succeeded: bool = True,
) -> dict | None:
    """Remove completed/permanently-skipped post from pending list on Drive."""
    ckey = str(chat_id)
    target_topic = _canonical_post_key(post_url or "")
    ist = timezone(timedelta(hours=5, minutes=30))
    now_iso = datetime.now(ist).isoformat()
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        jobs = state.get("manual_jobs")
        if not isinstance(jobs, dict) or ckey not in jobs or not isinstance(jobs[ckey], dict):
            return None
        job = jobs[ckey]
        old_pending = job.get("pending") or []
        new_pending = [p for p in old_pending if _canonical_post_key(p.get("url", "")) != target_topic]
        if len(new_pending) == len(old_pending):
            return dict(job)
        if succeeded:
            job["done_count"] = int(job.get("done_count", 0) or 0) + 1
        job["updated_at"] = now_iso
        if not new_pending:
            jobs.pop(ckey, None)
            result = None
        else:
            job["pending"] = new_pending
            jobs[ckey] = job
            result = dict(job)
        state["manual_jobs"] = jobs
        _save_json(BOT_STATE_FILE, state)
        return result


def get_manual_job(chat_id: int | str) -> dict | None:
    """Return interrupted/unfinished /forums job for chat_id if pending posts exist."""
    ckey = str(chat_id)
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        jobs = state.get("manual_jobs")
        if not isinstance(jobs, dict):
            return None
        job = jobs.get(ckey)
        if not isinstance(job, dict) or not job.get("pending"):
            return None
        return copy.deepcopy(job)


def list_manual_jobs() -> list[dict]:
    """List all unfinished /forums jobs persisted in BOT_STATE_FILE."""
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        jobs = state.get("manual_jobs")
        if not isinstance(jobs, dict):
            return []
        return [
            copy.deepcopy(j)
            for j in jobs.values()
            if isinstance(j, dict) and j.get("pending")
        ]


def clear_manual_job(chat_id: int | str) -> bool:
    """Delete saved manual checkpoint for chat_id."""
    ckey = str(chat_id)
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        jobs = state.get("manual_jobs")
        if not isinstance(jobs, dict) or ckey not in jobs:
            return False
        jobs.pop(ckey, None)
        state["manual_jobs"] = jobs
        _save_json(BOT_STATE_FILE, state)
        return True
