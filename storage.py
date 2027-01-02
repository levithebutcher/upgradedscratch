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

import atexit
import os
import re
import copy
import json
import logging
from threading import Event, Lock, Thread
from urllib.parse import urlparse
from datetime import datetime, timezone, timedelta

from config import (
    DATA_DIR,
    MONGODB_URI,
    MONGODB_DB_NAME,
    SENT_POSTS_FILE,
    SENT_FINGERPRINTS_FILE,
    WATCHLIST_FINGERPRINTS_FILE,
    USER_SETTINGS_FILE,
    BOT_STATE_FILE,
    DEFAULT_MODE,
    DEFAULT_PRIORITY,
    POLL_SCOPE,
    DESIBABE_MIRROR_DOMAINS,
    DESIHUB_MIRROR_DOMAINS,
    DESIJUGAR_MIRROR_DOMAINS,
    MMSBEE_MIRROR_DOMAINS,
    MMSMAZA_MIRROR_DOMAINS,
    MMSTOWN_MIRROR_DOMAINS,
    OMAAL63_MIRROR_DOMAINS,
    VIDEMMS_MIRROR_DOMAINS,
)

logger = logging.getLogger(__name__)

# Thread safety ke liye lock (JobQueue aur message handler ek saath access kar sakte hain)
_lock = Lock()
_TOPIC_ID_RE = re.compile(r"/topic/(\d+)(?:-|/|$)", re.I)
_sent_cache: dict | None = None
_fp_cache: dict | None = None
_MAX_FP_TITLES = 2500
_MAX_FP_MEDIA_IDS = 8000

_TITLE_PREFIX_NOISE_RE = re.compile(
    r"^(?:update[sd]?|new|exclusive|hot|leaked|latest|repost|re-post)\b[\s:|\-~•]+",
    re.I,
)
_TITLE_TAG_NOISE_RE = re.compile(
    r"\b(?:1080p|720p|480p|360p|2160p|4k|fhd|uhd|hd|sd|hevc|x264|x265|h264|h265|mp4|mkv|ppvs?|full\s+video)\b",
    re.I,
)
_MEDIA_ID_RULES = (
    ("streamtape", (
        "streamtape", "strtape", "shavetape", "streamta.pe", "streamta.site", "tapecontent",
        "strcloud", "strtpe", "adblockstrtape", "stape", "tpead.net", "advertape",
        "gettapeads.com", "advtpe.com", "streamtapeadblock",
    ),
     re.compile(r"/(?:v|e|f)/([A-Za-z0-9_-]{6,})")),
    ("vidara", ("vidara", "gasobni", "pioqthn", "sufgbva"),
     re.compile(r"/(?:v|e|d)/([A-Za-z0-9_-]{6,})")),
    ("streamfiles", ("streamfiles", "streamfile"),
     re.compile(r"/([A-Za-z0-9_-]{6,})(?:\.html?)?(?:$|[/?#])")),
    ("lplaygo", ("lplaygo", "luplaylu", "iplaygo", "luluvid", "luluvdo", "luluvideo", "lulustream", "lulust.com", "732eg54de642sa.sbs", "d00ds.site"),
     re.compile(r"/(?:e|d|v)?/?([A-Za-z0-9_-]{6,})(?:$|[/?#])")),
    ("doodstream", ("dood", "ds2play", "d000d", "d0000d", "do0od", "doodstream", "myvidplay"),
     re.compile(r"/(?:d|e)/([A-Za-z0-9_-]{6,})")),
    ("mixdrop", ("mixdrop", "mdzsmutpcvykb"),
     re.compile(r"/(?:e|f)/([A-Za-z0-9_-]{6,})")),
    ("filelions", ("filelions", "vidhide", "callistanise", "dhtpre"),
     re.compile(r"/(?:v|d|f|embed)/([A-Za-z0-9_-]{6,})")),
    ("streamwish", ("streamwish", "flaswish", "awish", "swish", "strwish"),
     re.compile(r"/(?:e|f|d)/([A-Za-z0-9_-]{6,})")),
    ("dropload", ("dropload",),
     re.compile(r"/(?:e|d)?/?([A-Za-z0-9_-]{6,})(?:\.html?)?(?:$|[/?#])")),
    ("uqload", ("uqload",),
     re.compile(r"/(?:embed-)?([A-Za-z0-9_-]{6,})(?:\.html?)?(?:$|[/?#])")),
    ("streamruby", ("streamruby",),
     re.compile(r"/(?:e|d)?/?([A-Za-z0-9_-]{6,})(?:\.html?)?(?:$|[/?#])")),
)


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


_mongo_client = None
_mongo_coll = None
_mongo_init_attempted = False
_mongo_hydrated: set[str] = set()
_mongo_pending_lock = Lock()
_mongo_pending: dict[str, str] = {}
_mongo_wake = Event()
_mongo_worker_started = False


def _get_mongo_collection():
    """Lazily initialize MongoDB kv_store collection when MONGODB_URI is configured."""
    global _mongo_client, _mongo_coll, _mongo_init_attempted
    if _mongo_coll is not None:
        return _mongo_coll
    if _mongo_init_attempted or not MONGODB_URI:
        return None
    _mongo_init_attempted = True
    try:
        from pymongo import MongoClient
        _mongo_client = MongoClient(MONGODB_URI, serverSelectionTimeoutMS=8000)
        _mongo_client.admin.command("ping")
        _mongo_coll = _mongo_client[MONGODB_DB_NAME]["kv_store"]
        logger.info("MongoDB connected (%s.kv_store).", MONGODB_DB_NAME)
        return _mongo_coll
    except Exception as e:
        logger.warning("MongoDB unavailable, falling back to local JSON: %s", e)
        _mongo_client = None
        _mongo_coll = None
        return None


def _write_local_json_atomic(path: str, data) -> None:
    tmp_path = path + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp_path, path)


def _mongo_upsert_payload(filename: str, payload: str) -> bool:
    coll = _get_mongo_collection()
    if coll is None:
        return False
    try:
        coll.update_one(
            {"_id": filename},
            {"$set": {"json_str": payload, "updated_at": datetime.now(timezone.utc).isoformat()}},
            upsert=True,
        )
        return True
    except Exception as e:
        logger.warning("MongoDB save failed for %s: %s", filename, e)
        return False


def _mongo_upsert(filename: str, data) -> bool:
    return _mongo_upsert_payload(filename, json.dumps(data, ensure_ascii=False))


def _flush_mongo_pending() -> None:
    with _mongo_pending_lock:
        if not _mongo_pending:
            return
        batch = dict(_mongo_pending)
        _mongo_pending.clear()
    for fname, payload in batch.items():
        _mongo_upsert_payload(fname, payload)


def _mongo_sync_worker() -> None:
    import time as _time
    while True:
        _mongo_wake.wait(timeout=5.0)
        _mongo_wake.clear()
        # Coalesce rapid bursts (e.g., 57 watchlist health updates) into 1 upload
        _time.sleep(1.5)
        _flush_mongo_pending()


def _schedule_mongo_upsert(filename: str, data) -> None:
    global _mongo_worker_started
    payload = json.dumps(data, ensure_ascii=False)
    with _mongo_pending_lock:
        _mongo_pending[filename] = payload
        if not _mongo_worker_started:
            _mongo_worker_started = True
            t = Thread(target=_mongo_sync_worker, name="mongo-sync", daemon=True)
            t.start()
            atexit.register(_flush_mongo_pending)
    _mongo_wake.set()


def _load_json(filename: str, default):
    """JSON file load karein (MongoDB-backed jab MONGODB_URI set ho, local mirror cache ke saath)."""
    path = _file_path(filename)
    coll = _get_mongo_collection()
    if coll is not None and filename not in _mongo_hydrated:
        try:
            doc = coll.find_one({"_id": filename})
            if doc is not None:
                if isinstance(doc.get("json_str"), str):
                    data = json.loads(doc["json_str"])
                elif "data" in doc:
                    data = doc["data"]
                else:
                    data = copy.deepcopy(default)
                if isinstance(default, dict) and not isinstance(data, dict):
                    data = copy.deepcopy(default)
                try:
                    _write_local_json_atomic(path, data)
                except OSError:
                    pass
                _mongo_hydrated.add(filename)
                return data
            # Not in MongoDB yet -> auto-migrate local JSON file if present
            if os.path.exists(path):
                with open(path, "r", encoding="utf-8") as f:
                    local_data = json.load(f)
                if isinstance(default, dict) and not isinstance(local_data, dict):
                    local_data = copy.deepcopy(default)
                if local_data:
                    _mongo_upsert(filename, local_data)
                    logger.info("Auto-migrated %s -> MongoDB.", filename)
                _mongo_hydrated.add(filename)
                return local_data
            _mongo_hydrated.add(filename)
            return copy.deepcopy(default)
        except Exception as e:
            logger.warning("MongoDB load failed for %s, using local file: %s", filename, e)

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
    """JSON file save karein (atomic local write + MongoDB sync jab configured ho)."""
    path = _file_path(filename)
    try:
        _write_local_json_atomic(path, data)
    except OSError as e:
        logger.error(f"Could not save {filename}: {e}")
        tmp_path = path + ".tmp"
        try:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
        except OSError:
            pass
    if MONGODB_URI:
        _mongo_hydrated.add(filename)
        _schedule_mongo_upsert(filename, data)


def _is_videmms_url(url: str) -> bool:
    try:
        host = (urlparse(url).hostname or "").lower().rstrip(".")
    except Exception:
        return False
    return any(host == d or host.endswith("." + d) for d in VIDEMMS_MIRROR_DOMAINS)


def _is_mmstown_url(url: str) -> bool:
    try:
        host = (urlparse(url).hostname or "").lower().rstrip(".")
    except Exception:
        return False
    return any(host == d or host.endswith("." + d) for d in MMSTOWN_MIRROR_DOMAINS)


def _is_mmsbee_url(url: str) -> bool:
    try:
        host = (urlparse(url).hostname or "").lower().rstrip(".")
    except Exception:
        return False
    return any(host == d or host.endswith("." + d) for d in MMSBEE_MIRROR_DOMAINS)


def _next_site_prefix(url: str) -> str:
    try:
        host = (urlparse(url).hostname or "").lower().rstrip(".")
    except Exception:
        return ""
    if any(host == d or host.endswith("." + d) for d in DESIHUB_MIRROR_DOMAINS):
        return "desihub"
    if any(host == d or host.endswith("." + d) for d in DESIBABE_MIRROR_DOMAINS):
        return "desibabe"
    if any(host == d or host.endswith("." + d) for d in MMSMAZA_MIRROR_DOMAINS):
        return "mmsmaza"
    if any(host == d or host.endswith("." + d) for d in DESIJUGAR_MIRROR_DOMAINS):
        return "desijugar"
    if any(host == d or host.endswith("." + d) for d in OMAAL63_MIRROR_DOMAINS):
        return "omaal63"
    return ""


_WATCHLIST_KEY_DOMAINS = (
    ("hornysapiens", ("hornysapiens.com",)),
    ("viralxxxporn", ("viralxxxporn.com",)),
    ("xvideo", ("x-video.tube",)),
    ("leakedzone", ("leakedzone.com",)),
    ("ripcams", ("ripcams.com",)),
    ("thotchicks", ("thotchicks.com",)),
)


def _watchlist_site_prefix(url: str) -> str:
    try:
        host = (urlparse(url).hostname or "").lower().rstrip(".")
    except Exception:
        return ""
    for sk, doms in _WATCHLIST_KEY_DOMAINS:
        if any(host == d or host.endswith("." + d) for d in doms):
            return sk
    return ""


def _canonical_post_key(post_url: str) -> str:
    """Mirror-independent canonical key for every supported site (including watchlist)."""
    raw = str(post_url or "").strip()
    if raw.startswith("wl:"):
        parts = raw.split(":", 2)
        if len(parts) == 3 and parts[2].startswith(("http://", "https://")):
            sk = parts[1].strip().lower()
            inner = urlparse(parts[2]).path.rstrip("/").lower()
            return f"wl:{sk}:{inner or parts[2].lower()}"
        return raw.lower()
    if raw.startswith((
        "topic:", "videmms:topic:", "mmstown:topic:",
        "mmsbee:", "desihub:", "desibabe:",
        "mmsmaza:", "desijugar:", "omaal63:",
    )):
        return raw
    try:
        parsed = urlparse(raw)
        path = parsed.path or ""
        query = parsed.query or ""
    except Exception:
        parsed = None
        path = raw
        query = ""

    next_pref = _next_site_prefix(raw)
    if next_pref:
        slug = path.strip("/").lower()
        if slug.startswith("post/"):
            slug = slug[5:]
        return f"{next_pref}:{slug or raw.lower()}"

    wl_pref = _watchlist_site_prefix(raw)
    if wl_pref:
        slug = path.strip("/").lower()
        return f"{wl_pref}:{slug or raw.lower()}"

    if _is_mmsbee_url(raw):
        slug = re.sub(r"/page/\d+/?$", "/", path).strip("/").lower()
        return f"mmsbee:{slug or raw.lower()}"

    is_videmms = _is_videmms_url(raw)
    is_mmstown = _is_mmstown_url(raw)
    prefix = "videmms:" if is_videmms else ("mmstown:" if is_mmstown else "")
    target_str = f"{path}?{query}" if query else path
    match = _TOPIC_ID_RE.search(target_str) or _TOPIC_ID_RE.search(path)
    if match:
        return f"{prefix}topic:{match.group(1)}"

    norm = (target_str.rstrip("/") or raw).lower()
    return f"{prefix}{norm}"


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


# ===============================================================
# CROSS-SITE DEDUP FINGERPRINTS (DropMMS <-> VideMMS24)
# ===============================================================

def normalize_title_fingerprint(title: str) -> str:
    """Normalize topic title so minor tags/prefixes don't defeat cross-site dedup."""
    s = " ".join((title or "").strip().lower().split())
    if not s or s == "untitled post":
        return ""
    while True:
        stripped = _TITLE_PREFIX_NOISE_RE.sub("", s, count=1).strip()
        if stripped == s:
            break
        s = stripped
    s = _TITLE_TAG_NOISE_RE.sub(" ", s)
    s = re.sub(r"[^a-z0-9]+", " ", s)
    s = " ".join(s.split()).strip()
    # Require enough signal to avoid falsely matching generic short titles
    if len(s) < 20 or len(s.split()) < 4:
        return ""
    return s


def extract_canonical_media_ids(urls: list[str] | None) -> list[str]:
    """Extract canonical host:media_id tokens from streaming URLs (zero false positives)."""
    out: list[str] = []
    seen: set[str] = set()
    for raw in urls or []:
        u = str(raw or "").strip()
        if not u:
            continue
        try:
            parsed = urlparse(u)
            host = (parsed.hostname or "").lower()
            path = parsed.path or ""
        except Exception:
            continue
        if not host or not path:
            continue
        for prov, host_tokens, id_re in _MEDIA_ID_RULES:
            if not any(tok in host for tok in host_tokens):
                continue
            m = id_re.search(path)
            if m:
                mid = m.group(1).strip()
                if mid.lower() in ("embed", "watch", "video", "index", "login", "register"):
                    break
                token = f"{prov}:{mid}"
                if token not in seen:
                    seen.add(token)
                    out.append(token)
            break
    return out


def _load_fingerprints_cached() -> tuple[list[str], set[str], list[str], set[str]]:
    """Load rolling sent_fingerprints.json with mtime+size cache."""
    global _fp_cache
    path = _file_path(SENT_FINGERPRINTS_FILE)
    sig = _sent_file_sig(path)
    if (
        sig is not None
        and _fp_cache is not None
        and _fp_cache["path"] == path
        and _fp_cache["sig"] == sig
    ):
        return (
            _fp_cache["titles_list"],
            _fp_cache["titles_set"],
            _fp_cache["ids_list"],
            _fp_cache["ids_set"],
        )
    raw = _load_json(SENT_FINGERPRINTS_FILE, {})
    titles_list = [str(x) for x in (raw.get("titles") or []) if isinstance(x, str) and x]
    ids_list = [str(x) for x in (raw.get("media_ids") or []) if isinstance(x, str) and x]
    titles_set = set(titles_list)
    ids_set = set(ids_list)
    sig_after = _sent_file_sig(path)
    if sig_after is not None:
        _fp_cache = {
            "path": path,
            "sig": sig_after,
            "titles_list": titles_list,
            "titles_set": titles_set,
            "ids_list": ids_list,
            "ids_set": ids_set,
        }
    else:
        _fp_cache = None
    return titles_list, titles_set, ids_list, ids_set


def is_duplicate_title(title: str) -> bool:
    """Layer 1 cross-site check: return True if normalized title was already sent."""
    fp = normalize_title_fingerprint(title)
    if not fp:
        return False
    with _lock:
        _, titles_set, _, _ = _load_fingerprints_cached()
        return fp in titles_set


def is_duplicate_media_ids(urls: list[str] | None) -> bool:
    """Layer 2 cross-site check: return True if any streaming media ID was already sent."""
    ids = extract_canonical_media_ids(urls)
    if not ids:
        return False
    with _lock:
        _, _, _, ids_set = _load_fingerprints_cached()
        return any(tok in ids_set for tok in ids)


def record_sent_fingerprint(title: str = "", urls: list[str] | None = None) -> None:
    """Persist title + media ID fingerprints for cross-site duplicate filtering (rolling cap)."""
    global _fp_cache
    fp_title = normalize_title_fingerprint(title)
    media_ids = extract_canonical_media_ids(urls)
    if not fp_title and not media_ids:
        return
    with _lock:
        titles_list, titles_set, ids_list, ids_set = _load_fingerprints_cached()
        changed = False
        if fp_title and fp_title not in titles_set:
            titles_list.append(fp_title)
            titles_set.add(fp_title)
            changed = True
        for tok in media_ids:
            if tok not in ids_set:
                ids_list.append(tok)
                ids_set.add(tok)
                changed = True
        if not changed:
            return
        if len(titles_list) > _MAX_FP_TITLES:
            titles_list = titles_list[-_MAX_FP_TITLES:]
            titles_set = set(titles_list)
        if len(ids_list) > _MAX_FP_MEDIA_IDS:
            ids_list = ids_list[-_MAX_FP_MEDIA_IDS:]
            ids_set = set(ids_list)
        _save_json(SENT_FINGERPRINTS_FILE, {"titles": titles_list, "media_ids": ids_list})
        sig = _sent_file_sig(_file_path(SENT_FINGERPRINTS_FILE))
        if sig is not None:
            _fp_cache = {
                "path": _file_path(SENT_FINGERPRINTS_FILE),
                "sig": sig,
                "titles_list": titles_list,
                "titles_set": titles_set,
                "ids_list": ids_list,
                "ids_set": ids_set,
            }
        else:
            _fp_cache = None


# ===============================================================
# ISOLATED WATCHLIST DEDUPLICATION (watchlist_fingerprints.json)
# Completely separate from /forums sent_fingerprints.json
#   Layer 0: exact / shared KVS video ID (e.g. kvs:578139)
#   Layer 1: normalized title exact or >=85% fuzzy match (model name stripped)
#   Layer 2: same model + duration within +/-2s + >=50% token overlap
# ===============================================================

_WL_FP_MAX_ENTRIES = 2000
_WL_NOISE_TOKENS = {
    "onlyfans", "leaked", "leak", "video", "videos", "hd", "fhd", "uhd",
    "1080p", "720p", "480p", "360p", "4k", "watch", "free", "full", "new",
    "aka", "porn", "sex", "tape", "sextape", "clip", "clips", "mp4", "online",
    "viral", "exclusive", "premium", "ppv", "official", "real", "raw",
    "leakedzone", "ripcams", "thotchicks", "hornysapiens", "viralxxxporn", "xvideo", "livecamrips", "lexotic",
    "in", "on", "at", "of", "to", "for", "and", "the", "a", "an", "with", "her", "his", "my",
}
_KVS_VID_ID_RE = re.compile(r"/videos?/(\d+)(?:/|$)", re.I)
_LZ_VID_ID_RE = re.compile(r"/video/(\d+)(?:/|$)", re.I)
_RC_VID_ID_RE = re.compile(r"/watch/(\d+)(?:/|$)", re.I)
_WL_DATE_NOISE_RE = re.compile(r"\b(?:\d{2,4}[-_/.]\d{2}[-_/.]\d{2,4}|\d{8})\b")
_wl_fp_cache: dict | None = None
_wl_fp_sig: tuple[str, tuple[int, int] | None] | None = None


def _load_wl_fingerprints_unlocked() -> dict:
    global _wl_fp_cache, _wl_fp_sig
    path = _file_path(WATCHLIST_FINGERPRINTS_FILE)
    sig = _sent_file_sig(path)
    if _wl_fp_cache is not None and _wl_fp_sig == (path, sig):
        return _wl_fp_cache
    data = _load_json(WATCHLIST_FINGERPRINTS_FILE, {})
    if not isinstance(data, dict):
        data = {}
    ids = data.get("ids") if isinstance(data.get("ids"), list) else []
    entries = data.get("entries") if isinstance(data.get("entries"), list) else []
    _wl_fp_cache = {"ids": ids, "entries": entries}
    _wl_fp_sig = (path, sig)
    return _wl_fp_cache


def extract_wl_media_id(site_key: str, url: str) -> str:
    """Extract canonical video ID token; shares 'kvs:<id>' across hornysapiens/viralxxxporn."""
    sk = str(site_key or "").strip().lower()
    path = ""
    try:
        path = urlparse(str(url or "")).path or ""
    except Exception:
        pass
    if sk in ("hornysapiens", "viralxxxporn"):
        m = _KVS_VID_ID_RE.search(path)
        if m:
            return f"kvs:{m.group(1)}"
    elif sk == "xvideo":
        m = _KVS_VID_ID_RE.search(path)
        if m:
            return f"xvideo:{m.group(1)}"
    elif sk == "leakedzone":
        m = _LZ_VID_ID_RE.search(path)
        if m:
            return f"leakedzone:{m.group(1)}"
    elif sk == "ripcams":
        m = _RC_VID_ID_RE.search(path)
        if m:
            return f"ripcams:{m.group(1)}"
    elif sk == "livecamrips":
        m = re.search(r"/video/(\d+)", path, re.I)
        if m:
            return f"livecamrips:{m.group(1)}"
    elif sk == "lexotic":
        m = re.search(r"/video/(\d+)", path, re.I)
        if m:
            return f"lexotic:{m.group(1)}"
    elif sk == "thotchicks":
        slug = path.strip("/").split("/")[-1].lower()
        if slug:
            return f"thotchicks:{slug}"
    return ""


def normalize_wl_title(title: str, model_name: str = "") -> str:
    """Normalize a watchlist video title, stripping noise words, dates, and model name tokens."""
    raw = _WL_DATE_NOISE_RE.sub(" ", str(title or "").lower())
    model_parts = [t for t in re.split(r"[^a-z0-9]+", str(model_name or "").lower()) if len(t) >= 2]
    model_tokens = set(model_parts)
    if len(model_parts) >= 2:
        model_tokens.add("".join(model_parts))
    tokens = [
        t for t in re.split(r"[^a-z0-9]+", raw)
        if len(t) >= 2 and t not in _WL_NOISE_TOKENS and t not in model_tokens
    ]
    return " ".join(tokens)


_WL_DEDUP_EXEMPT_SITES = frozenset({"livecamrips", "ripcams"})


def is_watchlist_duplicate(
    site_key: str,
    url: str,
    title: str,
    *,
    model_name: str = "",
    duration_s: int = 0,
    extra_ids: set[str] | None = None,
    extra_entries: list[dict] | None = None,
) -> str | None:
    """
    Check isolated watchlist_fingerprints.json (+ optional in-memory batch seen sets).
    Returns matched layer name ('media_id' | 'title' | 'duration' | 'duration+title') or None.
    Cam-rip sites (livecamrips, ripcams) are exempt so identical stream titles aren't skipped.
    """
    if str(site_key or "").strip().lower() in _WL_DEDUP_EXEMPT_SITES:
        return None
    from difflib import SequenceMatcher
    mid = extract_wl_media_id(site_key, url)
    norm_t = normalize_wl_title(title, model_name)
    norm_m = re.sub(r"[^a-z0-9]+", "", str(model_name or "").lower())
    t_tokens = set(norm_t.split())
    dur = int(duration_s or 0)

    def _match_entry(e: dict) -> str | None:
        if not isinstance(e, dict):
            return None
        et = str(e.get("t") or "")
        em = str(e.get("m") or "")
        ed = int(e.get("d") or 0)
        if norm_t and et and len(norm_t) >= 10 and len(et) >= 10:
            if norm_t == et or SequenceMatcher(None, norm_t, et).ratio() >= 0.85:
                return "title"
        model_match = bool(
            norm_m and em and (
                em == norm_m
                or (len(norm_m) >= 5 and len(em) >= 5 and (norm_m in em or em in norm_m))
            )
        )
        if dur > 0 and ed > 0 and model_match and abs(dur - ed) <= 2:
            # Long videos (>=3m) with identical duration for the same model are duplicates
            # even when another site rewrote the SEO title completely (e.g. 1894s x3).
            if dur >= 180:
                return "duration"
            if t_tokens:
                e_tokens = set(et.split())
                if e_tokens:
                    overlap = len(t_tokens & e_tokens) / max(1, min(len(t_tokens), len(e_tokens)))
                    if overlap >= 0.50:
                        return "duration+title"
        return None

    # Check in-memory batch items first (catches duplicates arriving in the SAME poll cycle)
    if mid and extra_ids and mid in extra_ids:
        return "media_id"
    if extra_entries:
        for e in extra_entries:
            hit = _match_entry(e)
            if hit:
                return hit

    with _lock:
        fp = _load_wl_fingerprints_unlocked()
        if mid and mid in fp["ids"]:
            return "media_id"
        if norm_t or (dur > 0 and norm_m):
            for e in fp["entries"]:
                hit = _match_entry(e)
                if hit:
                    return hit
    return None


def record_watchlist_fingerprint(
    site_key: str,
    url: str,
    title: str,
    *,
    model_name: str = "",
    duration_s: int = 0,
) -> None:
    """Persist a delivered watchlist video's fingerprint in watchlist_fingerprints.json."""
    if str(site_key or "").strip().lower() in _WL_DEDUP_EXEMPT_SITES:
        return
    global _wl_fp_sig
    mid = extract_wl_media_id(site_key, url)
    norm_t = normalize_wl_title(title, model_name)
    norm_m = re.sub(r"[^a-z0-9]+", "", str(model_name or "").lower())
    dur = int(duration_s or 0)
    if not mid and not norm_t:
        return
    with _lock:
        fp = _load_wl_fingerprints_unlocked()
        if mid and mid not in fp["ids"]:
            fp["ids"].append(mid)
            if len(fp["ids"]) > _WL_FP_MAX_ENTRIES:
                fp["ids"] = fp["ids"][-_WL_FP_MAX_ENTRIES:]
        if norm_t:
            fp["entries"].append({"t": norm_t[:140], "m": norm_m[:40], "d": dur})
            if len(fp["entries"]) > _WL_FP_MAX_ENTRIES:
                fp["entries"] = fp["entries"][-_WL_FP_MAX_ENTRIES:]
        _save_json(WATCHLIST_FINGERPRINTS_FILE, fp)
        path = _file_path(WATCHLIST_FINGERPRINTS_FILE)
        _wl_fp_sig = (path, _sent_file_sig(path))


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
        "last_poll_at_videmms": "",
        "last_success_at_videmms": "",
        "last_new_count_videmms": 0,
        "last_dups_skipped": 0,
        "last_error_videmms": "",
        "site_enabled": {},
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
    base["last_poll_at_videmms"] = str(polling.get("last_poll_at_videmms", "") or "")
    base["last_success_at_videmms"] = str(polling.get("last_success_at_videmms", "") or "")
    try:
        base["last_new_count_videmms"] = int(polling.get("last_new_count_videmms", 0) or 0)
    except (ValueError, TypeError):
        base["last_new_count_videmms"] = 0
    try:
        base["last_dups_skipped"] = int(polling.get("last_dups_skipped", 0) or 0)
    except (ValueError, TypeError):
        base["last_dups_skipped"] = 0
    base["last_error_videmms"] = str(polling.get("last_error_videmms", "") or "")
    base["last_poll_at_mmstown"] = str(polling.get("last_poll_at_mmstown", "") or "")
    base["last_success_at_mmstown"] = str(polling.get("last_success_at_mmstown", "") or "")
    try:
        base["last_new_count_mmstown"] = int(polling.get("last_new_count_mmstown", 0) or 0)
    except (ValueError, TypeError):
        base["last_new_count_mmstown"] = 0
    try:
        base["last_dups_skipped_mmstown"] = int(polling.get("last_dups_skipped_mmstown", 0) or 0)
    except (ValueError, TypeError):
        base["last_dups_skipped_mmstown"] = 0
    base["last_error_mmstown"] = str(polling.get("last_error_mmstown", "") or "")
    raw_stats = polling.get("site_stats")
    site_stats: dict[str, dict] = {}
    if isinstance(raw_stats, dict):
        for sk, sv in raw_stats.items():
            if not isinstance(sk, str) or not isinstance(sv, dict):
                continue
            try:
                new_cnt = int(sv.get("last_new_count", 0) or 0)
            except (ValueError, TypeError):
                new_cnt = 0
            try:
                dup_cnt = int(sv.get("last_dups_skipped", 0) or 0)
            except (ValueError, TypeError):
                dup_cnt = 0
            site_stats[sk] = {
                "last_poll_at": str(sv.get("last_poll_at", "") or ""),
                "last_success_at": str(sv.get("last_success_at", "") or ""),
                "last_new_count": new_cnt,
                "last_dups_skipped": dup_cnt,
                "last_error": str(sv.get("last_error", "") or ""),
            }
    base["site_stats"] = site_stats
    raw_enabled = polling.get("site_enabled")
    site_enabled: dict[str, bool] = {}
    if isinstance(raw_enabled, dict):
        for sk, sv in raw_enabled.items():
            if isinstance(sk, str) and sk.strip():
                site_enabled[sk.strip().lower()] = bool(sv)
    base["site_enabled"] = site_enabled
    return base


def get_site_poll_stats(state: dict | None, site_key: str) -> dict:
    """Return normalized telemetry dict for any site_key (with legacy flat-key fallback)."""
    st = state if isinstance(state, dict) else {}
    ss = (st.get("site_stats") or {}).get(site_key)
    if isinstance(ss, dict):
        return {
            "last_poll_at": str(ss.get("last_poll_at") or ""),
            "last_success_at": str(ss.get("last_success_at") or ""),
            "last_new_count": int(ss.get("last_new_count") or 0),
            "last_dups_skipped": int(ss.get("last_dups_skipped") or 0),
            "last_error": str(ss.get("last_error") or ""),
        }
    if site_key == "dropmms":
        return {
            "last_poll_at": str(st.get("last_poll_at") or ""),
            "last_success_at": str(st.get("last_success_at") or ""),
            "last_new_count": int(st.get("last_new_count") or 0),
            "last_dups_skipped": int(st.get("last_dups_skipped") or 0),
            "last_error": str(st.get("last_error") or ""),
        }
    if site_key == "videmms":
        return {
            "last_poll_at": str(st.get("last_poll_at_videmms") or ""),
            "last_success_at": str(st.get("last_success_at_videmms") or ""),
            "last_new_count": int(st.get("last_new_count_videmms") or 0),
            "last_dups_skipped": int(st.get("last_dups_skipped") or 0),
            "last_error": str(st.get("last_error_videmms") or ""),
        }
    if site_key == "mmstown":
        return {
            "last_poll_at": str(st.get("last_poll_at_mmstown") or ""),
            "last_success_at": str(st.get("last_success_at_mmstown") or ""),
            "last_new_count": int(st.get("last_new_count_mmstown") or 0),
            "last_dups_skipped": int(st.get("last_dups_skipped_mmstown") or 0),
            "last_error": str(st.get("last_error_mmstown") or ""),
        }
    return {
        "last_poll_at": "",
        "last_success_at": "",
        "last_new_count": 0,
        "last_dups_skipped": 0,
        "last_error": "",
    }


def get_watchlist() -> list[dict]:
    """Return list of saved watchlist items with per-model health/date state."""
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        items = state.get("watchlist")
        if not isinstance(items, list):
            return []
        out: list[dict] = []
        for it in items:
            if isinstance(it, dict) and it.get("url") and it.get("site_key"):
                out.append({
                    "id": str(it.get("id") or ""),
                    "site_key": str(it["site_key"]).strip().lower(),
                    "url": str(it["url"]).strip(),
                    "label": str(it.get("label") or it["url"]).strip(),
                    "type": str(it.get("type") or "model").strip().lower(),
                    "added_at": str(it.get("added_at") or ""),
                    "last_checked_at": str(it.get("last_checked_at") or ""),
                    "last_new_dt": str(it.get("last_new_dt") or ""),
                    "last_error": str(it.get("last_error") or ""),
                    "head_hash": str(it.get("head_hash") or ""),
                    "post_count": int(it.get("post_count") or 0),
                })
        return out


def run_camrip_watchlist_reset_once() -> tuple[int, int]:
    """One-time cleanup of wrongly title-deduped livecamrips/ripcams sent marks and anchors."""
    global _sent_cache
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        if not isinstance(state, dict):
            state = {}
        if state.get("camrip_dedup_reset_v1"):
            return (0, 0)

        sent_cur, _ = _load_sent_cached()
        sent = dict(sent_cur)
        removed_keys = [
            k for k in sent
            if str(k).startswith(("wl:livecamrips:", "wl:ripcams:"))
        ]
        for k in removed_keys:
            sent.pop(k, None)
        if removed_keys:
            _save_json(SENT_POSTS_FILE, sent)
            _sent_cache = None

        reset_models = 0
        wl = state.get("watchlist")
        if isinstance(wl, list):
            for it in wl:
                if isinstance(it, dict) and str(it.get("site_key") or "").lower() in ("livecamrips", "ripcams"):
                    it["head_hash"] = ""
                    it["last_new_dt"] = ""
                    reset_models += 1

        state["camrip_dedup_reset_v1"] = True
        _save_json(BOT_STATE_FILE, state)
        if removed_keys or reset_models:
            logger.info(
                "One-time cam-rip reset complete: cleared %d sent mark(s), reset %d model anchor(s).",
                len(removed_keys),
                reset_models,
            )
        return (len(removed_keys), reset_models)


def update_watchlist_item_health(
    item_id: str,
    *,
    last_new_dt: str | None = None,
    last_error: str = "",
    head_hash: str | None = None,
    post_count: int | None = None,
) -> None:
    """Update per-model poll timestamp, newest video date anchor, head_hash, post_count, and error status."""
    tid = str(item_id or "").strip()
    if not tid:
        return
    now_iso = datetime.now(timezone.utc).isoformat()
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        items = state.get("watchlist")
        if not isinstance(items, list):
            return
        changed = False
        for it in items:
            if isinstance(it, dict) and str(it.get("id") or "") == tid:
                it["last_checked_at"] = now_iso
                it["last_error"] = str(last_error or "")[:140]
                if last_new_dt:
                    it["last_new_dt"] = str(last_new_dt)
                if head_hash is not None:
                    it["head_hash"] = str(head_hash)
                if post_count is not None and post_count >= 0:
                    it["post_count"] = int(post_count)
                changed = True
                break
        if changed:
            state["watchlist"] = items
            _save_json(BOT_STATE_FILE, state)


def save_watchlist_job_checkpoint(
    job_id: str,
    chat_id: int,
    user_id: int,
    label: str,
    site_key: str,
    remaining_items: list[dict],
) -> None:
    """Save or update an unfinished /watch manual job checkpoint for restart recovery."""
    jid = str(job_id or "").strip()
    if not jid:
        return
    if not remaining_items:
        remove_watchlist_job_checkpoint(jid)
        return
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        jobs = state.get("watchlist_jobs")
        if not isinstance(jobs, dict):
            jobs = {}
        jobs[jid] = {
            "id": jid,
            "chat_id": int(chat_id),
            "user_id": int(user_id),
            "label": str(label or "")[:120],
            "site_key": str(site_key or ""),
            "remaining_items": [
                {"url": str(it.get("url") or ""), "title": str(it.get("title") or "")[:120]}
                for it in remaining_items
                if isinstance(it, dict) and it.get("url")
            ],
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        state["watchlist_jobs"] = jobs
        _save_json(BOT_STATE_FILE, state)


def remove_watchlist_job_checkpoint(job_id: str) -> None:
    jid = str(job_id or "").strip()
    if not jid:
        return
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        jobs = state.get("watchlist_jobs")
        if isinstance(jobs, dict) and jid in jobs:
            jobs.pop(jid, None)
            state["watchlist_jobs"] = jobs
            _save_json(BOT_STATE_FILE, state)


def list_watchlist_job_checkpoints(chat_id: int | None = None) -> list[dict]:
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        jobs = state.get("watchlist_jobs")
        if not isinstance(jobs, dict):
            return []
        out: list[dict] = []
        for j in jobs.values():
            if not isinstance(j, dict) or not j.get("remaining_items"):
                continue
            if chat_id is not None and int(j.get("chat_id", 0)) != int(chat_id):
                continue
            out.append(dict(j))
        return out


def clear_watchlist_job_checkpoints(chat_id: int | None = None) -> int:
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        jobs = state.get("watchlist_jobs")
        if not isinstance(jobs, dict) or not jobs:
            return 0
        if chat_id is None:
            cnt = len(jobs)
            state["watchlist_jobs"] = {}
            _save_json(BOT_STATE_FILE, state)
            return cnt
        rem = {k: v for k, v in jobs.items() if isinstance(v, dict) and int(v.get("chat_id", 0)) != int(chat_id)}
        removed = len(jobs) - len(rem)
        if removed:
            state["watchlist_jobs"] = rem
            _save_json(BOT_STATE_FILE, state)
        return removed


def add_watchlist_item(site_key: str, url: str, label: str = "", item_type: str = "model") -> bool:
    """Add a model/forum URL to the watchlist (idempotent). Returns True if newly added."""
    import hashlib
    sk = str(site_key or "").strip().lower()
    u = str(url or "").strip()
    if not sk or not u:
        return False
    wid = hashlib.md5(f"{sk}:{u.lower()}".encode("utf-8")).hexdigest()[:10]
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        items = state.get("watchlist")
        if not isinstance(items, list):
            items = []
        for it in items:
            if isinstance(it, dict) and (it.get("id") == wid or str(it.get("url") or "").strip().lower() == u.lower()):
                return False
        items.append({
            "id": wid,
            "site_key": sk,
            "url": u,
            "label": (label or u).strip()[:60],
            "type": item_type or "model",
            "added_at": datetime.now(timezone.utc).isoformat(),
        })
        state["watchlist"] = items
        _save_json(BOT_STATE_FILE, state)
    return True


def remove_watchlist_item(item_id_or_url: str) -> bool:
    """Remove a watchlist item by short ID or exact URL. Returns True if removed."""
    target = str(item_id_or_url or "").strip().lower()
    if not target:
        return False
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        items = state.get("watchlist")
        if not isinstance(items, list):
            return False
        new_items = [
            it for it in items
            if isinstance(it, dict)
            and str(it.get("id") or "").lower() != target
            and str(it.get("url") or "").strip().lower() != target
        ]
        if len(new_items) == len(items):
            return False
        state["watchlist"] = new_items
        _save_json(BOT_STATE_FILE, state)
    return True


# ---------------------------------------------------------------
# MANUAL-ONLY EROME PROFILES (never included in auto-polling)
# ---------------------------------------------------------------
def get_erome_profiles() -> list[dict]:
    """Return saved manual-only Erome profiles."""
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        items = state.get("erome_profiles")
        if not isinstance(items, list):
            return []
        out: list[dict] = []
        for it in items:
            if isinstance(it, dict) and it.get("username") and it.get("url"):
                out.append({
                    "id": str(it.get("id") or ""),
                    "username": str(it["username"]).strip(),
                    "url": str(it["url"]).strip(),
                    "added_at": str(it.get("added_at") or ""),
                    "last_checked_at": str(it.get("last_checked_at") or ""),
                })
        return out


def add_erome_profile(url: str, username: str) -> tuple[bool, dict]:
    """Save an Erome profile for manual checks (idempotent). Returns (added, item)."""
    import hashlib
    uname = str(username or "").strip()
    u = str(url or "").strip()
    if not uname or not u:
        return False, {}
    pid = hashlib.md5(uname.lower().encode("utf-8")).hexdigest()[:10]
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        items = state.get("erome_profiles")
        if not isinstance(items, list):
            items = []
        for it in items:
            if isinstance(it, dict) and (
                str(it.get("id") or "") == pid
                or str(it.get("username") or "").strip().lower() == uname.lower()
            ):
                return False, dict(it)
        entry = {
            "id": pid,
            "username": uname,
            "url": u,
            "added_at": datetime.now(timezone.utc).isoformat(),
            "last_checked_at": "",
        }
        items.append(entry)
        state["erome_profiles"] = items
        _save_json(BOT_STATE_FILE, state)
    return True, entry


def remove_erome_profile(profile_id_or_user: str) -> bool:
    """Remove a saved Erome profile by short ID or username."""
    target = str(profile_id_or_user or "").strip().lower()
    if not target:
        return False
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        items = state.get("erome_profiles")
        if not isinstance(items, list):
            return False
        new_items = [
            it for it in items
            if isinstance(it, dict)
            and str(it.get("id") or "").lower() != target
            and str(it.get("username") or "").strip().lower() != target
        ]
        if len(new_items) == len(items):
            return False
        state["erome_profiles"] = new_items
        _save_json(BOT_STATE_FILE, state)
    return True


def get_erome_seen_ids(username: str) -> set[str]:
    """Return known/baseline album IDs for an Erome profile."""
    key = str(username or "").strip().lower()
    if not key:
        return set()
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        seen_map = state.get("erome_seen")
        if not isinstance(seen_map, dict):
            return set()
        vals = seen_map.get(key)
        return {str(v) for v in vals} if isinstance(vals, list) else set()


def mark_erome_seen_ids(username: str, album_ids: list[str], update_checked_at: bool = True) -> int:
    """Persist seen album IDs for an Erome profile (capped at 500) and optionally update last_checked_at."""
    key = str(username or "").strip().lower()
    if not key:
        return 0
    added = 0
    now_iso = datetime.now(timezone.utc).isoformat()
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        seen_map = state.get("erome_seen")
        if not isinstance(seen_map, dict):
            seen_map = {}
        existing = seen_map.get(key)
        if not isinstance(existing, list):
            existing = []
        existing_set = {str(x) for x in existing}
        for aid in album_ids:
            s_aid = str(aid or "").strip()
            if s_aid and s_aid not in existing_set:
                existing.append(s_aid)
                existing_set.add(s_aid)
                added += 1
        seen_map[key] = existing[-500:]
        state["erome_seen"] = seen_map

        if update_checked_at:
            items = state.get("erome_profiles")
            if isinstance(items, list):
                for it in items:
                    if isinstance(it, dict) and str(it.get("username") or "").strip().lower() == key:
                        it["last_checked_at"] = now_iso
                state["erome_profiles"] = items

        _save_json(BOT_STATE_FILE, state)
    return added


# ---------------------------------------------------------------
# ISOLATED EROME DUPLICATE SCANNER (erome_fingerprints.json)
# ---------------------------------------------------------------
EROME_FINGERPRINTS_FILE = "erome_fingerprints.json"
_EROME_FP_MAX_ENTRIES = 2000


def _norm_erome_title(title: str) -> str:
    t = re.sub(r"[^a-z0-9\s]+", " ", str(title or "").lower())
    return " ".join(w for w in t.split() if len(w) > 1)


def _extract_erome_media_basenames(media_urls: list[str] | None) -> list[str]:
    names: list[str] = []
    for u in media_urls or []:
        try:
            seg = urlparse(str(u)).path.rstrip("/").split("/")[-1].lower()
            if seg and "." in seg:
                names.append(seg)
        except Exception:
            pass
    return names[:20]


def is_erome_duplicate(
    album_id: str = "",
    title: str = "",
    media_urls: list[str] | None = None,
) -> tuple[bool, str]:
    """Check isolated erome_fingerprints.json by album ID, media filenames, or exact normalized title."""
    aid = str(album_id or "").strip()
    norm_t = _norm_erome_title(title)
    files_set = set(_extract_erome_media_basenames(media_urls))
    with _lock:
        data = _load_json(EROME_FINGERPRINTS_FILE, {})
        entries = data.get("entries") if isinstance(data, dict) else None
        if not isinstance(entries, list):
            return False, ""
        for e in entries:
            if not isinstance(e, dict):
                continue
            if aid and str(e.get("id") or "") == aid:
                return True, f"same album ({aid})"
            e_files = set(e.get("files") or [])
            if files_set and e_files and len(files_set & e_files) >= 1:
                return True, "same video file"
            e_t = str(e.get("t") or "")
            if norm_t and e_t and len(norm_t.split()) >= 3 and norm_t == e_t:
                return True, "same album title"
    return False, ""


def record_erome_fingerprint(
    album_id: str = "",
    title: str = "",
    media_urls: list[str] | None = None,
) -> None:
    """Persist delivered Erome album fingerprint into erome_fingerprints.json."""
    aid = str(album_id or "").strip()
    norm_t = _norm_erome_title(title)
    files = _extract_erome_media_basenames(media_urls)
    if not aid and not norm_t and not files:
        return
    with _lock:
        data = _load_json(EROME_FINGERPRINTS_FILE, {})
        if not isinstance(data, dict):
            data = {}
        entries = data.get("entries")
        if not isinstance(entries, list):
            entries = []
        entries = [e for e in entries if not (isinstance(e, dict) and aid and e.get("id") == aid)]
        entries.append({
            "id": aid,
            "t": norm_t,
            "files": files,
            "ts": datetime.now(timezone.utc).isoformat(),
        })
        data["entries"] = entries[-_EROME_FP_MAX_ENTRIES:]
        _save_json(EROME_FINGERPRINTS_FILE, data)


# ---------------------------------------------------------------
# EROME JOB CHECKPOINTS FOR RESTART RESUME (bot_state.json["erome_jobs"])
# ---------------------------------------------------------------
def save_erome_job_checkpoint(
    job_id: str,
    chat_id: int,
    user_id: int,
    label: str,
    remaining_albums: list[dict],
    *,
    include_photos: bool = False,
    include_videos: bool = True,
    username_for_seen: str | None = None,
) -> None:
    """Save or update an unfinished Erome job checkpoint for restart recovery."""
    jid = str(job_id or "").strip()
    if not jid:
        return
    if not remaining_albums:
        remove_erome_job_checkpoint(jid)
        return
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        jobs = state.get("erome_jobs")
        if not isinstance(jobs, dict):
            jobs = {}
        jobs[jid] = {
            "id": jid,
            "chat_id": int(chat_id),
            "user_id": int(user_id),
            "label": str(label or "")[:120],
            "remaining_albums": [
                {"id": str(a.get("id") or ""), "url": str(a.get("url") or ""), "title": str(a.get("title") or "")[:120]}
                for a in remaining_albums
                if isinstance(a, dict) and a.get("url")
            ],
            "include_photos": bool(include_photos),
            "include_videos": bool(include_videos),
            "username_for_seen": username_for_seen,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        state["erome_jobs"] = jobs
        _save_json(BOT_STATE_FILE, state)


def remove_erome_job_checkpoint(job_id: str) -> None:
    jid = str(job_id or "").strip()
    if not jid:
        return
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        jobs = state.get("erome_jobs")
        if isinstance(jobs, dict) and jid in jobs:
            jobs.pop(jid, None)
            state["erome_jobs"] = jobs
            _save_json(BOT_STATE_FILE, state)


def list_erome_job_checkpoints(chat_id: int | None = None) -> list[dict]:
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        jobs = state.get("erome_jobs")
        if not isinstance(jobs, dict):
            return []
        out: list[dict] = []
        for j in jobs.values():
            if not isinstance(j, dict) or not j.get("remaining_albums"):
                continue
            if chat_id is not None and int(j.get("chat_id", 0)) != int(chat_id):
                continue
            out.append(dict(j))
        return out


def clear_erome_job_checkpoints(chat_id: int | None = None) -> int:
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        jobs = state.get("erome_jobs")
        if not isinstance(jobs, dict) or not jobs:
            return 0
        if chat_id is None:
            cnt = len(jobs)
            state["erome_jobs"] = {}
            _save_json(BOT_STATE_FILE, state)
            return cnt
        rem = {k: v for k, v in jobs.items() if isinstance(v, dict) and int(v.get("chat_id", 0)) != int(chat_id)}
        removed = len(jobs) - len(rem)
        if removed:
            state["erome_jobs"] = rem
            _save_json(BOT_STATE_FILE, state)
        return removed


def is_site_polling_enabled(site_key: str, state: dict | None = None) -> bool:
    """Return runtime per-site polling flag (defaults to True if not set)."""
    sk = str(site_key or "").strip().lower()
    if not sk:
        return False
    pstate = _normalize_polling_dict(state) if isinstance(state, dict) else get_polling_state()
    return bool((pstate.get("site_enabled") or {}).get(sk, True))


def set_site_polling_enabled(site_key: str, enabled: bool) -> bool:
    """Persist per-site polling ON/OFF toggle and return saved value."""
    sk = str(site_key or "").strip().lower()
    val = bool(enabled)
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        polling = _normalize_polling_dict(state.get("polling"))
        se = dict(polling.get("site_enabled") or {})
        se[sk] = val
        polling["site_enabled"] = se
        state["polling"] = polling
        _save_json(BOT_STATE_FILE, state)
    return val


def toggle_site_polling(site_key: str) -> bool:
    """Flip per-site polling ON/OFF toggle and return new value."""
    sk = str(site_key or "").strip().lower()
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        polling = _normalize_polling_dict(state.get("polling"))
        se = dict(polling.get("site_enabled") or {})
        new_val = not bool(se.get(sk, True))
        se[sk] = new_val
        polling["site_enabled"] = se
        state["polling"] = polling
        _save_json(BOT_STATE_FILE, state)
    return new_val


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
    site_key: str = "dropmms",
    dups_skipped: int = 0,
) -> dict:
    """Poll run ka result aur per-site checkpoint save karein ('ok' ya 'error')."""
    ist = timezone(timedelta(hours=5, minutes=30))
    now_iso = datetime.now(ist).isoformat()
    with _lock:
        state = _load_json(BOT_STATE_FILE, {})
        polling = _normalize_polling_dict(state.get("polling"))
        # Update generic site_stats dict for every site (future-proof for 4+ sites)
        site_stats = polling.setdefault("site_stats", {})
        cur_entry = dict(site_stats.get(site_key) or get_site_poll_stats(polling, site_key))
        if status == "ok":
            cur_entry["last_poll_at"] = poll_started_iso
            cur_entry["last_success_at"] = now_iso
            cur_entry["last_new_count"] = int(new_count)
            cur_entry["last_error"] = ""
        else:
            cur_entry["last_error"] = str(error or "")[:250]
        cur_entry["last_dups_skipped"] = int(dups_skipped)
        site_stats[site_key] = cur_entry

        if site_key == "videmms":
            if status == "ok":
                polling["last_poll_at_videmms"] = poll_started_iso
                polling["last_success_at_videmms"] = now_iso
                polling["last_new_count_videmms"] = int(new_count)
                polling["last_error_videmms"] = ""
                polling["total_sent"] = int(polling["total_sent"]) + max(0, int(new_count))
            else:
                polling["last_error_videmms"] = str(error or "")[:250]
            if dups_skipped:
                polling["last_dups_skipped"] = int(dups_skipped)
        elif site_key == "mmstown":
            if status == "ok":
                polling["last_poll_at_mmstown"] = poll_started_iso
                polling["last_success_at_mmstown"] = now_iso
                polling["last_new_count_mmstown"] = int(new_count)
                polling["last_error_mmstown"] = ""
                polling["total_sent"] = int(polling["total_sent"]) + max(0, int(new_count))
            else:
                polling["last_error_mmstown"] = str(error or "")[:250]
            polling["last_dups_skipped_mmstown"] = int(dups_skipped)
        elif site_key == "dropmms":
            polling["last_status"] = status
            polling["last_duration_s"] = round(max(0.0, float(duration_s)), 2)
            polling["last_dups_skipped"] = int(dups_skipped)
            if status == "ok":
                polling["last_poll_at"] = poll_started_iso
                polling["last_success_at"] = now_iso
                polling["last_new_count"] = int(new_count)
                polling["last_error"] = ""
                polling["total_sent"] = int(polling["total_sent"]) + max(0, int(new_count))
            else:
                polling["last_error"] = str(error or "")[:250]
        else:
            if status == "ok":
                polling["total_sent"] = int(polling["total_sent"]) + max(0, int(new_count))
        state["polling"] = polling
        _save_json(BOT_STATE_FILE, state)
        return dict(polling)


# ===============================================================
# MANUAL SCRAPE JOB CHECKPOINTS (Zero-Rescan Crash Resume)
# ===============================================================

def _canonical_forum_key(forum_url: str) -> str:
    raw = (forum_url or "").strip()
    try:
        parsed = urlparse(raw)
        path = parsed.path or ""
        query = parsed.query or ""
    except Exception:
        path = raw
        query = ""
    if query and "index.php" in path.lower():
        q_clean = re.sub(r"/page/\d+/?", "/", query).split("&")[0].rstrip("/").lower()
        return f"mmstown:{q_clean}" if _is_mmstown_url(raw) else f"videmms:{q_clean}"
    path = re.sub(r"/page/\d+/?$", "/", path).rstrip("/").lower()
    if _is_mmsbee_url(raw):
        return f"mmsbee:{path or raw.lower()}"
    next_pref = _next_site_prefix(raw)
    if next_pref:
        return f"{next_pref}:{path or raw.lower()}"
    if _is_mmstown_url(raw):
        return f"mmstown:{path or raw.lower()}"
    return path or raw.lower()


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
