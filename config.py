# config.py
# ---------------------------------------------------------------
# Yeh file bot ki saari settings rakhti hai.
# .env file se credentials automatically load hote hain;
# Colab / server par environment variables se bhi override kar sakte hain.
# ---------------------------------------------------------------

import os
import re


def _load_env_file() -> None:
    """Project folder ki .env file load karein (python-dotenv ya fallback parser se)."""
    env_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    if not os.path.isfile(env_path):
        return

    try:
        from dotenv import load_dotenv
        load_dotenv(env_path, override=False)
        return
    except ImportError:
        pass

    # Fallback agar python-dotenv installed na ho
    try:
        with open(env_path, "r", encoding="utf-8") as f:
            for raw_line in f:
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                if line.startswith("export "):
                    line = line[7:].strip()
                key, value = line.split("=", 1)
                key = key.strip()
                value = value.strip()
                if len(value) >= 2 and value[0] == value[-1] and value[0] in ('"', "'"):
                    value = value[1:-1]
                if key and not os.environ.get(key):
                    os.environ[key] = value
    except OSError:
        pass


_load_env_file()


def _parse_int(value: str | None, default: int | None = None) -> int | None:
    """String ko safely int mein parse karein."""
    if not value:
        return default
    cleaned = value.strip()
    if re.fullmatch(r"-?\d+", cleaned):
        return int(cleaned)
    return default


def _parse_int_set(value: str | None) -> set[int]:
    """Comma/space-separated IDs ko set[int] mein parse karein."""
    if not value:
        return set()
    ids = set()
    for token in re.split(r"[\s,;]+", value.strip()):
        if re.fullmatch(r"-?\d+", token):
            ids.add(int(token))
    return ids


# ===============================================================
# 1. TELEGRAM CREDENTIALS & ACCESS CONTROL
# ===============================================================
# .env ya environment variables se load honge.
API_ID = _parse_int(os.environ.get("API_ID"), 0) or 0
API_HASH = os.environ.get("API_HASH", "").strip()
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip() or "YAHAN_APNA_TOKEN_DAALEIN"

OWNER_ID = _parse_int(os.environ.get("OWNER_ID"), None)
ADMIN_IDS = _parse_int_set(os.environ.get("ADMIN_IDS"))
if OWNER_ID is not None:
    ADMIN_IDS.add(OWNER_ID)


def is_admin(user_id: int | None) -> bool:
    """Check karein ki user bot admin/owner hai ya nahi."""
    if user_id is None:
        return False
    if OWNER_ID is None and not ADMIN_IDS:
        return True
    return user_id == OWNER_ID or user_id in ADMIN_IDS


# ===============================================================
# 2. SITE SETTINGS & MIRRORS
# ===============================================================
# IPS forum mirror domains (fallback order mein; live mirror pehle)
MIRROR_DOMAINS = [
    "dropmms.wtf",
    "dropmms.com",
    "dropmms.net",
    "dropmms.fun",
    "dropmms.co",
    "m2.dropmms.forum",
    "dropmms.us",
]

# Sabhi supported domains (mirrors + alternate domains)
SITE_DOMAINS = MIRROR_DOMAINS + [
    "dropxprime.com",
]

BASE_URL = (os.environ.get("BASE_URL") or "https://dropmms.wtf").strip().rstrip("/")

# Forum page / post page ke URL patterns
TOPIC_URL_PATTERN = "/topic/"        # Post ka URL isme hota hai
FORUM_URL_PATTERN = "/forum/"        # Forum/category page ka URL


# ===============================================================
# 3. STREAMING PROVIDERS + MIRRORS
# ===============================================================
# Har provider ke multiple mirror domains ho sakte hain.
# Priority order user /priority command se change kar sakta hai.
# Default priority: streamtape > streamfiles > vidara > lplaygo
#
# Mirrors list: agar koi domain change ho jaye, toh yahan add kar dein.
# Bot URL ke domain ko check karega ki woh kisi provider ke mirror se match karta hai.

STREAMING_PROVIDERS = {
    "streamtape": [
        "streamtape.com",
        "streamtape.to",
        "streamtape.net",
        "strtape.cloud",
        "tapeadsenjoyer.com",
        "tapewithadblock.org",
        "streamadblockplus.com",
        "shavetape.cash",
        "strcloud.link",
        "strtpe.link",
        "scloud.online",
        "stape.fun",
        "streamadblocker.xyz",
        "antiadtape.com",
        "adblocktape.wiki",
    ],
    "streamfiles": [
        "streamfiles.net",
        "streamfiles.com",
        "streamfiles.to",
    ],
    "vidara": [
        "vidara.to",
        "vidara.so",
        "vidavra.com",
    ],
    "lplaygo": [
        "lplaygo.com",
        "luplaylu.com",
        "iplaygo.com",
    ],
}

# Default priority order (user /priority se badal sakta hai)
DEFAULT_PRIORITY = ["streamtape", "streamfiles", "vidara", "lplaygo"]


# ===============================================================
# 4. MODES
# ===============================================================
# Mode 1 (Poster): Thumbnail + title + streaming link(s)
# Mode 2 (Direct): Abhi implement NAHI hua. Neeche comment mein future plan hai.

DEFAULT_MODE = "poster"   # "poster" ya "direct"

# ---------------------------------------------------------------
# MODE 2 (DIRECT VIDEO) — FUTURE REFERENCE / TODO
# ---------------------------------------------------------------
# Abhi yeh feature implement nahi hua. Jab karna ho, neeche diye gaye steps follow karein:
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
#    - Fallback: streaming link text ke roop mein bhej dein.
#
# 4. Telegram Bot API limitation:
#    - sendVideo sirf direct MP4 (ya Telegram server par uploaded file) leta hai.
#    - Streaming HTML pages ko video ki tarah nahi bhej sakte.
#
# 5. Colab par test karte waqt dhyan rakhein:
#    - Bade videos (50MB+) Telegram Bot API se nahi bhej sakte (limit hai).
#    - Local Bot API server use karna padega agar bada video bhejna ho.
# ---------------------------------------------------------------


# ===============================================================
# 5. POLLING (RSS-JAISA)
# ===============================================================
# Bot har POLL_INTERVAL_SECONDS seconds mein site check karega.
# Naye posts automatically bhejega (jab /polling on ho).

POLL_INTERVAL_SECONDS = 1800   # 30 minute
POLL_FORUM_URL = (
    os.environ.get("POLL_FORUM_URL") or f"{BASE_URL}/forum/2-desi-new-videoz-hd-sd/"
).strip()
POLL_MAX_POSTS = 5              # Ek baar mein max kitne naye posts bhejne hain

# Polling kis chat/user ko bhejni hai (Telegram chat/user ID)
# Agar env mein set nahi hai, toh OWNER_ID fallback use hoga.
POLL_TARGET_CHAT_ID = os.environ.get("POLL_TARGET_CHAT_ID", "").strip() or (
    str(OWNER_ID) if OWNER_ID is not None else ""
)


# ===============================================================
# 6. STORAGE (Colab + Google Drive)
# ===============================================================
# Colab par files runtime mein delete ho jaati hain.
# Agar Google Drive mount kiya hai, toh yahan path daalein:
#   /content/drive/MyDrive/telegram_bot_data
# Agar Drive nahi use kar rahe, toh khali chhod dein (local folder use hoga).

DATA_DIR = os.environ.get("DATA_DIR", "").strip()   # Khali = current folder

SENT_POSTS_FILE = "sent_posts.json"
USER_SETTINGS_FILE = "user_settings.json"
BOT_STATE_FILE = "bot_state.json"


# ===============================================================
# 7. HTTP SETTINGS
# ===============================================================
REQUEST_TIMEOUT = 20          # seconds
CONNECT_TIMEOUT = 6           # fast mirror fallback ke liye connect timeout
MAX_TITLE_LENGTH = 120        # Telegram message mein title kitna lamba dikhe
MAX_LINKS_PER_POST = 10       # Ek post mein max kitne streaming links dikhayein

# Proxy (agar chahiye). Colab par usually zaroorat nahi padti.
# Format: {"http": "http://user:pass@host:port", "https": "http://user:pass@host:port"}
PROXIES = {}


# ===============================================================
# 8. LOGGING
# ===============================================================
LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO").strip().upper()
