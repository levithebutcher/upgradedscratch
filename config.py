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
API_ID = _parse_int(os.environ.get("API_ID"), 0) or 0
API_HASH = os.environ.get("API_HASH", "").strip()
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip() or "YAHAN_APNA_TOKEN_DAALEIN"

OWNER_ID = _parse_int(os.environ.get("OWNER_ID"), None)
ADMIN_IDS = _parse_int_set(os.environ.get("ADMIN_IDS"))
if OWNER_ID is not None:
    ADMIN_IDS.add(OWNER_ID)


ALLOW_ALL_ADMINS = os.environ.get("ALLOW_ALL_ADMINS", "false").strip().lower() in ("1", "true", "yes", "on")


def is_admin(user_id: int | None) -> bool:
    """Check karein ki user bot admin/owner hai ya nahi (fails closed when unset)."""
    if user_id is None:
        return False
    if OWNER_ID is None and not ADMIN_IDS:
        return ALLOW_ALL_ADMINS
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

# Second IPS site: VideMMS24 (index.php?/ URL style)
VIDEMMS_MIRROR_DOMAINS = [
    "videmms24.com",
]
VIDEMMS_BASE_URL = (os.environ.get("VIDEMMS_BASE_URL") or "https://videmms24.com").strip().rstrip("/")
VIDEMMS_ENABLED = os.environ.get("VIDEMMS_ENABLED", "true").strip().lower() not in ("0", "false", "no", "off")

# Third IPS site: MMSTown
MMSTOWN_MIRROR_DOMAINS = [
    "mmstown.com",
]
MMSTOWN_BASE_URL = (os.environ.get("MMSTOWN_BASE_URL") or "https://mmstown.com").strip().rstrip("/")
MMSTOWN_ENABLED = os.environ.get("MMSTOWN_ENABLED", "true").strip().lower() not in ("0", "false", "no", "off")

# Fourth site: MmsBee (WordPress RetroTube video blog)
MMSBEE_MIRROR_DOMAINS = [
    "mmsbee42.run",
    "mmsbee42.autos",
]
MMSBEE_BASE_URL = (os.environ.get("MMSBEE_BASE_URL") or "https://mmsbee42.run").strip().rstrip("/")
MMSBEE_ENABLED = os.environ.get("MMSBEE_ENABLED", "true").strip().lower() not in ("0", "false", "no", "off")

# Fifth & sixth sites: DesiHub & DesiBabe (shared Next.js direct-MP4 template)
DESIHUB_MIRROR_DOMAINS = [
    "desihub.sh",
]
DESIHUB_BASE_URL = (os.environ.get("DESIHUB_BASE_URL") or "https://desihub.sh").strip().rstrip("/")
DESIHUB_ENABLED = os.environ.get("DESIHUB_ENABLED", "true").strip().lower() not in ("0", "false", "no", "off")

DESIBABE_MIRROR_DOMAINS = [
    "desibabe.co",
]
DESIBABE_BASE_URL = (os.environ.get("DESIBABE_BASE_URL") or "https://desibabe.co").strip().rstrip("/")
DESIBABE_ENABLED = os.environ.get("DESIBABE_ENABLED", "true").strip().lower() not in ("0", "false", "no", "off")

MMSMAZA_MIRROR_DOMAINS = [
    "mmsmaza.watch",
    "mmsmaza.im",
]
MMSMAZA_BASE_URL = (os.environ.get("MMSMAZA_BASE_URL") or "https://mmsmaza.watch").strip().rstrip("/")
MMSMAZA_ENABLED = os.environ.get("MMSMAZA_ENABLED", "true").strip().lower() not in ("0", "false", "no", "off")

DESIJUGAR_MIRROR_DOMAINS = [
    "desijugar.me",
]
DESIJUGAR_BASE_URL = (os.environ.get("DESIJUGAR_BASE_URL") or "https://desijugar.me").strip().rstrip("/")
DESIJUGAR_ENABLED = os.environ.get("DESIJUGAR_ENABLED", "true").strip().lower() not in ("0", "false", "no", "off")

OMAAL63_MIRROR_DOMAINS = [
    "omaal63.net",
]
OMAAL63_BASE_URL = (os.environ.get("OMAAL63_BASE_URL") or "https://omaal63.net").strip().rstrip("/")
OMAAL63_ENABLED = os.environ.get("OMAAL63_ENABLED", "true").strip().lower() not in ("0", "false", "no", "off")

ALL_SITE_DOMAINS = (
    SITE_DOMAINS
    + VIDEMMS_MIRROR_DOMAINS
    + MMSTOWN_MIRROR_DOMAINS
    + MMSBEE_MIRROR_DOMAINS
    + DESIHUB_MIRROR_DOMAINS
    + DESIBABE_MIRROR_DOMAINS
    + MMSMAZA_MIRROR_DOMAINS
    + DESIJUGAR_MIRROR_DOMAINS
    + OMAAL63_MIRROR_DOMAINS
)

# Forum page / post page ke URL patterns
TOPIC_URL_PATTERN = "/topic/"        # Post ka URL isme hota hai
FORUM_URL_PATTERN = "/forum/"        # Forum/category page ka URL


# ===============================================================
# 3. STREAMING PROVIDERS + MIRRORS + AD EXCLUSIONS
# ===============================================================
# Har provider ke multiple mirror domains / domain rules ho sakte hain.
# Rules ending with '.' (jaise 'dood.') prefix/subdomain match karti hain;
# rules containing '.' exact/subdomain match karti hain;
# plain tokens (jaise 'streamwish') domain mein substring match karti hain.

STREAMING_PROVIDERS = {
    "streamtape": [
        "streamtape.com",
        "streamtape.to",
        "streamtape.net",
        "streamta.pe",
        "strtape.cloud",
        "strtape",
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
        "tapecontent",
        "watchadsontape",
        "tapeblocker",
        "adblockeronstape",
        "advertape",
        "streamta.site",
        "tpead.net",
        "advertape.net",
        "strtapeadblock.me",
        "gettapeads.com",
        "streamtapeadblock.art",
        "streamtapeadblockuser.xyz",
        "advtpe.com",
    ],
    "streamfiles": [
        "streamfiles.net",
        "streamfile.net",
        "streamfiles.com",
        "streamfiles.to",
        "streamfile",
    ],
    "vidara": [
        "vidara.to",
        "vidara.so",
        "vidavra.com",
        "pioqthn.com",
        "sufgbva.com",
        "vidara",
    ],
    "lplaygo": [
        "lplaygo.com",
        "luplaylu.com",
        "iplaygo.com",
        "lulust.com",
        "lulust.net",
        "lulust.org",
        "lulust.to",
        "lulust.",
        "luluvid.com",
        "luluvid.net",
        "luluvid",
        "luluvido",
        "luluvise",
        "lulustream",
        "luluvdo",
        "playgo.",
        "lplay.to",
        "732eg54de642sa.sbs",
        "d00ds.site",
    ],
    "doodstream": [
        "doodstream",
        "dood.",
        "ds2play",
        "do0od",
        "d000d",
        "d0o0d",
    ],
    "streamwish": [
        "streamwish",
        "wishembed",
        "wishfast",
        "flaswish",
        "swhoi",
        "sfastwish",
        "embedwish",
    ],
    "filelions": [
        "filelions",
        "lionembed",
    ],
    "abstream": [
        "abstream",
        "abysscdn",
    ],
    "uqload": [
        "uqload",
    ],
    "streamcash": [
        "streamcash",
    ],
    "dropload": [
        "dropload",
    ],
    "mixdrop": [
        "mixdrop",
        "mdzsmutpcvykb",
    ],
    "streamruby": [
        "streamruby",
    ],
}

# Paid filelockers (CAPTCHA / premium paywall / timers) — completely ignored
FILELOCKER_DOMAINS = (
    "rapidgator.net",
    "rapidgator.asia",
    "rapidgator.com",
    "rg.to",
    "k2s.cc",
    "keep2share.cc",
    "k2s.club",
    "tezfiles.com",
    "publish2.me",
    "fboom.me",
    "fileboom.me",
    "depfile.com",
    "filejoker.net",
    "nitroflare.com",
    "nitro.download",
    "turbobit.net",
    "turbobit.pw",
    "turb.pw",
    "hitfile.net",
    "katfile.com",
    "katfile.cloud",
    "ddownload.com",
    "ddl.to",
    "uploadgig.com",
    "uploaded.net",
    "ul.to",
    "mexa.sh",
    "alfafile.net",
    "upstore.net",
    "fikper.com",
    "rosefile.net",
    "daofile.com",
    "filerice.com",
    "drop.download",
    "dropapk.to",
    "hexupload.net",
    "icerbox.com",
    "cloudfam.io",
    "seen.st",
    "upfiles.com",
    "d.torupload.com",
    "myupload.us",
    "fredl.ru",
)

# Ad / tracker / filelocker domains jo ignore kiye jayenge
EXCLUDED_STREAMING_DOMAINS = (
    "frdl.io",
    "frdl.my",
    "ottlinks.top",
    "a-ads.com",
    "tsyndicate.com",
    "doubleclick.net",
    "exoclick.com",
    "juicyads.com",
    *FILELOCKER_DOMAINS,
)

# Default priority order (user /priority se badal sakta hai)
DEFAULT_PRIORITY = [
    "streamtape",
    "streamfiles",
    "vidara",
    "lplaygo",
    "doodstream",
    "streamwish",
    "filelions",
    "abstream",
    "uqload",
    "streamcash",
    "dropload",
    "mixdrop",
    "streamruby",
    "xvideotube",
    "leakedzone",
    "thotplay",
    "livecamrips",
    "dataraid",
    "erome",
    "embed",
    "direct_mp4",
]


# ===============================================================
# 4. MODES
# ===============================================================
DEFAULT_MODE = "poster"   # "poster" ya "direct"


# ===============================================================
# 5. POLLING (RSS-JAISA)
# ===============================================================
POLL_INTERVAL_SECONDS = 1800   # 30 minute
POLL_SCOPE = (os.environ.get("POLL_SCOPE") or "site").strip().lower()
if POLL_SCOPE not in ("site", "single"):
    POLL_SCOPE = "site"
POLL_FORUM_URL = (
    os.environ.get("POLL_FORUM_URL") or f"{BASE_URL}/forum/2-desi-new-videoz-hd-sd/"
).strip()
POLL_MAX_POSTS = 5

ENV_POLL_TARGET_CHAT_ID = os.environ.get("POLL_TARGET_CHAT_ID", "").strip()
POLL_TARGET_CHAT_ID = ENV_POLL_TARGET_CHAT_ID or (
    str(OWNER_ID) if OWNER_ID is not None else ""
)
# Forum Topics routing (ButcherDump supergroup): progress stays in General (None)
POLL_FORUM_CHAT_ID = os.environ.get("POLL_FORUM_CHAT_ID", "-1005987527187").strip()
POLL_DROPMMS_THREAD_ID = _parse_int(os.environ.get("POLL_DROPMMS_THREAD_ID"), 393)
POLL_VIDEMMS_THREAD_ID = _parse_int(os.environ.get("POLL_VIDEMMS_THREAD_ID"), 391)
POLL_MMSTOWN_THREAD_ID = _parse_int(os.environ.get("POLL_MMSTOWN_THREAD_ID"), 891)
POLL_MMSBEE_THREAD_ID = _parse_int(os.environ.get("POLL_MMSBEE_THREAD_ID"), 899)
POLL_DESIHUB_THREAD_ID = _parse_int(os.environ.get("POLL_DESIHUB_THREAD_ID"), 907)
POLL_DESIBABE_THREAD_ID = _parse_int(os.environ.get("POLL_DESIBABE_THREAD_ID"), 908)
POLL_MMSMAZA_THREAD_ID = _parse_int(os.environ.get("POLL_MMSMAZA_THREAD_ID"), 1034)
POLL_DESIJUGAR_THREAD_ID = _parse_int(os.environ.get("POLL_DESIJUGAR_THREAD_ID"), 1035)
POLL_OMAAL63_THREAD_ID = _parse_int(os.environ.get("POLL_OMAAL63_THREAD_ID"), 1036)
POLL_WATCHLIST_THREAD_ID = _parse_int(os.environ.get("POLL_WATCHLIST_THREAD_ID"), 1066)


# ===============================================================
# 6. STORAGE (Colab + Google Drive)
# ===============================================================
DATA_DIR = os.environ.get("DATA_DIR", "").strip()   # Khali = current folder
MONGODB_URI = os.environ.get("MONGODB_URI", "").strip()
MONGODB_DB_NAME = os.environ.get("MONGODB_DB_NAME", "butcherscraper").strip() or "butcherscraper"

SENT_POSTS_FILE = "sent_posts.json"
SENT_FINGERPRINTS_FILE = "sent_fingerprints.json"
WATCHLIST_FINGERPRINTS_FILE = "watchlist_fingerprints.json"
USER_SETTINGS_FILE = "user_settings.json"
BOT_STATE_FILE = "bot_state.json"


# ===============================================================
# 7. HTTP SETTINGS
# ===============================================================
REQUEST_TIMEOUT = 20          # seconds
CONNECT_TIMEOUT = 6           # fast mirror fallback ke liye connect timeout
MAX_TITLE_LENGTH = 120        # Telegram message mein title kitna lamba dikhe
MAX_LINKS_PER_POST = 0        # 0 = unlimited (selected priority provider ke saare links)
MAX_RANGE_PAGES = 25          # Standard users: max pages cap for date/time scans
MAX_SCRAPE_RESULTS = 25       # Standard users: max posts cap per scrape run
ADMIN_MAX_RANGE_PAGES = 250   # Admin IDs: deep scan cap for wide date/time ranges
ADMIN_MAX_LATEST_N = 500      # Admin IDs: max count allowed for Latest N
FORUM_CACHE_TTL = 600         # /forums list cache duration (seconds)

# Proxy configuration (optional)
HTTP_PROXY = os.environ.get("HTTP_PROXY", "").strip()
HTTPS_PROXY = os.environ.get("HTTPS_PROXY", "").strip()
SCRAPER_PROXY = os.environ.get("SCRAPER_PROXY", "").strip()

PROXIES = {}
if HTTP_PROXY:
    PROXIES["http"] = HTTP_PROXY
if HTTPS_PROXY:
    PROXIES["https"] = HTTPS_PROXY

SCRAPER_PROXIES = {}
if SCRAPER_PROXY:
    SCRAPER_PROXIES["http"] = SCRAPER_PROXY
    SCRAPER_PROXIES["https"] = SCRAPER_PROXY
elif PROXIES:
    SCRAPER_PROXIES = dict(PROXIES)


# ===============================================================
# 8. MODE 2 (DIRECT VIDEO ENGINE & CREDENTIALS)
# ===============================================================
STREAMTAPE_LOGIN = os.environ.get("STREAMTAPE_LOGIN", "").strip()
STREAMTAPE_KEY = os.environ.get("STREAMTAPE_KEY", "").strip()
STREAMTAPE_LOGIN_2 = os.environ.get("STREAMTAPE_LOGIN_2", "").strip()
STREAMTAPE_KEY_2 = os.environ.get("STREAMTAPE_KEY_2", "").strip()
LPLAYGO_KEY = os.environ.get("LPLAYGO_KEY", "").strip()
STREAMFILE_KEY = os.environ.get("STREAMFILE_KEY", "").strip()

_REPO_ROOT = os.path.dirname(os.path.abspath(__file__))
DIRECT_TEMP_DIR = (
    os.environ.get("DIRECT_TEMP_DIR", "").strip()
    or os.path.join(_REPO_ROOT, "temp", "direct_jobs")
)
DIRECT_SESSION_DIR = (
    os.environ.get("DIRECT_SESSION_DIR", "").strip()
    or os.path.join(_REPO_ROOT, "temp", "mtproto_sessions")
)
try:
    TELEGRAM_DC_ID = max(1, min(5, int(os.environ.get("TELEGRAM_DC_ID", "5") or "5")))
except ValueError:
    TELEGRAM_DC_ID = 5
DIRECT_PROGRESS_INTERVAL = float(os.environ.get("DIRECT_PROGRESS_INTERVAL", "4.5") or 4.5)
DIRECT_MIN_FREE_DISK_GB = float(os.environ.get("MIN_FREE_DISK_GB", "2.0") or 2.0)
DIRECT_MAX_SPLIT_BYTES = int(1.90 * 1024 * 1024 * 1024)  # 1.90 GiB safe under 2 GB Telegram limit


# ===============================================================
# 9. LOGGING
# ===============================================================
LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO").strip().upper()
