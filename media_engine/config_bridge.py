# media_engine/config_bridge.py
# ---------------------------------------------------------------
# Bridges parasite config.py/.env settings into the ported
# extractor, downloader, and splitter modules.
# ---------------------------------------------------------------

from pathlib import Path
import os

from config import (
    API_HASH,
    API_ID,
    BOT_TOKEN,
    DATA_DIR,
    DIRECT_MAX_SPLIT_BYTES,
    DIRECT_MIN_FREE_DISK_GB,
    DIRECT_SESSION_DIR,
    DIRECT_TEMP_DIR,
    FILELOCKER_DOMAINS,
    LPLAYGO_KEY,
    STREAMFILE_KEY,
    STREAMTAPE_KEY,
    STREAMTAPE_KEY_2,
    STREAMTAPE_LOGIN,
    STREAMTAPE_LOGIN_2,
    TELEGRAM_DC_ID,
)

ROOT_DIR = Path(DATA_DIR) if DATA_DIR else Path(__file__).resolve().parent.parent
DOWNLOAD_DIR = Path(DIRECT_TEMP_DIR)
TEMP_DIR = Path(DIRECT_TEMP_DIR) / "work"
EXTRACT_DIR = Path(DIRECT_TEMP_DIR) / "extract"

DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
TEMP_DIR.mkdir(parents=True, exist_ok=True)
EXTRACT_DIR.mkdir(parents=True, exist_ok=True)

MIN_FREE_DISK_GB = DIRECT_MIN_FREE_DISK_GB
MAX_SPLIT_SIZE_BYTES = DIRECT_MAX_SPLIT_BYTES

def _safe_int_env(name: str, default: int) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


ARIA2_CONNECTIONS = max(1, min(16, _safe_int_env("ARIA2_CONNECTIONS", 16)))
ARIA2_RPC_PORT = _safe_int_env("ARIA2_RPC_PORT", 6800)
ARIA2_RPC_SECRET = os.environ.get("ARIA2_RPC_SECRET", "").strip()

COOKIES_FILE = None
_cookie_cand = ROOT_DIR / "cookies.txt"
if _cookie_cand.exists() and _cookie_cand.stat().st_size > 0:
    COOKIES_FILE = str(_cookie_cand.resolve())

DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

__all__ = [
    "API_HASH",
    "API_ID",
    "BOT_TOKEN",
    "ROOT_DIR",
    "DOWNLOAD_DIR",
    "TEMP_DIR",
    "EXTRACT_DIR",
    "DIRECT_SESSION_DIR",
    "TELEGRAM_DC_ID",
    "MIN_FREE_DISK_GB",
    "MAX_SPLIT_SIZE_BYTES",
    "ARIA2_CONNECTIONS",
    "ARIA2_RPC_PORT",
    "ARIA2_RPC_SECRET",
    "COOKIES_FILE",
    "DEFAULT_USER_AGENT",
    "STREAMTAPE_LOGIN",
    "STREAMTAPE_KEY",
    "STREAMTAPE_LOGIN_2",
    "STREAMTAPE_KEY_2",
    "LPLAYGO_KEY",
    "STREAMFILE_KEY",
    "FILELOCKER_DOMAINS",
]
