import shutil
import asyncio
import logging
from pathlib import Path
from media_engine.config_bridge import DOWNLOAD_DIR, MIN_FREE_DISK_GB

try:
    import aioshutil
except ImportError:
    aioshutil = None

logger = logging.getLogger(__name__)


def get_free_disk_gb() -> float:
    """Returns the current free disk space in Gigabytes."""
    try:
        usage = shutil.disk_usage(DOWNLOAD_DIR)
        return usage.free / (1024 ** 3)
    except Exception:
        return 0.0


def check_free_disk_space(required_gb: float = MIN_FREE_DISK_GB) -> bool:
    """Checks whether the system has sufficient free disk space."""
    return get_free_disk_gb() >= required_gb


def remove_path(path: Path):
    """Safely removes a file or directory tree synchronously."""
    if not path:
        return
    try:
        p = Path(path)
        if p.is_file() or p.is_symlink():
            p.unlink(missing_ok=True)
        elif p.is_dir():
            shutil.rmtree(p, ignore_errors=True)
    except Exception as e:
        logger.warning(f"Failed to remove {path}: {e}")


async def async_remove_path(path: Path):
    """Non-blocking async removal of files or large directories using aioshutil."""
    if not path:
        return
    try:
        p = Path(path)
        if p.is_file() or p.is_symlink():
            await asyncio.to_thread(p.unlink, missing_ok=True)
        elif p.is_dir():
            if aioshutil is not None:
                await aioshutil.rmtree(p, ignore_errors=True)
            else:
                await asyncio.to_thread(shutil.rmtree, p, ignore_errors=True)
    except Exception as e:
        logger.warning(f"Failed to async-remove {path}: {e}")
