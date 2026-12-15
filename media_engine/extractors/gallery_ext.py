import asyncio
import logging
from urllib.parse import urlparse

logger = logging.getLogger(__name__)

# Known image/gallery hosts where gallery-dl shines over video-only extractors
KNOWN_GALLERY_HOSTS = (
    "imgur.com", "pixiv.net", "danbooru.donmai.us", "gelbooru.com",
    "yande.re", "konachan.", "kemono.", "coomer.", "cyberdrop.",
    "bunkr.", "flickr.com", "deviantart.com", "artstation.com",
    "rule34.xxx", "sankakucomplex.com", "reddit.com", "redd.it"
)


def _check_gallery_sync(url: str) -> dict | None:
    """Checks whether gallery-dl has a dedicated non-generic extractor for the URL."""
    try:
        import gallery_dl.extractor as gdl_extractor
    except ImportError:
        return None

    parsed = urlparse(url)
    netloc = (parsed.hostname or "").lower()
    path = parsed.path.lower()

    # Guard against matching normal video pages unless host/route is clearly gallery-oriented
    is_known_host = any(h in netloc for h in KNOWN_GALLERY_HOSTS)
    if "reddit.com" in netloc and "/gallery/" not in path and "/comments/" not in path:
        is_known_host = False

    if not is_known_host:
        return None

    try:
        extr = gdl_extractor.find(url)
        if extr is not None:
            cat = getattr(extr, "category", "gallery")
            return {
                "type": "gallery",
                "url": url,
                "title": f"{cat}_gallery",
                "headers": {},
            }
    except Exception as e:
        logger.debug(f"gallery-dl probe failed for {url}: {e}")
    return None


async def extract_with_gallery_dl(url: str) -> dict | None:
    """Async check for supported multi-image/media gallery links."""
    return await asyncio.to_thread(_check_gallery_sync, url)
