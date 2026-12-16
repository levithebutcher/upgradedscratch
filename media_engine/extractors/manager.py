import logging
from urllib.parse import urlparse
from media_engine.config_bridge import FILELOCKER_DOMAINS
from media_engine.extractors.video_hosts import (
    clear_visited_video_hosts,
    extract_from_video_hosts,
    reset_visited_video_hosts,
)
from media_engine.extractors.direct_hosts import (
    extract_from_direct_hosts,
    is_shortener_host,
    bypass_url_shortener,
)
from media_engine.extractors.ytdlp_ext import extract_with_ytdlp
from media_engine.extractors.gallery_ext import extract_with_gallery_dl
from media_engine.extractors.general_ext import extract_from_general_website
from media_engine.extractors.browser_ext import (
    clear_playwright_budget,
    extract_with_playwright,
    reset_playwright_budget,
)

logger = logging.getLogger(__name__)

DIRECT_EXTENSIONS = {
    ".mp4", ".mkv", ".webm", ".mov", ".m3u8",
    ".zip", ".rar", ".7z", ".tar", ".gz"
}


def _is_filelocker_host(netloc: str) -> bool:
    host = (netloc or "").lower().lstrip(".")
    if host.startswith("www."):
        host = host[4:]
    return bool(host) and any(host == dom or host.endswith("." + dom) for dom in FILELOCKER_DOMAINS)


async def extract_media_link(url: str, _depth: int = 0) -> dict:
    """
    Sequentially resolves target video/archive/gallery from a page URL:
    0. URL Shortener bypass (ouo.io / ouo.press) with recursive re-dispatch
    0.1 Specialized Video Hosts (Streamtape, Doodstream, Mixdrop, Streamwish, FileLions, Lulu/Lplaygo, etc.)
    0.5 Direct File/Cloud Hosts (Buzzheavier, MediaFire, Yandex.Disk, 1Fichier, SwissTransfer, pCloud, TeraBox, Qiwi)
    1. Direct file link check (verifying it's not a web player page)
    2. yt-dlp native extraction (auto highest quality DASH + 1000+ sites)
    3. gallery-dl extraction (Imgur, Reddit galleries, Pixiv, image boards)
    4. Universal General Website Extractor (HTML5, OpenGraph, JSON-LD, iframes, JWPlayer, packed JS)
    5. Playwright headless network sniffer (dynamic JS / SPA / Cloudflare protected pages)
    """
    parsed = urlparse(url)
    netloc = (parsed.hostname or "").lower()
    clean_path = parsed.path.lower()
    pw_budget_token = reset_playwright_budget() if _depth == 0 else None
    vh_budget_token = reset_visited_video_hosts() if _depth == 0 else None

    try:
        return await _extract_media_link_inner(url, parsed, netloc, clean_path, _depth=_depth)
    finally:
        clear_visited_video_hosts(vh_budget_token)
        clear_playwright_budget(pw_budget_token)


async def _extract_media_link_inner(url: str, parsed, netloc: str, clean_path: str, _depth: int = 0) -> dict:
    if _is_filelocker_host(netloc):
        logger.info(f"Ignoring paid filelocker host ({netloc}): {url}")
        return None

    # 0. URL Shortener Bypass (prevents loop via _depth <= 2)
    if _depth < 2 and is_shortener_host(netloc):
        logger.info(f"[Tier 0] Bypassing URL shortener for {url}")
        resolved_url = await bypass_url_shortener(url)
        if resolved_url and resolved_url != url:
            logger.info(f"[Tier 0] Shortener resolved -> {resolved_url}")
            return await extract_media_link(resolved_url, _depth=_depth + 1)

    # 0.1 Specialized Video Hosts Resolver (Streamtape, Doodstream, Mixdrop, Lplaygo, etc.)
    logger.info(f"[Tier 0] Checking specialized video host extractors for {url}")
    host_res = await extract_from_video_hosts(url, raise_unavailable=True)
    if host_res and host_res.get("url"):
        logger.info(f"[Tier 0] Video host resolver extracted stream: {host_res.get('title')}")
        return host_res

    # 0.5 Direct Cloud/File Hosts Resolver (Buzzheavier, MediaFire, Yandex.Disk, 1Fichier, SwissTransfer, etc.)
    direct_host_res = await extract_from_direct_hosts(url)
    if direct_host_res and direct_host_res.get("url"):
        logger.info(f"[Tier 0.5] Direct host resolver extracted link: {direct_host_res.get('title')}")
        return direct_host_res

    # 1. Direct media link check (ensure it is NOT a webpage route like /v/, /e/, /watch/)
    is_web_player_route = any(p in clean_path for p in ("/v/", "/e/", "/watch/", "/embed/", "/view/", "/play/", "/file/", "/f/", "/d/"))
    if not is_web_player_route:
        for ext in DIRECT_EXTENSIONS:
            if clean_path.endswith(ext):
                is_m3u8 = clean_path.endswith(".m3u8")
                title = url.split("/")[-1].split("?")[0]
                logger.info(f"Direct media link recognized: {title}")
                return {
                    "type": "m3u8" if is_m3u8 else "direct",
                    "url": url,
                    "title": title,
                    "headers": {}
                }

    # 2. Try yt-dlp (single streams OR auto-highest-quality DASH merge)
    logger.info(f"[Tier 1] Attempting yt-dlp extraction for {url}")
    result = await extract_with_ytdlp(url)
    if result:
        if result.get("url"):
            logger.info(f"[Tier 1] yt-dlp successfully resolved stream: {result.get('title')}")
            return result
        elif result.get("error"):
            logger.warning(f"Aborting downstream extractors for {url}: {result.get('error')}")
            raise RuntimeError(result.get("error"))

    # 3. Try gallery-dl for image galleries/albums
    gallery_res = await extract_with_gallery_dl(url)
    if gallery_res and gallery_res.get("url"):
        logger.info(f"[Tier 2] gallery-dl recognized gallery: {gallery_res.get('title')}")
        return gallery_res

    # 4. Universal General Website Extractor
    logger.info(f"[Tier 3] Running Universal General Website Extractor for {url}")
    result = await extract_from_general_website(url)
    if result and result.get("url"):
        logger.info(f"[Tier 3] General Website Extractor extracted stream: {result.get('title')}")
        return result

    # 5. Try Playwright
    logger.info(f"[Tier 4] Falling back to Playwright headless browser for {url}")
    result = await extract_with_playwright(url)
    if result and result.get("url"):
        logger.info(f"[Tier 4] Playwright intercepted media: {result.get('title')}")
        return result

    logger.warning(f"All extraction tiers failed to find media for {url}")
    return None
