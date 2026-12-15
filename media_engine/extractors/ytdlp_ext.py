import asyncio
import logging
from urllib.parse import urlparse
import yt_dlp
from media_engine.config_bridge import DEFAULT_USER_AGENT, COOKIES_FILE

logger = logging.getLogger(__name__)


def _ytdlp_extract_sync(url: str) -> dict:
    """Synchronous yt-dlp extraction to be executed in thread pool."""
    parsed = urlparse(url)
    referer = f"{parsed.scheme}://{parsed.netloc}/"

    ydl_opts = {
        "quiet": True,
        "no_warnings": True,
        "simulate": True,
        "format": "bestvideo[ext=mp4]+bestaudio[ext=m4a]/bestvideo+bestaudio/best[ext=mp4]/best",
        "geo_bypass": True,
        "nocheckcertificate": True,
        "extractor_args": {
            "youtube": {
                "player_client": ["android", "web"]
            },
            "generic": {
                "impersonate": ["chrome"]
            }
        },
        "http_headers": {
            "User-Agent": DEFAULT_USER_AGENT,
            "Referer": referer,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
            "Sec-Fetch-Mode": "navigate",
        },
    }

    if COOKIES_FILE:
        ydl_opts["cookiefile"] = COOKIES_FILE
        logger.info(f"Loaded cookies file for yt-dlp: {COOKIES_FILE}")

    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(url, download=False)
            if not info:
                return None

            # Handle playlists or single entries
            if "entries" in info and info["entries"]:
                info = info["entries"][0]

            title = info.get("title", "Video")
            ext = info.get("ext", "mp4")
            stream_url = info.get("url")
            headers = info.get("http_headers", {})
            requested_formats = info.get("requested_formats") or []

            # Multi-stream DASH / adaptive video+audio (e.g. YouTube 1080p/4K, Reddit, Vimeo):
            # Route directly through auto-highest-quality yt-dlp downloader + FFmpeg merge (no quality menu).
            if len(requested_formats) >= 2:
                return {
                    "type": "ytdlp",
                    "url": url,
                    "title": f"{title}.mp4",
                    "headers": headers,
                }

            # If formats are available and stream_url is not direct or is m3u8
            if not stream_url and "formats" in info:
                formats = [f for f in info["formats"] if f.get("url")]
                if formats:
                    best_fmt = formats[-1]
                    # Avoid downloading silent video-only stream if separate audio exists
                    if best_fmt.get("acodec") == "none" and best_fmt.get("vcodec") != "none":
                        return {
                            "type": "ytdlp",
                            "url": url,
                            "title": f"{title}.mp4",
                            "headers": headers,
                        }
                    stream_url = best_fmt.get("url")

            if stream_url:
                is_m3u8 = ".m3u8" in stream_url or info.get("protocol") in ("m3u8", "m3u8_native")
                return {
                    "type": "m3u8" if is_m3u8 else "direct",
                    "url": stream_url,
                    "title": f"{title}.{ext}",
                    "headers": headers
                }
    except Exception as e:
        err_msg = str(e)
        logger.debug(f"yt-dlp extraction failed for {url}: {err_msg}")
        if "404" in err_msg or "not found" in err_msg.lower():
            return {"error": "File deleted / Not Found on host (HTTP 404)"}
        if "522" in err_msg or "521" in err_msg or "523" in err_msg:
            return {"error": "Host server is down / connection timed out (HTTP 522)"}

    return None


async def extract_with_ytdlp(url: str) -> dict:
    """Async wrapper for yt-dlp extraction."""
    return await asyncio.to_thread(_ytdlp_extract_sync, url)
