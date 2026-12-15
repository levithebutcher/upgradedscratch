# media_engine/media_prep.py
# ---------------------------------------------------------------
# Extracted stream downloader dispatcher + FFmpeg/FFprobe metadata,
# silent audio injection (prevent GIF conversion), and thumbnail prep.
# ---------------------------------------------------------------

import asyncio
import html
import logging
import os
from pathlib import Path
import re
import uuid

from formatter import _format_header_quote
from media_engine.downloader import (
    download_direct_stream,
    download_m3u8_stream,
    download_ytdlp_media,
    sanitize_filename,
)

logger = logging.getLogger(__name__)


def build_direct_caption(
    post: dict,
    *,
    part_idx: int = 1,
    total_parts: int = 1,
) -> str:
    """Build minimal clean quoted caption for delivered video (NO embed links)."""
    header = _format_header_quote(post, max_total_len=850)
    lines = [header]
    if total_parts > 1:
        lines.append(f"\n🎬 <b>Part {part_idx}/{total_parts}</b>")
    post_url = post.get("post_url") or ""
    if post_url:
        lines.append(f'\n🔗 <a href="{html.escape(post_url)}">Original Post</a>')
    return "\n".join(lines)


async def download_extracted_media(
    extracted: dict,
    dest_dir: Path,
    stem: str,
    *,
    progress_callback=None,
    cancel_event: asyncio.Event | None = None,
) -> Path:
    """Download extracted direct/m3u8/ytdlp stream into dest_dir using fast engine."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    m_type = (extracted.get("type") or "direct").lower()
    stream_url = extracted.get("url")
    headers = extracted.get("headers") or {}
    if not stream_url:
        raise RuntimeError("No stream URL returned by extractor")

    safe_stem = sanitize_filename(stem, default="video")[:72]
    raw_title = sanitize_filename(extracted.get("title") or f"{safe_stem}.mp4", default=f"{safe_stem}.mp4")
    ext = Path(raw_title).suffix.lower()
    if ext not in (".mp4", ".mkv", ".webm", ".mov", ".m4v"):
        ext = ".mp4"
    target_path = dest_dir / f"{safe_stem}_{uuid.uuid4().hex[:6]}{ext}"

    if m_type == "m3u8":
        target_path = target_path.with_suffix(".mp4")
        return await download_m3u8_stream(
            stream_url,
            target_path,
            headers=headers,
            progress_callback=progress_callback,
            cancel_event=cancel_event,
        )

    if m_type == "ytdlp":
        target_path = target_path.with_suffix(".mp4")
        return await download_ytdlp_media(
            stream_url,
            target_path,
            headers=headers,
            progress_callback=progress_callback,
            cancel_event=cancel_event,
        )

    return await download_direct_stream(
        stream_url,
        target_path,
        headers=headers,
        progress_callback=progress_callback,
        cancel_event=cancel_event,
    )


async def get_video_metadata(file_path: Path) -> tuple[int, int, int, bool]:
    """Inspect (duration_sec, width, height, has_audio) via ffprobe/ffmpeg."""
    import json

    dur, width, height, has_audio = 0.0, 0, 0, False
    cmd = [
        "ffprobe",
        "-v", "error",
        "-show_entries", "stream=codec_type,width,height,duration",
        "-show_entries", "format=duration",
        "-of", "json",
        str(file_path),
    ]
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        stdout, _ = await proc.communicate()
        if proc.returncode == 0 and stdout:
            data = json.loads(stdout.decode("utf-8", errors="ignore"))
            raw_dur = (data.get("format") or {}).get("duration")
            dur = float(raw_dur) if raw_dur else 0.0
            for s in data.get("streams") or []:
                ctype = s.get("codec_type")
                if ctype == "video" and width == 0:
                    width = int(s.get("width") or 0)
                    height = int(s.get("height") or 0)
                    if dur <= 0 and s.get("duration"):
                        try:
                            dur = float(s["duration"])
                        except (ValueError, TypeError):
                            pass
                elif ctype == "audio":
                    has_audio = True
    except Exception as e:
        logger.debug(f"ffprobe failed for {file_path.name}: {e}")

    if dur <= 0 or width == 0 or height == 0 or not has_audio:
        try:
            proc = await asyncio.create_subprocess_exec(
                "ffmpeg", "-i", str(file_path),
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.PIPE,
            )
            _, stderr = await proc.communicate()
            err_txt = stderr.decode("utf-8", errors="ignore")
            if dur <= 0:
                m = re.search(r"Duration:\s*(\d+):(\d+):(\d+(?:\.\d+)?)", err_txt)
                if m:
                    h, mins, secs = m.groups()
                    dur = int(h) * 3600 + int(mins) * 60 + float(secs)
            if width == 0 or height == 0:
                m_res = re.search(r"Stream\s+#\d+:\d+.*?Video:.*?,\s*(\d{2,5})x(\d{2,5})\b", err_txt, re.S)
                if not m_res:
                    m_res = re.search(r"Video:.*?\b(\d{3,5})x(\d{3,5})\b", err_txt)
                if m_res:
                    width = int(m_res.group(1))
                    height = int(m_res.group(2))
            if not has_audio:
                has_audio = bool(re.search(r"Stream\s+#\d+:\d+.*?Audio:", err_txt))
        except Exception:
            pass

    return int(round(dur)), width, height, has_audio


async def ensure_video_has_audio(file_path: Path) -> Path:
    """Inject silent AAC audio track when missing so Telegram shows a video player."""
    temp_fixed = file_path.with_name(f"fixed_{file_path.name}")
    cmd = [
        "ffmpeg", "-y", "-loglevel", "error",
        "-i", str(file_path),
        "-f", "lavfi", "-i", "anullsrc=channel_layout=stereo:sample_rate=44100",
        "-c:v", "copy", "-c:a", "aac", "-shortest", "-movflags", "+faststart",
        str(temp_fixed),
    ]
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        await proc.communicate()
        if proc.returncode == 0 and temp_fixed.exists() and temp_fixed.stat().st_size > 0:
            os.replace(temp_fixed, file_path)
            return file_path
    except Exception as e:
        logger.debug(f"Silent audio inject skipped: {e}")
    finally:
        temp_fixed.unlink(missing_ok=True)
    return file_path


async def generate_video_thumbnail(file_path: Path, thumb_path: Path, duration: int = 1) -> Path | None:
    """Extract frame JPG thumbnail from video."""
    seek_s = min(1, max(0, duration // 2))
    cmd = [
        "ffmpeg", "-y", "-loglevel", "error",
        "-ss", str(seek_s),
        "-i", str(file_path),
        "-vframes", "1", "-q:v", "2",
        str(thumb_path),
    ]
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        await proc.communicate()
        if thumb_path.exists() and thumb_path.stat().st_size > 0:
            return thumb_path
    except Exception:
        pass
    return None


async def prepare_video_for_upload(
    file_path: Path,
    custom_thumb_path: Path | None = None,
) -> tuple[Path, int, int, int, Path | None]:
    """Validate video stream, fix missing audio, gather metadata, generate thumb if needed."""
    duration, width, height, has_audio = await get_video_metadata(file_path)
    if width == 0 and height == 0 and duration <= 0:
        raise RuntimeError(f"Invalid media file (no video stream in {file_path.name})")

    if not has_audio and width > 0 and height > 0:
        file_path = await ensure_video_has_audio(file_path)
        duration, width, height, _ = await get_video_metadata(file_path)

    upload_duration = max(1, duration)
    thumb_path = custom_thumb_path if (custom_thumb_path and custom_thumb_path.exists()) else None
    if thumb_path is None:
        cand = file_path.parent / f"thumb_{uuid.uuid4().hex[:8]}.jpg"
        thumb_path = await generate_video_thumbnail(file_path, cand, upload_duration)

    return file_path, upload_duration, width, height, thumb_path
