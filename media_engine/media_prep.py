# media_engine/media_prep.py
# ---------------------------------------------------------------
# Extracted stream downloader dispatcher + FFmpeg/FFprobe metadata,
# silent audio injection (prevent GIF conversion), and thumbnail prep.
# ---------------------------------------------------------------

import asyncio
import html
import io
import logging
import os
from pathlib import Path
import re
import uuid

try:
    from PIL import Image, ImageStat
    _HAS_PILLOW = True
except ImportError:
    Image = None
    ImageStat = None
    _HAS_PILLOW = False

from formatter import _format_header_quote, format_related_topics_block
from media_engine.downloader import (
    download_direct_stream,
    download_m3u8_stream,
    download_ytdlp_media,
    sanitize_filename,
)

logger = logging.getLogger(__name__)


def _format_missing_caption_line(skipped_notes: list[tuple[int, str]] | None) -> str:
    if not skipped_notes:
        return ""
    if len(skipped_notes) == 1:
        idx, reason = skipped_notes[0]
        short_r = (reason or "failed").strip()[:48]
        return f"⚠️ <i>Missing: Video #{idx} (<code>{html.escape(short_r)}</code>)</i>"
    shown = ", ".join(f"#{idx}" for idx, _ in skipped_notes[:5])
    if len(skipped_notes) > 5:
        shown += f" +{len(skipped_notes) - 5} more"
    return f"⚠️ <i>Missing Videos: {shown} (failed/deleted)</i>"


def build_direct_caption(
    post: dict,
    *,
    part_idx: int = 1,
    total_parts: int = 1,
    skipped_notes: list[tuple[int, str]] | None = None,
    caption_badge: str = "",
) -> str:
    """Build minimal clean quoted caption for delivered video (with optional badge, related/attached links, and missing note)."""
    attached_from_id = str(post.get("attached_from_id") or "").strip()
    attached_from_url = str(post.get("attached_from_url") or "").strip()
    rel_line = (
        ""
        if attached_from_id
        else format_related_topics_block(post.get("related_topics") or [], compact=True)
    )
    attached_line = (
        f"📎 <b>Attached Topic</b> (from #{html.escape(attached_from_id)})"
        if attached_from_id
        else ""
    )
    extra_reserve = 0
    if skipped_notes:
        extra_reserve += 110
    if caption_badge:
        extra_reserve += len(caption_badge) + 8
    if attached_line:
        extra_reserve += len(attached_line) + 24
    if rel_line:
        extra_reserve += len(rel_line) + 8
    max_hdr = max(180, 880 - extra_reserve)
    header = _format_header_quote(post, max_total_len=max_hdr)
    lines = [header]
    if caption_badge:
        lines.append(f"\n{caption_badge}")
    if attached_line:
        lines.append(f"\n{attached_line}")
    if total_parts > 1:
        lines.append(f"\n🎬 <b>Part {part_idx}/{total_parts}</b>")
    post_url = post.get("post_url") or ""
    if attached_from_url and post_url:
        lines.append(
            f'\n🔗 <a href="{html.escape(attached_from_url)}">Related Topic</a>'
            f' • <a href="{html.escape(post_url)}">Original Post</a>'
        )
    elif post_url:
        lines.append(f'\n🔗 <a href="{html.escape(post_url)}">Original Post</a>')
    if rel_line:
        lines.append(f"\n{rel_line}")
    miss_line = _format_missing_caption_line(skipped_notes)
    if miss_line:
        lines.append(f"\n{miss_line}")
    return "\n".join(lines)


def build_skipped_card(
    post: dict,
    *,
    reason: str,
    host: str = "",
    vid_idx: int = 0,
    total_vids: int = 0,
) -> str:
    """Build minimal Mode-1-style quoted postcard for a skipped post or video link (no dead stream links)."""
    header = _format_header_quote(post, max_total_len=850)
    lines = [header, ""]

    post_url = post.get("post_url") or ""
    if post_url:
        lines.append(f'🔗 <a href="{html.escape(post_url)}">Original Post</a>')
        lines.append("")

    clean_reason = (reason or "Failed").strip()
    clean_host = (host or "").strip()
    if not clean_host and ":" in clean_reason:
        prefix, _, rest = clean_reason.partition(":")
        if prefix.strip() and " " not in prefix.strip() and len(prefix.strip()) <= 24:
            clean_host = prefix.strip()
            clean_reason = rest.strip()
    elif clean_host and clean_reason.lower().startswith(f"{clean_host.lower()}:"):
        clean_reason = clean_reason[len(clean_host) + 1 :].strip()

    if vid_idx > 0 and total_vids > 0:
        badge = f"⚠️ <b>Skipped Video {vid_idx}/{total_vids}</b>"
    else:
        badge = "⚠️ <b>Skipped Post</b>"
    if clean_host:
        badge += f" • <code>{html.escape(clean_host)}</code>"

    lines.append(f"<blockquote>{badge}\n• <code>{html.escape(clean_reason[:240])}</code></blockquote>")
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


_VIDEO_THUMB_MAX_DIM = 320
_VIDEO_THUMB_MAX_BYTES = 180 * 1024
_VIDEO_THUMB_MIN_LUMA = 14.0


def _normalize_video_thumbnail_sync(
    src_path: Path,
    dst_path: Path | None = None,
    *,
    remove_source: bool = False,
) -> tuple[Path | None, float]:
    """Normalize image into Telegram video thumbnail spec (RGB JPEG <= 320px, <= 180 KB)."""
    if not src_path or not src_path.exists() or src_path.stat().st_size <= 0:
        return None, 0.0

    out_path = dst_path or src_path.with_suffix(".jpg")
    if not _HAS_PILLOW or Image is None or ImageStat is None:
        if src_path.stat().st_size > 200 * 1024:
            return None, 0.0
        if out_path != src_path:
            os.replace(src_path, out_path)
        return out_path, 50.0

    resample = getattr(getattr(Image, "Resampling", Image), "LANCZOS", Image.BICUBIC)
    try:
        with Image.open(src_path) as im:
            rgb = im.convert("RGB")
            w, h = rgb.size
            if w <= 0 or h <= 0:
                return None, 0.0
            if max(w, h) > _VIDEO_THUMB_MAX_DIM:
                rgb.thumbnail((_VIDEO_THUMB_MAX_DIM, _VIDEO_THUMB_MAX_DIM), resample)
            luma = float(ImageStat.Stat(rgb.convert("L")).mean[0])

            encoded: bytes | None = None
            for q in (88, 76, 62, 48):
                buf = io.BytesIO()
                rgb.save(buf, format="JPEG", quality=q, optimize=True)
                data = buf.getvalue()
                if len(data) <= _VIDEO_THUMB_MAX_BYTES:
                    encoded = data
                    break
            if encoded is None:
                rgb.thumbnail((240, 240), resample)
                buf = io.BytesIO()
                rgb.save(buf, format="JPEG", quality=55, optimize=True)
                encoded = buf.getvalue()

        if len(encoded) > 200 * 1024:
            return None, 0.0
        out_path.write_bytes(encoded)
        if remove_source and out_path != src_path:
            src_path.unlink(missing_ok=True)
        return out_path, luma
    except Exception as e:
        logger.debug(f"Video thumbnail normalize failed ({src_path.name}): {e}")
        return None, 0.0


async def normalize_video_thumbnail(
    src_path: Path,
    dst_path: Path | None = None,
    *,
    remove_source: bool = False,
) -> Path | None:
    """Async wrapper converting any image to Telegram-compliant <=320px <=180KB RGB JPEG."""
    norm_path, _ = await asyncio.to_thread(
        _normalize_video_thumbnail_sync, src_path, dst_path, remove_source=remove_source
    )
    return norm_path


async def _run_thumb_ffmpeg(
    file_path: Path,
    seek_s: int,
    out_path: Path,
    *,
    use_thumb_filter: bool,
) -> bool:
    """Extract one scaled frame via fast input-side seek and optional histogram filter."""
    scale_expr = (
        f"scale='min({_VIDEO_THUMB_MAX_DIM},iw)':'min({_VIDEO_THUMB_MAX_DIM},ih)':"
        "force_original_aspect_ratio=decrease"
    )
    vf_expr = f"thumbnail=n=12,{scale_expr}" if use_thumb_filter else scale_expr
    cmd = [
        "ffmpeg", "-y", "-loglevel", "error",
        "-ss", str(max(0, int(seek_s))),
        "-i", str(file_path),
        "-vf", vf_expr,
        "-frames:v", "1", "-q:v", "2",
        str(out_path),
    ]
    proc = None
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        await asyncio.wait_for(proc.communicate(), timeout=20.0)
        return proc.returncode == 0 and out_path.exists() and out_path.stat().st_size > 0
    except Exception:
        if proc is not None and proc.returncode is None:
            try:
                proc.kill()
            except Exception:
                pass
        return False


def _thumb_seek_offsets(duration: int) -> list[int]:
    """Choose representative non-intro seek timestamps with dark-frame retry."""
    dur = max(1, int(duration or 1))
    if dur >= 12:
        s1 = max(3, min(int(dur * 0.18), 45))
        s2 = min(dur - 1, max(s1 + 2, int(dur * 0.48)))
        raw = [s1, s2, 0]
    elif dur >= 4:
        s1 = max(2, dur // 3)
        s2 = min(dur - 1, max(1, (dur * 2) // 3))
        raw = [s1, s2, 0]
    else:
        raw = [max(0, dur // 2), 0]

    seen: set[int] = set()
    ordered: list[int] = []
    for s in raw:
        if s not in seen:
            seen.add(s)
            ordered.append(s)
    return ordered


async def generate_video_thumbnail(file_path: Path, thumb_path: Path, duration: int = 1) -> Path | None:
    """Extract smart non-black scaled JPEG frame from video complying with Telegram limits."""
    dur = max(1, int(duration or 1))
    seeks = _thumb_seek_offsets(dur)
    use_filter = dur >= 5
    best_path: Path | None = None
    best_luma = -1.0

    for idx, seek_s in enumerate(seeks):
        tmp_raw = thumb_path.with_name(f"{thumb_path.stem}_try{idx}_{uuid.uuid4().hex[:6]}.jpg")
        ok = await _run_thumb_ffmpeg(file_path, seek_s, tmp_raw, use_thumb_filter=use_filter)
        if not ok and use_filter:
            ok = await _run_thumb_ffmpeg(file_path, seek_s, tmp_raw, use_thumb_filter=False)
        if not ok:
            tmp_raw.unlink(missing_ok=True)
            continue

        norm_cand = thumb_path.with_name(f"{thumb_path.stem}_norm{idx}.jpg")
        norm_path, luma = await asyncio.to_thread(_normalize_video_thumbnail_sync, tmp_raw, norm_cand)
        tmp_raw.unlink(missing_ok=True)
        if norm_path is None:
            norm_cand.unlink(missing_ok=True)
            continue

        if luma > best_luma:
            if best_path is not None and best_path != norm_path:
                best_path.unlink(missing_ok=True)
            best_path = norm_path
            best_luma = luma
        else:
            norm_path.unlink(missing_ok=True)

        if luma >= _VIDEO_THUMB_MIN_LUMA:
            break

    if best_path is None or not best_path.exists():
        return None
    if best_path != thumb_path:
        os.replace(best_path, thumb_path)
    return thumb_path if (thumb_path.exists() and thumb_path.stat().st_size > 0) else None


async def prepare_video_for_upload(
    file_path: Path,
    custom_thumb_path: Path | None = None,
) -> tuple[Path, int, int, int, Path | None]:
    """Validate video stream, fix missing audio, gather metadata, generate smart frame thumb."""
    duration, width, height, has_audio = await get_video_metadata(file_path)
    if width == 0 and height == 0 and duration <= 0:
        raise RuntimeError(f"Invalid media file (no video stream in {file_path.name})")

    if not has_audio and width > 0 and height > 0:
        file_path = await ensure_video_has_audio(file_path)
        duration, width, height, _ = await get_video_metadata(file_path)

    upload_duration = max(1, duration)
    thumb_path: Path | None = None
    if custom_thumb_path and custom_thumb_path.exists():
        norm_out = file_path.parent / f"thumb_custom_{uuid.uuid4().hex[:8]}.jpg"
        thumb_path = await normalize_video_thumbnail(custom_thumb_path, norm_out)
    if thumb_path is None:
        cand = file_path.parent / f"thumb_{uuid.uuid4().hex[:8]}.jpg"
        thumb_path = await generate_video_thumbnail(file_path, cand, upload_duration)

    return file_path, upload_duration, width, height, thumb_path
