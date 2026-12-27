# torrent_leecher.py
# ---------------------------------------------------------------
# Testing-phase Torrent / Magnet Leecher (Admin-only)
#   - Accepts magnet:?xt=... links or .torrent files (/leech or direct)
#   - Downloads via aria2c (--seed-time=0) with live progress + Stop button
#   - Auto-splits >1.95 GiB videos via ffmpeg stream-copy
#   - Uploads videos via media_engine.mtproto_uploader.upload_video_hybrid
# ---------------------------------------------------------------

import asyncio
import html
import logging
import math
import os
from pathlib import Path
import re
import shutil
import time
import uuid

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ParseMode
from telegram.ext import ContextTypes

from config import DIRECT_MAX_SPLIT_BYTES, DIRECT_TEMP_DIR, is_admin
from media_engine.media_prep import get_video_metadata, prepare_video_for_upload
from media_engine.mtproto_uploader import upload_video_hybrid
from transfer_coordinator import acquire_manual_direct_slot

logger = logging.getLogger(__name__)

_VIDEO_EXTS = frozenset({".mp4", ".mkv", ".webm", ".mov", ".avi", ".m4v", ".ts", ".flv"})
_MAX_TG_BYTES = DIRECT_MAX_SPLIT_BYTES  # ~1.90 GiB safe ceiling for 2 GiB MTProto bots
_MAGNET_RE = re.compile(r"magnet:\?xt=urn:btih:[a-zA-Z0-9]+[^\s]*", re.I)
_ARIA_PROG_RE = re.compile(
    r"\[#[0-9a-f]+\s+([^\s/]+)/([^\s(]+)\((\d+)%\)\s+CN:(\d+)(?:\s+SD:(\d+))?\s+DL:([^\s]+)(?:\s+ETA:([^\]]+))?\]",
    re.I,
)

_PUBLIC_TRACKERS = ",".join([
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://open.stealth.si:80/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "udp://tracker.bittorrent.am:6881/announce",
    "udp://exodus.desync.com:6969/announce",
    "udp://tracker.dler.org:6969/announce",
    "http://tracker.opentrackr.org:1337/announce",
])

# Active leech jobs keyed by short job_id -> {"cancel": Event, "proc": Process | None, "chat_id": int}
_ACTIVE_LEECH_JOBS: dict[str, dict] = {}


def extract_magnet_link(text: str | None) -> str | None:
    if not text:
        return None
    m = _MAGNET_RE.search(text.strip())
    return m.group(0) if m else None


def _fmt_bytes(num_bytes: int | float) -> str:
    val = float(max(0, num_bytes))
    for unit in ("B", "KiB", "MiB", "GiB"):
        if val < 1024.0 or unit == "GiB":
            return f"{val:.1f} {unit}" if unit != "B" else f"{int(val)} B"
        val /= 1024.0
    return f"{val:.1f} GiB"


def _stop_kb(job_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([[InlineKeyboardButton("🛑 Stop Leech", callback_data=f"tl:stop:{job_id}")]])


async def _edit_status_safe(msg, text: str, reply_markup=None) -> None:
    try:
        await msg.edit_text(
            text,
            parse_mode=ParseMode.HTML,
            reply_markup=reply_markup,
            disable_web_page_preview=True,
        )
    except Exception:
        pass


async def _split_video_if_needed(src: Path, out_dir: Path) -> list[Path]:
    """Split video >1.95 GiB via ffmpeg stream-copy into uploadable parts."""
    size = src.stat().st_size
    if size <= _MAX_TG_BYTES:
        return [src]
    dur, _, _, _ = await get_video_metadata(src)
    parts_n = max(2, math.ceil(size / _MAX_TG_BYTES))
    seg_sec = max(60, int((dur or (parts_n * 600)) / parts_n))
    stem = re.sub(r"[^a-zA-Z0-9._-]+", "_", src.stem)[:40] or "part"
    pattern = str(out_dir / f"{stem}_part%02d.mp4")
    cmd = [
        "ffmpeg", "-y", "-i", str(src),
        "-c", "copy", "-map", "0",
        "-f", "segment", "-segment_time", str(seg_sec),
        "-reset_timestamps", "1",
        pattern,
    ]
    proc = await asyncio.create_subprocess_exec(
        *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
    )
    _, err = await proc.communicate()
    if proc.returncode != 0:
        raise RuntimeError(f"ffmpeg split failed: {err.decode(errors='ignore')[-200:]}")
    parts = sorted(out_dir.glob(f"{stem}_part*.mp4"))
    return parts or [src]


async def _run_aria2_leech(
    source: str,
    dest_dir: Path,
    job_id: str,
    status_msg,
    cancel_ev: asyncio.Event,
) -> None:
    """Run aria2c with --seed-time=0 and stream live progress to Telegram."""
    cmd = [
        "aria2c",
        "--seed-time=0",
        "--bt-stop-timeout=120",
        "--summary-interval=2",
        "--console-log-level=warn",
        "--follow-torrent=true",
        "--max-connection-per-server=8",
        "--bt-max-peers=80",
        "--enable-dht=true",
        f"--bt-tracker={_PUBLIC_TRACKERS}",
        "--dir", str(dest_dir),
        source,
    ]
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    _ACTIVE_LEECH_JOBS[job_id]["proc"] = proc

    last_edit = 0.0
    last_line = "Fetching torrent metadata / connecting to peers..."
    try:
        while True:
            if cancel_ev.is_set():
                try:
                    proc.terminate()
                except Exception:
                    pass
                raise asyncio.CancelledError("Leech stopped by user")

            try:
                raw = await asyncio.wait_for(proc.stdout.readline(), timeout=1.5)
            except asyncio.TimeoutError:
                now = time.monotonic()
                if now - last_edit >= 5.0:
                    last_edit = now
                    await _edit_status_safe(
                        status_msg,
                        f"<blockquote>🧲 <b>Torrent Leech (Testing)</b>\n"
                        f"⏳ {html.escape(last_line)}</blockquote>",
                        reply_markup=_stop_kb(job_id),
                    )
                if proc.returncode is not None:
                    break
                continue

            if not raw:
                if proc.returncode is not None:
                    break
                await asyncio.sleep(0.1)
                continue

            line = raw.decode("utf-8", errors="ignore").strip()
            if not line:
                continue
            m = _ARIA_PROG_RE.search(line)
            if m:
                done_s, tot_s, pct, cn, sd, dl, eta = m.groups()
                last_line = (
                    f"{done_s} / {tot_s} ({pct}%)\n"
                    f"⚡ Speed: <b>{dl}/s</b> • Peers: <b>{cn}</b>"
                    + (f" (Seeds: {sd})" if sd else "")
                    + (f" • ETA: <b>{eta}</b>" if eta else "")
                )
                now = time.monotonic()
                if now - last_edit >= 4.0:
                    last_edit = now
                    await _edit_status_safe(
                        status_msg,
                        f"<blockquote>🧲 <b>Downloading Torrent...</b>\n{last_line}</blockquote>",
                        reply_markup=_stop_kb(job_id),
                    )
            elif "Download complete:" in line or "SEED" in line:
                last_line = line[:120]

        rc = await proc.wait()
        if cancel_ev.is_set():
            raise asyncio.CancelledError("Leech stopped by user")
        if rc != 0:
            raise RuntimeError(f"aria2c exited with code {rc} ({last_line[:120]})")
    finally:
        if proc.returncode is None:
            try:
                proc.kill()
            except Exception:
                pass


async def _start_leech_job(
    bot,
    chat_id: int,
    user_id: int,
    source: str,
    *,
    label: str,
    torrent_file_to_cleanup: Path | None = None,
) -> None:
    if not shutil.which("aria2c"):
        await bot.send_message(
            chat_id=chat_id,
            text="<blockquote>❌ <code>aria2c</code> binary is not installed in this environment.</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    job_id = uuid.uuid4().hex[:8]
    job_dir = Path(DIRECT_TEMP_DIR) / f"leech_{job_id}"
    job_dir.mkdir(parents=True, exist_ok=True)
    cancel_ev = asyncio.Event()
    _ACTIVE_LEECH_JOBS[job_id] = {"cancel": cancel_ev, "proc": None, "chat_id": chat_id}

    status_msg = await bot.send_message(
        chat_id=chat_id,
        text=(
            f"<blockquote>🧲 <b>Torrent Leech Queued (Testing)</b>\n"
            f"📦 <code>{html.escape(label[:80])}</code></blockquote>"
        ),
        parse_mode=ParseMode.HTML,
        reply_markup=_stop_kb(job_id),
    )

    try:
        async with acquire_manual_direct_slot(
            chat_id,
            label=f"Leech: {label[:40]}",
            is_cancelled_fn=cancel_ev.is_set,
        ):
            await _edit_status_safe(
                status_msg,
                f"<blockquote>🧲 <b>Starting Torrent Download...</b>\n"
                f"📦 <code>{html.escape(label[:80])}</code></blockquote>",
                reply_markup=_stop_kb(job_id),
            )
            await _run_aria2_leech(source, job_dir, job_id, status_msg, cancel_ev)

            # Collect downloaded video files (ignore .torrent / .aria2)
            all_files = sorted(
                (p for p in job_dir.rglob("*") if p.is_file() and not p.name.endswith((".aria2", ".torrent"))),
                key=lambda p: p.name.lower(),
            )
            videos = [p for p in all_files if p.suffix.lower() in _VIDEO_EXTS and p.stat().st_size > 0]
            if not videos:
                await _edit_status_safe(
                    status_msg,
                    f"<blockquote>⚠️ <b>Download finished, but no video files found.</b>\n"
                    f"Files found: {len(all_files)}</blockquote>",
                )
                return

            uploaded_n = 0
            total_parts = len(videos)
            for idx, vpath in enumerate(videos, 1):
                if cancel_ev.is_set():
                    raise asyncio.CancelledError("Leech stopped by user")
                split_dir = job_dir / f"_split_{idx}"
                split_dir.mkdir(parents=True, exist_ok=True)
                parts = await _split_video_if_needed(vpath, split_dir)
                for p_i, part in enumerate(parts, 1):
                    if cancel_ev.is_set():
                        raise asyncio.CancelledError("Leech stopped by user")
                    part_tag = f" (Part {p_i}/{len(parts)})" if len(parts) > 1 else ""
                    await _edit_status_safe(
                        status_msg,
                        f"<blockquote>📤 <b>Preparing & Uploading [{idx}/{total_parts}]{part_tag}</b>\n"
                        f"🎬 <code>{html.escape(vpath.name[:70])}</code> ({_fmt_bytes(part.stat().st_size)})</blockquote>",
                        reply_markup=_stop_kb(job_id),
                    )
                    prep_path, dur, w, h, thumb = await prepare_video_for_upload(part)
                    cap = (
                        f"<blockquote>🧲 <b>{html.escape(part.stem[:120])}</b>{part_tag}\n"
                        f"📦 Size: <code>{_fmt_bytes(prep_path.stat().st_size)}</code></blockquote>"
                    )
                    last_up_edit = 0.0

                    async def _up_prog(cur: int, tot: int) -> None:
                        nonlocal last_up_edit
                        now = time.monotonic()
                        if now - last_up_edit < 4.0 and cur < tot:
                            return
                        last_up_edit = now
                        pct = int((cur / tot) * 100) if tot else 0
                        await _edit_status_safe(
                            status_msg,
                            f"<blockquote>📤 <b>Uploading [{idx}/{total_parts}]{part_tag}: {pct}%</b>\n"
                            f"🎬 <code>{html.escape(part.name[:60])}</code> ({_fmt_bytes(cur)} / {_fmt_bytes(tot)})</blockquote>",
                            reply_markup=_stop_kb(job_id),
                        )

                    await upload_video_hybrid(
                        bot,
                        chat_id,
                        prep_path,
                        caption=cap,
                        duration=dur,
                        width=w,
                        height=h,
                        thumb_path=thumb,
                        progress_callback=_up_prog,
                        cancel_event=cancel_ev,
                    )
                    uploaded_n += 1
                    for tmp in (thumb, prep_path if prep_path != part else None):
                        if tmp and tmp.exists():
                            try:
                                tmp.unlink()
                            except Exception:
                                pass

            await _edit_status_safe(
                status_msg,
                f"<blockquote>✅ <b>Torrent Leech Complete</b>\n"
                f"📤 Uploaded: <b>{uploaded_n}</b> video(s)</blockquote>",
            )
    except asyncio.CancelledError:
        await _edit_status_safe(status_msg, "<blockquote>🛑 <b>Torrent Leech stopped.</b></blockquote>")
    except Exception as e:
        logger.warning(f"Torrent leech failed ({job_id}): {e}")
        await _edit_status_safe(
            status_msg,
            f"<blockquote>❌ <b>Torrent Leech failed:</b>\n<code>{html.escape(str(e)[:200])}</code></blockquote>",
        )
    finally:
        _ACTIVE_LEECH_JOBS.pop(job_id, None)
        if torrent_file_to_cleanup and torrent_file_to_cleanup.exists():
            try:
                torrent_file_to_cleanup.unlink()
            except Exception:
                pass
        shutil.rmtree(job_dir, ignore_errors=True)


async def cmd_leech(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        if msg:
            await msg.reply_text("<blockquote>🔒 Admin only command.</blockquote>", parse_mode=ParseMode.HTML)
        return
    args_text = " ".join(context.args or []).strip()
    magnet = extract_magnet_link(args_text)
    if not magnet and msg.reply_to_message:
        magnet = extract_magnet_link(msg.reply_to_message.text or msg.reply_to_message.caption)
    if magnet:
        asyncio.create_task(_start_leech_job(context.bot, msg.chat_id, user.id, magnet, label="Magnet Link"))
        return
    context.user_data["awaiting_leech"] = True
    await msg.reply_text(
        "<blockquote>🧲 <b>Torrent Leecher (Testing)</b>\n"
        "Send a <code>magnet:?xt=...</code> link or upload a <code>.torrent</code> file.\n"
        "<i>(Seeding disabled: --seed-time=0 • Auto-splits &gt;1.95 GiB videos)</i></blockquote>",
        parse_mode=ParseMode.HTML,
    )


async def try_handle_leech_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not msg.text or not is_admin(user.id):
        return False
    magnet = extract_magnet_link(msg.text)
    if not magnet:
        if context.user_data.pop("awaiting_leech", None):
            await msg.reply_text(
                "<blockquote>❌ Invalid magnet link. Cancelled <code>/leech</code> prompt.</blockquote>",
                parse_mode=ParseMode.HTML,
            )
            return True
        return False
    context.user_data.pop("awaiting_leech", None)
    asyncio.create_task(_start_leech_job(context.bot, msg.chat_id, user.id, magnet, label="Magnet Link"))
    return True


async def handle_torrent_document(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    doc = msg.document if msg else None
    if not user or not msg or not doc or not is_admin(user.id):
        return
    fname = doc.file_name or "upload.torrent"
    if not fname.lower().endswith(".torrent"):
        return
    context.user_data.pop("awaiting_leech", None)
    t_path = Path(DIRECT_TEMP_DIR) / f"src_{uuid.uuid4().hex[:8]}.torrent"
    t_path.parent.mkdir(parents=True, exist_ok=True)
    tg_file = await context.bot.get_file(doc.file_id)
    await tg_file.download_to_drive(custom_path=str(t_path))
    asyncio.create_task(
        _start_leech_job(
            context.bot,
            msg.chat_id,
            user.id,
            str(t_path),
            label=fname,
            torrent_file_to_cleanup=t_path,
        )
    )


async def handle_leech_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    if not query or not query.data:
        return
    user = update.effective_user
    if not user or not is_admin(user.id):
        await query.answer("Admin only", show_alert=True)
        return
    if query.data.startswith("tl:stop:"):
        job_id = query.data.split(":", 2)[2]
        job = _ACTIVE_LEECH_JOBS.get(job_id)
        if not job:
            await query.answer("Job already finished", show_alert=True)
            return
        job["cancel"].set()
        proc = job.get("proc")
        if proc and proc.returncode is None:
            try:
                proc.terminate()
            except Exception:
                pass
        await query.answer("Stopping torrent leech...")
