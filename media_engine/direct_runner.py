# media_engine/direct_runner.py
# ---------------------------------------------------------------
# Orchestrates Mode 2 (direct):
#   1. Local temporary priority-only queue staging (no raw links in chat)
#   2. Multi-tier server-side extraction + priority provider fallback
#   3. Download/remux + FFmpeg metadata + hybrid Bot API / MTProto upload
#   4. Single FloodWait-safe throttled Progress Card + clean error/skip notices
# ---------------------------------------------------------------

import asyncio
import html
import logging
from pathlib import Path
import re
import time
from typing import Callable
from urllib.parse import urlparse

from telegram import Bot
from telegram.constants import ParseMode
from telegram.error import BadRequest, RetryAfter, TelegramError

from formatter import format_related_topics_card
from media_engine.cleaner import remove_path
from media_engine.extractors.manager import extract_media_link
from media_engine.media_prep import (
    build_direct_caption,
    build_skipped_card,
    download_extracted_media,
    normalize_video_thumbnail,
    prepare_video_for_upload,
)
from media_engine.mtproto_uploader import upload_video_group_hybrid
from media_engine.splitter import SAFE_SPLIT_LIMIT_BYTES, split_video_file
from media_engine.staging import (
    build_video_slots,
    cleanup_staging_job,
    create_staging_job,
    order_priority_groups,
    update_staging_post,
)
from scraper_common import download_image_bytes
from transfer_coordinator import clear_skip_for_chat, consume_skip_for_chat

logger = logging.getLogger(__name__)

_PROGRESS_MIN_INTERVAL = 1.8
_LINK_CONCURRENCY = 4
_EXTRACT_CONCURRENCY = 8
_PIPELINE_LOOKAHEAD = 2
_ALBUM_HEARTBEAT_INTERVAL = 6.0
_MAX_RELATED_TOPICS_PER_POST = 5
_TOPIC_ID_RE = re.compile(r"/topic/(\d+)")


def _extract_topic_id(url: str) -> str:
    m = _TOPIC_ID_RE.search(str(url or ""))
    return m.group(1) if m else ""


def _is_smaller_fallback_blocked(base_ok: int, base_total: int, cand_total: int) -> bool:
    """
    Prevent a shorter-count fallback (e.g. 1-link merged video) from replacing a mostly
    healthy multi-part provider (e.g. 8/9 alive Streamtape clips).
    """
    return (
        base_total >= 2
        and cand_total < base_total
        and base_ok >= 2
        and (base_ok / base_total) >= 0.7
    )


def _fmt_bytes(n: int | float) -> str:
    val = max(0.0, float(n or 0.0))
    for unit in ("B", "KB", "MB", "GB"):
        if val < 1024.0 or unit == "GB":
            return f"{val:.1f} {unit}" if unit != "B" else f"{int(val)} B"
        val /= 1024.0
    return f"{val:.1f} GB"


def _fmt_eta(seconds: float) -> str:
    s = max(0, int(round(seconds)))
    if s < 60:
        return f"{s}s"
    m, sec = divmod(s, 60)
    if m < 60:
        return f"{m}m {sec}s"
    h, mins = divmod(m, 60)
    return f"{h}h {mins}m"


_PLATFORM_HOST_MAP = (
    ("dropmms", "DropMMS"),
    ("videmms", "VideMMS24"),
    ("mmstown", "MMSTown"),
    ("mmsbee", "MmsBee"),
    ("desihub", "DesiHub"),
    ("desibabe", "DesiBabe"),
    ("mmsmaza", "MmsMaza"),
    ("desijugar", "DesiJugar"),
    ("omaal63", "Omaal63"),
    ("hornysapiens", "HornySapiens"),
    ("viralxxxporn", "ViralXXXPorn"),
    ("x-video.tube", "X-Video.tube"),
    ("xvideo.tube", "X-Video.tube"),
    ("leakedzone", "LeakedZone"),
    ("ripcams", "RipCams"),
    ("thotchicks", "ThotChicks"),
    ("livecamrips", "LiveCamRips"),
    ("erome", "Erome"),
)


def _post_platform_label(post: dict | None) -> str:
    """Resolve a short human-readable platform name for progress cards."""
    if not isinstance(post, dict):
        return ""
    url = str(post.get("post_url") or "")
    try:
        host = (urlparse(url).hostname or "").lower()
    except Exception:
        host = ""
    if host.startswith("www."):
        host = host[4:]
    for token, label in _PLATFORM_HOST_MAP:
        if token in host:
            return label
    fn = str(post.get("forum_name") or "").strip()
    if fn:
        return fn[:24]
    return host[:24] if host else ""


def _progress_bar(current: int, total: int, width: int = 12) -> str:
    if total <= 0:
        return "░" * width
    ratio = max(0.0, min(1.0, current / total))
    filled = int(round(ratio * width))
    return ("█" * filled) + ("░" * (width - filled))


class ProgressCard:
    """Single FloodWait-safe live edited progress card on Telegram."""

    def __init__(
        self,
        bot: Bot,
        chat_id: int | str,
        status_msg=None,
        reply_markup=None,
        interval: float = _PROGRESS_MIN_INTERVAL,
        on_stage: Callable[[str, str, int, int], None] | None = None,
    ) -> None:
        self.bot = bot
        self.chat_id = chat_id
        self.status_msg = status_msg
        self.reply_markup = reply_markup
        self.interval = interval
        self.on_stage = on_stage
        self._last_edit_ts = 0.0
        self._retry_after_until = 0.0
        self._last_text = ""
        self._stage_start_ts = time.monotonic()
        self._stage_bar_shown = False
        self._lock = asyncio.Lock()

    def emit_stage(self, stage_label: str, title: str, post_idx: int, total_posts: int) -> None:
        if self.on_stage is not None:
            try:
                self.on_stage(stage_label, title or "", int(post_idx or 0), int(total_posts or 0))
            except Exception:
                pass

    def reset_stage_clock(self) -> None:
        self._stage_start_ts = time.monotonic()
        self._stage_bar_shown = False

    async def set_text(self, text: str, *, force: bool = False) -> None:
        if self.status_msg is None:
            return
        from flood_guard import flood_remaining, note_flood_wait

        cid = getattr(self.status_msg, "chat_id", None)
        if cid is not None and flood_remaining(cid) > 1.0:
            return
        async with self._lock:
            now = time.monotonic()
            if now < self._retry_after_until:
                return
            if not force and (now - self._last_edit_ts) < self.interval:
                return
            if text == self._last_text:
                return
            try:
                await self.status_msg.edit_text(
                    text,
                    parse_mode=ParseMode.HTML,
                    reply_markup=self.reply_markup,
                    disable_web_page_preview=True,
                )
                self._last_text = text
                self._last_edit_ts = now
            except RetryAfter as fw:
                wait_s = int(getattr(fw, "retry_after", 3)) + 1
                if cid is not None:
                    note_flood_wait(cid, wait_s)
                self._retry_after_until = now + wait_s
                self._last_edit_ts = now + wait_s
            except BadRequest as e:
                if "Message is not modified" in str(e):
                    self._last_text = text
                    self._last_edit_ts = now
            except TelegramError:
                pass

    async def update_transfer(
        self,
        *,
        stage_icon: str,
        stage_label: str,
        title: str,
        post_idx: int,
        total_posts: int,
        vid_idx: int,
        total_vids: int,
        provider: str,
        current: int,
        total: int,
        platform: str = "",
    ) -> None:
        self.emit_stage(stage_label, title, post_idx, total_posts)
        now = time.monotonic()
        if now < self._retry_after_until:
            return
        is_first_bar = (not self._stage_bar_shown) and (current > 0)
        if not is_first_bar and (now - self._last_edit_ts) < self.interval:
            return
        if is_first_bar:
            self._stage_bar_shown = True
        elapsed = max(0.25, now - self._stage_start_ts)
        speed = current / elapsed
        short_title = html.escape((title or "Untitled")[:55])
        if total > 0:
            pct = min(100.0, (current / total) * 100.0)
            bar = _progress_bar(current, total)
            eta_s = (total - current) / speed if speed > 1024 else 0
            stats = (
                f"[{bar}] <code>{pct:.1f}%</code>\n"
                f"📦 <code>{_fmt_bytes(current)} / {_fmt_bytes(total)}</code> • "
                f"⚡ <code>{_fmt_bytes(speed)}/s</code> • ⏳ <code>{_fmt_eta(eta_s)}</code>"
            )
        else:
            stats = f"📦 <code>{_fmt_bytes(current)}</code> • ⚡ <code>{_fmt_bytes(speed)}/s</code>"

        plat_prefix = f"🌐 <b>{html.escape(platform)}</b> • " if platform else "📍 "
        text = (
            f"<blockquote>{stage_icon} <b>ButcherScraper • {html.escape(stage_label)}</b>\n"
            f"🎬 {short_title}\n"
            f"{plat_prefix}Post <code>{post_idx}/{total_posts}</code> • Video <code>{vid_idx}/{total_vids}</code> • "
            f"<code>{html.escape(provider)}</code>\n\n"
            f"{stats}</blockquote>"
        )
        await self.set_text(text, force=is_first_bar)


async def _fetch_post_thumb_file(post: dict, dest_dir: Path) -> Path | None:
    """Emergency fallback: fetch poster & normalize to Telegram video-thumb spec (<=320px JPEG)."""
    cands = list(post.get("thumbnail_candidates") or [])
    if not cands and post.get("thumbnail"):
        cands = [post["thumbnail"]]
    post_url = post.get("post_url")
    for u in cands[:5]:
        raw_path = dest_dir / "post_thumb_raw.tmp"
        t_path = dest_dir / "post_thumb.jpg"
        try:
            raw = await asyncio.to_thread(download_image_bytes, u, post_url)
            if raw:
                raw_path.write_bytes(raw)
                norm = await normalize_video_thumbnail(raw_path, t_path, remove_source=True)
                if norm is not None:
                    return norm
        except Exception:
            pass
        finally:
            raw_path.unlink(missing_ok=True)
    return None


async def _send_notice(
    bot: Bot,
    chat_id: int | str,
    text: str,
    *,
    message_thread_id: int | None = None,
) -> None:
    t_kw = {"message_thread_id": int(message_thread_id)} if message_thread_id else {}
    try:
        await bot.send_message(
            chat_id=chat_id,
            text=text,
            parse_mode=ParseMode.HTML,
            disable_web_page_preview=True,
            **t_kw,
        )
    except RetryAfter as e:
        await asyncio.sleep(int(getattr(e, "retry_after", 3)) + 1)
        try:
            await bot.send_message(
                chat_id=chat_id,
                text=text,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
                **t_kw,
            )
        except TelegramError:
            pass
    except TelegramError:
        pass


def _cleanup_batch_files(batch_items: list[dict], source_files: list[Path], gen_thumbs: list[Path]) -> None:
    """Safely remove temporary media and thumbnail files after upload batch completes."""
    for it in batch_items:
        p = it.get("path")
        if p is not None:
            remove_path(p)
    for sp in source_files:
        remove_path(sp)
    for tp in gen_thumbs:
        remove_path(tp)
    batch_items.clear()
    source_files.clear()
    gen_thumbs.clear()


async def _flush_video_batch(
    bot: Bot,
    chat_id: int | str,
    card: ProgressCard,
    post: dict,
    batch_items: list[dict],
    source_files: list[Path],
    gen_thumbs: list[Path],
    *,
    post_num: int,
    total_posts: int,
    provider: str,
    album_num: int,
    total_links: int,
    cancel_event: asyncio.Event,
    skipped_notes: list[tuple[int, str]] | None = None,
    caption_badge: str = "",
    message_thread_id: int | None = None,
) -> int:
    """Upload accumulated 1..10 video items (single or Telegram album) with heartbeat and cleanup."""
    if not batch_items:
        return 0

    title = post.get("title") or "Untitled"
    title_esc = html.escape(title[:70])
    platform = _post_platform_label(post)
    plat_prefix = f"🌐 <b>{html.escape(platform)}</b> • " if platform else "📍 "
    total_bytes = sum(Path(it["path"]).stat().st_size for it in batch_items if Path(it["path"]).exists())
    count = len(batch_items)

    hb_stop = asyncio.Event()
    hb_task: asyncio.Task | None = None

    async def _album_heartbeat() -> None:
        while not hb_stop.is_set():
            try:
                await asyncio.wait_for(hb_stop.wait(), timeout=_ALBUM_HEARTBEAT_INTERVAL)
                break
            except asyncio.TimeoutError:
                pass
            if cancel_event.is_set():
                break
            if (time.monotonic() - card._last_edit_ts) < (_ALBUM_HEARTBEAT_INTERVAL - 0.5):
                continue
            elapsed = max(1, int(time.monotonic() - card._stage_start_ts))
            await card.set_text(
                f"<blockquote>📤 <b>ButcherScraper • Uploading Video Group</b>\n"
                f"🎬 {title_esc}\n"
                f"{plat_prefix}Post <code>{post_num}/{total_posts}</code> • "
                f"<code>{count}</code> video(s) • <code>{_fmt_bytes(total_bytes)}</code>\n"
                f"⏱️ Elapsed: <code>{_fmt_eta(elapsed)}</code></blockquote>",
                force=False,
            )

    try:
        card.reset_stage_clock()
        card.emit_stage("Uploading" if count == 1 else "Uploading Group", title, post_num, total_posts)
        if count == 1:
            init_bar = _progress_bar(0, max(1, total_bytes))
            await card.set_text(
                f"<blockquote>📤 <b>ButcherScraper • Uploading</b>\n"
                f"🎬 {title_esc}\n"
                f"{plat_prefix}Post <code>{post_num}/{total_posts}</code> • Video <code>1/{max(1, total_links)}</code> • "
                f"<code>{html.escape(provider)}</code>\n\n"
                f"[{init_bar}] <code>0.0%</code>\n"
                f"📦 <code>0 B / {_fmt_bytes(total_bytes)}</code></blockquote>",
                force=True,
            )
        else:
            await card.set_text(
                f"<blockquote>📤 <b>ButcherScraper • Uploading Video Group</b>\n"
                f"🎬 {title_esc}\n"
                f"{plat_prefix}Post <code>{post_num}/{total_posts}</code> • "
                f"<code>{count}</code> video(s) • <code>{_fmt_bytes(total_bytes)}</code></blockquote>",
                force=True,
            )
            hb_task = asyncio.create_task(_album_heartbeat())

        async def _up_prog(cur: int, tot: int):
            await card.update_transfer(
                stage_icon="📤",
                stage_label="Uploading" if count == 1 else "Uploading Group",
                title=title,
                post_idx=post_num,
                total_posts=total_posts,
                vid_idx=count,
                total_vids=max(count, total_links),
                provider=provider,
                current=cur,
                total=tot,
                platform=platform,
            )

        caption = build_direct_caption(
            post,
            part_idx=album_num,
            total_parts=max(album_num, (total_links + 9) // 10) if total_links > 10 else 1,
            skipped_notes=skipped_notes,
            caption_badge=caption_badge,
        )
        extra_up_kw = {"message_thread_id": message_thread_id} if message_thread_id else {}
        await upload_video_group_hybrid(
            bot,
            chat_id,
            batch_items,
            caption=caption,
            progress_callback=_up_prog,
            cancel_event=cancel_event,
            **extra_up_kw,
        )
        return count
    finally:
        hb_stop.set()
        if hb_task is not None:
            hb_task.cancel()
            try:
                await hb_task
            except BaseException:
                pass
        _cleanup_batch_files(batch_items, source_files, gen_thumbs)


def _short_reason(exc: Exception) -> str:
    msg = str(exc or type(exc).__name__).strip()
    return msg[:140] if msg else type(exc).__name__


async def _resolve_link_slice(
    indexed_links: list[tuple[int, str]],
    *,
    cancel_event: asyncio.Event,
    concurrency: int = _EXTRACT_CONCURRENCY,
) -> tuple[dict[int, dict | Exception], bool]:
    """Resolve media URLs & dlticket timers concurrently without downloading bytes yet."""
    sem = asyncio.Semaphore(max(1, int(concurrency)))

    async def _res_one(v_idx: int, link_url: str):
        async with sem:
            if cancel_event.is_set():
                raise asyncio.CancelledError("Cancelled by user")
            try:
                extracted = await extract_media_link(link_url)
                if not extracted or not extracted.get("url"):
                    return v_idx, RuntimeError("Could not extract direct video URL")
                return v_idx, extracted
            except asyncio.CancelledError:
                raise
            except Exception as e:
                return v_idx, e

    raw_out = await asyncio.gather(
        *[_res_one(v_idx, u) for v_idx, u in indexed_links],
        return_exceptions=True,
    )
    resolved_map: dict[int, dict | Exception] = {}
    cancelled = False
    for item in raw_out:
        if isinstance(item, asyncio.CancelledError):
            cancelled = True
        elif isinstance(item, Exception):
            pass
        else:
            idx, val = item
            resolved_map[idx] = val
    return resolved_map, (cancelled or cancel_event.is_set())


def _build_equal_count_slot_fallbacks(
    groups: list[dict],
    best_g_idx: int,
    start_pos: int,
    count: int,
    probed_maps: dict[int, dict[int, dict | Exception]] | None = None,
) -> tuple[dict[int, list[tuple[str, str]]], dict[int, dict[str, dict | Exception]]]:
    """
    Build per-index fallback mirror tuples from equal-count providers (preserving merged-link safety).
    Also returns any already-resolved dicts from probed_maps keyed by v_idx -> {provider: extracted_dict}.
    """
    if not groups or best_g_idx < 0 or best_g_idx >= len(groups):
        return {}, {}
    best_len = len(groups[best_g_idx]["links"])
    if best_len <= 1:
        return {}, {}
    slot_fallbacks: dict[int, list[tuple[str, str]]] = {}
    pre_fb_extracted: dict[int, dict[str, dict | Exception]] = {}
    for g_idx, grp in enumerate(groups):
        if g_idx == best_g_idx or len(grp["links"]) != best_len:
            continue
        prov = grp["provider"]
        pmap = (probed_maps or {}).get(g_idx)
        for offset in range(count):
            pos = start_pos + offset
            v_idx = pos + 1
            if pos >= len(grp["links"]):
                continue
            slot_fallbacks.setdefault(v_idx, []).append((prov, grp["links"][pos]))
            if pmap and v_idx in pmap:
                pre_fb_extracted.setdefault(v_idx, {})[prov] = pmap[v_idx]
    return slot_fallbacks, pre_fb_extracted


async def _prepare_link_chunk(
    card: ProgressCard,
    post: dict,
    post_dir: Path,
    post_thumb: Path | None,
    *,
    post_num: int,
    total_posts: int,
    provider: str,
    fb_tag: str,
    indexed_links: list[tuple[int, str]],
    total_vids: int,
    cancel_event: asyncio.Event,
    ui_enabled: list[bool],
    pre_extracted: dict[int, dict | Exception] | None = None,
    slot_fallbacks: dict[int, list[tuple[str, str]]] | None = None,
    slot_providers: dict[int, str] | None = None,
    pre_fb_extracted: dict[int, dict[str, dict | Exception]] | None = None,
) -> dict:
    """Resolve (or reuse pre-resolved), download, split, and FFmpeg-prepare up to 10 links."""
    title = post.get("title") or "Untitled"
    title_esc = html.escape(title[:70])
    platform = _post_platform_label(post)
    plat_prefix = f"🌐 <b>{html.escape(platform)}</b> • " if platform else "📍 "
    sem = asyncio.Semaphore(_LINK_CONCURRENCY)
    chunk_prog: dict[int, tuple[int, int]] = {}
    dl_clock_started = [False]
    fb_thumb_lock = asyncio.Lock()
    fb_thumb_state: dict = {"done": post_thumb is not None, "path": post_thumb}
    resolved_prov_by_idx: dict[int, str] = {
        v_idx: (slot_providers or {}).get(v_idx, provider) for v_idx, _ in indexed_links
    }
    resolved_url_by_idx: dict[int, str] = {v_idx: u for v_idx, u in indexed_links}
    work_pre: dict[int, dict | Exception] | None = dict(pre_extracted) if pre_extracted is not None else None

    async def _get_fallback_thumb() -> Path | None:
        async with fb_thumb_lock:
            if not fb_thumb_state["done"]:
                fb_thumb_state["done"] = True
                fb_thumb_state["path"] = await _fetch_post_thumb_file(post, post_dir)
            return fb_thumb_state["path"]

    if ui_enabled[0] and work_pre is None:
        await card.set_text(
            f"<blockquote>🔎 <b>ButcherScraper • Resolving</b>\n"
            f"🎬 {title_esc}\n"
            f"{plat_prefix}Post <code>{post_num}/{total_posts}</code> • "
            f"<code>{len(indexed_links)}</code> link(s) • "
            f"<code>{html.escape(provider)}{fb_tag}</code>\n"
            + (
                "⏳ <i>Resolving media stream on server...</i></blockquote>"
                if len(indexed_links) == 1
                else f"⚡ <i>Resolving tickets &amp; downloading ({_LINK_CONCURRENCY}x)...</i></blockquote>"
            ),
            force=True,
        )

    if work_pre is None and (len(indexed_links) > 1 or slot_fallbacks):
        work_pre, pre_cancelled = await _resolve_link_slice(
            indexed_links,
            cancel_event=cancel_event,
            concurrency=_EXTRACT_CONCURRENCY,
        )
        if pre_cancelled or cancel_event.is_set():
            return {
                "cancelled": True,
                "items": [],
                "sources": [],
                "thumbs": [],
                "pending_skips": [],
                "last_error": "",
            }

    # Resolve any failed slot indices using per-slot fallback mirrors concurrently before downloads start
    if work_pre is not None and slot_fallbacks:
        max_depth = max((len(v) for v in slot_fallbacks.values()), default=0)
        for depth in range(max_depth):
            retry_wave: list[tuple[int, str]] = []
            prov_wave: dict[int, str] = {}
            for v_idx, _ in indexed_links:
                if isinstance(work_pre.get(v_idx), dict):
                    continue
                cands = slot_fallbacks.get(v_idx) or []
                if depth >= len(cands):
                    continue
                alt_prov, alt_url = cands[depth]
                cached_fb = ((pre_fb_extracted or {}).get(v_idx) or {}).get(alt_prov)
                if isinstance(cached_fb, dict):
                    work_pre[v_idx] = cached_fb
                    resolved_prov_by_idx[v_idx] = alt_prov
                    resolved_url_by_idx[v_idx] = alt_url
                    logger.info(f"Per-slot mirror switched for v#{v_idx}: -> {alt_prov}")
                elif cached_fb is None:
                    retry_wave.append((v_idx, alt_url))
                    prov_wave[v_idx] = alt_prov

            if retry_wave:
                fb_map, fb_canc = await _resolve_link_slice(
                    retry_wave,
                    cancel_event=cancel_event,
                    concurrency=_EXTRACT_CONCURRENCY,
                )
                if fb_canc or cancel_event.is_set():
                    return {
                        "cancelled": True,
                        "items": [],
                        "sources": [],
                        "thumbs": [],
                        "pending_skips": [],
                        "last_error": "",
                    }
                url_by_wave = dict(retry_wave)
                for v_idx, val in fb_map.items():
                    if isinstance(val, dict):
                        work_pre[v_idx] = val
                        resolved_prov_by_idx[v_idx] = prov_wave[v_idx]
                        resolved_url_by_idx[v_idx] = url_by_wave[v_idx]
                        logger.info(f"Per-slot mirror switched for v#{v_idx}: -> {prov_wave[v_idx]}")

    async def _prep_one(v_idx: int, link_url: str) -> dict:
        async with sem:
            if cancel_event.is_set():
                raise asyncio.CancelledError("Cancelled by user")

            active_prov = resolved_prov_by_idx.get(v_idx, provider)
            active_url = resolved_url_by_idx.get(v_idx, link_url)
            attempts: list[tuple[str, str, dict | Exception | None]] = []
            if work_pre is not None and v_idx in work_pre:
                attempts.append((active_prov, active_url, work_pre[v_idx]))
            else:
                attempts.append((active_prov, active_url, None))

            # Append remaining untried per-slot mirrors in case runtime download itself fails
            for alt_prov, alt_url in (slot_fallbacks or {}).get(v_idx, []):
                if any(au == alt_url for _, au, _ in attempts):
                    continue
                cached_fb = ((pre_fb_extracted or {}).get(v_idx) or {}).get(alt_prov)
                if isinstance(cached_fb, Exception):
                    continue
                attempts.append((alt_prov, alt_url, cached_fb))

            last_exc: Exception | None = None
            for att_prov, att_url, cached_val in attempts:
                dl_path: Path | None = None
                split_parts: list[Path] = []
                local_sources: list[Path] = []
                local_thumbs: list[Path] = []
                local_items: list[dict] = []
                try:
                    if cached_val is not None:
                        if isinstance(cached_val, Exception):
                            raise cached_val
                        extracted = cached_val
                    else:
                        extracted = await extract_media_link(att_url)
                    if not extracted or not extracted.get("url"):
                        raise RuntimeError("Could not extract direct video URL")

                    if not dl_clock_started[0]:
                        dl_clock_started[0] = True
                        if ui_enabled[0]:
                            card.reset_stage_clock()
                            card.emit_stage("Downloading", title, post_num, total_posts)

                    async def _dl_prog(cur: int, tot: int, cur_prov=att_prov):
                        chunk_prog[v_idx] = (int(cur or 0), int(tot or 0))
                        if not ui_enabled[0]:
                            return
                        if not dl_clock_started[0]:
                            dl_clock_started[0] = True
                            card.reset_stage_clock()
                        if len(indexed_links) == 1:
                            await card.update_transfer(
                                stage_icon="📥",
                                stage_label="Downloading",
                                title=title,
                                post_idx=post_num,
                                total_posts=total_posts,
                                vid_idx=v_idx,
                                total_vids=total_vids,
                                provider=cur_prov,
                                current=cur,
                                total=tot,
                                platform=platform,
                            )
                        else:
                            sum_cur = sum(c for c, _ in chunk_prog.values())
                            sum_tot = sum(t for _, t in chunk_prog.values())
                            active_n = len(chunk_prog)
                            await card.update_transfer(
                                stage_icon="📥",
                                stage_label=f"Downloading ({active_n}x)",
                                title=title,
                                post_idx=post_num,
                                total_posts=total_posts,
                                vid_idx=min(active_n, total_vids),
                                total_vids=total_vids,
                                provider=provider,
                                current=sum_cur,
                                total=sum_tot,
                                platform=platform,
                            )

                    dl_path = await download_extracted_media(
                        extracted,
                        post_dir,
                        f"p{post_num}_v{v_idx}",
                        progress_callback=_dl_prog,
                        cancel_event=cancel_event,
                    )
                    local_sources.append(dl_path)

                    split_parts = await split_video_file(dl_path, SAFE_SPLIT_LIMIT_BYTES)
                    for sp in split_parts:
                        if sp != dl_path:
                            local_sources.append(sp)

                    for part_path in split_parts:
                        if cancel_event.is_set():
                            raise asyncio.CancelledError("Cancelled by user")
                        prep_path, dur, w, h, prep_thumb = await prepare_video_for_upload(
                            part_path, custom_thumb_path=None
                        )
                        if prep_thumb is None:
                            prep_thumb = await _get_fallback_thumb()
                        elif prep_thumb != post_thumb:
                            local_thumbs.append(prep_thumb)
                        local_items.append({
                            "path": prep_path,
                            "duration": dur,
                            "width": w,
                            "height": h,
                            "thumb": prep_thumb,
                        })

                    return {
                        "v_idx": v_idx,
                        "ok": True,
                        "items": local_items,
                        "sources": local_sources,
                        "thumbs": local_thumbs,
                    }
                except asyncio.CancelledError:
                    _cleanup_batch_files(local_items, local_sources, local_thumbs)
                    if dl_path is not None:
                        remove_path(dl_path)
                    for sp in split_parts:
                        remove_path(sp)
                    raise
                except Exception as e:
                    last_exc = e
                    logger.warning(f"Mode 2 link failed ({att_prov}: {att_url}): {e}")
                    _cleanup_batch_files(local_items, local_sources, local_thumbs)
                    if dl_path is not None:
                        remove_path(dl_path)
                    for sp in split_parts:
                        remove_path(sp)

            reason_txt = _short_reason(last_exc or RuntimeError("Extraction failed"))
            return {
                "v_idx": v_idx,
                "ok": False,
                "error": reason_txt,
            }

    results = await asyncio.gather(
        *[_prep_one(v_idx, url) for v_idx, url in indexed_links],
        return_exceptions=True,
    )

    batch_items: list[dict] = []
    batch_sources: list[Path] = []
    batch_thumbs: list[Path] = []
    pending_skips: list[tuple[int, str]] = []
    last_error = ""
    cancelled = False

    ordered: list[dict] = []
    for res in results:
        if isinstance(res, asyncio.CancelledError):
            cancelled = True
        elif isinstance(res, Exception):
            last_error = _short_reason(res)
        else:
            ordered.append(res)

    ordered.sort(key=lambda r: r["v_idx"])
    for res in ordered:
        if res.get("ok"):
            batch_items.extend(res["items"])
            batch_sources.extend(res["sources"])
            batch_thumbs.extend(res["thumbs"])
        else:
            last_error = f"{provider}: {res['error']}"
            pending_skips.append((res["v_idx"], res["error"]))

    if cancelled or cancel_event.is_set():
        _cleanup_batch_files(batch_items, batch_sources, batch_thumbs)
        return {
            "cancelled": True,
            "items": [],
            "sources": [],
            "thumbs": [],
            "pending_skips": pending_skips,
            "last_error": last_error,
        }

    return {
        "cancelled": False,
        "items": batch_items,
        "sources": batch_sources,
        "thumbs": batch_thumbs,
        "pending_skips": pending_skips,
        "last_error": last_error,
    }


def _build_slot_chunk_args(
    slots_slice: list[dict],
    start_v_idx: int,
) -> tuple[list[tuple[int, str]], dict[int, list[tuple[str, str]]], dict[int, str], str]:
    indexed_links: list[tuple[int, str]] = []
    slot_fallbacks: dict[int, list[tuple[str, str]]] = {}
    slot_providers: dict[int, str] = {}
    prov_names: list[str] = []
    for off, slot in enumerate(slots_slice):
        cands = slot.get("candidates") or []
        if not cands:
            continue
        v_idx = start_v_idx + off
        prim_prov, prim_url = cands[0]
        indexed_links.append((v_idx, prim_url))
        slot_providers[v_idx] = prim_prov
        if prim_prov not in prov_names:
            prov_names.append(prim_prov)
        if len(cands) > 1:
            slot_fallbacks[v_idx] = list(cands[1:])
    prov_lbl = " / ".join(prov_names) if prov_names else "multi-host"
    return indexed_links, slot_fallbacks, slot_providers, prov_lbl


async def _prepare_first_post_chunk(
    card: ProgressCard,
    post: dict,
    post_dir: Path,
    *,
    post_num: int,
    total_posts: int,
    cancel_event: asyncio.Event,
    ui_enabled: list[bool],
) -> dict:
    """
    Resolve & download first uploadable chunk across priority groups or multi-section video_slots.
    Multi-Section Posts: each titled video slot independently resolves & falls back across priority.
    Standard Posts: Minimum Expired + Merged Link Support + equal-count index repair fallback.
    """
    post_dir.mkdir(parents=True, exist_ok=True)
    video_slots = post.get("video_slots") or []
    groups = post.get("priority_groups") or []
    if not video_slots and not groups:
        return {"has_groups": False, "cancelled": False}

    title = post.get("title") or "Untitled"
    title_esc = html.escape(title[:70])
    # Option 2 extracts per-video real frames lazily during prep; avoid blocking upfront poster HTTP fetch
    post_thumb: Path | None = None
    last_group_error = "Extraction failed"

    if video_slots:
        first_slots = video_slots[:10]
        indexed_links, slot_fallbacks, slot_providers, prov_lbl = _build_slot_chunk_args(first_slots, 1)
        if not indexed_links:
            return {"has_groups": False, "cancelled": False}
        chunk_res = await _prepare_link_chunk(
            card,
            post,
            post_dir,
            post_thumb,
            post_num=post_num,
            total_posts=total_posts,
            provider=prov_lbl,
            fb_tag="",
            indexed_links=indexed_links,
            total_vids=len(video_slots),
            cancel_event=cancel_event,
            ui_enabled=ui_enabled,
            slot_fallbacks=slot_fallbacks,
            slot_providers=slot_providers,
        )
        if chunk_res["cancelled"]:
            return {"has_groups": True, "cancelled": True, "post_thumb": post_thumb}
        if chunk_res["last_error"]:
            last_group_error = chunk_res["last_error"]
        if chunk_res["items"]:
            return {
                "has_groups": True,
                "cancelled": False,
                "ready": True,
                "is_slots": True,
                "g_idx": 0,
                "provider": prov_lbl,
                "links": [],
                "video_slots": video_slots,
                "total_vids": len(video_slots),
                "has_fallback": False,
                "fb_tag": "",
                "next_offset": len(first_slots),
                "post_thumb": post_thumb,
                "first_chunk": chunk_res,
                "last_group_error": last_group_error,
            }
        return {
            "has_groups": True,
            "cancelled": False,
            "ready": False,
            "is_slots": True,
            "post_thumb": post_thumb,
            "failed_skips": len(chunk_res["pending_skips"]),
            "last_group_error": last_group_error,
        }

    g0 = groups[0]
    g0_slice = list(enumerate(g0["links"][:10], 1))
    g_plat = _post_platform_label(post)
    g_plat_prefix = f"🌐 <b>{html.escape(g_plat)}</b> • " if g_plat else "📍 "
    if ui_enabled[0]:
        await card.set_text(
            f"<blockquote>🔎 <b>ButcherScraper • Resolving</b>\n"
            f"🎬 {title_esc}\n"
            f"{g_plat_prefix}Post <code>{post_num}/{total_posts}</code> • "
            f"<code>{len(g0_slice)}</code> link(s) • "
            f"<code>{html.escape(g0['provider'])}</code>\n"
            "⏳ <i>Checking stream links on server...</i></blockquote>",
            force=True,
        )

    g0_map, was_canc = await _resolve_link_slice(g0_slice, cancel_event=cancel_event)
    if was_canc:
        return {"has_groups": True, "cancelled": True, "post_thumb": post_thumb}

    def _ok_count(rmap: dict[int, dict | Exception]) -> int:
        return sum(1 for v in rmap.values() if isinstance(v, dict))

    def _first_err(prov: str, rmap: dict[int, dict | Exception]) -> str:
        for val in rmap.values():
            if isinstance(val, Exception):
                return f"{prov}: {_short_reason(val)}"
        return ""

    def _provider_rank(ok_cnt: int, total_cnt: int, idx: int) -> tuple:
        exp_cnt = max(0, total_cnt - ok_cnt)
        ratio = (ok_cnt / total_cnt) if total_cnt > 0 else 0.0
        return (0 if ok_cnt > 0 else 1, exp_cnt, -ratio, -ok_cnt, idx)

    probed_maps: dict[int, dict[int, dict | Exception]] = {0: g0_map}
    tested_indices: set[int] = {0}
    best_g_idx = 0
    best_slice = g0_slice
    best_map = g0_map
    best_ok = _ok_count(g0_map)
    best_rank = _provider_rank(best_ok, len(g0_slice), 0)
    err0 = _first_err(g0["provider"], g0_map)
    if err0:
        last_group_error = err0

    # If Priority #1 has ANY expired/failed links, check ALL fallbacks (including 1-link merged videos)
    if best_ok < len(g0_slice) and len(groups) > 1:
        for g_idx in range(1, len(groups)):
            if cancel_event.is_set():
                return {"has_groups": True, "cancelled": True, "post_thumb": post_thumb}
            cand_grp = groups[g_idx]
            cand_slice = list(enumerate(cand_grp["links"][:10], 1))
            if not cand_slice:
                continue
            if _is_smaller_fallback_blocked(best_ok, len(best_slice), len(cand_slice)):
                logger.info(
                    f"Skipping shorter fallback {cand_grp['provider']} ({len(cand_slice)} link(s)) "
                    f"because {groups[best_g_idx]['provider']} is mostly alive ({best_ok}/{len(best_slice)})."
                )
                continue

            if ui_enabled[0]:
                await card.set_text(
                    f"<blockquote>🔁 <b>ButcherScraper • Fallback Check</b>\n"
                    f"🎬 {title_esc}\n"
                    f"{g_plat_prefix}Post <code>{post_num}/{total_posts}</code> • "
                    f"Testing <code>{html.escape(cand_grp['provider'])}</code> "
                    f"(<code>{best_ok}/{len(g0_slice)}</code> on {html.escape(g0['provider'])})...</blockquote>",
                    force=False,
                )

            tested_indices.add(g_idx)
            cand_map, was_canc = await _resolve_link_slice(cand_slice, cancel_event=cancel_event)
            if was_canc:
                return {"has_groups": True, "cancelled": True, "post_thumb": post_thumb}
            probed_maps[g_idx] = cand_map

            cand_ok = _ok_count(cand_map)
            cand_rank = _provider_rank(cand_ok, len(cand_slice), g_idx)
            cand_err = _first_err(cand_grp["provider"], cand_map)
            if cand_err:
                last_group_error = cand_err

            if cand_rank < best_rank:
                logger.info(
                    f"Upgraded provider for '{title[:40]}': "
                    f"{groups[best_g_idx]['provider']} ({best_ok}/{len(best_slice)}) -> "
                    f"{cand_grp['provider']} ({cand_ok}/{len(cand_slice)})"
                )
                best_g_idx = g_idx
                best_slice = cand_slice
                best_map = cand_map
                best_ok = cand_ok
                best_rank = cand_rank
                # First fallback with 0 expired links (100% intact, merged or multi-part) wins immediately
                if cand_ok > 0 and cand_ok == len(cand_slice):
                    break

    # Build download order: winning resolved group first, then any untested remaining fallbacks
    candidate_order = [(best_g_idx, best_slice, best_map)] if best_ok > 0 else []
    for g_idx in range(len(groups)):
        if g_idx not in tested_indices:
            grp_rem = groups[g_idx]
            candidate_order.append((g_idx, list(enumerate(grp_rem["links"][:10], 1)), None))

    failed_skips_count = len(best_slice) - best_ok if best_ok == 0 else 0
    for idx_pos, (g_idx, target_slice, pre_map) in enumerate(candidate_order):
        if cancel_event.is_set():
            return {"has_groups": True, "cancelled": True, "post_thumb": post_thumb}

        grp = groups[g_idx]
        provider = grp["provider"]
        links = grp["links"]
        total_vids = len(links)
        has_fallback = idx_pos < (len(candidate_order) - 1)
        fb_tag = " (fallback)" if g_idx > 0 else ""

        eq_fallbacks, eq_pre_fb = _build_equal_count_slot_fallbacks(
            groups, g_idx, 0, len(target_slice), probed_maps=probed_maps
        )

        chunk_res = await _prepare_link_chunk(
            card,
            post,
            post_dir,
            post_thumb,
            post_num=post_num,
            total_posts=total_posts,
            provider=provider,
            fb_tag=fb_tag,
            indexed_links=target_slice,
            total_vids=total_vids,
            cancel_event=cancel_event,
            ui_enabled=ui_enabled,
            pre_extracted=pre_map,
            slot_fallbacks=eq_fallbacks or None,
            pre_fb_extracted=eq_pre_fb or None,
        )
        if chunk_res["cancelled"]:
            return {"has_groups": True, "cancelled": True, "post_thumb": post_thumb}

        if chunk_res["last_error"]:
            last_group_error = chunk_res["last_error"]

        if chunk_res["items"]:
            return {
                "has_groups": True,
                "cancelled": False,
                "ready": True,
                "is_slots": False,
                "groups": groups,
                "probed_maps": probed_maps,
                "g_idx": g_idx,
                "provider": provider,
                "links": links,
                "total_vids": total_vids,
                "has_fallback": g_idx < (len(groups) - 1),
                "fb_tag": fb_tag,
                "next_offset": len(target_slice),
                "post_thumb": post_thumb,
                "first_chunk": chunk_res,
                "last_group_error": last_group_error,
            }

        failed_skips_count = len(chunk_res["pending_skips"])
        logger.info(
            f"Provider {provider} failed for first slice ({len(target_slice)}/{total_vids} links); "
            + ("switching to next priority fallback." if has_fallback else "no fallback providers left.")
        )

    return {
        "has_groups": True,
        "cancelled": False,
        "ready": False,
        "post_thumb": post_thumb,
        "failed_skips": failed_skips_count,
        "last_group_error": last_group_error,
    }


async def run_direct_job(
    bot: Bot,
    chat_id: int | str,
    post_details_list: list[dict],
    priority: list[str],
    *,
    label: str = "",
    status_msg=None,
    reply_markup=None,
    cancel_check: Callable[[], bool] | None = None,
    on_post_done: Callable[[str, int, int], None] | None = None,
    on_post_skip: Callable[[str], None] | None = None,
    on_user_skip: Callable[[str], None] | None = None,
    on_post_ignore: Callable[[str], None] | None = None,
    on_status_update: Callable[[str, str, int, int], None] | None = None,
    should_yield_fn: Callable[[], bool] | None = None,
    skip_related_fn: Callable[[str], bool] | None = None,
    on_related_done: Callable[[str], None] | None = None,
    post_offset: int = 0,
    overall_total: int | None = None,
    inter_video_delay: float = 0.5,
    message_thread_id: int | None = None,
) -> dict:
    """
    Execute Mode 2 server-side pipeline using local temp staging (zero link cards in chat).
    Features multi-link concurrency, 6s album heartbeats, lookahead pipelining, 1-hop related
    topic downloads, and polling yield.
    """
    job = create_staging_job(chat_id, post_details_list, priority, label=label)
    posts = job["posts"]
    job_dir = Path(job["job_dir"])
    total_posts = len(posts)
    disp_total = int(overall_total) if overall_total is not None else total_posts
    job_seen_topic_ids: set[str] = {
        tid for tid in (_extract_topic_id(p.get("post_url", "")) for p in posts) if tid
    }

    card = ProgressCard(
        bot,
        chat_id,
        status_msg=status_msg,
        reply_markup=reply_markup,
        on_stage=on_status_update,
    )
    cancel_event = asyncio.Event()
    post_cancel_event = asyncio.Event()
    post_skip_event = asyncio.Event()

    async def _poll_cancel_watch():
        while not cancel_event.is_set():
            if cancel_check and cancel_check():
                cancel_event.set()
                post_cancel_event.set()
                return
            if consume_skip_for_chat(chat_id):
                post_skip_event.set()
                post_cancel_event.set()
            await asyncio.sleep(0.25)

    watcher = asyncio.create_task(_poll_cancel_watch())

    posts_succeeded = 0
    posts_failed = 0
    posts_ignored = 0
    videos_uploaded = 0
    videos_skipped = 0
    yielded = False
    yield_next_idx = total_posts
    succeeded_urls: list[str] = []
    permanently_failed_urls: list[str] = []
    lookahead_tasks: dict[int, tuple[asyncio.Task, list[bool]]] = {}

    def _should_yield_now(cur_idx: int) -> bool:
        return bool(
            (cur_idx + 1) < total_posts
            and should_yield_fn
            and should_yield_fn()
            and not (cancel_check and cancel_check())
        )

    def _schedule_lookahead(from_idx: int) -> None:
        if (cancel_check and cancel_check()) or cancel_event.is_set():
            return
        if should_yield_fn and should_yield_fn():
            return
        for ahead in range(1, _PIPELINE_LOOKAHEAD + 1):
            target_i = from_idx + ahead
            if target_i >= total_posts or target_i in lookahead_tasks:
                continue
            la_flag = [False]
            la_task = asyncio.create_task(
                _prepare_first_post_chunk(
                    card,
                    posts[target_i],
                    job_dir / f"p_{target_i}",
                    post_num=post_offset + target_i + 1,
                    total_posts=disp_total,
                    cancel_event=cancel_event,
                    ui_enabled=la_flag,
                )
            )
            lookahead_tasks[target_i] = (la_task, la_flag)

    try:
        if post_offset == 0:
            q_plats = sorted({p for p in (_post_platform_label(it) for it in posts) if p})
            q_plat_prefix = f"🌐 <b>{html.escape(', '.join(q_plats[:2]))}</b> • " if q_plats else "🔗 "
            await card.set_text(
                f"<blockquote>📦 <b>ButcherScraper • Server Queue</b>\n"
                f"{q_plat_prefix}Queued: <code>{disp_total}</code> post(s) • "
                f"<code>{job['total_links']}</code> priority link(s)\n"
                "⏳ <i>Starting server extraction...</i></blockquote>",
                force=True,
            )

        for p_idx, post in enumerate(posts):
            if cancel_event.is_set() or (cancel_check and cancel_check()):
                cancel_event.set()
                break

            post_skip_event.clear()
            post_cancel_event.clear()

            post_num = post_offset + p_idx + 1
            title = post.get("title") or "Untitled"
            post_dir = job_dir / f"p_{p_idx}"
            card.emit_stage("Extracting", title, post_num, disp_total)

            if p_idx in lookahead_tasks:
                # Promote background Post N+k prep into active foreground ProgressCard
                prep_task, la_flag = lookahead_tasks.pop(p_idx)
                la_flag[0] = True
                skip_wait = asyncio.create_task(post_cancel_event.wait())
                await asyncio.wait({prep_task, skip_wait}, return_when=asyncio.FIRST_COMPLETED)
                if not skip_wait.done():
                    skip_wait.cancel()
                    try:
                        await skip_wait
                    except BaseException:
                        pass
                if prep_task.done():
                    prep = await prep_task
                else:
                    prep_task.cancel()
                    try:
                        await prep_task
                    except BaseException:
                        pass
                    prep = {"has_groups": False, "cancelled": True}
            else:
                ui_flag = [True]
                prep = await _prepare_first_post_chunk(
                    card,
                    post,
                    post_dir,
                    post_num=post_num,
                    total_posts=disp_total,
                    cancel_event=post_cancel_event,
                    ui_enabled=ui_flag,
                )

            if cancel_event.is_set():
                remove_path(post_dir)
                update_staging_post(job, p_idx, "cancelled")
                break

            if post_skip_event.is_set() or prep.get("cancelled"):
                remove_path(post_dir)
                if post_skip_event.is_set() and not cancel_event.is_set():
                    update_staging_post(job, p_idx, "skipped")
                    posts_failed += 1
                    videos_skipped += 1
                    p_url = post.get("post_url", "")
                    permanently_failed_urls.append(p_url)
                    user_skip_cb = on_user_skip or on_post_skip
                    if user_skip_cb:
                        res_skip = user_skip_cb(p_url)
                        if asyncio.iscoroutine(res_skip):
                            await res_skip
                    await _send_notice(
                        bot,
                        chat_id,
                        build_skipped_card(post, reason="Skipped by user"),
                        message_thread_id=message_thread_id,
                    )
                    if _should_yield_now(p_idx):
                        yielded = True
                        yield_next_idx = p_idx + 1
                        break
                    continue
                update_staging_post(job, p_idx, "cancelled")
                break

            comment_groups = post.get("comment_priority_groups") or []
            related_topics = post.get("related_topics") or []

            if not prep.get("has_groups") and not comment_groups and not related_topics:
                update_staging_post(job, p_idx, "ignored")
                posts_ignored += 1
                p_url = post.get("post_url", "")
                logger.info(f"Silently ignoring post without supported links: {p_url}")
                if on_post_ignore:
                    res_ign = on_post_ignore(p_url)
                    if asyncio.iscoroutine(res_ign):
                        await res_ign
                elif on_post_skip:
                    res_skip = on_post_skip(p_url)
                    if asyncio.iscoroutine(res_skip):
                        await res_skip
                remove_path(post_dir)
                if _should_yield_now(p_idx):
                    yielded = True
                    yield_next_idx = p_idx + 1
                    break
                continue

            post_uploaded_count = 0
            post_cancelled = False
            last_group_error = prep.get("last_group_error") or "Extraction failed"

            async def _deliver_and_finish_prep(
                target_post: dict,
                target_prep: dict,
                target_dir: Path,
                *,
                caption_badge: str = "",
                allow_lookahead: bool = True,
            ) -> tuple[int, str]:
                nonlocal post_cancelled, videos_uploaded, videos_skipped
                if not target_prep.get("ready"):
                    videos_skipped += int(target_prep.get("failed_skips") or 0)
                    return 0, target_prep.get("last_group_error") or "Extraction failed"

                provider = target_prep["provider"]
                links = target_prep["links"]
                total_vids = target_prep["total_vids"]
                has_fallback = target_prep["has_fallback"]
                fb_tag = target_prep["fb_tag"]
                post_thumb = target_prep["post_thumb"]
                first_chunk = target_prep["first_chunk"]
                err_out = target_prep.get("last_group_error") or "Extraction failed"

                is_slots_mode = bool(target_prep.get("is_slots"))
                slots_list = target_prep.get("video_slots") or []
                more_total = len(slots_list) if is_slots_mode else len(links)
                if allow_lookahead and target_prep["next_offset"] >= more_total:
                    _schedule_lookahead(p_idx)

                async def _deliver_chunk(
                    c_items: list[dict],
                    c_sources: list[Path],
                    c_thumbs: list[Path],
                    c_skips: list[tuple[int, str]],
                    start_album_num: int,
                    *,
                    cur_provider: str = provider,
                ) -> tuple[int, int, str]:
                    nonlocal post_cancelled, videos_uploaded, videos_skipped
                    uploaded_here = 0
                    cur_album = start_album_num
                    err_msg = ""

                    try:
                        idx = 0
                        while idx < len(c_items):
                            if cancel_event.is_set() or (cancel_check and cancel_check()):
                                cancel_event.set()
                                post_cancelled = True
                                break
                            if post_skip_event.is_set():
                                post_cancelled = True
                                break
                            sub_batch = c_items[idx : idx + 10]
                            idx += len(sub_batch)
                            is_final_sub = idx >= len(c_items)
                            sent_n = await _flush_video_batch(
                                bot,
                                chat_id,
                                card,
                                target_post,
                                sub_batch,
                                c_sources if is_final_sub else [],
                                c_thumbs if is_final_sub else [],
                                post_num=post_num,
                                total_posts=disp_total,
                                provider=cur_provider,
                                album_num=cur_album,
                                total_links=total_vids,
                                cancel_event=post_cancel_event,
                                skipped_notes=c_skips if is_final_sub else None,
                                caption_badge=caption_badge,
                                message_thread_id=message_thread_id,
                            )
                            uploaded_here += sent_n
                            videos_uploaded += sent_n
                            cur_album += 1
                            if not is_final_sub and inter_video_delay > 0 and not post_cancel_event.is_set():
                                await asyncio.sleep(inter_video_delay)
                    except asyncio.CancelledError:
                        if not post_skip_event.is_set():
                            cancel_event.set()
                        post_cancelled = True
                    except Exception as e:
                        err_msg = f"{cur_provider}: {_short_reason(e)}"
                        logger.warning(f"Mode 2 album upload failed ({cur_provider}): {e}")
                    finally:
                        _cleanup_batch_files(c_items, c_sources, c_thumbs)

                    if uploaded_here > 0 and c_skips:
                        videos_skipped += len(c_skips)
                    return uploaded_here, cur_album, err_msg

                grp_uploaded, next_album, chunk_err = await _deliver_chunk(
                    first_chunk["items"],
                    first_chunk["sources"],
                    first_chunk["thumbs"],
                    first_chunk["pending_skips"],
                    1,
                )
                if chunk_err:
                    err_out = chunk_err

                offset = target_prep["next_offset"]
                while grp_uploaded > 0 and offset < more_total and not post_cancelled:
                    if cancel_event.is_set() or (cancel_check and cancel_check()):
                        cancel_event.set()
                        post_cancelled = True
                        break
                    if post_skip_event.is_set():
                        post_cancelled = True
                        break
                    if is_slots_mode:
                        next_slots = slots_list[offset : offset + 10]
                        more_slice, more_fb, more_sprov, more_prov_lbl = _build_slot_chunk_args(next_slots, offset + 1)
                        offset += len(next_slots)
                        if allow_lookahead and offset >= more_total:
                            _schedule_lookahead(p_idx)
                        more_res = await _prepare_link_chunk(
                            card,
                            target_post,
                            target_dir,
                            post_thumb,
                            post_num=post_num,
                            total_posts=disp_total,
                            provider=more_prov_lbl,
                            fb_tag="",
                            indexed_links=more_slice,
                            total_vids=total_vids,
                            cancel_event=post_cancel_event,
                            ui_enabled=[True],
                            slot_fallbacks=more_fb or None,
                            slot_providers=more_sprov,
                        )
                    else:
                        start_off = offset
                        more_slice = list(enumerate(links[start_off : start_off + 10], start_off + 1))
                        offset += len(more_slice)
                        if allow_lookahead and offset >= more_total:
                            _schedule_lookahead(p_idx)
                        more_eq_fb, _ = _build_equal_count_slot_fallbacks(
                            target_prep.get("groups") or target_post.get("priority_groups") or [],
                            target_prep["g_idx"],
                            start_off,
                            len(more_slice),
                        )
                        more_res = await _prepare_link_chunk(
                            card,
                            target_post,
                            target_dir,
                            post_thumb,
                            post_num=post_num,
                            total_posts=disp_total,
                            provider=provider,
                            fb_tag=fb_tag,
                            indexed_links=more_slice,
                            total_vids=total_vids,
                            cancel_event=post_cancel_event,
                            ui_enabled=[True],
                            slot_fallbacks=more_eq_fb or None,
                        )
                    if more_res["cancelled"]:
                        post_cancelled = True
                        break
                    if more_res["items"]:
                        more_up, next_album, more_err = await _deliver_chunk(
                            more_res["items"],
                            more_res["sources"],
                            more_res["thumbs"],
                            more_res["pending_skips"],
                            next_album,
                        )
                        grp_uploaded += more_up
                        if more_err:
                            err_out = more_err
                    elif more_res["pending_skips"]:
                        videos_skipped += len(more_res["pending_skips"])
                        first_idx, first_reason = more_res["pending_skips"][0]
                        if len(more_res["pending_skips"]) == 1:
                            tail_reason = first_reason
                            tail_idx = first_idx
                        else:
                            idxs = ", ".join(f"#{i}" for i, _ in more_res["pending_skips"][:5])
                            tail_reason = f"{len(more_res['pending_skips'])} links failed ({idxs})"
                            tail_idx = 0
                        await _send_notice(
                            bot,
                            chat_id,
                            build_skipped_card(
                                target_post,
                                reason=tail_reason,
                                host=provider,
                                vid_idx=tail_idx,
                                total_vids=total_vids,
                            ),
                            message_thread_id=message_thread_id,
                        )

                uploaded_total = grp_uploaded
                if uploaded_total == 0 and not has_fallback and not post_cancelled:
                    videos_skipped += len(first_chunk["pending_skips"])

                if uploaded_total == 0 and has_fallback and not post_cancelled:
                    t_groups = target_post.get("priority_groups") or []
                    for g_idx2 in range(target_prep["g_idx"] + 1, len(t_groups)):
                        if cancel_event.is_set() or (cancel_check and cancel_check()):
                            cancel_event.set()
                            post_cancelled = True
                            break
                        if post_skip_event.is_set():
                            post_cancelled = True
                            break
                        grp2 = t_groups[g_idx2]
                        prov2 = grp2["provider"]
                        links2 = grp2["links"]
                        total_vids2 = len(links2)
                        res2 = await _prepare_link_chunk(
                            card,
                            target_post,
                            target_dir,
                            post_thumb,
                            post_num=post_num,
                            total_posts=disp_total,
                            provider=prov2,
                            fb_tag=" (fallback)",
                            indexed_links=list(enumerate(links2[:10], 1)),
                            total_vids=total_vids2,
                            cancel_event=post_cancel_event,
                            ui_enabled=[True],
                        )
                        if res2["cancelled"]:
                            post_cancelled = True
                            break
                        if res2["last_error"]:
                            err_out = res2["last_error"]
                        if res2["items"]:
                            up2, _, err2 = await _deliver_chunk(
                                res2["items"],
                                res2["sources"],
                                res2["thumbs"],
                                res2["pending_skips"],
                                1,
                                cur_provider=prov2,
                            )
                            if err2:
                                err_out = err2
                            if up2 > 0:
                                uploaded_total = up2
                                break
                return uploaded_total, err_out

            if prep.get("has_groups"):
                update_staging_post(job, p_idx, "processing")
                main_up, main_err = await _deliver_and_finish_prep(
                    post,
                    prep,
                    post_dir,
                    caption_badge="",
                    allow_lookahead=(not comment_groups and not related_topics),
                )
                post_uploaded_count += main_up
                if main_err:
                    last_group_error = main_err

            if comment_groups and not post_cancelled:
                update_staging_post(job, p_idx, "processing")
                c_dir = post_dir / "comments"
                c_post = {
                    **post,
                    "priority_groups": comment_groups,
                    "video_slots": [],
                }
                c_prep = await _prepare_first_post_chunk(
                    card,
                    c_post,
                    c_dir,
                    post_num=post_num,
                    total_posts=disp_total,
                    cancel_event=post_cancel_event,
                    ui_enabled=[True],
                )
                if c_prep.get("cancelled") or post_cancel_event.is_set():
                    post_cancelled = True
                elif c_prep.get("has_groups"):
                    c_up, c_err = await _deliver_and_finish_prep(
                        c_post,
                        c_prep,
                        c_dir,
                        caption_badge="💬 <b>Commented Videos</b>",
                        allow_lookahead=(not related_topics),
                    )
                    post_uploaded_count += c_up
                    if c_up == 0 and c_err and post_uploaded_count == 0:
                        last_group_error = c_err
                remove_path(c_dir)

            if related_topics and not post_cancelled:
                from site_router import get_post_details_for_site

                parent_url = post.get("post_url") or ""
                parent_tid = _extract_topic_id(parent_url) or "post"
                skipped_attached_notes: list[str] = []
                for rt in related_topics[:_MAX_RELATED_TOPICS_PER_POST]:
                    if cancel_event.is_set() or (cancel_check and cancel_check()):
                        cancel_event.set()
                        post_cancelled = True
                        break
                    if post_skip_event.is_set():
                        post_cancelled = True
                        break
                    rt_url = str(rt.get("url") or "").strip()
                    rt_id = str(rt.get("id") or _extract_topic_id(rt_url) or "").strip()
                    if not rt_url or not rt_id or rt_id in job_seen_topic_ids:
                        continue
                    if skip_related_fn and skip_related_fn(rt_url):
                        logger.info(f"Skipping already-sent attached topic #{rt_id}: {rt_url}")
                        job_seen_topic_ids.add(rt_id)
                        continue
                    job_seen_topic_ids.add(rt_id)
                    try:
                        rt_det = await asyncio.to_thread(
                            get_post_details_for_site,
                            rt_url,
                            priority=priority,
                        )
                    except Exception as rte:
                        reason = _short_reason(rte)
                        logger.info(f"Attached topic #{rt_id} skipped ({reason}): {rt_url}")
                        skipped_attached_notes.append(
                            f"⚠️ Attached Topic #{html.escape(rt_id)} skipped (<code>{html.escape(reason[:80])}</code>)"
                        )
                        continue

                    rt_groups = order_priority_groups(rt_det.get("all_grouped") or {}, priority)
                    if not rt_groups:
                        logger.info(f"Attached topic #{rt_id} has no supported links: {rt_url}")
                        skipped_attached_notes.append(
                            f"⚠️ Attached Topic #{html.escape(rt_id)} skipped (no supported links)"
                        )
                        continue

                    rt_dt = rt_det.get("dt_ist")
                    rt_post = {
                        "title": rt_det.get("title") or f"Topic #{rt_id}",
                        "post_url": rt_det.get("post_url") or rt_url,
                        "forum_name": rt_det.get("forum_name") or post.get("forum_name"),
                        "date_str": rt_det.get("date_str") or (rt_dt.strftime("%d %b %Y") if rt_dt else None),
                        "time_str": rt_det.get("time_str") or ((rt_dt.strftime("%I:%M %p").lstrip("0") + " IST") if rt_dt else None),
                        "thumbnail": rt_det.get("thumbnail"),
                        "thumbnail_candidates": list(rt_det.get("thumbnail_candidates") or []),
                        "priority_groups": rt_groups,
                        "video_slots": build_video_slots(rt_det, priority),
                        "comment_priority_groups": [],
                        "related_topics": [],
                        "attached_from_id": parent_tid,
                        "attached_from_url": parent_url,
                    }
                    rt_dir = post_dir / f"rel_{rt_id}"
                    rt_prep = await _prepare_first_post_chunk(
                        card,
                        rt_post,
                        rt_dir,
                        post_num=post_num,
                        total_posts=disp_total,
                        cancel_event=post_cancel_event,
                        ui_enabled=[True],
                    )
                    if rt_prep.get("cancelled") or post_cancel_event.is_set():
                        remove_path(rt_dir)
                        post_cancelled = True
                        break
                    if rt_prep.get("has_groups"):
                        rt_up, rt_err = await _deliver_and_finish_prep(
                            rt_post,
                            rt_prep,
                            rt_dir,
                            caption_badge="",
                            allow_lookahead=False,
                        )
                        if rt_up > 0:
                            post_uploaded_count += rt_up
                            if on_related_done:
                                res_rd = on_related_done(rt_post["post_url"])
                                if asyncio.iscoroutine(res_rd):
                                    await res_rd
                        elif rt_err:
                            skipped_attached_notes.append(
                                f"⚠️ Attached Topic #{html.escape(rt_id)} skipped (<code>{html.escape(_short_reason(Exception(rt_err))[:80])}</code>)"
                            )
                    remove_path(rt_dir)

                if skipped_attached_notes and not post_cancelled:
                    await _send_notice(
                        bot,
                        chat_id,
                        "<blockquote>" + "\n".join(skipped_attached_notes) + "</blockquote>",
                        message_thread_id=message_thread_id,
                    )

            remove_path(post_dir)

            if post_cancelled or (post_skip_event.is_set() and not cancel_event.is_set()):
                if post_skip_event.is_set() and not cancel_event.is_set():
                    update_staging_post(job, p_idx, "skipped")
                    posts_failed += 1
                    videos_skipped += 1
                    post_url = post.get("post_url", "")
                    permanently_failed_urls.append(post_url)
                    user_skip_cb = on_user_skip or on_post_skip
                    if user_skip_cb:
                        res_skip = user_skip_cb(post_url)
                        if asyncio.iscoroutine(res_skip):
                            await res_skip
                    await _send_notice(
                        bot,
                        chat_id,
                        build_skipped_card(post, reason="Skipped by user"),
                        message_thread_id=message_thread_id,
                    )
                    if _should_yield_now(p_idx):
                        yielded = True
                        yield_next_idx = p_idx + 1
                        break
                    continue
                update_staging_post(job, p_idx, "cancelled")
                break

            if post_uploaded_count > 0:
                update_staging_post(job, p_idx, "done")
                posts_succeeded += 1
                succeeded_urls.append(post.get("post_url", ""))
                if on_post_done:
                    res_cb = on_post_done(post.get("post_url", ""), post_uploaded_count, 0)
                    if asyncio.iscoroutine(res_cb):
                        await res_cb
            elif related_topics:
                update_staging_post(job, p_idx, "done")
                posts_succeeded += 1
                succeeded_urls.append(post.get("post_url", ""))
                await _send_notice(bot, chat_id, format_related_topics_card(post), message_thread_id=message_thread_id)
                if on_post_done:
                    res_cb = on_post_done(post.get("post_url", ""), 0, 0)
                    if asyncio.iscoroutine(res_cb):
                        await res_cb
            else:
                update_staging_post(job, p_idx, "failed")
                posts_failed += 1
                post_url = post.get("post_url", "")
                permanently_failed_urls.append(post_url)
                if on_post_skip:
                    res_skip = on_post_skip(post_url)
                    if asyncio.iscoroutine(res_skip):
                        await res_skip
                if videos_skipped == 0 or last_group_error:
                    await _send_notice(
                        bot,
                        chat_id,
                        build_skipped_card(post, reason=last_group_error),
                        message_thread_id=message_thread_id,
                    )

            if _should_yield_now(p_idx):
                yielded = True
                yield_next_idx = p_idx + 1
                break
            if post_uploaded_count > 0 and inter_video_delay > 0 and (p_idx + 1) < total_posts and not (cancel_check and cancel_check()):
                await asyncio.sleep(inter_video_delay)

        return {
            "posts_total": total_posts,
            "posts_succeeded": posts_succeeded,
            "posts_failed": posts_failed,
            "posts_ignored": posts_ignored,
            "videos_uploaded": videos_uploaded,
            "videos_skipped": videos_skipped,
            "cancelled": cancel_event.is_set(),
            "yielded": yielded,
            "next_index": yield_next_idx,
            "succeeded_post_urls": succeeded_urls,
            "permanently_failed_urls": permanently_failed_urls,
        }
    finally:
        for la_task, _ in list(lookahead_tasks.values()):
            if not la_task.done():
                la_task.cancel()
        for la_task, _ in list(lookahead_tasks.values()):
            try:
                await la_task
            except BaseException:
                pass
        lookahead_tasks.clear()
        if watcher is not None:
            watcher.cancel()
            try:
                await watcher
            except asyncio.CancelledError:
                pass
        clear_skip_for_chat(chat_id)
        await cleanup_staging_job(job)
