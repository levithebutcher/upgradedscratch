# media_engine/staging.py
# ---------------------------------------------------------------
# Local server-side temporary staging queue for Mode 2 (direct).
# Saves ONLY priority-list providers + links on disk (never sent to Telegram),
# and cleans everything up once upload/cancellation finishes.
# ---------------------------------------------------------------

from datetime import datetime, timedelta, timezone
import json
import logging
from pathlib import Path
import shutil
import time
import uuid

from media_engine.cleaner import async_remove_path, remove_path
from media_engine.config_bridge import DOWNLOAD_DIR

logger = logging.getLogger(__name__)
_IST = timezone(timedelta(hours=5, minutes=30))


def order_priority_groups(all_grouped: dict, priority: list[str] | None) -> list[dict]:
    """
    Build ordered priority groups strictly from the user's priority list.
    Returns [{"provider": str, "links": [str, ...]}, ...].
    """
    if not all_grouped or not priority:
        return []

    groups: list[dict] = []
    seen_providers: set[str] = set()
    for raw_p in priority:
        provider = (raw_p or "").lower().strip()
        if not provider or provider in seen_providers:
            continue
        seen_providers.add(provider)
        raw_links = all_grouped.get(provider) or []
        clean_links: list[str] = []
        seen_links: set[str] = set()
        for u in raw_links:
            if isinstance(u, str):
                su = u.strip()
                if su and su not in seen_links:
                    seen_links.add(su)
                    clean_links.append(su)
        if clean_links:
            groups.append({"provider": provider, "links": clean_links})
    return groups


def build_video_slots(details: dict, priority: list[str] | None) -> list[dict]:
    """
    Build per-video mirror candidate lists for multi-section posts.
    Returns [] for standard (non-sectioned) posts.
    """
    sections = details.get("video_sections") or []
    if len(sections) < 2 or not priority:
        return []
    slots: list[dict] = []
    for sec in sections:
        sec_groups = order_priority_groups(sec.get("grouped") or {}, priority)
        if not sec_groups:
            continue
        sec_title = sec.get("title") or ""
        primary_links = sec_groups[0]["links"]
        for i, prim_url in enumerate(primary_links):
            cands: list[tuple[str, str]] = [(sec_groups[0]["provider"], prim_url)]
            for fb_grp in sec_groups[1:]:
                if len(fb_grp["links"]) == len(primary_links):
                    cands.append((fb_grp["provider"], fb_grp["links"][i]))
            slots.append({"title": sec_title, "candidates": cands})
    return slots


def partition_direct_posts(details_list: list[dict], priority: list[str] | None) -> tuple[list[dict], list[dict]]:
    """Split prefetched posts into (actionable_with_links_or_related, ignored_empty_posts)."""
    actionable: list[dict] = []
    ignored: list[dict] = []
    for det in details_list or []:
        if (
            order_priority_groups(det.get("all_grouped") or {}, priority)
            or order_priority_groups(det.get("comment_all_grouped") or {}, priority)
            or bool(det.get("related_topics"))
        ):
            actionable.append(det)
        else:
            ignored.append(det)
    return actionable, ignored


def _serialize_post_entry(idx: int, details: dict, priority: list[str]) -> dict:
    dt_ist = details.get("dt_ist")
    date_str = details.get("date_str") or (dt_ist.strftime("%d %b %Y") if dt_ist else None)
    time_str = details.get("time_str") or ((dt_ist.strftime("%I:%M %p").lstrip("0") + " IST") if dt_ist else None)
    return {
        "index": idx,
        "title": details.get("title") or "Untitled",
        "post_url": details.get("post_url") or "",
        "forum_name": details.get("forum_name"),
        "date_str": date_str,
        "time_str": time_str,
        "thumbnail": details.get("thumbnail"),
        "thumbnail_candidates": list(details.get("thumbnail_candidates") or []),
        "priority_groups": order_priority_groups(details.get("all_grouped") or {}, priority),
        "video_slots": build_video_slots(details, priority),
        "comment_priority_groups": order_priority_groups(details.get("comment_all_grouped") or {}, priority),
        "related_topics": [dict(rt) for rt in (details.get("related_topics") or [])],
        "status": "pending",
    }


def _atomic_write_json(path: Path, data: dict) -> None:
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def create_staging_job(
    chat_id: int | str,
    post_details_list: list[dict],
    priority: list[str],
    label: str = "",
) -> dict:
    """
    Create local temporary queue folder & queue.json on server only.
    Never exposes raw links to Telegram.
    """
    DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
    job_id = f"job_{chat_id}_{int(time.time())}_{uuid.uuid4().hex[:6]}"
    job_dir = DOWNLOAD_DIR / job_id
    job_dir.mkdir(parents=True, exist_ok=True)

    posts = [_serialize_post_entry(i, d, priority) for i, d in enumerate(post_details_list)]
    total_links = sum(
        (
            len(p["video_slots"])
            if p.get("video_slots")
            else (len(p["priority_groups"][0]["links"]) if p["priority_groups"] else 0)
        )
        + (len(p["comment_priority_groups"][0]["links"]) if p.get("comment_priority_groups") else 0)
        for p in posts
    )
    payload = {
        "job_id": job_id,
        "chat_id": str(chat_id),
        "label": label,
        "created_at": datetime.now(_IST).isoformat(),
        "posts": posts,
    }
    queue_file = job_dir / "queue.json"
    _atomic_write_json(queue_file, payload)
    return {
        "job_id": job_id,
        "job_dir": job_dir,
        "queue_file": queue_file,
        "posts": posts,
        "total_links": total_links,
    }


def update_staging_post(job: dict, post_idx: int, status: str) -> None:
    """Update a queued post status cleanly in local queue.json."""
    try:
        posts = job.get("posts") or []
        if 0 <= post_idx < len(posts):
            posts[post_idx]["status"] = status
        q_file = job.get("queue_file")
        if q_file and Path(q_file).parent.exists():
            _atomic_write_json(
                Path(q_file),
                {
                    "job_id": job.get("job_id"),
                    "chat_id": str(job.get("chat_id", "")),
                    "posts": posts,
                },
            )
    except Exception as e:
        logger.debug(f"Staging queue update skipped: {e}")


async def cleanup_staging_job(job: dict | None) -> int:
    """Delete entire temporary staging folder & queue.json; return leftover bytes (0)."""
    if not job:
        return 0
    job_dir = Path(job.get("job_dir") or "")
    if job_dir.exists():
        await async_remove_path(job_dir)
    if job_dir.exists():
        remove_path(job_dir)
    return 0


def clean_stale_direct_jobs() -> int:
    """Wipe orphaned temporary job directories on bot startup."""
    removed = 0
    if not DOWNLOAD_DIR.exists():
        return 0
    for item in DOWNLOAD_DIR.iterdir():
        try:
            if item.is_dir() and item.name.startswith("job_"):
                shutil.rmtree(item, ignore_errors=True)
                removed += 1
        except Exception as e:
            logger.debug(f"Could not wipe stale temp dir {item}: {e}")
    return removed
