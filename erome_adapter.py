# erome_adapter.py
# ---------------------------------------------------------------
# Lightweight paste-link-only adapter for Erome albums (erome.com/a/<id>).
#   - NO polling, NO /forums, NO /watch, NO sent_posts.json tracking.
#   - Supports both Mode 1 (poster card + MP4 links) & Mode 2 (direct upload).
# ---------------------------------------------------------------

import logging
import re
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup

from config import DEFAULT_PRIORITY
import scraper_common as _base

logger = logging.getLogger(__name__)

_EROME_ALBUM_RE = re.compile(r"^/a/[A-Za-z0-9_-]+/?$")


def is_erome_url(url: str) -> bool:
    try:
        host = (urlparse(str(url or "")).hostname or "").lower().rstrip(".")
        return host == "erome.com" or host.endswith(".erome.com")
    except Exception:
        return False


def is_erome_album_url(url: str) -> bool:
    if not is_erome_url(url):
        return False
    try:
        path = (urlparse(str(url or "")).path or "").strip()
        return bool(_EROME_ALBUM_RE.fullmatch(path))
    except Exception:
        return False


def get_erome_post_details(url: str, priority: list | None = None) -> dict:
    """Fetch an Erome album page and return a post_details payload for Mode 1 & Mode 2."""
    if priority is None:
        priority = DEFAULT_PRIORITY
    resp = _base._http_get(
        url,
        headers={"Referer": "https://www.erome.com/"},
    )
    if resp is None or resp.status_code >= 400:
        code = getattr(resp, "status_code", 0)
        raise RuntimeError(f"Erome HTTP {code}: {url}")

    final_url = str(resp.url)
    soup = BeautifulSoup(resp.text or "", _base._BS_PARSER)

    h1 = soup.select_one("h1.album-title-page") or soup.select_one("h1")
    title = " ".join(h1.get_text(" ", strip=True).split()) if h1 else _base._extract_title(soup)
    title = re.sub(r"\s*[-|]\s*EroMe\s*$", "", title or "", flags=re.I).strip() or "Erome Album"

    thumb_cands: list[str] = []
    og = soup.select_one('meta[property="og:image"]')
    if og and og.get("content"):
        u = urljoin(final_url, str(og["content"]).strip())
        if u.startswith(("http://", "https://")) and _base._is_valid_thumb_url(u):
            thumb_cands.append(u)

    videos: list[str] = []
    seen_v: set[str] = set()
    for group in soup.select(".media-group"):
        if not thumb_cands:
            img = group.select_one(".img[data-src], img[data-src], img[src]")
            if img:
                cand_t = (img.get("data-src") or img.get("src") or "").strip()
                if cand_t and not cand_t.startswith("data:"):
                    tu = urljoin(final_url, cand_t)
                    if tu.startswith(("http://", "https://")) and _base._is_valid_thumb_url(tu):
                        thumb_cands.append(tu)
        player = group.select_one("video.player") or group.select_one("video")
        if not player:
            continue
        sources = [
            tag for tag in player.select("source[src]")
            if ".mp4" in (tag.get("src") or "").lower()
        ]
        chosen = ""
        if sources:
            best = max(
                sources,
                key=lambda tag: int(tag["res"]) if str(tag.get("res", "")).isdigit() else 0,
            )
            chosen = urljoin(final_url, str(best["src"]).strip())
        elif player.get("src") and ".mp4" in str(player["src"]).lower():
            chosen = urljoin(final_url, str(player["src"]).strip())
        if chosen.startswith(("http://", "https://")) and chosen not in seen_v:
            seen_v.add(chosen)
            videos.append(chosen)

    grouped = {"erome": videos} if videos else {}
    eff_prio = list(priority or [])
    if "erome" not in eff_prio:
        eff_prio.append("erome")
    base_payload = {
        "title": title[:140],
        "forum_name": "Erome",
        "dt_ist": None,
        "thumbnail": thumb_cands[0] if thumb_cands else None,
        "thumbnail_candidates": thumb_cands[:3],
        "post_url": final_url,
        "all_grouped": _base._copy_grouped_links(grouped),
        "video_sections": [],
        "comment_all_grouped": {},
        "related_topics": [],
    }
    return _base._build_post_details_payload(base_payload, eff_prio, "Erome", None)
