# time_filters.py
# ---------------------------------------------------------------
# IST timezone conversion, post timestamp extraction, aur
# flexible filter parsing (buttons + natural chat text dono ke liye).
# ---------------------------------------------------------------

from dataclasses import dataclass, replace
from datetime import date, datetime, time as dt_time, timedelta, timezone
import re

from config import (
    ADMIN_MAX_LATEST_N,
    ADMIN_MAX_RANGE_PAGES,
    MAX_RANGE_PAGES,
    MAX_SCRAPE_RESULTS,
)

IST = timezone(timedelta(hours=5, minutes=30))

_MONTH_MAP = {
    "jan": 1, "january": 1,
    "feb": 2, "february": 2,
    "mar": 3, "march": 3,
    "apr": 4, "april": 4,
    "may": 5,
    "jun": 6, "june": 6,
    "jul": 7, "july": 7,
    "aug": 8, "august": 8,
    "sep": 9, "sept": 9, "september": 9,
    "oct": 10, "october": 10,
    "nov": 11, "november": 11,
    "dec": 12, "december": 12,
}

_MONTH_NAMES_PATTERN = (
    r"jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|june?|july?|"
    r"aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?"
)

_DATE_TOKEN_RE = re.compile(
    rf"(?:"
    rf"(?P<iso>\d{{4}}-\d{{1,2}}-\d{{1,2}})"
    rf"|(?P<dmy_slash>\d{{1,2}}[/-]\d{{1,2}}[/-]\d{{2,4}})"
    rf"|(?P<d_mon_y>\d{{1,2}}\s+(?:{_MONTH_NAMES_PATTERN})(?:\s*,?\s*\d{{4}})?)\b"
    rf"|(?P<mon_d_y>\b(?:{_MONTH_NAMES_PATTERN})\s+\d{{1,2}}(?:\s*,?\s*\d{{4}})?)"
    rf")",
    re.I,
)

_TIME_TOKEN_RE = re.compile(
    r"(?:(?P<tod>subah|morning|dopahar|afternoon|shaam|sham|evening|raat|night)\s+)?"
    r"(?P<hour>\d{1,2})"
    r"(?::(?P<minute>\d{2}))?"
    r"(?:\s*(?P<ampm>am|pm))?"
    r"(?:\s*(?:baje|hrs?|hours?))?",
    re.I,
)


@dataclass(frozen=True)
class FilterSpec:
    """Forum post filtering configuration (IST timezone)."""

    kind: str  # "latest_n" | "today" | "relative" | "time_range" | "date_range" | "search"
    label: str
    limit: int = MAX_SCRAPE_RESULTS
    start_dt: datetime | None = None
    end_dt: datetime | None = None
    max_pages: int = MAX_RANGE_PAGES
    query: str = ""

    def matches(self, dt_ist: datetime | None, title: str | None = None) -> bool:
        if self.query:
            title_low = (title or "").lower()
            tokens = [tok for tok in self.query.lower().split() if tok]
            if not tokens or not all(tok in title_low for tok in tokens):
                return False
        if self.kind in ("latest_n", "search"):
            return True
        if dt_ist is None:
            return False
        if self.start_dt is not None and dt_ist < self.start_dt:
            return False
        if self.end_dt is not None and dt_ist > self.end_dt:
            return False
        return True

    def should_stop_scanning(self, dt_ist: datetime | None) -> bool:
        """Start-date descending order mein agar post start_dt se purana ho toh scan rokein."""
        if self.kind in ("latest_n", "search") or self.start_dt is None or dt_ist is None:
            return False
        return dt_ist < self.start_dt


def serialize_filter_spec(spec: FilterSpec) -> dict:
    """FilterSpec ko Drive JSON persistence ke liye dict mein badlein."""
    return {
        "kind": spec.kind,
        "label": spec.label,
        "limit": int(spec.limit),
        "start_iso": spec.start_dt.isoformat() if spec.start_dt else None,
        "end_iso": spec.end_dt.isoformat() if spec.end_dt else None,
        "max_pages": int(spec.max_pages),
        "query": spec.query,
    }


def deserialize_filter_spec(data: dict) -> FilterSpec | None:
    """Saved dict se FilterSpec wapas banayein."""
    if not isinstance(data, dict) or not data.get("kind") or not data.get("label"):
        return None
    try:
        limit = int(data.get("limit", MAX_SCRAPE_RESULTS))
    except (ValueError, TypeError):
        limit = MAX_SCRAPE_RESULTS
    try:
        max_pages = int(data.get("max_pages", MAX_RANGE_PAGES))
    except (ValueError, TypeError):
        max_pages = MAX_RANGE_PAGES
    return FilterSpec(
        kind=str(data["kind"]),
        label=str(data["label"]),
        limit=limit,
        start_dt=parse_iso_to_ist(data.get("start_iso")),
        end_dt=parse_iso_to_ist(data.get("end_iso")),
        max_pages=max_pages,
        query=str(data.get("query") or ""),
    )


def now_ist() -> datetime:
    """Current IST datetime return karein."""
    return datetime.now(IST)


def parse_iso_to_ist(raw_dt: str | None) -> datetime | None:
    """ISO datetime string (e.g. '2026-12-15T02:45:34Z') ko IST mein convert karein."""
    if not raw_dt or not isinstance(raw_dt, str):
        return None
    s = raw_dt.strip()
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(IST)
    except ValueError:
        return None


def parse_relative_to_ist(text: str | None, ref_now: datetime | None = None) -> datetime | None:
    """Fallback parser jab <time datetime=...> attribute na ho."""
    if not text or not isinstance(text, str):
        return None
    now = ref_now or now_ist()
    t = " ".join(text.strip().lower().split())
    if not t:
        return None

    if t in ("just now", "a moment ago", "moments ago"):
        return now
    if "yesterday" in t:
        return now - timedelta(days=1)

    m = re.search(r"(\d+|a|an)\s+(second|sec|minute|min|hour|hr|day|week|month|year)s?\s+ago", t)
    if m:
        raw_num, unit = m.group(1), m.group(2)
        val = 1 if raw_num in ("a", "an") else int(raw_num)
        if unit in ("second", "sec"):
            return now - timedelta(seconds=val)
        if unit in ("minute", "min"):
            return now - timedelta(minutes=val)
        if unit in ("hour", "hr"):
            return now - timedelta(hours=val)
        if unit == "day":
            return now - timedelta(days=val)
        if unit == "week":
            return now - timedelta(weeks=val)
        if unit == "month":
            return now - timedelta(days=val * 30)
        if unit == "year":
            return now - timedelta(days=val * 365)

    # e.g. "December 7" or "Dec 7 2026"
    m_mon = re.search(r"\b([a-zA-Z]{3,9})\s+(\d{1,2})(?:\s*,?\s*(\d{4}))?\b", t)
    if m_mon and m_mon.group(1).lower() in _MONTH_MAP:
        mon = _MONTH_MAP[m_mon.group(1).lower()]
        day = int(m_mon.group(2))
        year = int(m_mon.group(3)) if m_mon.group(3) else now.year
        try:
            candidate = datetime(year, mon, day, 12, 0, tzinfo=IST)
            if not m_mon.group(3) and candidate > now + timedelta(days=1):
                candidate = candidate.replace(year=year - 1)
            return candidate
        except ValueError:
            return None

    return None


# ===============================================================
# FILTER PRESET FACTORIES
# ===============================================================

def make_latest_filter(
    n: int,
    *,
    max_limit: int = MAX_SCRAPE_RESULTS,
    max_pages_cap: int = MAX_RANGE_PAGES,
) -> FilterSpec:
    clamped = max(1, min(int(n), max_limit))
    pages_needed = max(2, (clamped + 23) // 24 + 1)
    return FilterSpec(
        kind="latest_n",
        label=f"Latest {clamped} Post{'s' if clamped != 1 else ''}",
        limit=clamped,
        max_pages=min(pages_needed, max_pages_cap),
    )


def apply_admin_filter_limits(
    spec: FilterSpec | None,
    is_admin_user: bool,
) -> FilterSpec | None:
    """Admin users ke liye unlimited posts aur deep multi-page scan enable karein."""
    if spec is None or not is_admin_user:
        return spec
    if spec.kind == "latest_n":
        pages_needed = max(spec.max_pages, (max(1, spec.limit) + 23) // 24 + 1)
        return replace(spec, max_pages=min(pages_needed, ADMIN_MAX_RANGE_PAGES))
    return replace(spec, limit=0, max_pages=ADMIN_MAX_RANGE_PAGES)


def make_today_filter(ref_now: datetime | None = None) -> FilterSpec:
    now = ref_now or now_ist()
    start_dt = datetime.combine(now.date(), dt_time.min, tzinfo=IST)
    end_dt = datetime.combine(now.date(), dt_time.max, tzinfo=IST)
    return FilterSpec(
        kind="today",
        label=f"Today ({now.strftime('%d %b %Y')} IST)",
        limit=MAX_SCRAPE_RESULTS,
        start_dt=start_dt,
        end_dt=end_dt,
        max_pages=MAX_RANGE_PAGES,
    )


def make_relative_filter(
    *,
    minutes: int = 0,
    hours: int = 0,
    days: int = 0,
    ref_now: datetime | None = None,
) -> FilterSpec:
    now = ref_now or now_ist()
    delta = timedelta(minutes=minutes, hours=hours, days=days)
    if delta.total_seconds() <= 0:
        delta = timedelta(hours=1)

    parts = []
    if days:
        parts.append(f"{days} Day{'s' if days != 1 else ''}")
    if hours:
        parts.append(f"{hours} Hour{'s' if hours != 1 else ''}")
    if minutes:
        parts.append(f"{minutes} Min{'s' if minutes != 1 else ''}")
    label = "Last " + " ".join(parts)

    return FilterSpec(
        kind="relative",
        label=label,
        limit=MAX_SCRAPE_RESULTS,
        start_dt=now - delta,
        end_dt=now + timedelta(minutes=2),
        max_pages=MAX_RANGE_PAGES,
    )


def make_time_range_filter(start_dt: datetime, end_dt: datetime) -> FilterSpec:
    if end_dt < start_dt:
        start_dt, end_dt = end_dt, start_dt
    same_day = start_dt.date() == end_dt.date()
    if same_day:
        label = (
            f"{start_dt.strftime('%d %b')} "
            f"{start_dt.strftime('%I:%M %p').lstrip('0')} – {end_dt.strftime('%I:%M %p').lstrip('0')} IST"
        )
    else:
        label = (
            f"{start_dt.strftime('%d %b %I:%M %p')} – {end_dt.strftime('%d %b %I:%M %p')} IST"
        )
    return FilterSpec(
        kind="time_range",
        label=label,
        limit=MAX_SCRAPE_RESULTS,
        start_dt=start_dt,
        end_dt=end_dt,
        max_pages=MAX_RANGE_PAGES,
    )


def make_search_filter(query: str) -> FilterSpec | None:
    cleaned = " ".join((query or "").split())
    if not cleaned:
        return None
    short_q = cleaned[:36] + ("…" if len(cleaned) > 36 else "")
    return FilterSpec(
        kind="search",
        label=f"Search: {short_q}",
        limit=MAX_SCRAPE_RESULTS,
        max_pages=MAX_RANGE_PAGES,
        query=cleaned,
    )


def make_catchup_filter(start_dt: datetime, end_dt: datetime) -> FilterSpec:
    """Polling resume window (bina fixed post count cap ke, max_pages scan guard ke saath)."""
    if end_dt < start_dt:
        start_dt, end_dt = end_dt, start_dt
    return FilterSpec(
        kind="catchup",
        label=(
            f"{start_dt.strftime('%d %b %I:%M %p').lstrip('0')} – "
            f"{end_dt.strftime('%I:%M %p').lstrip('0')} IST"
        ),
        limit=0,
        start_dt=start_dt,
        end_dt=end_dt,
        max_pages=MAX_RANGE_PAGES,
    )


def make_date_range_filter(start_date: date, end_date: date) -> FilterSpec:
    if end_date < start_date:
        start_date, end_date = end_date, start_date
    start_dt = datetime.combine(start_date, dt_time.min, tzinfo=IST)
    end_dt = datetime.combine(end_date, dt_time.max, tzinfo=IST)
    if start_date == end_date:
        label = start_date.strftime("%d %b %Y (IST)")
    else:
        label = f"{start_date.strftime('%d %b %Y')} – {end_date.strftime('%d %b %Y')} (IST)"
    return FilterSpec(
        kind="date_range",
        label=label,
        limit=MAX_SCRAPE_RESULTS,
        start_dt=start_dt,
        end_dt=end_dt,
        max_pages=MAX_RANGE_PAGES,
    )


# ===============================================================
# NATURAL & SHORTHAND TEXT INPUT PARSER
# ===============================================================

def _parse_single_date(token: str, default_year: int, ref_date: date | None = None) -> date | None:
    s = token.strip().replace(",", " ")
    s = " ".join(s.split())

    m_iso = re.fullmatch(r"(\d{4})-(\d{1,2})-(\d{1,2})", s)
    if m_iso:
        try:
            return date(int(m_iso.group(1)), int(m_iso.group(2)), int(m_iso.group(3)))
        except ValueError:
            return None

    m_slash = re.fullmatch(r"(\d{1,2})[/-](\d{1,2})[/-](\d{2,4})", s)
    if m_slash:
        d, m, y = int(m_slash.group(1)), int(m_slash.group(2)), int(m_slash.group(3))
        if y < 100:
            y += 2000
        try:
            return date(y, m, d)
        except ValueError:
            return None

    m_dmy = re.fullmatch(r"(\d{1,2})\s+([a-zA-Z]{3,9})(?:\s+(\d{4}))?", s)
    if m_dmy and m_dmy.group(2).lower() in _MONTH_MAP:
        d = int(m_dmy.group(1))
        m = _MONTH_MAP[m_dmy.group(2).lower()]
        explicit_year = m_dmy.group(3)
        y = int(explicit_year) if explicit_year else default_year
        try:
            parsed = date(y, m, d)
            if not explicit_year and ref_date and parsed > ref_date + timedelta(days=2):
                parsed = date(y - 1, m, d)
            return parsed
        except ValueError:
            return None

    m_mdy = re.fullmatch(r"([a-zA-Z]{3,9})\s+(\d{1,2})(?:\s+(\d{4}))?", s)
    if m_mdy and m_mdy.group(1).lower() in _MONTH_MAP:
        m = _MONTH_MAP[m_mdy.group(1).lower()]
        d = int(m_mdy.group(2))
        explicit_year = m_mdy.group(3)
        y = int(explicit_year) if explicit_year else default_year
        try:
            parsed = date(y, m, d)
            if not explicit_year and ref_date and parsed > ref_date + timedelta(days=2):
                parsed = date(y - 1, m, d)
            return parsed
        except ValueError:
            return None

    return None


def _parse_time_piece(piece: str, default_date: date, default_year: int) -> datetime | None:
    """'10am', '14 dec 10:30 pm', 'shaam 6 baje', '18:00' ko IST datetime mein badlein."""
    s = " ".join(piece.strip().split())
    if not s:
        return None

    target_date = default_date
    d_match = _DATE_TOKEN_RE.search(s)
    if d_match:
        parsed_d = _parse_single_date(d_match.group(0), default_year, ref_date=default_date)
        if parsed_d is None:
            return None
        target_date = parsed_d
        s = (s[: d_match.start()] + " " + s[d_match.end() :]).strip()
    elif re.search(r"\b(yesterday|kal)\b", s, re.I):
        target_date = default_date - timedelta(days=1)
        s = re.sub(r"\b(yesterday|kal)\b", "", s, flags=re.I).strip()
    elif re.search(r"\b(today|aaj)\b", s, re.I):
        s = re.sub(r"\b(today|aaj)\b", "", s, flags=re.I).strip()

    t_match = _TIME_TOKEN_RE.search(s)
    if not t_match:
        return None

    tod = (t_match.group("tod") or "").lower()
    hour = int(t_match.group("hour"))
    minute = int(t_match.group("minute") or 0)
    ampm = (t_match.group("ampm") or "").lower()

    if minute < 0 or minute > 59:
        return None

    if ampm:
        if hour < 1 or hour > 12:
            return None
        if ampm == "am":
            hour = 0 if hour == 12 else hour
        else:
            hour = 12 if hour == 12 else hour + 12
    elif tod:
        if hour < 0 or hour > 23:
            return None
        if tod in ("subah", "morning"):
            if hour == 12:
                hour = 0
        elif tod in ("dopahar", "afternoon"):
            if 1 <= hour <= 6:
                hour += 12
        elif tod in ("shaam", "sham", "evening"):
            if 1 <= hour <= 11:
                hour += 12
        elif tod in ("raat", "night"):
            if hour == 12:
                hour = 0
            elif 6 <= hour <= 11:
                hour += 12
    else:
        if hour < 0 or hour > 23:
            return None

    return datetime.combine(target_date, dt_time(hour, minute), tzinfo=IST)


def _split_range_sides(text: str) -> tuple[str, str] | None:
    """'-', 'to', 'se' separator se 2 parts nikaalein (single dates ko na todte hue)."""
    if re.fullmatch(r"(?:\d{4}-\d{1,2}-\d{1,2}|\d{1,2}[/-]\d{1,2}[/-]\d{2,4})", text.strip()):
        return None

    # Pehle explicit word separators ('to', 'se', 'till', 'tak')
    m_word = re.split(r"\s+(?:to|se|till|until)\s+", text, maxsplit=1, flags=re.I)
    if len(m_word) == 2:
        left = m_word[0].strip()
        right = re.sub(r"\s+(?:tak|ke\s+posts|posts)\s*$", "", m_word[1], flags=re.I).strip()
        return left, right

    # En-dash / spaced hyphen / unspaced hyphen between non-ISO tokens (e.g. "10am-6pm")
    m_dash = re.split(r"\s*[–—]\s*|\s+-\s+|(?<=[a-zA-Z0-9])\s*-\s*(?=\d{1,2}(?::\d{2})?\s*(?:am|pm)?\b)", text, maxsplit=1)
    if len(m_dash) == 2 and not re.fullmatch(r"\d{4}", m_dash[0].strip()):
        return m_dash[0].strip(), m_dash[1].strip()

    return None


def parse_filter_input(
    text: str,
    expected_kind: str | None = None,
    ref_now: datetime | None = None,
    *,
    unlimited: bool = False,
) -> FilterSpec | None:
    """
    User ka typed text parse karke FilterSpec banayein.
    Supports:
      - Count: "5", "last 10", "latest 15"
      - Today / Yesterday: "today", "aaj", "yesterday", "kal"
      - Relative: "30m", "2h", "last 2 hours", "last 3 days"
      - Time range: "10am - 6pm", "10:00-18:00", "subah 10 se shaam 6", "14 dec 10pm - 15 dec 2am"
      - Date range: "1 dec 2026 - 5 dec 2026", "2026-12-01 to 2026-12-05", "5 dec 2026"
    """
    spec = _parse_filter_input_core(
        text,
        expected_kind=expected_kind,
        ref_now=ref_now,
        unlimited=unlimited,
    )
    return apply_admin_filter_limits(spec, unlimited)


def _parse_filter_input_core(
    text: str,
    expected_kind: str | None = None,
    ref_now: datetime | None = None,
    *,
    unlimited: bool = False,
) -> FilterSpec | None:
    if not text or not isinstance(text, str):
        return None

    now = ref_now or now_ist()
    cleaned = " ".join(text.strip().split())
    if not cleaned:
        return None

    if expected_kind == "search":
        return make_search_filter(cleaned)

    low = cleaned.lower()
    latest_cap = ADMIN_MAX_LATEST_N if unlimited else MAX_SCRAPE_RESULTS
    pages_cap = ADMIN_MAX_RANGE_PAGES if unlimited else MAX_RANGE_PAGES

    if expected_kind is None:
        m_search = re.fullmatch(r"(?:search|find)\s+(.+)", cleaned, re.I)
        if m_search:
            return make_search_filter(m_search.group(1))

    # 1. Pure integer count -> latest_n (unless specifically expecting something else, still intuitive)
    if re.fullmatch(r"\d{1,3}", low):
        n = int(low)
        if 1 <= n <= latest_cap:
            return make_latest_filter(n, max_limit=latest_cap, max_pages_cap=pages_cap)
        return None

    # 2. Explicit latest/last N count (bina time unit ke)
    m_last_n = re.fullmatch(r"(?:last|latest|top)\s+(\d{1,3})(?:\s+posts?)?", low)
    if m_last_n:
        n = int(m_last_n.group(1))
        if 1 <= n <= latest_cap:
            return make_latest_filter(n, max_limit=latest_cap, max_pages_cap=pages_cap)
        return None

    # 3. Today / Yesterday keywords
    if low in ("today", "aaj", "aaj ke", "aaj ke posts"):
        return make_today_filter(ref_now=now)
    if low in ("yesterday", "kal", "kal ke", "kal ke posts"):
        yday = now.date() - timedelta(days=1)
        return make_date_range_filter(yday, yday)

    # 4. Relative time ("30m", "2h", "last 2 hours", "2 ghante", "last 3 days")
    m_rel = re.fullmatch(
        r"(?:last|pichle|past)?\s*(\d{1,3})\s*(m|min|mins|minute|minutes|h|hr|hrs|hour|hours|ghante|ghanta|d|day|days|din)(?:\s+(?:ke\s+posts|posts))?",
        low,
    )
    if m_rel:
        val = int(m_rel.group(1))
        unit = m_rel.group(2)
        if val <= 0:
            return None
        if unit.startswith("m"):
            return make_relative_filter(minutes=val, ref_now=now)
        if unit.startswith(("h", "g")):
            return make_relative_filter(hours=val, ref_now=now)
        if unit.startswith("d"):
            if val > 365:
                return None
            start_d = now.date() - timedelta(days=val - 1)
            return make_date_range_filter(start_d, now.date())

    # 5. Range inputs (Time range OR Date range)
    sides = _split_range_sides(cleaned)
    if sides:
        left, right = sides

        # Time keywords/colons/am/pm present -> try time range first
        has_time_hint = bool(
            re.search(
                r"(?::|(?:\d\s*|\b)(?:am|pm)\b|\b(?:baje|subah|morning|dopahar|afternoon|shaam|sham|evening|raat|night)\b)",
                cleaned,
                re.I,
            )
        )
        if has_time_hint or expected_kind in ("time_range", "today"):
            dt_start = _parse_time_piece(left, now.date(), now.year)
            dt_end = _parse_time_piece(right, (dt_start.date() if dt_start else now.date()), now.year)
            if dt_start and dt_end:
                # Overnight shortcut e.g. "10pm - 2am" when neither side gave explicit date
                if dt_end <= dt_start and not _DATE_TOKEN_RE.search(left) and not _DATE_TOKEN_RE.search(right):
                    if dt_start > now:
                        dt_start = dt_start - timedelta(days=1)
                    else:
                        dt_end = dt_end + timedelta(days=1)
                return make_time_range_filter(dt_start, dt_end)

        # Otherwise try date range
        d_left = _parse_single_date(left, now.year, ref_date=now.date())
        d_right = _parse_single_date(right, now.year, ref_date=now.date())
        if d_left and d_right:
            return make_date_range_filter(d_left, d_right)

    # 6. Single date (e.g. "5 dec 2026" or "2026-12-05")
    if expected_kind in (None, "date_range"):
        d_single = _parse_single_date(cleaned, now.year, ref_date=now.date())
        if d_single:
            return make_date_range_filter(d_single, d_single)

    return None
