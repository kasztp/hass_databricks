"""Helpers for the time-of-day sync schedule."""

from __future__ import annotations

SCHEDULE_INTERVAL = "interval"
SCHEDULE_DAILY = "daily"
SCHEDULE_WEEKLY = "weekly"
SCHEDULE_MODES = [SCHEDULE_INTERVAL, SCHEDULE_DAILY, SCHEDULE_WEEKLY]

# Index == datetime.weekday()
WEEKDAYS = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"]


def parse_times(text: str) -> list[tuple[int, int]]:
    """Parse "03:00, 15:30" into sorted unique (hour, minute) pairs.

    Raises ValueError on an empty list or a malformed/out-of-range entry.
    """
    times = set()
    for part in text.split(","):
        part = part.strip()
        if not part:
            continue
        hour, sep, minute = part.partition(":")
        if not sep or not hour.isdigit() or not minute.isdigit():
            raise ValueError(f"Invalid time: {part!r}")
        h, m = int(hour), int(minute)
        if not (0 <= h <= 23 and 0 <= m <= 59):
            raise ValueError(f"Invalid time: {part!r}")
        times.add((h, m))
    if not times:
        raise ValueError("At least one time is required")
    return sorted(times)
