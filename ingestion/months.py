"""Small helpers for YYYY-MM month strings."""

from __future__ import annotations

import re
from datetime import date

_MONTH_RE = re.compile(r"^(\d{4})-(0[1-9]|1[0-2])$")


def parse_month(value: str) -> date:
    """Return the first day of a YYYY-MM month, or raise ValueError."""
    match = _MONTH_RE.match(value.strip())
    if not match:
        raise ValueError(f"Invalid month {value!r}; expected YYYY-MM")
    return date(int(match.group(1)), int(match.group(2)), 1)


def next_month(first_day: date) -> date:
    if first_day.month == 12:
        return date(first_day.year + 1, 1, 1)
    return date(first_day.year, first_day.month + 1, 1)


def month_range(start: str, end: str) -> list[str]:
    """Inclusive list of YYYY-MM strings between start and end."""
    current, last = parse_month(start), parse_month(end)
    if current > last:
        raise ValueError(f"start month {start} is after end month {end}")
    months = []
    while current <= last:
        months.append(f"{current:%Y-%m}")
        current = next_month(current)
    return months
