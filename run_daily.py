#!/usr/bin/env python3
"""
Non-interactive daily runner for the weather pipeline (weather_pipeline.py).

Loops over CITIES below, calling weather_info(province, city,
save_to_db=True) for each so today's current weather is upserted into that
city's PostgreSQL table. A failure on one city is logged and skipped rather
than aborting the rest.

Intended to be triggered by cron (see cron/weather_daily.cron) rather than
run interactively - use weather_app.py for that.

Usage:
    python run_daily.py
"""

from __future__ import annotations

import sys
from datetime import datetime, timezone

from weather_pipeline import weather_info

CITIES: list[tuple[str, str]] = [
    ("Ontario", "Toronto"),
    ("Ontario", "Waterloo"),
    ("Nova Scotia", "Halifax"),
    ("British Columbia", "Greater Vancouver"),
    ("Quebec", "Montréal"),
]


def _log(message: str, *, err: bool = False) -> None:
    timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"[{timestamp}] {message}", file=sys.stderr if err else sys.stdout)


def main() -> int:
    failures = []
    for province, city in CITIES:
        try:
            current = weather_info(province, city, save_to_db=True)
            _log(f"OK: {city}, {province} ({len(current)} postal codes)")
        except Exception as e:
            failures.append((province, city))
            _log(f"FAILED: {city}, {province}: {e}", err=True)

    if failures:
        _log(f"{len(failures)}/{len(CITIES)} cities failed: {failures}", err=True)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
