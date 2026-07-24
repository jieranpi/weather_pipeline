#!/usr/bin/env python3
"""
Interactive CLI for the Canadian current-weather pipeline (weather_pipeline.py).

Prompts for a province and a city, fetches today's live current weather for
that city from OpenWeatherMap (one row per sampled postal code), prints a
summary, and saves the full result to data/uploads/<province>_<city>.csv.

Usage:
    python weather_app.py
"""

from __future__ import annotations

import sys

from weather_pipeline import (
    PROVINCE_ABBR_TO_NAME,
    _resolve_province_abbr,
    city_table_name,
    save_to_postgres,
    weather_info,
)


def prompt_province() -> str:
    while True:
        raw = input("Which province do you live in? (name or abbreviation, e.g. Ontario or ON): ").strip()
        try:
            return _resolve_province_abbr(raw)
        except ValueError as e:
            print(f"  {e}\n")


def prompt_city(province_abbr: str) -> str:
    while True:
        raw = input("Which city would you like the weather for? ").strip()
        if raw:
            return raw
        print("  Please enter a city name.\n")


def main() -> int:
    print("Canadian Current Weather\n")

    province_abbr = prompt_province()
    province_name = PROVINCE_ABBR_TO_NAME[province_abbr]
    city_name = prompt_city(province_abbr)

    print(f"\nFetching current weather for {city_name}, {province_name}...\n")
    try:
        current = weather_info(province_name, city_name)
    except ValueError as e:
        print(f"Error: {e}")
        return 1
    except RuntimeError as e:
        print(f"Error fetching weather: {e}")
        return 1

    summary_cols = [
        "postal_code", "temp_avg_c", "feels_like_avg_c", "humidity_avg_pct",
        "wind_speed_avg_ms", "weather_main", "weather_description",
    ]
    print(current[summary_cols].to_string(index=False))

    city_avg = current["temp_avg_c"].mean()
    print(f"\n{city_name}, {province_name}: avg {city_avg:.1f}C across {len(current)} postal codes sampled")

    slug = f"{province_name}_{city_name}".replace(" ", "-")
    print(f"Saved to data/uploads/{slug}.csv")

    table_name = city_table_name(province_name, city_name)
    try:
        save_to_postgres(current, table_name=table_name)
        print(f"Uploaded to PostgreSQL ({table_name})")
    except Exception as e:
        print(f"Warning: could not upload to PostgreSQL: {e}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
