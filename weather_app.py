#!/usr/bin/env python3
"""
Interactive CLI for the Canadian current-weather pipeline (weather_pipeline.py).

Prompts for a province, a city, and how many postal codes to sample (the
valid range is shown once the city is known), fetches today's live current
weather for that city from OpenWeatherMap (one row per sampled postal
code), prints a summary, and saves the full result to
data/uploads/<province>_<city>.csv.

Usage:
    python weather_app.py
"""

from __future__ import annotations

import sys

from weather_pipeline import (
    PROVINCE_ABBR_TO_NAME,
    _resolve_province_abbr,
    city_table_name,
    count_postal_codes_for_city,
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


def prompt_postal_code_count(max_available: int) -> int:
    """Ask how many postal codes to sample, showing the valid range (1 to
    however many that city actually has). A number larger than the range -
    however large - is simply capped to max_available rather than rejected,
    since that's still a well-defined request ("give me all of them")."""
    while True:
        raw = input(
            f"How many postal codes would you like to sample? (1-{max_available}): "
        ).strip()
        try:
            n = int(raw)
        except ValueError:
            print("  Please enter a whole number.\n")
            continue
        if n < 1:
            print("  Please enter a number of at least 1.\n")
            continue
        if n > max_available:
            print(
                f"  Only {max_available} postal codes are available for this city "
                f"- using all {max_available}.\n"
            )
            return max_available
        return n


def main() -> int:
    print("Canadian Current Weather\n")

    province_abbr = prompt_province()
    province_name = PROVINCE_ABBR_TO_NAME[province_abbr]
    city_name = prompt_city(province_abbr)

    try:
        max_available = count_postal_codes_for_city(province_name, city_name)
    except ValueError as e:
        print(f"Error: {e}")
        return 1
    if max_available == 0:
        print(
            f"Error: no postal codes found for city={city_name!r}, "
            f"province={province_name!r}. See data/available_locations.md for "
            "the full list of valid provinces and cities."
        )
        return 1

    n_postal_codes = prompt_postal_code_count(max_available)

    print(f"\nFetching current weather for {city_name}, {province_name}...\n")
    try:
        current = weather_info(province_name, city_name, n_postal_codes=n_postal_codes)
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
