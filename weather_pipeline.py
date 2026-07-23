"""
Canadian weather data pipeline built on the OpenWeatherMap free API tier.

Stage 1 - Reference data: 10 Canadian cities, each represented by 3 real
6-letter postal codes spread across different neighborhoods (not just one
downtown point), geocoded to lat/lon via OWM's Geocoding API.

Stage 2 - Weather retrieval, for whichever city weather_info() is called
with, fetched separately for each of that city's 3 sampled postal codes:
  - Current weather                (/data/2.5/weather              - free)
  - 5 day / 3 hour forecast        (/data/2.5/forecast             - free)
  - Historical daily weather       (/data/3.0/onecall/timemachine  - requires
    the separate "One Call by Call" subscription on your OWM account, but is
    free for the first 1,000 calls/day). Each call returns a single hourly
    snapshot (taken at 12:00 UTC) for one past day, so up to `historical_days`
    calls are made per postal code the first time a city is requested; results
    are cached to a local archive file so later runs only fetch newly-elapsed
    days.

Stage 3 - Cleaning: every source is normalized into one shared daily-level
schema, then the 3 postal-code points for the city are aggregated (mean for
numeric fields, mode for weather condition) into one row per date per
source, so the result represents the whole city rather than a single point,
and is ready to feed into a model without per-source special-casing.

Usage:
    from weather_pipeline import weather_info
    uploads = weather_info("Ontario", "Toronto")
"""

from __future__ import annotations

import os
import statistics
from collections import Counter
from datetime import datetime, timedelta, timezone
from datetime import time as dt_time
from pathlib import Path

import pandas as pd
import requests

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

# ---------------------------------------------------------------------------
# Stage 1: reference data
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
DATA_DIR.mkdir(exist_ok=True)

POSTAL_CODE_REFERENCE_PATH = DATA_DIR / "postal_code_reference.csv"
HISTORICAL_ARCHIVE_PATH = DATA_DIR / "historical_weather_archive.csv"
UPLOADS_DIR = DATA_DIR / "uploads"
UPLOADS_DIR.mkdir(exist_ok=True)

CURRENT_WEATHER_URL = "https://api.openweathermap.org/data/2.5/weather"
FORECAST_URL = "https://api.openweathermap.org/data/2.5/forecast"
HISTORICAL_URL = "https://api.openweathermap.org/data/3.0/onecall/timemachine"
GEOCODE_ZIP_URL = "https://api.openweathermap.org/geo/1.0/zip"

REQUEST_TIMEOUT_SECONDS = 15

# 10 Canadian cities across 8 provinces, each sampled with 3 real postal
# codes spread across different neighborhoods, so a city's weather is an
# aggregate over multiple points rather than a single downtown reading.
CANADIAN_LOCATIONS = [
    {"province": "Ontario", "city": "Toronto", "postal_code": "M5H2N2"},   # downtown/financial district
    {"province": "Ontario", "city": "Toronto", "postal_code": "M4C1A1"},   # east side (Danforth)
    {"province": "Ontario", "city": "Toronto", "postal_code": "M6H1A1"},   # west end (Dufferin)
    {"province": "Ontario", "city": "Ottawa", "postal_code": "K1A0B1"},    # downtown/government core
    {"province": "Ontario", "city": "Ottawa", "postal_code": "K2B1A1"},    # west end (Bells Corners)
    {"province": "Ontario", "city": "Ottawa", "postal_code": "K1S1A1"},    # south-central (Glebe)
    {"province": "Quebec", "city": "Montreal", "postal_code": "H2Y1C6"},   # Old Montreal
    {"province": "Quebec", "city": "Montreal", "postal_code": "H1X1A1"},   # east (Rosemont)
    {"province": "Quebec", "city": "Montreal", "postal_code": "H3H1A1"},   # west (Westmount area)
    {"province": "British Columbia", "city": "Vancouver", "postal_code": "V6B1A1"},  # downtown
    {"province": "British Columbia", "city": "Vancouver", "postal_code": "V5K1A1"},  # east van
    {"province": "British Columbia", "city": "Vancouver", "postal_code": "V6R1A1"},  # west (Point Grey)
    {"province": "Alberta", "city": "Calgary", "postal_code": "T2P1J9"},   # downtown
    {"province": "Alberta", "city": "Calgary", "postal_code": "T2E1A1"},   # NE (Bridgeland)
    {"province": "Alberta", "city": "Calgary", "postal_code": "T3B1A1"},   # NW (Montgomery)
    {"province": "Alberta", "city": "Edmonton", "postal_code": "T5J2Z1"},  # downtown
    {"province": "Alberta", "city": "Edmonton", "postal_code": "T6E1A1"},  # south side
    {"province": "Alberta", "city": "Edmonton", "postal_code": "T5T1A1"},  # west end
    {"province": "Manitoba", "city": "Winnipeg", "postal_code": "R3C4T3"}, # downtown
    {"province": "Manitoba", "city": "Winnipeg", "postal_code": "R2C1A1"}, # east (Transcona)
    {"province": "Manitoba", "city": "Winnipeg", "postal_code": "R3T1A1"}, # south (Fort Garry)
    {"province": "Saskatchewan", "city": "Saskatoon", "postal_code": "S7K3J5"},  # downtown
    {"province": "Saskatchewan", "city": "Saskatoon", "postal_code": "S7H1A1"},  # south
    {"province": "Saskatchewan", "city": "Saskatoon", "postal_code": "S7L1A1"},  # north
    {"province": "Nova Scotia", "city": "Halifax", "postal_code": "B3J3K5"},  # downtown
    {"province": "Nova Scotia", "city": "Halifax", "postal_code": "B3H1A1"},  # south end
    {"province": "Nova Scotia", "city": "Halifax", "postal_code": "B3M1A1"},  # west (Clayton Park)
    {"province": "New Brunswick", "city": "Moncton", "postal_code": "E1C5E1"},  # central
    {"province": "New Brunswick", "city": "Moncton", "postal_code": "E1E1A1"},  # Moncton
    {"province": "New Brunswick", "city": "Moncton", "postal_code": "E1H1A1"},  # Moncton Parish
]

# Detail-level schema: one row per postal code per date per source. Fields
# that don't apply to a given source (e.g. precipitation probability for a
# real observation) are left as NaN rather than dropped, so the schema is
# stable for downstream use.
DETAIL_COLUMNS = [
    "postal_code", "province", "city", "lat", "lon",
    "date", "source",
    "temp_avg_c", "temp_min_c", "temp_max_c", "feels_like_avg_c",
    "humidity_avg_pct", "pressure_avg_hpa",
    "wind_speed_avg_ms", "wind_deg_avg", "wind_gust_max_ms",
    "clouds_avg_pct", "visibility_avg_m",
    "precipitation_prob_avg", "rain_mm", "snow_mm",
    "weather_main", "weather_description", "weather_id",
    "sunrise", "sunset",
    "retrieved_at",
]

# City-level schema: DETAIL_COLUMNS aggregated across a city's sampled
# postal codes into one row per date per source. `postal_code`/lat/lon are
# replaced by the set of codes sampled and their mean coordinates.
CITY_COLUMNS = [
    "province", "city", "postal_codes_sampled", "n_postal_codes_sampled",
    "lat", "lon",
    "date", "source",
    "temp_avg_c", "temp_min_c", "temp_max_c", "feels_like_avg_c",
    "humidity_avg_pct", "pressure_avg_hpa",
    "wind_speed_avg_ms", "wind_deg_avg", "wind_gust_max_ms",
    "clouds_avg_pct", "visibility_avg_m",
    "precipitation_prob_avg", "rain_mm", "snow_mm",
    "weather_main", "weather_description", "weather_id",
    "sunrise", "sunset",
    "retrieved_at",
]


def _get_api_key(api_key: str | None) -> str:
    key = api_key or os.environ.get("OWM_API_KEY")
    if not key:
        raise ValueError(
            "No OpenWeatherMap API key found. Pass api_key=..., or set "
            "OWM_API_KEY in the environment / a .env file."
        )
    return key


def _get(url: str, params: dict) -> dict:
    response = requests.get(url, params=params, timeout=REQUEST_TIMEOUT_SECONDS)
    payload = response.json()
    if response.status_code != 200:
        message = payload.get("message", response.text)
        raise RuntimeError(f"OpenWeatherMap request to {url} failed ({response.status_code}): {message}")
    return payload


def geocode_postal_code(postal_code: str, api_key: str) -> tuple[float, float]:
    """Resolve a Canadian postal code to (lat, lon) via OWM's zip geocoder.

    OWM's zip endpoint expects the postal code WITHOUT the internal space
    (e.g. "M5H2N2", not "M5H 2N2").
    """
    payload = _get(GEOCODE_ZIP_URL, {"zip": f"{postal_code},CA", "appid": api_key})
    return payload["lat"], payload["lon"]


def build_postal_code_reference(api_key: str | None = None, refresh: bool = False) -> pd.DataFrame:
    """Stage 1 output: the 30 Canadian postal codes (3 per city x 10 cities)
    with geocoded lat/lon.

    Cached to disk since lat/lon for a postal code never changes; pass
    refresh=True to re-geocode against the live API.
    """
    if POSTAL_CODE_REFERENCE_PATH.exists() and not refresh:
        return pd.read_csv(POSTAL_CODE_REFERENCE_PATH)

    key = _get_api_key(api_key)
    rows = []
    for location in CANADIAN_LOCATIONS:
        lat, lon = geocode_postal_code(location["postal_code"], key)
        rows.append({**location, "lat": lat, "lon": lon})

    reference = pd.DataFrame(rows)
    reference.to_csv(POSTAL_CODE_REFERENCE_PATH, index=False)
    return reference


# ---------------------------------------------------------------------------
# Stage 2: weather retrieval
# ---------------------------------------------------------------------------

def _fetch_current_weather(lat: float, lon: float, api_key: str) -> dict:
    return _get(CURRENT_WEATHER_URL, {"lat": lat, "lon": lon, "appid": api_key, "units": "metric"})


def _fetch_forecast(lat: float, lon: float, api_key: str) -> dict:
    return _get(FORECAST_URL, {"lat": lat, "lon": lon, "appid": api_key, "units": "metric"})


def _fetch_historical_day(lat: float, lon: float, target_date, api_key: str) -> dict:
    """Fetch one hourly snapshot (12:00 UTC) for a past date via OWM's One
    Call 3.0 timemachine endpoint."""
    target_dt = datetime.combine(target_date, dt_time(12, 0), tzinfo=timezone.utc)
    try:
        return _get(HISTORICAL_URL, {
            "lat": lat, "lon": lon, "dt": int(target_dt.timestamp()),
            "appid": api_key, "units": "metric",
        })
    except RuntimeError as e:
        if "401" in str(e):
            raise RuntimeError(
                f"{e}\nHistorical weather (One Call 3.0 timemachine) requires the "
                "separate 'One Call by Call' subscription on your OpenWeatherMap "
                "account (openweathermap.org/price) - it's free for the first "
                "1,000 calls/day but must be explicitly activated."
            ) from e
        raise


def _mode(values: list) -> object | None:
    values = [v for v in values if v is not None]
    if not values:
        return None
    return Counter(values).most_common(1)[0][0]


def _mean(values: list) -> float | None:
    values = [v for v in values if v is not None]
    return statistics.fmean(values) if values else None


# ---------------------------------------------------------------------------
# Stage 3: cleaning into the shared schema
# ---------------------------------------------------------------------------

def _clean_current(raw: dict, location: dict) -> dict:
    main = raw.get("main", {})
    wind = raw.get("wind", {})
    clouds = raw.get("clouds", {})
    weather = (raw.get("weather") or [{}])[0]
    sys_ = raw.get("sys", {})
    rain = raw.get("rain", {})
    snow = raw.get("snow", {})
    obs_time = datetime.fromtimestamp(raw["dt"], tz=timezone.utc)

    return {
        "postal_code": location["postal_code"],
        "province": location["province"],
        "city": location["city"],
        "lat": location["lat"],
        "lon": location["lon"],
        "date": obs_time.date().isoformat(),
        "source": "current",
        "temp_avg_c": main.get("temp"),
        "temp_min_c": main.get("temp_min"),
        "temp_max_c": main.get("temp_max"),
        "feels_like_avg_c": main.get("feels_like"),
        "humidity_avg_pct": main.get("humidity"),
        "pressure_avg_hpa": main.get("pressure"),
        "wind_speed_avg_ms": wind.get("speed"),
        "wind_deg_avg": wind.get("deg"),
        "wind_gust_max_ms": wind.get("gust"),
        "clouds_avg_pct": clouds.get("all"),
        "visibility_avg_m": raw.get("visibility"),
        "precipitation_prob_avg": None,  # not reported for real observations
        "rain_mm": rain.get("1h", rain.get("3h")),
        "snow_mm": snow.get("1h", snow.get("3h")),
        "weather_main": weather.get("main"),
        "weather_description": weather.get("description"),
        "weather_id": weather.get("id"),
        "sunrise": (
            datetime.fromtimestamp(sys_["sunrise"], tz=timezone.utc).isoformat()
            if sys_.get("sunrise") else None
        ),
        "sunset": (
            datetime.fromtimestamp(sys_["sunset"], tz=timezone.utc).isoformat()
            if sys_.get("sunset") else None
        ),
        "retrieved_at": datetime.now(tz=timezone.utc).isoformat(),
    }


def _clean_historical(raw: dict, location: dict, target_date) -> dict:
    """Normalize one timemachine response (a single hourly snapshot) into the
    shared detail schema. There's no true daily min/max here since it's one
    reading, so temp_min_c/temp_max_c are set equal to temp_avg_c."""
    entry = (raw.get("data") or [{}])[0]
    weather = (entry.get("weather") or [{}])[0]
    rain = entry.get("rain", {})
    snow = entry.get("snow", {})
    temp = entry.get("temp")

    return {
        "postal_code": location["postal_code"],
        "province": location["province"],
        "city": location["city"],
        "lat": location["lat"],
        "lon": location["lon"],
        "date": target_date.isoformat(),
        "source": "historical",
        "temp_avg_c": temp,
        "temp_min_c": temp,
        "temp_max_c": temp,
        "feels_like_avg_c": entry.get("feels_like"),
        "humidity_avg_pct": entry.get("humidity"),
        "pressure_avg_hpa": entry.get("pressure"),
        "wind_speed_avg_ms": entry.get("wind_speed"),
        "wind_deg_avg": entry.get("wind_deg"),
        "wind_gust_max_ms": entry.get("wind_gust"),
        "clouds_avg_pct": entry.get("clouds"),
        "visibility_avg_m": entry.get("visibility"),
        "precipitation_prob_avg": None,  # not reported for real observations
        "rain_mm": rain.get("1h"),
        "snow_mm": snow.get("1h"),
        "weather_main": weather.get("main"),
        "weather_description": weather.get("description"),
        "weather_id": weather.get("id"),
        "sunrise": (
            datetime.fromtimestamp(entry["sunrise"], tz=timezone.utc).isoformat()
            if entry.get("sunrise") else None
        ),
        "sunset": (
            datetime.fromtimestamp(entry["sunset"], tz=timezone.utc).isoformat()
            if entry.get("sunset") else None
        ),
        "retrieved_at": datetime.now(tz=timezone.utc).isoformat(),
    }


def _clean_forecast(raw: dict, location: dict) -> pd.DataFrame:
    """Aggregate OWM's 3-hour forecast blocks (~40 over 5 days) into one row
    per calendar date."""
    by_date: dict[str, list[dict]] = {}
    for entry in raw.get("list", []):
        entry_time = datetime.fromtimestamp(entry["dt"], tz=timezone.utc)
        by_date.setdefault(entry_time.date().isoformat(), []).append(entry)

    retrieved_at = datetime.now(tz=timezone.utc).isoformat()
    rows = []
    for date, entries in sorted(by_date.items()):
        temps = [e["main"]["temp"] for e in entries]
        feels = [e["main"].get("feels_like") for e in entries]
        humidity = [e["main"].get("humidity") for e in entries]
        pressure = [e["main"].get("pressure") for e in entries]
        wind_speed = [e.get("wind", {}).get("speed") for e in entries]
        wind_deg = [e.get("wind", {}).get("deg") for e in entries]
        wind_gust = [e.get("wind", {}).get("gust") for e in entries]
        clouds = [e.get("clouds", {}).get("all") for e in entries]
        visibility = [e.get("visibility") for e in entries]
        pop = [e.get("pop") for e in entries]
        rain = [e.get("rain", {}).get("3h") for e in entries]
        snow = [e.get("snow", {}).get("3h") for e in entries]
        weather_mains = [(e.get("weather") or [{}])[0].get("main") for e in entries]
        weather_descs = [(e.get("weather") or [{}])[0].get("description") for e in entries]
        weather_ids = [(e.get("weather") or [{}])[0].get("id") for e in entries]

        rows.append({
            "postal_code": location["postal_code"],
            "province": location["province"],
            "city": location["city"],
            "lat": location["lat"],
            "lon": location["lon"],
            "date": date,
            "source": "forecast",
            "temp_avg_c": _mean(temps),
            "temp_min_c": min(temps) if temps else None,
            "temp_max_c": max(temps) if temps else None,
            "feels_like_avg_c": _mean(feels),
            "humidity_avg_pct": _mean(humidity),
            "pressure_avg_hpa": _mean(pressure),
            "wind_speed_avg_ms": _mean(wind_speed),
            "wind_deg_avg": _mean(wind_deg),
            "wind_gust_max_ms": max([g for g in wind_gust if g is not None], default=None),
            "clouds_avg_pct": _mean(clouds),
            "visibility_avg_m": _mean(visibility),
            "precipitation_prob_avg": _mean(pop),
            "rain_mm": sum(r for r in rain if r is not None) or None,
            "snow_mm": sum(s for s in snow if s is not None) or None,
            "weather_main": _mode(weather_mains),
            "weather_description": _mode(weather_descs),
            "weather_id": _mode(weather_ids),
            "sunrise": None,  # not provided per-block by the forecast endpoint
            "sunset": None,
            "retrieved_at": retrieved_at,
        })

    return pd.DataFrame(rows, columns=DETAIL_COLUMNS)


# ---------------------------------------------------------------------------
# Historical archive: a local cache in front of the timemachine endpoint
# ---------------------------------------------------------------------------

def _load_or_fetch_historical(
    location: dict, days: int, api_key: str, archive_path: Path = HISTORICAL_ARCHIVE_PATH
) -> pd.DataFrame:
    """Return real historical weather for this postal code for the last
    `days` days (strictly before today), fetching from OWM's timemachine
    endpoint only for dates not already cached on disk. Since past days'
    weather never changes, this means a city's first request pays for up to
    `days` calls per postal code, and every later request only pays for the
    single newly-elapsed day."""
    today = datetime.now(tz=timezone.utc).date()
    needed_dates = [today - timedelta(days=offset) for offset in range(1, days + 1)]

    if archive_path.exists():
        archive = pd.read_csv(archive_path)
    else:
        archive = pd.DataFrame(columns=DETAIL_COLUMNS)

    cached_dates = set(
        archive.loc[archive["postal_code"] == location["postal_code"], "date"]
    )

    new_rows = []
    for target_date in needed_dates:
        if target_date.isoformat() in cached_dates:
            continue
        raw = _fetch_historical_day(location["lat"], location["lon"], target_date, api_key)
        new_rows.append(_clean_historical(raw, location, target_date))

    if new_rows:
        new_df = pd.DataFrame(new_rows, columns=DETAIL_COLUMNS)
        new_df[DETAIL_NUMERIC_COLS] = new_df[DETAIL_NUMERIC_COLS].apply(pd.to_numeric, errors="coerce")
        archive = pd.concat([archive, new_df], ignore_index=True)
        archive = archive.sort_values(["postal_code", "date"]).reset_index(drop=True)
        archive.to_csv(archive_path, index=False)

    needed_iso = {d.isoformat() for d in needed_dates}
    window = archive[
        (archive["postal_code"] == location["postal_code"])
        & (archive["date"].isin(needed_iso))
        & (archive["source"] == "historical")
    ]
    return window[DETAIL_COLUMNS]


DETAIL_NUMERIC_COLS = [
    "lat", "lon", "temp_avg_c", "temp_min_c", "temp_max_c", "feels_like_avg_c",
    "humidity_avg_pct", "pressure_avg_hpa", "wind_speed_avg_ms", "wind_deg_avg",
    "wind_gust_max_ms", "clouds_avg_pct", "visibility_avg_m",
    "precipitation_prob_avg", "rain_mm", "snow_mm", "weather_id",
]


def _mode_series(s: pd.Series):
    s = s.dropna()
    return s.mode().iloc[0] if not s.empty else None


def _first_valid(s: pd.Series):
    s = s.dropna()
    return s.iloc[0] if not s.empty else None


def _aggregate_to_city(detail: pd.DataFrame) -> pd.DataFrame:
    """Collapse detail rows (one per postal code per date per source) into
    one row per date per source for the city: numeric fields are averaged
    across the sampled postal codes, weather condition is the mode, and the
    contributing postal codes are recorded rather than dropped."""
    if detail.empty:
        return pd.DataFrame(columns=CITY_COLUMNS)

    grouped = detail.groupby(["province", "city", "date", "source"], dropna=False)
    city = grouped.agg(
        lat=("lat", "mean"),
        lon=("lon", "mean"),
        temp_avg_c=("temp_avg_c", "mean"),
        temp_min_c=("temp_min_c", "mean"),
        temp_max_c=("temp_max_c", "mean"),
        feels_like_avg_c=("feels_like_avg_c", "mean"),
        humidity_avg_pct=("humidity_avg_pct", "mean"),
        pressure_avg_hpa=("pressure_avg_hpa", "mean"),
        wind_speed_avg_ms=("wind_speed_avg_ms", "mean"),
        wind_deg_avg=("wind_deg_avg", "mean"),
        wind_gust_max_ms=("wind_gust_max_ms", "mean"),
        clouds_avg_pct=("clouds_avg_pct", "mean"),
        visibility_avg_m=("visibility_avg_m", "mean"),
        precipitation_prob_avg=("precipitation_prob_avg", "mean"),
        rain_mm=("rain_mm", "mean"),
        snow_mm=("snow_mm", "mean"),
        weather_main=("weather_main", _mode_series),
        weather_description=("weather_description", _mode_series),
        weather_id=("weather_id", _mode_series),
        sunrise=("sunrise", _first_valid),
        sunset=("sunset", _first_valid),
        retrieved_at=("retrieved_at", "max"),
        postal_codes_sampled=("postal_code", lambda s: ",".join(sorted(s.unique()))),
        n_postal_codes_sampled=("postal_code", "nunique"),
    ).reset_index()

    return city[CITY_COLUMNS]


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------

def weather_info(
    province_name: str,
    city_name: str,
    api_key: str | None = None,
    historical_days: int = 30,
    save_csv: bool = True,
) -> pd.DataFrame:
    """Run the full pipeline for one Canadian city and return `uploads`: a
    single, model-ready daily weather dataframe representing the whole city
    (aggregated over the city's sampled postal codes), combining:
      - up to `historical_days` days of real history via OWM's timemachine
        endpoint, cached locally after first fetch (source="historical")
      - today's live observation (source="current")
      - the next 5 days of forecast (source="forecast")

    Each city is sampled at multiple postal codes spread across different
    neighborhoods (see CANADIAN_LOCATIONS); the returned rows are the
    average across those points, with `postal_codes_sampled` /
    `n_postal_codes_sampled` recording provenance.

    Parameters
    ----------
    province_name, city_name : must match one of the cities in
        CANADIAN_LOCATIONS (case-insensitive).
    api_key : OpenWeatherMap API key. Falls back to the OWM_API_KEY
        environment variable (loaded from .env if python-dotenv is installed).
    historical_days : size of the rolling historical window to pull from the
        local archive (default 30).
    save_csv : also persist the result to data/uploads/<province>_<city>.csv.
    """
    key = _get_api_key(api_key)

    reference = build_postal_code_reference(api_key=key)
    matches = reference[
        (reference["province"].str.casefold() == province_name.casefold())
        & (reference["city"].str.casefold() == city_name.casefold())
    ]
    if matches.empty:
        available = ", ".join(
            f"{c}, {p}" for p, c in reference[["province", "city"]].drop_duplicates().itertuples(index=False)
        )
        raise ValueError(
            f"No reference location for province={province_name!r}, city={city_name!r}. "
            f"Available: {available}"
        )

    detail_frames = []
    for location in matches.to_dict("records"):
        current_raw = _fetch_current_weather(location["lat"], location["lon"], key)
        current_row = _clean_current(current_raw, location)

        forecast_raw = _fetch_forecast(location["lat"], location["lon"], key)
        forecast_df = _clean_forecast(forecast_raw, location)
        # Drop the forecast's partial entry for today; the real observation
        # (current_row) already covers it.
        forecast_df = forecast_df[forecast_df["date"] != current_row["date"]]

        historical_df = _load_or_fetch_historical(location, historical_days, key)
        current_df = pd.DataFrame([current_row], columns=DETAIL_COLUMNS)

        point_frames = [df for df in (historical_df, current_df, forecast_df) if not df.empty]
        for df in point_frames:
            df[DETAIL_NUMERIC_COLS] = df[DETAIL_NUMERIC_COLS].apply(pd.to_numeric, errors="coerce")
        detail_frames.extend(point_frames)

    detail = pd.concat(detail_frames, ignore_index=True)

    uploads = _aggregate_to_city(detail)
    uploads["date"] = pd.to_datetime(uploads["date"])
    uploads["source"] = pd.Categorical(uploads["source"], categories=["historical", "current", "forecast"])
    uploads = uploads.sort_values("date").reset_index(drop=True)

    if save_csv:
        province, city = matches.iloc[0][["province", "city"]]
        slug = f"{province}_{city}".replace(" ", "-")
        out_path = UPLOADS_DIR / f"{slug}.csv"
        uploads.to_csv(out_path, index=False)

    return uploads


if __name__ == "__main__":
    uploads = weather_info("Ontario", "Toronto")
    print(uploads.to_string(max_cols=10))
    print(f"\nrows={len(uploads)}, sources={uploads['source'].value_counts().to_dict()}")
