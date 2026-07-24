"""
Canadian weather data pipeline built on Open-Meteo (https://open-meteo.com/),
a free weather API that requires no signup or API key.

Stage 1 - Reference data: postal codes are looked up directly from the
bundled CanadianPostalCodes202403.csv (every Canadian postal code, with
city, province, and lat/lon), rather than a hand-curated list or a
geocoding API call. For each requested city, up to POSTAL_CODES_PER_CITY
(15) postal codes are sampled, spread evenly across the city's full postal
code list so the sample spans the city geographically rather than
clustering in one neighborhood.

Stage 2 - Weather retrieval, for whichever city weather_info() is called
with, fetched separately for each of that city's 15 sampled postal codes:
  - Current + forecast  (api.open-meteo.com/v1/forecast)      - today's live
    conditions plus a multi-day daily forecast, in a single call.
  - Historical daily weather (archive-api.open-meteo.com/v1/archive) - real
    reanalysis-based daily weather for the requested historical window, in a
    single call covering the whole date range. Results are cached to a
    local archive file so later runs only fetch newly-elapsed days.

Stage 3 - Cleaning: every source is normalized into one shared schema, with
one row per postal code per date per source - no aggregation across postal
codes, so each row represents a single real point rather than a city-wide
average.

Stage 4 - Feature engineering (see engineer_features): adds model-ready
numeric features derived from the date/time and weather text columns -
Unix timestamps, one-hot encoded source/weather_main, and precipitation
intensity/freezing flags parsed from weather_description - each placed
right next to the raw column it came from, for easy side-by-side
inspection. The raw columns are kept, not dropped. Runs by default inside
weather_info(); pass engineer=False to skip it.

Usage:
    from weather_pipeline import weather_info
    uploads = weather_info("Ontario", "Toronto")
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests

# ---------------------------------------------------------------------------
# Stage 1: reference data
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
DATA_DIR.mkdir(exist_ok=True)

POSTAL_CODE_LOOKUP_PATH = BASE_DIR / "CanadianPostalCodes202403.csv"
AVAILABLE_LOCATIONS_DOC_PATH = DATA_DIR / "available_locations.md"
HISTORICAL_ARCHIVE_PATH = DATA_DIR / "historical_weather_archive.csv"
UPLOADS_DIR = DATA_DIR / "uploads"
UPLOADS_DIR.mkdir(exist_ok=True)

REQUEST_TIMEOUT_SECONDS = 15

# Number of postal codes sampled per city, spread evenly across that city's
# full postal code list (see select_postal_codes_for_city).
POSTAL_CODES_PER_CITY = 15

PROVINCE_ABBR_TO_NAME = {
    "AB": "Alberta",
    "BC": "British Columbia",
    "MB": "Manitoba",
    "NB": "New Brunswick",
    "NL": "Newfoundland and Labrador",
    "NS": "Nova Scotia",
    "NT": "Northwest Territories",
    "NU": "Nunavut",
    "ON": "Ontario",
    "PE": "Prince Edward Island",
    "QC": "Quebec",
    "SK": "Saskatchewan",
    "YT": "Yukon",
}
PROVINCE_NAME_TO_ABBR = {name.casefold(): abbr for abbr, name in PROVINCE_ABBR_TO_NAME.items()}


def _resolve_province_abbr(province_name: str) -> str:
    """Accept either a full province name ("Ontario") or its two-letter
    abbreviation ("ON"), case-insensitive, and return the abbreviation."""
    key = province_name.strip().casefold()
    if key.upper() in PROVINCE_ABBR_TO_NAME:
        return key.upper()
    if key in PROVINCE_NAME_TO_ABBR:
        return PROVINCE_NAME_TO_ABBR[key]
    raise ValueError(
        f"Unknown province {province_name!r}. Expected a Canadian province name "
        f"or abbreviation, one of: {', '.join(sorted(PROVINCE_ABBR_TO_NAME))}."
    )


_POSTAL_CODE_LOOKUP: pd.DataFrame | None = None


def load_postal_code_lookup() -> pd.DataFrame:
    """Load the full Canadian postal code lookup table (postal code, city,
    province, lat/lon for every Canadian postal code), cached in memory
    after the first read since the source file doesn't change at runtime."""
    global _POSTAL_CODE_LOOKUP
    if _POSTAL_CODE_LOOKUP is None:
        if not POSTAL_CODE_LOOKUP_PATH.exists():
            raise FileNotFoundError(
                f"Postal code lookup table not found at {POSTAL_CODE_LOOKUP_PATH}. "
                "Expected CanadianPostalCodes202403.csv in the project root."
            )
        lookup = pd.read_csv(
            POSTAL_CODE_LOOKUP_PATH,
            dtype={"POSTAL_CODE": str, "CITY": str, "PROVINCE_ABBR": str},
        )
        lookup["LATITUDE"] = pd.to_numeric(lookup["LATITUDE"], errors="coerce")
        lookup["LONGITUDE"] = pd.to_numeric(lookup["LONGITUDE"], errors="coerce")
        lookup = lookup.dropna(subset=["LATITUDE", "LONGITUDE"])
        _POSTAL_CODE_LOOKUP = lookup
    return _POSTAL_CODE_LOOKUP


def select_postal_codes_for_city(
    province_name: str, city_name: str, n: int = POSTAL_CODES_PER_CITY
) -> list[dict]:
    """Return up to `n` postal codes (postal_code/province/city/lat/lon) for
    a city, sampled evenly across its full postal code list (sorted by
    postal code) so the sample spans the city geographically rather than
    clustering in one area."""
    abbr = _resolve_province_abbr(province_name)
    lookup = load_postal_code_lookup()

    matches = lookup[
        (lookup["PROVINCE_ABBR"] == abbr)
        & (lookup["CITY"].str.casefold() == city_name.strip().casefold())
    ].sort_values("POSTAL_CODE").reset_index(drop=True)

    if matches.empty:
        raise ValueError(
            f"No postal codes found for city={city_name!r}, province={province_name!r}. "
            f"See {AVAILABLE_LOCATIONS_DOC_PATH.relative_to(BASE_DIR)} for the full list "
            "of valid provinces and cities."
        )

    if len(matches) > n:
        positions = sorted({round(i * (len(matches) - 1) / (n - 1)) for i in range(n)})
        remaining = [i for i in range(len(matches)) if i not in positions]
        while len(positions) < n and remaining:
            positions.append(remaining.pop(0))
            positions.sort()
        matches = matches.iloc[positions]

    province_full = PROVINCE_ABBR_TO_NAME[abbr]
    return [
        {
            "postal_code": row.POSTAL_CODE,
            "province": province_full,
            "city": row.CITY,
            "lat": row.LATITUDE,
            "lon": row.LONGITUDE,
        }
        for row in matches.itertuples(index=False)
    ]


def write_available_locations_doc(path: Path = AVAILABLE_LOCATIONS_DOC_PATH) -> Path:
    """Regenerate the markdown doc listing every province and every city
    available in the postal code lookup table. Run this again if
    CanadianPostalCodes202403.csv is ever refreshed."""
    lookup = load_postal_code_lookup()
    lines = ["# Available provinces and cities", ""]
    for abbr in sorted(PROVINCE_ABBR_TO_NAME):
        cities = sorted(lookup.loc[lookup["PROVINCE_ABBR"] == abbr, "CITY"].unique())
        lines.append(f"## {PROVINCE_ABBR_TO_NAME[abbr]} ({abbr}) - {len(cities)} cities")
        lines.append(", ".join(cities))
        lines.append("")
    path.write_text("\n".join(lines), encoding="utf-8")
    return path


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

DETAIL_NUMERIC_COLS = [
    "lat", "lon", "temp_avg_c", "temp_min_c", "temp_max_c", "feels_like_avg_c",
    "humidity_avg_pct", "pressure_avg_hpa", "wind_speed_avg_ms", "wind_deg_avg",
    "wind_gust_max_ms", "clouds_avg_pct", "visibility_avg_m",
    "precipitation_prob_avg", "rain_mm", "snow_mm", "weather_id",
]


def _get(url: str, params: dict) -> dict:
    response = requests.get(url, params=params, timeout=REQUEST_TIMEOUT_SECONDS)
    payload = response.json()
    if response.status_code != 200:
        message = payload.get("reason", response.text)
        raise RuntimeError(f"Open-Meteo request to {url} failed ({response.status_code}): {message}")
    return payload


# ---------------------------------------------------------------------------
# Stage 2: weather retrieval
# ---------------------------------------------------------------------------

OPEN_METEO_FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
OPEN_METEO_ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"

# A single point-in-time reading, used for the "current" row.
CURRENT_VARS = [
    "temperature_2m", "relative_humidity_2m", "apparent_temperature",
    "rain", "snowfall", "weather_code", "cloud_cover", "visibility",
    "surface_pressure", "wind_speed_10m", "wind_direction_10m", "wind_gusts_10m",
]

# Daily aggregates, shared by both the forecast and archive endpoints so one
# cleaning function can handle both "forecast" and "historical" rows.
# Fields not offered for a given endpoint (e.g. precipitation probability on
# the archive endpoint) simply come back null, matching DETAIL_COLUMNS'
# "leave NaN if not applicable" convention.
DAILY_VARS = [
    "weather_code", "temperature_2m_max", "temperature_2m_min", "temperature_2m_mean",
    "apparent_temperature_mean", "sunrise", "sunset",
    "precipitation_probability_max", "rain_sum", "snowfall_sum",
    "wind_speed_10m_mean", "wind_gusts_10m_max", "wind_direction_10m_dominant",
    "relative_humidity_2m_mean", "surface_pressure_mean", "cloud_cover_mean",
]

# WMO weather codes (used by Open-Meteo) -> (weather_main, weather_description),
# grouped to loosely mirror OWM's weather_main categories.
WMO_WEATHER_CODES = {
    0: ("Clear", "clear sky"),
    1: ("Clouds", "mainly clear"),
    2: ("Clouds", "partly cloudy"),
    3: ("Clouds", "overcast"),
    45: ("Fog", "fog"),
    48: ("Fog", "depositing rime fog"),
    51: ("Drizzle", "light drizzle"),
    53: ("Drizzle", "moderate drizzle"),
    55: ("Drizzle", "dense drizzle"),
    56: ("Drizzle", "light freezing drizzle"),
    57: ("Drizzle", "dense freezing drizzle"),
    61: ("Rain", "slight rain"),
    63: ("Rain", "moderate rain"),
    65: ("Rain", "heavy rain"),
    66: ("Rain", "light freezing rain"),
    67: ("Rain", "heavy freezing rain"),
    71: ("Snow", "slight snow fall"),
    73: ("Snow", "moderate snow fall"),
    75: ("Snow", "heavy snow fall"),
    77: ("Snow", "snow grains"),
    80: ("Rain", "slight rain showers"),
    81: ("Rain", "moderate rain showers"),
    82: ("Rain", "violent rain showers"),
    85: ("Snow", "slight snow showers"),
    86: ("Snow", "heavy snow showers"),
    95: ("Thunderstorm", "thunderstorm"),
    96: ("Thunderstorm", "thunderstorm with slight hail"),
    99: ("Thunderstorm", "thunderstorm with heavy hail"),
}


# Fixed so one-hot encoding (see engineer_features) always produces the same
# columns, regardless of which weather conditions happen to appear in a
# given result set.
WEATHER_MAIN_CATEGORIES = sorted({main for main, _ in WMO_WEATHER_CODES.values()})


def _describe_weather_code(code) -> tuple[str | None, str | None]:
    if code is None or (isinstance(code, float) and pd.isna(code)):
        return None, None
    return WMO_WEATHER_CODES.get(int(code), (None, None))


def _kmh_to_ms(value):
    return value / 3.6 if value is not None else None


def _cm_to_mm(value):
    return value * 10 if value is not None else None


def _fetch_current_and_forecast(lat: float, lon: float, forecast_days: int) -> dict:
    """One call covering today's live conditions (`current`) and the next
    `forecast_days` days of daily forecast (`daily`, including today)."""
    return _get(OPEN_METEO_FORECAST_URL, {
        "latitude": lat, "longitude": lon,
        "current": ",".join(CURRENT_VARS),
        "daily": ",".join(DAILY_VARS),
        "timezone": "UTC",
        "forecast_days": forecast_days,
    })


def _fetch_historical_range(lat: float, lon: float, start: date, end: date) -> dict:
    """One call covering every day in [start, end] via Open-Meteo's
    reanalysis-based historical archive."""
    return _get(OPEN_METEO_ARCHIVE_URL, {
        "latitude": lat, "longitude": lon,
        "daily": ",".join(DAILY_VARS),
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "timezone": "UTC",
    })


# ---------------------------------------------------------------------------
# Stage 3: cleaning into the shared schema
# ---------------------------------------------------------------------------

def _clean_current(raw: dict, location: dict, today_sunrise: str | None, today_sunset: str | None) -> dict:
    current = raw.get("current") or {}
    weather_main, weather_description = _describe_weather_code(current.get("weather_code"))
    temp = current.get("temperature_2m")

    return {
        "postal_code": location["postal_code"],
        "province": location["province"],
        "city": location["city"],
        "lat": location["lat"],
        "lon": location["lon"],
        "date": (current.get("time") or "")[:10] or None,
        "source": "current",
        "temp_avg_c": temp,
        "temp_min_c": temp,
        "temp_max_c": temp,
        "feels_like_avg_c": current.get("apparent_temperature"),
        "humidity_avg_pct": current.get("relative_humidity_2m"),
        "pressure_avg_hpa": current.get("surface_pressure"),
        "wind_speed_avg_ms": _kmh_to_ms(current.get("wind_speed_10m")),
        "wind_deg_avg": current.get("wind_direction_10m"),
        "wind_gust_max_ms": _kmh_to_ms(current.get("wind_gusts_10m")),
        "clouds_avg_pct": current.get("cloud_cover"),
        "visibility_avg_m": current.get("visibility"),
        "precipitation_prob_avg": None,  # not reported for real observations
        "rain_mm": current.get("rain"),
        "snow_mm": _cm_to_mm(current.get("snowfall")),
        "weather_main": weather_main,
        "weather_description": weather_description,
        "weather_id": current.get("weather_code"),
        "sunrise": today_sunrise,
        "sunset": today_sunset,
        "retrieved_at": datetime.now(tz=timezone.utc).isoformat(),
    }


def _clean_daily(raw: dict, location: dict, source: str) -> pd.DataFrame:
    """Normalize an Open-Meteo `daily` block (shared by both the forecast
    and archive endpoints) into one DETAIL_COLUMNS row per date."""
    daily = raw.get("daily") or {}
    dates = daily.get("time", [])
    retrieved_at = datetime.now(tz=timezone.utc).isoformat()

    rows = []
    for i, day in enumerate(dates):
        def get(key, _i=i):
            values = daily.get(key)
            return values[_i] if values and _i < len(values) else None

        weather_main, weather_description = _describe_weather_code(get("weather_code"))
        rows.append({
            "postal_code": location["postal_code"],
            "province": location["province"],
            "city": location["city"],
            "lat": location["lat"],
            "lon": location["lon"],
            "date": day,
            "source": source,
            "temp_avg_c": get("temperature_2m_mean"),
            "temp_min_c": get("temperature_2m_min"),
            "temp_max_c": get("temperature_2m_max"),
            "feels_like_avg_c": get("apparent_temperature_mean"),
            "humidity_avg_pct": get("relative_humidity_2m_mean"),
            "pressure_avg_hpa": get("surface_pressure_mean"),
            "wind_speed_avg_ms": _kmh_to_ms(get("wind_speed_10m_mean")),
            "wind_deg_avg": get("wind_direction_10m_dominant"),
            "wind_gust_max_ms": _kmh_to_ms(get("wind_gusts_10m_max")),
            "clouds_avg_pct": get("cloud_cover_mean"),
            "visibility_avg_m": None,  # not offered by Open-Meteo's daily block
            "precipitation_prob_avg": get("precipitation_probability_max"),
            "rain_mm": get("rain_sum"),
            "snow_mm": _cm_to_mm(get("snowfall_sum")),
            "weather_main": weather_main,
            "weather_description": weather_description,
            "weather_id": get("weather_code"),
            "sunrise": get("sunrise"),
            "sunset": get("sunset"),
            "retrieved_at": retrieved_at,
        })

    return pd.DataFrame(rows, columns=DETAIL_COLUMNS)


# ---------------------------------------------------------------------------
# Historical archive: a local cache in front of the Open-Meteo archive API
# ---------------------------------------------------------------------------

def _load_or_fetch_historical(
    location: dict, days: int, archive_path: Path = HISTORICAL_ARCHIVE_PATH
) -> pd.DataFrame:
    """Return real historical weather for this postal code for the last
    `days` days (strictly before today), fetching from Open-Meteo's archive
    endpoint only for the dates not already cached on disk. Since past days'
    weather never changes, a city's first request pays for one range call
    per postal code, and every later request only fetches newly-elapsed
    days (also as a single range call, when there's more than one)."""
    today = datetime.now(tz=timezone.utc).date()
    needed_dates = [today - timedelta(days=offset) for offset in range(1, days + 1)]

    if archive_path.exists():
        archive = pd.read_csv(archive_path)
    else:
        archive = pd.DataFrame(columns=DETAIL_COLUMNS)

    cached_dates = set(
        archive.loc[archive["postal_code"] == location["postal_code"], "date"]
    )

    missing_dates = sorted(d for d in needed_dates if d.isoformat() not in cached_dates)

    if missing_dates:
        raw = _fetch_historical_range(location["lat"], location["lon"], missing_dates[0], missing_dates[-1])
        new_df = _clean_daily(raw, location, source="historical")
        new_df = new_df[new_df["date"].isin({d.isoformat() for d in missing_dates})]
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


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------

def weather_info(
    province_name: str,
    city_name: str,
    historical_days: int = 30,
    forecast_days: int = 5,
    save_csv: bool = True,
    engineer: bool = True,
) -> pd.DataFrame:
    """Run the full pipeline for one Canadian city and return `uploads`: a
    model-ready weather dataframe with one row per postal code per date per
    source (no aggregation across postal codes), combining:
      - up to `historical_days` days of real history via Open-Meteo's
        archive endpoint, cached locally after first fetch (source="historical")
      - today's live observation (source="current")
      - the next `forecast_days` days of forecast (source="forecast")

    The city is sampled at up to POSTAL_CODES_PER_CITY (15) postal codes,
    spread evenly across its full postal code list for geographic coverage
    (see select_postal_codes_for_city); each postal code contributes its
    own rows rather than being averaged into a city-wide figure.

    No API key is required - this pipeline is built on Open-Meteo
    (https://open-meteo.com/), which is free and doesn't require signup.

    Parameters
    ----------
    province_name, city_name : must match a province/city in
        CanadianPostalCodes202403.csv (province may be given as a full name
        or two-letter abbreviation, case-insensitive). See
        data/available_locations.md for the full list.
    historical_days : size of the rolling historical window to pull from the
        local archive (default 30).
    forecast_days : number of days of forecast to include, starting today
        (default 5).
    save_csv : also persist the result to data/uploads/<province>_<city>.csv.
    engineer : run engineer_features() on the result before returning/saving
        (default True), adding model-ready numeric features next to the
        raw date/time and weather text columns they're derived from (see
        engineer_features). Pass False to skip it and get only the raw
        columns.
    """
    locations = select_postal_codes_for_city(province_name, city_name)

    detail_frames = []
    for location in locations:
        current_and_forecast = _fetch_current_and_forecast(location["lat"], location["lon"], forecast_days + 1)
        forecast_df = _clean_daily(current_and_forecast, location, source="forecast")

        today_iso = (current_and_forecast.get("current") or {}).get("time", "")[:10]
        today_row = forecast_df[forecast_df["date"] == today_iso]
        today_sunrise = today_row["sunrise"].iloc[0] if not today_row.empty else None
        today_sunset = today_row["sunset"].iloc[0] if not today_row.empty else None

        current_row = _clean_current(current_and_forecast, location, today_sunrise, today_sunset)
        current_df = pd.DataFrame([current_row], columns=DETAIL_COLUMNS)

        # Drop the forecast's entry for today; the real observation
        # (current_row) already covers it.
        forecast_df = forecast_df[forecast_df["date"] != today_iso]

        historical_df = _load_or_fetch_historical(location, historical_days)

        point_frames = [df for df in (historical_df, current_df, forecast_df) if not df.empty]
        for df in point_frames:
            df[DETAIL_NUMERIC_COLS] = df[DETAIL_NUMERIC_COLS].apply(pd.to_numeric, errors="coerce")
        detail_frames.extend(point_frames)

    uploads = pd.concat(detail_frames, ignore_index=True)
    uploads["date"] = pd.to_datetime(uploads["date"])
    uploads["source"] = pd.Categorical(uploads["source"], categories=["historical", "current", "forecast"])
    uploads = uploads.sort_values(["postal_code", "date"]).reset_index(drop=True)

    if engineer:
        uploads = engineer_features(uploads)

    if save_csv:
        province_full = locations[0]["province"]
        slug = f"{province_full}_{city_name}".replace(" ", "-")
        out_path = UPLOADS_DIR / f"{slug}.csv"
        uploads.to_csv(out_path, index=False)

    return uploads


# ---------------------------------------------------------------------------
# Stage 4 (optional): feature engineering for modeling
# ---------------------------------------------------------------------------

_PRECIP_INTENSITY_KEYWORDS = [
    (3, ("heavy", "dense", "violent")),
    (2, ("moderate",)),
    (1, ("light", "slight")),
]


def _precip_intensity(description) -> int:
    if not isinstance(description, str) or not description:
        return 0
    text = description.casefold()
    for level, keywords in _PRECIP_INTENSITY_KEYWORDS:
        if any(kw in text for kw in keywords):
            return level
    return 0


def _to_unix(series: pd.Series) -> pd.Series:
    """Convert a date/timestamp column (string or datetime, tz-aware or
    naive-but-UTC) to Unix seconds (float, since NaT becomes NaN)."""
    dt = pd.to_datetime(series, utc=True, errors="coerce")
    return (dt - pd.Timestamp("1970-01-01", tz="UTC")) / pd.Timedelta(seconds=1)


def engineer_features(df: pd.DataFrame) -> pd.DataFrame:
    """Add model-ready numeric features derived from `uploads`'s date/time
    and weather text columns, for side-by-side inspection - the original
    columns are kept, not dropped, and each engineered column is placed
    immediately next to the raw column it was derived from. Returns a new
    dataframe; `df` is not modified in place. postal_code/province/city/
    lat/lon/weather_id are untouched (weather_id is already numeric).

    - date, sunrise, sunset, retrieved_at -> Unix seconds, inserted right
      after each (date_unix, sunrise_unix, sunset_unix, retrieved_at_unix)
    - source -> one-hot columns inserted right after it
      (source_historical/source_current/source_forecast)
    - weather_main -> one-hot columns inserted right after it
      (weather_clear/weather_clouds/... - see WEATHER_MAIN_CATEGORIES for
      the full fixed set, so columns are consistent across calls even if a
      condition never occurred)
    - weather_description -> precip_intensity (0=none/unspecified,
      1=light/slight, 2=moderate, 3=heavy/dense/violent) and is_freezing
      (1 if the description mentions freezing rain/drizzle, else 0),
      inserted right after it
    """
    df = df.copy()

    date_unix = _to_unix(df["date"]).rename("date_unix")
    sunrise_unix = _to_unix(df["sunrise"]).rename("sunrise_unix")
    sunset_unix = _to_unix(df["sunset"]).rename("sunset_unix")
    retrieved_at_unix = _to_unix(df["retrieved_at"]).rename("retrieved_at_unix")

    source_dummies = pd.get_dummies(
        pd.Categorical(df["source"], categories=["historical", "current", "forecast"]),
        prefix="source",
    ).astype(int)

    weather_dummies = pd.get_dummies(
        pd.Categorical(df["weather_main"], categories=WEATHER_MAIN_CATEGORIES),
        prefix="weather",
    ).astype(int)
    weather_dummies.columns = [c.casefold() for c in weather_dummies.columns]

    precip_intensity = df["weather_description"].map(_precip_intensity).rename("precip_intensity")
    is_freezing = df["weather_description"].fillna("").str.contains("freezing").astype(int).rename("is_freezing")

    df = pd.concat(
        [
            df.reset_index(drop=True),
            date_unix.reset_index(drop=True),
            sunrise_unix.reset_index(drop=True),
            sunset_unix.reset_index(drop=True),
            retrieved_at_unix.reset_index(drop=True),
            source_dummies.reset_index(drop=True),
            weather_dummies.reset_index(drop=True),
            precip_intensity.reset_index(drop=True),
            is_freezing.reset_index(drop=True),
        ],
        axis=1,
    )

    # Reinsert each engineered column (or group of one-hot columns)
    # immediately after the raw column it was derived from.
    ordered = []
    for col in DETAIL_COLUMNS:
        ordered.append(col)
        if col == "date":
            ordered.append("date_unix")
        elif col == "sunrise":
            ordered.append("sunrise_unix")
        elif col == "sunset":
            ordered.append("sunset_unix")
        elif col == "retrieved_at":
            ordered.append("retrieved_at_unix")
        elif col == "source":
            ordered.extend(source_dummies.columns)
        elif col == "weather_main":
            ordered.extend(weather_dummies.columns)
        elif col == "weather_description":
            ordered.extend(["precip_intensity", "is_freezing"])

    return df[ordered]


if __name__ == "__main__":
    uploads = weather_info("Ontario", "Toronto")
    print(uploads.to_string(max_cols=10))
    print(
        f"\nrows={len(uploads)}, postal_codes={uploads['postal_code'].nunique()}, "
        f"sources={uploads['source'].value_counts().to_dict()}"
    )
