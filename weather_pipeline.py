"""
Canadian current-weather pipeline built on the OpenWeatherMap free API tier
(https://openweathermap.org/current) - just an API key, no paid subscription
needed.

Stage 1 - Reference data: postal codes are looked up from
mban_db.uploads.ca_postal_codes over PostgreSQL (every Canadian postal
code, with region, province, and lat/lon), rather than a hand-curated list
or a geocoding API call. For each requested city, up to n_postal_codes
postal codes are sampled (see weather_info's n_postal_codes parameter,
default POSTAL_CODES_PER_CITY = 15), spread evenly across the city's full
postal code list so the sample spans the city geographically rather than
clustering in one neighborhood. Use count_postal_codes_for_city to look up
how many postal codes a given city actually has before choosing n, since a
requested count larger than that is simply capped to the city's total.

Stage 2 - Weather retrieval: for whichever city weather_info() is called
with, today's live current weather (/data/2.5/weather) is fetched
separately for each of that city's sampled postal codes.

Stage 3 - Cleaning: every response is normalized into one shared schema,
with one row per postal code - no aggregation across postal codes, so each
row represents a single real point rather than a city-wide average.

Stage 4 - Feature engineering (engineer=True by default): a handful of
derived columns are added right next to the raw column they come from -
date -> date_unix, weather_main -> one-hot weather_main_<category> columns,
wind_deg_avg -> wind_deg_sin/wind_deg_cos - so raw and engineered columns
stay readable side by side.

Usage:
    from weather_pipeline import weather_info
    current = weather_info("Ontario", "Toronto")
"""

from __future__ import annotations

import importlib.util
import re
import subprocess
import sys
from functools import lru_cache
from pathlib import Path

REQUIREMENTS_PATH = Path(__file__).resolve().parent / "requirements.txt"

# Maps a requirements.txt entry to the module name it's imported under, for
# the handful of packages where those names differ.
_PACKAGE_TO_MODULE = {"python-dotenv": "dotenv"}


def _ensure_dependencies() -> None:
    """Install any packages from requirements.txt that aren't already
    importable, so `pip install -r requirements.txt` isn't a separate manual
    step before running the pipeline."""
    if not REQUIREMENTS_PATH.exists():
        return

    missing = []
    for line in REQUIREMENTS_PATH.read_text().splitlines():
        package = line.strip()
        if not package or package.startswith("#"):
            continue
        name = re.split(r"[<>=!~]", package, maxsplit=1)[0].strip()
        module = _PACKAGE_TO_MODULE.get(name, name.replace("-", "_"))
        if importlib.util.find_spec(module) is None:
            missing.append(package)

    if missing:
        print(f"Installing missing dependencies: {', '.join(missing)}...")
        subprocess.check_call([sys.executable, "-m", "pip", "install", *missing])


_ensure_dependencies()

import os
from datetime import datetime, timezone

import numpy as np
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
SQL_DIR = BASE_DIR / "sql"


@lru_cache(maxsize=None)
def _load_sql(filename: str) -> str:
    """Read a query template from sql/, so SQL text lives in .sql files
    rather than inline in this module."""
    return (SQL_DIR / filename).read_text(encoding="utf-8")


POSTAL_CODE_TABLE_NAME = "uploads.ca_postal_codes"
AVAILABLE_LOCATIONS_DOC_PATH = DATA_DIR / "available_locations.md"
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


def _get_postal_code_database_url(database_url: str | None) -> str:
    url = database_url or os.environ.get("POSTAL_CODE_DATABASE_URL")
    if not url:
        raise ValueError(
            "No PostgreSQL connection string found for the postal code lookup table. "
            "Pass database_url=..., or set POSTAL_CODE_DATABASE_URL in the environment "
            "/ a .env file, e.g. postgresql://user:password@host:port/mban_db"
        )
    return url


def count_postal_codes_for_city(
    province_name: str, city_name: str, database_url: str | None = None
) -> int:
    """Return how many postal codes exist for a city, i.e. the largest
    n_postal_codes that select_postal_codes_for_city / weather_info can
    actually sample for it. Intended to be called right after a user picks a
    province and city, so a valid range can be shown before they're asked to
    choose how many postal codes to sample - since that number can be
    arbitrarily large, it always gets capped to this count."""
    import psycopg2

    abbr = _resolve_province_abbr(province_name)
    province_full = PROVINCE_ABBR_TO_NAME[abbr]

    query = _load_sql("count_postal_codes.sql").format(table=POSTAL_CODE_TABLE_NAME)
    with psycopg2.connect(_get_postal_code_database_url(database_url)) as conn:
        result = pd.read_sql(query, conn, params=(province_full, city_name.strip()))
    return int(result["n"].iloc[0])


def select_postal_codes_for_city(
    province_name: str, city_name: str, n: int = POSTAL_CODES_PER_CITY, database_url: str | None = None
) -> list[dict]:
    """Return up to `n` postal codes (postal_code/province/city/lat/lon) for
    a city, sampled evenly across its full postal code list (sorted by
    postal code) so the sample spans the city geographically rather than
    clustering in one area. Queries mban_db.uploads.ca_postal_codes directly
    rather than loading the whole table (~900k rows) into memory."""
    import psycopg2

    abbr = _resolve_province_abbr(province_name)
    province_full = PROVINCE_ABBR_TO_NAME[abbr]

    query = _load_sql("select_postal_codes.sql").format(table=POSTAL_CODE_TABLE_NAME)
    with psycopg2.connect(_get_postal_code_database_url(database_url)) as conn:
        matches = pd.read_sql(query, conn, params=(province_full, city_name.strip()))
    matches = matches.reset_index(drop=True)

    if matches.empty:
        raise ValueError(
            f"No postal codes found for city={city_name!r}, province={province_name!r}. "
            f"See {AVAILABLE_LOCATIONS_DOC_PATH.relative_to(BASE_DIR)} for the full list "
            "of valid provinces and cities."
        )

    if len(matches) > n:
        if n == 1:
            positions = [0]
        else:
            positions = sorted({round(i * (len(matches) - 1) / (n - 1)) for i in range(n)})
        remaining = [i for i in range(len(matches)) if i not in positions]
        while len(positions) < n and remaining:
            positions.append(remaining.pop(0))
            positions.sort()
        matches = matches.iloc[positions]

    return [
        {
            "postal_code": row.postal_code,
            "province": province_full,
            "city": row.city,
            "lat": row.lat,
            "lon": row.lon,
        }
        for row in matches.itertuples(index=False)
    ]


def write_available_locations_doc(path: Path = AVAILABLE_LOCATIONS_DOC_PATH, database_url: str | None = None) -> Path:
    """Regenerate the markdown doc listing every province and every city
    available in the postal code lookup table. Run this again if
    mban_db.uploads.ca_postal_codes is ever refreshed."""
    import psycopg2

    query = _load_sql("available_locations.sql").format(table=POSTAL_CODE_TABLE_NAME)
    with psycopg2.connect(_get_postal_code_database_url(database_url)) as conn:
        lookup = pd.read_sql(query, conn)
    lookup["province_norm"] = lookup["province"].str.replace("&", "and", regex=False).str.casefold()

    lines = ["# Available provinces and cities", ""]
    for abbr in sorted(PROVINCE_ABBR_TO_NAME):
        province_full = PROVINCE_ABBR_TO_NAME[abbr]
        cities = sorted(lookup.loc[lookup["province_norm"] == province_full.casefold(), "city"].unique())
        lines.append(f"## {province_full} ({abbr}) - {len(cities)} cities")
        lines.append(", ".join(cities))
        lines.append("")
    path.write_text("\n".join(lines), encoding="utf-8")
    return path


# Schema: one row per postal code. Fields the API doesn't report for a given
# reading are left as NaN rather than dropped, so the schema is stable.
DETAIL_COLUMNS = [
    "postal_code", "province", "city", "lat", "lon",
    "date",
    "temp_avg_c", "temp_min_c", "temp_max_c", "feels_like_avg_c",
    "humidity_avg_pct", "pressure_avg_hpa",
    "wind_speed_avg_ms", "wind_deg_avg", "wind_gust_max_ms",
    "clouds_avg_pct", "visibility_avg_m",
    "rain_mm", "snow_mm",
    "weather_main", "weather_description", "weather_id",
    "sunrise", "sunset",
    "retrieved_at",
]

DETAIL_NUMERIC_COLS = [
    "lat", "lon", "temp_avg_c", "temp_min_c", "temp_max_c", "feels_like_avg_c",
    "humidity_avg_pct", "pressure_avg_hpa", "wind_speed_avg_ms", "wind_deg_avg",
    "wind_gust_max_ms", "clouds_avg_pct", "visibility_avg_m",
    "rain_mm", "snow_mm", "weather_id",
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


# ---------------------------------------------------------------------------
# Stage 2: weather retrieval
# ---------------------------------------------------------------------------

CURRENT_WEATHER_URL = "https://api.openweathermap.org/data/2.5/weather"


def _fetch_current_weather(lat: float, lon: float, api_key: str) -> dict:
    return _get(CURRENT_WEATHER_URL, {"lat": lat, "lon": lon, "appid": api_key, "units": "metric"})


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


# ---------------------------------------------------------------------------
# Stage 4: feature engineering
# ---------------------------------------------------------------------------

def _insert_after(df: pd.DataFrame, after: str, columns: dict) -> pd.DataFrame:
    """Insert `columns` (name -> Series) into `df` immediately following the
    `after` column, so a derived column stays visually next to the raw
    column it came from."""
    pos = df.columns.get_loc(after) + 1
    for offset, (name, series) in enumerate(columns.items()):
        df.insert(pos + offset, name, series)
    return df


def engineer_features(df: pd.DataFrame) -> pd.DataFrame:
    """Add derived columns next to the raw columns they're computed from:

    - date -> date_unix (Unix seconds, midnight UTC of `date`)
    - weather_main -> one-hot weather_main_<category> columns (only the
      categories present in `df`)
    - wind_deg_avg -> wind_deg_sin / wind_deg_cos (direction as a
      continuous 2D vector, avoiding the 359/0 degree wraparound)
    """
    df = df.copy()

    date_unix = pd.to_datetime(df["date"]).astype("int64") // 10**9
    df = _insert_after(df, "date", {"date_unix": date_unix})

    dummies = pd.get_dummies(df["weather_main"], prefix="weather_main", dtype=int)
    df = _insert_after(df, "weather_main", {col: dummies[col] for col in dummies.columns})

    wind_deg_rad = np.deg2rad(df["wind_deg_avg"])
    df = _insert_after(df, "wind_deg_avg", {
        "wind_deg_sin": np.sin(wind_deg_rad),
        "wind_deg_cos": np.cos(wind_deg_rad),
    })

    return df


# ---------------------------------------------------------------------------
# Stage 5: PostgreSQL ingestion (optional)
# ---------------------------------------------------------------------------

WEATHER_SCHEMA_NAME = "uploads"

_IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_NON_IDENTIFIER_CHARS_RE = re.compile(r"[^a-z0-9]+")


def city_table_name(province_name: str, city_name: str, schema: str = WEATHER_SCHEMA_NAME) -> str:
    """Build a per-province/city weather table name, e.g. ("Ontario",
    "Toronto") -> "uploads.on_toronto", so each city's weather lands in its
    own table instead of one shared table."""
    abbr = _resolve_province_abbr(province_name).lower()
    city_slug = _NON_IDENTIFIER_CHARS_RE.sub("_", city_name.strip().casefold()).strip("_")
    return f"{schema}.{abbr}_{city_slug}"


def _parse_table_name(table_name: str) -> list[str]:
    """Split a possibly schema-qualified table name ("uploads.prov_city")
    into its parts, validating each part is a safe SQL identifier."""
    parts = table_name.split(".")
    if len(parts) > 2 or not all(_IDENTIFIER_RE.fullmatch(p) for p in parts):
        raise ValueError(f"Invalid table name {table_name!r}")
    return parts

_CREATE_TABLE_SQL = _load_sql("create_weather_table.sql")


def _sql_type_for_dtype(dtype) -> str:
    """Map a pandas dtype to a PostgreSQL column type, for engineered
    columns that aren't part of the fixed _CREATE_TABLE_SQL schema (e.g. the
    weather_main_<category> one-hot columns, which vary by call)."""
    if pd.api.types.is_bool_dtype(dtype):
        return "BOOLEAN"
    if pd.api.types.is_integer_dtype(dtype):
        return "BIGINT"
    if pd.api.types.is_float_dtype(dtype):
        return "DOUBLE PRECISION"
    return "TEXT"


def _get_database_url(database_url: str | None) -> str:
    url = database_url or os.environ.get("DATABASE_URL")
    if not url:
        raise ValueError(
            "No PostgreSQL connection string found. Pass database_url=..., or set "
            "DATABASE_URL in the environment / a .env file, e.g. "
            "postgresql://user:password@host:port/dbname"
        )
    return url


def save_to_postgres(
    df: pd.DataFrame,
    table_name: str,
    database_url: str | None = None,
) -> int:
    """Upsert `df` (as produced by weather_info) into a PostgreSQL table
    (see city_table_name for the per-city naming convention), keyed on
    (postal_code, date): rows for a postal code/date already in the table
    are updated in place, everything else is inserted. Creates the table if
    it doesn't exist yet, and adds any columns in `df` beyond the fixed raw
    schema (e.g. engineer_features' weather_main_<category> columns) via
    ALTER TABLE ADD COLUMN IF NOT EXISTS.

    Requires a PostgreSQL connection string, either passed as
    database_url=..., or set as DATABASE_URL in the environment / a .env
    file (postgresql://user:password@host:port/dbname).

    Returns the number of rows written.
    """
    import psycopg2
    import psycopg2.extras
    from psycopg2 import sql

    name_parts = _parse_table_name(table_name)
    table_ident = sql.Identifier(*name_parts)
    schema = name_parts[0] if len(name_parts) > 1 else None

    url = _get_database_url(database_url)
    columns = list(df.columns)
    update_cols = [c for c in columns if c not in ("postal_code", "date")]

    insert_stmt = sql.SQL(_load_sql("upsert_weather.sql")).format(
        table=table_ident,
        cols=sql.SQL(", ").join(sql.Identifier(c) for c in columns),
        updates=sql.SQL(", ").join(
            sql.SQL("{c} = EXCLUDED.{c}").format(c=sql.Identifier(c)) for c in update_cols
        ),
    )

    records = [
        tuple(None if pd.isna(v) else v for v in row)
        for row in df.itertuples(index=False)
    ]

    extra_cols = [c for c in columns if c not in DETAIL_COLUMNS]

    with psycopg2.connect(url) as conn:
        with conn.cursor() as cur:
            if schema:
                cur.execute(sql.SQL(_load_sql("create_schema.sql")).format(sql.Identifier(schema)))
            cur.execute(sql.SQL(_CREATE_TABLE_SQL).format(table=table_ident))
            for col in extra_cols:
                cur.execute(sql.SQL(_load_sql("add_column.sql")).format(
                    table=table_ident,
                    col=sql.Identifier(col),
                    type=sql.SQL(_sql_type_for_dtype(df[col].dtype)),
                ))
            psycopg2.extras.execute_values(cur, insert_stmt.as_string(cur), records)
        conn.commit()

    return len(records)


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------

def weather_info(
    province_name: str,
    city_name: str,
    n_postal_codes: int = POSTAL_CODES_PER_CITY,
    api_key: str | None = None,
    save_csv: bool = True,
    save_to_db: bool = False,
    database_url: str | None = None,
    table_name: str | None = None,
    engineer: bool = True,
) -> pd.DataFrame:
    """Fetch today's live current weather for one Canadian city and return
    a dataframe with one row per sampled postal code (no aggregation across
    postal codes).

    The city is sampled at up to n_postal_codes postal codes, spread evenly
    across its full postal code list for geographic coverage (see
    select_postal_codes_for_city); each postal code contributes its own row
    rather than being averaged into a city-wide figure. A city only has so
    many postal codes, so requesting more than that (however large) simply
    returns all of them - call count_postal_codes_for_city(province_name,
    city_name) first to find that ceiling.

    Uses OpenWeatherMap's free current-weather endpoint - requires an API
    key (pass api_key=..., or set OWM_API_KEY in the environment / a .env
    file). See https://openweathermap.org/appid to get one for free.

    Parameters
    ----------
    province_name, city_name : must match a province/city in
        mban_db.uploads.ca_postal_codes (province may be given as a full name
        or two-letter abbreviation, case-insensitive). See
        data/available_locations.md for the full list.
    n_postal_codes : how many postal codes to sample for this city. Defaults
        to POSTAL_CODES_PER_CITY (15); capped to the city's actual postal
        code count (see count_postal_codes_for_city) if larger.
    save_csv : also persist the result to data/uploads/<province>_<city>.csv.
    save_to_db : also upsert the result into a per-city PostgreSQL table
        (see save_to_postgres and city_table_name), keyed on (postal_code,
        date). Requires database_url=... or DATABASE_URL in the environment
        / a .env file.
    table_name : override the per-city table name computed by
        city_table_name(province_name, city_name).
    engineer : also add the derived columns from engineer_features (see
        that function for the full list), each placed next to the raw
        column it's computed from. Default True.
    """
    if n_postal_codes < 1:
        raise ValueError(f"n_postal_codes must be at least 1, got {n_postal_codes!r}.")

    key = _get_api_key(api_key)
    locations = select_postal_codes_for_city(province_name, city_name, n=n_postal_codes)

    rows = []
    for location in locations:
        raw = _fetch_current_weather(location["lat"], location["lon"], key)
        rows.append(_clean_current(raw, location))

    current = pd.DataFrame(rows, columns=DETAIL_COLUMNS)
    current[DETAIL_NUMERIC_COLS] = current[DETAIL_NUMERIC_COLS].apply(pd.to_numeric, errors="coerce")
    current = current.sort_values("postal_code").reset_index(drop=True)

    if engineer:
        current = engineer_features(current)

    if save_csv:
        province_full = locations[0]["province"]
        slug = f"{province_full}_{city_name}".replace(" ", "-")
        out_path = UPLOADS_DIR / f"{slug}.csv"
        current.to_csv(out_path, index=False)

    if save_to_db:
        resolved_table_name = table_name or city_table_name(province_name, city_name)
        save_to_postgres(current, table_name=resolved_table_name, database_url=database_url)

    return current


if __name__ == "__main__":
    current = weather_info("Ontario", "Toronto")
    print(current.to_string(max_cols=10))
    print(f"\nrows={len(current)}, postal_codes={current['postal_code'].nunique()}")
