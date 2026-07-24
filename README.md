# Weather App

A Canadian weather data pipeline built on [Open-Meteo](https://open-meteo.com/), a free weather API that requires no signup or API key. It combines real historical weather, today's live observation, and a daily forecast into a model-ready dataset, with one row per postal code, for any city in Canada.

## How it works

The pipeline runs in four stages:

1. **Reference data** — postal codes, with city, province, and lat/lon, are looked up directly from the bundled `CanadianPostalCodes202403.csv` (every Canadian postal code) rather than a hand-curated list or a geocoding API call. For each requested city, 15 postal codes are sampled, spread evenly across the city's full postal code list so the sample spans the city geographically rather than clustering in one neighborhood.

2. **Weather retrieval** — for each of a city's 15 sampled postal codes, via Open-Meteo (no API key required):
   - Current + forecast (`api.open-meteo.com/v1/forecast`) — today's live conditions plus a multi-day daily forecast, in one call.
   - Historical daily weather (`archive-api.open-meteo.com/v1/archive`) — real reanalysis-based daily weather for the requested historical window, in one call covering the whole date range. Results are cached to `data/historical_weather_archive.csv` so later runs only fetch newly-elapsed days.

3. **Cleaning** — every source is normalized into a shared schema. Rows are **not** aggregated across postal codes: each row represents one postal code, on one date, from one source, so the output is 15 real points per city rather than a single city-wide average.

4. **Feature engineering** (see [`engineer_features`](#feature-engineering)) — date/time and weather text columns are turned into model-ready numeric features. Runs automatically inside `weather_info()`.

## Setup

```bash
pip install -r requirements.txt
```

No API key or `.env` file is needed — Open-Meteo's free tier doesn't require signup.

The pipeline expects `CanadianPostalCodes202403.csv` (postal code, city, province, time zone, lat/lon for every Canadian postal code) in the project root — this is the lookup table used to sample postal codes for a city, so no calls to a geocoding API are needed either.

## Usage

```python
from weather_pipeline import weather_info

uploads = weather_info("Ontario", "Toronto")
```

This returns a single DataFrame (`uploads`) with **one row per postal code, per date, per source** (15 postal codes x however many dates, not aggregated into a city-wide figure), combining:
- up to `historical_days` days of real history (default 30)
- today's live observation
- the next `forecast_days` days of forecast (default 5)

By default the result is also saved to `data/uploads/<province>_<city>.csv`, and is already run through [`engineer_features`](#feature-engineering) (pass `engineer=False` for the raw, human-readable columns instead — see below).

`province_name` accepts either a full province name (`"Ontario"`) or its two-letter abbreviation (`"ON"`), case-insensitive.

### Feature engineering

`weather_info()` runs its result through `engineer_features()` before returning it (`engineer=True` by default), which *adds* model-ready numeric features derived from the date/time and weather text columns — the raw columns are kept, not replaced, so you can inspect a raw column and what it was engineered into side by side. Each engineered column is inserted immediately next to the raw column it came from. You can also call it yourself on a raw dataframe (e.g. one fetched with `engineer=False`):

```python
from weather_pipeline import weather_info, engineer_features

raw = weather_info("Ontario", "Toronto", engineer=False)
uploads = engineer_features(raw)
```

| Raw column | Adjacent engineered column(s) |
|---|---|
| `date` | `date_unix` — Unix seconds |
| `source` | one-hot: `source_historical`, `source_current`, `source_forecast` |
| `weather_main` | one-hot: `weather_clear`, `weather_clouds`, `weather_drizzle`, `weather_fog`, `weather_rain`, `weather_snow`, `weather_thunderstorm` (fixed set — see `WEATHER_MAIN_CATEGORIES` — so columns are consistent even if a condition never occurs) |
| `weather_description` | `precip_intensity` (0=none/unspecified, 1=light/slight, 2=moderate, 3=heavy/dense/violent), `is_freezing` (1 if "freezing" appears, e.g. freezing rain/drizzle) |
| `sunrise` / `sunset` | `sunrise_unix` / `sunset_unix` — Unix seconds |
| `retrieved_at` | `retrieved_at_unix` — Unix seconds |

`postal_code`, `province`, `city`, `lat`, `lon`, and `weather_id` (already numeric) are left as-is.

### Available provinces and cities

Any city in the lookup table can be requested — this covers all 13 Canadian provinces/territories:

| Province | Abbr. | Cities |
|---|---|---|
| Alberta | AB | 628 |
| British Columbia | BC | 481 |
| Manitoba | MB | 481 |
| New Brunswick | NB | 1,171 |
| Newfoundland and Labrador | NL | 452 |
| Nova Scotia | NS | 730 |
| Northwest Territories | NT | 29 |
| Nunavut | NU | 27 |
| Ontario | ON | 1,261 |
| Prince Edward Island | PE | 107 |
| Quebec | QC | 1,269 |
| Saskatchewan | SK | 689 |
| Yukon | YT | 18 |

The full list of city names for every province is generated in [`data/available_locations.md`](data/available_locations.md). Regenerate it after refreshing the postal code CSV with:

```bash
python -c "from weather_pipeline import write_available_locations_doc; write_available_locations_doc()"
```

Run the module directly for a quick example against Toronto:

```bash
python weather_pipeline.py
```

## Data layout

```
CanadianPostalCodes202403.csv     # postal code lookup table (source data, tracked in git)
data/
  available_locations.md          # generated: every province and city in the lookup table (tracked in git)
  historical_weather_archive.csv  # cached historical daily observations
  uploads/                        # final per-city output CSVs
```

`data/` is gitignored (it holds local cache and per-city output) except for `data/available_locations.md`, which is generated documentation and is tracked.
