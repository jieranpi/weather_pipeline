# Weather App

A Canadian weather data pipeline built on the [OpenWeatherMap](https://openweathermap.org/) free API tier. It combines real historical weather, today's live observation, and a 5-day forecast into a single, model-ready daily dataset for 10 Canadian cities.

## How it works

The pipeline runs in three stages:

1. **Reference data** — 10 Canadian cities (across 8 provinces), each represented by 3 real postal codes spread across different neighborhoods, geocoded to lat/lon via OWM's Geocoding API. Cached to `data/postal_code_reference.csv` since coordinates never change.

2. **Weather retrieval** — for each of a city's 3 sampled postal codes:
   - Current weather (`/data/2.5/weather` — free)
   - 5 day / 3 hour forecast (`/data/2.5/forecast` — free)
   - Historical daily weather (`/data/3.0/onecall/timemachine` — requires the separate "One Call by Call" subscription on your OWM account, free for the first 1,000 calls/day). Each call returns a single hourly snapshot (12:00 UTC) for one past day; results are cached to `data/historical_weather_archive.csv` so later runs only fetch newly-elapsed days.

3. **Cleaning** — every source is normalized into a shared daily schema, then the 3 postal-code points for the city are aggregated (mean for numeric fields, mode for weather condition) into one row per date per source, representing the whole city rather than a single point.

## Setup

```bash
pip install -r requirements.txt
```

Create a `.env` file in the project root with your OpenWeatherMap API key:

```
OWM_API_KEY=your_api_key_here
```

## Usage

```python
from weather_pipeline import weather_info

uploads = weather_info("Ontario", "Toronto")
```

This returns a single DataFrame (`uploads`) combining:
- up to `historical_days` days of real history (`source="historical"`, default 30)
- today's live observation (`source="current"`)
- the next 5 days of forecast (`source="forecast"`)

By default the result is also saved to `data/uploads/<province>_<city>.csv`.

### Available cities

Ontario (Toronto, Ottawa), Quebec (Montreal), British Columbia (Vancouver), Alberta (Calgary, Edmonton), Manitoba (Winnipeg), Saskatchewan (Saskatoon), Nova Scotia (Halifax), New Brunswick (Moncton).

Run the module directly for a quick example against Toronto:

```bash
python weather_pipeline.py
```

## Data layout

```
data/
  postal_code_reference.csv       # cached geocoded postal codes (stage 1)
  historical_weather_archive.csv  # cached historical daily observations
  uploads/                        # final per-city output CSVs
```

`data/` and `.env` are gitignored — they hold local cache and secrets, not source.
