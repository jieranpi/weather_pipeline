# Weather App

A Canadian **current weather** pipeline built on [OpenWeatherMap](https://openweathermap.org/current)'s free API tier. It returns today's live conditions, with one row per postal code, for any city in Canada. Run it interactively from the command line and it'll ask which province and city you want, then how many postal codes to sample.

## How it works

The pipeline runs in three stages:

1. **Reference data** — postal codes, with city, province, and lat/lon, are looked up from `mban_db.uploads.ca_postal_codes` over PostgreSQL (every Canadian postal code) rather than a hand-curated list or a geocoding API call. For each requested city, `n_postal_codes` postal codes are sampled (default 15, user-configurable — see below), spread evenly across the city's full postal code list so the sample spans the city geographically rather than clustering in one neighborhood. A city only has so many postal codes, so requesting more than that — however large — is simply capped to the city's total.

2. **Weather retrieval** — for each of a city's sampled postal codes, today's live current weather is fetched from OpenWeatherMap (`api.openweathermap.org/data/2.5/weather`) — this endpoint is on OWM's free tier, no paid subscription required.

3. **Cleaning** — every response is normalized into a shared schema. Rows are **not** aggregated across postal codes: each row represents one postal code's live reading, so the output is one real point per sampled postal code rather than a single city-wide average.

4. **Feature engineering** (`engineer=True` by default) — a few derived columns are added right next to the raw column they come from: `date` → `date_unix` (Unix seconds), `weather_main` → one-hot `weather_main_<category>` columns, and `wind_deg_avg` → `wind_deg_sin` / `wind_deg_cos` (direction as a continuous vector, avoiding the 359°/0° wraparound). Pass `engineer=False` to `weather_info()` to skip this and get only the raw columns.

## Setup

```bash
pip install -r requirements.txt
```

You'll need a free OpenWeatherMap API key (get one at [openweathermap.org/appid](https://openweathermap.org/appid)). Put it in a `.env` file in the project root:

```
OWM_API_KEY=your_key_here
DATABASE_URL=postgresql://user:password@host:port/dbname
POSTAL_CODE_DATABASE_URL=postgresql://user:password@host:port/mban_db
```

`POSTAL_CODE_DATABASE_URL` points at the `mban_db` database holding `uploads.ca_postal_codes` (postal code, region, province, lat/lon for every Canadian postal code) — this is the lookup table used to sample postal codes for a city, so no calls to a geocoding API are needed. `DATABASE_URL` is where each city's fetched weather is upserted (see below); the two can point at different databases.

## Usage

Run the interactive CLI and answer the prompts:

```bash
python weather_app.py
```

```
Canadian Current Weather

Which province do you live in? (name or abbreviation, e.g. Ontario or ON): Ontario
Which city would you like the weather for? Toronto
How many postal codes would you like to sample? (1-49): 15

Fetching current weather for Toronto, Ontario...
...
Toronto, Ontario: avg 21.3C across 15 postal codes sampled
Saved to data/uploads/Ontario_Toronto.csv
Uploaded to PostgreSQL (uploads.on_toronto)
```

The valid range shown in that last prompt (`1-49` above) is however many postal codes that city actually has — looked up right after you pick a province and city, via `count_postal_codes_for_city`. Entering a number larger than that range — however large — isn't rejected, it's simply capped to the city's total.

Or call the pipeline directly from Python:

```python
from weather_pipeline import weather_info, count_postal_codes_for_city

count_postal_codes_for_city("Ontario", "Toronto")  # -> 49, the valid range's upper bound
current = weather_info("Ontario", "Toronto", n_postal_codes=30)
```

This returns a DataFrame (`current`) with **one row per sampled postal code**, not aggregated into a city-wide figure. `n_postal_codes` defaults to `POSTAL_CODES_PER_CITY` (15) and is capped to the city's actual postal code count if set higher. By default the result is also saved to `data/uploads/<province>_<city>.csv`.

`province_name` accepts either a full province name (`"Ontario"`) or its two-letter abbreviation (`"ON"`), case-insensitive.

### PostgreSQL upload

Each city gets its own table, named from the province abbreviation and city (see `city_table_name`), e.g. `uploads.on_toronto` for Ontario/Toronto or `uploads.bc_vancouver` for British Columbia/Vancouver:

```python
from weather_pipeline import weather_info

current = weather_info("Ontario", "Toronto", save_to_db=True)
```

The table is created if it doesn't exist yet, and rows are upserted keyed on `(postal_code, date)`, so re-running the same city/day updates in place instead of duplicating rows. Engineered columns beyond the fixed raw schema (e.g. a new `weather_main_<category>`) are added on the fly with `ALTER TABLE ADD COLUMN IF NOT EXISTS`.

### Available provinces and cities

Any city/region in the lookup table can be requested — this covers all 13 Canadian provinces/territories. Note that `mban_db.uploads.ca_postal_codes` groups postal codes by broader region rather than by individual municipality, so the counts below are lower than a per-municipality city list would be:

| Province | Abbr. | Regions |
|---|---|---|
| Alberta | AB | 19 |
| British Columbia | BC | 29 |
| Manitoba | MB | 23 |
| New Brunswick | NB | 15 |
| Newfoundland and Labrador | NL | 11 |
| Nova Scotia | NS | 18 |
| Northwest Territories | NT | 6 |
| Nunavut | NU | 3 |
| Ontario | ON | 49 |
| Prince Edward Island | PE | 3 |
| Quebec | QC | 17 |
| Saskatchewan | SK | 18 |
| Yukon | YT | 1 |

The full list of city names for every province is generated in [`data/available_locations.md`](data/available_locations.md). Regenerate it after `mban_db.uploads.ca_postal_codes` is refreshed with:

```bash
python -c "from weather_pipeline import write_available_locations_doc; write_available_locations_doc()"
```

Run the pipeline module directly for a quick example against Toronto:

```bash
python weather_pipeline.py
```

## Data layout

The postal code lookup table lives in `mban_db.uploads.ca_postal_codes` (PostgreSQL), not in the repo.

```
data/
  available_locations.md          # generated: every province and city in the lookup table (tracked in git)
  uploads/                        # final per-city output CSVs
```

`data/` is gitignored (it holds local cache and per-city output) except for `data/available_locations.md`, which is generated documentation and is tracked.
