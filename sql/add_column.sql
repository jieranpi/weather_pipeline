-- Adds a column for engineered/one-hot fields not in create_weather_table.sql
-- (e.g. weather_main_<category>), which vary by call.
ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {col} {type}
