-- Every distinct province/city pair, for regenerating
-- data/available_locations.md.
SELECT DISTINCT province, region AS city FROM {table}
