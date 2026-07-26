-- Count of postal codes available for a given province/city, so callers
-- can show a valid range before asking how many to sample.
-- Params (in order): province (full name), city.
SELECT COUNT(*) AS n
FROM {table}
WHERE lower(replace(province, '&', 'and')) = lower(%s)
  AND lower(region) = lower(%s)
