-- Postal codes for a given province/city, ordered for even geographic
-- sampling. Params (in order): province (full name), city.
SELECT postal_code, region AS city, latitude AS lat, longitude AS lon
FROM {table}
WHERE lower(replace(province, '&', 'and')) = lower(%s)
  AND lower(region) = lower(%s)
ORDER BY postal_code
