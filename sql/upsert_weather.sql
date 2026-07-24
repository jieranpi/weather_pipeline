-- Upsert keyed on (postal_code, date); rows for a postal code/date already
-- in the table are updated in place, everything else is inserted.
INSERT INTO {table} ({cols}) VALUES %s
ON CONFLICT (postal_code, date) DO UPDATE SET {updates}
