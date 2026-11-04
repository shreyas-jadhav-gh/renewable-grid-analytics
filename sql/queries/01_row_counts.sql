-- 01_row_counts.sql
-- Row counts per raw table and zone, with the first and last interval start (UTC).
-- Read-only. Why: a quick "is everything loaded and how much" check after any load.
-- Note: entsoe_* tables hold native-resolution rows (15 or 60 min), so rows are slots, not hours.

SELECT 'raw.opsd_hourly' AS table_name, zone_id, count(*) AS row_count,
       min(utc_timestamp) AS first_ts, max(utc_timestamp) AS last_ts
FROM raw.opsd_hourly
GROUP BY zone_id

UNION ALL
SELECT 'raw.entsoe_day_ahead_prices', zone_id, count(*), min(utc_timestamp), max(utc_timestamp)
FROM raw.entsoe_day_ahead_prices
GROUP BY zone_id

UNION ALL
SELECT 'raw.entsoe_quantities', zone_id, count(*), min(utc_timestamp), max(utc_timestamp)
FROM raw.entsoe_quantities
GROUP BY zone_id

ORDER BY table_name, zone_id;
