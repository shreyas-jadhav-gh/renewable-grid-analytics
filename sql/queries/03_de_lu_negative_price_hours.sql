-- 03_de_lu_negative_price_hours.sql
-- German bidding zone DE_LU: number of hours with a negative day-ahead price, per UTC year.
-- Read-only. DE_LU exists from 2018-09-30 22:00 UTC; before that Germany was DE_AT_LU, so 2018 is partial.
-- Prices are hourly until 2025-09-30 22:00 UTC and 15-minute after. 15-minute prices are averaged to
-- an hourly mean here, and only complete hours are used (4 quarter-hours, or 1 hourly value), so the
-- count is comparable across the change. Negative = hourly mean below 0 (zero is not negative).
-- Negative prices are never dropped; this only counts them.

WITH hourly AS (
    SELECT date_trunc('hour', utc_timestamp) AS hour_ts,
           avg(value)                        AS price,
           count(*)                          AS slots,
           max(resolution_minutes)           AS res
    FROM raw.entsoe_day_ahead_prices
    WHERE area = 'DE_LU'
    GROUP BY 1
)
SELECT extract(year FROM hour_ts)::int                    AS year,
       count(*)                                           AS complete_hours,
       count(*) FILTER (WHERE price < 0)                  AS negative_hours,
       round((100.0 * count(*) FILTER (WHERE price < 0) / count(*))::numeric, 2) AS negative_pct,
       count(*) FILTER (WHERE price <= -100)              AS deep_negative_hours,
       round(min(price)::numeric, 2)                      AS min_price_eur_mwh
FROM hourly
WHERE slots = 60 / res
GROUP BY 1
ORDER BY 1;
