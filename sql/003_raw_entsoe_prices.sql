-- 003_raw_entsoe_prices.sql
-- Raw ENTSO-E day-ahead prices, one row per (zone, area, interval start, resolution, series).
--
-- Applied as grid_pipeline (the owner of schema raw) through pipelines.common.db.apply_sql_file.
-- Safe to re-run.
--
-- Values are stored as published: no averaging of 15-minute prices, no filling (except the
-- ENTSO-E curveType A03 rule "a missing position repeats the previous value", applied by the parser).

CREATE TABLE IF NOT EXISTS raw.entsoe_day_ahead_prices (
    utc_timestamp       timestamptz      NOT NULL,   -- start of the interval, UTC
    zone_id             text             NOT NULL,   -- id from config/zones.yaml (DE, DK_1, ...)
    area                text             NOT NULL,   -- entsoe-py Area name: DE_AT_LU | DE_LU | DK_1 | IT_NORD | NO_2
    resolution_minutes  smallint         NOT NULL,   -- 60 or 15, as published in the document
    series_key          text             NOT NULL,   -- what defines the series: businessType|contract|sequence|currency|unit|curveType
    value               double precision NOT NULL,
    currency            text             NOT NULL,   -- read from the document (currency_Unit.name)
    source_file         text             NOT NULL,   -- raw XML path relative to the repo root
    loaded_at           timestamptz      NOT NULL,
    -- series_key is part of the key so two parallel series for one interval can never merge silently.
    PRIMARY KEY (zone_id, area, utc_timestamp, resolution_minutes, series_key)
);

-- Replace-per-area-and-month deletes and per-month row counts filter on these two columns.
-- Guarded by a catalog check so a run that changes nothing takes no lock on the table (a reader must never make an hourly run wait).
DO $$
BEGIN
    IF to_regclass('raw.entsoe_day_ahead_prices_area_ts_idx') IS NULL THEN
        CREATE INDEX IF NOT EXISTS entsoe_day_ahead_prices_area_ts_idx
            ON raw.entsoe_day_ahead_prices (area, utc_timestamp);
    END IF;
END
$$;
