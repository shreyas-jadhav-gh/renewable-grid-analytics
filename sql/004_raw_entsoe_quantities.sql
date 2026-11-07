-- 004_raw_entsoe_quantities.sql
-- Raw ENTSO-E actual load, actual generation by type, and day-ahead forecasts of load, wind and solar,
-- one row per (zone, area, measure, production type, interval start, resolution, series).
--
-- Applied as grid_pipeline (the owner of schema raw) through pipelines.common.db.apply_sql_file.
-- Safe to re-run.
--
-- Values are stored as published, in the native resolution of each series (15 or 60 minutes, per row):
-- no averaging, no summing (onshore + offshore wind is summed later, in the clean layer), no filling
-- (except the ENTSO-E curveType A03 rule "a missing position repeats the previous value", applied by the
-- parser). Every value is MW (ENTSO-E writes the unit as MAW).

CREATE TABLE IF NOT EXISTS raw.entsoe_quantities (
    utc_timestamp       timestamptz      NOT NULL,   -- start of the interval, UTC
    zone_id             text             NOT NULL,   -- id from config/zones.yaml (DE, DK_1, ...)
    area                text             NOT NULL,   -- entsoe-py Area name used for the request: DE | DK_1 | IT_NORD | NO_2
    measure             text             NOT NULL,   -- load_actual | load_forecast_da | generation_actual | generation_forecast_da
    psr_type            text             NOT NULL,   -- B16 solar | B18 wind offshore | B19 wind onshore; '-' for load
    resolution_minutes  smallint         NOT NULL,   -- 60 or 15, as published in the document
    series_key          text             NOT NULL,   -- what defines the series: documentType|processType|businessType|psrType|direction|domain|curveType|unit
    value               double precision NOT NULL,
    unit                text             NOT NULL,   -- read from the document (quantity_Measure_Unit.name), normally MAW
    source_file         text             NOT NULL,   -- raw XML path relative to the repo root
    loaded_at           timestamptz      NOT NULL,
    -- measure, psr_type and series_key are part of the key so two different series can never merge silently.
    PRIMARY KEY (zone_id, area, measure, psr_type, utc_timestamp, resolution_minutes, series_key)
);

-- Replace-per-chunk deletes and per-month row counts filter on these columns.
-- Guarded by a catalog check so a run that changes nothing takes no lock on the table (a reader must never make an hourly run wait).
DO $$
BEGIN
    IF to_regclass('raw.entsoe_quantities_area_measure_ts_idx') IS NULL THEN
        CREATE INDEX IF NOT EXISTS entsoe_quantities_area_measure_ts_idx
            ON raw.entsoe_quantities (area, measure, psr_type, utc_timestamp);
    END IF;
END
$$;
