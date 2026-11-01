-- 002_raw_opsd.sql
-- Raw copy of the selected OPSD hourly series, one row per (hour, zone, measure).
--
-- Applied as grid_pipeline (the owner of schema raw) by pipelines.ingestion.opsd_loader through
-- pipelines.common.db.apply_sql_file. Safe to re-run.
--
-- Values are stored exactly as in the OPSD file: no filling, no cleaning. Empty cells have no row.
-- source_column records the exact OPSD column, so e.g. NO_2 wind is visibly onshore-only.

CREATE TABLE IF NOT EXISTS raw.opsd_hourly (
    utc_timestamp  timestamptz      NOT NULL,   -- start of the hour, UTC
    zone_id        text             NOT NULL,   -- id from config/zones.yaml
    measure        text             NOT NULL,   -- price_day_ahead | load_actual | wind_generation | solar_generation
    value          double precision NOT NULL,
    source_column  text             NOT NULL,   -- exact OPSD column name
    loaded_at      timestamptz      NOT NULL,   -- when the loader wrote this row
    PRIMARY KEY (utc_timestamp, zone_id, measure)
);
