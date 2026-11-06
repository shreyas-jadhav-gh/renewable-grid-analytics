-- 005_raw_weather.sql
-- Raw Open-Meteo historical weather (ERA5): hourly values at the proxy points of config/zones.yaml, plus a
-- small table that records which model grid cell each point was answered from.
--
-- Applied as grid_pipeline (the owner of schema raw) through pipelines.common.db.apply_sql_file.
-- Safe to re-run.
--
-- Raw convention, same as every other raw table: a value the API did not publish has NO row, and `value`
-- is NOT NULL. The saved JSON file keeps the nulls exactly as received.
--
-- Values are stored as returned, in the unit the API names (no conversion, no shifting). Which variables
-- are instantaneous and which cover the PRECEDING hour is documented in docs/data_dictionary.md.

CREATE TABLE IF NOT EXISTS raw.weather_hourly (
    utc_timestamp  timestamptz      NOT NULL,   -- the API's hourly timestamp, as returned (timezone=GMT), UTC
    zone_id        text             NOT NULL,   -- id from config/zones.yaml (DE, DK_1, IT_NORD, NO_2)
    point_id       text             NOT NULL,   -- weather_points.point_id of that zone
    variable       text             NOT NULL,   -- temperature_2m | wind_speed_100m | shortwave_radiation | cloud_cover | precipitation
    value          double precision NOT NULL,
    unit           text             NOT NULL,   -- read from the response (hourly_units): °C, m/s, W/m², percent sign, mm
    model          text             NOT NULL,   -- the weather model requested, e.g. era5
    source_file    text             NOT NULL,   -- raw JSON path relative to the repo root
    loaded_at      timestamptz      NOT NULL,
    PRIMARY KEY (zone_id, point_id, variable, utc_timestamp)
);

-- One row per (zone, point, model): where the point was requested and which grid cell answered.
-- The loader upserts it on every request and fails the chunk if the returned cell ever changes.
CREATE TABLE IF NOT EXISTS raw.weather_points (
    zone_id         text             NOT NULL,
    point_id        text             NOT NULL,
    model           text             NOT NULL,
    requested_lat   double precision NOT NULL,   -- from zones.yaml
    requested_lon   double precision NOT NULL,
    grid_latitude   double precision NOT NULL,   -- the grid cell centre the API actually answered from
    grid_longitude  double precision NOT NULL,
    elevation       double precision NOT NULL,   -- metres, of that grid cell
    first_seen      timestamptz      NOT NULL,
    last_seen       timestamptz      NOT NULL,
    PRIMARY KEY (zone_id, point_id, model)
);
