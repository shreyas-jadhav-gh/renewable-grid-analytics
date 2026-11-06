-- 008_clean_zone_hourly.sql
-- Clean layer, part A: one row per zone and UTC hour, with price, load, solar, wind, their day-ahead
-- forecasts and zone-mean weather, plus a "was this value interpolated" flag for every value column.
--
-- Applied as grid_pipeline (the owner of schema clean) through pipelines.common.db.apply_sql_file.
-- Safe to re-run. Built by python -m pipelines.processing.clean_zone_hourly: Spark writes to
-- clean.zone_hourly_staging, then ONE transaction replaces clean.zone_hourly from it.
-- (No percent signs in this file: the database driver would read them as parameters.)
--
-- NULL means "no value": the hour is missing at the source, incomplete (the intervals do not add up to 60
-- minutes), a gap longer than the fill limit, or not published yet. Filled values are the exception: a
-- value interpolated over an interior gap of at most 2 hours has <column>_filled = true.
-- Units: prices EUR/MWh, power MW, temperature degC, wind speed m/s, radiation W/m2, cloud cover percent, rain mm.

CREATE TABLE IF NOT EXISTS clean.zone_hourly (
    zone_id                     text             NOT NULL,   -- id from config/zones.yaml
    utc_timestamp               timestamptz      NOT NULL,   -- start of the hour, UTC

    price_eur_mwh               double precision,            -- day-ahead price of the hour (EUR/MWh); GB: currency unconfirmed
    price_source                text             NOT NULL,   -- OPSD | API: which source the rule uses for this hour (also where the price is NULL)
    price_area                  text             NOT NULL,   -- DE_AT_LU | DE_LU for Germany by the config window, else the zone id
    price_mtu_minutes           smallint,                    -- 60 or 15: resolution of the source values (15 if an hour mixes); NULL if no price or filled

    load_actual_mw              double precision,
    load_forecast_da_mw         double precision,
    solar_actual_mw             double precision,
    solar_forecast_da_mw        double precision,
    wind_onshore_actual_mw      double precision,
    wind_onshore_forecast_da_mw double precision,
    wind_offshore_actual_mw     double precision,
    wind_offshore_forecast_da_mw double precision,
    wind_total_actual_mw        double precision,            -- onshore + offshore of the types the zone has (config clean.wind_types)
    wind_total_forecast_da_mw   double precision,

    temperature_2m_c            double precision,            -- zone mean of 3 points; mean of the raw values at T and T+1h
    wind_speed_100m_ms          double precision,            -- same rule as temperature
    shortwave_radiation_wm2     double precision,            -- zone mean; raw value at T+1h (the source value covers the hour BEFORE its stamp)
    cloud_cover_pct             double precision,            -- same rule as temperature
    precipitation_mm            double precision,            -- zone mean; raw value at T+1h (sum of the hour before its stamp)

    price_eur_mwh_filled               boolean NOT NULL DEFAULT false,
    load_actual_mw_filled              boolean NOT NULL DEFAULT false,
    load_forecast_da_mw_filled         boolean NOT NULL DEFAULT false,
    solar_actual_mw_filled             boolean NOT NULL DEFAULT false,
    solar_forecast_da_mw_filled        boolean NOT NULL DEFAULT false,
    wind_onshore_actual_mw_filled      boolean NOT NULL DEFAULT false,
    wind_onshore_forecast_da_mw_filled boolean NOT NULL DEFAULT false,
    wind_offshore_actual_mw_filled     boolean NOT NULL DEFAULT false,
    wind_offshore_forecast_da_mw_filled boolean NOT NULL DEFAULT false,
    wind_total_actual_mw_filled        boolean NOT NULL DEFAULT false,   -- true if any of its parts was filled
    wind_total_forecast_da_mw_filled   boolean NOT NULL DEFAULT false,
    temperature_2m_c_filled            boolean NOT NULL DEFAULT false,
    wind_speed_100m_ms_filled          boolean NOT NULL DEFAULT false,
    shortwave_radiation_wm2_filled     boolean NOT NULL DEFAULT false,
    cloud_cover_pct_filled             boolean NOT NULL DEFAULT false,
    precipitation_mm_filled            boolean NOT NULL DEFAULT false,

    built_at                    timestamptz      NOT NULL,   -- start of the build that wrote this row
    PRIMARY KEY (zone_id, utc_timestamp)
);

-- Spark writes here first; the build then swaps it into clean.zone_hourly in one transaction.
CREATE TABLE IF NOT EXISTS clean.zone_hourly_staging (LIKE clean.zone_hourly INCLUDING ALL);
