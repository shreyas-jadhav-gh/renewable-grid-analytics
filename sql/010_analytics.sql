-- 010_analytics.sql
-- Analytics layer (part C): one hourly table with derived fields, and daily, monthly and yearly KPI tables per zone.
--
-- Applied as grid_pipeline (the owner of schema analytics) through pipelines.common.db.apply_sql_file. Safe to re-run.
-- Built by python -m pipelines.processing.build_analytics: Spark writes the four *_staging tables, then ONE transaction replaces
-- all four final tables from them. Inputs: clean.zone_hourly, clean.quality_flags, clean.anomaly_scores. Nothing here changes them.
-- (No percent signs in this file: the database driver would read them as parameters.)
--
-- Storage is UTC (timestamptz). "Local" columns are in the zone's own time zone (zones.yaml `timezone`), because day-ahead auctions
-- sell local delivery days (summer-time days have 23 or 25 hours).
-- Units: prices EUR/MWh (GB_GBN: currency unconfirmed, EUR or GBP; ratios such as value factors are not affected), power MW.
-- KPI hours = hours without an error-severity quality flag. NULL means "no value / not checked", never zero or false.

-- ---------------------------------------------------------------------------------------------------------------------
-- One row per zone and UTC hour (same rows as clean.zone_hourly).
CREATE TABLE IF NOT EXISTS analytics.zone_hourly (
    zone_id                    text             NOT NULL,   -- id from config/zones.yaml
    utc_timestamp              timestamptz      NOT NULL,   -- start of the hour, UTC
    hour_utc                   smallint         NOT NULL,   -- 0 to 23
    local_date                 date             NOT NULL,   -- local delivery day of the hour
    local_hour                 smallint         NOT NULL,   -- 0 to 23 in the zone's local time (a summer-time day repeats or skips one)
    local_weekday              smallint         NOT NULL,   -- ISO: 1 = Monday to 7 = Sunday, local
    local_month                smallint         NOT NULL,   -- 1 to 12, local
    local_year                 smallint         NOT NULL,   -- local

    price_eur_mwh              double precision,
    price_area                 text             NOT NULL,   -- DE_AT_LU | DE_LU for Germany (regime flag for the 2018 split), else the zone id
    price_mtu_minutes          smallint,                    -- 60 or 15: resolution of the source values before hourly averaging

    load_actual_mw             double precision,
    load_forecast_da_mw        double precision,
    wind_total_actual_mw       double precision,
    wind_total_forecast_da_mw  double precision,
    solar_actual_mw            double precision,            -- NULL in NO_2 (no solar series)
    solar_forecast_da_mw       double precision,

    residual_load_mw           double precision,            -- load - wind - solar; NO_2 (no solar series): load - wind
    vre_share                  double precision,            -- (wind + solar) / load, not capped (DK_1 can exceed 1); NULL if load is NULL or not positive
    share_band                 smallint,                    -- decile 1 to 10 of vre_share within the zone, over the full period at build time
    is_negative                boolean,                     -- price < 0; NULL if the price is NULL
    is_deep_negative           boolean,                     -- price <= global.analytics.deep_negative_eur_mwh (-100); NULL if the price is NULL

    has_error_flag             boolean          NOT NULL,   -- an error-severity row in clean.quality_flags for this hour (any column)
    has_warning_flag           boolean          NOT NULL,   -- a warning-severity row
    is_anomaly                 boolean,                     -- Isolation Forest, top share; NULL = the hour was not scored (a feature is missing)

    built_at                   timestamptz      NOT NULL,
    PRIMARY KEY (zone_id, utc_timestamp),
    CONSTRAINT zone_hourly_band_ck CHECK (share_band IS NULL OR share_band BETWEEN 1 AND 10)
);
CREATE TABLE IF NOT EXISTS analytics.zone_hourly_staging (LIKE analytics.zone_hourly INCLUDING ALL);

-- ---------------------------------------------------------------------------------------------------------------------
-- One row per zone and LOCAL delivery day.
CREATE TABLE IF NOT EXISTS analytics.zone_daily (
    zone_id                    text             NOT NULL,
    local_date                 date             NOT NULL,   -- local delivery day
    day_start_utc              timestamptz      NOT NULL,   -- local midnight of that day, in UTC
    hours_in_day               smallint         NOT NULL,   -- 23, 24 or 25 (summer-time change)
    hours_in_timeline          smallint         NOT NULL,   -- hours of the day inside the zone's timeline: less than hours_in_day on the first and last day
    hours_with_price           smallint         NOT NULL,   -- KPI hours with a price
    hours_excluded_error       smallint         NOT NULL,   -- hours of the day with an error-severity flag (left out of every KPI)

    price_mean_eur_mwh         double precision,            -- time-weighted: every KPI hour counts once
    price_min_eur_mwh          double precision,
    price_max_eur_mwh          double precision,
    daily_volatility           double precision,            -- sample standard deviation of the day's hourly prices; NULL below global.analytics.min_hours_for_daily_volatility price hours
    negative_hours             smallint         NOT NULL,   -- KPI hours with price < 0
    deep_negative_hours        smallint         NOT NULL,   -- KPI hours with price <= -100
    vre_share_mean             double precision,
    residual_load_mean_mw      double precision,

    built_at                   timestamptz      NOT NULL,
    PRIMARY KEY (zone_id, local_date)
);
CREATE TABLE IF NOT EXISTS analytics.zone_daily_staging (LIKE analytics.zone_daily INCLUDING ALL);

-- ---------------------------------------------------------------------------------------------------------------------
-- One row per zone and LOCAL month, and per zone and LOCAL year. Built from the hourly rows (not from the daily rows).
-- Value factor = (generation-weighted mean price) / (time-weighted mean price), both over the KPI hours where the price AND that
-- technology's generation exist. Only for the technologies in the zone's `analytics.value_factors`; otherwise NULL.
-- *_unstable = true when the mean price over those hours is closer to 0 than global.analytics.unstable_mean_price_eur_mwh (the ratio is then
-- unreliable; it is shown, not hidden).
CREATE TABLE IF NOT EXISTS analytics.zone_monthly (
    zone_id                    text             NOT NULL,
    local_year                 smallint         NOT NULL,
    local_month                smallint         NOT NULL,
    period_start_utc           timestamptz      NOT NULL,   -- local midnight of the first day, in UTC
    days_in_timeline           smallint         NOT NULL,   -- local days with at least one timeline hour
    hours_in_timeline          integer          NOT NULL,
    hours_with_price           integer          NOT NULL,   -- KPI hours with a price
    hours_excluded_error       integer          NOT NULL,
    hours_with_wind            integer          NOT NULL,   -- KPI hours with wind generation
    hours_with_solar           integer          NOT NULL,
    hours_with_vre_share       integer          NOT NULL,

    price_mean_eur_mwh         double precision,            -- time-weighted over KPI hours
    daily_volatility_mean      double precision,            -- mean of the daily volatilities of the period
    days_with_volatility       smallint         NOT NULL,   -- days that had a daily volatility
    negative_hours             integer          NOT NULL,
    deep_negative_hours        integer          NOT NULL,
    vre_share_mean             double precision,

    value_factor_wind          double precision,
    value_factor_wind_hours    integer,                     -- hours behind the ratio
    value_factor_wind_mean_price_eur_mwh double precision,  -- time-weighted mean price over those hours (the denominator)
    value_factor_wind_unstable boolean,
    value_factor_solar         double precision,
    value_factor_solar_hours   integer,
    value_factor_solar_mean_price_eur_mwh double precision,
    value_factor_solar_unstable boolean,

    built_at                   timestamptz      NOT NULL,
    PRIMARY KEY (zone_id, local_year, local_month)
);
CREATE TABLE IF NOT EXISTS analytics.zone_monthly_staging (LIKE analytics.zone_monthly INCLUDING ALL);

CREATE TABLE IF NOT EXISTS analytics.zone_yearly (
    zone_id                    text             NOT NULL,
    local_year                 smallint         NOT NULL,
    period_start_utc           timestamptz      NOT NULL,
    days_in_timeline           smallint         NOT NULL,
    hours_in_timeline          integer          NOT NULL,
    hours_with_price           integer          NOT NULL,
    hours_excluded_error       integer          NOT NULL,
    hours_with_wind            integer          NOT NULL,
    hours_with_solar           integer          NOT NULL,
    hours_with_vre_share       integer          NOT NULL,

    price_mean_eur_mwh         double precision,
    daily_volatility_mean      double precision,
    days_with_volatility       smallint         NOT NULL,
    negative_hours             integer          NOT NULL,
    deep_negative_hours        integer          NOT NULL,
    vre_share_mean             double precision,

    value_factor_wind          double precision,
    value_factor_wind_hours    integer,
    value_factor_wind_mean_price_eur_mwh double precision,
    value_factor_wind_unstable boolean,
    value_factor_solar         double precision,
    value_factor_solar_hours   integer,
    value_factor_solar_mean_price_eur_mwh double precision,
    value_factor_solar_unstable boolean,

    built_at                   timestamptz      NOT NULL,
    PRIMARY KEY (zone_id, local_year)
);
CREATE TABLE IF NOT EXISTS analytics.zone_yearly_staging (LIKE analytics.zone_yearly INCLUDING ALL);
