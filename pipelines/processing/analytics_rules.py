"""Spark rules of the analytics layer (part C): derived hourly fields and the daily, monthly and yearly KPIs.

One function per metric, each working on a Spark DataFrame, so every rule can be tested on a tiny made-up frame
(tests/test_analytics_rules_spark.py). The build (build_analytics.py) only reads, calls these and writes.

Conventions
- Storage is UTC. "Local" fields use the zone's time zone (zones.yaml `timezone`) because day-ahead auctions sell LOCAL delivery
  days; a summer-time day has 23 or 25 hours.
- KPI hours = hours WITHOUT an error-severity quality flag. Every KPI uses `k_*` columns, which are the plain value or NULL on an
  excluded hour. Filled values count (they are marked in the clean layer). Nothing is deleted from the hourly table.
- NULL means "no value / not checked", never zero or false.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from pipelines.common.config import AnalyticsConfig, ZonesConfig

# Column order and Spark types of the four tables = sql/010_analytics.sql (names must match; Spark appends by name).
HOURLY_TYPES: dict[str, str] = {
    "zone_id": "string", "utc_timestamp": "timestamp", "hour_utc": "smallint", "local_date": "date", "local_hour": "smallint",
    "local_weekday": "smallint", "local_month": "smallint", "local_year": "smallint",
    "price_eur_mwh": "double", "price_area": "string", "price_mtu_minutes": "smallint",
    "load_actual_mw": "double", "load_forecast_da_mw": "double", "wind_total_actual_mw": "double", "wind_total_forecast_da_mw": "double",
    "solar_actual_mw": "double", "solar_forecast_da_mw": "double",
    "residual_load_mw": "double", "vre_share": "double", "share_band": "smallint", "is_negative": "boolean", "is_deep_negative": "boolean",
    "has_error_flag": "boolean", "has_warning_flag": "boolean", "is_anomaly": "boolean", "built_at": "timestamp",
}
DAILY_TYPES: dict[str, str] = {
    "zone_id": "string", "local_date": "date", "day_start_utc": "timestamp", "hours_in_day": "smallint", "hours_in_timeline": "smallint",
    "hours_with_price": "smallint", "hours_excluded_error": "smallint",
    "price_mean_eur_mwh": "double", "price_min_eur_mwh": "double", "price_max_eur_mwh": "double", "daily_volatility": "double",
    "negative_hours": "smallint", "deep_negative_hours": "smallint", "vre_share_mean": "double", "residual_load_mean_mw": "double",
    "built_at": "timestamp",
}
_PERIOD_COMMON: dict[str, str] = {
    "period_start_utc": "timestamp", "days_in_timeline": "smallint", "hours_in_timeline": "int", "hours_with_price": "int",
    "hours_excluded_error": "int", "hours_with_wind": "int", "hours_with_solar": "int", "hours_with_vre_share": "int",
    "price_mean_eur_mwh": "double", "daily_volatility_mean": "double", "days_with_volatility": "smallint",
    "negative_hours": "int", "deep_negative_hours": "int", "vre_share_mean": "double",
    "value_factor_wind": "double", "value_factor_wind_hours": "int", "value_factor_wind_mean_price_eur_mwh": "double", "value_factor_wind_unstable": "boolean",
    "value_factor_solar": "double", "value_factor_solar_hours": "int", "value_factor_solar_mean_price_eur_mwh": "double", "value_factor_solar_unstable": "boolean",
    "built_at": "timestamp",
}
MONTHLY_TYPES: dict[str, str] = {"zone_id": "string", "local_year": "smallint", "local_month": "smallint", **_PERIOD_COMMON}
YEARLY_TYPES: dict[str, str] = {"zone_id": "string", "local_year": "smallint", **_PERIOD_COMMON}

# clean.zone_hourly columns the hourly table is built from
CLEAN_INPUT_COLUMNS = (
    "zone_id", "utc_timestamp", "price_eur_mwh", "price_area", "price_mtu_minutes", "load_actual_mw", "load_forecast_da_mw",
    "wind_total_actual_mw", "wind_total_forecast_da_mw", "solar_actual_mw", "solar_forecast_da_mw",
)
TECHNOLOGY_COLUMN = {"wind": "wind_total_actual_mw", "solar": "solar_actual_mw"}


def select_typed(df: DataFrame, types: dict[str, str]) -> DataFrame:
    """The columns of a table in its DDL order, each cast to its table type."""
    return df.select(*[F.col(name).cast(kind).alias(name) for name, kind in types.items()])


# --- zone settings as a small frame ---------------------------------------------------------------------


def zone_info_frame(spark, cfg: ZonesConfig) -> DataFrame:
    """(zone_id, tz, has_solar): the local time zone, and whether the zone has a solar series at all.

    NO_2 has no solar series (config `clean.solar_types` is empty): its solar counts as 0 in residual load and vre_share. A zone
    WITHOUT a clean block (GB_GBN) takes its solar from OPSD, so it has solar.
    """
    rows = [(z.id, z.timezone, z.clean is None or bool(z.clean.solar_types)) for z in cfg.zones]
    return spark.createDataFrame(rows, "zone_id string, tz string, has_solar boolean")


# --- hourly table ---------------------------------------------------------------------------------------


def add_calendar(df: DataFrame, zone_info: DataFrame) -> DataFrame:
    """hour_utc plus the local date, hour, ISO weekday (1 = Monday), month and year; keeps `tz` and `has_solar` for later steps.

    A local hour is not unique on the day summer time ends (the 02:00 hour occurs twice); the UTC timestamp is the key.
    """
    local = F.from_utc_timestamp("utc_timestamp", F.col("tz"))
    return (
        df.join(F.broadcast(zone_info), "zone_id", "left")
        .withColumn("hour_utc", F.hour("utc_timestamp"))
        .withColumn("_local", local)
        .withColumn("local_date", F.to_date("_local"))
        .withColumn("local_hour", F.hour("_local"))
        .withColumn("local_weekday", F.expr("weekday(local_date) + 1"))
        .withColumn("local_month", F.month("local_date"))
        .withColumn("local_year", F.year("local_date"))
        .drop("_local")
    )


def add_derived(df: DataFrame, deep_negative_eur_mwh: float) -> DataFrame:
    """residual_load_mw, vre_share, is_negative, is_deep_negative (needs `has_solar` from add_calendar).

    Zone without a solar series: solar counts as 0. Zone with one: a missing solar hour makes both fields NULL (no silent zero).
    vre_share is not capped (DK_1 can exceed 1) and is NULL unless load is positive.
    """
    solar = F.when(F.col("has_solar"), F.col("solar_actual_mw")).otherwise(F.lit(0.0))
    wind = F.col("wind_total_actual_mw")
    load = F.col("load_actual_mw")
    price = F.col("price_eur_mwh")
    return (
        df.withColumn("residual_load_mw", load - wind - solar)
        .withColumn("vre_share", F.when(load > 0, (wind + solar) / load))
        .withColumn("is_negative", F.when(price.isNotNull(), price < 0))
        .withColumn("is_deep_negative", F.when(price.isNotNull(), price <= F.lit(deep_negative_eur_mwh)))
    )


def add_share_band(df: DataFrame) -> DataFrame:
    """share_band 1 to 10: decile of vre_share within each zone over the whole frame.

    band = least(10, ceil(10 * cume_dist)) among the hours that HAVE a vre_share. cume_dist (not ntile) so equal shares always get
    the same band; ntile splits ties arbitrarily and would not be reproducible. Hours without a share get NULL.
    """
    window = Window.partitionBy("zone_id").orderBy("vre_share")
    bands = (
        df.filter(F.col("vre_share").isNotNull())
        .select("zone_id", "utc_timestamp", F.least(F.lit(10), F.ceil(F.cume_dist().over(window) * 10)).alias("share_band"))
    )
    return df.join(bands, ["zone_id", "utc_timestamp"], "left")


def add_quality_columns(df: DataFrame, flag_hours: DataFrame, scores: DataFrame) -> DataFrame:
    """has_error_flag, has_warning_flag (any flag row of that severity for the hour) and is_anomaly (NULL = hour not scored).

    `flag_hours`: (zone_id, utc_timestamp, severity), duplicates allowed. `scores`: (zone_id, utc_timestamp, is_anomaly).
    """
    kinds = flag_hours.select("zone_id", "utc_timestamp", "severity").distinct()
    err = kinds.filter(F.col("severity") == "error").select("zone_id", "utc_timestamp", F.lit(True).alias("has_error_flag"))
    warn = kinds.filter(F.col("severity") == "warning").select("zone_id", "utc_timestamp", F.lit(True).alias("has_warning_flag"))
    return (
        df.join(err, ["zone_id", "utc_timestamp"], "left")
        .join(warn, ["zone_id", "utc_timestamp"], "left")
        .join(scores.select("zone_id", "utc_timestamp", "is_anomaly"), ["zone_id", "utc_timestamp"], "left")
        .withColumn("has_error_flag", F.coalesce("has_error_flag", F.lit(False)))
        .withColumn("has_warning_flag", F.coalesce("has_warning_flag", F.lit(False)))
    )


def build_hourly(clean: DataFrame, flag_hours: DataFrame, scores: DataFrame, zone_info: DataFrame, analytics: AnalyticsConfig, built_at) -> DataFrame:
    """The whole hourly table, helper columns (`tz`, `has_solar`) still attached; use hourly_output() to cut it to the table."""
    df = add_calendar(clean.select(*CLEAN_INPUT_COLUMNS), zone_info)
    df = add_derived(df, analytics.deep_negative_eur_mwh)
    df = add_share_band(df)
    df = add_quality_columns(df, flag_hours, scores)
    return df.withColumn("built_at", F.lit(built_at))


def hourly_output(df: DataFrame) -> DataFrame:
    """Cut to the columns and types of analytics.zone_hourly."""
    return select_typed(df, HOURLY_TYPES)


# --- KPI helpers ----------------------------------------------------------------------------------------


def add_kpi_columns(df: DataFrame) -> DataFrame:
    """k_* columns: the value on a KPI hour (no error flag), NULL on an excluded hour. Every KPI aggregates these."""
    ok = ~F.col("has_error_flag")
    out = df
    for name, source in (
        ("k_price", "price_eur_mwh"), ("k_wind", "wind_total_actual_mw"), ("k_solar", "solar_actual_mw"),
        ("k_vre", "vre_share"), ("k_resid", "residual_load_mw"),
    ):
        out = out.withColumn(name, F.when(ok, F.col(source)))
    return out.withColumn("k_neg", F.when(ok, F.col("is_negative"))).withColumn("k_deep", F.when(ok, F.col("is_deep_negative")))


def exclusion_counts(df: DataFrame) -> DataFrame:
    """Per zone: how many hours each exclusion removed (hours, hours without a price, error-flagged hours, of those with a price)."""
    return df.groupBy("zone_id").agg(
        F.count("*").alias("hours"),
        F.count(F.when(F.col("price_eur_mwh").isNull(), 1)).alias("price_null_hours"),
        F.count(F.when(F.col("has_error_flag"), 1)).alias("error_flag_hours"),
        F.count(F.when(F.col("has_error_flag") & F.col("price_eur_mwh").isNotNull(), 1)).alias("error_flag_hours_with_price"),
    ).orderBy("zone_id")


def _value_factor_aggregates() -> list[Column]:
    """Aggregates behind the value factors: over KPI hours where price AND generation exist, for wind and solar."""
    out: list[Column] = []
    for tech in ("wind", "solar"):
        gen = F.col(f"k_{tech}")
        both = F.col("k_price").isNotNull() & gen.isNotNull()
        out += [
            F.sum(F.when(both, F.col("k_price") * gen)).alias(f"_{tech}_pg"),
            F.sum(F.when(both, gen)).alias(f"_{tech}_g"),
            F.sum(F.when(both, F.col("k_price"))).alias(f"_{tech}_p"),
            F.count(F.when(both, 1)).alias(f"_{tech}_n"),
        ]
    return out


def _value_factor_columns(df: DataFrame, value_factor_zones: dict[str, Sequence[str]], unstable_eur_mwh: float) -> DataFrame:
    """Turn the sums into value_factor_<tech>, _hours, _mean_price_eur_mwh, _unstable; NULL where the technology is not material.

    value factor = (generation-weighted mean price) / (time-weighted mean price), both over the same hours. It is also NULL when
    there are no such hours or the generation sums to 0. `_unstable` is true when |mean price| < the threshold (ratio unreliable).
    """
    out = df
    for tech in ("wind", "solar"):
        material = F.col("zone_id").isin([z for z, techs in value_factor_zones.items() if tech in techs])
        mean_price = F.col(f"_{tech}_p") / F.col(f"_{tech}_n")
        weighted = F.col(f"_{tech}_pg") / F.col(f"_{tech}_g")
        ok = material & (F.col(f"_{tech}_n") > 0) & (F.col(f"_{tech}_g") > 0)
        out = (
            out.withColumn(f"value_factor_{tech}", F.when(ok & (mean_price != 0), weighted / mean_price))
            .withColumn(f"value_factor_{tech}_hours", F.when(material, F.col(f"_{tech}_n")))
            .withColumn(f"value_factor_{tech}_mean_price_eur_mwh", F.when(material & (F.col(f"_{tech}_n") > 0), mean_price))
            .withColumn(f"value_factor_{tech}_unstable", F.when(ok, F.abs(mean_price) < F.lit(unstable_eur_mwh)))
            .drop(f"_{tech}_pg", f"_{tech}_g", f"_{tech}_p", f"_{tech}_n")
        )
    return out


# --- daily table ----------------------------------------------------------------------------------------


def daily_metrics(hourly: DataFrame, analytics: AnalyticsConfig, built_at) -> DataFrame:
    """analytics.zone_daily: one row per zone and LOCAL delivery day. `hourly` has the KPI columns and `tz` (add_kpi_columns).

    hours_in_day is the real length of the local day (23, 24 or 25) from the time-zone rules: the difference between the UTC
    instants of two local midnights. hours_in_timeline counts the hours the zone's timeline has inside that day (less on the first
    and last day). daily_volatility is the SAMPLE standard deviation of the day's KPI prices, NULL with fewer than
    min_hours_for_daily_volatility price hours.
    """
    daily = hourly.groupBy("zone_id", "local_date", "tz").agg(
        F.count("*").alias("hours_in_timeline"),
        F.count("k_price").alias("hours_with_price"),
        F.count(F.when(F.col("has_error_flag"), 1)).alias("hours_excluded_error"),
        F.avg("k_price").alias("price_mean_eur_mwh"),
        F.min("k_price").alias("price_min_eur_mwh"),
        F.max("k_price").alias("price_max_eur_mwh"),
        F.stddev_samp("k_price").alias("_std"),
        F.count(F.when(F.col("k_neg"), 1)).alias("negative_hours"),
        F.count(F.when(F.col("k_deep"), 1)).alias("deep_negative_hours"),
        F.avg("k_vre").alias("vre_share_mean"),
        F.avg("k_resid").alias("residual_load_mean_mw"),
    )
    start = F.to_utc_timestamp(F.col("local_date").cast("timestamp"), F.col("tz"))
    following = F.to_utc_timestamp(F.date_add("local_date", 1).cast("timestamp"), F.col("tz"))
    return (
        daily.withColumn("day_start_utc", start)
        .withColumn("hours_in_day", (following.cast("long") - start.cast("long")) / 3600)
        .withColumn("daily_volatility", F.when(F.col("hours_with_price") >= analytics.min_hours_for_daily_volatility, F.col("_std")))
        .withColumn("built_at", F.lit(built_at))
        .drop("_std")
    )


def daily_output(daily: DataFrame) -> DataFrame:
    return select_typed(daily, DAILY_TYPES)


# --- monthly and yearly tables --------------------------------------------------------------------------


def period_metrics(
    hourly: DataFrame, daily: DataFrame, keys: Sequence[str], analytics: AnalyticsConfig,
    value_factor_zones: dict[str, Sequence[str]], built_at,
) -> DataFrame:
    """KPIs per zone and LOCAL period; `keys` = ["zone_id", "local_year", "local_month"] (monthly) or ["zone_id", "local_year"] (yearly).

    Built from the hourly rows: the time-weighted mean price is the mean over all KPI hours of the period, not a mean of daily means.
    The daily volatility columns are the only part taken from the daily table (mean of the days that have one).
    """
    hours = _hourly_period(hourly, keys)
    days = (
        daily.withColumn("local_year", F.year("local_date")).withColumn("local_month", F.month("local_date"))
        .groupBy(*keys).agg(
            F.count("*").alias("days_in_timeline"),
            F.min("day_start_utc").alias("period_start_utc"),
            F.avg("daily_volatility").alias("daily_volatility_mean"),
            F.count("daily_volatility").alias("days_with_volatility"),
        )
    )
    joined = hours.join(days, list(keys), "inner")
    out = _value_factor_columns(joined, value_factor_zones, analytics.unstable_mean_price_eur_mwh)
    return out.withColumn("built_at", F.lit(built_at))


def _hourly_period(hourly: DataFrame, keys: Sequence[str]) -> DataFrame:
    return hourly.groupBy(*keys).agg(
        F.count("*").alias("hours_in_timeline"),
        F.count("k_price").alias("hours_with_price"),
        F.count(F.when(F.col("has_error_flag"), 1)).alias("hours_excluded_error"),
        F.count("k_wind").alias("hours_with_wind"),
        F.count("k_solar").alias("hours_with_solar"),
        F.count("k_vre").alias("hours_with_vre_share"),
        F.avg("k_price").alias("price_mean_eur_mwh"),
        F.count(F.when(F.col("k_neg"), 1)).alias("negative_hours"),
        F.count(F.when(F.col("k_deep"), 1)).alias("deep_negative_hours"),
        F.avg("k_vre").alias("vre_share_mean"),
        *_value_factor_aggregates(),
    )


def monthly_output(df: DataFrame) -> DataFrame:
    return select_typed(df, MONTHLY_TYPES)


def yearly_output(df: DataFrame) -> DataFrame:
    return select_typed(df, YEARLY_TYPES)


MONTH_KEYS = ["zone_id", "local_year", "local_month"]
YEAR_KEYS = ["zone_id", "local_year"]
