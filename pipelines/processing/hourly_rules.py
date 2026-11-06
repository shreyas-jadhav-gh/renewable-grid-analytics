"""The rules that turn raw series into clean.zone_hourly, one function per rule.

Spark functions take and return DataFrames so each rule can be tested on a handful of made-up rows
(tests/test_clean_rules_spark.py). The config-driven planning (which price source applies when, which
production type fills which column, how long each timeline is) is plain Python and tested without Spark.

All times are UTC. A "hour" is its start, like every other timestamp in the project.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from pipelines.common.config import Zone, ZonesConfig

# --- the table's columns ----------------------------------------------------------------------------

# Every value column of clean.zone_hourly, in table order. Each has a `<name>_filled` flag.
VALUE_COLUMNS: tuple[str, ...] = (
    "price_eur_mwh",
    "load_actual_mw", "load_forecast_da_mw",
    "solar_actual_mw", "solar_forecast_da_mw",
    "wind_onshore_actual_mw", "wind_onshore_forecast_da_mw",
    "wind_offshore_actual_mw", "wind_offshore_forecast_da_mw",
    "wind_total_actual_mw", "wind_total_forecast_da_mw",
    "temperature_2m_c", "wind_speed_100m_ms", "shortwave_radiation_wm2", "cloud_cover_pct", "precipitation_mm",
)
QUANTITY_COLUMNS = VALUE_COLUMNS[1:11]  # load, solar and wind columns (everything between the price and the weather)
WEATHER_COLUMNS = ("temperature_2m_c", "wind_speed_100m_ms", "shortwave_radiation_wm2", "cloud_cover_pct", "precipitation_mm")
FILLED = "_filled"
OUTPUT_COLUMNS: tuple[str, ...] = (
    "zone_id", "utc_timestamp", "price_eur_mwh", "price_source", "price_area", "price_mtu_minutes",
    *VALUE_COLUMNS[1:], *(c + FILLED for c in VALUE_COLUMNS), "built_at",
)

# production type -> (actual column, forecast column)
SOLAR_COLUMNS = ("solar_actual_mw", "solar_forecast_da_mw")
WIND_COLUMNS = {
    "B19": ("wind_onshore_actual_mw", "wind_onshore_forecast_da_mw"),
    "B18": ("wind_offshore_actual_mw", "wind_offshore_forecast_da_mw"),
}
# weather: raw variable -> clean column. 'preceding' variables cover the hour BEFORE their stamp.
PRECEDING_HOUR_WEATHER = {"shortwave_radiation": "shortwave_radiation_wm2", "precipitation": "precipitation_mm"}
INSTANT_WEATHER = {"temperature_2m": "temperature_2m_c", "wind_speed_100m": "wind_speed_100m_ms", "cloud_cover": "cloud_cover_pct"}


class ParallelSeriesError(ValueError):
    """Two series cover the same slot (or one hour has more than 60 minutes): we never average them silently."""


# --- planning from the config (no Spark) ------------------------------------------------------------


@dataclass(frozen=True)
class PricePlanRow:
    """For hours in [valid_from, valid_to) the price of `zone_id` comes from `source` in `area`. valid_to None = open."""

    zone_id: str
    valid_from: datetime
    valid_to: datetime | None
    source: str  # OPSD | API
    area: str


def price_plan(cfg: ZonesConfig, zone: Zone) -> list[PricePlanRow]:
    """Which price source and area apply when, from zones.yaml.

    A zone with an OPSD price uses OPSD before `api_from` and the API from then on (the API wins in the
    overlap, so OPSD is not used after `api_from` even where the API has a hole). A zone without one
    (Germany) uses the API for its whole range, with the area given by the config window (DE_AT_LU, then
    DE_LU). A zone that is not loaded from the API (GB_GBN) uses OPSD only.
    """
    if not zone.api:
        return [PricePlanRow(zone.id, zone.start, zone.end, "OPSD", zone.id)]
    api_from = zone.start
    rows: list[PricePlanRow] = []
    if "price_day_ahead" in zone.opsd_measures:
        api_from = max(zone.start, cfg.global_.api_from)
        rows.append(PricePlanRow(zone.id, zone.start, api_from, "OPSD", zone.id))
    for window in zone.entsoe_areas:
        lo = max(window.start, api_from, zone.start)
        if window.end is None or lo < window.end:
            rows.append(PricePlanRow(zone.id, lo, window.end, "API", window.area))
    return rows


def quantity_column_map(zone: Zone) -> dict[tuple[str, str], str]:
    """(ENTSO-E measure, production type) -> clean column, only for the types the zone's `clean` block lists."""
    if zone.clean is None:
        return {}
    mapping = {("load_actual", "-"): "load_actual_mw", ("load_forecast_da", "-"): "load_forecast_da_mw"}
    for psr in zone.clean.solar_types:
        mapping[("generation_actual", psr)], mapping[("generation_forecast_da", psr)] = SOLAR_COLUMNS
    for psr in zone.clean.wind_types:
        mapping[("generation_actual", psr)], mapping[("generation_forecast_da", psr)] = WIND_COLUMNS[psr]
    return mapping


def opsd_column_map(zone: Zone) -> dict[str, str]:
    """OPSD measure -> clean column, for zones that are not loaded from the API (GB_GBN: no forecasts, no on/offshore split)."""
    if zone.api:
        return {}
    wanted = {"load_actual": "load_actual_mw", "solar_generation": "solar_actual_mw", "wind_generation": "wind_total_actual_mw"}
    return {m: c for m, c in wanted.items() if m in zone.opsd_measures}


def timeline_spans(cfg: ZonesConfig, latest_hours: Mapping[str, datetime]) -> dict[str, tuple[datetime, datetime]]:
    """(first hour, last hour) per zone, both included: from the zone start to the newest hour any series has.

    A zone with a configured end (GB_GBN) stops at its last included hour (end minus one hour).
    """
    spans = {}
    for zone in cfg.zones:
        last = latest_hours.get(zone.id)
        if last is None:
            raise ValueError(f"No raw data found for zone {zone.id}")
        if zone.end is not None:
            last = min(last, zone.end - timedelta(hours=1))
        spans[zone.id] = (zone.start, last)
    return spans


def expected_hours(span: tuple[datetime, datetime]) -> int:
    """Number of hours in a span (both ends included)."""
    return int((span[1] - span[0]) / timedelta(hours=1)) + 1


# --- Spark rules ------------------------------------------------------------------------------------


def hourly_intervals(df: DataFrame, keys: Sequence[str]) -> DataFrame:
    """Aggregate interval rows to hours, weighting each row by its own `resolution_minutes`.

    Input: `keys`, utc_timestamp, resolution_minutes, series_key, value. Output per (keys, hour):
    value (time-weighted mean), covered_minutes, n_series and mtu_minutes (the smallest resolution seen).
    Nothing is dropped here; see check_no_parallel_series and complete_hours.
    """
    weight = F.col("resolution_minutes")
    return (
        df.withColumn("hour_utc", F.date_trunc("hour", F.col("utc_timestamp")))
        .groupBy(*keys, "hour_utc")
        .agg(
            (F.sum(F.col("value") * weight) / F.sum(weight)).alias("value"),
            F.sum(weight).alias("covered_minutes"),
            F.countDistinct("series_key").alias("n_series"),
            F.min(weight).alias("mtu_minutes"),
        )
        .withColumnRenamed("hour_utc", "utc_timestamp")
    )


def check_no_parallel_series(hourly: DataFrame, keys: Sequence[str]) -> None:
    """Raise ParallelSeriesError if any hour has more than one series or more than 60 minutes of intervals.

    Why fail instead of average: two series on the same slot are two different answers (for example two
    auctions); a mean of them would be a number nobody published.
    """
    bad = hourly.filter((F.col("n_series") > 1) | (F.col("covered_minutes") > 60))
    rows = bad.orderBy("utc_timestamp").limit(5).collect()
    if rows:
        shown = "; ".join(f"{', '.join(str(r[k]) for k in keys)} {r['utc_timestamp']:%Y-%m-%dT%H:%MZ} ({r['n_series']} series, {r['covered_minutes']} min)" for r in rows)
        raise ParallelSeriesError(f"Slots covered by more than one series (first {len(rows)}): {shown}")


def complete_hours(hourly: DataFrame) -> DataFrame:
    """Keep only hours whose intervals add up to exactly 60 minutes; an incomplete hour is missing."""
    return hourly.filter(F.col("covered_minutes") == 60).drop("covered_minutes", "n_series")


def build_timeline(spark, spans: Mapping[str, tuple[datetime, datetime]]) -> DataFrame:
    """One row per zone and hour from the zone's first to its last hour (both included), with a running hour index."""
    rows = [(zone, first, last) for zone, (first, last) in spans.items()]
    base = spark.createDataFrame(rows, "zone_id string, first_hour timestamp, last_hour timestamp")
    return (
        base.select("zone_id", "first_hour", F.explode(F.sequence("first_hour", "last_hour", F.expr("interval 1 hour"))).alias("utc_timestamp"))
        .withColumn("idx", ((F.col("utc_timestamp").cast("long") - F.col("first_hour").cast("long")) / 3600).cast("long"))
        .drop("first_hour")
    )


def to_wide(long: DataFrame, names: Sequence[str]) -> DataFrame:
    """Long (zone_id, utc_timestamp, column, value) -> one column per name; names without any row become empty columns."""
    wide = long.groupBy("zone_id", "utc_timestamp").pivot("column", list(names)).agg(F.first("value"))
    for name in names:
        if name not in wide.columns:
            wide = wide.withColumn(name, F.lit(None).cast("double"))
    return wide.select("zone_id", "utc_timestamp", *names)


def assign_price(timeline: DataFrame, plan: DataFrame, api_hourly: DataFrame, opsd_hourly: DataFrame) -> DataFrame:
    """Add price_eur_mwh, price_source, price_area and price_mtu_minutes to the timeline.

    `plan`: zone_id, valid_from, valid_to (null = open), source, area. `api_hourly`: zone_id, area, utc_timestamp,
    value, mtu_minutes. `opsd_hourly`: zone_id, utc_timestamp, value. Source and area follow the plan for every
    hour (also where the price itself is missing); the value comes only from the source the plan names.
    """
    in_window = (F.col("utc_timestamp") >= F.col("valid_from")) & (F.col("valid_to").isNull() | (F.col("utc_timestamp") < F.col("valid_to")))
    plan = plan.withColumnRenamed("zone_id", "plan_zone")
    planned = timeline.join(F.broadcast(plan), (timeline["zone_id"] == plan["plan_zone"]) & in_window, "left").drop("plan_zone")
    planned = planned.withColumnRenamed("source", "price_source").withColumnRenamed("area", "price_area").drop("valid_from", "valid_to")
    api = api_hourly.select("zone_id", F.col("area").alias("price_area"), "utc_timestamp", F.col("value").alias("api_price"), F.col("mtu_minutes").alias("api_mtu"))
    opsd = opsd_hourly.select("zone_id", "utc_timestamp", F.col("value").alias("opsd_price"))
    joined = planned.join(api, ["zone_id", "price_area", "utc_timestamp"], "left").join(opsd, ["zone_id", "utc_timestamp"], "left")
    is_api = F.col("price_source") == "API"
    return (
        joined.withColumn("price_eur_mwh", F.when(is_api, F.col("api_price")).otherwise(F.col("opsd_price")))
        .withColumn("price_mtu_minutes", F.when(is_api, F.col("api_mtu")).when(F.col("opsd_price").isNotNull(), F.lit(60)).cast("smallint"))
        .drop("api_price", "api_mtu", "opsd_price")
    )


def fill_interior_gaps(df: DataFrame, columns: Sequence[str], max_fill_hours: int) -> DataFrame:
    """Linearly interpolate interior gaps of at most `max_fill_hours` and add `<column>_filled`.

    Input: one row per zone and hour with a gap-free hour index `idx`. A gap is a run of empty hours with a
    value on both sides. A longer gap stays empty as a whole. Leading and trailing empty hours (before the
    series starts, or not published yet) have no value on one side and are never filled.
    """
    # Both windows are RUNNING frames (unbounded preceding .. current row), which Spark evaluates in one pass.
    # The "next value" scans the hours in descending order instead of using `unbounded following`, whose frame
    # Spark re-evaluates for every row (quadratic on 100,000 hours per zone).
    back = Window.partitionBy("zone_id").orderBy("idx").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    forward = Window.partitionBy("zone_id").orderBy(F.col("idx").desc()).rowsBetween(Window.unboundedPreceding, Window.currentRow)
    out = df
    for name in columns:
        value = F.col(name)
        known = value.isNotNull()
        prev_idx = F.last(F.when(known, F.col("idx")), ignorenulls=True).over(back)
        prev_val = F.last(value, ignorenulls=True).over(back)
        next_idx = F.last(F.when(known, F.col("idx")), ignorenulls=True).over(forward)
        next_val = F.last(value, ignorenulls=True).over(forward)
        out = (
            out.withColumn("_pi", prev_idx).withColumn("_pv", prev_val).withColumn("_ni", next_idx).withColumn("_nv", next_val)
            .withColumn(name + FILLED, ~known & F.col("_pi").isNotNull() & F.col("_ni").isNotNull() & ((F.col("_ni") - F.col("_pi") - 1) <= max_fill_hours))
            .withColumn(
                name,
                F.when(F.col(name + FILLED), F.col("_pv") + (F.col("_nv") - F.col("_pv")) * (F.col("idx") - F.col("_pi")) / (F.col("_ni") - F.col("_pi"))).otherwise(value),
            )
            .drop("_pi", "_pv", "_ni", "_nv")
        )
    return out


def derive_wind_total(df: DataFrame, zones: DataFrame) -> DataFrame:
    """Total wind = onshore + offshore of the types the zone has, computed AFTER the parts were gap-filled.

    `zones`: zone_id, has_onshore, has_offshore (booleans, from clean.wind_types). If a type the zone has is
    missing in an hour, the total is missing. `total_filled` is true if any part was filled AND the total has a value (a NULL is never flagged). A zone with
    neither flag (GB_GBN, OPSD total only) keeps the total it already has.
    """
    out = df.join(F.broadcast(zones), "zone_id", "left")
    derived = F.col("has_onshore") | F.col("has_offshore")
    for kind in ("actual", "forecast_da"):
        on, off, total = f"wind_onshore_{kind}_mw", f"wind_offshore_{kind}_mw", f"wind_total_{kind}_mw"
        missing = (F.col("has_onshore") & F.col(on).isNull()) | (F.col("has_offshore") & F.col(off).isNull())
        parts = F.when(F.col("has_onshore"), F.col(on)).otherwise(F.lit(0.0)) + F.when(F.col("has_offshore"), F.col(off)).otherwise(F.lit(0.0))
        any_filled = (F.col("has_onshore") & F.col(on + FILLED)) | (F.col("has_offshore") & F.col(off + FILLED))
        out = (
            out.withColumn(total + "_new", F.when(~derived, F.col(total)).when(missing, F.lit(None).cast("double")).otherwise(parts))
            .withColumn(total + FILLED + "_new", F.when(~derived, F.col(total + FILLED)).otherwise(any_filled & ~missing))
            .drop(total, total + FILLED)
            .withColumnRenamed(total + "_new", total)
            .withColumnRenamed(total + FILLED + "_new", total + FILLED)
        )
    return out.drop("has_onshore", "has_offshore")


def weather_zone_hourly(raw: DataFrame, points: DataFrame) -> DataFrame:
    """Zone means of the weather, aligned to the ENTSO-E hour. All points of the zone are required.

    `raw`: zone_id, point_id, variable, utc_timestamp, value. `points`: zone_id, n_points.
    An ENTSO-E hour T covers T to T+1h. Open-Meteo stamps 'preceding hour' values (radiation, precipitation)
    with the END of their hour, so clean T takes the raw value at T+1h. Instantaneous values (temperature,
    wind speed, cloud cover) are averaged over the two ends of the hour: the raw values at T and at T+1h.
    The hour with no raw value at T+1h (the newest one) therefore stays empty.
    Output: zone_id, utc_timestamp, one column per entry of WEATHER_COLUMNS.
    """
    one_hour = F.expr("interval 1 hour")
    pre = (
        raw.filter(F.col("variable").isin(list(PRECEDING_HOUR_WEATHER)))
        .withColumn("utc_timestamp", F.col("utc_timestamp") - one_hour)
        .groupBy("zone_id", "variable", "utc_timestamp")
        .agg(F.avg("value").alias("value"), F.count(F.lit(1)).alias("n"))
        .join(F.broadcast(points), "zone_id")
        .filter(F.col("n") == F.col("n_points"))
    )
    instant_raw = raw.filter(F.col("variable").isin(list(INSTANT_WEATHER)))
    both_ends = instant_raw.unionByName(instant_raw.withColumn("utc_timestamp", F.col("utc_timestamp") - one_hour))
    instant = (
        both_ends.groupBy("zone_id", "variable", "utc_timestamp")
        .agg(F.avg("value").alias("value"), F.count(F.lit(1)).alias("n"))
        .join(F.broadcast(points), "zone_id")
        .filter(F.col("n") == 2 * F.col("n_points"))
    )
    mapping = {**PRECEDING_HOUR_WEATHER, **INSTANT_WEATHER}
    long = pre.unionByName(instant).select(
        "zone_id", "utc_timestamp", F.col("variable").alias("raw_variable"), "value"
    ).withColumn("column", F.create_map(*[x for kv in mapping.items() for x in map(F.lit, kv)])[F.col("raw_variable")])
    return to_wide(long, WEATHER_COLUMNS)
