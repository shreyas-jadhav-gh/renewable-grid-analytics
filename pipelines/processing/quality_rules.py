"""The quality rules for clean.zone_hourly, one function per rule (quality layer, part B).

Each rule takes the clean table (one row per zone and UTC hour, as a Spark DataFrame) and returns the flags it finds in the long
shape of clean.quality_flags: zone_id, utc_timestamp, column_name, rule, severity, value, detail. A rule only READS: no value is
changed, filled or dropped, and nothing here talks to the database. Thresholds come from `global.quality` and the zone's `quality`
block in config/zones.yaml (pipelines/common/config.py: QualityConfig, ZoneQuality).

Severity says how to read a flag: error = impossible, warning = suspicious, info = often a real event.
Every window assumes the table has one row for each hour of a zone (the clean layer builds it that way), so "n rows" means "n hours".
Spark tests on tiny made-up frames: tests/test_quality_rules_spark.py.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict
from datetime import datetime
from functools import reduce

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from pipelines.common.config import QualityConfig, Zone

FLAG_COLUMNS = ("zone_id", "utc_timestamp", "column_name", "rule", "severity", "value", "detail")

# rule -> severity. Decided with the project owner: error = impossible, warning = suspicious, info = often a real event.
RULE_SEVERITY: dict[str, str] = {
    "negative_generation": "error",
    "load_not_positive": "error",
    "price_outside_limits": "error",
    "price_placeholder": "warning",
    "price_zero_run": "warning",
    "solar_at_night": "warning",
    "stuck_value": "warning",
    "spike_mad": "info",
    "forecast_gap": "info",
}

GENERATION_COLUMNS = (
    "solar_actual_mw", "solar_forecast_da_mw",
    "wind_onshore_actual_mw", "wind_onshore_forecast_da_mw",
    "wind_offshore_actual_mw", "wind_offshore_forecast_da_mw",
    "wind_total_actual_mw", "wind_total_forecast_da_mw",
)
LOAD_COLUMNS = ("load_actual_mw", "load_forecast_da_mw")
MAD_TO_SIGMA = 1.4826  # scales a median absolute deviation to a standard deviation for normal data


# --- helpers (plain Python) --------------------------------------------------------------------------


def thresholds_sha(qc: QualityConfig, zones: Sequence[Zone]) -> str:
    """SHA-256 of the quality settings as parsed (global block and every zone's overrides), to tell two runs apart."""
    payload = {"global": asdict(qc), "zones": {z.id: asdict(z.quality) for z in zones}}
    return hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()


def gap_threshold(qc: QualityConfig, zone: Zone, series: str) -> float:
    """Forecast-gap threshold (percent of the rolling maximum actual) for 'wind' or 'solar' in this zone."""
    own = zone.quality.gap_wind_pct if series == "wind" else zone.quality.gap_solar_pct
    return qc.gap_default_pct_of_max if own is None else own


def exempt_zones(zones: Sequence[Zone], check: str) -> list[str]:
    """Ids of the zones whose config exempts them from `check` (a name from config.EXEMPTABLE_CHECKS)."""
    return [z.id for z in zones if check in z.quality.exempt]


def _per_zone(values: Mapping[str, float], default: float) -> Column:
    """A column holding a different number per zone (a chain of WHEN), `default` for any other zone."""
    out = None
    for zone, value in values.items():
        out = F.when(F.col("zone_id") == zone, F.lit(value)) if out is None else out.when(F.col("zone_id") == zone, F.lit(value))
    return F.lit(default) if out is None else out.otherwise(F.lit(default))


def _flags(df: DataFrame, mask: Column, column: str, rule: str, detail: Column, value: Column | None = None) -> DataFrame:
    """The rows where `mask` is true, in the flag shape. A NULL mask is not a flag."""
    return df.filter(mask).select(
        "zone_id", "utc_timestamp",
        F.lit(column).alias("column_name"), F.lit(rule).alias("rule"), F.lit(RULE_SEVERITY[rule]).alias("severity"),
        (F.col(column) if value is None else value).cast("double").alias("value"),
        detail.alias("detail"),
    )


def _union(frames: Sequence[DataFrame]) -> DataFrame:
    return reduce(lambda a, b: a.unionByName(b), frames)


def _hour_window() -> "Window":
    return Window.partitionBy("zone_id").orderBy("utc_timestamp")


# --- bounds, limits, placeholders --------------------------------------------------------------------


def negative_generation(df: DataFrame) -> DataFrame:
    """Solar and wind (actual and day-ahead forecast) can never be below zero. Error."""
    return _union([_flags(df, F.col(c) < 0, c, "negative_generation", F.lit("generation below zero")) for c in GENERATION_COLUMNS])


def load_not_positive(df: DataFrame) -> DataFrame:
    """A zone's load is always above zero, so zero or less means the value is missing in disguise. Error."""
    return _union([_flags(df, F.col(c) <= 0, c, "load_not_positive", F.lit("load is zero or negative")) for c in LOAD_COLUMNS])


def price_outside_limits(df: DataFrame, qc: QualityConfig) -> DataFrame:
    """A day-ahead price outside the SDAC harmonised limits. Both limits are legal prices, so only beyond them counts. Error."""
    c = F.col("price_eur_mwh")
    detail = F.concat(F.lit("price outside the limits "), F.lit(f"{qc.price_min:g}"), F.lit(" .. "), F.lit(f"{qc.price_max:g}"))
    return _flags(df, (c < qc.price_min) | (c > qc.price_max), "price_eur_mwh", "price_outside_limits", detail)


def price_placeholder(df: DataFrame, qc: QualityConfig) -> DataFrame:
    """A price that equals a known placeholder value exactly (GB_GBN has one hour at 999). Warning."""
    if not qc.price_placeholders:
        return df.limit(0).select(*_empty_flag_columns(df))
    mask = F.col("price_eur_mwh").isin([float(p) for p in qc.price_placeholders])
    return _flags(df, mask, "price_eur_mwh", "price_placeholder", F.lit("price equals a placeholder value"))


def _empty_flag_columns(df: DataFrame) -> list[Column]:
    return [
        F.col("zone_id"), F.col("utc_timestamp"), F.lit("").alias("column_name"), F.lit("").alias("rule"), F.lit("").alias("severity"),
        F.lit(None).cast("double").alias("value"), F.lit("").alias("detail"),
    ]


# --- runs of identical values ------------------------------------------------------------------------


def with_run_length(df: DataFrame, value: Column, valid: Column, name: str = "_run") -> DataFrame:
    """Add `name`: how many consecutive hours (including this one) hold exactly this value; NULL where `valid` is false.

    A run is broken by an empty hour, by an hour that is not `valid`, and by a different value. Gaps-and-islands: mark the hour
    where a new run starts, number the runs with a running sum, then count the valid hours of each run.
    """
    w = _hour_window()
    # Every stage is its own column: Spark does not allow a window function inside the argument of another one.
    marked = df.withColumn("_val", value).withColumn("_ok", F.coalesce(valid, F.lit(False)) & F.col("_val").isNotNull())
    marked = marked.withColumn("_prev_ok", F.coalesce(F.lag("_ok").over(w), F.lit(False))).withColumn("_prev_val", F.lag("_val").over(w))
    new_run = F.coalesce(~F.col("_ok") | ~F.col("_prev_ok") | (F.col("_val") != F.col("_prev_val")), F.lit(True))
    numbered = marked.withColumn("_new", new_run.cast("int")).withColumn("_run_id", F.sum("_new").over(w.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
    length = F.count(F.when(F.col("_ok"), 1)).over(Window.partitionBy("zone_id", "_run_id"))
    return numbered.withColumn(name, F.when(F.col("_ok"), length)).drop("_ok", "_val", "_prev_ok", "_prev_val", "_new", "_run_id")


def price_zero_run(df: DataFrame, qc: QualityConfig) -> DataFrame:
    """Price of exactly 0.0 for at least `zero_run_hours` hours in a row (a placeholder shape; GB_GBN Jan 2015). Warning.

    Hours that were interpolated do not count: a filled value is not a published price.
    """
    c = F.col("price_eur_mwh")
    runs = with_run_length(df, c, (c == 0) & ~F.col("price_eur_mwh_filled"))
    detail = F.concat(F.lit("price exactly 0.0 for "), F.col("_run").cast("string"), F.lit(" hours in a row"))
    return _flags(runs, F.col("_run") >= qc.zero_run_hours, "price_eur_mwh", "price_zero_run", detail)


def stuck_value(df: DataFrame, qc: QualityConfig, zones: Sequence[Zone]) -> DataFrame:
    """The same value for N or more hours in a row, per column type (price, load, solar, wind). Warning.

    Interpolated and empty hours break a run. Zero is skipped for price (price_zero_run covers it), solar and wind (normal there).
    For solar and wind a run only counts if its value is above `stuck_materiality_pct` of the zone's maximum for that column:
    that drops night-time noise floors and whole-MW reporting. A zone can be exempt from a column (config `quality.exempt`).
    """
    specs = (
        ("price_eur_mwh", "stuck_price", qc.stuck_price_hours, True, False),
        ("load_actual_mw", "stuck_load", qc.stuck_load_hours, False, False),
        ("solar_actual_mw", "stuck_solar", qc.stuck_solar_hours, True, True),
        ("wind_total_actual_mw", "stuck_wind", qc.stuck_wind_hours, True, True),
    )
    out = []
    for column, check, hours, skip_zero, material in specs:
        c = F.col(column)
        scope = df.filter(~F.col("zone_id").isin(exempt_zones(zones, check))) if exempt_zones(zones, check) else df
        valid = ~F.col(column + "_filled")
        if skip_zero:
            valid = valid & (c != 0)
        if material:
            scope = scope.withColumn("_col_max", F.max(c).over(Window.partitionBy("zone_id")))
            valid = valid & (c > F.col("_col_max") * qc.stuck_materiality_pct / 100.0)
        runs = with_run_length(scope, c, valid)
        detail = F.concat(F.lit("same value for "), F.col("_run").cast("string"), F.lit(" hours in a row"))
        out.append(_flags(runs, F.col("_run") >= hours, column, "stuck_value", detail))
    return _union(out)


# --- solar at night ----------------------------------------------------------------------------------


def solar_at_night(df: DataFrame, qc: QualityConfig) -> DataFrame:
    """Solar well above zero while the zone's shortwave radiation is 0 at T-1, T and T+1. Warning.

    "Well above" is a share of the zone's own rolling maximum solar (it needs at least a week of history in the window), because the
    radiation is modelled at only 3 points per zone, so dawn and dusk never line up exactly: asking for darkness an hour on both
    sides avoids them. A zone without weather (GB_GBN) or without solar (NO_2) has no radiation or no solar and produces no flags.
    """
    w = _hour_window()
    rolling = w.rowsBetween(-(qc.night_rolling_hours - 1), Window.currentRow)
    rad = F.col("shortwave_radiation_wm2")
    dark = (rad == 0) & (F.lag(rad).over(w) == 0) & (F.lead(rad).over(w) == 0)
    solar = F.col("solar_actual_mw")
    enough = F.count(solar).over(rolling) >= 168
    limit = F.max(solar).over(rolling) * qc.night_solar_pct / 100.0
    marked = df.withColumn("_dark", dark).withColumn("_limit", F.when(enough, limit))
    detail = F.concat(F.lit("solar above "), F.lit(f"{qc.night_solar_pct:g}"), F.lit(" percent of its rolling maximum while radiation is 0 around this hour"))
    return _flags(marked, F.col("_dark") & (F.col("solar_actual_mw") > F.col("_limit")), "solar_actual_mw", "solar_at_night", detail)


# --- spikes and forecast gaps (information) ----------------------------------------------------------


def spike_mad(df: DataFrame, qc: QualityConfig) -> DataFrame:
    """A value far from its neighbours: |x - rolling median| / (1.4826 * rolling MAD) above z, centred window. Info.

    Price, load and total wind. The median and the MAD use percentile_approx, which is exact for windows this small. The hour also
    needs an absolute distance: `spike_price_floor` EUR/MWh for price, `spike_level_floor_pct` of the zone's median level for load and
    wind. A window with a MAD of 0 cannot be scored. Interpolated hours are never flagged. Spikes are often real market events.
    """
    half = qc.spike_window_hours // 2
    win = _hour_window().rowsBetween(-half, half)
    zone_all = Window.partitionBy("zone_id")
    out = []
    for column in ("price_eur_mwh", "load_actual_mw", "wind_total_actual_mw"):
        c = F.col(column)
        enough = F.count(c).over(win) >= qc.spike_window_hours // 2
        scored = (
            df.withColumn("_med", F.when(enough, F.percentile_approx(c, 0.5).over(win)))
            .withColumn("_dev", F.abs(c - F.col("_med")))
            .withColumn("_mad", F.percentile_approx(F.col("_dev"), 0.5).over(win))
            .withColumn("_level", F.percentile_approx(c, 0.5).over(zone_all))
        )
        z = F.col("_dev") / (MAD_TO_SIGMA * F.col("_mad"))
        floor = F.lit(qc.spike_price_floor) if column == "price_eur_mwh" else F.abs(F.col("_level")) * qc.spike_level_floor_pct / 100.0
        mask = (F.col("_mad") > 0) & (z > qc.spike_z) & (F.col("_dev") >= floor) & ~F.col(column + "_filled")
        detail = F.concat(F.lit("robust z "), F.round(z, 1).cast("string"), F.lit(", rolling median "), F.round(F.col("_med"), 2).cast("string"))
        out.append(_flags(scored, mask, column, "spike_mad", detail))
    return _union(out)


def forecast_gap(df: DataFrame, qc: QualityConfig, zones: Sequence[Zone]) -> DataFrame:
    """A large difference between the actual value and its day-ahead forecast, as information. Info.

    Load: |actual - forecast| above `gap_load_pct_of_mean` of the rolling mean actual. Wind and solar: above the zone's percent of the
    rolling MAXIMUM actual, a capacity proxy (a mean that includes the nights makes solar gaps look huge). The wind/solar percentages
    are chosen per zone to flag about 1 percent of hours, so the counts are NOT comparable across zones as a measure of forecast quality.
    """
    rolling = _hour_window().rowsBetween(-(qc.gap_rolling_hours - 1), Window.currentRow)
    specs = (
        ("load_actual_mw", "load_forecast_da_mw", "forecast_gap_load", F.avg, _per_zone({}, qc.gap_load_pct_of_mean), "mean"),
        ("wind_total_actual_mw", "wind_total_forecast_da_mw", "forecast_gap_wind", F.max,
         _per_zone({z.id: gap_threshold(qc, z, "wind") for z in zones}, qc.gap_default_pct_of_max), "maximum"),
        ("solar_actual_mw", "solar_forecast_da_mw", "forecast_gap_solar", F.max,
         _per_zone({z.id: gap_threshold(qc, z, "solar") for z in zones}, qc.gap_default_pct_of_max), "maximum"),
    )
    out = []
    for actual, forecast, check, agg, pct, label in specs:
        scope = df.filter(~F.col("zone_id").isin(exempt_zones(zones, check))) if exempt_zones(zones, check) else df
        a, f = F.col(actual), F.col(forecast)
        enough = F.count(a).over(rolling) >= 168
        marked = scope.withColumn("_ref", F.when(enough, agg(a).over(rolling))).withColumn("_pct", pct)
        share = F.abs(a - f) / F.col("_ref") * 100.0
        mask = (F.col("_ref") > 0) & (share > F.col("_pct"))
        detail = F.concat(F.lit("actual minus forecast is "), F.round(share, 1).cast("string"), F.lit(" percent of the rolling "), F.lit(label),
                          F.lit(" (limit "), F.format_number(F.col("_pct"), 1), F.lit(")"))
        out.append(_flags(marked, mask, actual, "forecast_gap", detail, value=a - f))
    return _union(out)


# --- all rules ---------------------------------------------------------------------------------------


def rule_functions(qc: QualityConfig, zones: Sequence[Zone]) -> dict[str, Callable[[DataFrame], DataFrame]]:
    """Every rule bound to its settings, by name, in the order they run."""
    return {
        "negative_generation": negative_generation,
        "load_not_positive": load_not_positive,
        "price_outside_limits": lambda d: price_outside_limits(d, qc),
        "price_placeholder": lambda d: price_placeholder(d, qc),
        "price_zero_run": lambda d: price_zero_run(d, qc),
        "stuck_value": lambda d: stuck_value(d, qc, zones),
        "solar_at_night": lambda d: solar_at_night(d, qc),
        "spike_mad": lambda d: spike_mad(d, qc),
        "forecast_gap": lambda d: forecast_gap(d, qc, zones),
    }


def all_flags(df: DataFrame, qc: QualityConfig, zones: Sequence[Zone], built_at: datetime) -> DataFrame:
    """All rules over the clean table, as one DataFrame in the shape of clean.quality_flags (with `built_at`)."""
    return _union([fn(df) for fn in rule_functions(qc, zones).values()]).withColumn("built_at", F.lit(built_at))
