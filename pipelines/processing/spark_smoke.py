"""Spark smoke test: proves the Windows setup (Java, JDBC, UTC) before the clean layer is built.

Command line:  python -m pipelines.processing.spark_smoke

Read-only on raw; the only thing it writes is the scratch table clean.spark_smoke_test, which is dropped at
the end (also when a check fails). Checks:
 a) read DE_LU prices for October 2025 through JDBC;
 b) average to hourly with resolution_minutes per row (never a date rule);
 c) known answer: the same hourly averages in PostgreSQL, hour by hour, and the hour count (744);
 d) time zone: hour(utc_timestamp) in Spark equals EXTRACT(hour) in PostgreSQL for every row;
 e) the clean-layer write pattern: our own DDL with timestamptz, Spark appends rows (and overwrites with
    truncate=true, which must keep the timestamptz column), every instant identical after reading back;
 f) partitioned JDBC read of all DE rows of raw.entsoe_quantities, timed, to size the clean layer.

Why epoch seconds in the comparisons: PySpark's collect() turns a timestamp into a naive datetime in the
PYTHON process's local time zone (IST on this laptop), not UTC. Comparing instants as epoch seconds
avoids that trap entirely.
"""

from __future__ import annotations

import logging
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from sqlalchemy.engine import Engine

from pipelines.common import db
from pipelines.common.spark import describe_session, get_spark, jdbc_options

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

logger = logging.getLogger(__name__)

ZONE, AREA = "DE", "DE_LU"
START = datetime(2025, 10, 1, tzinfo=UTC)
END = datetime(2025, 11, 1, tzinfo=UTC)
SCRATCH_TABLE = "clean.spark_smoke_test"
SCRATCH_DDL = f"""
CREATE TABLE {SCRATCH_TABLE} (
    hour_utc         timestamptz      PRIMARY KEY,
    value_hourly     double precision NOT NULL,
    covered_minutes  integer          NOT NULL,
    n_intervals      integer          NOT NULL,
    is_complete      boolean          NOT NULL
)
"""
FLOAT_NOISE = 1e-9  # EUR/MWh; the Spark and SQL sums run in a different order
PARTITIONS = 8


@dataclass
class Check:
    name: str
    ok: bool
    detail: str


# --- the job's one transformation (also unit-tested) -------------------------------------------------


def hourly_average(df: DataFrame) -> DataFrame:
    """Average interval values to hours, weighting each row by its own `resolution_minutes`.

    Input columns: utc_timestamp (timestamp), resolution_minutes (int), value (double). The weight is the
    row's resolution, never a date rule: an hour of four 15-minute rows and an hour of one 60-minute row
    are both a time-weighted mean. Output: hour_utc, value_hourly, covered_minutes, n_intervals and
    is_complete (the intervals cover the whole hour: covered_minutes = 60).
    """
    from pyspark.sql import functions as F

    weight = F.col("resolution_minutes")
    return (
        df.groupBy(F.date_trunc("hour", F.col("utc_timestamp")).alias("hour_utc"))
        .agg(
            (F.sum(F.col("value") * weight) / F.sum(weight)).alias("value_hourly"),
            F.sum(weight).alias("covered_minutes"),
            F.count(F.lit(1)).alias("n_intervals"),
        )
        .withColumn("is_complete", F.col("covered_minutes") == 60)
    )


# --- helpers ----------------------------------------------------------------------------------------


def _iso(moment: datetime) -> str:
    return f"{moment:%Y-%m-%dT%H:%M:%SZ}"


def _timed(label: str, fn: Callable[[], object]) -> tuple[object, float]:
    start = time.perf_counter()
    result = fn()
    seconds = time.perf_counter() - start
    logger.info("   %s: %.1f s", label, seconds)
    return result, seconds


def _read_prices(spark: SparkSession) -> DataFrame:
    query = (
        "SELECT utc_timestamp, resolution_minutes, series_key, value FROM raw.entsoe_day_ahead_prices "
        f"WHERE zone_id = '{ZONE}' AND area = '{AREA}' AND utc_timestamp >= '{_iso(START)}' AND utc_timestamp < '{_iso(END)}'"
    )
    return spark.read.format("jdbc").options(**jdbc_options("read")).option("query", query).load()


def _spark_hourly_by_epoch(hourly: DataFrame) -> dict[int, tuple[float, int]]:
    rows = hourly.selectExpr("CAST(hour_utc AS BIGINT) AS e", "value_hourly", "CAST(covered_minutes AS INT) AS c").collect()
    return {r["e"]: (r["value_hourly"], r["c"]) for r in rows}


def _sql_hourly_by_epoch(engine: Engine) -> dict[int, tuple[float, int]]:
    sql = (
        "SELECT extract(epoch FROM date_trunc('hour', utc_timestamp, 'UTC'))::bigint, "
        "sum(value * resolution_minutes) / sum(resolution_minutes), sum(resolution_minutes)::int "
        "FROM raw.entsoe_day_ahead_prices WHERE zone_id = %s AND area = %s AND utc_timestamp >= %s AND utc_timestamp < %s GROUP BY 1"
    )
    with engine.connect() as conn:
        return {e: (float(v), c) for e, v, c in conn.exec_driver_sql(sql, (ZONE, AREA, START, END))}


# --- the checks -------------------------------------------------------------------------------------


def check_a_read(raw: DataFrame) -> tuple[Check, int]:
    from pyspark.sql import functions as F

    n = raw.count()
    by_res = {r["resolution_minutes"]: r["count"] for r in raw.groupBy("resolution_minutes").count().collect()}
    series = raw.select("series_key").distinct().count()
    ok = n > 0 and series == 1
    return Check("a) JDBC read", ok, f"{n} rows for {ZONE}/{AREA} {START:%Y-%m-%d}..{END:%Y-%m-%d}; rows per resolution_minutes {by_res}; {series} series"), n


def check_bc_hourly(spark_hourly: dict, sql_hourly: dict) -> list[Check]:
    expected_hours = int((END - START) / timedelta(hours=1))  # 31 days x 24 h in UTC = 744
    common = spark_hourly.keys() & sql_hourly.keys()
    max_diff = max((abs(spark_hourly[e][0] - sql_hourly[e][0]) for e in common), default=float("inf"))
    same_cover = all(spark_hourly[e][1] == sql_hourly[e][1] for e in common)
    return [
        Check("b) hourly average", len(spark_hourly) > 0 and all(c == 60 for _, c in spark_hourly.values()),
              f"{len(spark_hourly)} hours; every hour covered by 60 minutes of intervals: {all(c == 60 for _, c in spark_hourly.values())}"),
        Check("c) hour count", len(spark_hourly) == len(sql_hourly) == expected_hours, f"Spark {len(spark_hourly)}, SQL {len(sql_hourly)}, expected {expected_hours}"),
        Check("c) same hours", spark_hourly.keys() == sql_hourly.keys(), f"{len(common)} hours in both; {len(spark_hourly.keys() ^ sql_hourly.keys())} only in one"),
        Check("c) values equal SQL", max_diff <= FLOAT_NOISE and same_cover, f"max |Spark - SQL| = {max_diff:.3e} EUR/MWh over {len(common)} hours (limit {FLOAT_NOISE:.0e}); covered minutes equal: {same_cover}"),
    ]


def check_d_timezone(raw: DataFrame, engine: Engine) -> Check:
    from pyspark.sql import functions as F

    spark_rows = raw.select(F.col("utc_timestamp").cast("long").alias("e"), F.hour("utc_timestamp").alias("h")).collect()
    spark_hours = {r["e"]: r["h"] for r in spark_rows}
    sql = (
        "SELECT extract(epoch FROM utc_timestamp)::bigint, extract(hour FROM utc_timestamp AT TIME ZONE 'UTC')::int "
        "FROM raw.entsoe_day_ahead_prices WHERE zone_id = %s AND area = %s AND utc_timestamp >= %s AND utc_timestamp < %s"
    )
    with engine.connect() as conn:
        sql_hours = {e: h for e, h in conn.exec_driver_sql(sql, (ZONE, AREA, START, END))}
    wrong = [e for e in sql_hours if spark_hours.get(e) != sql_hours[e]]
    ok = len(spark_rows) == len(spark_hours) == len(sql_hours) > 0 and not wrong
    return Check("d) hour() equals EXTRACT(hour)", ok, f"{len(sql_hours)} rows compared, {len(wrong)} differ (a UTC+5:30 shift would make all of them differ)")


def _scratch_state(engine: Engine) -> tuple[str, int, dict[int, tuple[float, int]]]:
    with engine.connect() as conn:
        column_type = conn.exec_driver_sql(
            "SELECT data_type FROM information_schema.columns WHERE table_schema = 'clean' AND table_name = 'spark_smoke_test' AND column_name = 'hour_utc'"
        ).scalar_one()
        rows = {e: (float(v), c) for e, v, c in conn.exec_driver_sql(
            f"SELECT extract(epoch FROM hour_utc)::bigint, value_hourly, covered_minutes FROM {SCRATCH_TABLE}"
        )}
    return column_type, len(rows), rows


def check_e_write_pattern(spark: SparkSession, engine: Engine, hourly: DataFrame, spark_hourly: dict) -> list[Check]:
    """Our DDL (timestamptz), Spark appends; then overwrite with truncate=true must keep the column type."""
    out = hourly.selectExpr("hour_utc", "value_hourly", "CAST(covered_minutes AS INT) AS covered_minutes", "CAST(n_intervals AS INT) AS n_intervals", "is_complete")
    checks: list[Check] = []
    with engine.begin() as conn:
        conn.exec_driver_sql(f"DROP TABLE IF EXISTS {SCRATCH_TABLE}")
        conn.exec_driver_sql(SCRATCH_DDL)
    try:
        out.write.format("jdbc").options(**jdbc_options("write")).option("dbtable", SCRATCH_TABLE).mode("append").save()
        column_type, n, stored = _scratch_state(engine)
        same = stored.keys() == spark_hourly.keys() and all(abs(stored[e][0] - spark_hourly[e][0]) <= FLOAT_NOISE for e in stored)
        checks.append(Check("e) append into timestamptz table", column_type == "timestamp with time zone" and n == len(spark_hourly) and same,
                            f"column type '{column_type}', {n} rows, every instant (epoch second) and value identical to the Spark result: {same}"))
        back = spark.read.format("jdbc").options(**jdbc_options("read")).option("dbtable", SCRATCH_TABLE).load().select(*out.columns)
        missing, extra = out.exceptAll(back).count(), back.exceptAll(out).count()
        checks.append(Check("e) read back through Spark", missing == 0 and extra == 0, f"{back.count()} rows; rows lost {missing}, rows changed or added {extra}"))
        out.write.format("jdbc").options(**jdbc_options("write")).option("dbtable", SCRATCH_TABLE).option("truncate", "true").mode("overwrite").save()
        column_type2, n2, stored2 = _scratch_state(engine)
        checks.append(Check("e) overwrite with truncate=true keeps the schema", column_type2 == "timestamp with time zone" and n2 == len(spark_hourly) and stored2.keys() == spark_hourly.keys(),
                            f"column type still '{column_type2}', {n2} rows, same instants: {stored2.keys() == spark_hourly.keys()}"))
    finally:
        with engine.begin() as conn:
            conn.exec_driver_sql(f"DROP TABLE IF EXISTS {SCRATCH_TABLE}")
        with engine.connect() as conn:
            gone = conn.exec_driver_sql("SELECT to_regclass(%s) IS NULL", (SCRATCH_TABLE,)).scalar_one()
        checks.append(Check("e) scratch table dropped", bool(gone), f"{SCRATCH_TABLE} exists afterwards: {not gone}"))
    return checks


def check_f_partitioned_read(spark: SparkSession, engine: Engine) -> Check:
    """All DE rows of raw.entsoe_quantities with a partitioned JDBC read; report how long it takes."""
    with engine.connect() as conn:
        low, high, total = conn.exec_driver_sql(
            "SELECT min(utc_timestamp), max(utc_timestamp), count(*) FROM raw.entsoe_quantities WHERE zone_id = 'DE'"
        ).one()
    fmt = "%Y-%m-%d %H:%M:%S"
    table = (
        "(SELECT utc_timestamp, area, measure, psr_type, resolution_minutes, series_key, value, unit "
        "FROM raw.entsoe_quantities WHERE zone_id = 'DE') AS q"
    )
    df = (
        spark.read.format("jdbc").options(**jdbc_options("read")).option("dbtable", table)
        .option("partitionColumn", "utc_timestamp").option("lowerBound", low.astimezone(UTC).strftime(fmt))
        .option("upperBound", (high.astimezone(UTC) + timedelta(seconds=1)).strftime(fmt)).option("numPartitions", str(PARTITIONS)).load()
    )
    counted, t_count = _timed("count only (Spark fetches just one column)", df.count)
    _, t_full = _timed("all 8 columns fetched (noop sink)", lambda: df.write.format("noop").mode("overwrite").save())
    rate = total / t_full if t_full else 0.0
    return Check("f) partitioned read of DE quantities", counted == total,
                 f"{counted} rows read vs {total} in PostgreSQL; {PARTITIONS} partitions on utc_timestamp; count {t_count:.1f} s, full fetch {t_full:.1f} s ({rate:,.0f} rows/s)")


# --- main -------------------------------------------------------------------------------------------


def run_checks() -> list[Check]:
    began = time.perf_counter()
    spark, t_start = _timed("start Spark session", get_spark)
    engine = db.get_engine()
    checks: list[Check] = []
    try:
        for key, value in describe_session(spark).items():
            logger.info("   %s = %s", key, value)
        raw = _read_prices(spark)
        first, _ = check_a_read(raw)
        checks.append(first)
        hourly = hourly_average(raw)
        spark_hourly, _ = _timed("hourly average (Spark)", lambda: _spark_hourly_by_epoch(hourly))
        sql_hourly, _ = _timed("hourly average (SQL)", lambda: _sql_hourly_by_epoch(engine))
        checks += check_bc_hourly(spark_hourly, sql_hourly)
        checks.append(check_d_timezone(raw, engine))
        checks += check_e_write_pattern(spark, engine, hourly, spark_hourly)
        checks.append(check_f_partitioned_read(spark, engine))
    finally:
        engine.dispose()
        spark.stop()
    logger.info("   total %.1f s (Spark start-up %.1f s)", time.perf_counter() - began, t_start)
    return checks


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    checks = run_checks()
    logger.info("")
    for c in checks:
        logger.info("%s  %s: %s", "PASS" if c.ok else "FAIL", c.name, c.detail)
    failed = [c for c in checks if not c.ok]
    logger.info("%d checks, %d failed", len(checks), len(failed))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
