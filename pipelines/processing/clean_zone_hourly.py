"""Build clean.zone_hourly (clean layer, part A): one row per zone and UTC hour, from the raw tables, with Spark.

Command line:  python -m pipelines.processing.clean_zone_hourly [--allow-shrink]

A full rebuild every time. The steps:
 1. take the run lock of the incremental update (waiting up to 15 minutes) and a PostgreSQL advisory lock
    for the staging table, BEFORE reading any raw table, so the raw data cannot change under the build;
 2. Spark builds the table (pipelines/processing/hourly_rules.py has the rules) and appends it to
    clean.zone_hourly_staging after a TRUNCATE; the staging row count per zone must equal the expected hours;
 3. ONE PostgreSQL transaction replaces clean.zone_hourly from the staging table (DELETE then INSERT, not
    TRUNCATE, so readers keep seeing the old table until the commit). It is refused if any zone would get
    fewer rows than it has now (the timeline only grows), unless --allow-shrink says the rebuild is deliberate;
 4. VACUUM (ANALYZE) outside the transaction.
Exit codes: 0 built; 1 failed; 3 could not get a lock; 5 the swap was refused (shrink or empty staging).
"""

from __future__ import annotations

import argparse
import logging
import re
import sys
import time
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path

from sqlalchemy.engine import Connection, Engine

from pipelines.common import db
from pipelines.common.config import ZonesConfig, load_zones
from pipelines.common.spark import get_spark, jdbc_options
from pipelines.ingestion.entsoe_common import REPO_ROOT
from pipelines.orchestration.lock import LockWaitTimeout, RunLock, enter_lock
from pipelines.orchestration.run_incremental import LOCK_PATH
from pipelines.processing import hourly_rules as r

logger = logging.getLogger(__name__)

FINAL = "clean.zone_hourly"
STAGING = "clean.zone_hourly_staging"
DDL_PATH = REPO_ROOT / "sql" / "008_clean_zone_hourly.sql"
LOCK_WAIT = timedelta(minutes=15)
ADVISORY_KEY = 80_000_008  # one build at a time may use the staging table
PARTITIONS = 8
# Staging write: Spark's default batch size and NO statement rewriting. The shared defaults (10000 rows, rewrite on) hung on
# this wide table (38 columns): both sides blocked on the socket (see CLAUDE.md).
STAGING_WRITE_OVERRIDES = {"batchsize": "1000", "reWriteBatchedInserts": "false"}
EXIT_OK, EXIT_FAILED, EXIT_NO_LOCK, EXIT_SWAP_REFUSED = 0, 1, 3, 5
_TABLE = re.compile(r"^[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*$")


class SwapRefused(RuntimeError):
    """The swap would replace the table with something smaller or empty; nothing was changed."""


# --- the guarded swap (tested on temp tables) ------------------------------------------------------


def zone_counts(conn: Connection, table: str) -> dict[str, int]:
    """Rows per zone of a clean table."""
    if not _TABLE.match(table) and not table.startswith("pg_temp."):
        raise ValueError(f"Refusing unsafe table name {table!r}")
    return {zone: int(n) for zone, n in conn.exec_driver_sql(f"SELECT zone_id, count(*) FROM {table} GROUP BY zone_id")}


def shrinking_zones(old: Mapping[str, int], new: Mapping[str, int]) -> list[str]:
    """Zones whose new row count is lower than the current one; a zone missing from `new` counts as 0 rows."""
    return sorted(f"{zone} ({old[zone]} -> {new.get(zone, 0)})" for zone in old if new.get(zone, 0) < old[zone])


def swap_in_transaction(conn: Connection, staging: str, final: str, allow_shrink: bool = False) -> dict[str, tuple[int, int]]:
    """Replace `final` with `staging` on the caller's transaction; return {zone: (rows before, rows after)}.

    Refuses (SwapRefused, nothing changed) when staging is empty, or when any zone would shrink and
    `allow_shrink` is false. After the insert it checks that final holds exactly the staging rows; a
    mismatch raises, and the caller's rollback leaves the old table in place.
    """
    new, old = zone_counts(conn, staging), zone_counts(conn, final)
    if not new:
        raise SwapRefused(f"{staging} is empty; {final} was not touched")
    shrunk = shrinking_zones(old, new)
    if shrunk and not allow_shrink:
        raise SwapRefused(f"Refusing to shrink {final}: {', '.join(shrunk)}. The timeline only grows; use --allow-shrink for a deliberate rebuild")
    if shrunk:
        logger.warning("Shrinking %s on request (--allow-shrink): %s", final, ", ".join(shrunk))
    columns = ", ".join(r.OUTPUT_COLUMNS)
    conn.exec_driver_sql(f"DELETE FROM {final}")
    conn.exec_driver_sql(f"INSERT INTO {final} ({columns}) SELECT {columns} FROM {staging}")
    after = zone_counts(conn, final)
    if after != new:
        raise RuntimeError(f"{final} holds {after} after the insert but staging has {new}; rolling back")
    return {zone: (old.get(zone, 0), n) for zone, n in sorted(after.items())}


# --- reading the raw tables -------------------------------------------------------------------------


def latest_raw_hours(engine: Engine, cfg: ZonesConfig) -> dict[str, datetime]:
    """Per zone, the newest hour that any raw series has (read from the raw tables with SQL)."""
    opsd_last = cfg.global_.opsd_last_complete_utc
    queries = [
        "SELECT zone_id, max(date_trunc('hour', utc_timestamp, 'UTC')) FROM raw.entsoe_day_ahead_prices GROUP BY zone_id",
        "SELECT zone_id, max(date_trunc('hour', utc_timestamp, 'UTC')) FROM raw.entsoe_quantities GROUP BY zone_id",
        "SELECT zone_id, max(date_trunc('hour', utc_timestamp, 'UTC')) FROM raw.weather_hourly GROUP BY zone_id",
    ]
    latest: dict[str, datetime] = {}
    with engine.connect() as conn:
        for sql in queries:
            for zone, hour in conn.exec_driver_sql(sql):
                latest[zone] = max(latest.get(zone, hour), hour)
        for zone, hour in conn.exec_driver_sql("SELECT zone_id, max(utc_timestamp) FROM raw.opsd_hourly WHERE utc_timestamp <= %s GROUP BY zone_id", (opsd_last,)):
            latest[zone] = max(latest.get(zone, hour), hour)
    return latest


def _read(spark, table: str, partition_on: str | None = None, bounds: tuple[datetime, datetime] | None = None):
    reader = spark.read.format("jdbc").options(**jdbc_options("read")).option("dbtable", table)
    if partition_on and bounds:
        fmt = "%Y-%m-%d %H:%M:%S"
        reader = (
            reader.option("partitionColumn", partition_on).option("lowerBound", bounds[0].astimezone(UTC).strftime(fmt))
            .option("upperBound", (bounds[1].astimezone(UTC) + timedelta(seconds=1)).strftime(fmt)).option("numPartitions", str(PARTITIONS))
        )
    return reader.load()


def _bounds(engine: Engine, table: str) -> tuple[datetime, datetime]:
    with engine.connect() as conn:
        low, high = conn.exec_driver_sql(f"SELECT min(utc_timestamp), max(utc_timestamp) FROM {table}").one()
    return low, high


# --- assembling the table ---------------------------------------------------------------------------


def build_frame(spark, engine: Engine, cfg: ZonesConfig, built_at: datetime, spans: Mapping[str, tuple[datetime, datetime]]):
    """The whole clean.zone_hourly as a Spark DataFrame (lazy, persisted where it is read twice)."""
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    zones = [z for z in cfg.zones]
    # ---- quantities (API zones): only the production types each zone's `clean` block lists
    qmap_rows = [(z.id, measure, psr, column) for z in zones for (measure, psr), column in r.quantity_column_map(z).items()]
    qmap = spark.createDataFrame(qmap_rows, "zone_id string, measure string, psr_type string, column string")
    quantities = _read(
        spark, "(SELECT zone_id, measure, psr_type, utc_timestamp, resolution_minutes::int AS resolution_minutes, series_key, value FROM raw.entsoe_quantities) q",
        "utc_timestamp", _bounds(engine, "raw.entsoe_quantities"),
    )
    q_hourly = r.hourly_intervals(quantities.join(F.broadcast(qmap), ["zone_id", "measure", "psr_type"]), ["zone_id", "column"]).persist(StorageLevel.MEMORY_AND_DISK)
    r.check_no_parallel_series(q_hourly, ["zone_id", "column"])
    q_long = r.complete_hours(q_hourly).select("zone_id", "utc_timestamp", "column", "value")

    # ---- OPSD: prices before api_from, and the whole non-price set of GB_GBN
    opsd_map_rows = [(z.id, measure, column) for z in zones for measure, column in r.opsd_column_map(z).items()]
    opsd_map = spark.createDataFrame(opsd_map_rows, "zone_id string, measure string, column string")
    last = cfg.global_.opsd_last_complete_utc.strftime("%Y-%m-%d %H:%M:%S")
    opsd = _read(spark, f"(SELECT zone_id, measure, utc_timestamp, value FROM raw.opsd_hourly WHERE utc_timestamp <= '{last}+00') o")
    opsd_long = opsd.join(F.broadcast(opsd_map), ["zone_id", "measure"]).select("zone_id", "utc_timestamp", "column", "value")
    opsd_price = opsd.filter(F.col("measure") == "price_day_ahead").select("zone_id", "utc_timestamp", "value")
    wide = r.to_wide(q_long.unionByName(opsd_long), r.QUANTITY_COLUMNS)

    # ---- API prices
    prices = _read(spark, "(SELECT zone_id, area, utc_timestamp, resolution_minutes::int AS resolution_minutes, series_key, value FROM raw.entsoe_day_ahead_prices) p")
    p_hourly = r.hourly_intervals(prices, ["zone_id", "area"]).persist(StorageLevel.MEMORY_AND_DISK)
    r.check_no_parallel_series(p_hourly, ["zone_id", "area"])
    api_price = r.complete_hours(p_hourly)

    # ---- weather
    weather_raw = _read(spark, "(SELECT zone_id, point_id, variable, utc_timestamp, value FROM raw.weather_hourly) w", "utc_timestamp", _bounds(engine, "raw.weather_hourly"))
    points = spark.createDataFrame([(z.id, len(z.weather_points)) for z in zones if z.weather_points], "zone_id string, n_points long")
    weather = r.weather_zone_hourly(weather_raw, points)

    # ---- assemble
    timeline = r.build_timeline(spark, spans)
    plan = spark.createDataFrame(
        [(p.zone_id, p.valid_from, p.valid_to, p.source, p.area) for z in zones for p in r.price_plan(cfg, z)],
        "zone_id string, valid_from timestamp, valid_to timestamp, source string, area string",
    )
    frame = (
        r.assign_price(timeline, plan, api_price, opsd_price)
        .join(wide, ["zone_id", "utc_timestamp"], "left")
        .join(weather, ["zone_id", "utc_timestamp"], "left")
    )
    filled = r.fill_interior_gaps(frame, r.VALUE_COLUMNS, cfg.global_.clean.max_fill_hours)
    wind_zones = spark.createDataFrame(
        [(z.id, bool(z.clean and "B19" in z.clean.wind_types), bool(z.clean and "B18" in z.clean.wind_types)) for z in zones],
        "zone_id string, has_onshore boolean, has_offshore boolean",
    )
    final = r.derive_wind_total(filled, wind_zones).withColumn("built_at", F.lit(built_at))
    typed = [F.col(c).cast("double") if c in r.VALUE_COLUMNS else (F.col(c).cast("smallint") if c == "price_mtu_minutes" else F.col(c)) for c in r.OUTPUT_COLUMNS]
    return final.select(*typed).persist(StorageLevel.MEMORY_AND_DISK)


# --- the run ----------------------------------------------------------------------------------------


def run_build(
    allow_shrink: bool = False, lock_path: Path = LOCK_PATH, lock_wait: timedelta = LOCK_WAIT, held_lock: RunLock | None = None, spark=None,
) -> int:
    """One full rebuild; returns the exit code. Logs the runtime of every stage.

    Standalone it takes the run lock and starts and stops its own Spark session. The hourly chain passes `held_lock` (already held:
    nothing is acquired or released here) and `spark` (a shared session: never stopped here).
    """
    cfg = load_zones()
    stages: dict[str, float] = {}
    began = time.perf_counter()
    try:
        t = time.perf_counter()
        lock, owned = enter_lock(held_lock, lock_path, cfg.global_.incremental.stale_lock_hours, lock_wait)
        stages["wait for run lock"] = time.perf_counter() - t
    except LockWaitTimeout as exc:
        logger.error("Build not started: %s", exc)
        return EXIT_NO_LOCK
    engine = advisory = started_here = None
    try:
        engine = db.get_engine()
        advisory = engine.connect()
        if not advisory.exec_driver_sql("SELECT pg_try_advisory_lock(%s)", (ADVISORY_KEY,)).scalar_one():
            logger.error("Build not started: another clean build is using %s", STAGING)
            return EXIT_NO_LOCK
        try:
            db.apply_sql_file(DDL_PATH, engine)
            built_at = datetime.now(UTC)
            t = time.perf_counter()
            spans = r.timeline_spans(cfg, latest_raw_hours(engine, cfg))
            expected = {zone: r.expected_hours(span) for zone, span in spans.items()}
            if spark is None:
                spark = started_here = get_spark("clean-zone-hourly")
            stages["start Spark, plan"] = time.perf_counter() - t

            t = time.perf_counter()
            frame = build_frame(spark, engine, cfg, built_at, spans)
            with engine.begin() as conn:
                conn.exec_driver_sql(f"TRUNCATE {STAGING}")
            frame.write.format("jdbc").options(**{**jdbc_options("write"), **STAGING_WRITE_OVERRIDES}).option("dbtable", STAGING).mode("append").save()
            stages["Spark build + write staging"] = time.perf_counter() - t

            with engine.connect() as conn:
                staged = zone_counts(conn, STAGING)
            if staged != expected:
                logger.error("Staging rows per zone differ from the expected hours: staged %s, expected %s", staged, expected)
                return EXIT_FAILED
            logger.info("Staging holds the expected hours per zone: %s", staged)

            t = time.perf_counter()
            try:
                with engine.begin() as conn:
                    changes = swap_in_transaction(conn, STAGING, FINAL, allow_shrink)
            except SwapRefused as exc:
                logger.error("%s", exc)
                return EXIT_SWAP_REFUSED
            stages["swap (one transaction)"] = time.perf_counter() - t
            for zone, (before, after) in changes.items():
                logger.info("   %-8s rows %7d -> %7d (%+d)", zone, before, after, after - before)

            t = time.perf_counter()
            with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
                conn.exec_driver_sql(f"VACUUM (ANALYZE) {FINAL}")
            stages["VACUUM ANALYZE"] = time.perf_counter() - t
        finally:
            if started_here is not None:
                started_here.stop()
    except Exception:  # noqa: BLE001 - log the cause, exit non-zero, and still release both locks below
        logger.exception("The clean build failed")
        return EXIT_FAILED
    finally:
        try:
            if advisory is not None:
                advisory.exec_driver_sql("SELECT pg_advisory_unlock(%s)", (ADVISORY_KEY,))
        finally:
            if advisory is not None:
                advisory.close()
            if engine is not None:
                engine.dispose()
            if owned:
                lock.release()
    for name, seconds in stages.items():
        logger.info("   %-30s %7.1f s", name, seconds)
    logger.info("Full rebuild finished in %.1f s", time.perf_counter() - began)
    return EXIT_OK


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Rebuild clean.zone_hourly from the raw tables with Spark.")
    parser.add_argument("--allow-shrink", action="store_true", help="allow a zone to end up with fewer rows than it has now (a deliberate rebuild)")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    return run_build(allow_shrink=args.allow_shrink)


if __name__ == "__main__":
    sys.exit(main())
