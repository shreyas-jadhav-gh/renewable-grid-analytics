"""Build the analytics layer (part C): analytics.zone_hourly, zone_daily, zone_monthly, zone_yearly, with Spark.

Command line:  python -m pipelines.processing.build_analytics

A full rebuild every time. Not wired into the hourly run yet. The steps:
 1. take the run lock of the incremental update (waiting up to 15 minutes) and a PostgreSQL advisory lock for the staging tables,
    BEFORE reading anything, so the clean tables cannot change under the build;
 2. Spark reads clean.zone_hourly, clean.quality_flags and clean.anomaly_scores (pipelines/processing/analytics_rules.py has the
    rules) and appends the four tables to their *_staging tables after a TRUNCATE; checks the staging counts;
 3. ONE PostgreSQL transaction replaces all four final tables from staging (DELETE then INSERT, so readers keep seeing the old tables
    until the commit); a failure leaves all four as they were;
 4. VACUUM (ANALYZE) outside the transaction.
Inputs are only read. A warning is logged if the quality flags or scores are older than the clean table they describe.
Exit codes: 0 built; 1 failed; 3 could not get a lock; 5 the swap was refused (empty staging or row counts that do not match).
"""

from __future__ import annotations

import logging
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from sqlalchemy.engine import Connection, Engine

from pipelines.common import db
from pipelines.common.config import ZonesConfig, load_zones
from pipelines.common.spark import get_spark, jdbc_options
from pipelines.ingestion.entsoe_common import REPO_ROOT
from pipelines.orchestration.lock import LockWaitTimeout, RunLock, enter_lock
from pipelines.orchestration.run_incremental import LOCK_PATH
from pipelines.processing import analytics_rules as a
from pipelines.processing.clean_zone_hourly import LOCK_WAIT, STAGING_WRITE_OVERRIDES, _bounds, _read, zone_counts
from pipelines.quality.quality_store import StagingEmpty, replace_from_staging

logger = logging.getLogger(__name__)

DDL_PATH = REPO_ROOT / "sql" / "010_analytics.sql"
ADVISORY_KEY = 80_000_010  # one build at a time may use the analytics staging tables
EXIT_OK, EXIT_FAILED, EXIT_NO_LOCK, EXIT_SWAP_REFUSED = 0, 1, 3, 5
# (name, column types); the final table is analytics.<name>, its staging table analytics.<name>_staging
TABLES: tuple[tuple[str, dict[str, str]], ...] = (
    ("zone_hourly", a.HOURLY_TYPES), ("zone_daily", a.DAILY_TYPES), ("zone_monthly", a.MONTHLY_TYPES), ("zone_yearly", a.YEARLY_TYPES),
)


class StagingMismatch(RuntimeError):
    """The staging tables do not agree with the clean table or with each other; nothing was swapped."""


# --- checks around the swap -------------------------------------------------------------------------


def staging_problems(conn: Connection, clean_counts: dict[str, int]) -> list[str]:
    """Reasons not to swap: hourly rows per zone differ from clean.zone_hourly, a table is empty, or the hours do not add up.

    The daily, monthly and yearly tables must account for exactly the hourly rows: the sum of hours_in_timeline per zone is the
    hourly row count. A mismatch means a local day or month was lost or counted twice.
    """
    problems: list[str] = []
    hourly = zone_counts(conn, "analytics.zone_hourly_staging")
    if hourly != clean_counts:
        problems.append(f"hourly rows per zone {hourly} differ from clean.zone_hourly {clean_counts}")
    for name in ("zone_daily", "zone_monthly", "zone_yearly"):
        sums = {z: int(n) for z, n in conn.exec_driver_sql(f"SELECT zone_id, sum(hours_in_timeline) FROM analytics.{name}_staging GROUP BY zone_id")}
        if sums != clean_counts:
            problems.append(f"{name}: hours_in_timeline per zone {sums} differ from the hourly rows {clean_counts}")
    return problems


def swap_all(conn: Connection, allow_empty: bool = False) -> dict[str, tuple[int, int]]:
    """Replace the four final tables from their staging tables on the caller's transaction; return {table: (rows before, rows after)}."""
    out: dict[str, tuple[int, int]] = {}
    for name, types in TABLES:
        out[name] = replace_from_staging(conn, f"analytics.{name}_staging", f"analytics.{name}", list(types), allow_empty)
    return out


def freshness_warnings(engine: Engine) -> list[str]:
    """Warn if clean.zone_hourly was rebuilt after the flags or scores were made: the error-flag exclusion could then be out of date."""
    with engine.connect() as conn:
        built = conn.exec_driver_sql("SELECT max(built_at) FROM clean.zone_hourly").scalar_one()
        flags = conn.exec_driver_sql("SELECT max(built_at) FROM clean.quality_flags").scalar_one()
        scores = conn.exec_driver_sql("SELECT max(built_at) FROM clean.anomaly_scores").scalar_one()
    out = []
    for label, stamp in (("quality_flags", flags), ("anomaly_scores", scores)):
        if stamp is None:
            out.append(f"clean.{label} is empty: no hour is excluded or marked from it")
        elif built is not None and stamp < built:
            out.append(f"clean.{label} (built {stamp:%Y-%m-%d %H:%M} UTC) is older than clean.zone_hourly (built {built:%Y-%m-%d %H:%M} UTC): run pipelines.quality.run_quality")
    return out


# --- the Spark side ---------------------------------------------------------------------------------


def build_frames(spark, engine: Engine, cfg: ZonesConfig, built_at: datetime):
    """The four tables as persisted Spark DataFrames, plus the exclusion counts: (hourly, daily, monthly, yearly, exclusions)."""
    from pyspark import StorageLevel

    clean = _read(spark, "(SELECT * FROM clean.zone_hourly) c", "utc_timestamp", _bounds(engine, "clean.zone_hourly"))
    flag_hours = _read(spark, "(SELECT zone_id, utc_timestamp, severity FROM clean.quality_flags WHERE severity IN ('error', 'warning')) f")
    scores = _read(spark, "(SELECT zone_id, utc_timestamp, is_anomaly FROM clean.anomaly_scores) s", "utc_timestamp", _bounds(engine, "clean.anomaly_scores"))
    zone_info = a.zone_info_frame(spark, cfg)
    value_factor_zones = {z.id: z.analytics.value_factors for z in cfg.zones}

    hourly = a.build_hourly(clean, flag_hours, scores, zone_info, cfg.global_.analytics, built_at).persist(StorageLevel.MEMORY_AND_DISK)
    kpi = a.add_kpi_columns(hourly)
    daily = a.daily_metrics(kpi, cfg.global_.analytics, built_at).persist(StorageLevel.MEMORY_AND_DISK)
    monthly = a.period_metrics(kpi, daily, a.MONTH_KEYS, cfg.global_.analytics, value_factor_zones, built_at)
    yearly = a.period_metrics(kpi, daily, a.YEAR_KEYS, cfg.global_.analytics, value_factor_zones, built_at)
    return hourly, daily, monthly, yearly, a.exclusion_counts(hourly)


def write_staging(engine: Engine, name: str, frame) -> None:
    """TRUNCATE analytics.<name>_staging and append the frame (small batches, no statement rewriting: see CLAUDE.md, pgjdbc deadlock)."""
    table = f"analytics.{name}_staging"
    with engine.begin() as conn:
        conn.exec_driver_sql(f"TRUNCATE {table}")
    frame.write.format("jdbc").options(**{**jdbc_options("write"), **STAGING_WRITE_OVERRIDES}).option("dbtable", table).mode("append").save()


# --- the run ----------------------------------------------------------------------------------------


def run_build(lock_path: Path = LOCK_PATH, lock_wait: timedelta = LOCK_WAIT, held_lock: RunLock | None = None, spark=None) -> int:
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
            logger.error("Build not started: another analytics build is using the staging tables")
            return EXIT_NO_LOCK
        try:
            db.apply_sql_file(DDL_PATH, engine)
            for warning in freshness_warnings(engine):
                logger.warning("%s", warning)
            built_at = datetime.now(UTC)
            with engine.connect() as conn:
                clean_counts = zone_counts(conn, "clean.zone_hourly")

            t = time.perf_counter()
            if spark is None:
                spark = started_here = get_spark("build-analytics")
            stages["start Spark"] = time.perf_counter() - t

            t = time.perf_counter()
            hourly, daily, monthly, yearly, exclusions = build_frames(spark, engine, cfg, built_at)
            frames = {"zone_hourly": a.hourly_output(hourly), "zone_daily": a.daily_output(daily), "zone_monthly": a.monthly_output(monthly), "zone_yearly": a.yearly_output(yearly)}
            stages["plan"] = time.perf_counter() - t

            for name, frame in frames.items():
                t = time.perf_counter()
                write_staging(engine, name, frame)
                stages[f"write staging {name}"] = time.perf_counter() - t

            for r in exclusions.collect():
                logger.info(
                    "   %-8s hours %7d | no price %6d | error-flagged %3d (of which with a price %3d: left out of every KPI)",
                    r["zone_id"], r["hours"], r["price_null_hours"], r["error_flag_hours"], r["error_flag_hours_with_price"],
                )

            t = time.perf_counter()
            try:
                with engine.begin() as conn:
                    problems = staging_problems(conn, clean_counts)
                    if problems:
                        raise StagingMismatch("; ".join(problems))
                    changes = swap_all(conn)
            except (StagingMismatch, StagingEmpty) as exc:
                logger.error("Swap refused, the analytics tables are unchanged: %s", exc)
                return EXIT_SWAP_REFUSED
            stages["swap (one transaction)"] = time.perf_counter() - t
            for name, (before, after) in changes.items():
                logger.info("   analytics.%-13s rows %8d -> %8d (%+d)", name, before, after, after - before)

            t = time.perf_counter()
            with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
                for name, _ in TABLES:
                    conn.exec_driver_sql(f"VACUUM (ANALYZE) analytics.{name}")
            stages["VACUUM ANALYZE"] = time.perf_counter() - t
        finally:
            if started_here is not None:
                started_here.stop()
    except Exception:  # noqa: BLE001 - log the cause, exit non-zero, and still release both locks below
        logger.exception("The analytics build failed")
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
    import argparse

    argparse.ArgumentParser(description="Rebuild the analytics tables from the clean tables with Spark.").parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    return run_build()


if __name__ == "__main__":
    sys.exit(main())
