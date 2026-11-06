"""Run the quality layer (part B): rule flags with Spark, Isolation Forest scores, and the quality report.

Command line:  python -m pipelines.quality.run_quality

Steps (each timed; the run is meant to take under three minutes):
 1. take the run lock shared with the incremental update and the clean build (waiting up to 15 minutes) and a PostgreSQL advisory lock
    for the staging tables, then apply sql/009 and write the 'running' row of ops.quality_runs;
 2. Spark reads clean.zone_hourly, applies every rule (pipelines/processing/quality_rules.py) and appends the flags to
    clean.quality_flags_staging after a TRUNCATE; ONE transaction then replaces clean.quality_flags from it; Spark stops;
 3. pandas reads the same table; one Isolation Forest per zone (pipelines/quality/anomaly_scores.py); scores go to staging and ONE
    transaction replaces clean.anomaly_scores; the forest is validated against the rule flags just written;
 4. the report: rows in ops.quality_report and logs/quality_report_<UTC>.md (both from the same rows);
 5. VACUUM (ANALYZE) the two tables, and a check that clean.zone_hourly is exactly as it was at the start.
Nothing in clean.zone_hourly is changed. Not wired into the hourly run.
Exit codes: 0 done; 1 failed; 3 could not get a lock; 5 the replace was refused (empty scores).
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pandas as pd
from sqlalchemy.engine import Engine

from pipelines.common import db
from pipelines.common.config import load_zones
from pipelines.common.spark import get_spark, jdbc_options
from pipelines.ingestion.entsoe_common import REPO_ROOT
from pipelines.orchestration.lock import LockWaitTimeout, RunLock, enter_lock
from pipelines.orchestration.run_incremental import LOCK_PATH
from pipelines.orchestration.run_log import git_state
from pipelines.processing import quality_rules as rules
from pipelines.quality import anomaly_scores as scores_mod
from pipelines.quality import quality_report as report
from pipelines.quality import quality_store as store

logger = logging.getLogger(__name__)

DDL_PATH = REPO_ROOT / "sql" / "009_clean_quality.sql"
LOGS_DIR = REPO_ROOT / "logs"
LOCK_WAIT = timedelta(minutes=15)
ADVISORY_KEY = 80_000_009  # one quality run at a time may use the staging tables
PARTITIONS = 8
EXIT_OK, EXIT_FAILED, EXIT_NO_LOCK, EXIT_REFUSED = 0, 1, 3, 5
FINGERPRINT_SQL = (
    "SELECT count(*), max(built_at), "
    "sum(round((coalesce(price_eur_mwh, 0) + coalesce(load_actual_mw, 0) + coalesce(solar_actual_mw, 0) + coalesce(wind_total_actual_mw, 0)) * 100)::bigint) "
    "FROM clean.zone_hourly"
)


def fingerprint(engine: Engine) -> tuple:
    """(rows, newest built_at, an exact integer checksum over four value columns) of clean.zone_hourly: equal before and after means nothing was touched.

    The checksum rounds to 0.01 and sums integers: a float sum differs in the last digits with the order of a parallel plan."""
    with engine.connect() as conn:
        return tuple(conn.exec_driver_sql(FINGERPRINT_SQL).one())


def read_clean_spark(spark, engine: Engine):
    """clean.zone_hourly as a persisted Spark DataFrame, read in parallel over the hour."""
    with engine.connect() as conn:
        low, high = conn.exec_driver_sql("SELECT min(utc_timestamp), max(utc_timestamp) FROM clean.zone_hourly").one()
    fmt = "%Y-%m-%d %H:%M:%S"
    reader = (
        spark.read.format("jdbc").options(**jdbc_options("read")).option("dbtable", "clean.zone_hourly").option("partitionColumn", "utc_timestamp")
        .option("lowerBound", low.astimezone(UTC).strftime(fmt)).option("upperBound", (high.astimezone(UTC) + timedelta(seconds=1)).strftime(fmt))
        .option("numPartitions", str(PARTITIONS))
    )
    return reader.load().repartition("zone_id").persist()


def start_run(engine: Engine, started_at: datetime, sha: str) -> int:
    commit, dirty = git_state(REPO_ROOT)
    with engine.begin() as conn:
        conn.exec_driver_sql("UPDATE ops.quality_runs SET status = 'abandoned', message = 'the process ended without finishing the run' WHERE status = 'running'")
        return conn.exec_driver_sql(
            "INSERT INTO ops.quality_runs (started_at, status, git_commit, git_dirty, thresholds_sha) VALUES (%s, 'running', %s, %s, %s) RETURNING quality_run_id",
            (started_at, commit, dirty, sha),
        ).scalar_one()


def finish_run(engine: Engine, run_id: int, status: str, exit_code: int, stages: dict[str, float], versions: str | None, report_file: str | None, message: str) -> None:
    with engine.begin() as conn:
        conn.exec_driver_sql(
            "UPDATE ops.quality_runs SET finished_at = %s, status = %s, exit_code = %s, stage_seconds = %s, model_version = %s, report_file = %s, message = %s "
            "WHERE quality_run_id = %s",
            (datetime.now(UTC), status, exit_code, json.dumps({k: round(v, 1) for k, v in stages.items()}), versions, report_file, message, run_id),
        )


def run_quality(lock_path: Path = LOCK_PATH, lock_wait: timedelta = LOCK_WAIT, held_lock: RunLock | None = None, spark=None) -> int:
    """One full quality run; returns the exit code.

    Standalone it takes the run lock and starts and stops its own Spark session (stopped after the rules, to free memory for the
    Isolation Forest). The hourly chain passes `held_lock` (nothing acquired or released here) and a shared `spark` (never stopped
    here; the cached clean table is released instead).
    """
    cfg = load_zones()
    qc, zones = cfg.global_.quality, cfg.zones
    stages: dict[str, float] = {}
    began = time.perf_counter()
    started_at = datetime.now(UTC)
    try:
        t = time.perf_counter()
        lock, owned = enter_lock(held_lock, lock_path, cfg.global_.incremental.stale_lock_hours, lock_wait)
        stages["wait for run lock"] = time.perf_counter() - t
    except LockWaitTimeout as exc:
        logger.error("Quality run not started: %s", exc)
        return EXIT_NO_LOCK
    engine = advisory = started_here = None
    run_id: int | None = None
    exit_code, message, report_file, versions = EXIT_FAILED, "failed", None, None
    try:
        engine = db.get_engine()
        advisory = engine.connect()
        if not advisory.exec_driver_sql("SELECT pg_try_advisory_lock(%s)", (ADVISORY_KEY,)).scalar_one():
            logger.error("Quality run not started: another run is using the staging tables")
            return EXIT_NO_LOCK
        try:
            db.apply_sql_file(DDL_PATH, engine)
            run_id = start_run(engine, started_at, rules.thresholds_sha(qc, zones))
            before = fingerprint(engine)

            t = time.perf_counter()
            if spark is None:
                spark = started_here = get_spark("quality-rules")
            clean = read_clean_spark(spark, engine)
            n_clean = clean.count()
            stages["start Spark, read clean table"] = time.perf_counter() - t

            t = time.perf_counter()
            store.write_flags_staging(engine, rules.all_flags(clean, qc, zones, started_at))
            stages["rules + write flag staging"] = time.perf_counter() - t
            if started_here is not None:
                started_here.stop()
                started_here = spark = None
            else:
                clean.unpersist()  # a shared session stays up; only this stage's cached table goes

            t = time.perf_counter()
            with engine.begin() as conn:
                old, new = store.replace_from_staging(conn, store.FLAGS_STAGING, store.FLAGS, store.FLAG_TABLE_COLUMNS, allow_empty=True)
            stages["replace flags (one transaction)"] = time.perf_counter() - t
            logger.info("clean.quality_flags: %d -> %d rows (clean table: %d rows)", old, new, n_clean)

            t = time.perf_counter()
            with engine.connect() as conn:
                frame = pd.read_sql(f"SELECT {', '.join(scores_mod.READ_COLUMNS)} FROM clean.zone_hourly ORDER BY zone_id, utc_timestamp", conn)
                flags = pd.read_sql("SELECT zone_id, utc_timestamp, rule, severity FROM clean.quality_flags", conn)
            frame["utc_timestamp"] = pd.to_datetime(frame["utc_timestamp"], utc=True)
            flags["utc_timestamp"] = pd.to_datetime(flags["utc_timestamp"], utc=True)
            scored = scores_mod.score_all(frame, qc)
            validation = scores_mod.validate_against_flags(scored, flags, qc)
            top = scores_mod.top_anomalies(scored, frame, 10)
            versions = ", ".join(sorted(scored["model_version"].unique()))
            stages["Isolation Forest (fit, score, validate)"] = time.perf_counter() - t

            t = time.perf_counter()
            out = scored.assign(built_at=started_at)[list(store.SCORE_TABLE_COLUMNS)]
            with engine.begin() as conn:
                store.write_scores_staging(conn, out)
                old, new = store.replace_from_staging(conn, store.SCORES_STAGING, store.SCORES, store.SCORE_TABLE_COLUMNS)
            stages["write scores + replace (one transaction)"] = time.perf_counter() - t
            logger.info("clean.anomaly_scores: %d -> %d rows", old, new)

            t = time.perf_counter()
            rows = report.build_rows(engine, validation, top)
            with engine.begin() as conn:
                report.store_rows(conn, run_id, rows)
            stages["report rows"] = time.perf_counter() - t

            t = time.perf_counter()
            with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
                conn.exec_driver_sql(f"VACUUM (ANALYZE) {store.FLAGS}")
                conn.exec_driver_sql(f"VACUUM (ANALYZE) {store.SCORES}")
            after = fingerprint(engine)
            if after != before:
                raise RuntimeError(f"clean.zone_hourly changed during the quality run: {before} -> {after}")
            stages["VACUUM ANALYZE, unchanged-check"] = time.perf_counter() - t

            commit, dirty = git_state(REPO_ROOT)
            header = {
                "run": run_id, "started": f"{started_at:%Y-%m-%d %H:%M:%S} UTC", "git commit": f"{commit} ({'uncommitted changes' if dirty else 'clean tree'})",
                "thresholds SHA-256": rules.thresholds_sha(qc, zones), "model version(s)": versions,
                "clean.zone_hourly": f"{before[0]:,} rows, unchanged by this run",
            }
            report_file = f"logs/{report.report_file_name(started_at)}"
            LOGS_DIR.mkdir(exist_ok=True)
            (REPO_ROOT / report_file).write_text(report.render_markdown(rows, header, stages), encoding="utf-8")
            exit_code, message = EXIT_OK, "ok"
            logger.info("Report written to %s", report_file)
        except store.StagingEmpty as exc:
            logger.error("%s", exc)
            exit_code, message = EXIT_REFUSED, str(exc)
        finally:
            if started_here is not None:
                started_here.stop()
    except Exception as exc:  # noqa: BLE001 - log the cause, exit non-zero, and still release both locks below
        logger.exception("The quality run failed")
        exit_code, message = EXIT_FAILED, f"{type(exc).__name__}: {exc}"[:500]
    finally:
        try:
            if run_id is not None:
                finish_run(engine, run_id, "ok" if exit_code == EXIT_OK else "failed", exit_code, stages, versions, report_file, message)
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
        logger.info("   %-45s %7.1f s", name, seconds)
    logger.info("Quality run finished in %.1f s (exit %d)", time.perf_counter() - began, exit_code)
    return exit_code


def main(argv: list[str] | None = None) -> int:
    argparse.ArgumentParser(description="Rule flags, Isolation Forest scores and the quality report for clean.zone_hourly.").parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    return run_quality()


if __name__ == "__main__":
    sys.exit(main())
