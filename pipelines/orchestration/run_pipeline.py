"""The hourly pipeline: ingestion -> clean build -> quality run -> analytics build, in ONE process under ONE run lock.

Command line:
    python -m pipelines.orchestration.run_pipeline [--dry-run] [--skip-ingestion] [--components prices,quantities,weather]
                                                   [--zone Z] [--lock-wait-minutes 10]

What a run does
 1. check the ops schema; take the run lock ONCE for all stages (wait up to --lock-wait-minutes, default 10; if it stays held, write an
    ops.runs row with status 'skipped_lock_held' and exit 3, so every scheduled hour leaves a trace);
 2. housekeeping: delete spark-* / blockmgr-* directories older than a day from spark.local.dir (and nothing else);
 3. write one ops.runs row (entry_point 'run_pipeline', git commit and dirty flag) and one ops.run_stages row per stage;
 4. run the stages in order. The clean, quality and analytics builds receive the held lock (they do not take it again) and ONE shared
    Spark session, which is stopped in a finally.
Stage policy
 - Failed ingestion CHUNKS (the stage's own exit code stays 1) do not stop the chain: the later stages rebuild from what is stored, and the
   freshness report shows what is behind. The ingestion stage is recorded 'partial' and, if every other stage is ok, the run is 'partial'
   with exit code 6; its message says how many chunks failed ('partial: 12 of 40 chunks failed (5 of 12 groups)').
 - A stage that raises, or returns non-zero (ingestion crashing, or clean/quality/analytics returning 1, 3 or 5), fails; every later stage is
   recorded 'skipped' and the run exits 1 (status 'failed'). The log says which tables are still the previous good ones (see FAILURE_NOTES).
 - Weather is fetched only for zones that are due (`weather_min_interval_hours`); not-due zones are 'skipped' items, never failures.
   `--force-weather` fetches regardless.
Exit codes: 0 all stages ok (series 'behind' only make the run status 'warning'); 1 a stage failed or was refused, or the run crashed;
2 usage error; 3 the run lock was held for the whole wait; 4 the ops schema is missing (an admin must run sql/006_ops_schema_admin.sql);
6 partial: all stages finished, but some downloads failed after their retries (before 7 Nov 2026 this case was exit 1).
Each stage's own exit code (3 or 5 for the builds) is kept in its ops.run_stages row. The four commands also work on their own.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from collections.abc import Callable, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from sqlalchemy.engine import Connection, Engine

from pipelines.common import db
from pipelines.common.config import ZonesConfig, load_zones
from pipelines.common.spark import SPARK_TMP_DIR
from pipelines.ingestion import entsoe_prices, entsoe_quantities, openmeteo_weather
from pipelines.ingestion.entsoe_common import REPO_ROOT
from pipelines.orchestration import housekeeping
from pipelines.orchestration import run_incremental as ri
from pipelines.orchestration.lock import LockWaitTimeout, RunLock, acquire_waiting, pid_alive, read_lock
from pipelines.orchestration.run_log import LogTables, RunLog, git_state, schema_exists
from pipelines.orchestration.windows import COMPONENTS, plan_windows, read_latest

logger = logging.getLogger(__name__)

EXIT_OK, EXIT_FAILED, EXIT_USAGE, EXIT_LOCK_HELD, EXIT_NO_OPS_SCHEMA = 0, 1, 2, 3, 4
EXIT_PARTIAL = ri.EXIT_PARTIAL  # 6: every stage finished, but some downloads failed after their retries
ENTRY_POINT = "run_pipeline"
LOCK_WAIT_MINUTES = 10
STAGE_NAMES = ("ingestion", "clean", "quality", "analytics")
# What a failed stage leaves behind, said in the log and in the stage row. Be exact: the quality stage replaces its two tables in TWO transactions.
FAILURE_NOTES = {
    "ingestion": "raw tables: every chunk replaces only its own window in one transaction, so rows already stored stay as they were",
    "clean": "clean.zone_hourly is replaced in one transaction, so the previous good table stays in place",
    "quality": (
        "clean.quality_flags and clean.anomaly_scores are replaced in two separate transactions: if the failure came after the flags were "
        "replaced, the new flags sit next to the previous scores; the next successful run repairs this, and analytics is skipped meanwhile"
    ),
    "analytics": "the four analytics tables are replaced in one transaction, so the previous good tables stay in place",
}


@dataclass
class StageOutcome:
    """What a stage reports: its own exit code, a short message, and whether the later stages may still run."""

    exit_code: int
    message: str = ""
    proceed: bool = True  # False = skip every later stage
    behind: bool = False  # ingestion only: some series are behind (run status 'warning')
    partial: bool = False  # ingestion only: some downloads failed after their retries; the stage row says 'partial', not 'failed'
    headline: str = ""  # ingestion only: 'partial: 12 of 40 chunks failed (5 of 12 groups)', also put in front of the run message


class SharedSpark:
    """ONE Spark session for the clean, quality and analytics stages: started on first use, stopped by `stop()` (call it in a finally)."""

    def __init__(self, start: Callable[[], Any] | None = None) -> None:
        self._start, self._session, self.started = start, None, 0

    def get(self) -> Any:
        if self._session is None:
            if self._start is None:
                from pipelines.common.spark import get_spark

                self._session = get_spark("run-pipeline")
            else:
                self._session = self._start()
            self.started += 1
        return self._session

    def release_cache(self) -> None:
        """Drop cached DataFrames between stages (each stage persists its own tables and does not unpersist them)."""
        if self._session is not None:
            self._session.catalog.clearCache()

    def stop(self) -> None:
        if self._session is not None:
            try:
                self._session.stop()
            finally:
                self._session = None


@dataclass
class Context:
    """Everything a stage may need; built once per run."""

    cfg: ZonesConfig
    now: datetime
    engine: Engine
    log: RunLog
    run_id: int
    lock: RunLock
    spark: SharedSpark
    components: Sequence[str]
    zone_ids: Sequence[str]
    extras: dict[str, Any] = field(default_factory=dict)
    force_weather: bool = False


@dataclass(frozen=True)
class Stage:
    name: str
    run: Callable[[Context], StageOutcome]


def builds_outcome(name: str, code: int) -> StageOutcome:
    """A clean/quality/analytics build returned `code`: 0 is ok, anything else (1 failed, 3 no lock, 5 refused) stops the chain."""
    return StageOutcome(code, "ok" if code == 0 else f"{name} returned exit code {code}", proceed=code == 0)


def ingestion_stage(loaders: dict | None = None) -> Stage:
    def run(ctx: Context) -> StageOutcome:
        use = loaders if loaders is not None else ri.default_loaders(ctx.cfg, ctx.engine.begin, ctx.now)
        outcome = ri.run_ingestion(ctx.cfg, ctx.now, ctx.components, ctx.zone_ids, ctx.engine, use, ctx.log, ctx.run_id, force_weather=ctx.force_weather)
        # failed chunks do NOT stop the chain: the later stages rebuild from what is stored. The stage is 'partial' (its own exit code stays 1).
        return StageOutcome(
            EXIT_FAILED if outcome.failed else EXIT_OK, outcome.message, proceed=True, behind=bool(outcome.behind),
            partial=bool(outcome.failed), headline=outcome.headline,
        )

    return Stage("ingestion", run)


def default_stages(loaders: dict | None = None) -> list[Stage]:
    """The real chain. The build modules are imported here so that importing this module needs neither Spark nor scikit-learn."""

    def clean(ctx: Context) -> StageOutcome:
        from pipelines.processing import clean_zone_hourly

        return builds_outcome("clean", clean_zone_hourly.run_build(held_lock=ctx.lock, spark=ctx.spark.get()))

    def quality(ctx: Context) -> StageOutcome:
        from pipelines.quality import run_quality

        return builds_outcome("quality", run_quality.run_quality(held_lock=ctx.lock, spark=ctx.spark.get()))

    def analytics(ctx: Context) -> StageOutcome:
        from pipelines.processing import build_analytics

        return builds_outcome("analytics", build_analytics.run_build(held_lock=ctx.lock, spark=ctx.spark.get()))

    return [ingestion_stage(loaders), Stage("clean", clean), Stage("quality", quality), Stage("analytics", analytics)]


# --- running the chain ------------------------------------------------------------------------------


def run_stages(stages: Sequence[Stage], ctx: Context, skip: dict[str, str]) -> list[tuple[str, str, int | None, float, str]]:
    """Run the stages in order and write one ops.run_stages row each. Returns (stage, status, exit code, seconds, message) per stage.

    `skip` maps a stage name to the reason it is not run on request (for example --skip-ingestion).
    """
    summary: list[tuple[str, str, int | None, float, str]] = []
    stop_reason: str | None = None
    for seq, stage in enumerate(stages, start=1):
        if stage.name in skip:
            ctx.log.skip_stage(ctx.run_id, seq, stage.name, skip[stage.name])
            summary.append((stage.name, "skipped", None, 0.0, skip[stage.name]))
            logger.info("Stage %d %s: skipped (%s)", seq, stage.name, skip[stage.name])
            continue
        if stop_reason is not None:
            ctx.log.skip_stage(ctx.run_id, seq, stage.name, stop_reason)
            summary.append((stage.name, "skipped", None, 0.0, stop_reason))
            logger.error("Stage %d %s: SKIPPED, %s", seq, stage.name, stop_reason)
            continue
        started = datetime.now(UTC)
        ctx.log.start_stage(ctx.run_id, seq, stage.name, started)
        logger.info("Stage %d %s: started", seq, stage.name)
        t0 = time.perf_counter()
        try:
            outcome = stage.run(ctx)
        except Exception as exc:  # noqa: BLE001 - a raising stage fails the stage, never the lock release or the run row
            logger.exception("Stage %s raised", stage.name)
            outcome = StageOutcome(EXIT_FAILED, f"raised {type(exc).__name__}: {exc}"[:500], proceed=False)
        finally:
            ctx.spark.release_cache()
        seconds = time.perf_counter() - t0
        status = "ok" if outcome.exit_code == 0 else ("partial" if outcome.partial else "failed")
        message = outcome.message
        if outcome.exit_code != 0:
            message = f"{message}; {FAILURE_NOTES[stage.name]}" if message else FAILURE_NOTES[stage.name]
            logger.log(logging.WARNING if outcome.partial else logging.ERROR, "Stage %s %s (exit code %d): %s", stage.name, status.upper(), outcome.exit_code, message)
        ctx.log.finish_stage(ctx.run_id, stage.name, status, outcome.exit_code, datetime.now(UTC), seconds, message)
        ctx.extras.setdefault("behind", False)
        ctx.extras["behind"] = ctx.extras["behind"] or outcome.behind
        if outcome.headline:
            ctx.extras["headline"] = outcome.headline
        summary.append((stage.name, status, outcome.exit_code, seconds, message))
        logger.info("Stage %d %s: %s in %.1f s", seq, stage.name, status, seconds)
        if not outcome.proceed:
            stop_reason = f"skipped because {stage.name} failed"
    return summary


def run(
    cfg: ZonesConfig,
    now: datetime,
    components: Sequence[str],
    zone_ids: Sequence[str],
    args_text: str,
    engine: Engine,
    begin: Callable[[], AbstractContextManager[Connection]],
    stages: Sequence[Stage],
    skip_ingestion: bool = False,
    lock_path: Path = ri.LOCK_PATH,
    lock_wait: timedelta = timedelta(minutes=LOCK_WAIT_MINUTES),
    log_file: str | None = None,
    tables: LogTables = LogTables(),
    apply_ddl: bool = True,
    ops_ready: Callable[[Engine], bool] = schema_exists,
    repo_root: Path = REPO_ROOT,
    spark_tmp_dir: Path | None = SPARK_TMP_DIR,
    spark: SharedSpark | None = None,
    force_weather: bool = False,
) -> int:
    """One real chain run (writes data and the run log). Returns the exit code."""
    if not ops_ready(engine):
        logger.error("The schema 'ops' does not exist. An admin must create it once; run this in a shell:\n    %s", ri.ADMIN_COMMAND)
        return EXIT_NO_OPS_SCHEMA
    log = RunLog(begin, tables)
    shown_components = [] if skip_ingestion else list(components)
    commit, dirty = git_state(repo_root)
    lock = RunLock(lock_path, cfg.global_.incremental.stale_lock_hours)
    try:
        acquire_waiting(lock, lock_wait)
    except LockWaitTimeout as exc:
        logger.error("Not started: %s", exc)
        try:  # the trace of a skipped hour; the run is not blocked by a failure to write it
            if apply_ddl:
                for ddl in ri.OPS_DDLS:
                    db.apply_sql_file(ddl, engine)
            run_id = log.record_lock_held(now, shown_components, zone_ids, args_text, commit, dirty, os.getpid(), log_file, ENTRY_POINT, str(exc)[:2000])
            logger.error("Recorded run %d with status 'skipped_lock_held'", run_id)
        except Exception:  # noqa: BLE001
            logger.exception("Could not record the skipped run in ops.runs")
        return EXIT_LOCK_HELD
    shared = spark if spark is not None else SharedSpark()
    try:
        if spark_tmp_dir is not None:
            housekeeping.clean_spark_tmp(spark_tmp_dir)
        if apply_ddl:
            for ddl in (entsoe_prices.DDL_PATH, entsoe_quantities.DDL_PATH, openmeteo_weather.DDL_PATH, *ri.OPS_DDLS):
                db.apply_sql_file(ddl, engine)
        log.abandon_unfinished(datetime.now(UTC))
        run_id = log.start(
            now, shown_components or ["none"], zone_ids, args_text, commit, dirty, os.getpid(), log_file, "; ".join(lock.notes) or None, ENTRY_POINT,
        )
        logger.info("Run %d started: stages=%s git=%s dirty=%s", run_id, ",".join(s.name for s in stages), commit, dirty)
        for note in lock.notes:
            logger.warning("%s", note)
        ctx = Context(cfg, now, engine, log, run_id, lock, shared, components, zone_ids, force_weather=force_weather)
        try:
            summary = run_stages(stages, ctx, {"ingestion": "--skip-ingestion"} if skip_ingestion else {})
        except Exception as exc:  # noqa: BLE001 - always close the run row
            logger.exception("Run %d failed unexpectedly", run_id)
            log.finish(run_id, datetime.now(UTC), "failed", EXIT_FAILED, f"unexpected {type(exc).__name__}: {exc}"[:2000])
            return EXIT_FAILED
        failed = [s for s in summary if s[1] == "failed"]
        partial = [s for s in summary if s[1] == "partial"]
        # precedence: a failed stage beats partial downloads, which beat 'series behind', which beat ok
        status = "failed" if failed else ("partial" if partial else ("warning" if ctx.extras.get("behind") else "ok"))
        exit_code = EXIT_FAILED if failed else (EXIT_PARTIAL if partial else EXIT_OK)
        message = "; ".join(f"{name} {st}" + (f" {sec:.0f}s" if st != "skipped" else "") for name, st, _, sec, _ in summary)
        if ctx.extras.get("headline"):
            message = f"{ctx.extras['headline']}; {message}"
        log.finish(run_id, datetime.now(UTC), status, exit_code, message)
        for name, st, code, sec, msg in summary:
            logger.info("   %-10s %-8s exit %-4s %7.1f s  %s", name, st, "-" if code is None else code, sec, msg[:160])
        logger.info("Run %d finished: status=%s exit_code=%d", run_id, status, exit_code)
        return exit_code
    finally:
        try:
            shared.stop()
        finally:
            lock.release()


# --- dry run and command line -----------------------------------------------------------------------


def dry_run_lines(
    cfg: ZonesConfig, now: datetime, engine: Engine, components: Sequence[str], zone_ids: Sequence[str], skip_ingestion: bool,
    lock_path: Path = ri.LOCK_PATH, spark_tmp_dir: Path | None = SPARK_TMP_DIR, force_weather: bool = False,
) -> list[str]:
    """What a real run would do. Reads the database and the lock file; writes, locks and deletes nothing."""
    info = read_lock(lock_path)
    if lock_path.exists() and info is not None and pid_alive(info.pid):
        lines = [f"Lock: HELD by pid {info.pid} since {info.started_at:%Y-%m-%dT%H:%M:%SZ}; a real run would wait up to {LOCK_WAIT_MINUTES} min"]
    else:
        lines = ["Lock: free (a real run takes it once for all stages)"]
    if spark_tmp_dir is not None:
        result = housekeeping.clean_spark_tmp(spark_tmp_dir, dry_run=True)
        lines.append(f"Housekeeping: would delete {len(result.candidates)} old Spark directories in {spark_tmp_dir}" + "".join(f"\n    {p.name}" for p in result.candidates))
    if skip_ingestion:
        lines.append("Stage 1 ingestion: skipped (--skip-ingestion)")
    else:
        windows = plan_windows(cfg, read_latest(engine), now, components, zone_ids or None)
        last_weather = {} if force_weather else ri.weather_last_success_for_dry_run(engine)
        lines.append(f"Stage 1 ingestion: {len(windows)} windows (nothing is fetched)")
        lines += [f"    {line}" for line in ri.describe_plan(windows, cfg, now, last_weather, force_weather)]
    lines += [
        "Stage 2 clean: full rebuild of clean.zone_hourly (shared Spark session)",
        "Stage 3 quality: rule flags, Isolation Forest, report (shared Spark session)",
        "Stage 4 analytics: full rebuild of analytics.zone_hourly/daily/monthly/yearly (shared Spark session)",
        "Policy: failed ingestion chunks do not stop the chain; any other failed stage skips every later one; exit 1 if anything failed",
    ]
    return lines


def main(argv: list[str] | None = None) -> int:
    """Command line entry point; returns the exit code."""
    parser = argparse.ArgumentParser(description="Hourly pipeline: ingestion, clean build, quality run, analytics build under one run lock.")
    parser.add_argument("--dry-run", action="store_true", help="print the plan and stop (reads the database, writes, locks and deletes nothing)")
    parser.add_argument("--skip-ingestion", action="store_true", help="run only the clean, quality and analytics stages")
    parser.add_argument("--components", default=",".join(COMPONENTS), help=f"ingestion components, comma list from {', '.join(COMPONENTS)}")
    parser.add_argument("--zone", action="append", default=[], help="ingestion zone id (repeatable; default: all with api: true)")
    parser.add_argument("--force-weather", action="store_true", help="fetch weather for every zone even if its last fetch is newer than weather_min_interval_hours")
    parser.add_argument("--lock-wait-minutes", type=int, default=LOCK_WAIT_MINUTES, help="how long to wait for the run lock before giving up with exit 3 (default 10)")
    args = parser.parse_args(argv)
    components = [c.strip() for c in args.components.split(",") if c.strip()]
    unknown = set(components) - set(COMPONENTS)
    if unknown:
        parser.error(f"unknown component(s) {sorted(unknown)}; known: {list(COMPONENTS)}")
    if args.lock_wait_minutes < 0:
        parser.error("--lock-wait-minutes must be 0 or more")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    now = datetime.now(UTC)
    cfg = load_zones()
    engine = db.get_engine()
    try:
        if args.dry_run:
            logger.info("DRY RUN at %s (nothing is fetched, locked, written or deleted)", f"{now:%Y-%m-%dT%H:%M:%SZ}")
            for line in dry_run_lines(cfg, now, engine, components, args.zone, args.skip_ingestion, force_weather=args.force_weather):
                logger.info("%s", line)
            return EXIT_OK
        log_path = ri.setup_file_logging(ri.LOGS_DIR, now, "run_pipeline")
        try:
            return run(
                cfg, now, components, args.zone, " ".join(argv if argv is not None else sys.argv[1:]), engine, engine.begin, default_stages(),
                skip_ingestion=args.skip_ingestion, lock_wait=timedelta(minutes=args.lock_wait_minutes), log_file=log_path.relative_to(REPO_ROOT).as_posix(),
                force_weather=args.force_weather,
            )
        except Exception:  # noqa: BLE001 - make sure a crash before the run row exists still reaches the log file
            logger.exception("The run could not start or finish")
            return EXIT_FAILED
    finally:
        engine.dispose()


if __name__ == "__main__":
    sys.exit(main())
