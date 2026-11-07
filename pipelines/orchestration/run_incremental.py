"""Incremental update of the raw layer: new data plus a look-back window, safe to run unattended every hour.

Command line:
    python -m pipelines.orchestration.run_incremental [--components prices,quantities,weather] [--zone Z] [--dry-run]

What a run does: take the lock; read the newest loaded timestamp per series; plan one window per component,
zone and measure (windows.py); fetch each window with the EXISTING loaders (their parsers and guards are not
copied); record one `ops.run_items` row per component and zone; write the freshness report; release the lock.
Every window replaces only rows inside itself (proved in tests/test_incremental_window_scope.py), and the
no-shrink guard fails a chunk whose answer lacks values that are already stored there.

Weather is fetched only for zones that are due (config `weather_min_interval_hours` since the last successful fetch); the others are
logged as 'skipped' in ops.run_items. `--force-weather` fetches regardless.

Exit codes: 0 = fine (a series that is 'behind' only makes the run status 'warning'); 1 = the run crashed (status 'failed');
3 = another run holds the lock; 4 = the ops schema is missing (an admin must run sql/006_ops_schema_admin.sql);
6 = partial: some downloads failed after their retries, everything else finished (status 'partial', the message says how many chunks).
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sqlalchemy.engine import Connection, Engine

from pipelines.common import db
from pipelines.common.config import ZonesConfig, load_zones
from pipelines.ingestion import entsoe_prices, entsoe_quantities, openmeteo_weather
from pipelines.ingestion.entsoe_client import EntsoeClient
from pipelines.ingestion.entsoe_common import REPO_ROOT
from pipelines.ingestion.openmeteo_client import OpenMeteoClient
from pipelines.orchestration import freshness
from pipelines.orchestration.freshness import FreshnessRow
from pipelines.orchestration.lock import LockHeldError, RunLock
from pipelines.orchestration.run_log import ItemResult, LogTables, RunLog, git_state, schema_exists, schema_ready
from pipelines.orchestration.windows import COMPONENTS, Latest, Window, chunks_for, plan_windows, read_latest, split_weather_due

logger = logging.getLogger(__name__)

EXIT_OK, EXIT_CHUNK_FAILED, EXIT_LOCK_HELD, EXIT_NO_OPS_SCHEMA = 0, 1, 3, 4
EXIT_PARTIAL = 6  # some downloads failed after their retries but nothing else went wrong (EXIT_CHUNK_FAILED = 1 now means a crash)
LOGS_DIR = REPO_ROOT / "logs"
LOCK_PATH = LOGS_DIR / "run_incremental.lock"
OPS_DDL = REPO_ROOT / "sql" / "007_ops_run_log.sql"
OPS_STAGES_DDL = REPO_ROOT / "sql" / "011_ops_run_stages.sql"
OPS_PARTIAL_DDL = REPO_ROOT / "sql" / "012_ops_partial_status.sql"  # allows the stage status 'partial'; a no-op once applied
OPS_DDLS = (OPS_DDL, OPS_STAGES_DDL, OPS_PARTIAL_DDL)
OPS_ADMIN_SQL = "sql/006_ops_schema_admin.sql"
ADMIN_COMMAND = f"psql -U postgres -d grid_analytics -f {OPS_ADMIN_SQL}"
LoadFn = Callable[[Any], Any]  # one chunk in, a loader ChunkReport out (never raises for data or API problems)


# --- running the windows ----------------------------------------------------------------------------


def default_loaders(cfg: ZonesConfig, begin: Callable[[], AbstractContextManager[Connection]], now: datetime) -> dict[str, LoadFn]:
    """The real loaders, each with the no-shrink hook. API clients are created on first use.

    A missing token or similar setup error therefore fails only the components that need that client.
    """
    clients: dict[str, Any] = {}

    def entsoe() -> EntsoeClient:
        if "entsoe" not in clients:
            clients["entsoe"] = EntsoeClient()
        return clients["entsoe"]

    def meteo() -> OpenMeteoClient:
        if "meteo" not in clients:
            clients["meteo"] = OpenMeteoClient()
        return clients["meteo"]

    return {
        "prices": lambda chunk: entsoe_prices.load_chunk(entsoe(), begin, chunk, before_replace=entsoe_prices.shrink_guard),
        "quantities": lambda chunk: entsoe_quantities.load_chunk(entsoe(), begin, chunk, before_replace=entsoe_quantities.shrink_guard),
        "weather": lambda chunk: openmeteo_weather.load_chunk(meteo(), begin, chunk, now=now, before_replace=openmeteo_weather.shrink_guard),
    }


def chunk_label(chunk: Any) -> str:
    """A short name for a chunk of any loader, for error messages."""
    return getattr(chunk, "label", None) or f"{chunk.area} {chunk.month}"


def run_group(component: str, zone_id: str, windows: Sequence[Window], cfg: ZonesConfig, now: datetime, load: LoadFn) -> tuple[ItemResult, bool]:
    """Fetch every window of one component and zone; return (the run_items result, whether to stop the whole run).

    A failed chunk is counted and logged, and the remaining chunks still run. An unexpected exception
    (a bug, a missing token) fails the group but never the run. `abort` (the weather request budget is used
    up) stops the run, because every further request would fail the same way.
    """
    started = datetime.now(UTC)
    item = ItemResult(component, zone_id, min(w.start for w in windows), max(w.end for w in windows), started, started)
    errors: list[str] = []
    abort = False
    try:
        for window in windows:
            logger.info("%s: window %s (latest loaded %s)", component, window.label, f"{window.latest:%Y-%m-%dT%H:%MZ}" if window.latest else "none")
            for chunk in chunks_for(window, cfg, now):
                report = load(chunk)
                logger.log(logging.ERROR if report.status == "failed" else logging.INFO, "%s %s: %s", component, zone_id, report.line())
                if report.status == "ok":
                    item.chunks_ok += 1
                elif report.status == "empty":
                    item.chunks_empty += 1
                else:
                    item.chunks_failed += 1
                    errors.append(f"{chunk_label(chunk)}: {report.message}")
                item.rows_written += report.rows
                item.revised_values += report.revised_values or 0
                if getattr(report, "abort", False):
                    abort = True
                    break
            if abort:
                break
    except Exception as exc:  # noqa: BLE001 - an unattended run must survive a bug in one component
        item.chunks_failed += 1
        errors.append(f"unexpected {type(exc).__name__}: {exc}")
        logger.exception("%s %s: unexpected error", component, zone_id)
    item.finished_at = datetime.now(UTC)
    item.error_message = "; ".join(errors)[:2000] or None
    return item, abort


def execute(
    windows: Sequence[Window], cfg: ZonesConfig, now: datetime, loaders: Mapping[str, LoadFn], on_item: Callable[[ItemResult], None],
) -> list[ItemResult]:
    """Run all windows grouped by (component, zone); report each finished group through `on_item`."""
    groups: dict[tuple[str, str], list[Window]] = {}
    for window in windows:
        groups.setdefault((window.component, window.zone_id), []).append(window)
    results: list[ItemResult] = []
    for (component, zone_id), group in groups.items():
        item, abort = run_group(component, zone_id, group, cfg, now, loaders[component])
        on_item(item)
        results.append(item)
        if abort:
            logger.error("Stopping the run: the request budget is used up; the remaining groups were not run")
            break
    return results


# --- the whole run ----------------------------------------------------------------------------------


def setup_file_logging(logs_dir: Path, now: datetime, prefix: str = "run_incremental") -> Path:
    """Add a plain-text log file for this run (logs/<prefix>_<UTC time>.log) next to the console output."""
    logs_dir.mkdir(parents=True, exist_ok=True)
    path = logs_dir / f"{prefix}_{now:%Y%m%dT%H%M%SZ}.log"
    handler = logging.FileHandler(path, encoding="utf-8")
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    logging.getLogger().addHandler(handler)
    return path


@dataclass
class IngestionOutcome:
    """What the ingestion part of a run produced: the item results and the freshness report."""

    results: list[ItemResult]
    report: list[FreshnessRow]

    @property
    def ran(self) -> list[ItemResult]:
        """The groups that were fetched (a skipped group, weather not due, is not one of them)."""
        return [r for r in self.results if not r.skipped]

    @property
    def skipped(self) -> list[ItemResult]:
        return [r for r in self.results if r.skipped]

    @property
    def failed(self) -> list[ItemResult]:
        return [r for r in self.results if r.status == "failed"]

    @property
    def behind(self) -> list[FreshnessRow]:
        return [r for r in self.report if r.status == "behind"]

    @property
    def headline(self) -> str:
        """'partial: 12 of 40 chunks failed (5 of 12 groups)' when anything failed, else ''. Shows a fully offline hour (40 of 40) apart from a flaky download."""
        if not self.failed:
            return ""
        chunks = sum(r.chunks_ok + r.chunks_empty + r.chunks_failed for r in self.ran)
        return f"partial: {sum(r.chunks_failed for r in self.ran)} of {chunks} chunks failed ({len(self.failed)} of {len(self.ran)} groups)"

    @property
    def message(self) -> str:
        body = (
            f"{len(self.ran)} component/zone groups, {sum(r.rows_written for r in self.results)} rows written, "
            f"{sum(r.revised_values for r in self.results)} values revised, {len(self.failed)} groups with failed chunks, {len(self.behind)} series behind"
        )
        if self.skipped:
            body += f", {len(self.skipped)} weather groups not due"
        return f"{self.headline}; {body}" if self.headline else body


def run_ingestion(
    cfg: ZonesConfig, now: datetime, components: Sequence[str], zone_ids: Sequence[str], engine: Engine,
    loaders: Mapping[str, LoadFn], log: RunLog, run_id: int, latest: Latest | None = None, series_latest: freshness.SeriesLatest | None = None,
    force_weather: bool = False,
) -> IngestionOutcome:
    """Plan, fetch, and write the run items and the freshness report of run `run_id`; the caller holds the lock and owns the run row.

    A failed chunk is a result, not an error. An unexpected exception (planning, the database, the report) is NOT caught here:
    the standalone run turns it into exit code 1, and the hourly chain treats it as a failed stage that skips everything after it.
    Weather is fetched only for zones that are due (`weather_min_interval_hours` since their last success, or `force_weather`); a zone
    that is not due gets a run_items row with status 'skipped' and is never a failure.
    """
    known = latest if latest is not None else read_latest(engine)
    planned = plan_windows(cfg, known, now, components, zone_ids or None)
    last = log.last_success("weather") if any(w.component == "weather" for w in planned) and not force_weather else {}
    windows, not_due = split_weather_due(planned, last, now, cfg.global_.incremental.weather_min_interval_hours, force_weather)
    skipped = [ItemResult(w.component, w.zone_id, w.start, w.end, now, now, error_message=reason, skipped=True) for w, reason in not_due]
    for item in skipped:
        log.add_item(run_id, item)
        logger.info("%s %s: %s", item.component, item.zone_id, item.error_message)
    results = skipped + execute(windows, cfg, now, loaders, lambda item: log.add_item(run_id, item))
    report = freshness.compute_freshness(cfg, now, series_latest if series_latest is not None else freshness.read_series_latest(engine))
    log.add_freshness(run_id, report)
    for line in freshness.format_report(report):
        logger.info("%s", line)
    return IngestionOutcome(results, report)


def run(
    cfg: ZonesConfig,
    now: datetime,
    components: Sequence[str],
    zone_ids: Sequence[str],
    args_text: str,
    engine: Engine,
    begin: Callable[[], AbstractContextManager[Connection]],
    loaders: Mapping[str, LoadFn],
    lock_path: Path = LOCK_PATH,
    log_file: str | None = None,
    tables: LogTables = LogTables(),
    apply_ddl: bool = True,
    latest: Latest | None = None,
    series_latest: freshness.SeriesLatest | None = None,
    ops_ready: Callable[[Engine], bool] = schema_exists,
    repo_root: Path = REPO_ROOT,
    force_weather: bool = False,
) -> int:
    """One real run (writes data and the run log). Returns the exit code."""
    if not ops_ready(engine):
        logger.error("The schema 'ops' does not exist. An admin must create it once; run this in a shell:\n    %s", ADMIN_COMMAND)
        return EXIT_NO_OPS_SCHEMA
    lock = RunLock(lock_path, cfg.global_.incremental.stale_lock_hours)
    try:
        lock.acquire()
    except LockHeldError as exc:
        logger.error("Not started: %s", exc)
        return EXIT_LOCK_HELD
    try:
        if apply_ddl:
            for ddl in (entsoe_prices.DDL_PATH, entsoe_quantities.DDL_PATH, openmeteo_weather.DDL_PATH, *OPS_DDLS):
                db.apply_sql_file(ddl, engine)
        log = RunLog(begin, tables)
        log.abandon_unfinished(datetime.now(UTC))
        commit, dirty = git_state(repo_root)
        run_id = log.start(now, components, zone_ids, args_text, commit, dirty, os.getpid(), log_file, "; ".join(lock.notes) or None, "run_incremental")
        logger.info("Run %d started: components=%s zones=%s git=%s dirty=%s", run_id, ",".join(components), ",".join(zone_ids) or "all", commit, dirty)
        for note in lock.notes:
            logger.warning("%s", note)
        try:
            outcome = run_ingestion(cfg, now, components, zone_ids, engine, loaders, log, run_id, latest, series_latest, force_weather)
        except Exception as exc:  # noqa: BLE001 - always close the run row, then report the problem
            logger.exception("Run %d failed unexpectedly", run_id)
            log.finish(run_id, datetime.now(UTC), "failed", EXIT_CHUNK_FAILED, f"unexpected {type(exc).__name__}: {exc}"[:2000])
            return EXIT_CHUNK_FAILED
        status = "partial" if outcome.failed else ("warning" if outcome.behind else "ok")
        exit_code = EXIT_PARTIAL if outcome.failed else EXIT_OK
        message = outcome.message
        log.finish(run_id, datetime.now(UTC), status, exit_code, message)
        logger.info("Run %d finished: status=%s exit_code=%d; %s", run_id, status, exit_code, message)
        return exit_code
    finally:
        lock.release()


def weather_last_success_for_dry_run(engine: Engine) -> dict[str, datetime]:
    """Read-only: the last successful weather fetch per zone, or {} when the run log does not exist yet."""
    if not schema_ready(engine):
        return {}
    return RunLog(engine.begin).last_success("weather")  # a SELECT inside a transaction that commits nothing


def describe_plan(windows: Sequence[Window], cfg: ZonesConfig, now: datetime, last_weather: Mapping[str, datetime] | None = None, force_weather: bool = False) -> list[str]:
    """Lines for --dry-run: each window, the chunks it becomes (or why weather is not due), and nothing else."""
    lines = []
    windows, not_due = split_weather_due(windows, last_weather or {}, now, cfg.global_.incremental.weather_min_interval_hours, force_weather)
    lines += [f"{w.label}  SKIPPED, {reason}" for w, reason in not_due]
    for window in windows:
        chunks = chunks_for(window, cfg, now)
        seen = f"{window.latest:%Y-%m-%d %H:%M}" if window.latest else "none"
        lines.append(f"{window.label}  latest={seen}  chunks={len(chunks)}")
    return lines


def main(argv: list[str] | None = None) -> int:
    """Command line entry point; returns the exit code."""
    parser = argparse.ArgumentParser(description="Incremental update of prices, quantities and weather.")
    parser.add_argument("--components", default=",".join(COMPONENTS), help=f"comma list from {', '.join(COMPONENTS)} (default: all)")
    parser.add_argument("--zone", action="append", default=[], help="zone id from zones.yaml (repeatable; default: all with api: true)")
    parser.add_argument("--zones", type=Path, help="zones.yaml (default: config/zones.yaml)")
    parser.add_argument("--dry-run", action="store_true", help="print the planned windows and stop (reads the database, writes nothing, no API)")
    parser.add_argument("--force-weather", action="store_true", help="fetch weather for every zone even if its last fetch is newer than weather_min_interval_hours")
    args = parser.parse_args(argv)
    components = [c.strip() for c in args.components.split(",") if c.strip()]
    unknown = set(components) - set(COMPONENTS)
    if unknown:
        parser.error(f"unknown component(s) {sorted(unknown)}; known: {list(COMPONENTS)}")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    now = datetime.now(UTC)
    cfg = load_zones(args.zones)
    engine = db.get_engine()
    try:
        if args.dry_run:
            windows = plan_windows(cfg, read_latest(engine), now, components, args.zone or None)
            logger.info("DRY RUN at %s: %d windows (nothing is fetched or written)", f"{now:%Y-%m-%dT%H:%M:%SZ}", len(windows))
            last_weather = {} if args.force_weather else weather_last_success_for_dry_run(engine)
            for line in describe_plan(windows, cfg, now, last_weather, args.force_weather):
                logger.info("%s", line)
            return EXIT_OK
        log_path = setup_file_logging(LOGS_DIR, now)
        try:
            return run(
                cfg, now, components, args.zone, " ".join(argv if argv is not None else sys.argv[1:]), engine, engine.begin,
                default_loaders(cfg, engine.begin, now), log_file=log_path.relative_to(REPO_ROOT).as_posix(), force_weather=args.force_weather,
            )
        except Exception:  # noqa: BLE001 - make sure a crash before the run row exists still reaches the log file
            logger.exception("The run could not start or finish")
            return EXIT_CHUNK_FAILED
    finally:
        engine.dispose()


if __name__ == "__main__":
    sys.exit(main())
