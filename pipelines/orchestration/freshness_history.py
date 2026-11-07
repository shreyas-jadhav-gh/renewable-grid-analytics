"""How far behind each series was at each run: the numbers behind the per-series limits in config/zones.yaml. Read-only.

Command line:
    python -m pipelines.orchestration.freshness_history [--since ISO] [--until ISO] [--run-min N] [--run-max N] [--gap-hours 3]

Which runs count: the runs that wrote a freshness report, inside the range you give (`--since` inclusive and `--until` exclusive, UTC, on
`ops.runs.started_at`; or `--run-min`/`--run-max`, inclusive; the two kinds cannot be mixed), MINUS runs that had a failed download item
(their data are late because of the outage, not because of the source) and the first run after a gap longer than `--gap-hours` (the laptop
was asleep). The gap is measured against the previous run of ALL runs, so a range never hides a gap at its edge. The report lists every
included and every left-out run with the reason, so the same window can be reproduced exactly.

Two measures per series, in hours: `short_h` = expected - newest (negative = ahead of its threshold; positive = behind) and
`age_h` = run start - newest interval start. A limit is proposed as ceil(max age + margin), never below the series' current default
(see docs/data_dictionary.md); this module only prints the numbers.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy.engine import Connection

from pipelines.common import db
from pipelines.orchestration.run_log import LogTables

logger = logging.getLogger(__name__)

DEFAULT_GAP_HOURS = 3.0


@dataclass(frozen=True)
class RunRow:
    run_id: int
    started_at: datetime
    gap_hours: float | None  # hours since the previous run; None for the first run ever
    failed_items: int  # run_items with a failed chunk
    in_range: bool


@dataclass(frozen=True)
class SeriesStats:
    zone_id: str
    series: str
    n_runs: int
    short_min: float
    short_median: float
    short_p95: float
    short_max: float
    age_min: float
    age_median: float
    age_p95: float
    age_max: float
    n_behind: int


@dataclass(frozen=True)
class HistoryReport:
    included: list[RunRow]
    excluded: list[tuple[RunRow, str]]
    stats: list[SeriesStats]


def read_runs(conn: Connection, tables: LogTables, since: datetime | None, until: datetime | None, run_min: int | None, run_max: int | None) -> list[RunRow]:
    """Every run that has a freshness report, with its gap to the previous run (of all runs) and its failed-item count."""
    rows = conn.exec_driver_sql(
        f"""
        WITH r AS (
            SELECT run_id, started_at, extract(epoch FROM started_at - lag(started_at) OVER (ORDER BY started_at, run_id)) / 3600 AS gap_h
            FROM {tables.runs}
        )
        SELECT r.run_id, r.started_at, r.gap_h,
               (SELECT count(*) FROM {tables.items} i WHERE i.run_id = r.run_id AND (i.status = 'failed' OR i.chunks_failed > 0)) AS failed_items,
               (r.started_at >= COALESCE(%(since)s, '-infinity'::timestamptz) AND r.started_at < COALESCE(%(until)s, 'infinity'::timestamptz)
                AND r.run_id >= COALESCE(%(lo)s, 0) AND r.run_id <= COALESCE(%(hi)s, 9223372036854775807)) AS in_range
        FROM r
        WHERE EXISTS (SELECT 1 FROM {tables.freshness} f WHERE f.run_id = r.run_id)
        ORDER BY r.started_at, r.run_id
        """,
        {"since": since, "until": until, "lo": run_min, "hi": run_max},
    ).fetchall()
    return [RunRow(run_id, started, None if gap is None else float(gap), int(failed), bool(inside)) for run_id, started, gap, failed, inside in rows]


def classify(runs: Sequence[RunRow], gap_hours: float) -> tuple[list[RunRow], list[tuple[RunRow, str]]]:
    """Split the in-range runs into (included, [(left out, reason)])."""
    included: list[RunRow] = []
    excluded: list[tuple[RunRow, str]] = []
    for run in runs:
        if not run.in_range:
            continue
        reasons = []
        if run.failed_items:
            reasons.append(f"{run.failed_items} item(s) with failed downloads")
        if run.gap_hours is not None and run.gap_hours > gap_hours:
            reasons.append(f"first run after a {run.gap_hours:.1f} h gap")
        if reasons:
            excluded.append((run, "; ".join(reasons)))
        else:
            included.append(run)
    return included, excluded


def read_stats(conn: Connection, tables: LogTables, run_ids: Sequence[int]) -> list[SeriesStats]:
    """Per zone and series over the given runs (series that were never loaded have no row and no statistics)."""
    if not run_ids:
        return []
    rows = conn.exec_driver_sql(
        f"""
        WITH base AS (
            SELECT f.zone_id, f.series, f.status,
                   extract(epoch FROM f.expected_utc - f.latest_utc) / 3600 AS short_h,
                   extract(epoch FROM r.started_at - f.latest_utc) / 3600 AS age_h
            FROM {tables.freshness} f JOIN {tables.runs} r USING (run_id)
            WHERE f.latest_utc IS NOT NULL AND f.run_id = ANY(%(ids)s)
        )
        SELECT zone_id, series, count(*),
               min(short_h), percentile_cont(0.5) WITHIN GROUP (ORDER BY short_h), percentile_cont(0.95) WITHIN GROUP (ORDER BY short_h), max(short_h),
               min(age_h), percentile_cont(0.5) WITHIN GROUP (ORDER BY age_h), percentile_cont(0.95) WITHIN GROUP (ORDER BY age_h), max(age_h),
               sum((status = 'behind')::int)
        FROM base GROUP BY zone_id, series ORDER BY series, zone_id
        """,
        {"ids": list(run_ids)},
    ).fetchall()
    return [SeriesStats(z, s, int(n), *(float(v) for v in vals), int(b)) for z, s, n, *vals, b in rows]


def build_report(
    conn: Connection, tables: LogTables = LogTables(), since: datetime | None = None, until: datetime | None = None,
    run_min: int | None = None, run_max: int | None = None, gap_hours: float = DEFAULT_GAP_HOURS,
) -> HistoryReport:
    included, excluded = classify(read_runs(conn, tables, since, until, run_min, run_max), gap_hours)
    return HistoryReport(included, excluded, read_stats(conn, tables, [r.run_id for r in included]))


def format_report(report: HistoryReport) -> list[str]:
    def stamp(run: RunRow) -> str:
        return f"{run.run_id} ({run.started_at:%m-%d %H:%M}Z)"

    lines = [f"runs used: {len(report.included)}" + (f", {stamp(report.included[0])} to {stamp(report.included[-1])}" if report.included else "")]
    lines.append("  ids: " + (", ".join(str(r.run_id) for r in report.included) or "none"))
    lines.append(f"runs left out: {len(report.excluded)}")
    lines += [f"  {stamp(run)}: {why}" for run, why in report.excluded]
    lines.append(f"{'zone':8s} {'series':28s} {'n':>3s} | {'age_h min':>9s} {'med':>7s} {'p95':>7s} {'max':>7s} | {'short_h min':>11s} {'med':>7s} {'p95':>7s} {'max':>7s} | behind")
    for s in report.stats:
        lines.append(
            f"{s.zone_id:8s} {s.series:28s} {s.n_runs:3d} | {s.age_min:9.1f} {s.age_median:7.1f} {s.age_p95:7.1f} {s.age_max:7.1f} | "
            f"{s.short_min:11.2f} {s.short_median:7.2f} {s.short_p95:7.2f} {s.short_max:7.2f} | {s.n_behind}"
        )
    return lines


def parse_utc(text: str) -> datetime:
    """An ISO date or time; a missing zone means UTC."""
    moment = datetime.fromisoformat(text)
    return moment.replace(tzinfo=UTC) if moment.tzinfo is None else moment.astimezone(UTC)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Per-series freshness history over a range of runs (read-only).")
    parser.add_argument("--since", type=parse_utc, help="first run start to include, ISO, UTC if no zone (inclusive)")
    parser.add_argument("--until", type=parse_utc, help="run start to stop before, ISO, UTC if no zone (exclusive)")
    parser.add_argument("--run-min", type=int, help="lowest run_id to include")
    parser.add_argument("--run-max", type=int, help="highest run_id to include")
    parser.add_argument("--gap-hours", type=float, default=DEFAULT_GAP_HOURS, help="a run starting more than this long after the previous one is left out (default 3)")
    args = parser.parse_args(argv)
    if (args.since or args.until) and (args.run_min is not None or args.run_max is not None):
        parser.error("use either --since/--until or --run-min/--run-max, not both")
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    engine = db.get_engine()
    try:
        with engine.connect() as conn:
            for line in format_report(build_report(conn, LogTables(), args.since, args.until, args.run_min, args.run_max, args.gap_hours)):
                logger.info("%s", line)
    finally:
        engine.dispose()
    return 0


if __name__ == "__main__":
    sys.exit(main())
