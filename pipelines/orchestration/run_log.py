"""The run log in the `ops` schema: one row per run, per run/component/zone, and the freshness report.

Why a database log next to the plain-text log file: the run history (what window, how many rows, which
git commit) is queried later for the 7-day evidence and by the dashboard. The writes are small and each
one commits on its own, so a run that dies half way still leaves its start row (status 'running') for the
next run to mark 'abandoned'.
"""

from __future__ import annotations

import logging
import re
import socket
import subprocess
from collections.abc import Callable, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from sqlalchemy.engine import Connection, Engine

from pipelines.orchestration.freshness import FreshnessRow

logger = logging.getLogger(__name__)

_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*$")


@dataclass(frozen=True)
class LogTables:
    """Table names; tests aim them at temp tables."""

    runs: str = "ops.runs"
    items: str = "ops.run_items"
    freshness: str = "ops.freshness"
    stages: str = "ops.run_stages"

    def __post_init__(self) -> None:
        for name in (self.runs, self.items, self.freshness, self.stages):
            if not _NAME.match(name):
                raise ValueError(f"Refusing unsafe table name {name!r}")


@dataclass
class ItemResult:
    """What one component did for one zone in a run."""

    component: str
    zone_id: str
    window_start: datetime | None
    window_end: datetime | None
    started_at: datetime
    finished_at: datetime
    chunks_ok: int = 0
    chunks_empty: int = 0
    chunks_failed: int = 0
    rows_written: int = 0
    revised_values: int = 0
    error_message: str | None = None  # for a skipped group: the reason it was not due
    skipped: bool = False  # not fetched on purpose (weather not due yet); never a failure

    @property
    def status(self) -> str:
        if self.skipped:
            return "skipped"
        if self.chunks_failed:
            return "failed"
        return "ok" if self.chunks_ok else "empty"


def schema_ready(engine: Engine) -> bool:
    """True if the ops tables exist (an admin has run sql/006 and the pipeline has applied sql/007)."""
    with engine.connect() as conn:
        return all(conn.exec_driver_sql("SELECT to_regclass(%s) IS NOT NULL", (t,)).scalar_one() for t in ("ops.runs", "ops.run_items", "ops.freshness"))


def schema_exists(engine: Engine) -> bool:
    """True if the schema `ops` exists at all (the admin step)."""
    with engine.connect() as conn:
        return bool(conn.exec_driver_sql("SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'ops')").scalar_one())


def git_state(repo_root: Path) -> tuple[str | None, bool | None]:
    """(commit hash, has uncommitted changes) of the repository, or (None, None) if git is unavailable.

    Why: it is the evidence that the code stayed frozen during the unattended run. 'Uncommitted' includes
    modified and untracked files that are not git-ignored.
    """
    try:
        commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=repo_root, capture_output=True, text=True, timeout=20, check=True).stdout.strip()
        status = subprocess.run(["git", "status", "--porcelain"], cwd=repo_root, capture_output=True, text=True, timeout=20, check=True).stdout
    except (OSError, subprocess.SubprocessError):
        return None, None
    return (commit or None), bool(status.strip())


class RunLog:
    """Writes the run log. `begin` opens a transaction (production: engine.begin)."""

    def __init__(self, begin: Callable[[], AbstractContextManager[Connection]], tables: LogTables = LogTables()) -> None:
        self._begin, self.t = begin, tables

    def abandon_unfinished(self, finished_at: datetime) -> int:
        """Mark every run still 'running' as 'abandoned'. Call it only while holding the lock: then none can be alive."""
        with self._begin() as conn:
            result = conn.exec_driver_sql(
                f"UPDATE {self.t.runs} SET status = 'abandoned', message = 'the process ended without finishing the run' "
                "WHERE status = 'running'"
            )
            conn.exec_driver_sql(
                f"UPDATE {self.t.stages} SET status = 'abandoned', message = 'the process ended without finishing the stage' WHERE status = 'running'"
            )
        count = result.rowcount
        if count:
            logger.warning("Marked %d earlier run(s) as abandoned (they never finished)", count)
        return count

    def start(
        self, started_at: datetime, components: Sequence[str], zones: Sequence[str], args: str,
        git_commit: str | None, git_dirty: bool | None, pid: int, log_file: str | None, lock_notes: str | None,
        entry_point: str | None = None,
    ) -> int:
        """Insert the run row with status 'running'; return its run_id."""
        with self._begin() as conn:
            return conn.exec_driver_sql(
                f"INSERT INTO {self.t.runs} (started_at, components, zones, args, status, git_commit, git_dirty, host, pid, log_file, lock_notes, entry_point) "
                "VALUES (%s, %s, %s, %s, 'running', %s, %s, %s, %s, %s, %s, %s) RETURNING run_id",
                (started_at, ",".join(components), ",".join(zones) or "all", args, git_commit, git_dirty, socket.gethostname(), pid, log_file, lock_notes, entry_point),
            ).scalar_one()

    def record_lock_held(
        self, at: datetime, components: Sequence[str], zones: Sequence[str], args: str,
        git_commit: str | None, git_dirty: bool | None, pid: int, log_file: str | None, entry_point: str, message: str,
    ) -> int:
        """One finished row, status 'skipped_lock_held' and exit code 3, for a run that never got the lock (no stages): every scheduled hour leaves a trace."""
        with self._begin() as conn:
            return conn.exec_driver_sql(
                f"INSERT INTO {self.t.runs} (started_at, finished_at, components, zones, args, status, exit_code, git_commit, git_dirty, host, pid, log_file, message, entry_point) "
                "VALUES (%s, %s, %s, %s, %s, 'skipped_lock_held', 3, %s, %s, %s, %s, %s, %s, %s) RETURNING run_id",
                (at, at, ",".join(components), ",".join(zones) or "all", args, git_commit, git_dirty, socket.gethostname(), pid, log_file, message, entry_point),
            ).scalar_one()

    def start_stage(self, run_id: int, seq: int, stage: str, started_at: datetime) -> None:
        """Insert the stage row as 'running' (so a crash leaves evidence)."""
        with self._begin() as conn:
            conn.exec_driver_sql(
                f"INSERT INTO {self.t.stages} (run_id, seq, stage, status, started_at) VALUES (%s, %s, %s, 'running', %s)", (run_id, seq, stage, started_at)
            )

    def finish_stage(self, run_id: int, stage: str, status: str, exit_code: int | None, finished_at: datetime, runtime_seconds: float, message: str | None) -> None:
        with self._begin() as conn:
            conn.exec_driver_sql(
                f"UPDATE {self.t.stages} SET status = %s, exit_code = %s, finished_at = %s, runtime_seconds = %s, message = %s WHERE run_id = %s AND stage = %s",
                (status, exit_code, finished_at, runtime_seconds, (message or "")[:2000] or None, run_id, stage),
            )

    def skip_stage(self, run_id: int, seq: int, stage: str, message: str) -> None:
        """A stage that did not run: still one row, status 'skipped', so every run shows every stage."""
        with self._begin() as conn:
            conn.exec_driver_sql(
                f"INSERT INTO {self.t.stages} (run_id, seq, stage, status, message) VALUES (%s, %s, %s, 'skipped', %s)", (run_id, seq, stage, message[:2000])
            )

    def add_item(self, run_id: int, item: ItemResult) -> None:
        with self._begin() as conn:
            conn.exec_driver_sql(
                f"INSERT INTO {self.t.items} (run_id, component, zone_id, window_start, window_end, started_at, finished_at, chunks_ok, "
                "chunks_empty, chunks_failed, rows_written, revised_values, status, error_message) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (run_id, item.component, item.zone_id, item.window_start, item.window_end, item.started_at, item.finished_at, item.chunks_ok,
                 item.chunks_empty, item.chunks_failed, item.rows_written, item.revised_values, item.status, item.error_message),
            )

    def last_success(self, component: str) -> dict[str, datetime]:
        """Per zone, when the newest successful group of `component` finished (status ok or empty; failed and skipped groups do not count).

        Why from the run log: 'due' must follow what really succeeded, so a missed hour or a failed zone is caught by the next run.
        """
        with self._begin() as conn:
            rows = conn.exec_driver_sql(
                f"SELECT zone_id, max(finished_at) FROM {self.t.items} WHERE component = %s AND status IN ('ok', 'empty') GROUP BY zone_id", (component,)
            ).fetchall()
        return {zone: finished for zone, finished in rows}

    def add_freshness(self, run_id: int, rows: Sequence[FreshnessRow]) -> None:
        with self._begin() as conn:
            for r in rows:
                conn.exec_driver_sql(
                    f"INSERT INTO {self.t.freshness} (run_id, zone_id, series, latest_utc, expected_utc, behind_hours, status) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                    (run_id, r.zone_id, r.series, r.latest, r.expected, r.behind_hours, r.status),
                )

    def finish(self, run_id: int, finished_at: datetime, status: str, exit_code: int, message: str) -> None:
        with self._begin() as conn:
            conn.exec_driver_sql(
                f"UPDATE {self.t.runs} SET finished_at = %s, status = %s, exit_code = %s, message = %s WHERE run_id = %s",
                (finished_at, status, exit_code, message, run_id),
            )
