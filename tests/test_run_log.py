"""Tests for pipelines.orchestration.run_log.

The ops tables are created as TEMP tables from the real sql/007 file (schema name swapped), inside a
transaction that is rolled back, so these tests need neither the ops schema nor leave anything behind.
"""

import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Connection

from pipelines.common import db
from pipelines.ingestion.entsoe_common import REPO_ROOT
from pipelines.orchestration import run_log
from pipelines.orchestration.freshness import FreshnessRow
from pipelines.orchestration.run_log import ItemResult, LogTables, RunLog

DDL = (REPO_ROOT / "sql" / "007_ops_run_log.sql").read_text(encoding="utf-8")
T = LogTables("pg_temp.runs_t", "pg_temp.items_t", "pg_temp.fresh_t")


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


def test_the_ddl_file_has_no_percent_sign_and_names_the_ops_schema() -> None:
    assert "%" not in DDL  # the driver would read it as a parameter
    for name in ("ops.runs", "ops.run_items", "ops.freshness"):
        assert f"CREATE TABLE IF NOT EXISTS {name}" in DDL


@pytest.fixture
def conn() -> Iterator[Connection]:
    try:
        engine = db.get_engine()
        c = engine.connect()
    except Exception as exc:
        pytest.skip(f"PostgreSQL not reachable as grid_pipeline ({type(exc).__name__}); DB tests skipped")
    trans = c.begin()
    swapped = DDL.replace("ops.runs", "pg_temp.runs_t").replace("ops.run_items", "pg_temp.items_t").replace("ops.freshness", "pg_temp.fresh_t")
    c.exec_driver_sql(swapped)
    try:
        yield c
    finally:
        trans.rollback()
        c.close()
        engine.dispose()


@pytest.fixture
def log(conn: Connection) -> RunLog:
    @contextmanager
    def begin() -> Iterator[Connection]:
        yield conn

    return RunLog(begin, T)


def start(log: RunLog, **overrides) -> int:
    args = dict(started_at=utc(2026, 11, 6, 12), components=["prices", "weather"], zones=[], args="--dry-run", git_commit="abc123", git_dirty=False,
                pid=99, log_file="logs/x.log", lock_notes=None)
    return log.start(**{**args, **overrides})


def test_start_inserts_a_running_row_with_git_evidence(log: RunLog, conn: Connection) -> None:
    run_id = start(log, git_commit="deadbeef", git_dirty=True, lock_notes="stale lock cleared: test")
    row = conn.execute(text(f"SELECT status, components, zones, git_commit, git_dirty, pid, lock_notes, finished_at FROM {T.runs} WHERE run_id = {run_id}")).one()
    assert tuple(row) == ("running", "prices,weather", "all", "deadbeef", True, 99, "stale lock cleared: test", None)


def test_git_fields_may_be_null_when_git_is_unavailable(log: RunLog, conn: Connection) -> None:
    run_id = start(log, git_commit=None, git_dirty=None)
    assert tuple(conn.execute(text(f"SELECT git_commit, git_dirty FROM {T.runs} WHERE run_id = {run_id}")).one()) == (None, None)


def test_finish_records_status_exit_code_and_message(log: RunLog, conn: Connection) -> None:
    run_id = start(log)
    log.finish(run_id, utc(2026, 11, 6, 12, 5), "warning", 0, "2 series behind")
    row = conn.execute(text(f"SELECT status, exit_code, message, finished_at FROM {T.runs} WHERE run_id = {run_id}")).one()
    assert tuple(row) == ("warning", 0, "2 series behind", utc(2026, 11, 6, 12, 5))


def test_items_and_their_derived_status(log: RunLog, conn: Connection) -> None:
    run_id = start(log)
    base = dict(window_start=utc(2026, 11, 3), window_end=utc(2026, 11, 8), started_at=utc(2026, 11, 6, 12), finished_at=utc(2026, 11, 6, 12, 1))
    log.add_item(run_id, ItemResult("prices", "DK_1", chunks_ok=1, rows_written=384, revised_values=2, **base))
    log.add_item(run_id, ItemResult("prices", "NO_2", chunks_empty=1, **base))
    log.add_item(run_id, ItemResult("quantities", "DE", chunks_ok=5, chunks_failed=1, rows_written=10, error_message="UnexpectedSeriesError: x", **base))
    rows = {(r[0], r[1]): tuple(r[2:]) for r in conn.execute(text(f"SELECT component, zone_id, status, rows_written, revised_values, chunks_failed, error_message FROM {T.items} WHERE run_id = {run_id}"))}
    assert rows[("prices", "DK_1")] == ("ok", 384, 2, 0, None)
    assert rows[("prices", "NO_2")] == ("empty", 0, 0, 0, None)
    assert rows[("quantities", "DE")] == ("failed", 10, 0, 1, "UnexpectedSeriesError: x")


def test_freshness_rows_are_stored(log: RunLog, conn: Connection) -> None:
    run_id = start(log)
    log.add_freshness(run_id, [
        FreshnessRow("DK_1", "prices", utc(2026, 11, 7, 22, 45), utc(2026, 11, 7, 21), 0.0, "ok"),
        FreshnessRow("IT_NORD", "generation_actual/B18", None, utc(2026, 11, 6, 9), 0.0, "absent"),
        FreshnessRow("NO_2", "load_forecast_da", utc(2026, 11, 5, 22), utc(2026, 11, 7, 21), 47.0, "behind"),
    ])
    got = conn.execute(text(f"SELECT zone_id, series, status, behind_hours, latest_utc FROM {T.freshness} WHERE run_id = {run_id} ORDER BY zone_id")).all()
    assert [tuple(r[:4]) for r in got] == [("DK_1", "prices", "ok", 0.0), ("IT_NORD", "generation_actual/B18", "absent", 0.0), ("NO_2", "load_forecast_da", "behind", 47.0)]
    assert got[1][4] is None


def test_abandon_unfinished_marks_only_running_rows(log: RunLog, conn: Connection) -> None:
    dead = start(log)
    done = start(log)
    log.finish(done, utc(2026, 11, 6, 12, 5), "ok", 0, "fine")
    assert log.abandon_unfinished(utc(2026, 11, 6, 13)) == 1
    status = dict(conn.execute(text(f"SELECT run_id, status FROM {T.runs}")).all())
    assert status == {dead: "abandoned", done: "ok"}


def test_deleting_a_run_cascades_to_its_items(log: RunLog, conn: Connection) -> None:
    run_id = start(log)
    log.add_item(run_id, ItemResult("weather", "DE", None, None, utc(2026, 11, 6), utc(2026, 11, 6), chunks_ok=1))
    conn.exec_driver_sql(f"DELETE FROM {T.runs} WHERE run_id = {run_id}")
    assert conn.execute(text(f"SELECT count(*) FROM {T.items}")).scalar_one() == 0


def test_unsafe_table_names_are_refused() -> None:
    with pytest.raises(ValueError, match="unsafe"):
        LogTables("ops.runs; DROP TABLE x", "ops.run_items", "ops.freshness")


# ---------- git evidence ----------


def test_git_state_of_this_repository() -> None:
    commit, dirty = run_log.git_state(REPO_ROOT)
    assert commit is not None and len(commit) == 40 and set(commit) <= set("0123456789abcdef")
    assert isinstance(dirty, bool)


def test_git_state_outside_a_repository_is_null(tmp_path: Path) -> None:
    assert run_log.git_state(tmp_path) == (None, None)


def test_git_state_when_git_is_not_installed(monkeypatch: pytest.MonkeyPatch) -> None:
    def missing(*args, **kwargs):
        raise FileNotFoundError("git")

    monkeypatch.setattr(subprocess, "run", missing)
    assert run_log.git_state(REPO_ROOT) == (None, None)


def test_git_dirty_is_true_for_uncommitted_changes_and_false_for_a_clean_tree(tmp_path: Path) -> None:
    def git(*args: str) -> None:
        subprocess.run(["git", *args], cwd=tmp_path, check=True, capture_output=True)

    git("init", "-q")
    git("config", "user.email", "t@example.com")
    git("config", "user.name", "t")
    (tmp_path / "a.txt").write_text("1", encoding="utf-8")
    git("add", "a.txt")
    git("commit", "-q", "-m", "first")
    commit, dirty = run_log.git_state(tmp_path)
    assert commit and dirty is False
    (tmp_path / "a.txt").write_text("2", encoding="utf-8")
    assert run_log.git_state(tmp_path) == (commit, True)
    git("commit", "-q", "-am", "second")
    new_commit, dirty = run_log.git_state(tmp_path)
    assert new_commit != commit and dirty is False
    (tmp_path / "new.txt").write_text("x", encoding="utf-8")  # untracked, not ignored
    assert run_log.git_state(tmp_path)[1] is True
