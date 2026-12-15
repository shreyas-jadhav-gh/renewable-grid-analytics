"""Tests for pipelines.orchestration.run_incremental: failure isolation, exit codes, lock, run log.

Loaders are fakes (no API); the real window planners and the real run log (TEMP tables made from sql/007,
rolled back) are used. 'Latest loaded' values are made up.
"""

import json
import logging
import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Connection

from pipelines.common import db
from pipelines.common.config import load_zones
from pipelines.ingestion.entsoe_common import REPO_ROOT
from pipelines.orchestration import run_incremental as ri
from pipelines.orchestration.freshness import SeriesLatest
from pipelines.orchestration.run_log import LogTables
from tests.ops_temp import TEMP, create_temp_ops_tables
from pipelines.orchestration.windows import Latest, plan_windows

CFG = load_zones()
NOW = datetime(2026, 11, 6, 17, 0, tzinfo=UTC)
ZONES = ("DK_1", "DE", "IT_NORD", "NO_2")
T = TEMP
DDL = (REPO_ROOT / "sql" / "007_ops_run_log.sql").read_text(encoding="utf-8")


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


@dataclass
class FakeReport:
    status: str = "ok"
    rows: int = 10
    message: str = ""
    revised_values: int | None = 1
    abort: bool = False

    def line(self) -> str:
        return f"fake {self.status} rows={self.rows}"


def latest_up_to_date() -> Latest:
    quantities = {}
    for z in ZONES:
        for m in ("load_actual", "generation_actual"):
            quantities[(z, m)] = utc(2026, 11, 6, 16)
        for m in ("load_forecast_da", "generation_forecast_da"):
            quantities[(z, m)] = utc(2026, 11, 7, 22, 45)
    return Latest({z: utc(2026, 11, 7, 22, 45) for z in ZONES}, quantities, {z: utc(2026, 10, 31, 23) for z in ZONES})


def series_up_to_date(behind: bool = False) -> SeriesLatest:
    quantities = {}
    for z in CFG.zones:
        if not z.api:
            continue
        for m in ("load_actual", "load_forecast_da"):
            quantities[(z.id, m, "-")] = utc(2026, 11, 6, 16) if m == "load_actual" else utc(2026, 11, 7, 22, 45)
        for m in ("generation_actual", "generation_forecast_da"):
            for psr in z.psr_types:
                quantities[(z.id, m, psr)] = utc(2026, 11, 6, 16) if m == "generation_actual" else utc(2026, 11, 7, 22, 45)
    if behind:
        quantities[("DK_1", "load_actual", "-")] = utc(2026, 11, 5)
    return SeriesLatest({z: utc(2026, 11, 7, 22, 45) for z in ZONES}, quantities, {z: utc(2026, 10, 31, 23) for z in ZONES})


def ok_loaders(**overrides):
    base = {c: (lambda chunk: FakeReport()) for c in ri.COMPONENTS}
    return {**base, **overrides}


# ---------- execute: failure isolation ----------


def run_execute(loaders, components=("prices", "quantities", "weather")):
    windows = plan_windows(CFG, latest_up_to_date(), NOW, components)
    items = []
    results = ri.execute(windows, CFG, NOW, loaders, items.append)
    return results, items


def test_all_groups_run_and_counts_add_up() -> None:
    results, items = run_execute(ok_loaders())
    assert items == results and len(results) == 4 * 3  # 4 zones x (prices, quantities, weather)
    assert all(r.status == "ok" and r.error_message is None for r in results)
    prices = next(r for r in results if (r.component, r.zone_id) == ("prices", "DK_1"))
    assert (prices.chunks_ok, prices.rows_written, prices.revised_values) == (1, 10, 1)
    quantities = next(r for r in results if (r.component, r.zone_id) == ("quantities", "DE"))
    # load_actual 1 + generation_actual 3 types + load_forecast_da 1 + generation_forecast_da 1 (all types in one request)
    assert quantities.chunks_ok == 6 and quantities.rows_written == 60


def test_a_failed_chunk_fails_only_its_group_and_the_rest_still_run() -> None:
    def prices(chunk):
        return FakeReport("failed", 0, "UnexpectedSeriesError: series 'x' wrong unit; nothing loaded", None) if chunk.zone_id == "DE" else FakeReport()

    results, _ = run_execute(ok_loaders(prices=prices))
    failed = [r for r in results if r.status == "failed"]
    assert [(r.component, r.zone_id) for r in failed] == [("prices", "DE")]
    assert "UnexpectedSeriesError" in failed[0].error_message and failed[0].chunks_failed == 1 and failed[0].rows_written == 0
    assert len(results) == 12 and sum(r.status == "ok" for r in results) == 11


def test_an_unexpected_exception_fails_the_group_not_the_run() -> None:
    def boom(chunk):
        raise RuntimeError("missing token")

    results, _ = run_execute(ok_loaders(weather=boom))
    weather = [r for r in results if r.component == "weather"]
    assert len(weather) == 4 and all(r.status == "failed" and "unexpected RuntimeError: missing token" in r.error_message for r in weather)
    assert all(r.status == "ok" for r in results if r.component != "weather")


def test_empty_answers_are_reported_as_empty_not_failed() -> None:
    results, _ = run_execute(ok_loaders(prices=lambda chunk: FakeReport("empty", 0, "", None)))
    prices = [r for r in results if r.component == "prices"]
    assert all(r.status == "empty" and r.chunks_empty == 1 for r in prices)


def test_the_budget_limit_stops_the_remaining_groups() -> None:
    calls = []

    def weather(chunk):
        calls.append(chunk.zone_id)
        return FakeReport("failed", 0, "OpenMeteoLimitError: budget used up", None, True)

    results, _ = run_execute(ok_loaders(weather=weather))
    assert calls == ["DK_1"]  # the first weather group aborted the run
    assert results[-1].component == "weather" and len(results) < 12


def test_no_windows_means_no_groups() -> None:
    assert ri.execute([], CFG, NOW, ok_loaders(), lambda item: None) == []


# ---------- run: exit codes, lock, run log ----------


@pytest.fixture
def conn() -> Iterator[Connection]:
    try:
        engine = db.get_engine()
        c = engine.connect()
    except Exception as exc:
        pytest.skip(f"PostgreSQL not reachable as grid_pipeline ({type(exc).__name__}); DB tests skipped")
    trans = c.begin()
    create_temp_ops_tables(c)
    try:
        yield c
    finally:
        trans.rollback()
        c.close()
        engine.dispose()


def start_run(conn: Connection, tmp_path: Path, loaders=None, behind: bool = False, **kwargs) -> int:
    @contextmanager
    def begin() -> Iterator[Connection]:
        yield conn

    return ri.run(
        CFG, NOW, ri.COMPONENTS, [], "--test", engine=None, begin=begin, loaders=loaders or ok_loaders(), lock_path=tmp_path / "run.lock",
        log_file="logs/test.log", tables=T, apply_ddl=False, latest=latest_up_to_date(), series_latest=series_up_to_date(behind),
        ops_ready=kwargs.pop("ops_ready", lambda e: True), repo_root=kwargs.pop("repo_root", tmp_path), **kwargs,
    )


def runs(conn: Connection) -> list[tuple]:
    return [tuple(r) for r in conn.execute(text(f"SELECT status, exit_code, git_commit, git_dirty, lock_notes, log_file, message FROM {T.runs} ORDER BY run_id"))]


def test_a_clean_run_is_ok_exit_0_and_logs_every_group(conn: Connection, tmp_path: Path) -> None:
    assert start_run(conn, tmp_path) == 0
    (row,) = runs(conn)
    assert row[:2] == ("ok", 0) and row[5] == "logs/test.log" and "12 component/zone groups" in row[6]
    assert conn.execute(text(f"SELECT count(*), count(DISTINCT component) FROM {T.items}")).one() == (12, 3)
    assert conn.execute(text(f"SELECT count(*) FROM {T.freshness}")).scalar_one() == 40  # 4 zones x 10 series
    assert not (tmp_path / "run.lock").exists()  # released


def test_freshness_report_is_stored_with_the_run(conn: Connection, tmp_path: Path) -> None:
    start_run(conn, tmp_path, behind=True)
    behind = conn.execute(text(f"SELECT zone_id, series, status FROM {T.freshness} WHERE status = 'behind'")).all()
    assert [tuple(b) for b in behind] == [("DK_1", "load_actual", "behind")]
    assert conn.execute(text(f"SELECT count(*) FROM {T.freshness}")).scalar_one() == 40


def test_series_behind_make_a_warning_but_exit_0(conn: Connection, tmp_path: Path) -> None:
    assert start_run(conn, tmp_path, behind=True) == 0
    assert runs(conn)[0][:2] == ("warning", 0)


def test_a_failed_chunk_makes_status_partial_and_exit_6(conn: Connection, tmp_path: Path) -> None:
    loaders = ok_loaders(quantities=lambda chunk: FakeReport("failed", 0, "guard says no", None) if chunk.zone_id == "NO_2" else FakeReport())
    assert start_run(conn, tmp_path, loaders=loaders) == ri.EXIT_PARTIAL == 6
    assert runs(conn)[0][:2] == ("partial", 6)
    failed = conn.execute(text(f"SELECT component, zone_id, status, error_message FROM {T.items} WHERE status = 'failed'")).all()
    assert len(failed) == 1 and failed[0][:3] == ("quantities", "NO_2", "failed") and "guard says no" in failed[0][3]
    assert conn.execute(text(f"SELECT count(*) FROM {T.items} WHERE status = 'ok'")).scalar_one() == 11


def test_the_partial_message_says_how_many_chunks_and_groups_failed(conn: Connection, tmp_path: Path) -> None:
    total: list[str] = []
    failing: list[str] = []

    def quantities(chunk):
        total.append("q")
        if chunk.zone_id == "NO_2":
            failing.append("q")
            return FakeReport("failed", 0, "guard says no", None)
        return FakeReport()

    loaders = ok_loaders(quantities=quantities, prices=lambda chunk: (total.append("p"), FakeReport())[1], weather=lambda chunk: (total.append("w"), FakeReport())[1])
    start_run(conn, tmp_path, loaders=loaders)
    assert 0 < len(failing) < len(total)
    assert runs(conn)[0][6].startswith(f"partial: {len(failing)} of {len(total)} chunks failed (1 of 12 groups); 12 component/zone groups")


def test_a_fully_offline_hour_reads_all_chunks_failed(conn: Connection, tmp_path: Path) -> None:
    calls: list[int] = []
    offline = {c: (lambda chunk: (calls.append(1), FakeReport("failed", 0, "ConnectionError", None))[1]) for c in ri.COMPONENTS}
    assert start_run(conn, tmp_path, loaders=offline) == 6
    assert runs(conn)[0][6].startswith(f"partial: {len(calls)} of {len(calls)} chunks failed (12 of 12 groups)")


def test_a_run_without_failures_has_no_partial_text(conn: Connection, tmp_path: Path) -> None:
    start_run(conn, tmp_path)
    assert "partial" not in runs(conn)[0][6]


# ---------- weather is fetched only when due ----------


@contextmanager
def begin_on(conn: Connection) -> Iterator[Connection]:
    yield conn


def weather_items(conn: Connection) -> dict[str, tuple]:
    rows = conn.execute(text(f"SELECT zone_id, status, chunks_ok, error_message FROM {T.items} WHERE component = 'weather' ORDER BY zone_id")).all()
    return {r[0]: tuple(r[1:]) for r in rows}


def counting_loaders(calls: list[str]):
    return ok_loaders(weather=lambda chunk: (calls.append(chunk.zone_id), FakeReport())[1])


def test_weather_is_fetched_when_the_run_log_has_no_success_yet(conn: Connection, tmp_path: Path) -> None:
    calls: list[str] = []
    start_run(conn, tmp_path, loaders=counting_loaders(calls))
    assert sorted(calls) == sorted(ZONES) and {v[0] for v in weather_items(conn).values()} == {"ok"}


def test_weather_not_due_is_skipped_logged_and_never_a_failure(conn: Connection, tmp_path: Path) -> None:
    calls: list[str] = []
    start_run(conn, tmp_path, loaders=counting_loaders(calls))  # first run: all four fetched, finished_at = real now
    calls.clear()
    code = ri.run(
        CFG, datetime.now(UTC) + timedelta(hours=1), ri.COMPONENTS, [], "--test", engine=None, begin=lambda: begin_on(conn), loaders=counting_loaders(calls),
        lock_path=tmp_path / "run.lock", log_file="logs/test.log", tables=T, apply_ddl=False, latest=latest_up_to_date(), series_latest=series_up_to_date(),
        ops_ready=lambda e: True, repo_root=tmp_path,
    )
    assert code == 0 and calls == []  # an hour later: nothing fetched
    second = conn.execute(text(f"SELECT run_id FROM {T.runs} ORDER BY run_id DESC LIMIT 1")).scalar_one()
    rows = conn.execute(text(f"SELECT zone_id, status, chunks_ok, chunks_failed, rows_written, error_message FROM {T.items} WHERE run_id = :r AND component = 'weather'"), {"r": second}).all()
    assert len(rows) == 4 and all(r[1] == "skipped" and r[2:5] == (0, 0, 0) and r[5].startswith("not due: last success 1.0 h ago, interval 20 h") for r in rows)
    message = conn.execute(text(f"SELECT message, status FROM {T.runs} WHERE run_id = :r"), {"r": second}).one()
    assert "8 component/zone groups" in message[0] and "4 weather groups not due" in message[0]
    assert message[1] in ("ok", "warning")  # 'warning' only because the made-up newest values are old at the real clock; never failed or partial


def test_a_zone_whose_last_weather_fetch_failed_is_retried_while_the_others_skip(conn: Connection, tmp_path: Path) -> None:
    start_run(conn, tmp_path, loaders=ok_loaders(weather=lambda chunk: FakeReport("failed", 0, "offline", None) if chunk.zone_id == "DK_1" else FakeReport()))
    calls: list[str] = []
    ri.run(
        CFG, datetime.now(UTC) + timedelta(hours=1), ri.COMPONENTS, [], "--test", engine=None, begin=lambda: begin_on(conn), loaders=counting_loaders(calls),
        lock_path=tmp_path / "run.lock", log_file="logs/test.log", tables=T, apply_ddl=False, latest=latest_up_to_date(), series_latest=series_up_to_date(),
        ops_ready=lambda e: True, repo_root=tmp_path,
    )
    assert calls == ["DK_1"]  # failed zone: still due; the three that succeeded: not due


def test_a_missed_block_of_hours_is_caught_by_the_next_run_that_finds_it_due(conn: Connection, tmp_path: Path) -> None:
    start_run(conn, tmp_path, loaders=counting_loaders([]))
    calls: list[str] = []
    ri.run(
        CFG, datetime.now(UTC) + timedelta(hours=20, minutes=1), ri.COMPONENTS, [], "--test", engine=None, begin=lambda: begin_on(conn),
        loaders=counting_loaders(calls), lock_path=tmp_path / "run.lock", log_file="logs/test.log", tables=T, apply_ddl=False,
        latest=latest_up_to_date(), series_latest=series_up_to_date(), ops_ready=lambda e: True, repo_root=tmp_path,
    )
    assert sorted(calls) == sorted(ZONES)


def test_force_weather_fetches_even_when_not_due(conn: Connection, tmp_path: Path) -> None:
    start_run(conn, tmp_path, loaders=counting_loaders([]))
    calls: list[str] = []
    ri.run(
        CFG, datetime.now(UTC) + timedelta(hours=1), ri.COMPONENTS, [], "--test", engine=None, begin=lambda: begin_on(conn), loaders=counting_loaders(calls),
        lock_path=tmp_path / "run.lock", log_file="logs/test.log", tables=T, apply_ddl=False, latest=latest_up_to_date(), series_latest=series_up_to_date(),
        ops_ready=lambda e: True, repo_root=tmp_path, force_weather=True,
    )
    assert sorted(calls) == sorted(ZONES)


def test_a_held_lock_exits_3_and_writes_nothing(conn: Connection, tmp_path: Path) -> None:
    # the lock check uses the real clock, so the lock must be recent in real time
    (tmp_path / "run.lock").write_text(json.dumps({"pid": os.getpid(), "started_at": datetime.now(UTC).isoformat()}), encoding="utf-8")
    assert start_run(conn, tmp_path) == 3
    assert runs(conn) == [] and (tmp_path / "run.lock").exists()  # the other run's lock is untouched


def test_a_stale_lock_is_cleared_reported_and_recorded(conn: Connection, tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    old = datetime.now(UTC) - timedelta(hours=3)
    (tmp_path / "run.lock").write_text(json.dumps({"pid": os.getpid(), "started_at": old.isoformat()}), encoding="utf-8")
    with caplog.at_level(logging.WARNING):
        assert start_run(conn, tmp_path) == 0
    assert "stale lock cleared" in caplog.text
    assert "stale lock cleared" in runs(conn)[0][4]


def test_a_missing_ops_schema_exits_4_with_the_exact_admin_command(conn: Connection, tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.ERROR):
        assert start_run(conn, tmp_path, ops_ready=lambda e: False) == 4
    assert "psql -U postgres -d grid_analytics -f sql/006_ops_schema_admin.sql" in caplog.text
    assert not (tmp_path / "run.lock").exists() and runs(conn) == []


def test_an_earlier_unfinished_run_is_marked_abandoned(conn: Connection, tmp_path: Path) -> None:
    conn.exec_driver_sql(f"INSERT INTO {T.runs} (started_at, components, zones, args, status) VALUES (now(), 'prices', 'all', '', 'running')")
    start_run(conn, tmp_path)
    assert [r[0] for r in runs(conn)] == ["abandoned", "ok"]


def test_an_unexpected_error_closes_the_run_row_and_releases_the_lock(conn: Connection, tmp_path: Path) -> None:
    @contextmanager
    def begin() -> Iterator[Connection]:
        yield conn

    code = ri.run(
        CFG, NOW, ri.COMPONENTS, [], "--test", engine=None, begin=begin, loaders=ok_loaders(), lock_path=tmp_path / "run.lock", tables=T,
        apply_ddl=False, latest="not a Latest object", series_latest=series_up_to_date(), ops_ready=lambda e: True, repo_root=tmp_path,
    )
    assert code == 1
    row = runs(conn)[0]
    assert row[:2] == ("failed", 1) and "unexpected" in row[6]
    assert not (tmp_path / "run.lock").exists()


def test_the_run_row_carries_the_git_evidence(conn: Connection, tmp_path: Path) -> None:
    start_run(conn, tmp_path, repo_root=REPO_ROOT)
    commit, dirty = runs(conn)[0][2:4]
    assert commit is not None and len(commit) == 40 and isinstance(dirty, bool)
    conn.exec_driver_sql(f"DELETE FROM {T.runs}")
    start_run(conn, tmp_path, repo_root=tmp_path)  # not a git repository
    assert runs(conn)[0][2:4] == (None, None)


# ---------- command line ----------


def test_unknown_component_is_a_usage_error() -> None:
    with pytest.raises(SystemExit) as info:
        ri.main(["--components", "prices,bogus"])
    assert info.value.code == 2


def test_dry_run_prints_the_windows_and_touches_nothing(caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    # the lock file lives in tmp_path: the real one exists whenever a scheduled run is going, which must not decide this test
    monkeypatch.setattr(ri, "LOCK_PATH", tmp_path / "run.lock")
    engine = None
    try:
        engine = db.get_engine()
        engine.connect().close()
    except Exception as exc:
        pytest.skip(f"PostgreSQL not reachable ({type(exc).__name__})")
    finally:
        if engine is not None:
            engine.dispose()
    with caplog.at_level(logging.INFO):
        assert ri.main(["--dry-run", "--zone", "DK_1"]) == 0
    assert "DRY RUN" in caplog.text and "DK_1 prices [" in caplog.text and "DK_1 weather [" in caplog.text
    assert "GB_GBN" not in caplog.text and not ri.LOCK_PATH.exists()


def test_default_loaders_do_not_need_a_token_until_used() -> None:
    loaders = ri.default_loaders(CFG, lambda: None, NOW)
    assert set(loaders) == {"prices", "quantities", "weather"} and all(callable(f) for f in loaders.values())


def test_chunk_label_works_for_every_loader() -> None:
    from pipelines.ingestion.entsoe_prices import Chunk

    assert ri.chunk_label(Chunk("DK_1", "DK_1", utc(2026, 11, 1), utc(2026, 11, 8))) == "DK_1 2026-11"
    weather = plan_windows(CFG, latest_up_to_date(), NOW, ["weather"])[0]
    assert ri.chunk_label(ri.chunks_for(weather, CFG, NOW)[0]).startswith("DK_1 20")
