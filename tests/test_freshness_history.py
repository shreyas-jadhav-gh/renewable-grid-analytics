"""Tests for pipelines.orchestration.freshness_history on TEMP ops tables with MADE-UP runs and freshness rows (rolled back)."""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy.engine import Connection

from pipelines.common import db
from pipelines.orchestration import freshness_history as fh
from tests.ops_temp import TEMP, create_temp_ops_tables

T0 = datetime(2026, 11, 1, 0, 30, tzinfo=UTC)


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


def add_run(conn: Connection, started: datetime, age_h: float, failed: bool = False, freshness: bool = True) -> int:
    """One run with one freshness row for DK_1/load_actual whose newest value is `age_h` hours old (threshold: 6 h)."""
    run_id = conn.exec_driver_sql(
        f"INSERT INTO {TEMP.runs} (started_at, components, zones, args, status) VALUES (%s, 'prices', 'all', '', 'ok') RETURNING run_id", (started,)
    ).scalar_one()
    if failed:
        conn.exec_driver_sql(
            f"INSERT INTO {TEMP.items} (run_id, component, zone_id, started_at, finished_at, chunks_ok, chunks_empty, chunks_failed, rows_written, revised_values, status) "
            "VALUES (%s, 'prices', 'DE', %s, %s, 0, 0, 1, 0, 0, 'failed')", (run_id, started, started),
        )
    if freshness:
        latest = started - timedelta(hours=age_h)
        expected = started - timedelta(hours=6)
        behind = max((expected - latest).total_seconds() / 3600, 0.0)
        conn.exec_driver_sql(
            f"INSERT INTO {TEMP.freshness} (run_id, zone_id, series, latest_utc, expected_utc, behind_hours, status) VALUES (%s, 'DK_1', 'load_actual', %s, %s, %s, %s)",
            (run_id, latest, expected, behind, "behind" if behind > 0 else "ok"),
        )
    return run_id


@pytest.fixture
def history(conn: Connection) -> dict[str, int]:
    """Hourly runs; run 'gap' starts 9 h after the one before it, run 'bad' has a failed item."""
    ids = {
        "a": add_run(conn, T0, 1.0),
        "b": add_run(conn, T0 + timedelta(hours=1), 2.0),
        "bad": add_run(conn, T0 + timedelta(hours=2), 30.0, failed=True),
        "c": add_run(conn, T0 + timedelta(hours=3), 3.0),
        "gap": add_run(conn, T0 + timedelta(hours=12), 9.0),
        "d": add_run(conn, T0 + timedelta(hours=13), 4.0),
        "nofresh": add_run(conn, T0 + timedelta(hours=14), 0, freshness=False),
    }
    return ids


def report(conn: Connection, **kw) -> fh.HistoryReport:
    return fh.build_report(conn, TEMP, **kw)


def test_failed_items_and_the_first_run_after_a_gap_are_left_out_with_their_reason(conn: Connection, history: dict[str, int]) -> None:
    r = report(conn)
    assert [x.run_id for x in r.included] == [history[k] for k in ("a", "b", "c", "d")]
    reasons = {run.run_id: why for run, why in r.excluded}
    assert "failed downloads" in reasons[history["bad"]] and "9.0 h gap" in reasons[history["gap"]]
    assert history["nofresh"] not in reasons and history["nofresh"] not in [x.run_id for x in r.included]  # no freshness report: not a run of this table


def test_statistics_are_computed_over_the_included_runs_only(conn: Connection, history: dict[str, int]) -> None:
    (s,) = report(conn).stats
    assert (s.zone_id, s.series, s.n_runs) == ("DK_1", "load_actual", 4)
    assert (s.age_min, s.age_max) == (1.0, 4.0) and s.age_median == 2.5  # ages 1, 2, 3, 4: the 30 h and 9 h runs are out
    assert s.short_max == pytest.approx(-2.0) and s.n_behind == 0


def test_since_is_inclusive_and_until_is_exclusive(conn: Connection, history: dict[str, int]) -> None:
    r = report(conn, since=T0 + timedelta(hours=1), until=T0 + timedelta(hours=3))
    assert [x.run_id for x in r.included] == [history["b"]]  # a before the range, bad excluded, c is the exclusive end


def test_a_run_id_range_works_and_the_gap_is_measured_against_runs_outside_the_range(conn: Connection, history: dict[str, int]) -> None:
    r = report(conn, run_min=history["gap"], run_max=history["d"])
    assert [x.run_id for x in r.included] == [history["d"]]
    assert [x.run_id for x, _ in r.excluded] == [history["gap"]]  # its 9 h gap is to run c, which is outside the range


def test_an_empty_range_gives_an_empty_report(conn: Connection, history: dict[str, int]) -> None:
    r = report(conn, since=T0 + timedelta(days=30))
    assert (r.included, r.excluded, r.stats) == ([], [], [])
    assert fh.format_report(r)[0] == "runs used: 0"


def test_the_printed_report_lists_ids_and_excluded_runs(conn: Connection, history: dict[str, int]) -> None:
    text = "\n".join(fh.format_report(report(conn)))
    assert "runs used: 4" in text and "runs left out: 2" in text and "failed downloads" in text and "load_actual" in text


def test_since_and_run_range_cannot_be_mixed() -> None:
    with pytest.raises(SystemExit) as info:
        fh.main(["--since", "2026-11-01", "--run-min", "3"])
    assert info.value.code == 2


def test_dates_without_a_zone_are_utc() -> None:
    assert fh.parse_utc("2026-11-01") == datetime(2026, 11, 1, tzinfo=UTC)
    assert fh.parse_utc("2026-11-01T05:30:00+05:30") == datetime(2026, 11, 1, tzinfo=UTC)
