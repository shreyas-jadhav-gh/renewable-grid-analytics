"""Tests for the guarded swap and the locking of the clean build. TEMP tables inside a rolled-back transaction.

Rows are made up; only the columns the table requires are filled (the *_filled flags default to false).
"""

import json
import os
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Connection

from pipelines.common import db
from pipelines.ingestion.entsoe_common import REPO_ROOT
from pipelines.processing import clean_zone_hourly as cz

DDL = REPO_ROOT / "sql" / "008_clean_zone_hourly.sql"
FINAL, STAGING = "pg_temp.final_t", "pg_temp.staging_t"
BUILT = "2026-11-06T00:00:00Z"


@pytest.fixture
def conn() -> Iterator[Connection]:
    try:
        engine = db.get_engine()
        db.apply_sql_file(DDL, engine)
        c = engine.connect()
    except Exception as exc:
        pytest.skip(f"PostgreSQL not reachable as grid_pipeline ({type(exc).__name__}); DB tests skipped")
    trans = c.begin()
    c.exec_driver_sql("CREATE TEMP TABLE final_t (LIKE clean.zone_hourly INCLUDING ALL)")
    c.exec_driver_sql("CREATE TEMP TABLE staging_t (LIKE clean.zone_hourly INCLUDING ALL)")
    try:
        yield c
    finally:
        trans.rollback()
        c.close()
        engine.dispose()


def put(conn: Connection, table: str, zone: str, n: int, price: float = 1.0) -> None:
    for i in range(n):
        conn.exec_driver_sql(
            f"INSERT INTO {table} (zone_id, utc_timestamp, price_eur_mwh, price_source, price_area, built_at) VALUES (%s, %s, %s, 'API', %s, %s)",
            (zone, datetime(2020, 1, 1, tzinfo=UTC) + timedelta(hours=i), price, zone, BUILT),
        )


def counts(conn: Connection, table: str) -> dict[str, int]:
    return cz.zone_counts(conn, table)


def test_swap_replaces_the_table_with_staging(conn: Connection) -> None:
    put(conn, FINAL, "A", 3, price=1.0)
    put(conn, STAGING, "A", 5, price=9.0)
    put(conn, STAGING, "B", 2)
    changes = cz.swap_in_transaction(conn, STAGING, FINAL)
    assert changes == {"A": (3, 5), "B": (0, 2)}  # growing and a new zone are fine
    assert counts(conn, FINAL) == {"A": 5, "B": 2}
    assert conn.execute(text(f"SELECT min(price_eur_mwh), max(price_eur_mwh) FROM {FINAL} WHERE zone_id = 'A'")).one() == (9.0, 9.0)  # the new values
    assert conn.execute(text(f"SELECT count(*) FROM {FINAL} WHERE wind_total_actual_mw_filled")).scalar_one() == 0  # flags default to false


def test_an_equal_row_count_is_not_a_shrink(conn: Connection) -> None:
    put(conn, FINAL, "A", 4, price=1.0)
    put(conn, STAGING, "A", 4, price=2.0)
    assert cz.swap_in_transaction(conn, STAGING, FINAL) == {"A": (4, 4)}


def test_a_zone_with_fewer_rows_refuses_the_swap_and_changes_nothing(conn: Connection) -> None:
    put(conn, FINAL, "A", 5, price=1.0)
    put(conn, FINAL, "B", 3, price=1.0)
    put(conn, STAGING, "A", 9, price=2.0)  # A grows ...
    put(conn, STAGING, "B", 2, price=2.0)  # ... but B would shrink from 3 to 2
    with pytest.raises(cz.SwapRefused, match=r"Refusing to shrink .*B \(3 -> 2\).*--allow-shrink"):
        cz.swap_in_transaction(conn, STAGING, FINAL)
    assert counts(conn, FINAL) == {"A": 5, "B": 3}
    assert conn.execute(text(f"SELECT max(price_eur_mwh) FROM {FINAL}")).scalar_one() == 1.0  # the old table is untouched, A included


def test_allow_shrink_permits_a_deliberate_rebuild(conn: Connection, caplog: pytest.LogCaptureFixture) -> None:
    put(conn, FINAL, "A", 5)
    put(conn, FINAL, "B", 3)
    put(conn, STAGING, "A", 5)
    put(conn, STAGING, "B", 2)
    with caplog.at_level("WARNING"):
        changes = cz.swap_in_transaction(conn, STAGING, FINAL, allow_shrink=True)
    assert changes == {"A": (5, 5), "B": (3, 2)} and counts(conn, FINAL) == {"A": 5, "B": 2}
    assert "Shrinking" in caplog.text and "B (3 -> 2)" in caplog.text


def test_a_zone_missing_from_staging_counts_as_a_shrink(conn: Connection) -> None:
    put(conn, FINAL, "A", 3)
    put(conn, FINAL, "GONE", 2)
    put(conn, STAGING, "A", 3)
    with pytest.raises(cz.SwapRefused, match=r"GONE \(2 -> 0\)"):
        cz.swap_in_transaction(conn, STAGING, FINAL)
    assert counts(conn, FINAL) == {"A": 3, "GONE": 2}


def test_an_empty_staging_table_is_refused_even_with_allow_shrink(conn: Connection) -> None:
    put(conn, FINAL, "A", 3)
    with pytest.raises(cz.SwapRefused, match="is empty"):
        cz.swap_in_transaction(conn, STAGING, FINAL, allow_shrink=True)
    assert counts(conn, FINAL) == {"A": 3}


def test_the_first_build_into_an_empty_table_works(conn: Connection) -> None:
    put(conn, STAGING, "A", 2)
    assert cz.swap_in_transaction(conn, STAGING, FINAL) == {"A": (0, 2)}


def test_a_failure_after_the_delete_leaves_the_old_rows_in_place(conn: Connection) -> None:
    """The swap runs on the caller's transaction, so if anything after the DELETE fails, rolling back restores the table."""
    put(conn, FINAL, "A", 3, price=1.0)
    put(conn, STAGING, "A", 4, price=2.0)
    savepoint = conn.begin_nested()
    conn.exec_driver_sql(f"DELETE FROM {FINAL}")  # what the swap does first ...
    assert counts(conn, FINAL) == {}
    savepoint.rollback()  # ... and what the caller's rollback undoes
    assert counts(conn, FINAL) == {"A": 3}


def test_shrinking_zones_is_pure_and_sorted() -> None:
    assert cz.shrinking_zones({"B": 5, "A": 5, "C": 5}, {"A": 4, "B": 5}) == ["A (5 -> 4)", "C (5 -> 0)"]
    assert cz.shrinking_zones({"A": 5}, {"A": 5, "Z": 9}) == []


def test_unsafe_table_names_are_refused(conn: Connection) -> None:
    with pytest.raises(ValueError, match="unsafe"):
        cz.zone_counts(conn, "clean.zone_hourly; DROP TABLE x")


# ---------- locking of the whole build (no Spark is started in these paths) ----------


def write_lock(path: Path, started_at: datetime) -> None:
    path.write_text(json.dumps({"pid": os.getpid(), "started_at": started_at.isoformat()}), encoding="utf-8")


def test_the_build_gives_up_when_the_incremental_lock_stays_held(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    lock = tmp_path / "run.lock"
    write_lock(lock, datetime.now(UTC))  # a live, recent holder: this very process
    with caplog.at_level("ERROR"):
        assert cz.run_build(lock_path=lock, lock_wait=timedelta(seconds=0)) == 3
    assert "Gave up after 0 min" in caplog.text and "another run is active" in caplog.text
    assert json.loads(lock.read_text(encoding="utf-8"))["pid"] == os.getpid()  # the holder's lock is untouched


def test_the_build_refuses_when_another_build_holds_the_advisory_lock(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    try:
        engine = db.get_engine()
        other = engine.connect()
    except Exception as exc:
        pytest.skip(f"PostgreSQL not reachable ({type(exc).__name__})")
    other.exec_driver_sql("SELECT pg_advisory_lock(%s)", (cz.ADVISORY_KEY,))
    try:
        lock = tmp_path / "run.lock"
        with caplog.at_level("ERROR"):
            assert cz.run_build(lock_path=lock, lock_wait=timedelta(seconds=0)) == 3
        assert "another clean build is using" in caplog.text
        assert not lock.exists()  # the run lock was released again
    finally:
        other.exec_driver_sql("SELECT pg_advisory_unlock(%s)", (cz.ADVISORY_KEY,))
        other.close()
        engine.dispose()


def test_the_build_shares_its_lock_file_with_the_incremental_run() -> None:
    from pipelines.orchestration.run_incremental import LOCK_PATH

    assert cz.LOCK_PATH == LOCK_PATH and cz.LOCK_WAIT == timedelta(minutes=15)
