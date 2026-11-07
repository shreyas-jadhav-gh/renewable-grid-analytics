"""Startup DDL must never wait for, or change, anything in steady state.

Why: during the unattended run, notebooks and Power BI keep read-only sessions open on raw, clean, analytics and ops tables. A statement that
needs an ACCESS EXCLUSIVE lock (ALTER TABLE ... even with IF NOT EXISTS) would queue behind such a session and the hourly run would hang.
These tests need the real database (skipped if it is not reachable). They apply the idempotent DDL files, so the live schema must already be
current (sql/012 applied once); on a database that still needs the one-time constraint change the 012 step fails fast with the lock message.
"""

from collections.abc import Iterator
from pathlib import Path

import pytest
from sqlalchemy.engine import Connection, Engine

from pipelines.common import db
from pipelines.ingestion import entsoe_prices, entsoe_quantities, openmeteo_weather
from pipelines.ingestion.entsoe_common import REPO_ROOT
from pipelines.orchestration import run_incremental as ri
from pipelines.processing.build_analytics import DDL_PATH as ANALYTICS_DDL
from pipelines.processing.clean_zone_hourly import DDL_PATH as CLEAN_DDL
from pipelines.quality.run_quality import DDL_PATH as QUALITY_DDL
from tests import ddl_snapshot
from tests.ops_temp import DDL_011, TEMP, create_temp_ops_tables, swap_names

# every file the hourly chain applies at its start, in the order it applies them
STARTUP_DDL = [entsoe_prices.DDL_PATH, entsoe_quantities.DDL_PATH, openmeteo_weather.DDL_PATH, *ri.OPS_DDLS, CLEAN_DDL, QUALITY_DDL, ANALYTICS_DDL]
READ_TABLES = [
    "ops.runs", "ops.run_items", "ops.run_stages", "ops.freshness", "ops.quality_runs", "ops.quality_report",
    "raw.entsoe_day_ahead_prices", "raw.entsoe_quantities", "raw.weather_hourly", "raw.weather_points",
    "clean.zone_hourly", "clean.quality_flags", "clean.anomaly_scores",
    "analytics.zone_hourly", "analytics.zone_daily", "analytics.zone_monthly", "analytics.zone_yearly",
]


@pytest.fixture
def engine() -> Iterator[Engine]:
    try:
        eng = db.get_engine()
        eng.connect().close()
    except Exception as exc:
        pytest.skip(f"PostgreSQL not reachable as grid_pipeline ({type(exc).__name__}); DB tests skipped")
    yield eng
    eng.dispose()


@pytest.fixture
def readers(engine: Engine) -> Iterator[Connection]:
    """A second session that has read every table and keeps its transaction open (a notebook that was left open)."""
    conn = engine.connect()
    trans = conn.begin()
    for table in READ_TABLES:
        conn.exec_driver_sql(f"SELECT 1 FROM {table} LIMIT 1").fetchall()
    try:
        yield conn
    finally:
        trans.rollback()
        conn.close()


def test_every_startup_file_exists() -> None:
    assert len(STARTUP_DDL) == len({p.name for p in STARTUP_DDL}) == 9 and all(p.is_file() for p in STARTUP_DDL)


def test_startup_ddl_goes_through_while_readers_hold_their_transactions_open(engine: Engine, readers: Connection) -> None:
    for path in STARTUP_DDL:
        db.apply_sql_file(path, engine, lock_timeout="2s")  # an ACCESS EXCLUSIVE request would conflict with the reader and time out here


def test_a_second_application_changes_nothing_in_the_catalog(engine: Engine) -> None:
    for path in STARTUP_DDL:  # first: whatever is still missing is created
        db.apply_sql_file(path, engine)
    with engine.connect() as conn:
        before = ddl_snapshot.take(conn, identities=True)
    for path in STARTUP_DDL:
        db.apply_sql_file(path, engine)
    with engine.connect() as conn:
        after = ddl_snapshot.take(conn, identities=True)
    assert ddl_snapshot.diff(before, after) == []  # same columns, indexes, constraints (same oids: nothing was dropped and re-added), files


def test_the_live_stage_constraint_allows_partial(engine: Engine) -> None:
    with engine.connect() as conn:
        definition = conn.exec_driver_sql(
            "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = to_regclass('ops.run_stages') AND conname = 'run_stages_status_ck'"
        ).scalar_one()
    assert "'partial'" in definition


def test_an_unguarded_alter_table_does_time_out_with_a_clear_message(engine: Engine, readers: Connection, tmp_path: Path) -> None:
    """The proof that the test above can fail: the old, unguarded statement of sql/011 waits behind the reader and is cut off."""
    unguarded = tmp_path / "unguarded.sql"
    unguarded.write_text("ALTER TABLE ops.runs ADD COLUMN IF NOT EXISTS entry_point text;\n", encoding="utf-8")
    with pytest.raises(db.DdlLockTimeout, match=r"unguarded\.sql: could not get a lock within 1s"):
        db.apply_sql_file(unguarded, engine, lock_timeout="1s")


# ---------- the guards themselves, on temp tables (no live schema needed) ----------


@pytest.fixture
def temp_conn(engine: Engine) -> Iterator[Connection]:
    conn = engine.connect()
    trans = conn.begin()
    create_temp_ops_tables(conn)
    try:
        yield conn
    finally:
        trans.rollback()
        conn.close()


def constraint_oid(conn: Connection) -> int:
    return conn.exec_driver_sql(
        f"SELECT oid::int FROM pg_constraint WHERE conrelid = to_regclass('{TEMP.stages}') AND conname = 'run_stages_status_ck'"
    ).scalar_one()


def test_012_widens_an_old_constraint_once_and_is_a_no_op_afterwards(temp_conn: Connection) -> None:
    ddl_012 = swap_names((REPO_ROOT / "sql" / "012_ops_partial_status.sql").read_text(encoding="utf-8"))
    temp_conn.exec_driver_sql(f"ALTER TABLE {TEMP.stages} DROP CONSTRAINT run_stages_status_ck")
    temp_conn.exec_driver_sql(
        f"ALTER TABLE {TEMP.stages} ADD CONSTRAINT run_stages_status_ck CHECK (status IN ('running', 'ok', 'failed', 'skipped', 'abandoned'))"
    )
    old_oid = constraint_oid(temp_conn)
    temp_conn.exec_driver_sql(ddl_012)
    new_oid = constraint_oid(temp_conn)
    assert new_oid != old_oid  # first application: replaced
    temp_conn.exec_driver_sql(f"INSERT INTO {TEMP.runs} (started_at, components, zones, args, status) VALUES (now(), 'x', 'all', '', 'ok')")
    temp_conn.exec_driver_sql(f"INSERT INTO {TEMP.stages} (run_id, seq, stage, status) SELECT run_id, 1, 'ingestion', 'partial' FROM {TEMP.runs}")  # accepted now
    temp_conn.exec_driver_sql(ddl_012)
    assert constraint_oid(temp_conn) == new_oid  # second application: untouched


def test_011_does_not_alter_the_runs_table_again(temp_conn: Connection) -> None:
    before = temp_conn.exec_driver_sql(f"SELECT relfilenode, relnatts FROM pg_class WHERE oid = to_regclass('{TEMP.runs}')").one()
    temp_conn.exec_driver_sql(swap_names(DDL_011))
    assert temp_conn.exec_driver_sql(f"SELECT relfilenode, relnatts FROM pg_class WHERE oid = to_regclass('{TEMP.runs}')").one() == before
    columns = [r[0] for r in temp_conn.exec_driver_sql(f"SELECT attname FROM pg_attribute WHERE attrelid = to_regclass('{TEMP.runs}') AND attnum > 0 AND NOT attisdropped")]
    assert columns.count("entry_point") == 1
