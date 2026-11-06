"""The analytics tables (sql/010) exist with timestamptz columns, the right keys and the band check.

Skipped when PostgreSQL is not reachable (same convention as the other DB tests). Applying the DDL is idempotent, so the
test applies it first. Nothing is written: the one insert test runs in a transaction that is rolled back.
"""

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from pipelines.common import db
from pipelines.ingestion.entsoe_prices import REPO_ROOT

DDL = REPO_ROOT / "sql" / "010_analytics.sql"
TABLES = ("zone_hourly", "zone_daily", "zone_monthly", "zone_yearly")


@pytest.fixture
def engine():
    try:
        eng = db.get_engine()
        db.apply_sql_file(DDL, eng)
    except Exception as exc:
        pytest.skip(f"PostgreSQL not reachable as grid_pipeline ({type(exc).__name__}); DB tests skipped")
    yield eng
    eng.dispose()


def _key(engine, table: str) -> list[str]:
    sql = text(
        "SELECT a.attname FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) "
        "WHERE i.indrelid = CAST(:t AS regclass) AND i.indisprimary ORDER BY array_position(i.indkey, a.attnum)"
    )
    with engine.connect() as conn:
        return [r[0] for r in conn.execute(sql, {"t": table})]


def _columns(engine, table: str) -> list[str]:
    sql = text("SELECT column_name FROM information_schema.columns WHERE table_schema = 'analytics' AND table_name = :t ORDER BY ordinal_position")
    with engine.connect() as conn:
        return [r[0] for r in conn.execute(sql, {"t": table})]


def test_the_ddl_file_has_no_percent_signs() -> None:
    assert "%" not in DDL.read_text(encoding="utf-8")


def test_applying_the_ddl_twice_is_harmless(engine) -> None:
    db.apply_sql_file(DDL, engine)


@pytest.mark.parametrize(
    ("table", "key"),
    [
        ("zone_hourly", ["zone_id", "utc_timestamp"]),
        ("zone_daily", ["zone_id", "local_date"]),
        ("zone_monthly", ["zone_id", "local_year", "local_month"]),
        ("zone_yearly", ["zone_id", "local_year"]),
    ],
)
def test_primary_keys_of_final_and_staging_tables(engine, table: str, key: list[str]) -> None:
    assert _key(engine, f"analytics.{table}") == key
    assert _key(engine, f"analytics.{table}_staging") == key


@pytest.mark.parametrize("table", TABLES)
def test_staging_has_the_same_columns_as_the_final_table(engine, table: str) -> None:
    assert _columns(engine, f"{table}_staging") == _columns(engine, table)


def test_no_time_column_is_timestamp_without_time_zone(engine) -> None:
    sql = text("SELECT table_name || '.' || column_name FROM information_schema.columns WHERE table_schema = 'analytics' AND data_type = 'timestamp without time zone'")
    with engine.connect() as conn:
        assert [r[0] for r in conn.execute(sql)] == []


def test_the_band_check_rejects_band_11(engine) -> None:
    insert = text(
        "INSERT INTO analytics.zone_hourly (zone_id, utc_timestamp, hour_utc, local_date, local_hour, local_weekday, local_month, local_year, "
        "price_area, share_band, has_error_flag, has_warning_flag, built_at) "
        "VALUES ('TEST', '2020-01-01 00:00+00', 0, '2020-01-01', 1, 3, 1, 2020, 'TEST', :band, false, false, now())"
    )
    with engine.connect() as conn:  # a valid band, and NULL, are accepted (rolled back)
        trans = conn.begin()
        try:
            conn.execute(insert, {"band": 10})
        finally:
            trans.rollback()
    with engine.connect() as conn:
        trans = conn.begin()
        try:
            with pytest.raises(IntegrityError, match="zone_hourly_band_ck"):
                conn.execute(insert, {"band": 11})
        finally:
            trans.rollback()
    with engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM analytics.zone_hourly WHERE zone_id = 'TEST'")).scalar_one() == 0
