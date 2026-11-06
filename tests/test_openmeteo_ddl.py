"""The raw weather tables exist with the keys that stop different series from merging, and no NULL values.

Skipped when PostgreSQL is not reachable (same convention as the other DB tests). Applying the DDL is
idempotent, so the test applies it first.
"""

import pytest
from sqlalchemy import text

from pipelines.common import db
from pipelines.ingestion.entsoe_prices import REPO_ROOT

DDL = REPO_ROOT / "sql" / "005_raw_weather.sql"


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
        f"WHERE i.indrelid = '{table}'::regclass AND i.indisprimary ORDER BY array_position(i.indkey, a.attnum)"
    )
    with engine.connect() as conn:
        return [r[0] for r in conn.execute(sql)]


def test_hourly_primary_key_is_the_series_identity(engine) -> None:
    assert _key(engine, "raw.weather_hourly") == ["zone_id", "point_id", "variable", "utc_timestamp"]


def test_points_primary_key_is_zone_point_model(engine) -> None:
    assert _key(engine, "raw.weather_points") == ["zone_id", "point_id", "model"]


@pytest.mark.parametrize("table", ["weather_hourly", "weather_points"])
def test_every_column_is_not_null(engine, table: str) -> None:
    sql = text(
        "SELECT column_name FROM information_schema.columns "
        f"WHERE table_schema = 'raw' AND table_name = '{table}' AND is_nullable = 'YES'"
    )
    with engine.connect() as conn:
        assert [r[0] for r in conn.execute(sql)] == []


def test_hourly_has_exactly_the_agreed_columns(engine) -> None:
    sql = text("SELECT column_name FROM information_schema.columns WHERE table_schema = 'raw' AND table_name = 'weather_hourly' ORDER BY ordinal_position")
    with engine.connect() as conn:
        assert [r[0] for r in conn.execute(sql)] == [
            "utc_timestamp", "zone_id", "point_id", "variable", "value", "unit", "model", "source_file", "loaded_at",
        ]


def test_applying_the_ddl_twice_is_harmless(engine) -> None:
    db.apply_sql_file(DDL, engine)
    with engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM raw.weather_hourly WHERE false")).scalar_one() == 0
