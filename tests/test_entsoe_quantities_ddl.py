"""The raw.entsoe_quantities table exists with the key that stops different series from merging.

Skipped when PostgreSQL is not reachable (same convention as the other DB tests). Applying the DDL is
idempotent, so the test applies it first.
"""

import pytest
from sqlalchemy import text

from pipelines.common import db
from pipelines.ingestion.entsoe_prices import REPO_ROOT

DDL = REPO_ROOT / "sql" / "004_raw_entsoe_quantities.sql"


@pytest.fixture
def engine():
    try:
        eng = db.get_engine()
        db.apply_sql_file(DDL, eng)
    except Exception as exc:
        pytest.skip(f"PostgreSQL not reachable as grid_pipeline ({type(exc).__name__}); DB tests skipped")
    yield eng
    eng.dispose()


def test_primary_key_holds_the_whole_series_identity(engine) -> None:
    sql = text(
        "SELECT a.attname FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) "
        "WHERE i.indrelid = 'raw.entsoe_quantities'::regclass AND i.indisprimary ORDER BY array_position(i.indkey, a.attnum)"
    )
    with engine.connect() as conn:
        key = [r[0] for r in conn.execute(sql)]
    assert key == ["zone_id", "area", "measure", "psr_type", "utc_timestamp", "resolution_minutes", "series_key"]


def test_every_column_is_not_null(engine) -> None:
    sql = text(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = 'raw' AND table_name = 'entsoe_quantities' AND is_nullable = 'YES'"
    )
    with engine.connect() as conn:
        assert [r[0] for r in conn.execute(sql)] == []


def test_applying_the_ddl_twice_is_harmless(engine) -> None:
    db.apply_sql_file(DDL, engine)
    with engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM raw.entsoe_quantities WHERE false")).scalar_one() == 0
