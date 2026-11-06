"""The quality-layer tables (sql/009) exist with timestamptz columns, the right keys and the severity check.

Skipped when PostgreSQL is not reachable (same convention as the other DB tests). Applying the DDL is idempotent, so the
test applies it first. Nothing is written: the one insert test runs in a transaction that is rolled back.
"""

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from pipelines.common import db
from pipelines.ingestion.entsoe_prices import REPO_ROOT

DDL = REPO_ROOT / "sql" / "009_clean_quality.sql"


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


def test_the_ddl_file_has_no_percent_signs() -> None:
    assert "%" not in DDL.read_text(encoding="utf-8")


def test_applying_the_ddl_twice_is_harmless(engine) -> None:
    db.apply_sql_file(DDL, engine)


@pytest.mark.parametrize(
    ("table", "key"),
    [
        ("clean.quality_flags", ["zone_id", "utc_timestamp", "column_name", "rule"]),
        ("clean.quality_flags_staging", ["zone_id", "utc_timestamp", "column_name", "rule"]),
        ("clean.anomaly_scores", ["zone_id", "utc_timestamp"]),
        ("clean.anomaly_scores_staging", ["zone_id", "utc_timestamp"]),
        ("ops.quality_report", ["quality_run_id", "section", "zone_id", "column_name", "rule", "metric"]),
    ],
)
def test_primary_keys(engine, table: str, key: list[str]) -> None:
    assert _key(engine, table) == key


def test_every_time_column_is_timestamptz(engine) -> None:
    sql = text(
        "SELECT table_schema || '.' || table_name || '.' || column_name FROM information_schema.columns "
        "WHERE ((table_schema = 'clean' AND table_name LIKE 'quality_flags%') OR (table_schema = 'clean' AND table_name LIKE 'anomaly_scores%') "
        "OR (table_schema = 'ops' AND table_name LIKE 'quality_%')) AND data_type = 'timestamp without time zone'"
    )
    with engine.connect() as conn:
        assert [r[0] for r in conn.execute(sql)] == []


def test_the_severity_check_rejects_an_unknown_value(engine) -> None:
    insert = text(
        "INSERT INTO clean.quality_flags (zone_id, utc_timestamp, column_name, rule, severity, value, detail, built_at) "
        "VALUES ('DE', '2020-01-01 00:00+00', 'price_eur_mwh', 'price_placeholder', :sev, 999, 'test', now())"
    )
    with engine.connect() as conn:  # a valid severity is accepted (rolled back)
        trans = conn.begin()
        try:
            conn.execute(insert, {"sev": "warning"})
        finally:
            trans.rollback()
    with engine.connect() as conn:  # an unknown one is refused by the CHECK constraint, not by the key
        trans = conn.begin()
        try:
            with pytest.raises(IntegrityError, match="quality_flags_severity_ck"):
                conn.execute(insert, {"sev": "fatal"})
        finally:
            trans.rollback()
    with engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM clean.quality_flags WHERE detail = 'test'")).scalar_one() == 0
