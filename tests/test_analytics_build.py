"""Tests for the guarded swap of the analytics build and the pure parts of its read-only verification.

The swap tests change the real staging tables INSIDE a transaction that is always rolled back, so nothing is kept. They are skipped
when PostgreSQL is not reachable or the analytics tables have never been built (staging empty).
"""

import pandas as pd
import pytest
from sqlalchemy import text

from pipelines.common import db
from pipelines.processing import analytics_rules as a
from pipelines.processing import build_analytics as b
from pipelines.quality import analytics_verification as v
from pipelines.quality.quality_store import StagingEmpty


@pytest.fixture
def engine():
    try:
        eng = db.get_engine()
        with eng.connect() as conn:
            built = conn.execute(text("SELECT count(*) FROM analytics.zone_hourly_staging")).scalar_one()
    except Exception as exc:
        pytest.skip(f"analytics tables not available ({type(exc).__name__}); DB tests skipped")
    if not built:
        pytest.skip("analytics staging is empty: run python -m pipelines.processing.build_analytics first")
    yield eng
    eng.dispose()


def test_the_four_tables_are_listed_with_the_types_of_the_rules() -> None:
    assert [name for name, _ in b.TABLES] == ["zone_hourly", "zone_daily", "zone_monthly", "zone_yearly"]
    assert [types for _, types in b.TABLES] == [a.HOURLY_TYPES, a.DAILY_TYPES, a.MONTHLY_TYPES, a.YEARLY_TYPES]


def test_an_hour_missing_from_staging_is_a_problem(engine) -> None:
    with engine.connect() as conn:
        clean = b.zone_counts(conn, "clean.zone_hourly")
    with engine.connect() as conn:
        trans = conn.begin()
        try:
            conn.execute(text("DELETE FROM analytics.zone_hourly_staging WHERE (zone_id, utc_timestamp) = (SELECT zone_id, utc_timestamp FROM analytics.zone_hourly_staging LIMIT 1)"))
            problems = b.staging_problems(conn, clean)
            assert any("hourly rows per zone" in p for p in problems)
        finally:
            trans.rollback()


def test_an_empty_staging_table_stops_the_swap_and_the_rollback_leaves_all_four_tables(engine) -> None:
    with engine.connect() as conn:
        before = {name: conn.execute(text(f"SELECT count(*) FROM analytics.{name}")).scalar_one() for name, _ in b.TABLES}
    with engine.connect() as conn:
        trans = conn.begin()
        try:
            conn.execute(text("DELETE FROM analytics.zone_yearly_staging"))  # the LAST table to be swapped is empty
            with pytest.raises(StagingEmpty):
                b.swap_all(conn)
        finally:
            trans.rollback()
    with engine.connect() as conn:
        after = {name: conn.execute(text(f"SELECT count(*) FROM analytics.{name}")).scalar_one() for name, _ in b.TABLES}
    assert after == before


def test_value_factor_checks_on_a_made_up_table() -> None:
    years = list(range(2015, 2021))
    table = pd.DataFrame({
        "zone_id": "DE", "year": years, "hours": 8760, "solar_h": 8760,
        "vf_wind": [0.9, 0.8, 0.85, 0.9, 0.95, 1.05], "vf_solar": [0.99, 0.95, 0.9, 0.85, 0.8, 0.75],
    })
    checks = {c.name: c for c in v.value_factor_checks(table)}
    assert checks["DE wind value factor below 1 in most years"].ok  # 5 of 6
    assert checks["DE solar value factor below 1 in most years"].ok
    assert next(c for n, c in checks.items() if "declines" in n).ok
    rising = table.assign(vf_solar=[0.5, 0.6, 0.7, 0.8, 0.9, 1.0])
    assert not next(c for n, c in ((c.name, c) for c in v.value_factor_checks(rising)) if "declines" in n).ok
