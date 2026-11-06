"""The guarded replace of the quality tables, on TEMP tables inside a rolled-back transaction (nothing real is touched).

Skipped when PostgreSQL is not reachable. Rows are made up.
"""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

import pandas as pd
import pytest
from sqlalchemy.engine import Connection

from pipelines.common import db
from pipelines.ingestion.entsoe_common import REPO_ROOT
from pipelines.quality import quality_store as qs

DDL = REPO_ROOT / "sql" / "009_clean_quality.sql"
FINAL, STAGING = "pg_temp.final_s", "pg_temp.staging_s"
BUILT = datetime(2026, 11, 6, tzinfo=UTC)


@pytest.fixture
def conn() -> Iterator[Connection]:
    try:
        engine = db.get_engine()
        db.apply_sql_file(DDL, engine)
        c = engine.connect()
    except Exception as exc:
        pytest.skip(f"PostgreSQL not reachable as grid_pipeline ({type(exc).__name__}); DB tests skipped")
    trans = c.begin()
    c.exec_driver_sql("CREATE TEMP TABLE final_s (LIKE clean.anomaly_scores INCLUDING ALL)")
    c.exec_driver_sql("CREATE TEMP TABLE staging_s (LIKE clean.anomaly_scores INCLUDING ALL)")
    try:
        yield c
    finally:
        trans.rollback()
        c.close()
        engine.dispose()


def put(conn: Connection, table: str, zone: str, n: int, score: float = 0.5) -> None:
    for i in range(n):
        conn.exec_driver_sql(
            f"INSERT INTO {table} (zone_id, utc_timestamp, anomaly_score, is_anomaly, model_version, built_at) VALUES (%s, %s, %s, false, 'v', %s)",
            (zone, datetime(2020, 1, 1, tzinfo=UTC) + timedelta(hours=i), score, BUILT),
        )


def test_replace_swaps_the_content_and_reports_the_counts(conn: Connection) -> None:
    put(conn, FINAL, "A", 3, score=0.1)
    put(conn, STAGING, "A", 5, score=0.9)
    assert qs.replace_from_staging(conn, STAGING, FINAL, qs.SCORE_TABLE_COLUMNS) == (3, 5)
    assert conn.exec_driver_sql(f"SELECT count(*), min(anomaly_score) FROM {FINAL}").one() == (5, 0.9)


def test_a_smaller_result_is_accepted_because_flags_can_disappear(conn: Connection) -> None:
    put(conn, FINAL, "A", 5)
    put(conn, STAGING, "A", 2)
    assert qs.replace_from_staging(conn, STAGING, FINAL, qs.SCORE_TABLE_COLUMNS) == (5, 2)


def test_an_empty_staging_is_refused_and_the_final_table_is_untouched(conn: Connection) -> None:
    put(conn, FINAL, "A", 4)
    with pytest.raises(qs.StagingEmpty):
        qs.replace_from_staging(conn, STAGING, FINAL, qs.SCORE_TABLE_COLUMNS)
    assert qs.count_rows(conn, FINAL) == 4


def test_an_empty_staging_can_be_allowed_for_flags(conn: Connection) -> None:
    put(conn, FINAL, "A", 4)
    assert qs.replace_from_staging(conn, STAGING, FINAL, qs.SCORE_TABLE_COLUMNS, allow_empty=True) == (4, 0)


def test_unsafe_table_names_are_refused(conn: Connection) -> None:
    with pytest.raises(ValueError):
        qs.count_rows(conn, "clean.x; DROP TABLE clean.zone_hourly")


def test_scores_must_have_the_table_columns(conn: Connection) -> None:
    wrong = pd.DataFrame({"zone_id": ["A"], "anomaly_score": [0.1]})
    with pytest.raises(ValueError, match="columns"):
        qs.write_scores_staging(conn, wrong, STAGING)


def test_scores_round_trip_through_copy_with_exact_utc_timestamps(conn: Connection) -> None:
    t = pd.date_range("2019-03-31 00:00", periods=4, freq="h", tz="UTC")  # includes the hours around a clock change in Europe
    frame = pd.DataFrame({"zone_id": "A", "utc_timestamp": t, "anomaly_score": [0.25, 0.5, 0.75, 1.0], "is_anomaly": [False, False, True, True],
                          "model_version": "iforest-test", "built_at": pd.Timestamp("2026-11-06", tz="UTC")})
    put(conn, STAGING, "stale", 2)  # the staging table is emptied first
    qs.write_scores_staging(conn, frame, STAGING)
    rows = conn.exec_driver_sql(f"SELECT zone_id, extract(epoch FROM utc_timestamp), anomaly_score, is_anomaly, model_version FROM {STAGING} ORDER BY utc_timestamp").all()
    assert [(r[0], int(r[1]), r[2], r[3], r[4]) for r in rows] == [("A", int(ts.timestamp()), s, f, "iforest-test") for ts, s, f in zip(t, [0.25, 0.5, 0.75, 1.0], [False, False, True, True])]
