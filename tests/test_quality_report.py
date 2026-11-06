"""The quality report: rows built from the pandas frames, the markdown text, and storing the rows (rolled back). All numbers are made up."""

import json
from collections.abc import Iterator
from datetime import UTC, datetime

import pandas as pd
import pytest
from sqlalchemy.engine import Connection

from pipelines.common import db
from pipelines.ingestion.entsoe_common import REPO_ROOT
from pipelines.quality import quality_report as qr

DDL = REPO_ROOT / "sql" / "009_clean_quality.sql"


def sample_rows() -> list[qr.ReportRow]:
    top = pd.DataFrame(
        {"zone_id": ["A", "A"], "rank": [1, 2], "utc_timestamp": pd.to_datetime(["2020-05-01 11:00", "2020-05-01 12:00"], utc=True), "anomaly_score": [0.7, 0.6],
         "price_eur_mwh": [-499.0, float("nan")], "load_actual_mw": [4000.0, 4100.0], "wind_total_actual_mw": [10.0, 20.0], "solar_actual_mw": [999.5, 1.0]}
    )
    validation = pd.DataFrame(
        [{"zone_id": "A", "rule": "stuck_value", "cases": 40, "scorable": 38, "in_top_share": 0, "in_top_10": 0, "in_top_50": 1, "best_rank": 12.0, "median_rank": 3000.0}]
    )
    rows = qr.top_rows(top) + qr.validation_rows(validation)
    rows += [
        qr.ReportRow("rule_flags", "A", "hours", 31.0, column_name="solar_actual_mw", rule="solar_at_night"),
        qr.ReportRow("severity_counts", "A", "error", 2.0), qr.ReportRow("severity_counts", "A", "warning", 71.0), qr.ReportRow("severity_counts", "A", "info", 3401.0),
        qr.ReportRow("anomalies", "A", "scored_hours", 1000.0), qr.ReportRow("anomalies", "A", "anomaly_hours", 5.0), qr.ReportRow("anomalies", "A", "score_threshold", 0.6071),
    ]
    for metric, value in (("present", 90.0), ("filled", 3.0), ("null_leading", 1.0), ("null_interior", 4.0), ("null_trailing", 2.0)):
        rows.append(qr.ReportRow("completeness", "A", metric, value, column_name="load_actual_mw"))
    for metric in ("present", "filled", "null_leading", "null_interior", "null_trailing"):
        rows.append(qr.ReportRow("completeness", "A", metric, 100.0 if metric == "present" else 0.0, column_name="temperature_2m_c"))
    return rows


def test_top_rows_keep_the_values_and_turn_nan_into_null() -> None:
    rows = [r for r in sample_rows() if r.section == "top_anomalies"]
    assert [r.metric for r in rows] == ["rank_01", "rank_02"]
    first, second = json.loads(rows[0].value_text), json.loads(rows[1].value_text)
    assert first["utc_hour"] == "2020-05-01 11:00" and first["price_eur_mwh"] == -499.0
    assert second["price_eur_mwh"] is None
    assert rows[0].value_num == 0.7


def test_validation_rows_carry_every_metric_with_the_rule_as_key() -> None:
    rows = [r for r in sample_rows() if r.section == "iforest_validation"]
    assert {r.metric for r in rows} == {"cases", "scorable", "in_top_share", "in_top_10", "in_top_50", "best_rank", "median_rank"}
    assert {r.rule for r in rows} == {"stuck_value"} and {r.column_name for r in rows} == {""}


def test_markdown_has_every_section_and_the_numbers() -> None:
    text = qr.render_markdown(sample_rows(), {"run": 7, "git commit": "abc"}, {"rules": 41.2, "forest": 9.8})
    for heading in ("# Quality report", "## Runtime", "## Flags by severity", "## Flags by rule", "## Isolation Forest", "## Completeness", "## Top anomalies per zone", "### A"):
        assert heading in text
    assert "- **run:** 7" in text
    assert "| total | 51.0 |" in text
    assert "| A | 2 | 71 | 3,401 |" in text  # severity counts
    assert "| A | solar_actual_mw | solar_at_night | 31 |" in text
    assert "| A | 1,000 | 5 | 0.607 |" in text  # scored, marked, threshold
    assert "| A | stuck_value | 40 | 38 | 0 | 0 | 1 | 12 | 3,000 |" in text
    assert "| 1 | 2020-05-01 11:00 | 0.700 | -499.0 | 4,000.0 | 10.0 | 999.5 |" in text
    assert "few cases" in text  # the caveat about the small number of known cases is always printed


def test_completeness_lists_only_columns_with_something_to_report() -> None:
    text = qr.render_markdown(sample_rows(), {}, {})
    assert "| A | load_actual_mw | 90 | 3 | 1 | 4 | 2 |" in text
    assert "temperature_2m_c" not in text  # complete: no filled and no empty hours


def test_an_empty_validation_and_no_flags_are_said_plainly() -> None:
    text = qr.render_markdown([], {}, {})
    assert "No rule flagged anything." in text and "No rule produced a known case." in text


def test_report_file_name_is_utc_and_sortable() -> None:
    assert qr.report_file_name(datetime(2026, 11, 6, 12, 39, 55, tzinfo=UTC)) == "quality_report_20261106T123955Z.md"


@pytest.fixture
def conn() -> Iterator[Connection]:
    try:
        engine = db.get_engine()
        db.apply_sql_file(DDL, engine)
        c = engine.connect()
    except Exception as exc:
        pytest.skip(f"PostgreSQL not reachable as grid_pipeline ({type(exc).__name__}); DB tests skipped")
    trans = c.begin()
    try:
        yield c
    finally:
        trans.rollback()
        c.close()
        engine.dispose()


def test_rows_are_stored_under_their_run_and_keys_stay_unique(conn: Connection) -> None:
    run_id = conn.exec_driver_sql(
        "INSERT INTO ops.quality_runs (started_at, status, thresholds_sha) VALUES (now(), 'running', 'x') RETURNING quality_run_id"
    ).scalar_one()
    rows = sample_rows()
    qr.store_rows(conn, run_id, rows)
    assert conn.exec_driver_sql("SELECT count(*) FROM ops.quality_report WHERE quality_run_id = %s", (run_id,)).scalar_one() == len(rows)
    top = conn.exec_driver_sql("SELECT value_num, value_text FROM ops.quality_report WHERE quality_run_id = %s AND section = 'top_anomalies' AND metric = 'rank_01'", (run_id,)).one()
    assert top[0] == 0.7 and json.loads(top[1])["solar_actual_mw"] == 999.5
    with pytest.raises(Exception, match="quality_report_pkey"):  # the same key twice is refused
        conn.exec_driver_sql("SAVEPOINT s")
        qr.store_rows(conn, run_id, rows[:1])
