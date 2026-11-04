"""Tests for the quantities chunk loader and CLI. No live API: a fake client returns saved XML fixtures.

The DB tests use a TEMP table inside a transaction that is rolled back, so the real
raw.entsoe_quantities is never touched.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Connection

from pipelines.common import db
from pipelines.ingestion import entsoe_quantities as eq
from pipelines.ingestion.entsoe_client import EntsoeError, RawResponse
from pipelines.ingestion.entsoe_quantities import QuantityChunk, load_chunk, quantity_params

FIXTURES = Path(__file__).parent / "fixtures" / "entsoe"
TEMP = "pg_temp.quantities_test"
ALL = ("B16", "B18", "B19")


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


class FakeClient:
    """Stands in for EntsoeClient: returns queued responses (or raises queued exceptions)."""

    def __init__(self, *items: Any) -> None:
        self.items, self.calls = list(items), []

    def fetch(self, params: dict, start: datetime, end: datetime) -> RawResponse:
        self.calls.append((params, start, end))
        item = self.items.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def xml(name: str, status: int = 200, empty: bool = False) -> RawResponse:
    return RawResponse((FIXTURES / name).read_bytes(), status, empty)


LOAD = QuantityChunk("DK_1", "DK_1", utc(2020, 9, 15), utc(2020, 9, 16), "load_actual")
SOLAR = QuantityChunk("DK_1", "DK_1", utc(2020, 9, 15), utc(2020, 9, 16), "generation_actual", "B16", ALL)
FORECAST = QuantityChunk("DK_1", "DK_1", utc(2020, 9, 15), utc(2020, 9, 16), "generation_forecast_da", None, ALL)
DE_AT_LU_SOLAR = QuantityChunk("DE", "DE_AT_LU", utc(2016, 6, 15), utc(2016, 6, 16), "generation_actual", "B16", ALL)


@pytest.fixture
def conn() -> Iterator[Connection]:
    try:
        engine = db.get_engine()
        c = engine.connect()
    except Exception as exc:
        pytest.skip(f"PostgreSQL not reachable as grid_pipeline ({type(exc).__name__}); DB tests skipped")
    trans = c.begin()
    c.exec_driver_sql("CREATE TEMP TABLE quantities_test (LIKE raw.entsoe_quantities INCLUDING ALL)")
    try:
        yield c
    finally:
        trans.rollback()
        c.close()
        engine.dispose()


def begin_on(conn: Connection):
    @contextmanager
    def begin() -> Iterator[Connection]:
        yield conn

    return begin


def count(conn: Connection, where: str = "true") -> int:
    return conn.execute(text(f"SELECT count(*) FROM {TEMP} WHERE {where}")).scalar_one()


def insert_row(conn: Connection, measure: str, psr: str, value: float, ts: str = "2020-09-15T06:00Z") -> None:
    conn.exec_driver_sql(
        f"INSERT INTO {TEMP} VALUES (%s, 'DK_1', 'DK_1', %s, %s, 60, 'k', %s, 'MAW', 'old.xml', now())", (ts, measure, psr, value)
    )


# ---------- load_chunk ----------


def test_load_chunk_saves_raw_pads_the_request_and_cuts_rows_to_the_chunk(conn: Connection, tmp_path: Path) -> None:
    client = FakeClient(xml("real_DK_1_load_actual_2020-09-15.xml"))
    report = load_chunk(client, begin_on(conn), LOAD, raw_dir=tmp_path, table=TEMP)
    params, start, end = client.calls[0]
    assert params == quantity_params(LOAD) and (start, end) == (LOAD.start - timedelta(days=1), LOAD.end + timedelta(days=1))
    # the fixture covers 2020-09-14T22:00Z..2020-09-15T22:00Z; the chunk is 09-15 00:00..09-16 00:00 -> 22 hours
    assert (report.status, report.rows, report.resolutions, report.detail, report.n_series) == ("ok", 22, "60", "MAW", 1)
    assert count(conn) == 22 and count(conn, "utc_timestamp < '2020-09-15T00:00Z'") == 0
    saved = list(tmp_path.rglob("*.xml"))
    assert len(saved) == 1 and saved[0].read_bytes() == (FIXTURES / "real_DK_1_load_actual_2020-09-15.xml").read_bytes()
    row = conn.execute(text(f"SELECT zone_id, area, measure, psr_type, source_file FROM {TEMP} LIMIT 1")).one()
    assert tuple(row[:4]) == ("DK_1", "DK_1", "load_actual", "-") and row[4].endswith(".xml")


def test_rerun_does_not_duplicate(conn: Connection, tmp_path: Path) -> None:
    for _ in range(2):
        load_chunk(FakeClient(xml("real_DK_1_load_actual_2020-09-15.xml")), begin_on(conn), LOAD, raw_dir=tmp_path, table=TEMP)
    assert count(conn) == 22 and len(list(tmp_path.rglob("*.xml"))) == 2  # two raw files kept, one set of rows


def test_a_rerun_replaces_changed_values(conn: Connection, tmp_path: Path) -> None:
    load_chunk(FakeClient(xml("real_DK_1_load_actual_2020-09-15.xml")), begin_on(conn), LOAD, raw_dir=tmp_path, table=TEMP)
    insert_row(conn, "load_actual", "-", -1.0, "2020-09-15T06:00Z")  # a stale, different series key at the same time
    assert count(conn) == 23
    load_chunk(FakeClient(xml("real_DK_1_load_actual_2020-09-15.xml")), begin_on(conn), LOAD, raw_dir=tmp_path, table=TEMP)
    assert count(conn) == 22 and count(conn, "value = -1") == 0


def test_replacing_one_production_type_leaves_other_types_and_measures_alone(conn: Connection, tmp_path: Path) -> None:
    insert_row(conn, "generation_actual", "B19", 7.0)
    insert_row(conn, "load_actual", "-", 8.0)
    report = load_chunk(FakeClient(xml("real_DK_1_gen_actual_B16_2020-09-15.xml")), begin_on(conn), SOLAR, raw_dir=tmp_path, table=TEMP)
    assert report.status == "ok" and report.rows == 22
    assert count(conn, "psr_type = 'B19' AND value = 7") == 1 and count(conn, "measure = 'load_actual' AND value = 8") == 1
    assert count(conn, "psr_type = 'B16'") == 22


def test_all_type_forecast_chunk_replaces_every_type_of_that_measure(conn: Connection, tmp_path: Path) -> None:
    insert_row(conn, "generation_forecast_da", "B18", 99.0)  # stale, lives in the chunk's range
    insert_row(conn, "generation_actual", "B18", 5.0)  # another measure: must stay
    report = load_chunk(FakeClient(xml("real_DK_1_wsfc_allpsr_2020-09-15.xml")), begin_on(conn), FORECAST, raw_dir=tmp_path, table=TEMP)
    assert report.status == "ok" and report.n_series == 3
    assert count(conn, "measure = 'generation_forecast_da' AND value = 99") == 0
    assert count(conn, "measure = 'generation_forecast_da'") == 66  # 3 types x 22 hours
    assert count(conn, "measure = 'generation_actual' AND value = 5") == 1


def test_zero_consumption_series_is_dropped_and_reported(conn: Connection, tmp_path: Path) -> None:
    report = load_chunk(FakeClient(xml("real_DE_AT_LU_gen_actual_B16_2016-06-15.xml")), begin_on(conn), DE_AT_LU_SOLAR, raw_dir=tmp_path, table=TEMP)
    assert report.status == "ok" and report.rows == 88 and report.n_series == 1  # 22 hours x 4 quarter-hours, generation only
    assert "dropped 1 all-zero consumption series" in report.message
    assert count(conn, "series_key LIKE '%|out|%'") == 0 and count(conn, "resolution_minutes = 15") == 88


def test_all_zero_series_are_kept_and_named_in_the_report(conn: Connection, tmp_path: Path) -> None:
    chunk = QuantityChunk("NO_2", "NO_2", utc(2020, 9, 15), utc(2020, 9, 16), "generation_forecast_da", None, ALL)
    report = load_chunk(FakeClient(xml("real_NO_2_wsfc_allpsr_2020-09-15.xml")), begin_on(conn), chunk, raw_dir=tmp_path, table=TEMP)
    assert report.status == "ok" and report.rows == 66 and "all-zero series kept: B16,B18" in report.message


def test_empty_answer_keeps_existing_rows_and_warns(conn: Connection, tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    load_chunk(FakeClient(xml("real_DK_1_load_actual_2020-09-15.xml")), begin_on(conn), LOAD, raw_dir=tmp_path, table=TEMP)
    empty = QuantityChunk("IT_NORD", "IT_NORD", utc(2020, 9, 15), utc(2020, 9, 16), "generation_actual", "B18", ALL)
    with caplog.at_level("WARNING"):
        report = load_chunk(FakeClient(xml("real_IT_NORD_gen_actual_B18_2020-09-15.xml", 200, True)), begin_on(conn), empty, raw_dir=tmp_path, table=TEMP)
    assert report.status == "empty" and count(conn) == 22
    assert any("no rows in the answer" in r.getMessage() for r in caplog.records)


def test_another_areas_answer_fails_the_chunk_and_writes_nothing(conn: Connection, tmp_path: Path) -> None:
    report = load_chunk(FakeClient(xml("real_DE_LU_load_actual_2020-09-15.xml")), begin_on(conn), LOAD, raw_dir=tmp_path, table=TEMP)
    assert report.status == "failed" and "UnexpectedSeriesError" in report.message and "area code" in report.message
    assert count(conn) == 0 and len(list(tmp_path.rglob("*.xml"))) == 1  # the raw answer stays for inspection


def test_api_and_parse_failures_are_reported_and_write_nothing(conn: Connection, tmp_path: Path) -> None:
    bad_xml = RawResponse(b"<GL_MarketDocument", 200, False)
    for item, text_part in ((EntsoeError("ENTSO-E request failed (HTTP 500)"), "HTTP 500"), (bad_xml, "Not valid XML")):
        report = load_chunk(FakeClient(item), begin_on(conn), LOAD, raw_dir=tmp_path, table=TEMP)
        assert report.status == "failed" and text_part in report.message
    assert count(conn) == 0


def test_non_zero_consumption_series_fails_the_chunk(conn: Connection, tmp_path: Path) -> None:
    raw = (FIXTURES / "real_DE_AT_LU_gen_actual_B16_2016-06-15.xml").read_bytes().replace(b"<quantity>0</quantity>", b"<quantity>12.5</quantity>")
    report = load_chunk(FakeClient(RawResponse(raw, 200, False)), begin_on(conn), DE_AT_LU_SOLAR, raw_dir=tmp_path, table=TEMP)
    assert report.status == "failed" and "ConsumptionSeriesError" in report.message and count(conn) == 0


def test_non_zero_consumption_series_inside_an_exception_range_loads_the_generation_only(conn: Connection, tmp_path: Path) -> None:
    raw = (FIXTURES / "real_DE_AT_LU_gen_actual_B16_2016-06-15.xml").read_bytes().replace(b"<quantity>0</quantity>", b"<quantity>12.5</quantity>")
    chunk = QuantityChunk("DE", "DE_AT_LU", utc(2016, 6, 15), utc(2016, 6, 16), "generation_actual", "B16", ALL, ((utc(2016, 1, 1), utc(2017, 1, 1)),))
    report = load_chunk(FakeClient(RawResponse(raw, 200, False)), begin_on(conn), chunk, raw_dir=tmp_path, table=TEMP)
    assert report.status == "ok" and "dropped 1 consumption series" in report.message
    assert count(conn) == report.rows > 0
    assert conn.execute(text(f"SELECT count(*) FROM {TEMP} WHERE series_key LIKE '%|out|%'")).scalar_one() == 0


def test_unsafe_table_name_is_refused(conn: Connection, tmp_path: Path) -> None:
    parsed = eq.parse_quantity_document((FIXTURES / "real_DK_1_load_actual_2020-09-15.xml").read_bytes())
    with pytest.raises(ValueError):
        eq.replace_chunk_rows(conn, parsed.rows, LOAD, "x.xml", table="raw.t; DROP TABLE raw.t")


def test_two_fetches_in_the_same_clock_tick_get_different_raw_files(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    class FrozenDatetime(eq.datetime):
        @classmethod
        def now(cls, tz=None):  # the clock never moves, like two calls inside one Windows clock tick
            return cls(2026, 11, 1, 12, 0, 0, 123456, tzinfo=tz)

    class NoConn:
        def begin(self):
            raise AssertionError("empty answers must not open a transaction")

    monkeypatch.setattr(eq, "datetime", FrozenDatetime)
    for _ in range(2):
        report = load_chunk(FakeClient(xml("real_IT_NORD_gen_actual_B18_2020-09-15.xml", 200, True)), NoConn().begin, LOAD, raw_dir=tmp_path, table=TEMP)
        assert report.status == "empty"
    names = sorted(p.name for p in tmp_path.rglob("*.xml"))
    assert names == ["2020-09-15__20261101T120000123456Z.xml", "2020-09-15__20261101T120000123457Z.xml"]


# ---------- command line ----------


class _Engine:
    begin = None  # never used: the chunks below stop before any write

    def dispose(self) -> None:
        pass


def _patch_main(monkeypatch: pytest.MonkeyPatch, client: FakeClient, raw_dir: Path) -> None:
    original = eq.load_chunk
    monkeypatch.setattr(eq, "EntsoeClient", lambda: client)
    monkeypatch.setattr(eq.db, "apply_sql_file", lambda *a, **k: None)
    monkeypatch.setattr(eq.db, "get_engine", lambda: _Engine())
    monkeypatch.setattr(eq, "load_chunk", lambda c, b, chunk: original(c, b, chunk, raw_dir=raw_dir))


ARGS = ["--zone", "DK_1", "--measure", "load_actual", "--start", "2020-09-01", "--end", "2020-09-02"]


def test_dry_run_plans_but_touches_neither_api_nor_database(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    def boom(*a: Any, **k: Any) -> None:
        raise AssertionError("dry run must not touch the API or the database")

    monkeypatch.setattr(eq, "EntsoeClient", boom)
    monkeypatch.setattr(eq.db, "apply_sql_file", boom)
    monkeypatch.setattr(eq.db, "get_engine", boom)
    with caplog.at_level("INFO"):
        assert eq.main([*ARGS, "--dry-run"]) == 0
    assert any("Planned 1 requests" in r.getMessage() for r in caplog.records)


def test_main_returns_1_when_a_chunk_fails(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _patch_main(monkeypatch, FakeClient(EntsoeError("ENTSO-E request failed (HTTP 500)")), tmp_path)
    assert eq.main(ARGS) == 1


def test_main_returns_0_when_nothing_fails_even_if_the_answer_is_empty(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _patch_main(monkeypatch, FakeClient(xml("real_IT_NORD_gen_actual_B18_2020-09-15.xml", 200, True)), tmp_path)
    assert eq.main(ARGS) == 0


def test_describe_plan_counts_per_zone_and_measure() -> None:
    chunks, _ = eq.plan_quantity_chunks(eq.load_zones(), ["DK_1"], ["load_actual", "generation_actual"], utc(2020, 1, 1), utc(2021, 1, 1))
    assert eq.describe_plan(chunks) == [
        "DK_1     generation_actual        requests=6",
        "DK_1     load_actual              requests=2",
    ]
