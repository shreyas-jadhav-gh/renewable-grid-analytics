"""Tests for chunk planning, the replace-per-chunk write and the CLI helpers of entsoe_prices.

No live API: a fake client returns saved XML fixtures. The DB tests use a TEMP table inside a
transaction that is rolled back, so the real raw.entsoe_day_ahead_prices is never touched.
"""

from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Connection

from pipelines.common import db
from pipelines.common.config import load_zones
from pipelines.ingestion import entsoe_prices as ep
from pipelines.ingestion.entsoe_client import EntsoeError, RawResponse

FIXTURES = Path(__file__).parent / "fixtures" / "entsoe"
NOW = datetime(2026, 11, 1, 12, 0, tzinfo=UTC)


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


# ---------- chunk planning ----------


def test_plan_counts_and_skips_gb_by_flag() -> None:
    chunks, skipped = ep.plan_chunks(load_zones(), now=NOW)
    assert skipped == ["GB_GBN"]
    assert Counter(c.area for c in chunks) == {"DE_AT_LU": 45, "DE_LU": 99, "DK_1": 75, "IT_NORD": 75, "NO_2": 75}
    assert not any(c.zone_id == "GB_GBN" for c in chunks)


def test_only_de_lu_chunks_carry_a_sequence() -> None:
    chunks, _ = ep.plan_chunks(load_zones(), now=NOW)
    assert {c.area for c in chunks if c.sequence == 1} == {"DE_LU"}
    assert all(c.sequence is None for c in chunks if c.area != "DE_LU")


def test_german_chunks_cover_the_whole_period_and_split_at_the_zone_change() -> None:
    chunks, _ = ep.plan_chunks(load_zones(), ["DE"], now=NOW)
    assert chunks[0].start == utc(2015, 1, 1)  # DE has no OPSD price, so no api_from clipping
    split = utc(2018, 9, 30, 22)
    last_old = [c for c in chunks if c.area == "DE_AT_LU"][-1]
    first_new = [c for c in chunks if c.area == "DE_LU"][0]
    assert (last_old.start, last_old.end) == (utc(2018, 9, 1), split)
    assert (first_new.start, first_new.end) == (split, utc(2018, 10, 1))  # the 2-hour stub
    assert chunks[-1].end == utc(2026, 12, 1)  # open end: to the end of the current UTC month


def test_chunks_are_contiguous_and_never_cross_a_month() -> None:
    chunks, _ = ep.plan_chunks(load_zones(), now=NOW)
    for area in {c.area for c in chunks}:
        mine = [c for c in chunks if c.area == area]
        assert all(a.end == b.start for a, b in zip(mine, mine[1:]))
        assert all(c.start < c.end and (c.end - timedelta(microseconds=1)).month == c.start.month for c in mine)


def test_zones_with_opsd_prices_start_at_api_from() -> None:
    chunks, _ = ep.plan_chunks(load_zones(), ["DK_1", "IT_NORD", "NO_2"], now=NOW)
    assert {c.start for c in chunks if c.start.year == 2020 and c.start.month == 9} == {utc(2020, 9, 1)}
    assert min(c.start for c in chunks) == utc(2020, 9, 1)


def test_start_and_end_only_clip() -> None:
    chunks, _ = ep.plan_chunks(load_zones(), ["DK_1"], start=utc(2020, 9, 10), end=utc(2020, 10, 5), now=NOW)
    assert [(c.start, c.end) for c in chunks] == [(utc(2020, 9, 10), utc(2020, 10, 1)), (utc(2020, 10, 1), utc(2020, 10, 5))]
    clipped_before_api_from = ep.plan_chunks(load_zones(), ["DK_1"], start=utc(2019, 1, 1), end=utc(2020, 8, 1), now=NOW)[0]
    assert clipped_before_api_from == []  # nothing: DK_1 is OPSD territory before 2020-09-01


def test_explicitly_named_api_false_zone_is_still_skipped() -> None:
    chunks, skipped = ep.plan_chunks(load_zones(), ["GB_GBN"], now=NOW)
    assert chunks == [] and skipped == ["GB_GBN"]


def test_december_rolls_into_next_year() -> None:
    assert ep.split_months(utc(2019, 12, 15), utc(2020, 1, 10)) == [(utc(2019, 12, 15), utc(2020, 1, 1)), (utc(2020, 1, 1), utc(2020, 1, 10))]


def test_parse_bound_accepts_dates_and_strict_iso_only() -> None:
    assert ep.parse_bound("2020-09-01") == utc(2020, 9, 1)
    assert ep.parse_bound("2018-09-30T22:00:00Z") == utc(2018, 9, 30, 22)
    with pytest.raises(ValueError):
        ep.parse_bound("2018-09-30T22:00:00")


def test_price_params_have_eic_code_and_no_sequence_by_default() -> None:
    params = ep.price_params("DE_LU")
    assert params["in_Domain"] == params["out_Domain"] == "10Y1001A1001A82H"
    assert params["documentType"] == "A44"
    assert not any("classificationSequence" in k for k in params)
    assert ep.price_params("DE_LU", sequence=2)["classificationSequence_AttributeInstanceComponent.position"] == 2


def test_raw_path_keeps_each_fetch_apart(tmp_path: Path) -> None:
    chunk = ep.Chunk("DK_1", "DK_1", utc(2020, 9, 1), utc(2020, 10, 1))
    one = ep.raw_path(chunk, utc(2026, 11, 1, 12, 0, 5), tmp_path)
    two = ep.raw_path(chunk, utc(2026, 11, 1, 12, 5, 0), tmp_path)
    assert one != two
    assert one.relative_to(tmp_path).as_posix() == "DK_1/2020-09__20261101T120005000000Z.xml"


# ---------- load_chunk with a fake client and a temp table ----------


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


TEMP = "pg_temp.entsoe_test"
CHUNK = ep.Chunk("DK_1", "DK_1", utc(2020, 9, 15), utc(2020, 9, 16))
CHUNK_SEQ1 = ep.Chunk("DK_1", "DK_1", utc(2020, 9, 15), utc(2020, 9, 16), sequence=1)


@pytest.fixture
def conn() -> Iterator[Connection]:
    try:
        engine = db.get_engine()
        c = engine.connect()
    except Exception as exc:
        pytest.skip(f"PostgreSQL not reachable as grid_pipeline ({type(exc).__name__}); DB tests skipped")
    trans = c.begin()
    c.exec_driver_sql("CREATE TEMP TABLE entsoe_test (LIKE raw.entsoe_day_ahead_prices INCLUDING ALL)")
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


def count(conn: Connection) -> int:
    return conn.execute(text(f"SELECT count(*) FROM {TEMP}")).scalar_one()


def test_load_chunk_saves_raw_pads_the_request_and_cuts_rows_to_the_chunk(conn: Connection, tmp_path: Path) -> None:
    client = FakeClient(xml("a01_hourly_24.xml"))
    report = ep.load_chunk(client, begin_on(conn), CHUNK, raw_dir=tmp_path, table=TEMP)
    _, start, end = client.calls[0]
    assert (start, end) == (CHUNK.start - timedelta(days=1), CHUNK.end + timedelta(days=1))
    # fixture covers 2020-09-14T22:00Z..2020-09-15T22:00Z; the chunk is 09-15 00:00..09-16 00:00 -> 22 hours
    assert (report.status, report.rows, report.resolutions, report.currencies) == ("ok", 22, "60", "EUR")
    assert report.first == utc(2020, 9, 15, 0) and report.last == utc(2020, 9, 15, 21)
    saved = list(tmp_path.rglob("*.xml"))
    assert len(saved) == 1 and saved[0].read_bytes() == (FIXTURES / "a01_hourly_24.xml").read_bytes()
    row = conn.execute(text(f"SELECT zone_id, area, source_file, loaded_at FROM {TEMP} LIMIT 1")).one()
    assert row.zone_id == "DK_1" and row.area == "DK_1" and row.source_file.endswith(".xml")
    assert count(conn) == 22


def test_rerun_does_not_duplicate_and_replaces_changed_values(conn: Connection, tmp_path: Path) -> None:
    for _ in range(2):
        ep.load_chunk(FakeClient(xml("a01_hourly_24.xml")), begin_on(conn), CHUNK, raw_dir=tmp_path, table=TEMP)
        assert count(conn) == 22
    ep.load_chunk(FakeClient(xml("single_sequence_1.xml")), begin_on(conn), CHUNK_SEQ1, raw_dir=tmp_path, table=TEMP)
    assert count(conn) == 22  # the old (unsequenced) series is replaced, not added to
    keys = {r[0] for r in conn.execute(text(f"SELECT DISTINCT series_key FROM {TEMP}"))}
    assert keys == {"A62|A01|1|EUR|MWH|A01"}
    assert conn.execute(text(f"SELECT min(value) FROM {TEMP}")).scalar_one() == 703.0  # made-up value 700 + position 3 (00:00 UTC is the chunk's first hour)


def test_only_the_chunk_is_replaced_not_its_neighbours(conn: Connection, tmp_path: Path) -> None:
    ep.load_chunk(FakeClient(xml("a01_hourly_24.xml")), begin_on(conn), CHUNK, raw_dir=tmp_path, table=TEMP)
    other = ep.Chunk("DK_1", "DK_1", utc(2020, 9, 14), utc(2020, 9, 15))  # the day before
    ep.load_chunk(FakeClient(xml("a01_hourly_24.xml")), begin_on(conn), other, raw_dir=tmp_path, table=TEMP)
    assert count(conn) == 22 + 2  # 22:00 and 23:00 UTC on 09-14 are the only fixture hours inside `other`
    ep.load_chunk(FakeClient(xml("a01_hourly_24.xml")), begin_on(conn), CHUNK, raw_dir=tmp_path, table=TEMP)
    assert count(conn) == 24


def test_empty_answer_keeps_existing_rows_and_warns(conn: Connection, tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    ep.load_chunk(FakeClient(xml("a01_hourly_24.xml")), begin_on(conn), CHUNK, raw_dir=tmp_path, table=TEMP)
    with caplog.at_level("WARNING"):
        report = ep.load_chunk(
            FakeClient(xml("no_matching_data.xml", status=200, empty=True)), begin_on(conn), CHUNK, raw_dir=tmp_path, table=TEMP
        )
    assert report.status == "empty" and count(conn) == 22
    assert any("existing rows are kept" in r.getMessage() for r in caplog.records)
    assert len(list(tmp_path.rglob("*.xml"))) == 2  # the empty answer is saved raw too


def test_failures_are_reported_and_write_nothing(conn: Connection, tmp_path: Path) -> None:
    ep.load_chunk(FakeClient(xml("a01_hourly_24.xml")), begin_on(conn), CHUNK, raw_dir=tmp_path, table=TEMP)
    api_down = ep.load_chunk(FakeClient(EntsoeError("ENTSO-E request failed (HTTP 500)")), begin_on(conn), CHUNK, raw_dir=tmp_path, table=TEMP)
    duplicate = ep.load_chunk(FakeClient(xml("duplicate_series.xml")), begin_on(conn), CHUNK, raw_dir=tmp_path, table=TEMP)
    unknown = ep.load_chunk(FakeClient(xml("unknown_resolution.xml")), begin_on(conn), CHUNK, raw_dir=tmp_path, table=TEMP)
    assert [r.status for r in (api_down, duplicate, unknown)] == ["failed"] * 3
    assert "HTTP 500" in api_down.message and "DuplicateSeriesError" in duplicate.message and "PT7M" in unknown.message
    assert count(conn) == 22  # untouched


def test_replace_chunk_rows_with_empty_frame_deletes_nothing(conn: Connection, tmp_path: Path) -> None:
    ep.load_chunk(FakeClient(xml("a01_hourly_24.xml")), begin_on(conn), CHUNK, raw_dir=tmp_path, table=TEMP)
    empty = ep.parse_price_document((FIXTURES / "no_matching_data.xml").read_bytes()).rows
    assert ep.replace_chunk_rows(conn, empty, CHUNK, "x.xml", table=TEMP) == 0
    assert count(conn) == 22


def test_unsafe_table_name_is_refused(conn: Connection) -> None:
    rows = ep.parse_price_document((FIXTURES / "a01_hourly_24.xml").read_bytes()).rows
    with pytest.raises(ValueError, match="unsafe table name"):
        ep.replace_chunk_rows(conn, rows, CHUNK, "x.xml", table="raw.t; DROP TABLE raw.t")


# ---------- reports ----------


def test_summary_counts_per_area() -> None:
    a = ep.Chunk("DK_1", "DK_1", utc(2020, 9, 1), utc(2020, 10, 1))
    b = ep.Chunk("DK_1", "DK_1", utc(2020, 10, 1), utc(2020, 11, 1))
    reports = [ep.ChunkReport(a, "ok", rows=720), ep.ChunkReport(b, "failed", message="x")]
    assert ep.summarize(reports) == ["DK_1     chunks=2 ok=1 empty=0 failed=1 rows=720"]
    assert "failed" in reports[1].line() and "rows=720" in reports[0].line()


# ---------- auction sequences ----------


def test_sequence_filter_is_sent_only_for_areas_that_have_one(tmp_path: Path) -> None:
    # The client records the request and then fails, so no database is needed: only the parameters matter.
    client = FakeClient(EntsoeError("stop"), EntsoeError("stop"))
    ep.load_chunk(client, FakeConn().begin, CHUNK_SEQ1, raw_dir=tmp_path, table=TEMP)
    ep.load_chunk(client, FakeConn().begin, CHUNK, raw_dir=tmp_path, table=TEMP)
    key = "classificationSequence_AttributeInstanceComponent.position"
    assert client.calls[0][0][key] == 1
    assert key not in client.calls[1][0]


class FakeConn:
    """A begin() that must never be used: the failing chunks below have to stop before any write."""

    @contextmanager
    def begin(self) -> Iterator[Any]:
        raise AssertionError("no database write expected")
        yield


def test_two_sequences_without_a_configured_sequence_fail_the_chunk(tmp_path: Path) -> None:
    report = ep.load_chunk(FakeClient(xml("two_series_same_interval.xml")), FakeConn().begin, CHUNK, raw_dir=tmp_path, table=TEMP)
    assert report.status == "failed" and report.rows == 0
    assert "UnexpectedSequenceError" in report.message and "['1', '2']" in report.message
    assert "zones.yaml" in report.message and "nothing loaded" in report.message


def test_other_sequence_in_the_answer_fails_even_when_one_was_requested(tmp_path: Path) -> None:
    report = ep.load_chunk(FakeClient(xml("two_series_same_interval.xml")), FakeConn().begin, CHUNK_SEQ1, raw_dir=tmp_path, table=TEMP)
    assert report.status == "failed"
    assert "sequence 1 was requested" in report.message and "['2']" in report.message


def test_a_single_matching_sequence_is_accepted(conn: Connection, tmp_path: Path) -> None:
    report = ep.load_chunk(FakeClient(xml("single_sequence_1.xml")), begin_on(conn), CHUNK_SEQ1, raw_dir=tmp_path, table=TEMP)
    assert report.status == "ok" and report.rows == 22


# ---------- ignorable sequences ----------

CHUNK_IGN = ep.Chunk("DK_1", "DK_1", utc(2020, 9, 15), utc(2020, 9, 16), ignore_sequences=(2,))


def rows_of(name: str):
    return ep.parse_price_document((FIXTURES / name).read_bytes()).rows


def test_only_dk_1_chunks_carry_ignore_sequences() -> None:
    chunks, _ = ep.plan_chunks(load_zones(), now=NOW)
    assert {c.area for c in chunks if c.ignore_sequences} == {"DK_1"}
    assert all(c.ignore_sequences == (2,) for c in chunks if c.area == "DK_1")


def test_values_that_repeat_the_kept_series_are_dropped() -> None:
    kept, dropped, max_diff = ep.drop_ignored_sequences(CHUNK_IGN, rows_of("ignored_sequence_ok.xml"))
    assert (dropped, len(kept)) == (24, 24)
    assert kept["series_key"].unique().tolist() == ["A62|A01|-|EUR|MWH|A01"]
    assert max_diff == pytest.approx(0.004)


def test_a_value_further_than_the_tolerance_fails() -> None:
    with pytest.raises(ep.IgnoredSequenceMismatchError, match=r"more than 0\.005 \(max 0\.0060 at 2020-09-15T04:00Z\)"):
        ep.drop_ignored_sequences(CHUNK_IGN, rows_of("ignored_sequence_too_different.xml"))


def test_a_dropped_timestamp_missing_from_the_kept_series_fails() -> None:
    with pytest.raises(ep.IgnoredSequenceMismatchError, match=r"1 values .* no kept value .*\(first: 2020-09-15T21:00Z\)"):
        ep.drop_ignored_sequences(CHUNK_IGN, rows_of("ignored_sequence_extra_timestamp.xml"))


def test_without_ignore_sequences_nothing_is_dropped() -> None:
    rows = rows_of("ignored_sequence_ok.xml")
    kept, dropped, _ = ep.drop_ignored_sequences(CHUNK, rows)
    assert dropped == 0 and len(kept) == len(rows) == 48


def test_a_third_sequence_still_fails_even_when_two_is_ignorable() -> None:
    parsed = ep.ParseResult(rows=rows_of("a01_hourly_24.xml"), sequences={"-", "2", "3"})
    with pytest.raises(ep.UnexpectedSequenceError, match=r"\['-', '3'\]"):
        ep.check_sequences(CHUNK_IGN, parsed)


def test_load_chunk_drops_the_ignored_series_and_reports_it(conn: Connection, tmp_path: Path) -> None:
    report = ep.load_chunk(FakeClient(xml("ignored_sequence_ok.xml")), begin_on(conn), CHUNK_IGN, raw_dir=tmp_path, table=TEMP)
    assert (report.status, report.rows, report.n_series) == ("ok", 22, 1)
    assert "dropped 24" in report.message
    assert {r[0] for r in conn.execute(text(f"SELECT DISTINCT series_key FROM {TEMP}"))} == {"A62|A01|-|EUR|MWH|A01"}
    saved = next(tmp_path.rglob("*.xml")).read_bytes()
    assert saved == (FIXTURES / "ignored_sequence_ok.xml").read_bytes()  # raw file still holds both series


@pytest.mark.parametrize(
    ("fixture", "expected"),
    [("ignored_sequence_too_different.xml", "more than 0.005"), ("ignored_sequence_extra_timestamp.xml", "no kept value")],
)
def test_load_chunk_fails_without_writing_when_the_proof_fails(tmp_path: Path, fixture: str, expected: str) -> None:
    report = ep.load_chunk(FakeClient(xml(fixture)), FakeConn().begin, CHUNK_IGN, raw_dir=tmp_path, table=TEMP)
    assert report.status == "failed" and "IgnoredSequenceMismatchError" in report.message and expected in report.message


def test_the_same_document_fails_when_the_area_does_not_allow_ignoring(tmp_path: Path) -> None:
    report = ep.load_chunk(FakeClient(xml("ignored_sequence_ok.xml")), FakeConn().begin, CHUNK, raw_dir=tmp_path, table=TEMP)
    assert report.status == "failed" and "UnexpectedSequenceError" in report.message


# ---------- CLI exit code ----------


class _Engine:
    begin = None  # never used: the chunks below stop before any write

    def dispose(self) -> None:
        pass


def _patch_main(monkeypatch: pytest.MonkeyPatch, client: FakeClient, raw_dir: Path) -> None:
    original = ep.load_chunk
    monkeypatch.setattr(ep, "EntsoeClient", lambda: client)
    monkeypatch.setattr(ep.db, "apply_sql_file", lambda *a, **k: None)
    monkeypatch.setattr(ep.db, "get_engine", lambda: _Engine())
    monkeypatch.setattr(ep, "load_chunk", lambda c, b, chunk: original(c, b, chunk, raw_dir=raw_dir))


ARGS = ["--zone", "DK_1", "--start", "2020-09-01", "--end", "2020-09-02"]


def test_main_returns_1_when_a_chunk_fails(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _patch_main(monkeypatch, FakeClient(EntsoeError("ENTSO-E request failed (HTTP 500)")), tmp_path)
    assert ep.main(ARGS) == 1


def test_main_returns_0_when_nothing_fails_even_if_the_answer_is_empty(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _patch_main(monkeypatch, FakeClient(xml("no_matching_data.xml", status=200, empty=True)), tmp_path)
    assert ep.main(ARGS) == 0


def test_two_fetches_in_the_same_clock_tick_get_different_raw_files(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    class FrozenDatetime(ep.datetime):
        @classmethod
        def now(cls, tz=None):  # the clock never moves, like two calls inside one Windows clock tick
            return cls(2026, 11, 1, 12, 0, 0, 123456, tzinfo=tz)

    monkeypatch.setattr(ep, "datetime", FrozenDatetime)
    for _ in range(2):
        report = ep.load_chunk(FakeClient(xml("no_matching_data.xml", 200, True)), FakeConn().begin, CHUNK, raw_dir=tmp_path, table=TEMP)
        assert report.status == "empty"  # saved fine, and nothing to write
    names = sorted(p.name for p in tmp_path.rglob("*.xml"))
    assert names == ["2020-09__20261101T120000123456Z.xml", "2020-09__20261101T120000123457Z.xml"]
