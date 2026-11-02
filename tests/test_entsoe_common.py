"""Tests for the code shared by the ENTSO-E loaders (entsoe_common). Numbers are made up."""

from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import text
from sqlalchemy.engine import Connection

from pipelines.common import db
from pipelines.ingestion import entsoe_common as ec


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


# ---------- split_periods ----------


def test_half_years_are_cut_at_january_and_july() -> None:
    pieces = ec.split_periods(utc(2020, 9, 1), utc(2021, 8, 15), 6)
    assert pieces == [
        (utc(2020, 9, 1), utc(2021, 1, 1)),
        (utc(2021, 1, 1), utc(2021, 7, 1)),
        (utc(2021, 7, 1), utc(2021, 8, 15)),
    ]


def test_pieces_are_contiguous_and_cover_the_range_for_every_size() -> None:
    start, end = utc(2018, 3, 7, 5), utc(2019, 11, 2, 9)
    for months in (1, 2, 3, 4, 6, 12):
        pieces = ec.split_periods(start, end, months)
        assert pieces[0][0] == start and pieces[-1][1] == end
        assert all(a[1] == b[0] for a, b in zip(pieces, pieces[1:]))


def test_split_months_is_one_month_pieces() -> None:
    assert ec.split_months(utc(2020, 12, 15), utc(2021, 2, 10)) == [
        (utc(2020, 12, 15), utc(2021, 1, 1)),
        (utc(2021, 1, 1), utc(2021, 2, 1)),
        (utc(2021, 2, 1), utc(2021, 2, 10)),
    ]


def test_a_size_that_does_not_divide_twelve_is_refused() -> None:
    with pytest.raises(ValueError):
        ec.split_periods(utc(2020, 1, 1), utc(2021, 1, 1), 5)


def test_empty_range_gives_no_pieces() -> None:
    assert ec.split_periods(utc(2020, 1, 1), utc(2020, 1, 1), 6) == []


# ---------- unique_raw_path ----------


def test_unique_raw_path_moves_the_time_on_when_the_name_is_taken(tmp_path: Path) -> None:
    def build(t: datetime) -> Path:
        return tmp_path / f"{t:%Y%m%dT%H%M%S%f}.xml"

    now = utc(2026, 11, 1, 12)
    (tmp_path / "20261101T120000000000.xml").write_bytes(b"x")
    path, used = ec.unique_raw_path(build, now)
    assert path.name == "20261101T120000000001.xml" and used.microsecond == 1


# ---------- replace_rows with a scope ----------

TEMP = "pg_temp.common_test"
CHUNK = ec.BaseChunk("DK_1", "DK_1", utc(2020, 9, 15), utc(2020, 9, 16))
COLUMNS = ["utc_timestamp", "zone_id", "area", "measure", "psr_type", "value", "source_file", "loaded_at"]


@pytest.fixture
def conn() -> Iterator[Connection]:
    try:
        engine = db.get_engine()
        c = engine.connect()
    except Exception as exc:
        pytest.skip(f"PostgreSQL not reachable as grid_pipeline ({type(exc).__name__}); DB tests skipped")
    trans = c.begin()
    c.exec_driver_sql(
        "CREATE TEMP TABLE common_test (utc_timestamp timestamptz, zone_id text, area text, measure text, "
        "psr_type text, value double precision, source_file text, loaded_at timestamptz)"
    )
    try:
        yield c
    finally:
        trans.rollback()
        c.close()
        engine.dispose()


def frame(measure: str, psr: str, value: float) -> pd.DataFrame:
    return pd.DataFrame(
        {"utc_timestamp": pd.to_datetime(["2020-09-15T00:00Z", "2020-09-15T01:00Z"], utc=True), "measure": measure, "psr_type": psr, "value": value}
    )


def values(conn: Connection) -> list[tuple[str, str, float]]:
    rows = conn.execute(text(f"SELECT measure, psr_type, value FROM {TEMP} ORDER BY measure, psr_type, utc_timestamp")).all()
    return [tuple(r) for r in rows]


def test_a_scoped_replace_leaves_other_series_of_the_same_area_alone(conn: Connection) -> None:
    ec.replace_rows(conn, frame("generation_actual", "B16", 1.0), CHUNK, "a.xml", TEMP, COLUMNS, {"measure": "generation_actual", "psr_type": "B16"})
    ec.replace_rows(conn, frame("generation_actual", "B19", 2.0), CHUNK, "b.xml", TEMP, COLUMNS, {"measure": "generation_actual", "psr_type": "B19"})
    ec.replace_rows(conn, frame("generation_actual", "B16", 9.0), CHUNK, "c.xml", TEMP, COLUMNS, {"measure": "generation_actual", "psr_type": "B16"})
    assert values(conn) == [("generation_actual", "B16", 9.0)] * 2 + [("generation_actual", "B19", 2.0)] * 2


def test_an_empty_frame_deletes_nothing(conn: Connection) -> None:
    ec.replace_rows(conn, frame("load_actual", "-", 5.0), CHUNK, "a.xml", TEMP, COLUMNS, {"measure": "load_actual"})
    empty = frame("load_actual", "-", 0.0).iloc[0:0]
    assert ec.replace_rows(conn, empty, CHUNK, "b.xml", TEMP, COLUMNS, {"measure": "load_actual"}) == 0
    assert len(values(conn)) == 2


def test_unsafe_table_or_scope_column_names_are_refused(conn: Connection) -> None:
    rows = frame("load_actual", "-", 5.0)
    with pytest.raises(ValueError):
        ec.replace_rows(conn, rows, CHUNK, "a.xml", "raw.t; DROP TABLE raw.t", COLUMNS)
    with pytest.raises(ValueError):
        ec.replace_rows(conn, rows, CHUNK, "a.xml", TEMP, COLUMNS, {"measure = 1 OR 1": "x"})
