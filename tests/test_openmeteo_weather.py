"""Tests for the Open-Meteo weather loader. No network: a fake client returns saved real responses.

Fixtures in tests/fixtures/openmeteo are real answers saved as received. Tests of a guard use a COPY of
a real answer edited inside the test (the edit is named in the test). The DB tests use TEMP tables inside
a transaction that is rolled back, so the real raw.weather_* tables are never touched.
"""

import json
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
from sqlalchemy import text
from sqlalchemy.engine import Connection

from pipelines.common import db
from pipelines.common.config import load_zones
from pipelines.ingestion import openmeteo_weather as ow
from pipelines.ingestion.openmeteo_client import OpenMeteoError, OpenMeteoLimitError
from pipelines.ingestion.openmeteo_weather import (
    WeatherChunk,
    WeatherDataError,
    classify_nulls,
    load_chunk,
    parse_weather_response,
    plan_weather_chunks,
    request_params,
)

FIXTURES = Path(__file__).parent / "fixtures" / "openmeteo"
EARLY = FIXTURES / "real_DK_1_2015-01-01_2d.json"
NULLS = FIXTURES / "real_DK_1_trailing_nulls_2026-10-30_2026-11-05.json"
HOURLY, POINTS = "pg_temp.weather_hourly_test", "pg_temp.weather_points_test"
CFG = load_zones()
DK = CFG.zone("DK_1")


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


EARLY_CHUNK = WeatherChunk("DK_1", utc(2015, 1, 1), utc(2015, 1, 3), DK.weather_points, "era5")
NULLS_CHUNK = WeatherChunk("DK_1", utc(2026, 10, 30), utc(2026, 11, 6), DK.weather_points, "era5")
NOW = utc(2026, 11, 6, 12)


def edited(path: Path, change: Callable[[list], None]) -> bytes:
    """A copy of a real answer with one edit applied (for guard tests)."""
    body = json.loads(path.read_bytes())
    change(body)
    return json.dumps(body).encode()


class FakeClient:
    def __init__(self, *items: Any) -> None:
        self.items, self.calls = list(items), []

    def fetch(self, params: dict) -> bytes:
        self.calls.append(params)
        item = self.items.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


# ---------- planning and request ----------


def test_plan_makes_one_chunk_per_zone_and_calendar_year_up_to_today_minus_six_days() -> None:
    chunks, skipped = plan_weather_chunks(CFG, now=NOW)
    assert skipped == ["GB_GBN"]
    assert len(chunks) == 48
    dk = [c for c in chunks if c.zone_id == "DK_1"]
    assert dk[0].start == utc(2015, 1, 1) and dk[0].end == utc(2016, 1, 1)
    assert dk[-1].start == utc(2026, 1, 1) and dk[-1].end == utc(2026, 11, 1)  # last published day = 2026-10-31


def test_plan_can_only_narrow_the_range() -> None:
    (chunk,), _ = plan_weather_chunks(CFG, ["DK_1"], utc(2015, 1, 1), utc(2015, 2, 1), NOW)
    assert (chunk.start, chunk.end) == (utc(2015, 1, 1), utc(2015, 2, 1))
    (late,), _ = plan_weather_chunks(CFG, ["DK_1"], utc(2026, 10, 1), utc(2027, 1, 1), NOW)
    assert late.end == utc(2026, 11, 1)  # an end after the default is cut back


def test_plan_refuses_a_range_that_is_not_whole_days() -> None:
    with pytest.raises(ValueError, match="whole UTC days"):
        plan_weather_chunks(CFG, ["DK_1"], utc(2015, 1, 1, 5), None, NOW)


def test_request_converts_the_half_open_end_to_the_inclusive_end_date_and_pins_the_model() -> None:
    p = request_params(EARLY_CHUNK)
    assert (p["start_date"], p["end_date"]) == ("2015-01-01", "2015-01-02")  # chunk end 01-03 is excluded
    assert p["models"] == "era5" and p["timezone"] == "GMT" and p["wind_speed_unit"] == "ms"
    assert p["latitude"] == "55.47,56.16,57.05" and p["longitude"] == "8.45,10.21,9.92"
    assert p["hourly"] == "temperature_2m,wind_speed_100m,shortwave_radiation,cloud_cover,precipitation"


def test_weighted_calls_follow_the_open_meteo_formula() -> None:
    year = WeatherChunk("DK_1", utc(2015, 1, 1), utc(2016, 1, 1), DK.weather_points, "era5")
    assert year.weighted_calls == pytest.approx(3 * 365 / 14 * 0.5)


# ---------- parse: real answers ----------


def test_parse_real_answer_gives_one_row_per_point_variable_and_hour() -> None:
    result = parse_weather_response(EARLY.read_bytes(), EARLY_CHUNK, NOW)
    assert len(result.rows) == 3 * 5 * 48
    assert result.rows["utc_timestamp"].min() == utc(2015, 1, 1) and result.rows["utc_timestamp"].max() == utc(2015, 1, 2, 23)
    assert result.rows["utc_timestamp"].dt.tz is not None
    assert (result.trailing_nulls, result.real_nulls) == (0, 0)
    assert sorted(result.rows["unit"].unique()) == sorted(["°C", "m/s", "W/m²", "%", "mm"])
    first = result.rows[(result.rows["point_id"] == "esbjerg") & (result.rows["variable"] == "temperature_2m")].iloc[0]
    assert first["value"] == json.loads(EARLY.read_bytes())[0]["hourly"]["temperature_2m"][0]


def test_parse_returns_the_grid_cell_of_each_point() -> None:
    cells = parse_weather_response(EARLY.read_bytes(), EARLY_CHUNK, NOW).cells
    assert [(c.point.point_id, c.latitude, c.longitude, c.elevation) for c in cells] == [
        ("esbjerg", 55.5, 8.5, 16.0),
        ("aarhus", 56.25, 10.25, 8.0),
        ("aalborg", 57.0, 10.0, 6.0),
    ]


def test_trailing_nulls_are_counted_as_not_yet_published_and_have_no_rows() -> None:
    result = parse_weather_response(NULLS.read_bytes(), NULLS_CHUNK, NOW)
    assert len(result.rows) == 3 * 5 * 48  # 2026-10-30 and 10-31 only
    assert result.rows["utc_timestamp"].max() == utc(2026, 10, 31, 23)
    assert (result.trailing_nulls, result.real_nulls) == (3 * 5 * 120, 0)


def test_the_same_nulls_long_after_publication_would_be_real_gaps() -> None:
    result = parse_weather_response(NULLS.read_bytes(), NULLS_CHUNK, utc(2026, 12, 15))
    assert (result.trailing_nulls, result.real_nulls) == (0, 3 * 5 * 120)


def test_a_null_in_the_middle_is_a_real_gap_even_when_recent() -> None:
    def hole(body: list) -> None:
        body[1]["hourly"]["wind_speed_100m"][10] = None

    result = parse_weather_response(edited(EARLY, hole), EARLY_CHUNK, utc(2015, 1, 3))  # "now" right after the window
    assert (result.trailing_nulls, result.real_nulls) == (0, 1)
    assert len(result.rows) == 3 * 5 * 48 - 1


def test_classify_nulls_run_must_reach_the_end() -> None:
    times = pd.date_range("2026-11-01", periods=6, freq="h", tz="UTC")
    assert classify_nulls([1, None, None, 4, None, None], times, utc(2026, 11, 2)) == (2, 2)
    assert classify_nulls([1, 2, 3, 4, 5, None], times, utc(2026, 11, 2)) == (1, 0)
    assert classify_nulls([1, None, 3, 4, 5, 6], times, utc(2026, 11, 2)) == (0, 1)


def test_a_single_location_answer_is_an_object_not_a_list() -> None:
    one = WeatherChunk("DK_1", utc(2015, 1, 1), utc(2015, 1, 3), DK.weather_points[:1], "era5")
    body = json.dumps(json.loads(EARLY.read_bytes())[0]).encode()
    assert len(parse_weather_response(body, one, NOW).rows) == 5 * 48


# ---------- parse: guards (copies of a real answer with one edit) ----------


def _set(path: tuple, value: Any) -> Callable[[list], None]:
    def apply(body: list) -> None:
        target = body[path[0]]
        for key in path[1:-1]:
            target = target[key]
        target[path[-1]] = value

    return apply


def _drop_hour(body: list) -> None:
    for column in body[0]["hourly"].values():
        del column[5]


def _duplicate_hour(body: list) -> None:
    body[0]["hourly"]["time"][6] = body[0]["hourly"]["time"][5]


GUARDS = [
    (_set((0, "hourly_units", "wind_speed_100m"), "km/h"), "wind_speed_100m unit"),
    (_set((0, "hourly_units", "shortwave_radiation"), "MJ/m2"), "shortwave_radiation unit"),
    (_set((0, "latitude"), 56.5), "more than 0.25 degrees"),
    (_set((2, "longitude"), 9.5), "more than 0.25 degrees"),
    (_set((0, "timezone"), "Europe/Berlin"), "expected GMT"),
    (_set((0, "utc_offset_seconds"), 3600), "expected GMT"),
    (_drop_hour, "hours differ from the window"),
    (_duplicate_hour, "hours differ from the window"),
    (_set((1, "hourly", "cloud_cover"), [1] * 47), "cloud_cover has 47 values"),
    (_set((0, "hourly", "precipitation", 3), "n/a"), "finite number"),
    (_set((0, "hourly", "precipitation", 3), True), "finite number"),
    (_set((0, "hourly", "precipitation", 3), float("inf")), "finite number"),
    (lambda body: body.pop(), "Expected 3 location results"),
    (lambda body: body[0]["hourly"].pop("cloud_cover"), "hourly holds"),
    (lambda body: body[0]["hourly"].update(extra=[0] * 48), "hourly holds"),
]


@pytest.mark.parametrize(("change", "match"), GUARDS, ids=[f"guard-{i}" for i in range(len(GUARDS))])
def test_guards_refuse_a_wrong_answer(change: Callable[[list], None], match: str) -> None:
    with pytest.raises(WeatherDataError, match=match):
        parse_weather_response(edited(EARLY, change), EARLY_CHUNK, NOW)


def test_error_object_and_invalid_json_are_refused() -> None:
    with pytest.raises(WeatherDataError, match="Latitude must be"):
        parse_weather_response(b'{"error": true, "reason": "Latitude must be in range"}', EARLY_CHUNK, NOW)
    with pytest.raises(WeatherDataError, match="Not valid JSON"):
        parse_weather_response(b"<html>", EARLY_CHUNK, NOW)


def test_a_grid_cell_exactly_at_the_limit_is_accepted() -> None:
    parse_weather_response(edited(EARLY, _set((0, "latitude"), 55.47 + 0.25)), EARLY_CHUNK, NOW)


# ---------- load_chunk (temp tables) ----------


@pytest.fixture
def conn() -> Iterator[Connection]:
    try:
        engine = db.get_engine()
        c = engine.connect()
    except Exception as exc:
        pytest.skip(f"PostgreSQL not reachable as grid_pipeline ({type(exc).__name__}); DB tests skipped")
    trans = c.begin()
    c.exec_driver_sql("CREATE TEMP TABLE weather_hourly_test (LIKE raw.weather_hourly INCLUDING ALL)")
    c.exec_driver_sql("CREATE TEMP TABLE weather_points_test (LIKE raw.weather_points INCLUDING ALL)")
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


def count(conn: Connection, where: str = "true", table: str = HOURLY) -> int:
    return conn.execute(text(f"SELECT count(*) FROM {table} WHERE {where}")).scalar_one()


def run(conn: Connection, client: FakeClient, chunk: WeatherChunk, tmp_path: Path, now: datetime = NOW):
    return load_chunk(client, begin_on(conn), chunk, raw_dir=tmp_path, hourly_table=HOURLY, points_table=POINTS, now=now)


def test_load_saves_raw_exactly_writes_rows_and_records_the_grid_cells(conn: Connection, tmp_path: Path) -> None:
    client = FakeClient(EARLY.read_bytes())
    report = run(conn, client, EARLY_CHUNK, tmp_path)
    assert client.calls == [request_params(EARLY_CHUNK)]
    assert (report.status, report.rows, report.trailing_nulls, report.real_nulls) == ("ok", 720, 0, 0)
    (saved,) = list(tmp_path.rglob("*.json"))
    assert saved.read_bytes() == EARLY.read_bytes() and saved.parent.name == "DK_1"
    row = conn.execute(text(f"SELECT zone_id, model, unit, source_file FROM {HOURLY} WHERE variable = 'wind_speed_100m' LIMIT 1")).one()
    assert tuple(row[:3]) == ("DK_1", "era5", "m/s") and row[3].endswith(".json")
    cells = conn.execute(text(f"SELECT point_id, requested_lat, grid_latitude, elevation FROM {POINTS} ORDER BY point_id")).all()
    assert [tuple(c) for c in cells] == [("aalborg", 57.05, 57.0, 6.0), ("aarhus", 56.16, 56.25, 8.0), ("esbjerg", 55.47, 55.5, 16.0)]


def test_rerun_does_not_duplicate_and_keeps_first_seen(conn: Connection, tmp_path: Path) -> None:
    for _ in range(2):
        run(conn, FakeClient(EARLY.read_bytes()), EARLY_CHUNK, tmp_path)
    assert count(conn) == 720 and count(conn, table=POINTS) == 3 and len(list(tmp_path.rglob("*.json"))) == 2
    # first_seen stays at the first run's fetch time; last_seen moves on (the two runs have different fetch times)
    assert conn.execute(text(f"SELECT count(*) FROM {POINTS} WHERE last_seen > first_seen")).scalar_one() == 3


def test_not_yet_published_hours_have_no_rows_and_are_reported(conn: Connection, tmp_path: Path) -> None:
    report = run(conn, FakeClient(NULLS.read_bytes()), NULLS_CHUNK, tmp_path)
    assert (report.rows, report.trailing_nulls, report.real_nulls) == (720, 1800, 0)
    assert count(conn, "utc_timestamp >= '2026-11-01T00:00Z'") == 0
    assert "not_yet_published=1800" in report.line()


def test_a_later_run_fills_the_hours_that_were_not_published(conn: Connection, tmp_path: Path) -> None:
    run(conn, FakeClient(NULLS.read_bytes()), NULLS_CHUNK, tmp_path)

    def publish(body: list) -> None:  # the same window, now with the 1 Nov hours present (edited copy)
        for point in body:
            for name, column in point["hourly"].items():
                if name != "time":
                    column[48:72] = [1.0] * 24

    run(conn, FakeClient(edited(NULLS, publish)), NULLS_CHUNK, tmp_path)
    assert count(conn, "utc_timestamp >= '2026-11-01T00:00Z'") == 3 * 5 * 24
    assert count(conn) == 3 * 5 * 72


def test_rerun_replaces_changed_values_and_leaves_other_zones_alone(conn: Connection, tmp_path: Path) -> None:
    run(conn, FakeClient(EARLY.read_bytes()), EARLY_CHUNK, tmp_path)
    conn.exec_driver_sql(
        f"INSERT INTO {HOURLY} VALUES ('2015-01-01T00:00Z', 'DE', 'husum', 'temperature_2m', 1.0, 'C', 'era5', 'old.json', now())"
    )
    run(conn, FakeClient(edited(EARLY, _set((0, "hourly", "temperature_2m", 0), 99.5))), EARLY_CHUNK, tmp_path)
    changed = conn.execute(
        text(f"SELECT value FROM {HOURLY} WHERE point_id = 'esbjerg' AND variable = 'temperature_2m' AND utc_timestamp = '2015-01-01T00:00Z'")
    ).scalar_one()
    assert changed == 99.5
    assert count(conn, "zone_id = 'DE'") == 1 and count(conn, "zone_id = 'DK_1'") == 720


def test_a_changed_grid_cell_fails_the_chunk_and_writes_nothing(conn: Connection, tmp_path: Path) -> None:
    run(conn, FakeClient(EARLY.read_bytes()), EARLY_CHUNK, tmp_path)
    moved = edited(EARLY, _set((0, "latitude"), 55.25))  # still inside 0.25 degrees of the request, but another cell
    report = run(conn, FakeClient(moved), EARLY_CHUNK, tmp_path)
    assert report.status == "failed" and "grid cell changed" in report.message and not report.abort
    assert count(conn) == 720
    assert conn.execute(text(f"SELECT grid_latitude FROM {POINTS} WHERE point_id = 'esbjerg'")).scalar_one() == 55.5


def test_guard_failure_keeps_the_raw_file_but_writes_nothing(conn: Connection, tmp_path: Path) -> None:
    report = run(conn, FakeClient(edited(EARLY, _set((0, "hourly_units", "wind_speed_100m"), "km/h"))), EARLY_CHUNK, tmp_path)
    assert report.status == "failed" and "unit" in report.message
    assert count(conn) == 0 and count(conn, table=POINTS) == 0 and len(list(tmp_path.rglob("*.json"))) == 1


def test_all_null_answer_is_empty_and_deletes_nothing(conn: Connection, tmp_path: Path) -> None:
    run(conn, FakeClient(EARLY.read_bytes()), EARLY_CHUNK, tmp_path)

    def nothing(body: list) -> None:
        for point in body:
            for name, column in point["hourly"].items():
                if name != "time":
                    column[:] = [None] * len(column)

    report = run(conn, FakeClient(edited(EARLY, nothing)), EARLY_CHUNK, tmp_path)
    assert (report.status, report.rows) == ("empty", 0) and count(conn) == 720


def test_api_failures_are_reported_and_only_the_budget_limit_aborts(conn: Connection, tmp_path: Path) -> None:
    failed = run(conn, FakeClient(OpenMeteoError("HTTP 400")), EARLY_CHUNK, tmp_path)
    assert failed.status == "failed" and not failed.abort
    limit = run(conn, FakeClient(OpenMeteoLimitError("budget used up")), EARLY_CHUNK, tmp_path)
    assert limit.status == "failed" and limit.abort
    assert count(conn) == 0


def test_main_dry_run_needs_no_network_or_database() -> None:
    assert ow.main(["--dry-run", "--zone", "DK_1", "--start", "2015-01-01", "--end", "2015-02-01"]) == 0
