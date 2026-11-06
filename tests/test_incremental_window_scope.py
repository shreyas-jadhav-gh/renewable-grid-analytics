"""Proof that a short (incremental) window never touches rows outside it, and the no-shrink guard.

For each loader (prices, quantities, weather): rows are pre-loaded in the same month / half-year / year as
the window, in the neighbouring period, in a far period, and for other series; then a chunk covering a
short window is loaded from a REAL saved answer. Every row outside the window must be byte-for-byte the
same afterwards (all columns, including source_file and loaded_at), and a second identical run must leave
every count unchanged. No live API; DB tests use TEMP tables inside a rolled-back transaction.
"""

import json
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Connection

from pipelines.common import db
from pipelines.common.config import load_zones
from pipelines.ingestion import entsoe_prices as ep
from pipelines.ingestion import entsoe_quantities as eq
from pipelines.ingestion import openmeteo_weather as ow
from pipelines.ingestion.entsoe_client import RawResponse

ENTSOE = Path(__file__).parent / "fixtures" / "entsoe"
METEO = Path(__file__).parent / "fixtures" / "openmeteo" / "real_DK_1_2015-01-01_2d.json"
PRICES, QUANT, HOURLY, POINTS = "pg_temp.prices_t", "pg_temp.quant_t", "pg_temp.hourly_t", "pg_temp.points_t"
OLD = "'old.file'"


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


class EntsoeFake:
    def __init__(self, name: str) -> None:
        self.content = (ENTSOE / name).read_bytes()

    def fetch(self, params: dict, start: datetime, end: datetime) -> RawResponse:
        return RawResponse(self.content, 200, False)


class MeteoFake:
    def __init__(self, content: bytes) -> None:
        self.content = content

    def fetch(self, params: dict) -> bytes:
        return self.content


@pytest.fixture
def conn() -> Iterator[Connection]:
    try:
        engine = db.get_engine()
        c = engine.connect()
    except Exception as exc:
        pytest.skip(f"PostgreSQL not reachable as grid_pipeline ({type(exc).__name__}); DB tests skipped")
    trans = c.begin()
    for temp, real in (("prices_t", "raw.entsoe_day_ahead_prices"), ("quant_t", "raw.entsoe_quantities"),
                       ("hourly_t", "raw.weather_hourly"), ("points_t", "raw.weather_points")):
        c.exec_driver_sql(f"CREATE TEMP TABLE {temp} (LIKE {real} INCLUDING ALL)")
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


def snapshot(conn: Connection, table: str, where: str = "true") -> list[tuple]:
    """Every column of every matching row, sorted: equal snapshots mean the rows are exactly unchanged."""
    return sorted(tuple(r) for r in conn.execute(text(f"SELECT * FROM {table} WHERE {where} ORDER BY 1, 2, 3, 4, 5, 6, 7")))


def count(conn: Connection, table: str, where: str = "true") -> int:
    return conn.execute(text(f"SELECT count(*) FROM {table} WHERE {where}")).scalar_one()


# ---------- prices ----------

P_WINDOW = ep.Chunk("DK_1", "DK_1", utc(2020, 9, 15), utc(2020, 9, 16))
P_OUTSIDE = "NOT (zone_id = 'DK_1' AND area = 'DK_1' AND utc_timestamp >= '2020-09-15T00:00Z' AND utc_timestamp < '2020-09-16T00:00Z')"


def seed_prices(conn: Connection) -> None:
    for ts, zone, area in [
        ("2020-08-31T12:00Z", "DK_1", "DK_1"), ("2020-09-02T10:00Z", "DK_1", "DK_1"), ("2020-09-14T23:00Z", "DK_1", "DK_1"),
        ("2020-09-16T00:00Z", "DK_1", "DK_1"), ("2020-09-20T10:00Z", "DK_1", "DK_1"), ("2021-03-01T00:00Z", "DK_1", "DK_1"),
        ("2020-09-15T10:00Z", "NO_2", "NO_2"),  # same time, another zone
    ]:
        conn.exec_driver_sql(f"INSERT INTO {PRICES} VALUES (%s, %s, %s, 60, 'k', 33.3, 'EUR', {OLD}, '2020-10-01T00:00Z')", (ts, zone, area))


def run_prices(conn: Connection, tmp_path: Path) -> ep.ChunkReport:
    return ep.load_chunk(EntsoeFake("a01_hourly_24.xml"), begin_on(conn), P_WINDOW, raw_dir=tmp_path, table=PRICES,
                         before_replace=lambda c, r, ch: ep.shrink_guard(c, r, ch, PRICES))


def test_prices_incremental_window_leaves_everything_outside_unchanged(conn: Connection, tmp_path: Path) -> None:
    seed_prices(conn)
    before_outside, before_total = snapshot(conn, PRICES), count(conn, PRICES)
    first = run_prices(conn, tmp_path)
    assert (first.status, first.rows, first.revised_values) == ("ok", 22, 0)
    assert snapshot(conn, PRICES, P_OUTSIDE) == before_outside  # all 7 seeded rows are exactly as they were
    assert count(conn, PRICES) == before_total + 22
    after_first = snapshot(conn, PRICES, P_OUTSIDE), count(conn, PRICES), count(conn, PRICES, "NOT (" + P_OUTSIDE + ")")
    second = run_prices(conn, tmp_path)  # identical run
    assert (second.status, second.rows, second.revised_values) == ("ok", 22, 0)
    assert (snapshot(conn, PRICES, P_OUTSIDE), count(conn, PRICES), count(conn, PRICES, "NOT (" + P_OUTSIDE + ")")) == after_first


def test_prices_guard_refuses_a_shrinking_answer_and_counts_revisions(conn: Connection, tmp_path: Path) -> None:
    run_prices(conn, tmp_path)
    key = conn.execute(text(f"SELECT series_key FROM {PRICES} LIMIT 1")).scalar_one()
    conn.exec_driver_sql(f"INSERT INTO {PRICES} VALUES ('2020-09-15T22:00Z', 'DK_1', 'DK_1', 60, %s, 5.0, 'EUR', {OLD}, now())", (key,))
    kept = snapshot(conn, PRICES)
    refused = run_prices(conn, tmp_path)  # the answer has no 22:00 value, but one is stored inside the window
    assert refused.status == "failed" and "lacks 1 of 23" in refused.message and "2020-09-15T22:00Z" in refused.message
    assert snapshot(conn, PRICES) == kept  # nothing was written
    conn.exec_driver_sql(f"DELETE FROM {PRICES} WHERE value = 5.0")
    conn.exec_driver_sql(f"UPDATE {PRICES} SET value = value + 1 WHERE utc_timestamp IN ('2020-09-15T03:00Z', '2020-09-15T04:00Z')")
    revised = run_prices(conn, tmp_path)
    assert (revised.status, revised.revised_values) == ("ok", 2) and "revised_values=2" in revised.line()
    assert run_prices(conn, tmp_path).revised_values == 0


# ---------- quantities ----------

Q_WINDOW = eq.QuantityChunk("DK_1", "DK_1", utc(2020, 9, 15), utc(2020, 9, 16), "load_actual")
Q_OUTSIDE = "NOT (measure = 'load_actual' AND area = 'DK_1' AND zone_id = 'DK_1' AND utc_timestamp >= '2020-09-15T00:00Z' AND utc_timestamp < '2020-09-16T00:00Z')"


def seed_quantities(conn: Connection) -> None:
    for ts, measure, psr in [
        ("2020-07-01T00:00Z", "load_actual", "-"), ("2020-09-14T23:00Z", "load_actual", "-"), ("2020-09-16T00:00Z", "load_actual", "-"),
        ("2020-12-31T23:00Z", "load_actual", "-"),  # same half-year as the window
        ("2021-01-05T00:00Z", "load_actual", "-"),  # the next half-year
        ("2020-09-15T10:00Z", "load_forecast_da", "-"),  # same time, other measure
        ("2020-09-15T10:00Z", "generation_actual", "B16"),  # same time, other measure and type
    ]:
        conn.exec_driver_sql(f"INSERT INTO {QUANT} VALUES (%s, 'DK_1', 'DK_1', %s, %s, 60, 'k', 7.0, 'MAW', {OLD}, '2020-10-01T00:00Z')", (ts, measure, psr))


def run_quantities(conn: Connection, tmp_path: Path) -> eq.ChunkReport:
    return eq.load_chunk(EntsoeFake("real_DK_1_load_actual_2020-09-15.xml"), begin_on(conn), Q_WINDOW, raw_dir=tmp_path, table=QUANT,
                         before_replace=lambda c, r, ch: eq.shrink_guard(c, r, ch, QUANT))


def test_quantities_incremental_window_leaves_everything_outside_unchanged(conn: Connection, tmp_path: Path) -> None:
    seed_quantities(conn)
    before_outside, before_total = snapshot(conn, QUANT), count(conn, QUANT)
    first = run_quantities(conn, tmp_path)
    assert (first.status, first.rows, first.revised_values) == ("ok", 22, 0)
    assert snapshot(conn, QUANT, Q_OUTSIDE) == before_outside
    assert count(conn, QUANT) == before_total + 22
    after_first = snapshot(conn, QUANT, Q_OUTSIDE), count(conn, QUANT), count(conn, QUANT, "NOT (" + Q_OUTSIDE + ")")
    second = run_quantities(conn, tmp_path)
    assert (second.status, second.rows, second.revised_values) == ("ok", 22, 0)
    assert (snapshot(conn, QUANT, Q_OUTSIDE), count(conn, QUANT), count(conn, QUANT, "NOT (" + Q_OUTSIDE + ")")) == after_first


def test_quantities_guard_scope_is_the_chunks_own_series_only(conn: Connection, tmp_path: Path) -> None:
    run_quantities(conn, tmp_path)
    key = conn.execute(text(f"SELECT series_key FROM {QUANT} LIMIT 1")).scalar_one()
    conn.exec_driver_sql(f"INSERT INTO {QUANT} VALUES ('2020-09-15T22:00Z', 'DK_1', 'DK_1', 'load_actual', '-', 60, %s, 5.0, 'MAW', {OLD}, now())", (key,))
    conn.exec_driver_sql(f"INSERT INTO {QUANT} VALUES ('2020-09-15T22:00Z', 'DK_1', 'DK_1', 'load_forecast_da', '-', 60, 'other', 5.0, 'MAW', {OLD}, now())")
    kept = snapshot(conn, QUANT)
    refused = run_quantities(conn, tmp_path)
    assert refused.status == "failed" and "lacks 1 of 23" in refused.message  # the forecast row is another series: not counted
    assert snapshot(conn, QUANT) == kept
    conn.exec_driver_sql(f"DELETE FROM {QUANT} WHERE value = 5.0 AND measure = 'load_actual'")
    conn.exec_driver_sql(f"UPDATE {QUANT} SET value = value + 1 WHERE measure = 'load_actual' AND utc_timestamp = '2020-09-15T03:00Z'")
    assert run_quantities(conn, tmp_path).revised_values == 1


# ---------- weather ----------

W_POINTS = load_zones().zone("DK_1").weather_points
W_WINDOW = ow.WeatherChunk("DK_1", utc(2015, 1, 1), utc(2015, 1, 3), W_POINTS, "era5")
W_OUTSIDE = "NOT (zone_id = 'DK_1' AND utc_timestamp >= '2015-01-01T00:00Z' AND utc_timestamp < '2015-01-03T00:00Z')"


def seed_weather(conn: Connection) -> None:
    for ts, zone, point, variable in [
        ("2014-12-31T23:00Z", "DK_1", "esbjerg", "temperature_2m"), ("2015-01-03T00:00Z", "DK_1", "esbjerg", "temperature_2m"),
        ("2015-06-01T12:00Z", "DK_1", "aarhus", "wind_speed_100m"), ("2016-02-01T12:00Z", "DK_1", "aalborg", "cloud_cover"),
        ("2015-01-01T12:00Z", "DE", "husum", "temperature_2m"),  # same time, another zone
    ]:
        conn.exec_driver_sql(f"INSERT INTO {HOURLY} VALUES (%s, %s, %s, %s, 1.5, 'u', 'era5', {OLD}, '2020-10-01T00:00Z')", (ts, zone, point, variable))


def run_weather(conn: Connection, tmp_path: Path, content: bytes | None = None) -> ow.ChunkReport:
    return ow.load_chunk(MeteoFake(content or METEO.read_bytes()), begin_on(conn), W_WINDOW, raw_dir=tmp_path, hourly_table=HOURLY, points_table=POINTS,
                         now=utc(2026, 11, 6), before_replace=lambda c, r, ch: ow.shrink_guard(c, r, ch, HOURLY))


def test_weather_incremental_window_leaves_everything_outside_unchanged(conn: Connection, tmp_path: Path) -> None:
    seed_weather(conn)
    before_outside, before_total = snapshot(conn, HOURLY), count(conn, HOURLY)
    first = run_weather(conn, tmp_path)
    assert (first.status, first.rows, first.revised_values) == ("ok", 720, 0)
    assert snapshot(conn, HOURLY, W_OUTSIDE) == before_outside
    assert count(conn, HOURLY) == before_total + 720
    after_first = snapshot(conn, HOURLY, W_OUTSIDE), count(conn, HOURLY), count(conn, POINTS)
    second = run_weather(conn, tmp_path)
    assert (second.status, second.rows, second.revised_values) == ("ok", 720, 0)
    assert (snapshot(conn, HOURLY, W_OUTSIDE), count(conn, HOURLY), count(conn, POINTS)) == after_first


def test_weather_guard_refuses_a_missing_hour_and_counts_revisions(conn: Connection, tmp_path: Path) -> None:
    run_weather(conn, tmp_path)
    body = json.loads(METEO.read_bytes())
    body[1]["hourly"]["wind_speed_100m"][10] = None  # the answer now lacks a value that is stored
    kept = snapshot(conn, HOURLY)
    refused = run_weather(conn, tmp_path, json.dumps(body).encode())
    assert refused.status == "failed" and "lacks 1 of 720" in refused.message
    assert snapshot(conn, HOURLY) == kept
    revised_body = json.loads(METEO.read_bytes())
    revised_body[0]["hourly"]["temperature_2m"][0] += 1.0
    revised_body[2]["hourly"]["cloud_cover"][5] += 1
    revised = run_weather(conn, tmp_path, json.dumps(revised_body).encode())
    assert (revised.status, revised.revised_values) == ("ok", 2)
    assert run_weather(conn, tmp_path).revised_values == 2  # the original values come back: the same two differ again
    assert run_weather(conn, tmp_path).revised_values == 0


def test_loaders_without_the_hook_behave_as_before(conn: Connection, tmp_path: Path) -> None:
    report = ep.load_chunk(EntsoeFake("a01_hourly_24.xml"), begin_on(conn), P_WINDOW, raw_dir=tmp_path, table=PRICES)
    assert report.status == "ok" and report.revised_values is None and "revised_values" not in report.line()
