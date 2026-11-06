"""Open-Meteo historical weather (ERA5): plan, fetch, parse, guard, load raw.weather_hourly / raw.weather_points.

Command line:  python -m pipelines.ingestion.openmeteo_weather [--zone Z] [--start S] [--end E] [--dry-run]

One request = one zone x one calendar year, with all of the zone's proxy points in the same call.
Raw convention (as in every raw table): a value the API did not publish has no row; the saved JSON file
keeps the null exactly as received. Nulls are counted in the chunk report, split into "trailing, not yet
published" (an unbroken null run that reaches the end of the series and starts within the last 8 days)
and real gaps.
"""

from __future__ import annotations

import argparse
import io
import json
import logging
import math
import re
import sys
import time
from collections.abc import Callable, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import SQLAlchemyError

from pipelines.common import db
from pipelines.common.config import WeatherPoint, ZonesConfig, load_zones
from pipelines.common.guards import BeforeReplace, ShrinkError, check_no_shrink
from pipelines.ingestion.entsoe_client import save_raw
from pipelines.ingestion.entsoe_common import REPO_ROOT, parse_bound, relative_path, split_periods, unique_raw_path
from pipelines.ingestion.openmeteo_client import OpenMeteoClient, OpenMeteoError, OpenMeteoLimitError

logger = logging.getLogger(__name__)

HOURLY_TABLE = "raw.weather_hourly"
POINTS_TABLE = "raw.weather_points"
DDL_PATH = REPO_ROOT / "sql" / "005_raw_weather.sql"
RAW_DIR = REPO_ROOT / "data" / "raw" / "openmeteo" / "weather"
MAX_GRID_DISTANCE_DEG = 0.25  # the returned grid cell centre may be this far from the requested point (ERA5 grid is 0.25 degrees)
NOT_PUBLISHED_WINDOW = timedelta(days=8)  # a trailing null run that starts within this long before now is "not yet published"

WRITE_COLUMNS = ["utc_timestamp", "zone_id", "point_id", "variable", "value", "unit", "model", "source_file", "loaded_at"]
_TABLE_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$")


@dataclass(frozen=True)
class WeatherVariable:
    """One hourly variable, its expected unit, and what time span its value covers (see the data dictionary)."""

    name: str
    unit: str
    covers: str  # 'instant' = the value at the timestamp; 'preceding_hour' = the mean/sum over the hour BEFORE it


# These are API constants, not settings. Nothing is shifted in raw: the alignment rule is applied later.
VARIABLES: tuple[WeatherVariable, ...] = (
    WeatherVariable("temperature_2m", "°C", "instant"),
    WeatherVariable("wind_speed_100m", "m/s", "instant"),  # we ask for wind_speed_unit=ms; the unit is checked on every answer
    WeatherVariable("shortwave_radiation", "W/m²", "preceding_hour"),
    WeatherVariable("cloud_cover", "%", "instant"),
    WeatherVariable("precipitation", "mm", "preceding_hour"),
)
VARIABLE_NAMES = tuple(v.name for v in VARIABLES)


class WeatherDataError(ValueError):
    """The answer is not one we can load exactly (wrong shape, hours, units or place). Nothing is written."""


class GridCellChangedError(WeatherDataError):
    """A point is now answered from a different grid cell than before, so its series would no longer be comparable."""


# --- what we ask for ------------------------------------------------------------------------------


@dataclass(frozen=True)
class WeatherChunk:
    """One request: a zone's proxy points over the half-open UTC range [start, end), whole days only."""

    zone_id: str
    start: datetime
    end: datetime
    points: tuple[WeatherPoint, ...]
    model: str

    @property
    def label(self) -> str:
        return f"{self.zone_id} {self.start:%Y-%m-%d}..{self.end:%Y-%m-%d}"

    @property
    def weighted_calls(self) -> float:
        """Open-Meteo's cost of this request: locations x days/14 x variables/10."""
        return len(self.points) * ((self.end - self.start).days / 14) * (len(VARIABLES) / 10)


def default_end(cfg: ZonesConfig, now: datetime) -> datetime:
    """The half-open end of a default load: midnight after the last day ERA5 should have published.

    The last published day is (today - lag_days), so the exclusive bound is the midnight after it.
    """
    last_day = (now - timedelta(days=cfg.global_.weather_lag_days)).replace(hour=0, minute=0, second=0, microsecond=0)
    return last_day + timedelta(days=1)


def plan_weather_chunks(
    cfg: ZonesConfig,
    zone_ids: Sequence[str] | None = None,
    start: datetime | None = None,
    end: datetime | None = None,
    now: datetime | None = None,
) -> tuple[list[WeatherChunk], list[str]]:
    """Turn zones.yaml into one chunk per zone and calendar year; return (chunks, ids of zones without weather points).

    The range is the zone's start up to `default_end` (never later: ERA5 has nothing after it); `start`
    and `end` can only narrow it. Both must be whole UTC days, because the API works in whole days.
    """
    now = now or datetime.now(UTC)
    limit = default_end(cfg, now)
    selected = [cfg.zone(z) for z in zone_ids] if zone_ids else list(cfg.zones)
    chunks: list[WeatherChunk] = []
    skipped: list[str] = []
    for zone in selected:
        if not zone.weather_points:
            skipped.append(zone.id)
            continue
        lo = max(zone.start, start) if start else zone.start
        hi = min(limit, end) if end else limit
        for bound in (lo, hi):
            if bound != bound.replace(hour=0, minute=0, second=0, microsecond=0):
                raise ValueError(f"Weather ranges must be whole UTC days, got {bound:%Y-%m-%dT%H:%MZ}")
        for a, b in split_periods(lo, hi, 12):
            chunks.append(WeatherChunk(zone.id, a, b, zone.weather_points, cfg.global_.weather_model))
    return chunks, skipped


def request_params(chunk: WeatherChunk) -> dict[str, str]:
    """Query parameters for one chunk. The model is always sent: unpinned, the API mixes models over time.

    Our ranges are half-open [start, end); Open-Meteo's `end_date` is INCLUSIVE. The conversion happens
    here and only here: end_date = the day before chunk.end.
    """
    return {
        "latitude": ",".join(str(p.lat) for p in chunk.points),
        "longitude": ",".join(str(p.lon) for p in chunk.points),
        "start_date": f"{chunk.start:%Y-%m-%d}",
        "end_date": f"{chunk.end - timedelta(days=1):%Y-%m-%d}",
        "hourly": ",".join(VARIABLE_NAMES),
        "wind_speed_unit": "ms",
        "timezone": "GMT",
        "models": chunk.model,
    }


def raw_path(chunk: WeatherChunk, fetched_at: datetime, raw_dir: Path = RAW_DIR) -> Path:
    """Where this chunk's raw JSON goes; the fetch time in the name means a re-run never overwrites."""
    return raw_dir / chunk.zone_id / f"{chunk.start:%Y-%m-%d}__{fetched_at:%Y%m%dT%H%M%S%f}Z.json"


def expected_hours(chunk: WeatherChunk) -> pd.DatetimeIndex:
    """Every hour start in [start, end), UTC. A window of N days has exactly 24 N of them (UTC has no DST)."""
    return pd.date_range(chunk.start, chunk.end, freq="h", inclusive="left", tz="UTC")


# --- parse and guard ------------------------------------------------------------------------------


@dataclass(frozen=True)
class GridCell:
    """Where a point was actually answered from (the centre of the model grid cell)."""

    point: WeatherPoint
    latitude: float
    longitude: float
    elevation: float


@dataclass(frozen=True)
class SeriesNulls:
    """Nulls of one (point, variable) series, split into 'not yet published' and real gaps."""

    point_id: str
    variable: str
    trailing: int
    real: int


@dataclass
class ParseResult:
    rows: pd.DataFrame  # utc_timestamp (UTC), point_id, variable, value, unit - non-null values only
    cells: list[GridCell] = field(default_factory=list)
    nulls: list[SeriesNulls] = field(default_factory=list)

    @property
    def trailing_nulls(self) -> int:
        return sum(n.trailing for n in self.nulls)

    @property
    def real_nulls(self) -> int:
        return sum(n.real for n in self.nulls)


def _number(value: Any, what: str) -> float:
    """A finite JSON number as float; booleans, strings and NaN/inf are refused."""
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise WeatherDataError(f"{what} must be a finite number, got {value!r}")
    return float(value)


def classify_nulls(values: Sequence[Any], times: pd.DatetimeIndex, now: datetime) -> tuple[int, int]:
    """Return (trailing, real) null counts of one series.

    Trailing = the unbroken run of nulls that reaches the last hour, if it starts within
    NOT_PUBLISHED_WINDOW before `now` (ERA5 is published a few days late). Every other null is a real gap.
    """
    is_null = np.array([v is None for v in values], dtype=bool)
    total = int(is_null.sum())
    run = 0
    for flag in is_null[::-1]:
        if not flag:
            break
        run += 1
    if run and times[len(times) - run] >= pd.Timestamp(now) - NOT_PUBLISHED_WINDOW:
        return run, total - run
    return 0, total


def parse_weather_response(content: bytes, chunk: WeatherChunk, now: datetime | None = None) -> ParseResult:
    """Parse one answer into long-format rows, after checking it is exactly what the chunk asked for.

    Guards (any failure raises WeatherDataError and nothing is loaded): one result per point, in order;
    GMT with a zero UTC offset; the five variables and no others, in the expected units; the hours equal
    the chunk's hours exactly (count, order, no duplicates); every value a finite number or null; the
    returned grid cell within MAX_GRID_DISTANCE_DEG of the requested point. Nulls are never dropped
    silently: they have no row but are counted (see classify_nulls).
    """
    now = now or datetime.now(UTC)
    try:
        body = json.loads(content)
    except ValueError as exc:
        raise WeatherDataError(f"Not valid JSON: {exc}") from exc
    if isinstance(body, dict) and body.get("error"):
        raise WeatherDataError(f"The API answered with an error: {body.get('reason', 'no reason given')}")
    results = [body] if isinstance(body, dict) else body  # a request with ONE location returns an object, not a list
    if not isinstance(results, list) or len(results) != len(chunk.points) or not all(isinstance(r, dict) for r in results):
        raise WeatherDataError(f"Expected {len(chunk.points)} location results, got {type(body).__name__} of {len(results) if isinstance(results, list) else '?'}")

    hours = expected_hours(chunk)
    expected_times = list(hours.strftime("%Y-%m-%dT%H:%M"))
    units = {v.name: v.unit for v in VARIABLES}
    frames: list[pd.DataFrame] = []
    cells: list[GridCell] = []
    nulls: list[SeriesNulls] = []
    for point, result in zip(chunk.points, results):
        where = f"{chunk.label} point {point.point_id}"
        if result.get("timezone") != "GMT" or result.get("utc_offset_seconds") != 0:
            raise WeatherDataError(f"{where}: timezone {result.get('timezone')!r} / offset {result.get('utc_offset_seconds')!r}, expected GMT / 0")
        cell = GridCell(
            point, _number(result.get("latitude"), f"{where}: latitude"), _number(result.get("longitude"), f"{where}: longitude"),
            _number(result.get("elevation"), f"{where}: elevation"),
        )
        if abs(cell.latitude - point.lat) > MAX_GRID_DISTANCE_DEG or abs(cell.longitude - point.lon) > MAX_GRID_DISTANCE_DEG:
            raise WeatherDataError(
                f"{where}: grid cell ({cell.latitude}, {cell.longitude}) is more than {MAX_GRID_DISTANCE_DEG} degrees from the requested ({point.lat}, {point.lon})"
            )
        cells.append(cell)
        hourly, reported_units = result.get("hourly"), result.get("hourly_units")
        if not isinstance(hourly, dict) or not isinstance(reported_units, dict):
            raise WeatherDataError(f"{where}: answer has no hourly / hourly_units block")
        if set(hourly) != {"time", *VARIABLE_NAMES}:
            raise WeatherDataError(f"{where}: hourly holds {sorted(hourly)}, expected time + {sorted(VARIABLE_NAMES)}")
        for name, unit in units.items():
            if reported_units.get(name) != unit:
                raise WeatherDataError(f"{where}: {name} unit is {reported_units.get(name)!r}, expected {unit!r}")
        if hourly["time"] != expected_times:
            got = hourly["time"] if isinstance(hourly["time"], list) else []
            raise WeatherDataError(f"{where}: hours differ from the window: got {len(got)} (first {got[:1]}, last {got[-1:]}), expected {len(expected_times)}")
        for name in VARIABLE_NAMES:
            values = hourly[name]
            if not isinstance(values, list) or len(values) != len(expected_times):
                raise WeatherDataError(f"{where}: {name} has {len(values) if isinstance(values, list) else '?'} values, expected {len(expected_times)}")
            floats = [None if v is None else _number(v, f"{where}: {name}") for v in values]
            trailing, real = classify_nulls(floats, hours, now)
            nulls.append(SeriesNulls(point.point_id, name, trailing, real))
            present = np.array([v is not None for v in floats], dtype=bool)
            frames.append(
                pd.DataFrame(
                    {
                        "utc_timestamp": hours[present],
                        "point_id": point.point_id,
                        "variable": name,
                        "value": np.array([v for v in floats if v is not None], dtype="float64"),
                        "unit": units[name],
                    }
                )
            )
    rows = pd.concat(frames, ignore_index=True)
    return ParseResult(rows=rows, cells=cells, nulls=nulls)


# --- write ----------------------------------------------------------------------------------------


def _check_table(table: str) -> None:
    if not _TABLE_NAME.match(table):
        raise ValueError(f"Refusing unsafe table name {table!r}")


def record_grid_cells(conn: Connection, chunk: WeatherChunk, cells: Sequence[GridCell], loaded_at: datetime, table: str = POINTS_TABLE) -> None:
    """Upsert each point's grid cell; raise GridCellChangedError if a known point now answers from another cell.

    Why: the clean layer averages a zone's points over many years. If a point silently moved to another
    cell (a model or grid change), its series would mix two places. The caller owns the transaction, so
    the raise leaves nothing written.
    """
    _check_table(table)
    for cell in cells:
        known = conn.exec_driver_sql(
            f"SELECT grid_latitude, grid_longitude, elevation FROM {table} WHERE zone_id = %s AND point_id = %s AND model = %s",
            (chunk.zone_id, cell.point.point_id, chunk.model),
        ).first()
        if known is not None and tuple(known) != (cell.latitude, cell.longitude, cell.elevation):
            raise GridCellChangedError(
                f"{chunk.zone_id} {cell.point.point_id}: grid cell changed from {tuple(known)} to "
                f"{(cell.latitude, cell.longitude, cell.elevation)}; nothing loaded"
            )
        conn.exec_driver_sql(
            f"INSERT INTO {table} (zone_id, point_id, model, requested_lat, requested_lon, grid_latitude, grid_longitude, elevation, first_seen, last_seen) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (zone_id, point_id, model) DO UPDATE SET "
            "requested_lat = EXCLUDED.requested_lat, requested_lon = EXCLUDED.requested_lon, last_seen = EXCLUDED.last_seen",
            (chunk.zone_id, cell.point.point_id, chunk.model, cell.point.lat, cell.point.lon, cell.latitude, cell.longitude, cell.elevation, loaded_at, loaded_at),
        )


def replace_weather_rows(
    conn: Connection, rows: pd.DataFrame, chunk: WeatherChunk, source_file: str, table: str = HOURLY_TABLE, loaded_at: datetime | None = None
) -> int:
    """Replace the chunk's rows with `rows`; return rows written. The caller owns the transaction.

    The delete covers the chunk's zone, its points and the time range [start, end), so a re-run never
    duplicates and a changed answer leaves no stale rows. An EMPTY `rows` deletes nothing (returns 0):
    a transient empty answer must not wipe good data. (Not `entsoe_common.replace_rows`: that one is
    keyed on an ENTSO-E `area` column this table does not have.)
    """
    _check_table(table)
    if rows.empty:
        return 0
    out = rows.copy()
    out["zone_id"], out["model"], out["source_file"] = chunk.zone_id, chunk.model, source_file
    out["loaded_at"] = (loaded_at or datetime.now(UTC)).isoformat()
    conn.exec_driver_sql(
        f"DELETE FROM {table} WHERE zone_id = %s AND point_id = ANY(%s) AND utc_timestamp >= %s AND utc_timestamp < %s",
        (chunk.zone_id, [p.point_id for p in chunk.points], chunk.start, chunk.end),
    )
    buf = io.StringIO()
    out[WRITE_COLUMNS].to_csv(buf, index=False, header=False)
    buf.seek(0)
    with conn.connection.cursor() as cur:  # same DBAPI connection, so same transaction and temp tables
        cur.copy_expert(f"COPY {table} ({', '.join(WRITE_COLUMNS)}) FROM STDIN WITH (FORMAT csv)", buf)
    return len(out)


def shrink_guard(conn: Connection, rows: pd.DataFrame, chunk: WeatherChunk, table: str = HOURLY_TABLE) -> int:
    """`before_replace` hook for incremental runs: refuse an answer that lacks stored hours; return revised values."""
    return check_no_shrink(
        conn, table, rows, ["point_id", "variable", "utc_timestamp"],
        {"zone_id": chunk.zone_id, "point_id": [p.point_id for p in chunk.points]}, chunk.start, chunk.end, chunk.label,
    )


# --- one chunk, end to end ------------------------------------------------------------------------


@dataclass
class ChunkReport:
    """What happened to one chunk, for the log line and the final summary."""

    chunk: WeatherChunk
    status: str  # ok | empty | failed
    rows: int = 0
    trailing_nulls: int = 0  # nulls at the end that ERA5 has not published yet
    real_nulls: int = 0  # nulls anywhere else: gaps
    message: str = ""
    abort: bool = False  # True when the whole run should stop (request budget used up)
    revised_values: int | None = None  # stored values that changed; None = the no-shrink guard was not used

    def line(self) -> str:
        line = f"{self.chunk.label} {self.status:6s} rows={self.rows} points={len(self.chunk.points)} not_yet_published={self.trailing_nulls} gaps={self.real_nulls}"
        if self.revised_values is not None:
            line += f" revised_values={self.revised_values}"
        return f"{line} {self.message}".rstrip()


def load_chunk(
    client: OpenMeteoClient,
    begin: Callable[[], AbstractContextManager[Connection]],
    chunk: WeatherChunk,
    raw_dir: Path = RAW_DIR,
    hourly_table: str = HOURLY_TABLE,
    points_table: str = POINTS_TABLE,
    now: datetime | None = None,
    before_replace: BeforeReplace | None = None,
) -> ChunkReport:
    """Fetch, save the raw JSON, parse and guard, then upsert the grid cells and replace the rows in one transaction.

    Never raises for data or API problems: a failure is returned as status 'failed' so the other chunks
    still run; nothing is written for a failed chunk (its raw file stays). `begin` opens a transaction.
    `before_replace` (incremental runs) is called inside that transaction just before the delete: it may
    refuse the chunk with ShrinkError and returns the number of revised values.
    """
    try:
        fetched_at = datetime.now(UTC)
        content = client.fetch(request_params(chunk))
        path, fetched_at = unique_raw_path(lambda t: raw_path(chunk, t, raw_dir), fetched_at)
        save_raw(content, path)  # raw first, then parse
        parsed = parse_weather_response(content, chunk, now)
        if parsed.rows.empty:
            logger.warning("%s: every value is null; existing rows are kept", chunk.label)
            return ChunkReport(chunk, "empty", trailing_nulls=parsed.trailing_nulls, real_nulls=parsed.real_nulls, message="(existing rows kept)")
        with begin() as conn:
            record_grid_cells(conn, chunk, parsed.cells, fetched_at, points_table)
            revised = before_replace(conn, parsed.rows, chunk) if before_replace else None
            written = replace_weather_rows(conn, parsed.rows, chunk, relative_path(path), hourly_table, fetched_at)
    except OpenMeteoLimitError as exc:
        return ChunkReport(chunk, "failed", message=f"{type(exc).__name__}: {exc}", abort=True)
    except (OpenMeteoError, WeatherDataError, ShrinkError) as exc:
        return ChunkReport(chunk, "failed", message=f"{type(exc).__name__}: {exc}")
    except SQLAlchemyError as exc:
        return ChunkReport(chunk, "failed", message=f"database error ({type(exc).__name__})")
    return ChunkReport(chunk, "ok", rows=written, trailing_nulls=parsed.trailing_nulls, real_nulls=parsed.real_nulls, revised_values=revised)


# --- command line ---------------------------------------------------------------------------------


def describe_plan(chunks: Sequence[WeatherChunk]) -> list[str]:
    """Requests and weighted API calls per zone, for --dry-run and the start of a run."""
    lines = []
    for zone in dict.fromkeys(c.zone_id for c in chunks):
        mine = [c for c in chunks if c.zone_id == zone]
        lines.append(f"{zone:8s} requests={len(mine)} weighted_calls={sum(c.weighted_calls for c in mine):.0f}")
    return lines


def main(argv: list[str] | None = None) -> int:
    """Command line entry point; returns the exit code (1 if any chunk failed)."""
    parser = argparse.ArgumentParser(description="Load Open-Meteo ERA5 weather into raw.weather_hourly.")
    parser.add_argument("--zone", action="append", help="zone id from zones.yaml (repeatable; default: all with weather points)")
    parser.add_argument("--start", type=parse_bound, help="UTC start day, YYYY-MM-DD (default: the zone's start)")
    parser.add_argument("--end", type=parse_bound, help="UTC end day (excluded), YYYY-MM-DD; never later than today minus lag_days")
    parser.add_argument("--zones", type=Path, help="zones.yaml (default: config/zones.yaml)")
    parser.add_argument("--dry-run", action="store_true", help="print the planned requests and stop (no API, no database)")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    cfg = load_zones(args.zones)
    chunks, skipped = plan_weather_chunks(cfg, args.zone, args.start, args.end)
    for zone_id in skipped:
        logger.info("Zone %s skipped (no weather_points)", zone_id)
    for line in describe_plan(chunks):
        logger.info("%s", line)
    logger.info("Planned %d requests, about %.0f weighted API calls (free limit: 10,000 per day)", len(chunks), sum(c.weighted_calls for c in chunks))
    if args.dry_run:
        return 0

    client = OpenMeteoClient()
    db.apply_sql_file(DDL_PATH)
    engine: Engine = db.get_engine()
    reports: list[ChunkReport] = []
    began = time.monotonic()
    try:
        for i, chunk in enumerate(chunks, 1):
            tick = time.monotonic()
            report = load_chunk(client, engine.begin, chunk)
            logger.log(logging.ERROR if report.status == "failed" else logging.INFO, "[%d/%d %.1fs] %s", i, len(chunks), time.monotonic() - tick, report.line())
            reports.append(report)
            if report.abort:
                logger.error("Stopping: the request budget is used up; re-run later (loaded chunks are kept)")
                break
    finally:
        engine.dispose()
    for zone in dict.fromkeys(r.chunk.zone_id for r in reports):
        mine = [r for r in reports if r.chunk.zone_id == zone]
        logger.info(
            "%s chunks=%d ok=%d empty=%d failed=%d rows=%d not_yet_published=%d gaps=%d", f"{zone:8s}", len(mine),
            sum(r.status == "ok" for r in mine), sum(r.status == "empty" for r in mine), sum(r.status == "failed" for r in mine),
            sum(r.rows for r in mine), sum(r.trailing_nulls for r in mine), sum(r.real_nulls for r in mine),
        )
    return 1 if any(r.status == "failed" for r in reports) else 0


if __name__ == "__main__":
    sys.exit(main())
