"""ENTSO-E actual load, actual generation and day-ahead forecasts: parse, plan, load raw.entsoe_quantities.

Command line:  python -m pipelines.ingestion.entsoe_quantities [--zone Z] [--measure M] [--start S] [--end E]

Why our own parser and not entsoe-py's `parse_generation` / `parse_loads`: those merge series, drop the
direction, and resample. Here every TimeSeries keeps its identity (`series_key`) and native resolution,
and nothing is summed (onshore + offshore wind is summed later, in the clean layer).
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
import xml.etree.ElementTree as ET
from collections import Counter
from collections.abc import Callable, Collection, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
from entsoe.mappings import Area
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import SQLAlchemyError

from pipelines.common import db
from pipelines.common.config import ZonesConfig, load_zones
from pipelines.common.guards import BeforeReplace, ShrinkError, check_no_shrink
from pipelines.ingestion.entsoe_client import EntsoeClient, EntsoeError, RawResponse, save_raw
from pipelines.ingestion.entsoe_common import (
    REPO_ROOT,
    REQUEST_PADDING,
    BaseChunk,
    BaseChunkReport,
    DuplicateSeriesError,
    EntsoeParseError,
    child,
    local,
    next_month,
    parse_bound,
    parse_period,
    relative_path,
    replace_rows,
    split_periods,
    summarize,
    text,
    unique_raw_path,
)

logger = logging.getLogger(__name__)

ROW_COLUMNS = [
    "utc_timestamp", "resolution_minutes", "psr_type", "series_key", "value", "unit", "direction", "domain",
]
EXPECTED_UNITS = ("MAW", "MW")  # how ENTSO-E writes megawatts in quantity_Measure_Unit.name
NO_PSR = "-"  # psr_type of load series, so the column can be part of the primary key


@dataclass(frozen=True)
class SeriesInfo:
    """What one TimeSeries of a document is, kept next to the rows so the guards can judge it."""

    key: str
    document_type: str
    process_type: str
    psr_type: str
    direction: str  # 'in' (inBiddingZone: generation) or 'out' (outBiddingZone: load, consumption)
    domain: str  # the EIC code of the bidding zone / area in the document
    unit: str
    n_values: int
    all_zero: bool


@dataclass
class ParseResult:
    """Rows of one document plus what the parser noticed, so the loader can log it per chunk."""

    rows: pd.DataFrame  # columns = ROW_COLUMNS; utc_timestamp is tz-aware UTC
    series: list[SeriesInfo] = field(default_factory=list)
    missing_positions: int = 0  # A01 gaps (left as gaps)
    filled_positions: int = 0  # A03 repeats (a missing position repeats the previous value)

    @property
    def n_timeseries(self) -> int:
        return len(self.series)


def _empty_rows() -> pd.DataFrame:
    """Zero rows with real column types, so later time comparisons and filters work on an empty answer."""
    return pd.DataFrame(
        {
            "utc_timestamp": pd.Series(pd.to_datetime([], utc=True)),
            "resolution_minutes": pd.Series([], dtype="int64"),
            "psr_type": pd.Series([], dtype="object"),
            "series_key": pd.Series([], dtype="object"),
            "value": pd.Series([], dtype="float64"),
            "unit": pd.Series([], dtype="object"),
            "direction": pd.Series([], dtype="object"),
            "domain": pd.Series([], dtype="object"),
        }
    )


def _psr_type(ts: ET.Element) -> str:
    """The production type of a TimeSeries (MktPSRType/psrType), or '-' for load."""
    psr = child(ts, "MktPSRType")
    return (text(psr, "psrType") if psr is not None else None) or NO_PSR


def _direction_and_domain(ts: ET.Element) -> tuple[str, str]:
    """Return ('in' | 'out', EIC code). A TimeSeries must have exactly one of the two domain elements."""
    inside, outside = child(ts, "inBiddingZone_Domain.mRID"), child(ts, "outBiddingZone_Domain.mRID")
    if (inside is None) == (outside is None):
        raise EntsoeParseError("TimeSeries must have exactly one of inBiddingZone_Domain / outBiddingZone_Domain")
    element, direction = (inside, "in") if inside is not None else (outside, "out")
    code = (element.text or "").strip()
    if not code:
        raise EntsoeParseError(f"<{local(element.tag)}> is empty")
    return direction, code


def parse_quantity_document(xml: bytes | str) -> ParseResult:
    """Parse one ENTSO-E load / generation / forecast document into rows. Timestamps are UTC already.

    An Acknowledgement document ("No matching data found") gives an empty result. Several TimeSeries
    (other production types, the consumption side of a type) are all kept, told apart by `series_key`;
    two that cannot be told apart for the same interval raise DuplicateSeriesError.
    """
    try:
        root = ET.fromstring(xml)
    except ET.ParseError as exc:
        raise EntsoeParseError(f"Not valid XML: {exc}") from exc
    result = ParseResult(rows=_empty_rows())
    if local(root.tag) == "Acknowledgement_MarketDocument":
        return result
    if local(root.tag) != "GL_MarketDocument":
        raise EntsoeParseError(f"Unexpected document <{local(root.tag)}>; expected GL_MarketDocument")
    document_type = text(root, "type")
    process_type = text(root, "process.processType")

    records: list[tuple[datetime, int, str, str, float, str, str, str]] = []
    for ts in (c for c in root if local(c.tag) == "TimeSeries"):
        direction, domain = _direction_and_domain(ts)
        psr = _psr_type(ts)
        unit = text(ts, "quantity_Measure_Unit.name")
        curve = text(ts, "curveType")
        key = "|".join([document_type, process_type, text(ts, "businessType", required=False) or "-", psr, direction, domain, curve, unit])
        values: list[float] = []
        for period in (c for c in ts if local(c.tag) == "Period"):
            points, missing, filled = parse_period(period, curve, "quantity")
            result.missing_positions += missing
            result.filled_positions += filled
            values += [v for _, _, v in points]
            records += [(moment, minutes, psr, key, value, unit, direction, domain) for moment, minutes, value in points]
        result.series.append(
            SeriesInfo(key, document_type, process_type, psr, direction, domain, unit, len(values), all(v == 0 for v in values))
        )

    if not records:
        return result
    frame = pd.DataFrame(records, columns=ROW_COLUMNS)
    frame["utc_timestamp"] = pd.to_datetime(frame["utc_timestamp"], utc=True)
    duplicated = frame.duplicated(["utc_timestamp", "resolution_minutes", "series_key"], keep=False)
    if duplicated.any():
        raise DuplicateSeriesError(
            f"{int(duplicated.sum())} rows share timestamp, resolution and series_key; "
            f"first: {frame.loc[duplicated, 'utc_timestamp'].min():%Y-%m-%dT%H:%MZ}, "
            f"series {frame.loc[duplicated, 'series_key'].iloc[0]!r}"
        )
    result.rows = frame.sort_values(["utc_timestamp", "resolution_minutes", "series_key"], ignore_index=True)
    return result


# --- what we ask for ------------------------------------------------------------------------------

TARGET_TABLE = "raw.entsoe_quantities"
DDL_PATH = REPO_ROOT / "sql" / "004_raw_entsoe_quantities.sql"
RAW_DIR = REPO_ROOT / "data" / "raw" / "entsoe" / "quantities"
CHUNK_MONTHS = 6  # half-years: about 185 days with padding, inside ENTSO-E's one-year limit per request


@dataclass(frozen=True)
class QuantityKind:
    """One measure and the ENTSO-E document that carries it (these codes are API constants, not settings)."""

    measure: str
    document_type: str
    process_type: str
    domain_param: str  # the request parameter that names the area
    direction: str  # 'out' (outBiddingZone: load) or 'in' (inBiddingZone: generation)
    per_psr: bool  # True: one request per production type; False: one request returns every type it has


KINDS: dict[str, QuantityKind] = {
    k.measure: k
    for k in (
        QuantityKind("load_actual", "A65", "A16", "outBiddingZone_Domain", "out", False),
        QuantityKind("load_forecast_da", "A65", "A01", "outBiddingZone_Domain", "out", False),
        QuantityKind("generation_actual", "A75", "A16", "in_Domain", "in", True),
        # Without psrType the answer holds every type the area forecasts (probed: B16, B18, B19 as separate series).
        QuantityKind("generation_forecast_da", "A69", "A01", "in_Domain", "in", False),
    )
}
LOAD_MEASURES = ("load_actual", "load_forecast_da")


class UnexpectedSeriesError(EntsoeParseError):
    """The answer holds a series we did not ask for (wrong area, document, direction, type or unit)."""


class ConsumptionSeriesError(UnexpectedSeriesError):
    """A generation answer has a consumption series with non-zero values, which we do not silently drop."""


@dataclass(frozen=True)
class QuantityChunk(BaseChunk):
    """One request: a zone's area, one measure (and production type) over the half-open UTC range [start, end)."""

    measure: str = ""
    psr_type: str | None = None  # the type requested (generation_actual); None = not filtered
    allowed_psr: tuple[str, ...] = ()  # types the answer may hold (from zones.yaml `psr_types`); empty for load
    # [start, end) ranges where a non-zero consumption series is dropped, not refused (zones.yaml `consumption_exceptions`)
    consumption_windows: tuple[tuple[datetime, datetime], ...] = ()

    @property
    def month(self) -> str:  # the label used in log lines: range, measure and type
        what = f"{self.measure}/{self.psr_type}" if self.psr_type else self.measure
        return f"{self.start:%Y-%m-%d}..{self.end:%Y-%m-%d} {what}"


def plan_quantity_chunks(
    cfg: ZonesConfig,
    zone_ids: Sequence[str] | None = None,
    measures: Sequence[str] | None = None,
    start: datetime | None = None,
    end: datetime | None = None,
    now: datetime | None = None,
    months: int = CHUNK_MONTHS,
) -> tuple[list[QuantityChunk], list[str]]:
    """Turn zones.yaml into aligned chunks; return (chunks, ids of zones skipped by `api: false`).

    Every measure runs over the zone's whole range from its own `quantity_windows` (no `api_from`: the
    API is the source for load, generation and forecasts from 2015; OPSD only validates). Actual
    generation gets one chunk per production type in the zone's `psr_types`; the generation forecast one
    chunk per range. Open-ended windows run to the end of the current UTC month.
    """
    unknown = set(measures or ()) - set(KINDS)
    if unknown:
        raise ValueError(f"Unknown measure(s) {sorted(unknown)}; known: {list(KINDS)}")
    now = now or datetime.now(UTC)
    chosen = [KINDS[m] for m in (measures or KINDS)]
    selected = [cfg.zone(z) for z in zone_ids] if zone_ids else list(cfg.zones)
    chunks: list[QuantityChunk] = []
    skipped: list[str] = []
    for zone in selected:
        if not zone.api:
            skipped.append(zone.id)
            continue
        for kind in chosen:
            if kind.measure not in LOAD_MEASURES and not zone.psr_types:
                continue  # no production types configured: nothing to request for generation
            psr_options: Sequence[str | None] = zone.psr_types if kind.per_psr else (None,)
            for window in zone.quantity_windows:
                lo = max(window.start, zone.start)
                bounds = [b for b in (window.end, zone.end) if b is not None]
                hi = min(bounds) if bounds else next_month(now)
                lo, hi = (max(lo, start) if start else lo), (min(hi, end) if end else hi)
                if lo >= hi:
                    continue
                allowed = () if kind.measure in LOAD_MEASURES else zone.psr_types
                for psr in psr_options:
                    excepted = tuple((x.start, x.end) for x in zone.consumption_exceptions if (x.measure, x.psr_type) == (kind.measure, psr))
                    for a, b in split_periods(lo, hi, months):
                        chunks.append(QuantityChunk(zone.id, window.area, a, b, kind.measure, psr, allowed, excepted))
    return chunks, skipped


def quantity_params(chunk: QuantityChunk) -> dict[str, str]:
    """Document parameters for one chunk: ENTSO-E codes, the area's EIC code, and psrType when filtered."""
    kind = KINDS[chunk.measure]
    params = {"documentType": kind.document_type, "processType": kind.process_type, kind.domain_param: Area[chunk.area].code}
    if kind.per_psr:
        if not chunk.psr_type:
            raise ValueError(f"{chunk.measure} needs a production type per request")
        params["psrType"] = chunk.psr_type
    return params


def raw_path(chunk: QuantityChunk, fetched_at: datetime, raw_dir: Path = RAW_DIR) -> Path:
    """Where this chunk's raw XML goes; the fetch time in the name means a re-run never overwrites."""
    series = f"{chunk.measure}__{chunk.psr_type}" if chunk.psr_type else chunk.measure
    return raw_dir / chunk.area / series / f"{chunk.start:%Y-%m-%d}__{fetched_at:%Y%m%dT%H%M%S%f}Z.xml"


# --- guards ---------------------------------------------------------------------------------------


def _inside_exception(chunk: QuantityChunk) -> bool:
    """True if the whole chunk lies inside one configured exception range (a chunk that sticks out is not excepted)."""
    return any(lo <= chunk.start and chunk.end <= hi for lo, hi in chunk.consumption_windows)


def _log_excepted_consumption(chunk: QuantityChunk, parsed: ParseResult, out_keys: list[str]) -> None:
    """Log what an excepted chunk drops: hours, energy, first/last time, and overlap with the generation series.

    Why: the exception is justified by "the consumption series only fills hours where the generation series
    is empty". Logging the overlap lets a person see at once if a later answer breaks that pattern.
    """
    rows = parsed.rows
    inside = (rows["utc_timestamp"] >= pd.Timestamp(chunk.start)) & (rows["utc_timestamp"] < pd.Timestamp(chunk.end))
    out = rows[inside & rows["series_key"].isin(out_keys)]
    generated = rows[inside & (rows["direction"] == "in")]
    if out.empty:
        logger.info("%s %s: exception range, consumption series dropped but it has no values inside the chunk", chunk.area, chunk.month)
        return
    energy = float((out["value"] * out["resolution_minutes"] / 60).sum())
    out_hours = out["utc_timestamp"].dt.floor("h").unique()
    overlap = int(pd.Index(out_hours).isin(generated["utc_timestamp"].dt.floor("h").unique()).sum())
    level = logging.WARNING if overlap else logging.INFO
    logger.log(
        level,
        "%s %s: exception range, dropped consumption series: %d hours, %.0f MWh, first %s, last %s; %d of those hours also have a generation value",
        chunk.area, chunk.month, len(out_hours), energy, out["utc_timestamp"].min().strftime("%Y-%m-%dT%H:%MZ"),
        out["utc_timestamp"].max().strftime("%Y-%m-%dT%H:%MZ"), overlap,
    )


def drop_zero_consumption(chunk: QuantityChunk, parsed: ParseResult) -> tuple[pd.DataFrame, list[str]]:
    """Drop consumption (outBiddingZone) series from an actual-generation answer; return (rows, dropped keys).

    Why only when every value is 0: a generation document can carry a 1-point consumption series that
    ENTSO-E repeats as zero for the whole period (seen for DE_AT_LU solar). A consumption series with
    real values is a different quantity (e.g. pumped storage), so it fails the chunk with
    ConsumptionSeriesError and nothing is written. Each dropped series is logged.

    The one exception: a chunk that lies fully inside a zones.yaml `consumption_exceptions` range drops
    the consumption series even with values, and logs its energy (warning if there was none to drop).
    """
    if chunk.measure != "generation_actual":
        return parsed.rows, []
    excepted = _inside_exception(chunk)
    dropped: list[str] = []
    for series in parsed.series:
        if series.direction != "out":
            continue
        if not series.all_zero and not excepted:
            raise ConsumptionSeriesError(
                f"{chunk.area} {chunk.month}: consumption series {series.key!r} has non-zero values; nothing loaded"
            )
        logger.info("%s %s: dropped %sconsumption series %s (%d values)", chunk.area, chunk.month, "" if excepted else "all-zero ", series.key, series.n_values)
        dropped.append(series.key)
    if excepted:
        if dropped:
            _log_excepted_consumption(chunk, parsed, dropped)
        else:
            logger.warning("%s %s: exception range, but the answer has no consumption series to drop", chunk.area, chunk.month)
    return parsed.rows[~parsed.rows["series_key"].isin(dropped)], dropped


def check_series(chunk: QuantityChunk, parsed: ParseResult, ignore_keys: Collection[str] = ()) -> None:
    """Refuse an answer that holds a series we did not ask for (raises UnexpectedSeriesError).

    Why: loading by what the document says (not by what we hoped) is the only protection against
    storing another area's, another document's or the consumption side's numbers under our key.
    Checks per series: document and process type, the area's EIC code, direction, unit, and production
    type (load: none; generation: the requested type, or one of the zone's `psr_types`).
    """
    kind = KINDS[chunk.measure]
    code = Area[chunk.area].code
    where = f"{chunk.area} {chunk.month}"
    for s in parsed.series:
        if s.key in ignore_keys:
            continue
        problems = []
        if (s.document_type, s.process_type) != (kind.document_type, kind.process_type):
            problems.append(f"document {s.document_type}/{s.process_type} instead of {kind.document_type}/{kind.process_type}")
        if s.domain != code:
            problems.append(f"area code {s.domain} instead of {code}")
        if s.direction != kind.direction:
            problems.append(f"direction {s.direction} instead of {kind.direction}")
        if s.unit not in EXPECTED_UNITS:
            problems.append(f"unit {s.unit!r} instead of one of {EXPECTED_UNITS}")
        if kind.measure in LOAD_MEASURES:
            if s.psr_type != NO_PSR:
                problems.append(f"production type {s.psr_type} on a load series")
        elif s.psr_type not in chunk.allowed_psr or (chunk.psr_type and s.psr_type != chunk.psr_type):
            problems.append(f"production type {s.psr_type} (requested {chunk.psr_type or 'all'}, allowed {list(chunk.allowed_psr)})")
        if problems:
            raise UnexpectedSeriesError(f"{where}: series {s.key!r}: " + "; ".join(problems) + "; nothing loaded")


# --- write ----------------------------------------------------------------------------------------

WRITE_COLUMNS = [
    "utc_timestamp", "zone_id", "area", "measure", "psr_type", "resolution_minutes", "series_key", "value", "unit",
    "source_file", "loaded_at",
]


def replace_chunk_rows(
    conn: Connection,
    rows: pd.DataFrame,
    chunk: QuantityChunk,
    source_file: str,
    table: str = TARGET_TABLE,
    loaded_at: datetime | None = None,
) -> int:
    """Replace one chunk's series with `rows`; return rows written.

    The delete is limited to the chunk's zone, area, time range and measure, and to its production type
    when the chunk asked for one, so a neighbouring series is never touched. A chunk that asked for all
    types (the generation forecast) replaces all types of that measure in its range. An empty `rows`
    deletes nothing. The caller owns the transaction.
    """
    scope = {"measure": chunk.measure}
    if chunk.psr_type:
        scope["psr_type"] = chunk.psr_type
    out = rows.assign(measure=chunk.measure)
    return replace_rows(conn, out, chunk, source_file, table, WRITE_COLUMNS, scope, loaded_at)


def shrink_guard(conn: Connection, rows: pd.DataFrame, chunk: QuantityChunk, table: str = TARGET_TABLE) -> int:
    """`before_replace` hook for incremental runs: refuse an answer that lacks stored values; return revised values.

    The scope is the same one the delete uses: zone, area, measure, and the production type when the chunk asked for one.
    """
    scope = {"zone_id": chunk.zone_id, "area": chunk.area, "measure": chunk.measure}
    if chunk.psr_type:
        scope["psr_type"] = chunk.psr_type
    return check_no_shrink(
        conn, table, rows.assign(measure=chunk.measure), ["measure", "psr_type", "utc_timestamp", "resolution_minutes", "series_key"],
        scope, chunk.start, chunk.end, f"{chunk.area} {chunk.month}",
    )


# --- one chunk, end to end ------------------------------------------------------------------------


@dataclass
class ChunkReport(BaseChunkReport):
    """What happened to one quantity chunk; `detail` holds the units."""

    detail_label = "unit"


def load_chunk(
    client: EntsoeClient,
    begin: Callable[[], AbstractContextManager[Connection]],
    chunk: QuantityChunk,
    raw_dir: Path = RAW_DIR,
    table: str = TARGET_TABLE,
    before_replace: BeforeReplace | None = None,
) -> ChunkReport:
    """Fetch, save the raw XML, parse, screen the series, and replace the chunk's rows. Never raises for data or API problems.

    A failure is returned as status 'failed' so the other chunks still run; nothing is written for a
    failed chunk (its raw file stays). `begin` opens a transaction (production: engine.begin).
    `before_replace` (incremental runs) is called inside that transaction just before the delete: it may
    refuse the chunk with ShrinkError and returns the number of revised values.
    """
    try:
        fetched_at = datetime.now(UTC)
        response: RawResponse = client.fetch(quantity_params(chunk), chunk.start - REQUEST_PADDING, chunk.end + REQUEST_PADDING)
        path, fetched_at = unique_raw_path(lambda t: raw_path(chunk, t, raw_dir), fetched_at)
        save_raw(response.content, path)  # raw first, then parse
        parsed = parse_quantity_document(response.content)
        kept, dropped = drop_zero_consumption(chunk, parsed)
        check_series(chunk, parsed, ignore_keys=dropped)
        inside = (kept["utc_timestamp"] >= pd.Timestamp(chunk.start)) & (kept["utc_timestamp"] < pd.Timestamp(chunk.end))
        rows = kept[inside]
        zero = sorted({s.psr_type for s in parsed.series if s.all_zero and s.key not in dropped})
        notes = []
        if dropped:
            notes.append(f"dropped {len(dropped)} {'' if _inside_exception(chunk) else 'all-zero '}consumption series")
        if zero:
            notes.append(f"all-zero series kept: {','.join(zero)}")
        note = f"({'; '.join(notes)})" if notes else ""
        if rows.empty:
            logger.warning("%s %s: no rows in the answer; existing rows are kept", chunk.area, chunk.month)
            return ChunkReport(chunk, "empty", n_series=parsed.n_timeseries, message="(existing rows kept)")
        with begin() as conn:
            revised = before_replace(conn, rows, chunk) if before_replace else None
            written = replace_chunk_rows(conn, rows, chunk, relative_path(path), table, fetched_at)
    except (EntsoeError, EntsoeParseError, ShrinkError) as exc:
        return ChunkReport(chunk, "failed", message=f"{type(exc).__name__}: {exc}")
    except SQLAlchemyError as exc:
        return ChunkReport(chunk, "failed", message=f"database error ({type(exc).__name__})")
    return ChunkReport(
        chunk,
        "ok",
        rows=written,
        resolutions="/".join(str(m) for m in sorted(rows["resolution_minutes"].unique())),
        first=rows["utc_timestamp"].min().to_pydatetime(),
        last=rows["utc_timestamp"].max().to_pydatetime(),
        missing=parsed.missing_positions,
        detail="/".join(sorted(rows["unit"].unique())),
        n_series=rows["series_key"].nunique(),
        message=note,
        revised_values=revised,
    )


# --- command line ---------------------------------------------------------------------------------


def describe_plan(chunks: Sequence[QuantityChunk]) -> list[str]:
    """Request counts per zone and measure, for --dry-run and the start of a run."""
    counts = Counter((c.zone_id, c.measure) for c in chunks)
    return [f"{zone:8s} {measure:24s} requests={n}" for (zone, measure), n in sorted(counts.items())]


def main(argv: list[str] | None = None) -> int:
    """Command line entry point; returns the exit code (1 if any chunk failed)."""
    parser = argparse.ArgumentParser(description="Load ENTSO-E load, generation and forecasts into raw.entsoe_quantities.")
    parser.add_argument("--zone", action="append", help="zone id from zones.yaml (repeatable; default: all)")
    parser.add_argument("--measure", action="append", choices=sorted(KINDS), help="measure (repeatable; default: all)")
    parser.add_argument("--start", type=parse_bound, help="UTC start, YYYY-MM-DD or 2020-09-01T00:00:00Z")
    parser.add_argument("--end", type=parse_bound, help="UTC end (excluded), same formats")
    parser.add_argument("--zones", type=Path, help="zones.yaml (default: config/zones.yaml)")
    parser.add_argument("--chunk-months", type=int, default=CHUNK_MONTHS, help="months per request: 1, 2, 3, 4, 6 or 12 (default 6)")
    parser.add_argument("--dry-run", action="store_true", help="print the planned requests and stop (no API, no database)")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    cfg = load_zones(args.zones)
    chunks, skipped = plan_quantity_chunks(cfg, args.zone, args.measure, args.start, args.end, months=args.chunk_months)
    for zone_id in skipped:
        logger.info("Zone %s skipped (api: false)", zone_id)
    for line in describe_plan(chunks):
        logger.info("%s", line)
    logger.info("Planned %d requests", len(chunks))
    if args.dry_run:
        return 0

    client = EntsoeClient()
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
    finally:
        engine.dispose()
    for line in summarize(reports):
        logger.info("%s", line)
    if reports:
        total = time.monotonic() - began
        logger.info("%d requests in %.0f s (%.1f s per request)", len(reports), total, total / len(reports))
    return 1 if any(r.status == "failed" for r in reports) else 0


if __name__ == "__main__":
    sys.exit(main())
