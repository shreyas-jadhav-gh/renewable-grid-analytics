"""ENTSO-E day-ahead prices: parse the raw XML, plan the monthly requests, load raw.entsoe_day_ahead_prices.

Command line:  python -m pipelines.ingestion.entsoe_prices [--zone Z] [--start S] [--end E]

Why our own parser and not entsoe-py's `parse_prices`: that one concatenates all TimeSeries and then
resamples to hourly with `first()`, which would silently merge parallel series and hide 15-minute
data. Here every TimeSeries keeps its identity (`series_key`) and its native resolution.
"""

from __future__ import annotations

import argparse
import logging
import sys
import xml.etree.ElementTree as ET
from collections.abc import Callable, Sequence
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
from pipelines.ingestion.entsoe_common import (  # noqa: F401  (re-exported: tests and callers use them from here)
    REPO_ROOT,
    REQUEST_PADDING,
    BaseChunk,
    BaseChunkReport,
    DuplicateSeriesError,
    EntsoeParseError,
    local as _local,
    next_month as _next_month,
    parse_bound,
    parse_period,
    relative_path as _relative,
    replace_rows,
    split_months,
    summarize,
    text as _text,
    unique_raw_path,
)

logger = logging.getLogger(__name__)

ROW_COLUMNS = ["utc_timestamp", "resolution_minutes", "series_key", "value", "currency"]
EXPECTED_CURRENCY = "EUR"
EXPECTED_UNIT = "MWH"  # how ENTSO-E writes MWh in price_Measure_Unit.name

TARGET_TABLE = "raw.entsoe_day_ahead_prices"
DDL_PATH = REPO_ROOT / "sql" / "003_raw_entsoe_prices.sql"
RAW_DIR = REPO_ROOT / "data" / "raw" / "entsoe" / "day_ahead_prices"


# --- parser ---------------------------------------------------------------------------------------

PriceParseError = EntsoeParseError  # same class on purpose: shared helpers raise it, price code catches it


class UnexpectedSequenceError(PriceParseError):
    """The answer holds auction sequences we did not ask for, so we would load a non-SDAC price."""


class IgnoredSequenceMismatchError(PriceParseError):
    """A sequence we were allowed to drop is not just a repeat of the kept series, so it is not dropped."""

# An ignored sequence may differ from the kept series by at most this much (EUR/MWh): float32 noise is ~1e-5.
IGNORED_SEQUENCE_TOLERANCE = 0.005


@dataclass
class ParseResult:
    """Rows of one document plus what the parser noticed, so the loader can log it per month."""

    rows: pd.DataFrame  # columns = ROW_COLUMNS; utc_timestamp is tz-aware UTC
    n_timeseries: int = 0
    missing_positions: int = 0  # A01 gaps (left as gaps)
    filled_positions: int = 0  # A03 repeats (a missing position repeats the previous value)
    warnings: list[str] = field(default_factory=list)
    sequences: set[str] = field(default_factory=set)  # auction sequences in the document; '-' = no sequence element


def _empty_rows() -> pd.DataFrame:
    """Zero rows with real column types, so later time comparisons and filters work on an empty answer."""
    return pd.DataFrame(
        {
            "utc_timestamp": pd.Series(pd.to_datetime([], utc=True)),
            "resolution_minutes": pd.Series([], dtype="int64"),
            "series_key": pd.Series([], dtype="object"),
            "value": pd.Series([], dtype="float64"),
            "currency": pd.Series([], dtype="object"),
        }
    )


def _series_key(ts: ET.Element, currency: str, unit: str, curve: str) -> str:
    """Identify a series by what defines it (not by the document-local mRID, which can change per fetch)."""
    parts = [
        _text(ts, "businessType", required=False),
        _text(ts, "contract_MarketAgreement.type", required=False),
        _text(ts, "classificationSequence_AttributeInstanceComponent.position", required=False),
        currency,
        unit,
        curve,
    ]
    return "|".join(p or "-" for p in parts)


def parse_price_document(xml: bytes | str) -> ParseResult:
    """Parse one ENTSO-E price document into rows. Timestamps are UTC already; nothing is converted.

    An Acknowledgement document ("No matching data found") gives an empty result. Several TimeSeries
    for the same interval are all kept, told apart by `series_key` and `resolution_minutes`; two that
    cannot be told apart raise DuplicateSeriesError instead of one silently winning.
    """
    try:
        root = ET.fromstring(xml)
    except ET.ParseError as exc:
        raise PriceParseError(f"Not valid XML: {exc}") from exc
    result = ParseResult(rows=_empty_rows())
    if _local(root.tag) == "Acknowledgement_MarketDocument":
        return result

    records: list[tuple[datetime, int, str, float, str]] = []
    for ts in (c for c in root if _local(c.tag) == "TimeSeries"):
        result.n_timeseries += 1
        result.sequences.add(_text(ts, "classificationSequence_AttributeInstanceComponent.position", required=False) or "-")
        currency = _text(ts, "currency_Unit.name")
        unit = _text(ts, "price_Measure_Unit.name")
        curve = _text(ts, "curveType")
        if currency != EXPECTED_CURRENCY or unit != EXPECTED_UNIT:
            message = f"TimeSeries {_text(ts, 'mRID', required=False)} has currency {currency!r} and unit {unit!r}"
            result.warnings.append(message)
            logger.warning(message)
        key = _series_key(ts, currency, unit, curve)
        for period in (c for c in ts if _local(c.tag) == "Period"):
            points, missing, filled = parse_period(period, curve, "price.amount")
            result.missing_positions += missing
            result.filled_positions += filled
            for moment, minutes, value in points:
                records.append((moment, minutes, key, value, currency))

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


# --- chunk planning -------------------------------------------------------------------------------


@dataclass(frozen=True)
class Chunk(BaseChunk):
    """One price request: a zone's ENTSO-E area over the half-open UTC range [start, end), inside one UTC month."""

    sequence: int | None = None  # auction sequence to request; None = no filter (from zones.yaml)
    ignore_sequences: tuple[int, ...] = ()  # sequences that may be dropped after the repeat check (zones.yaml)


def plan_chunks(
    cfg: ZonesConfig,
    zone_ids: Sequence[str] | None = None,
    start: datetime | None = None,
    end: datetime | None = None,
    now: datetime | None = None,
) -> tuple[list[Chunk], list[str]]:
    """Turn zones.yaml into monthly chunks; return (chunks, ids of zones skipped by `api: false`).

    A zone that also has OPSD prices starts at `api_from` (the overlap window); a zone without OPSD
    prices (Germany) is loaded from the API for its whole range. Open-ended areas run to the end of the
    current UTC month: the API returns what is published so far. `start`/`end` only clip further.
    """
    now = now or datetime.now(UTC)
    chunks: list[Chunk] = []
    skipped: list[str] = []
    selected = [cfg.zone(z) for z in zone_ids] if zone_ids else list(cfg.zones)
    for zone in selected:
        if not zone.api:
            skipped.append(zone.id)
            continue
        for window in zone.entsoe_areas:
            lo = max(window.start, zone.start)
            if "price_day_ahead" in zone.opsd_measures:
                lo = max(lo, cfg.global_.api_from)
            bounds = [b for b in (window.end, zone.end) if b is not None]
            hi = min(bounds) if bounds else _next_month(now)
            if start is not None:
                lo = max(lo, start)
            if end is not None:
                hi = min(hi, end)
            if lo < hi:
                chunks += [Chunk(zone.id, window.area, a, b, window.sequence, window.ignore_sequences) for a, b in split_months(lo, hi)]
    return chunks, skipped


def check_sequences(chunk: Chunk, parsed: ParseResult) -> None:
    """Refuse an answer that holds auction sequences we did not choose (raises UnexpectedSequenceError).

    Why: DE_LU carries two parallel auctions; loading both would mix the SDAC price with another
    auction's. Without a configured sequence, more than one in the answer is an error; with one, any
    other sequence in the answer is an error (a document with no sequence element is accepted).
    """
    where = f"{chunk.area} {chunk.month}"
    present = parsed.sequences - {str(s) for s in chunk.ignore_sequences}  # ignorable ones are judged later
    if chunk.sequence is None:
        if len(present) > 1:
            raise UnexpectedSequenceError(
                f"{where}: the answer has {len(present)} sequences {sorted(present)} but no "
                f"`sequence:` is set for this area in zones.yaml; nothing loaded"
            )
        return
    other = present - {str(chunk.sequence), "-"}
    if other:
        raise UnexpectedSequenceError(
            f"{where}: sequence {chunk.sequence} was requested but the answer also has {sorted(other)}; nothing loaded"
        )


def drop_ignored_sequences(chunk: Chunk, rows: pd.DataFrame) -> tuple[pd.DataFrame, int, float]:
    """Drop rows of the chunk's `ignore_sequences` and return (kept rows, rows dropped, max |difference|).

    Why a proof and not a plain filter: a dropped series is only harmless if it merely repeats the kept
    one. Every dropped row must have a kept row at the same timestamp and resolution, and the values
    must agree within IGNORED_SEQUENCE_TOLERANCE; otherwise IgnoredSequenceMismatchError, and the
    chunk fails with nothing written.
    """
    if not chunk.ignore_sequences:
        return rows, 0, 0.0
    sequence = rows["series_key"].str.split("|").str[2]
    is_ignored = sequence.isin([str(s) for s in chunk.ignore_sequences])
    dropped, kept = rows[is_ignored], rows[~is_ignored]
    if dropped.empty:
        return rows, 0, 0.0
    where = f"{chunk.area} {chunk.month}"
    keys = ["utc_timestamp", "resolution_minutes"]
    joined = dropped.merge(kept[[*keys, "value"]], on=keys, how="left", suffixes=("", "_kept"))
    absent = joined["value_kept"].isna()
    if absent.any():
        first = joined.loc[absent, "utc_timestamp"].min()
        raise IgnoredSequenceMismatchError(
            f"{where}: {int(absent.sum())} values of ignored sequence(s) {list(chunk.ignore_sequences)} have no kept value "
            f"at the same timestamp (first: {first:%Y-%m-%dT%H:%MZ}); nothing loaded"
        )
    diff = (joined["value"] - joined["value_kept"]).abs().round(9)
    too_far = diff > IGNORED_SEQUENCE_TOLERANCE
    if too_far.any():
        worst = joined.loc[diff.idxmax()]
        raise IgnoredSequenceMismatchError(
            f"{where}: {int(too_far.sum())} values of ignored sequence(s) {list(chunk.ignore_sequences)} differ from the kept "
            f"series by more than {IGNORED_SEQUENCE_TOLERANCE} (max {diff.max():.4f} at {worst['utc_timestamp']:%Y-%m-%dT%H:%MZ}); "
            f"nothing loaded"
        )
    return kept, len(dropped), float(diff.max())


def price_params(area: str, sequence: int | None = None) -> dict[str, str | int]:
    """Document parameters for day-ahead prices of one area; `sequence` (from zones.yaml) adds the filter."""
    code = Area[area].code
    params: dict[str, str | int] = {
        "documentType": "A44",
        "in_Domain": code,
        "out_Domain": code,
        "contract_MarketAgreement.type": "A01",
    }
    if sequence is not None:
        params["classificationSequence_AttributeInstanceComponent.position"] = sequence
    return params


def raw_path(chunk: Chunk, fetched_at: datetime, raw_dir: Path = RAW_DIR) -> Path:
    """Where this chunk's raw XML goes; the fetch time in the name means a re-run never overwrites."""
    return raw_dir / chunk.area / f"{chunk.month}__{fetched_at:%Y%m%dT%H%M%S%f}Z.xml"


# --- write ----------------------------------------------------------------------------------------

WRITE_COLUMNS = [
    "utc_timestamp", "zone_id", "area", "resolution_minutes", "series_key", "value", "currency", "source_file", "loaded_at",
]


def replace_chunk_rows(
    conn: Connection,
    rows: pd.DataFrame,
    chunk: Chunk,
    source_file: str,
    table: str = TARGET_TABLE,
    loaded_at: datetime | None = None,
) -> int:
    """Replace one (zone, area, month chunk) with `rows`; return rows written.

    Why delete-then-insert on the caller's transaction: a re-run must never duplicate rows, and a
    changed answer must not leave stale ones. An EMPTY `rows` deletes nothing (returns 0): a transient
    empty answer must not wipe good data. The caller owns the transaction. `table` is a parameter so
    tests can aim it at a temp table.
    """
    return replace_rows(conn, rows, chunk, source_file, table, WRITE_COLUMNS, loaded_at=loaded_at)


def shrink_guard(conn: Connection, rows: pd.DataFrame, chunk: Chunk, table: str = TARGET_TABLE) -> int:
    """`before_replace` hook for incremental runs: refuse an answer that lacks stored prices; return revised values."""
    return check_no_shrink(
        conn, table, rows, ["utc_timestamp", "resolution_minutes", "series_key"],
        {"zone_id": chunk.zone_id, "area": chunk.area}, chunk.start, chunk.end, f"{chunk.area} {chunk.month}",
    )


# --- one chunk, end to end ------------------------------------------------------------------------


@dataclass
class ChunkReport(BaseChunkReport):
    """What happened to one price chunk; `detail` holds the currencies."""

    detail_label = "currency"

    @property
    def currencies(self) -> str:
        return self.detail


def load_chunk(
    client: EntsoeClient,
    begin: Callable[[], AbstractContextManager[Connection]],
    chunk: Chunk,
    raw_dir: Path = RAW_DIR,
    table: str = TARGET_TABLE,
    before_replace: BeforeReplace | None = None,
) -> ChunkReport:
    """Fetch, save the raw XML, parse, and replace the chunk's rows. Never raises for data or API problems.

    A failure is returned as status 'failed' so the other chunks still run; nothing is written for a
    failed chunk. `begin` opens a transaction (production: engine.begin). `before_replace` (incremental
    runs) is called inside that transaction just before the delete: it may refuse the chunk with
    ShrinkError and returns the number of revised values.
    """
    try:
        fetched_at = datetime.now(UTC)
        response: RawResponse = client.fetch(
            price_params(chunk.area, chunk.sequence), chunk.start - REQUEST_PADDING, chunk.end + REQUEST_PADDING
        )
        path, fetched_at = unique_raw_path(lambda t: raw_path(chunk, t, raw_dir), fetched_at)
        save_raw(response.content, path)  # raw first, then parse
        parsed = parse_price_document(response.content)
        check_sequences(chunk, parsed)
        kept_rows, n_dropped, max_diff = drop_ignored_sequences(chunk, parsed.rows)
        inside = (kept_rows["utc_timestamp"] >= pd.Timestamp(chunk.start)) & (
            kept_rows["utc_timestamp"] < pd.Timestamp(chunk.end)
        )
        rows = kept_rows[inside]
        note = f"(dropped {n_dropped} ignored-sequence values, max diff {max_diff:.1e})" if n_dropped else ""
        if rows.empty:
            logger.warning("%s %s: no rows in the answer; existing rows are kept", chunk.area, chunk.month)
            return ChunkReport(chunk, "empty", n_series=parsed.n_timeseries, message="(existing rows kept)")
        with begin() as conn:
            revised = before_replace(conn, rows, chunk) if before_replace else None
            written = replace_chunk_rows(conn, rows, chunk, _relative(path), table, fetched_at)
    except (EntsoeError, PriceParseError, ShrinkError) as exc:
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
        detail="/".join(sorted(rows["currency"].unique())),
        n_series=rows["series_key"].nunique(),
        message=note,
        revised_values=revised,
    )


# --- command line ---------------------------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    """Command line entry point; returns the exit code (1 if any chunk failed)."""
    parser = argparse.ArgumentParser(description="Load ENTSO-E day-ahead prices into raw.entsoe_day_ahead_prices.")
    parser.add_argument("--zone", action="append", help="zone id from zones.yaml (repeatable; default: all)")
    parser.add_argument("--start", type=parse_bound, help="UTC start, YYYY-MM-DD or 2020-09-01T00:00:00Z")
    parser.add_argument("--end", type=parse_bound, help="UTC end (excluded), same formats")
    parser.add_argument("--zones", type=Path, help="zones.yaml (default: config/zones.yaml)")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    cfg = load_zones(args.zones)
    chunks, skipped = plan_chunks(cfg, args.zone, args.start, args.end)
    for zone_id in skipped:
        logger.info("Zone %s skipped (api: false)", zone_id)
    logger.info("Planned %d requests", len(chunks))

    client = EntsoeClient()
    db.apply_sql_file(DDL_PATH)
    engine: Engine = db.get_engine()
    reports: list[ChunkReport] = []
    try:
        for chunk in chunks:
            report = load_chunk(client, engine.begin, chunk)
            logger.log(logging.ERROR if report.status == "failed" else logging.INFO, "%s", report.line())
            reports.append(report)
    finally:
        engine.dispose()
    for line in summarize(reports):
        logger.info("%s", line)
    return 1 if any(r.status == "failed" for r in reports) else 0


if __name__ == "__main__":
    sys.exit(main())
