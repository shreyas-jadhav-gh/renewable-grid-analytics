"""Code shared by the ENTSO-E loaders (day-ahead prices now; load, generation and forecasts next).

Why a separate module: every ENTSO-E document has the same envelope (namespaced XML, TimeSeries ->
Period -> Point, curve types, UTC intervals) and every loader cuts requests into chunks, saves the raw
file, and replaces one chunk's rows in one transaction. Keeping that here means a fix lands once.
Loader-specific rules (which value tag, which guards, which table) stay in the loader modules.
"""

from __future__ import annotations

import io
import re
import xml.etree.ElementTree as ET
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import ClassVar

import pandas as pd
from sqlalchemy.engine import Connection

from pipelines.common.config import DEFAULT_ZONES_PATH, parse_utc

REPO_ROOT = DEFAULT_ZONES_PATH.parents[1]
RESOLUTION_MINUTES = {"PT60M": 60, "PT15M": 15}  # anything else is an error: we do not guess
# Ask for one day more on each side: ENTSO-E answers in local-day documents, so a request that starts
# or ends mid-day can lose the edge hours (the same reason entsoe-py pads). Rows are cut back to the
# chunk before writing; the raw file keeps everything that was received.
REQUEST_PADDING = timedelta(days=1)
_TABLE_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$")
_COLUMN_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


# --- errors ---------------------------------------------------------------------------------------


class EntsoeParseError(ValueError):
    """The document is not one we can read exactly (unknown resolution, bad positions, ...)."""


class DuplicateSeriesError(EntsoeParseError):
    """Two TimeSeries have the same key and cover the same interval, so they cannot be told apart."""


# --- XML helpers ----------------------------------------------------------------------------------


def local(tag: str) -> str:
    """Tag name without its XML namespace, so the parser works for any document version."""
    return tag.rsplit("}", 1)[-1]


def child(element: ET.Element, name: str) -> ET.Element | None:
    """First direct child with this local name, or None."""
    return next((c for c in element if local(c.tag) == name), None)


def text(element: ET.Element, name: str, required: bool = True) -> str | None:
    """Stripped text of a direct child; a missing or empty child raises when `required`."""
    found = child(element, name)
    if found is None or not (found.text or "").strip():
        if required:
            raise EntsoeParseError(f"<{name}> is missing in <{local(element.tag)}>")
        return None
    return found.text.strip()


def to_utc(value: str) -> datetime:
    """Parse '2020-09-14T22:00Z' to an aware UTC datetime; a value without Z or offset is refused."""
    moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if moment.tzinfo is None:
        raise EntsoeParseError(f"Timestamp {value!r} has no UTC marker")
    return moment.astimezone(UTC)


def parse_period(period: ET.Element, curve: str, value_tag: str) -> tuple[list[tuple[datetime, int, float]], int, int]:
    """Read one Period; return ((timestamp, resolution_minutes, value) rows, missing positions, filled positions).

    `value_tag` is the Point child that holds the number (`price.amount` for prices, `quantity` for
    load and generation). Curve type A01 leaves missing positions as gaps; A03 (variable sized block)
    repeats the previous value into them. Positions outside the interval or repeated are errors.
    """
    interval = child(period, "timeInterval")
    if interval is None:
        raise EntsoeParseError("<Period> has no <timeInterval>")
    start, end = to_utc(text(interval, "start")), to_utc(text(interval, "end"))
    resolution_text = text(period, "resolution")
    if resolution_text not in RESOLUTION_MINUTES:
        raise EntsoeParseError(f"Unsupported resolution {resolution_text!r}; known: {sorted(RESOLUTION_MINUTES)}")
    minutes = RESOLUTION_MINUTES[resolution_text]
    step = timedelta(minutes=minutes)
    span = end - start
    if span <= timedelta(0) or span % step:
        raise EntsoeParseError(f"Period {start:%Y-%m-%dT%H:%MZ}..{end:%Y-%m-%dT%H:%MZ} is not a whole number of {resolution_text}")
    n_positions = span // step

    values: dict[int, float] = {}
    for point in (c for c in period if local(c.tag) == "Point"):
        position = int(text(point, "position"))
        if not 1 <= position <= n_positions:
            raise EntsoeParseError(f"Point position {position} is outside 1..{n_positions}")
        if position in values:
            raise EntsoeParseError(f"Point position {position} appears twice in one Period")
        values[position] = float(text(point, value_tag))

    missing = filled = 0
    if curve == "A03":
        # A03 = variable sized block: a missing position means "same value as the previous position".
        if n_positions and 1 not in values:
            raise EntsoeParseError("curveType A03 without position 1: there is no previous value to repeat")
        previous = 0.0
        for position in range(1, n_positions + 1):
            if position in values:
                previous = values[position]
            else:
                values[position] = previous
                filled += 1
    elif curve == "A01":
        missing = n_positions - len(values)
    else:
        raise EntsoeParseError(f"Unsupported curveType {curve!r}; known: A01, A03")
    return [(start + (p - 1) * step, minutes, v) for p, v in sorted(values.items())], missing, filled


# --- chunk planning -------------------------------------------------------------------------------


@dataclass(frozen=True)
class BaseChunk:
    """One request: a zone's ENTSO-E area over the half-open UTC range [start, end)."""

    zone_id: str
    area: str
    start: datetime
    end: datetime

    @property
    def month(self) -> str:
        return f"{self.start:%Y-%m}"


def next_month(moment: datetime) -> datetime:
    """First instant of the UTC month after `moment`."""
    return datetime(moment.year + (moment.month == 12), moment.month % 12 + 1, 1, tzinfo=UTC)


def split_months(start: datetime, end: datetime) -> list[tuple[datetime, datetime]]:
    """Cut [start, end) at UTC month boundaries; the first and last piece may be partial."""
    return split_periods(start, end, 1)


def split_periods(start: datetime, end: datetime, months: int) -> list[tuple[datetime, datetime]]:
    """Cut [start, end) at UTC boundaries every `months` months counted from January (6 = half-years).

    Why aligned boundaries: a re-run with different --start/--end still cuts at the same places, so
    the replace-per-chunk delete never straddles two differently cut neighbours. `months` must divide 12.
    """
    if months < 1 or 12 % months:
        raise ValueError(f"months must divide 12, got {months}")
    pieces, current = [], start
    while current < end:
        upper = next_month(current)
        while (upper.month - 1) % months:
            upper = next_month(upper)
        upper = min(end, upper)
        pieces.append((current, upper))
        current = upper
    return pieces


# --- raw files ------------------------------------------------------------------------------------


def unique_raw_path(build: Callable[[datetime], Path], fetched_at: datetime) -> tuple[Path, datetime]:
    """Return (path, fetch time) for a raw file that does not exist yet.

    Why: the fetch time is in the file name so a re-run never overwrites; but the Windows clock ticks
    in ~15 ms steps, so two fetches can share a time. The time moves on by a microsecond until free.
    """
    path = build(fetched_at)
    while path.exists():
        fetched_at += timedelta(microseconds=1)
        path = build(fetched_at)
    return path, fetched_at


def relative_path(path: Path) -> str:
    """Path relative to the repo root with forward slashes (what `source_file` stores)."""
    try:
        return path.relative_to(REPO_ROOT).as_posix()
    except ValueError:
        return path.as_posix()


# --- write ----------------------------------------------------------------------------------------


def replace_rows(
    conn: Connection,
    rows: pd.DataFrame,
    chunk: BaseChunk,
    source_file: str,
    table: str,
    columns: Sequence[str],
    scope: Mapping[str, str] | None = None,
    loaded_at: datetime | None = None,
) -> int:
    """Replace one chunk's rows with `rows`; return rows written.

    The delete covers the chunk's zone, area and time range, plus every column=value in `scope`
    (e.g. measure and psr_type for quantities), so a loader that fills several series per area never
    deletes a neighbour series. Delete-then-insert on the caller's transaction: a re-run must never
    duplicate rows, and a changed answer must not leave stale ones. An EMPTY `rows` deletes nothing
    (returns 0): a transient empty answer must not wipe good data. The caller owns the transaction.
    `table` is a parameter so tests can aim it at a temp table; table and scope names are validated.
    """
    if not _TABLE_NAME.match(table):
        raise ValueError(f"Refusing unsafe table name {table!r}")
    scope = dict(scope or {})
    for name in scope:
        if not _COLUMN_NAME.match(name):
            raise ValueError(f"Refusing unsafe column name {name!r}")
    if rows.empty:
        return 0
    out = rows.copy()
    out["zone_id"], out["area"], out["source_file"] = chunk.zone_id, chunk.area, source_file
    out["loaded_at"] = (loaded_at or datetime.now(UTC)).isoformat()
    extra = "".join(f" AND {name} = %s" for name in scope)
    conn.exec_driver_sql(
        f"DELETE FROM {table} WHERE zone_id = %s AND area = %s AND utc_timestamp >= %s AND utc_timestamp < %s{extra}",
        (chunk.zone_id, chunk.area, chunk.start, chunk.end, *scope.values()),
    )
    buf = io.StringIO()
    out[list(columns)].to_csv(buf, index=False, header=False)
    buf.seek(0)
    with conn.connection.cursor() as cur:  # same DBAPI connection, so same transaction and temp tables
        cur.copy_expert(f"COPY {table} ({', '.join(columns)}) FROM STDIN WITH (FORMAT csv)", buf)
    return len(out)


# --- reports --------------------------------------------------------------------------------------


@dataclass
class BaseChunkReport:
    """What happened to one chunk, for the log line and the final summary."""

    chunk: BaseChunk
    status: str  # ok | empty | failed
    rows: int = 0
    resolutions: str = "-"
    first: datetime | None = None
    last: datetime | None = None
    missing: int = 0
    detail: str = "-"  # currencies for prices, units for quantities
    n_series: int = 0
    message: str = ""
    revised_values: int | None = None  # stored values that changed (same key, new value); None = the no-shrink guard was not used
    detail_label: ClassVar[str] = "detail"

    def line(self) -> str:
        span = f"{self.first:%Y-%m-%dT%H:%MZ}..{self.last:%Y-%m-%dT%H:%MZ}" if self.first is not None else "-"
        line = (
            f"{self.chunk.area:8s} {self.chunk.month} {self.status:6s} rows={self.rows} res={self.resolutions} "
            f"series={self.n_series} missing={self.missing} {self.detail_label}={self.detail} {span}"
        )
        if self.revised_values is not None:
            line += f" revised_values={self.revised_values}"
        return f"{line} {self.message}".rstrip()


def summarize(reports: Sequence[BaseChunkReport]) -> list[str]:
    """One summary line per area: chunks by status and total rows."""
    lines = []
    for area in dict.fromkeys(r.chunk.area for r in reports):
        mine = [r for r in reports if r.chunk.area == area]
        counts = {s: sum(r.status == s for r in mine) for s in ("ok", "empty", "failed")}
        lines.append(
            f"{area:8s} chunks={len(mine)} ok={counts['ok']} empty={counts['empty']} failed={counts['failed']} "
            f"rows={sum(r.rows for r in mine)}"
        )
    return lines


# --- command line ---------------------------------------------------------------------------------


def parse_bound(value: str) -> datetime:
    """Accept 'YYYY-MM-DD' (UTC midnight) or the strict ISO form '2020-09-30T22:00:00Z'."""
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        return datetime.strptime(value, "%Y-%m-%d").replace(tzinfo=UTC)
    return parse_utc(value)
