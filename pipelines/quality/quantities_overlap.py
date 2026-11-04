"""Checks on raw.entsoe_quantities: API vs OPSD overlap, gaps, and a token scan of the raw files.

Command line:  python -m pipelines.quality.quantities_overlap [--window START END ...] [--monthly-gaps START END] [--no-window-gaps] [--no-token-scan]

Read-only: it reads raw.entsoe_quantities, raw.opsd_hourly and data/raw/entsoe, and changes nothing. The
API's 15-minute values are averaged to hourly HERE, for the comparison only; the raw table stays native.
Differences are reported, never corrected (OPSD validates the API; it does not replace it).
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import text
from sqlalchemy.engine import Connection

from pipelines.common import db
from pipelines.common.config import Zone, ZonesConfig, load_zones
from pipelines.ingestion.entsoe_client import TOKEN_ENV_VAR
from pipelines.ingestion.entsoe_common import REPO_ROOT, parse_bound

logger = logging.getLogger(__name__)

RAW_ROOT = REPO_ROOT / "data" / "raw" / "entsoe"
ACTUAL_MEASURES = ("load_actual", "generation_actual")
EXACT_TOLERANCE_MW = 1.0  # "within 1 MW" counts as an exact match (OPSD rounds, the API has decimals)


# --- hourly means ---------------------------------------------------------------------------------


def hourly_means(rows: pd.DataFrame) -> pd.Series:
    """Mean per UTC hour of one series' rows, keeping only complete hours; index = hour start (UTC).

    Why: OPSD is hourly and the API is 15 or 60 minutes. An hour with fewer intervals than its
    resolution implies (a gap inside the hour) is dropped instead of averaged over what is left, so a
    partial hour can never pass as a match. `rows` needs utc_timestamp, resolution_minutes, value.
    """
    if rows.empty:
        return pd.Series(dtype="float64", index=pd.DatetimeIndex([], tz="UTC"))
    frame = rows.assign(hour=rows["utc_timestamp"].dt.floor("h"))
    grouped = frame.groupby("hour")
    need = 60 // grouped["resolution_minutes"].max()
    complete = (grouped.size() == need) & (grouped["resolution_minutes"].min() == grouped["resolution_minutes"].max())
    return grouped["value"].mean()[complete].rename("value")


def api_series(quantities: pd.DataFrame, zone_id: str, measure: str, psr_types: tuple[str, ...]) -> pd.Series:
    """Hourly API series for one zone: load, or the sum of the given production types per hour.

    A production type with no rows at all for the zone (e.g. no offshore wind) counts as absent, not as
    zero. If a type is present somewhere but missing in an hour, that hour is left out (NaN), because the
    sum would be too low.
    """
    part = quantities[(quantities["zone_id"] == zone_id) & (quantities["measure"] == measure)]
    if measure == "load_actual":
        return hourly_means(part[part["psr_type"] == "-"])
    by_type = {psr: hourly_means(part[part["psr_type"] == psr]) for psr in psr_types}
    present = {psr: s for psr, s in by_type.items() if not s.empty}
    if not present:
        return hourly_means(part.iloc[0:0])
    return pd.concat(present, axis=1).sum(axis=1, min_count=len(present))


# --- comparison with OPSD -------------------------------------------------------------------------


@dataclass(frozen=True)
class Comparison:
    """API vs OPSD for one zone and quantity over one window."""

    zone: str
    quantity: str  # load | solar | wind
    api_types: str  # what was summed on the API side
    opsd_hours: int
    api_hours: int
    matched: int
    coverage: float  # matched / opsd_hours
    within_1mw: float  # share of matched hours with |API - OPSD| <= 1 MW
    mean_abs_diff: float
    max_abs_diff: float
    ratio_of_means: float  # API mean / OPSD mean over matched hours
    mean_hourly_ratio: float  # mean of API/OPSD per hour, hours with OPSD > 0

    def line(self) -> str:
        return (
            f"{self.zone:8s} {self.quantity:6s} api={self.api_types:8s} opsd_h={self.opsd_hours:4d} api_h={self.api_hours:4d} "
            f"matched={self.matched:4d} coverage={self.coverage:6.1%} within1MW={self.within_1mw:6.1%} "
            f"meanAbs={self.mean_abs_diff:9.2f} maxAbs={self.max_abs_diff:9.2f} ratio(means)={self.ratio_of_means:.4f} "
            f"ratio(hourly)={self.mean_hourly_ratio:.4f}"
        )


def compare(zone: str, quantity: str, api_types: str, opsd: pd.Series, api: pd.Series) -> Comparison:
    """Compare two hourly series on the hours both have (OPSD hours with a value vs complete API hours)."""
    joined = pd.concat([opsd.rename("opsd"), api.rename("api")], axis=1, join="inner").dropna()
    nan = float("nan")
    if joined.empty:
        return Comparison(zone, quantity, api_types, len(opsd), len(api), 0, 0.0, nan, nan, nan, nan, nan)
    diff = (joined["api"] - joined["opsd"]).abs()
    positive = joined[joined["opsd"] > 0]
    return Comparison(
        zone,
        quantity,
        api_types,
        len(opsd),
        len(api),
        len(joined),
        len(joined) / len(opsd) if len(opsd) else 0.0,
        float((diff <= EXACT_TOLERANCE_MW).mean()),
        float(diff.mean()),
        float(diff.max()),
        float(joined["api"].sum() / joined["opsd"].sum()) if joined["opsd"].sum() else nan,
        float((positive["api"] / positive["opsd"]).mean()) if len(positive) else nan,
    )


def wind_types(zone: Zone) -> tuple[str, ...]:
    """Production types that make up the OPSD wind column of this zone (onshore-only columns say so in their name)."""
    column = zone.opsd_measures.get("wind_generation", "")
    return ("B19",) if "onshore" in column else ("B18", "B19")


def zone_comparisons(zone: Zone, quantities: pd.DataFrame, opsd: pd.DataFrame) -> list[Comparison]:
    """All OPSD-comparable quantities of one zone: load, solar and wind, where OPSD has the column."""
    plan = [
        ("load", "load_actual", "load_actual", ()),
        ("solar", "solar_generation", "generation_actual", ("B16",)),
        ("wind", "wind_generation", "generation_actual", wind_types(zone)),
    ]
    results = []
    for quantity, opsd_measure, api_measure, types in plan:
        if opsd_measure not in zone.opsd_measures:
            continue
        mine = opsd[(opsd["zone_id"] == zone.id) & (opsd["measure"] == opsd_measure)]
        series = pd.Series(mine["value"].to_numpy(), index=pd.DatetimeIndex(mine["utc_timestamp"]), dtype="float64")
        results.append(compare(zone.id, quantity, "+".join(types) or "load", series, api_series(quantities, zone.id, api_measure, types)))
    return results


# --- gaps -----------------------------------------------------------------------------------------


@dataclass(frozen=True)
class GapRow:
    """Coverage of one series in one window: expected vs present timestamps and the longest hole."""

    zone: str
    measure: str
    psr_type: str
    resolution: int
    expected: int
    present: int
    missing: int
    longest_gap_hours: float

    def line(self) -> str:
        flag = "" if self.missing == 0 else "  <-- gaps"
        return (
            f"{self.zone:8s} {self.measure:24s} {self.psr_type:3s} res={self.resolution:2d} expected_slots={self.expected:5d} "
            f"present_slots={self.present:5d} missing_slots={self.missing:4d} longest_gap={self.longest_gap_hours:6.2f}h{flag}"
        )


def gap_report(rows: pd.DataFrame, start: datetime, end: datetime) -> list[GapRow]:
    """For each series (zone, measure, psr_type) in [start, end): expected vs present timestamps, longest hole.

    The expected count uses the series' own (most common) resolution. A series with no rows in the
    window is not listed here; `missing_series` names those. Gaps are reported, never filled.
    """
    window = rows[(rows["utc_timestamp"] >= pd.Timestamp(start)) & (rows["utc_timestamp"] < pd.Timestamp(end))]
    out = []
    for (zone, measure, psr), part in window.groupby(["zone_id", "measure", "psr_type"], sort=True):
        res = int(part["resolution_minutes"].mode().iloc[0])
        step = pd.Timedelta(minutes=res)
        expected = int((pd.Timestamp(end) - pd.Timestamp(start)) // step)
        stamps = pd.DatetimeIndex(sorted(part["utc_timestamp"].unique()))
        present = len(stamps)
        longest = 0.0
        if present:
            holes = [(stamps[0] - pd.Timestamp(start)) // step]
            holes += [int((b - a) // step) - 1 for a, b in zip(stamps, stamps[1:])]
            holes.append((pd.Timestamp(end) - stamps[-1]) // step - 1)
            longest = max(holes) * res / 60
        out.append(GapRow(zone, measure, psr, res, expected, present, max(expected - present, 0), longest))
    return out


@dataclass(frozen=True)
class Coverage:
    """Whole-range coverage of one series: where it starts, what is missing (in slots and in hours), and when.

    Why two units: a "slot" is one timestamp of the series' own resolution (an hour at 60 minutes, a quarter-hour
    at 15), so slot counts from 15-minute series are not hours. `missing_hours` counts distinct UTC hours with no
    row at all; `partial_hours` counts hours that have some rows but lack at least one slot.
    """

    zone: str
    measure: str
    psr_type: str
    resolutions: str  # e.g. '60' or '60/15' when the series changes resolution
    first: pd.Timestamp
    last: pd.Timestamp
    present: int  # slots with a row
    missing_slots: int  # slots with no row, all resolutions together
    missing_by_resolution: dict[int, int]  # resolution in minutes -> missing slots of that resolution
    missing_hours: int  # distinct UTC hours with no row at all
    partial_hours: int  # distinct UTC hours with some rows but not all slots
    holes: int
    longest_gap_hours: float
    gap_months: dict[str, int]  # 'YYYY-MM' -> missing slots in that month

    def line(self, max_months: int = 10) -> str:
        worst = sorted(self.gap_months.items(), key=lambda kv: (-kv[1], kv[0]))[:max_months]
        more = len(self.gap_months) - len(worst)
        months = ", ".join(f"{m}:{n}" for m, n in sorted(worst)) + (f" (+{more} more months)" if more > 0 else "")
        flag = f"  gap months (slots): {months}" if self.gap_months else ""
        by_res = ", ".join(f"{n} x {r}-min" for r, n in sorted(self.missing_by_resolution.items(), reverse=True)) or "0"
        return (
            f"{self.zone:8s} {self.measure:24s} {self.psr_type:3s} res={self.resolutions:5s} {self.first:%Y-%m-%d}..{self.last:%Y-%m-%d} "
            f"present_slots={self.present:7d} missing_hours={self.missing_hours:5d} partial_hours={self.partial_hours:4d} "
            f"missing_slots={self.missing_slots:5d} ({by_res}) holes={self.holes:3d} longest={self.longest_gap_hours:7.2f}h{flag}"
        )


def series_coverage(rows: pd.DataFrame, end: datetime) -> list[Coverage]:
    """Per series (zone, measure, psr_type): holes between consecutive timestamps, from the series' first row to `end`.

    Why holes and not 'expected per month': some series change resolution (IT_NORD and NO_2 generation go
    from hourly to 15-minute), so each row's own step says how far the next timestamp should be. A series
    that starts late is not blamed for the months before its first row. Missing slots are attributed to the
    months they fall in, and also counted as distinct UTC hours (wholly missing vs partly missing). Nothing is filled.
    """
    out = []
    for (zone, measure, psr), part in rows.groupby(["zone_id", "measure", "psr_type"], sort=True):
        part = part.drop_duplicates("utc_timestamp").sort_values("utc_timestamp")
        stamps = part["utc_timestamp"].reset_index(drop=True)
        steps = pd.to_timedelta(part["resolution_minutes"].to_numpy(), unit="min")
        gap_months: dict[str, int] = {}
        by_res: dict[int, int] = {}
        missing_stamps: list[pd.Timestamp] = []
        holes, missing, longest = 0, 0, 0
        nxt = list(stamps.iloc[1:]) + [pd.Timestamp(end)]
        for i, (a, b, step) in enumerate(zip(stamps, nxt, steps)):
            n = (b - a) // step - 1 if i < len(stamps) - 1 else max((b - a) // step - 1, 0)
            if n > 0:
                holes += 1
                missing += n
                longest = max(longest, n * step.total_seconds() / 3600)
                by_res[int(step.total_seconds() // 60)] = by_res.get(int(step.total_seconds() // 60), 0) + n
                for stamp in pd.date_range(a + step, periods=n, freq=step):
                    missing_stamps.append(stamp)
                    key = f"{stamp:%Y-%m}"
                    gap_months[key] = gap_months.get(key, 0) + 1
        missing_hour_set = {stamp.floor("h") for stamp in missing_stamps}
        present_hour_set = set(stamps.dt.floor("h"))
        wholly = len(missing_hour_set - present_hour_set)
        partial = len(missing_hour_set & present_hour_set)
        res = "/".join(str(r) for r in sorted(part["resolution_minutes"].unique(), reverse=True))
        out.append(Coverage(zone, measure, psr, res, stamps.iloc[0], stamps.iloc[-1], len(stamps), missing, by_res, wholly, partial, holes, longest, gap_months))
    return out


def missing_series(rows: pd.DataFrame, cfg: ZonesConfig, start: datetime, end: datetime) -> list[str]:
    """Series we would expect from zones.yaml that have no rows at all in the window (e.g. IT_NORD offshore wind)."""
    window = rows[(rows["utc_timestamp"] >= pd.Timestamp(start)) & (rows["utc_timestamp"] < pd.Timestamp(end))]
    have = set(zip(window["zone_id"], window["measure"], window["psr_type"]))
    gone = []
    for zone in cfg.zones:
        if not zone.api:
            continue
        for measure in ("load_actual", "load_forecast_da"):
            if (zone.id, measure, "-") not in have:
                gone.append(f"{zone.id} {measure}")
        for measure in ("generation_actual", "generation_forecast_da"):
            gone += [f"{zone.id} {measure} {psr}" for psr in zone.psr_types if (zone.id, measure, psr) not in have]
    return gone


# --- token scan -----------------------------------------------------------------------------------


def scan_for_token(root: Path, token: str) -> tuple[int, int, int]:
    """Count raw files under `root` that contain the token value or the text 'securityToken'.

    Returns (files scanned, files with the token value, files with 'securityToken'). Counts only: the
    token and the file contents are never printed. Raw responses should hold neither, because the token
    travels in the request URL, not in the answer.
    """
    needle, marker = token.encode(), b"securitytoken"
    scanned = with_token = with_marker = 0
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        scanned += 1
        data = path.read_bytes()
        with_token += needle in data
        with_marker += marker in data.lower()
    return scanned, with_token, with_marker


# --- command line ---------------------------------------------------------------------------------


def load_frames(conn: Connection, start: datetime, end: datetime, with_opsd: bool = True) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Read the API rows and (unless `with_opsd` is False) the OPSD rows of the window (read-only)."""
    quantities = pd.read_sql(
        text(
            "SELECT zone_id, area, measure, psr_type, utc_timestamp, resolution_minutes, value FROM raw.entsoe_quantities "
            "WHERE utc_timestamp >= :a AND utc_timestamp < :b"
        ),
        conn,
        params={"a": start, "b": end},
    )
    opsd = pd.DataFrame({"zone_id": [], "measure": [], "utc_timestamp": [], "value": []})
    if with_opsd:
        opsd = pd.read_sql(
            text(
                "SELECT zone_id, measure, utc_timestamp, value FROM raw.opsd_hourly "
                "WHERE measure <> 'price_day_ahead' AND utc_timestamp >= :a AND utc_timestamp < :b"
            ),
            conn,
            params={"a": start, "b": end},
        )
    for frame in (quantities, opsd):
        frame["utc_timestamp"] = pd.to_datetime(frame["utc_timestamp"], utc=True)
    return quantities, opsd


def main(argv: list[str] | None = None) -> int:
    """Print the overlap comparison, the gap check and the token scan; return 0 (it reports, it does not judge)."""
    parser = argparse.ArgumentParser(description="Verify raw.entsoe_quantities against OPSD, check gaps, scan raw files for the token.")
    parser.add_argument("--window", nargs=2, action="append", type=parse_bound, metavar=("START", "END"), default=[])
    parser.add_argument("--no-window-gaps", action="store_true", help="skip the per-window gap lines (use --monthly-gaps instead)")
    parser.add_argument("--monthly-gaps", nargs=2, type=parse_bound, metavar=("START", "END"), help="whole-range coverage per series, gaps by month")
    parser.add_argument("--no-token-scan", action="store_true")
    args = parser.parse_args(argv)
    if not args.window and not args.monthly_gaps and args.no_token_scan:
        parser.error("nothing to do: give --window and/or --monthly-gaps, or leave the token scan on")
    logging.basicConfig(level=logging.INFO, format="%(message)s")

    cfg = load_zones()
    engine = db.get_engine()
    try:
        with engine.connect() as conn:
            for start, end in args.window:
                quantities, opsd = load_frames(conn, start, end)
                logger.info("\n=== window %s .. %s : API vs OPSD (actuals; API averaged to hourly here only) ===", f"{start:%Y-%m-%d}", f"{end:%Y-%m-%d}")
                for zone in cfg.zones:
                    if zone.api:
                        for result in zone_comparisons(zone, quantities, opsd):
                            logger.info("%s", result.line())
                if not args.no_window_gaps:
                    logger.info("--- gap check, every series with rows in the window ---")
                    for row in gap_report(quantities, start, end):
                        logger.info("%s", row.line())
                    absent = missing_series(quantities, cfg, start, end)
                    logger.info("--- series with no rows in the window: %s", absent or "none")
            if args.monthly_gaps:
                start, end = args.monthly_gaps
                quantities, _ = load_frames(conn, start, end, with_opsd=False)
                logger.info("\n=== coverage %s .. %s : holes between consecutive timestamps, gaps by month ===", f"{start:%Y-%m-%d}", f"{end:%Y-%m-%d}")
                for row in series_coverage(quantities, end):
                    logger.info("%s", row.line())
                logger.info("--- series with no rows in the range: %s", missing_series(quantities, cfg, start, end) or "none")
    finally:
        engine.dispose()

    if not args.no_token_scan:
        load_dotenv()
        token = os.getenv(TOKEN_ENV_VAR)
        if not token:
            logger.error("Token scan skipped: %s is not set", TOKEN_ENV_VAR)
            return 1
        scanned, with_token, with_marker = scan_for_token(RAW_ROOT, token)
        logger.info("\n=== raw-file token scan under %s ===", RAW_ROOT.relative_to(REPO_ROOT).as_posix())
        logger.info("files scanned=%d  containing the token value=%d  containing 'securityToken'=%d", scanned, with_token, with_marker)
        return 1 if (with_token or with_marker) else 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
