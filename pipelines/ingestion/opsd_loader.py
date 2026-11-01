"""OPSD loader: copy the configured OPSD hourly columns into one long raw table.

Why: the raw layer must hold OPSD values exactly as published, so every later step (quality checks,
API overlap check, Spark cleaning) can be traced back to the source. This module therefore only
selects (exact columns from config), cuts to each zone's time range, reshapes to long format and
skips empty cells. It never fills, rounds or cleans.

Two steps: `extract_long` (pure, no database) and `replace_rows` (database write). Run from the repo
root with:  python -m pipelines.ingestion.opsd_loader [--csv PATH] [--zones PATH]
"""

from __future__ import annotations

import argparse
import io
import logging
import re
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
from sqlalchemy.engine import Connection

from pipelines.common import db
from pipelines.common.config import DEFAULT_ZONES_PATH, Zone, ZonesConfig, load_zones

logger = logging.getLogger(__name__)

TIME_COLUMN = "utc_timestamp"
LONG_COLUMNS = ["utc_timestamp", "zone_id", "measure", "value", "source_column"]
TARGET_TABLE = "raw.opsd_hourly"
DDL_PATH = Path(__file__).resolve().parents[2] / "sql" / "002_raw_opsd.sql"
REPO_ROOT = DEFAULT_ZONES_PATH.parents[1]

# The table name is placed into SQL text (identifiers cannot be bound parameters), so only plain
# `name` or `schema.name` is accepted.
_TABLE_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$")


def _needed_columns(cfg: ZonesConfig) -> list[str]:
    """Every OPSD column named in the config, sorted and de-duplicated."""
    return sorted({col for z in cfg.zones for col in z.opsd_measures.values()})


def _check_header(csv_path: Path, needed: list[str]) -> None:
    """Fail loudly if the CSV lacks the time column or any configured column.

    Why: matching is by exact name only. A renamed or mistyped column must stop the load, because
    silently skipping it would leave a hole in the raw layer that looks like missing data.
    """
    header = set(pd.read_csv(csv_path, nrows=0).columns)
    missing = [c for c in [TIME_COLUMN, *needed] if c not in header]
    if missing:
        raise ValueError(f"{csv_path.name} has no column(s) {missing}; check opsd_measures in zones.yaml")


def _read_wide(csv_path: Path, needed: list[str]) -> pd.DataFrame:
    """Read only the needed columns, with a timezone-aware UTC time column."""
    df = pd.read_csv(csv_path, usecols=[TIME_COLUMN, *needed], parse_dates=[TIME_COLUMN])
    if not isinstance(df[TIME_COLUMN].dtype, pd.DatetimeTZDtype):
        raise ValueError(f"{TIME_COLUMN} must carry a UTC marker (Z or offset); got {df[TIME_COLUMN].dtype}")
    df[TIME_COLUMN] = df[TIME_COLUMN].dt.tz_convert("UTC")
    if df[TIME_COLUMN].duplicated().any():
        raise ValueError(f"{TIME_COLUMN} has duplicate hours; refusing to load")
    return df


def _zone_mask(df: pd.DataFrame, zone: Zone, last_complete_utc: pd.Timestamp) -> pd.Series:
    """Rows inside the zone's range: start <= t <= opsd_last_complete_utc, and t < zone end if set."""
    t = df[TIME_COLUMN]
    mask = (t >= zone.start) & (t <= last_complete_utc)
    if zone.end is not None:
        mask &= t < zone.end
    return mask


def extract_long(csv_path: Path | str, cfg: ZonesConfig) -> pd.DataFrame:
    """Return the OPSD series from the config as a long table (LONG_COLUMNS), values untouched.

    Empty cells are skipped (no row). A configured column that yields no rows logs a WARNING.
    """
    csv_path = Path(csv_path)
    needed = _needed_columns(cfg)
    _check_header(csv_path, needed)
    wide = _read_wide(csv_path, needed)
    last_complete = pd.Timestamp(cfg.global_.opsd_last_complete_utc)

    parts: list[pd.DataFrame] = []
    for zone in cfg.zones:
        in_range = wide.loc[_zone_mask(wide, zone, last_complete)]
        for measure, column in zone.opsd_measures.items():
            part = in_range[[TIME_COLUMN, column]].dropna(subset=[column])
            part = part.rename(columns={column: "value"})
            part["zone_id"] = zone.id
            part["measure"] = measure
            part["source_column"] = column
            if part.empty:
                logger.warning("%s %s (%s): 0 rows after the time cut-off", zone.id, measure, column)
            else:
                logger.info(
                    "%s %s (%s): %d rows, %s to %s",
                    zone.id, measure, column, len(part),
                    part[TIME_COLUMN].iloc[0].strftime("%Y-%m-%d %H:%M"),
                    part[TIME_COLUMN].iloc[-1].strftime("%Y-%m-%d %H:%M"),
                )
            parts.append(part[LONG_COLUMNS])

    if not parts:
        return pd.DataFrame(columns=LONG_COLUMNS)
    return pd.concat(parts, ignore_index=True)


def configured_pairs(cfg: ZonesConfig) -> list[tuple[str, str]]:
    """Every (zone_id, measure) the config says we load, whether or not it yields rows today."""
    return [(z.id, m) for z in cfg.zones for m in z.opsd_measures]


def replace_rows(
    conn: Connection,
    df: pd.DataFrame,
    pairs: list[tuple[str, str]],
    table: str = TARGET_TABLE,
    loaded_at: datetime | None = None,
) -> int:
    """Replace the rows of the given (zone_id, measure) pairs with `df`; return rows written.

    Why delete-then-insert on the caller's connection: re-running must never duplicate rows, and a
    series that now has fewer (or no) rows must lose its stale ones too, which an upsert would keep.
    The caller owns the transaction, so all series succeed or fail together. `table` is a parameter
    so tests can aim it at a temp table and never touch the real one.
    """
    if not _TABLE_NAME.match(table):
        raise ValueError(f"Refusing unsafe table name {table!r}")
    loaded_at = loaded_at or datetime.now(UTC)
    for zone_id, measure in pairs:
        conn.exec_driver_sql(f"DELETE FROM {table} WHERE zone_id = %s AND measure = %s", (zone_id, measure))
    if df.empty:
        return 0
    out = df[LONG_COLUMNS].copy()
    out["loaded_at"] = loaded_at.isoformat()
    buf = io.StringIO()
    out.to_csv(buf, index=False, header=False)  # floats are written with their shortest exact repr
    buf.seek(0)
    cols = ", ".join([*LONG_COLUMNS, "loaded_at"])
    with conn.connection.cursor() as cur:  # same DBAPI connection, so same transaction and temp tables
        cur.copy_expert(f"COPY {table} ({cols}) FROM STDIN WITH (FORMAT csv)", buf)
    return len(out)


def run(csv_path: Path, cfg: ZonesConfig) -> int:
    """Create the table if needed, then extract and replace all rows in one transaction."""
    db.apply_sql_file(DDL_PATH)
    df = extract_long(csv_path, cfg)
    engine = db.get_engine()
    try:
        with engine.begin() as conn:
            written = replace_rows(conn, df, configured_pairs(cfg))
    finally:
        engine.dispose()
    logger.info("Loaded %d rows into %s", written, TARGET_TABLE)
    return written


def main(argv: list[str] | None = None) -> None:
    """Command line entry point."""
    parser = argparse.ArgumentParser(description="Load OPSD hourly series into raw.opsd_hourly.")
    parser.add_argument("--csv", type=Path, help="OPSD CSV (default: global.opsd_csv_path in zones.yaml)")
    parser.add_argument("--zones", type=Path, help="zones.yaml (default: config/zones.yaml)")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    cfg = load_zones(args.zones)
    csv_path = args.csv or (REPO_ROOT / cfg.global_.opsd_csv_path)
    run(csv_path, cfg)


if __name__ == "__main__":
    main()
