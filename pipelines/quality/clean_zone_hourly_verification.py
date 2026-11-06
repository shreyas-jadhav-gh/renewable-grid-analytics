"""Read-only known-answer checks and NULL/filled counts for clean.zone_hourly.

Run: python -m pipelines.quality.clean_zone_hourly_verification
Nothing is written. Exit code 0 if every check passes, 1 otherwise.

NULLs are split per zone and column into three classes (the zone's timeline runs from its start to the newest hour any
series has):
  leading   before the column's first value (the source has not started yet)
  interior  between its first and last value (a real gap: longer than 2 h, or not fillable)
  trailing  after its last value (not yet published)
"""

from __future__ import annotations

import logging
import sys
from collections.abc import Callable
from dataclasses import dataclass

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from pipelines.common import db
from pipelines.common.config import ZonesConfig, load_zones
from pipelines.processing.hourly_rules import VALUE_COLUMNS

logger = logging.getLogger(__name__)

HOUR_SQL = "TIMESTAMPTZ '2019-07-15 10:00+00'"


@dataclass(frozen=True)
class Check:
    name: str
    ok: bool
    detail: str


def scalar(engine: Engine, sql: str, **params: object):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).scalar()


def within(name: str, got: float | None, want: float, tol: float) -> Check:
    ok = got is not None and abs(got - want) <= tol
    return Check(name, ok, f"got {got}, expected {want} (tolerance {tol})")


def row_count_checks(engine: Engine, cfg: ZonesConfig) -> list[Check]:
    """Rows per zone = hours from the zone start to its newest hour, with no duplicates and no holes."""
    with engine.connect() as conn:
        rows = conn.execute(text("SELECT zone_id, count(*), min(utc_timestamp), max(utc_timestamp) FROM clean.zone_hourly GROUP BY 1")).all()
    found = {r[0]: r for r in rows}
    out = []
    for zone in cfg.zones:
        if zone.id not in found:
            out.append(Check(f"rows {zone.id}", False, "no rows"))
            continue
        _, n, first, last = found[zone.id]
        expected = int((last - first).total_seconds() // 3600) + 1
        out.append(Check(f"rows {zone.id}", n == expected and first == zone.start,
                         f"{n} rows, expected {expected} ({first:%Y-%m-%d %H:%M} to {last:%Y-%m-%d %H:%M} UTC)"))
    return out


def known_answers(engine: Engine) -> list[Check]:
    row = f"zone_id = %s AND utc_timestamp = {HOUR_SQL}"
    def one(zone: str, column: str) -> float | None:
        with engine.connect() as conn:
            return conn.exec_driver_sql(f"SELECT {column} FROM clean.zone_hourly WHERE {row}", (zone,)).scalar()

    checks = [
        within("2019-07-15 10:00 DK_1 price", one("DK_1", "price_eur_mwh"), 39.02, 0.005),
        within("2019-07-15 10:00 DK_1 load", one("DK_1", "load_actual_mw"), 2505.29, 0.005),
        within("2019-07-15 10:00 DK_1 total wind", one("DK_1", "wind_total_actual_mw"), 793.33, 1.0),
        within("2019-07-15 10:00 IT_NORD solar", one("IT_NORD", "solar_actual_mw"), 928.0, 1.0),
    ]
    # German prices come from the API for the whole period; the area changes at the split.
    leading = scalar(engine, "SELECT count(*) FROM clean.zone_hourly WHERE zone_id = 'DE' AND utc_timestamp >= '2015-01-01 00:00+00' "
                             "AND utc_timestamp <= '2015-01-04 22:00+00' AND price_eur_mwh IS NULL AND NOT price_eur_mwh_filled")
    checks.append(Check("DE price 2015-01-01 00:00..2015-01-04 22:00 NULL and not filled", leading == 95, f"{leading} of 95 hours"))
    split = scalar(engine, "SELECT price_area || ' ' || (price_eur_mwh IS NOT NULL)::text FROM clean.zone_hourly WHERE zone_id = 'DE' "
                           "AND utc_timestamp = '2018-09-30 22:00+00'")
    checks.append(Check("DE price at 2018-09-30 22:00 present, area DE_LU", split == "DE_LU true", str(split)))
    # October 2025 DE: clean hourly price against the plain SQL hourly average of the raw quarter-hours (complete hours only).
    diff = scalar(engine, """
        WITH raw_h AS (
            SELECT date_trunc('hour', utc_timestamp) AS h, avg(value) AS v, sum(resolution_minutes) AS minutes
            FROM raw.entsoe_day_ahead_prices WHERE zone_id = 'DE' AND utc_timestamp >= '2025-10-01 00:00+00' AND utc_timestamp < '2025-11-01 00:00+00'
            GROUP BY 1)
        SELECT max(abs(c.price_eur_mwh - r.v)) || ' / ' || count(*) FROM clean.zone_hourly c JOIN raw_h r ON r.h = c.utc_timestamp
        WHERE c.zone_id = 'DE' AND r.minutes = 60""")
    max_diff, n = (diff or "nan / 0").split(" / ")
    checks.append(Check("DE price October 2025 = SQL hourly average", float(max_diff) < 1e-9 and int(n) == 744, f"max diff {max_diff} over {n} hours"))
    # Weather alignment: preceding-hour radiation at T equals the mean of the 3 raw points at T+1h.
    clean_sw = one("DE", "shortwave_radiation_wm2")
    raw_sw = scalar(engine, f"SELECT avg(value) FROM raw.weather_hourly WHERE zone_id = 'DE' AND variable = 'shortwave_radiation' "
                            f"AND utc_timestamp = {HOUR_SQL} + interval '1 hour'")
    checks.append(Check("DE shortwave 2019-07-15 10:00 = mean of 3 raw at 11:00",
                        clean_sw is not None and raw_sw is not None and abs(clean_sw - raw_sw) < 1e-9, f"clean {clean_sw}, raw mean {raw_sw}"))
    return checks


def null_classes(engine: Engine) -> pd.DataFrame:
    """NULL counts per zone and column split into leading / interior / trailing, plus the number of filled hours."""
    parts = []
    for col in VALUE_COLUMNS:
        parts.append(f"""
            SELECT zone_id, '{col}' AS col,
                   count(*) FILTER (WHERE {col} IS NULL AND utc_timestamp < f) AS leading,
                   count(*) FILTER (WHERE {col} IS NULL AND utc_timestamp > l) AS trailing,
                   count(*) FILTER (WHERE {col} IS NULL AND utc_timestamp BETWEEN f AND l) AS interior,
                   count(*) FILTER (WHERE {col}_filled) AS filled,
                   count(*) FILTER (WHERE {col}_filled AND {col} IS NULL) AS filled_but_null
            FROM (SELECT *, min(utc_timestamp) FILTER (WHERE {col} IS NOT NULL) OVER (PARTITION BY zone_id) AS f,
                            max(utc_timestamp) FILTER (WHERE {col} IS NOT NULL) OVER (PARTITION BY zone_id) AS l
                  FROM clean.zone_hourly) t
            GROUP BY zone_id""")
    sql = " UNION ALL ".join(parts)
    with engine.connect() as conn:
        frame = pd.read_sql(text(sql), conn)
    # a column with no value at all in a zone: f and l are NULL, so everything counts as neither; show it as leading
    return frame.sort_values(["zone_id", "col"]).reset_index(drop=True)


def structure_checks(engine: Engine) -> list[Check]:
    nulls = scalar(engine, "SELECT count(*) FROM clean.zone_hourly WHERE price_source IS NULL OR price_area IS NULL")
    tz = scalar(engine, "SELECT data_type FROM information_schema.columns WHERE table_schema = 'clean' AND table_name = 'zone_hourly' AND column_name = 'utc_timestamp'")
    return [Check("price_source / price_area never NULL", nulls == 0, f"{nulls} rows"),
            Check("utc_timestamp is timestamptz", tz == "timestamp with time zone", str(tz))]


def build_report(engine: Engine, cfg: ZonesConfig) -> tuple[list[str], bool]:
    checks = row_count_checks(engine, cfg) + known_answers(engine) + structure_checks(engine)
    lines = ["Known-answer checks"]
    lines += [f"  {'PASS' if c.ok else 'FAIL'}  {c.name}: {c.detail}" for c in checks]
    classes = null_classes(engine)
    flag_problem = int(classes["filled_but_null"].sum())
    lines.append(f"  {'PASS' if flag_problem == 0 else 'FAIL'}  no filled flag on a NULL value: {flag_problem} cases")
    ok = all(c.ok for c in checks) and flag_problem == 0
    lines += ["", "NULLs per column: leading / interior / trailing, and filled hours (only columns with any of these)"]
    shown = classes[(classes[["leading", "interior", "trailing", "filled"]] > 0).any(axis=1)]
    lines.append(shown.drop(columns="filled_but_null").to_string(index=False))
    return lines, ok


def main(argv: list[str] | None = None, report: Callable[[str], None] = print) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    engine = db.get_engine()
    try:
        lines, ok = build_report(engine, load_zones())
    finally:
        engine.dispose()
    for line in lines:
        report(line)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
