"""Read-only known-answer checks for the analytics tables (part C).

Run: python -m pipelines.quality.analytics_verification
Nothing is written. Exit code 0 if every check passes, 1 otherwise.

What is checked
- row counts per zone equal clean.zone_hourly, and the daily / monthly / yearly tables account for exactly those hours;
- negative-price hours against the numbers of the Phase 1 report (German years, DK_1 until the end of OPSD) and against sql/queries/03;
- every local day has 23, 24 or 25 hours, and for complete local years the days add up to the real length of the year;
- the KPI negative counts equal the hourly counts minus the error-flagged hours;
- DK_1 at 2019-07-15 10:00 UTC (the known load and wind) and the residual-load / share arithmetic;
- value factors: the full yearly table, and the expected pattern for Germany (below 1 in most years, solar declining).
The result also prints the share-band sizes, the is_anomaly NULL count and an MD5 per table (without built_at) so two rebuilds
of unchanged inputs can be compared.
"""

from __future__ import annotations

import logging
import sys
from collections.abc import Callable
from datetime import datetime

import numpy as np
import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from pipelines.common import db
from pipelines.common.config import ZonesConfig, load_zones
from pipelines.ingestion.entsoe_common import REPO_ROOT
from pipelines.quality.clean_zone_hourly_verification import Check, within

logger = logging.getLogger(__name__)

QUERY_03 = REPO_ROOT / "sql" / "queries" / "03_de_lu_negative_price_hours.sql"
OPSD_END = "2020-09-30 23:00+00"  # exclusive: the last complete OPSD hour starts at 22:00 UTC
KEYS = {"zone_hourly": "zone_id, utc_timestamp", "zone_daily": "zone_id, local_date", "zone_monthly": "zone_id, local_year, local_month", "zone_yearly": "zone_id, local_year"}


def scalar(engine: Engine, sql: str, params: tuple = ()):
    with engine.connect() as conn:
        return conn.exec_driver_sql(sql, params).scalar()


def frame(engine: Engine, sql: str, params: tuple = ()) -> pd.DataFrame:
    with engine.connect() as conn:
        return pd.read_sql(text(sql) if not params else sql, conn, params=params or None)


def negative_hours(engine: Engine, zone: str, start: str, end: str) -> int:
    """Hours with a negative price in [start, end) UTC, counted on the hourly table (all hours, nothing excluded)."""
    return int(scalar(engine, "SELECT count(*) FROM analytics.zone_hourly WHERE zone_id = %s AND utc_timestamp >= %s AND utc_timestamp < %s AND is_negative", (zone, start, end)))


# --- rows and hours ---------------------------------------------------------------------------------


def row_checks(engine: Engine, cfg: ZonesConfig) -> list[Check]:
    clean = {z: int(n) for z, n in frame(engine, "SELECT zone_id, count(*) FROM clean.zone_hourly GROUP BY 1").itertuples(index=False)}
    out = []
    for name in ("zone_hourly", "zone_daily", "zone_monthly", "zone_yearly"):
        sums = {z: int(n) for z, n in frame(engine, f"SELECT zone_id, {'count(*)' if name == 'zone_hourly' else 'sum(hours_in_timeline)'} FROM analytics.{name} GROUP BY 1").itertuples(index=False)}
        out.append(Check(f"hours in analytics.{name} = clean.zone_hourly rows, per zone", sums == clean, f"{sums}" if sums != clean else f"{sum(sums.values())} hours in total"))
    return out


def day_checks(engine: Engine, cfg: ZonesConfig) -> list[Check]:
    bad = scalar(engine, "SELECT count(*) FROM analytics.zone_daily WHERE hours_in_day NOT IN (23, 24, 25) OR hours_in_timeline > hours_in_day OR hours_in_timeline < 1")
    out = [Check("every local day has 23, 24 or 25 hours, and its timeline hours fit in it", bad == 0, f"{bad} bad days")]
    for zone in cfg.zones:
        years = frame(engine, """
            SELECT y AS local_year, count(*) AS days, sum(hours_in_day) AS day_hours, sum(hours_in_timeline) AS timeline_hours,
                   make_date(y + 1, 1, 1) - make_date(y, 1, 1) AS days_in_year,
                   extract(epoch FROM (make_timestamp(y + 1, 1, 1, 0, 0, 0) AT TIME ZONE %s) - (make_timestamp(y, 1, 1, 0, 0, 0) AT TIME ZONE %s)) / 3600 AS year_hours,
                   (SELECT count(*) FROM analytics.zone_hourly h WHERE h.zone_id = %s AND h.local_year = y) AS hourly_rows
            FROM (SELECT extract(year FROM local_date)::int AS y, hours_in_day, hours_in_timeline FROM analytics.zone_daily WHERE zone_id = %s) d
            GROUP BY y ORDER BY y""", (zone.timezone, zone.timezone, zone.id, zone.id))
        full = years[years["days"] == years["days_in_year"]]
        wrong_full = full[full["day_hours"] != full["year_hours"]]
        wrong_timeline = years[years["timeline_hours"] != years["hourly_rows"]]
        out.append(Check(
            f"{zone.id}: sum of day hours = hours of the local year (complete years: {', '.join(map(str, full['local_year']))})",
            wrong_full.empty, "all equal" if wrong_full.empty else wrong_full.to_string(index=False)))
        out.append(Check(f"{zone.id}: sum of timeline hours per local year = hourly rows of that year", wrong_timeline.empty,
                         "all equal" if wrong_timeline.empty else wrong_timeline.to_string(index=False)))
    return out


# --- negative prices --------------------------------------------------------------------------------


def negative_checks(engine: Engine) -> list[Check]:
    def exact(name: str, got: int, want: int) -> Check:
        return Check(name, got == want, f"got {got}, expected {want}")

    checks = [
        exact("DE negative-price hours 2019 (UTC calendar year)", negative_hours(engine, "DE", "2019-01-01 00:00+00", "2020-01-01 00:00+00"), 211),
        exact("DE negative-price hours Jan-Sep 2020 (to 30 Sep 22:00 UTC)", negative_hours(engine, "DE", "2020-01-01 00:00+00", OPSD_END), 246),
        exact("DE negative-price hours DE_LU start to end of 2018", negative_hours(engine, "DE", "2018-09-30 22:00+00", "2019-01-01 00:00+00"), 27),
        exact("DE negative-price hours 2025 (UTC calendar year)", negative_hours(engine, "DE", "2025-01-01 00:00+00", "2026-01-01 00:00+00"), 576),
        exact("DK_1 negative-price hours 2015 to 2020-09-30 22:00 UTC", negative_hours(engine, "DK_1", "2015-01-01 00:00+00", OPSD_END), 539),
    ]
    q3 = frame(engine, QUERY_03.read_text(encoding="utf-8"))
    q3_2025 = q3.loc[q3["year"] == 2025, "negative_hours"]
    got = negative_hours(engine, "DE", "2025-01-01 00:00+00", "2026-01-01 00:00+00")
    checks.append(Check("DE 2025 negative hours = sql/queries/03 (raw DE_LU, UTC year, complete hours)", len(q3_2025) == 1 and int(q3_2025.iloc[0]) == got,
                        f"analytics {got}, query 03 {q3_2025.tolist()}"))
    return checks


def local_year_counts(engine: Engine) -> pd.DataFrame:
    """For information: DE negative hours by UTC year and by local year (they can differ by the hour at the year boundary)."""
    return frame(engine, """
        SELECT y AS year,
               count(*) FILTER (WHERE is_negative AND extract(year FROM utc_timestamp) = y) AS utc_year,
               count(*) FILTER (WHERE is_negative AND local_year = y) AS local_year
        FROM analytics.zone_hourly, generate_series(2018, 2025) AS y WHERE zone_id = 'DE' GROUP BY y ORDER BY y""")


def kpi_consistency(engine: Engine) -> list[Check]:
    """KPI negative-hour counts (yearly table) = hourly counts minus the error-flagged hours."""
    rows = frame(engine, """
        SELECT h.zone_id, h.all_neg, h.kpi_neg, y.yearly_neg, h.all_deep, h.kpi_deep, y.yearly_deep
        FROM (SELECT zone_id, count(*) FILTER (WHERE is_negative) AS all_neg, count(*) FILTER (WHERE is_negative AND NOT has_error_flag) AS kpi_neg,
                     count(*) FILTER (WHERE is_deep_negative) AS all_deep, count(*) FILTER (WHERE is_deep_negative AND NOT has_error_flag) AS kpi_deep
              FROM analytics.zone_hourly GROUP BY 1) h
        JOIN (SELECT zone_id, sum(negative_hours) AS yearly_neg, sum(deep_negative_hours) AS yearly_deep FROM analytics.zone_yearly GROUP BY 1) y USING (zone_id) ORDER BY 1""")
    bad = rows[(rows["kpi_neg"] != rows["yearly_neg"]) | (rows["kpi_deep"] != rows["yearly_deep"])]
    removed = rows[rows["all_neg"] != rows["kpi_neg"]]
    return [Check("yearly negative / deep-negative hours = hourly counts without error-flagged hours", bad.empty,
                  f"all zones agree; error-flagged negative hours removed: {int((rows['all_neg'] - rows['kpi_neg']).sum())}" if bad.empty else bad.to_string(index=False))] + (
        [Check("error-flagged hours that were negative", True, removed.to_string(index=False))] if not removed.empty else [])


# --- spot check -------------------------------------------------------------------------------------


def spot_check(engine: Engine) -> list[Check]:
    row = frame(engine, "SELECT load_actual_mw, wind_total_actual_mw, solar_actual_mw, residual_load_mw, vre_share, share_band FROM analytics.zone_hourly "
                        "WHERE zone_id = 'DK_1' AND utc_timestamp = '2019-07-15 10:00+00'").iloc[0]
    load, wind, solar = row["load_actual_mw"], row["wind_total_actual_mw"], row["solar_actual_mw"]
    return [
        within("DK_1 2019-07-15 10:00 load", load, 2505.29, 0.005),
        within("DK_1 2019-07-15 10:00 total wind", wind, 793.33, 0.005),
        within("DK_1 2019-07-15 10:00 residual load = load - wind - solar", row["residual_load_mw"], load - wind - solar, 1e-9),
        within("DK_1 2019-07-15 10:00 vre_share = (wind + solar) / load", row["vre_share"], (wind + solar) / load, 1e-12),
        Check("DK_1 2019-07-15 10:00 values", True, f"solar {solar}, residual {row['residual_load_mw']:.2f} MW, share {row['vre_share']:.4f}, band {row['share_band']}"),
    ]


# --- value factors ----------------------------------------------------------------------------------


def value_factor_table(engine: Engine) -> pd.DataFrame:
    return frame(engine, """
        SELECT zone_id, local_year AS year, hours_in_timeline AS hours,
               round(value_factor_wind::numeric, 3) AS vf_wind, value_factor_wind_hours AS wind_h, round(value_factor_wind_mean_price_eur_mwh::numeric, 1) AS wind_mean_p, value_factor_wind_unstable AS wind_unst,
               round(value_factor_solar::numeric, 3) AS vf_solar, value_factor_solar_hours AS solar_h, round(value_factor_solar_mean_price_eur_mwh::numeric, 1) AS solar_mean_p, value_factor_solar_unstable AS solar_unst
        FROM analytics.zone_yearly ORDER BY zone_id, local_year""")


def value_factor_checks(table: pd.DataFrame) -> list[Check]:
    de = table[table["zone_id"] == "DE"]
    out = []
    for tech in ("wind", "solar"):
        vals = de.dropna(subset=[f"vf_{tech}"])
        below = int((vals[f"vf_{tech}"] < 1).sum())
        out.append(Check(f"DE {tech} value factor below 1 in most years", below > len(vals) / 2, f"{below} of {len(vals)} years below 1"))
    full = de[de["solar_h"] >= 0.9 * de["hours"]].dropna(subset=["vf_solar"])
    slope = float(np.polyfit(full["year"].astype(float), full["vf_solar"].astype(float), 1)[0]) if len(full) >= 3 else float("nan")
    out.append(Check("DE solar value factor declines over the years (years with >= 90 percent solar hours)", slope < 0,
                     f"linear slope {slope:+.4f} per year over {len(full)} years ({int(full['year'].min())} to {int(full['year'].max())})"))
    return out


# --- information ------------------------------------------------------------------------------------


def band_sizes(engine: Engine) -> pd.DataFrame:
    return frame(engine, """
        SELECT zone_id, count(*) FILTER (WHERE share_band IS NOT NULL) AS banded, count(*) FILTER (WHERE vre_share IS NOT NULL) AS with_share,
               min(n) FILTER (WHERE share_band IS NOT NULL) AS smallest_band, max(n) FILTER (WHERE share_band IS NOT NULL) AS largest_band, (SELECT count(*) FROM analytics.zone_hourly z2 WHERE z2.zone_id = b.zone_id AND z2.is_anomaly IS NULL) AS anomaly_null
        FROM (SELECT zone_id, share_band, vre_share, count(*) OVER (PARTITION BY zone_id, share_band) AS n FROM analytics.zone_hourly) b GROUP BY zone_id ORDER BY 1""")


def checksums(engine: Engine) -> dict[str, str]:
    """MD5 of every table's rows in key order, without built_at: equal across two rebuilds of unchanged inputs."""
    return {
        name: scalar(engine, f"SELECT md5(string_agg((to_jsonb(t) - 'built_at')::text, '' ORDER BY {order})) FROM analytics.{name} t")
        for name, order in KEYS.items()
    }


def build_report(engine: Engine, cfg: ZonesConfig) -> tuple[list[str], bool]:
    value_factors = value_factor_table(engine)
    checks = row_checks(engine, cfg) + day_checks(engine, cfg) + negative_checks(engine) + kpi_consistency(engine) + spot_check(engine) + value_factor_checks(value_factors)
    lines = ["Known-answer checks"]
    lines += [f"  {'PASS' if c.ok else 'FAIL'}  {c.name}: {c.detail}" for c in checks]
    lines += ["", "DE negative-price hours by UTC year and by local year (for information)", local_year_counts(engine).to_string(index=False)]
    lines += ["", "Value factors per zone and local year (hours = hours in the year; wind_h / solar_h = hours behind the ratio; *_mean_p = mean price over those hours; unst = |mean price| < 10)",
              value_factors.to_string(index=False)]
    lines += ["", "Share bands (banded = with_share; band sizes differ only through ties) and hours not scored by the Isolation Forest", band_sizes(engine).to_string(index=False)]
    lines += ["", "MD5 per table without built_at (compare two rebuilds)"] + [f"  {name:13s} {digest}" for name, digest in checksums(engine).items()]
    return lines, all(c.ok for c in checks)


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
