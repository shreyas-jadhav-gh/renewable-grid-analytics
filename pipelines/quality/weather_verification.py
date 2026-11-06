"""Read-only verification of raw.weather_hourly: completeness, physical ranges, night radiation, alignment.

Command line:  python -m pipelines.quality.weather_verification

Nothing is written or changed. The checks:
1. completeness per (zone, point, variable): expected vs present hours, split into hours ERA5 has not
   published yet (an unbroken missing run at the end that starts within 8 days of now) and real gaps;
2. physical ranges (temperature, wind >= 0, radiation 0..1,100 W/m2, cloud 0..100, precipitation >= 0);
3. night radiation per point (reported, never fails the run);
4. alignment (known answer): Germany hourly solar generation vs the mean shortwave_radiation of the DE
   points at T-1, T and T+1. Open-Meteo radiation at timestamp T is the mean over the hour BEFORE T,
   ENTSO-E values at T cover the hour AFTER T, so generation at T should match radiation at T+1 best.
   If it does not, the run stops with exit code 2 and shows the numbers;
5. plausibility: DK_1 hourly wind generation (B18 + B19) vs the mean wind_speed_100m of the DK_1 points.
"""

from __future__ import annotations

import logging
import sys
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta

import numpy as np
import pandas as pd
from sqlalchemy.engine import Engine

from pipelines.common import db
from pipelines.common.config import ZonesConfig, load_zones
from pipelines.ingestion.openmeteo_weather import NOT_PUBLISHED_WINDOW, VARIABLE_NAMES, default_end

logger = logging.getLogger(__name__)

NIGHT_ELEVATION_DEG = -3.0  # night = the sun is below this for the WHOLE averaging interval
NIGHT_TOLERANCE_WM2 = 5.0  # radiation above this at night is reported
RADIATION_MAX_WM2 = 1100.0
LAGS = (-1, 0, 1)  # hours added to the generation timestamp T to pick the radiation timestamp
# (variable) -> (lowest allowed, highest allowed); None = no bound on that side
RANGES: Mapping[str, tuple[float | None, float | None]] = {
    "temperature_2m": (-50.0, 50.0),
    "wind_speed_100m": (0.0, None),
    "shortwave_radiation": (0.0, RADIATION_MAX_WM2),
    "cloud_cover": (0.0, 100.0),
    "precipitation": (0.0, None),
}

GEN_HOURLY_SQL = """
SELECT date_trunc('hour', utc_timestamp) AS t, avg(value) AS mw
FROM raw.entsoe_quantities
WHERE zone_id = %(zone)s AND measure = 'generation_actual' AND psr_type = %(psr)s AND series_key LIKE '%%|in|%%'
  AND utc_timestamp >= %(start)s AND utc_timestamp < %(end)s
GROUP BY 1 HAVING sum(resolution_minutes) = 60 AND count(DISTINCT series_key) = 1
ORDER BY 1
"""


# --- pure helpers (unit-tested) --------------------------------------------------------------------


def solar_elevation_deg(times: pd.DatetimeIndex, lat: float, lon: float) -> np.ndarray:
    """Sun elevation in degrees above the horizon at UTC `times` (NOAA general solar position formulas, no refraction).

    Good to about 0.1 degree, far more than the -3 degree night threshold needs.
    """
    doy = times.dayofyear.to_numpy()
    hour = times.hour.to_numpy() + times.minute.to_numpy() / 60
    gamma = 2 * np.pi / 365 * (doy - 1 + (hour - 12) / 24)
    eqtime = 229.18 * (0.000075 + 0.001868 * np.cos(gamma) - 0.032077 * np.sin(gamma) - 0.014615 * np.cos(2 * gamma) - 0.040849 * np.sin(2 * gamma))
    decl = (
        0.006918 - 0.399912 * np.cos(gamma) + 0.070257 * np.sin(gamma) - 0.006758 * np.cos(2 * gamma)
        + 0.000907 * np.sin(2 * gamma) - 0.002697 * np.cos(3 * gamma) + 0.00148 * np.sin(3 * gamma)
    )
    solar_minutes = hour * 60 + eqtime + 4 * lon
    hour_angle = np.radians(solar_minutes / 4 - 180)
    lat_r = np.radians(lat)
    sin_el = np.sin(lat_r) * np.sin(decl) + np.cos(lat_r) * np.cos(decl) * np.cos(hour_angle)
    return np.degrees(np.arcsin(np.clip(sin_el, -1, 1)))


def night_mask(times: pd.DatetimeIndex, lat: float, lon: float) -> np.ndarray:
    """True for hours that are night for the whole preceding hour: the sun is below -3 degrees at T-1h AND at T.

    Why both ends: shortwave_radiation at T is the mean over (T-1h, T]; checking only T would call the
    hour of sunrise 'night' although the sun was up for part of it.
    """
    before = solar_elevation_deg(times - timedelta(hours=1), lat, lon)
    now = solar_elevation_deg(times, lat, lon)
    return (before < NIGHT_ELEVATION_DEG) & (now < NIGHT_ELEVATION_DEG)


def lag_correlations(generation: pd.Series, radiation: pd.Series, lags: Sequence[int] = LAGS) -> dict[int, tuple[float, int]]:
    """Pearson correlation of generation at T with radiation at T+lag hours; returns {lag: (r, n hours)}.

    Both series are indexed by the UTC hour start. Only hours present in both are used.
    """
    out: dict[int, tuple[float, int]] = {}
    for lag in lags:
        shifted = radiation.copy()
        shifted.index = shifted.index - timedelta(hours=lag)  # the radiation value stamped T+lag now sits at T
        both = pd.concat([generation.rename("gen"), shifted.rename("rad")], axis=1, join="inner").dropna()
        out[lag] = (float(both["gen"].corr(both["rad"])), len(both))
    return out


def expected_hours(start: datetime, end: datetime) -> int:
    """Number of hour starts in the half-open range [start, end)."""
    return int((end - start) / timedelta(hours=1))


def missing_split(last: datetime, n: int, start: datetime, end: datetime, now: datetime) -> tuple[int, int, int]:
    """Return (expected, not_yet_published, gaps) for one series from its row count and its last hour.

    Not yet published = the hours after `last` up to `end`, if they start within NOT_PUBLISHED_WINDOW of
    now. Everything else that is missing (before `first`, between rows, or an old missing tail) is a gap.
    """
    expected = expected_hours(start, end)
    tail_start = last + timedelta(hours=1)
    tail = expected_hours(tail_start, end) if tail_start < end else 0
    trailing = tail if tail and tail_start >= now - NOT_PUBLISHED_WINDOW else 0
    return expected, trailing, expected - n - trailing


# --- database checks -------------------------------------------------------------------------------


def completeness(engine: Engine, cfg: ZonesConfig, now: datetime) -> pd.DataFrame:
    """One row per (zone, point, variable): rows present, expected, not-yet-published hours and real gaps."""
    stats = pd.read_sql(
        "SELECT zone_id, point_id, variable, count(*) AS present, max(utc_timestamp) AS last "
        "FROM raw.weather_hourly GROUP BY 1, 2, 3", engine,
    )
    end = default_end(cfg, now)
    rows = []
    for zone in cfg.zones:
        for point in zone.weather_points:
            for variable in VARIABLE_NAMES:
                hit = stats[(stats["zone_id"] == zone.id) & (stats["point_id"] == point.point_id) & (stats["variable"] == variable)]
                if hit.empty:
                    expected = expected_hours(zone.start, end)
                    rows.append((zone.id, point.point_id, variable, 0, expected, 0, expected))
                    continue
                r = hit.iloc[0]
                expected, trailing, gaps = missing_split(r["last"].to_pydatetime(), int(r["present"]), zone.start, end, now)
                rows.append((zone.id, point.point_id, variable, int(r["present"]), expected, trailing, gaps))
    return pd.DataFrame(rows, columns=["zone", "point", "variable", "present", "expected", "not_yet_published", "gaps"])


def range_violations(engine: Engine) -> pd.DataFrame:
    """Per variable: overall min / max and the number of rows outside the physical range."""
    rows = []
    for variable, (low, high) in RANGES.items():
        conditions = [f"value < {low}"] if low is not None else []
        conditions += [f"value > {high}"] if high is not None else []
        bad = " OR ".join(conditions)
        r = pd.read_sql(
            f"SELECT min(value) AS min, max(value) AS max, count(*) FILTER (WHERE {bad}) AS outside, count(*) AS n "
            "FROM raw.weather_hourly WHERE variable = %(v)s", engine, params={"v": variable},
        ).iloc[0]
        rows.append((variable, int(r["n"]), float(r["min"]), float(r["max"]), low, high, int(r["outside"])))
    return pd.DataFrame(rows, columns=["variable", "rows", "min", "max", "allowed_low", "allowed_high", "outside_range"])


def night_radiation(engine: Engine) -> pd.DataFrame:
    """Per point: night hours (sun below -3 degrees for the whole preceding hour) and those with radiation above 5 W/m2."""
    grid = pd.read_sql("SELECT zone_id, point_id, grid_latitude, grid_longitude FROM raw.weather_points ORDER BY 1, 2", engine)
    rows = []
    for g in grid.itertuples():
        series = pd.read_sql(
            "SELECT utc_timestamp, value FROM raw.weather_hourly WHERE zone_id = %(z)s AND point_id = %(p)s AND variable = 'shortwave_radiation' ORDER BY 1",
            engine, params={"z": g.zone_id, "p": g.point_id},
        )
        times = pd.DatetimeIndex(series["utc_timestamp"])
        night = night_mask(times, g.grid_latitude, g.grid_longitude)
        value = series["value"].to_numpy()
        flagged = night & (value > NIGHT_TOLERANCE_WM2)
        rows.append((g.zone_id, g.point_id, int(night.sum()), int(flagged.sum()), float(value[night].max()) if night.any() else 0.0))
    return pd.DataFrame(rows, columns=["zone", "point", "night_hours", "night_above_5", "max_at_night"])


def mean_weather(engine: Engine, zone: str, variable: str, start: datetime, end: datetime) -> pd.Series:
    """Hourly mean over the zone's points of one variable, indexed by UTC hour start."""
    df = pd.read_sql(
        "SELECT utc_timestamp, avg(value) AS v, count(*) AS n FROM raw.weather_hourly "
        "WHERE zone_id = %(z)s AND variable = %(v)s AND utc_timestamp >= %(s)s AND utc_timestamp < %(e)s GROUP BY 1 ORDER BY 1",
        engine, params={"z": zone, "v": variable, "s": start, "e": end},
    )
    points = pd.read_sql("SELECT count(*) AS n FROM raw.weather_points WHERE zone_id = %(z)s", engine, params={"z": zone}).iloc[0]["n"]
    df = df[df["n"] == points]  # an hour with a missing point would be a mean of fewer places
    return pd.Series(df["v"].to_numpy(), index=pd.DatetimeIndex(df["utc_timestamp"]), name=variable)


def hourly_generation(engine: Engine, zone: str, psr: str, start: datetime, end: datetime) -> pd.Series:
    """Hourly mean MW of one production type: quarter-hours are averaged, hours without full coverage are dropped."""
    df = pd.read_sql(GEN_HOURLY_SQL, engine, params={"zone": zone, "psr": psr, "start": start, "end": end})
    return pd.Series(df["mw"].to_numpy(), index=pd.DatetimeIndex(df["t"]), name=f"{zone}_{psr}")


# --- the report ------------------------------------------------------------------------------------


def build_report(engine: Engine, cfg: ZonesConfig, now: datetime) -> tuple[list[str], bool]:
    """Return (report lines, alignment_ok). alignment_ok is False if the best solar lag is not +1."""
    lines: list[str] = []
    comp = completeness(engine, cfg, now)
    lines.append("== 1. Completeness per point and variable (expected = zone start to the last day ERA5 should have)")
    lines.append(f"{'zone':8s} {'point':12s} {'variable':20s} {'present':>8s} {'expected':>9s} {'not_yet_published':>18s} {'gaps':>6s}")
    for r in comp.itertuples():
        lines.append(f"{r.zone:8s} {r.point:12s} {r.variable:20s} {r.present:8d} {r.expected:9d} {r.not_yet_published:18d} {r.gaps:6d}")
    lines.append(
        f"TOTAL present={int(comp['present'].sum())} expected={int(comp['expected'].sum())} "
        f"not_yet_published={int(comp['not_yet_published'].sum())} gaps={int(comp['gaps'].sum())}"
    )

    lines.append("== 2. Physical ranges")
    for r in range_violations(engine).itertuples():
        low, high = (RANGES[r.variable][0], RANGES[r.variable][1])  # from the table, not the frame: pandas turns None into nan
        lines.append(
            f"{r.variable:20s} rows={r.rows} min={r.min:.2f} max={r.max:.2f} "
            f"allowed=[{'-' if low is None else low}, {'-' if high is None else high}] outside_range={r.outside_range}"
        )

    lines.append(f"== 3. Night radiation (sun below {NIGHT_ELEVATION_DEG:.0f} deg at T-1h and T; tolerance {NIGHT_TOLERANCE_WM2:.0f} W/m2; reported only)")
    for r in night_radiation(engine).itertuples():
        lines.append(f"{r.zone:8s} {r.point:12s} night_hours={r.night_hours} above_tolerance={r.night_above_5} max_at_night={r.max_at_night:.2f}")

    start, end = datetime(2019, 1, 1, tzinfo=UTC), datetime(2020, 1, 1, tzinfo=UTC)
    lines.append("== 4. Alignment, 2019: DE solar generation (B16, hourly mean of quarter-hours) at T vs mean shortwave_radiation of the DE points at T+lag")
    correlations = lag_correlations(hourly_generation(engine, "DE", "B16", start, end), mean_weather(engine, "DE", "shortwave_radiation", start - timedelta(hours=2), end + timedelta(hours=2)))
    for lag, (r, n) in correlations.items():
        lines.append(f"radiation at T{lag:+d}h: pearson={r:.4f} (hours={n})")
    best = max(correlations, key=lambda k: correlations[k][0])
    ok = best == 1
    lines.append(f"best lag: T{best:+d}h -> {'as expected (+1)' if ok else 'NOT the expected +1: STOP and review'}")

    lines.append("== 5. Plausibility, 2019: DK_1 hourly wind generation (B18 + B19) vs mean wind_speed_100m of the DK_1 points (same hour T)")
    wind = (hourly_generation(engine, "DK_1", "B18", start, end) + hourly_generation(engine, "DK_1", "B19", start, end)).dropna()
    both = pd.concat([wind.rename("gen"), mean_weather(engine, "DK_1", "wind_speed_100m", start, end).rename("speed")], axis=1, join="inner").dropna()
    ranks = both.rank()  # Spearman = Pearson of the average ranks (done here so scipy is not needed)
    lines.append(f"pearson={both['gen'].corr(both['speed']):.4f} spearman={ranks['gen'].corr(ranks['speed']):.4f} (hours={len(both)})")
    return lines, ok


def main() -> int:
    """Print the report; exit code 2 if the solar alignment is not the expected +1."""
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    engine = db.get_engine()
    try:
        lines, ok = build_report(engine, load_zones(), datetime.now(UTC))
    finally:
        engine.dispose()
    for line in lines:
        logger.info("%s", line)
    return 0 if ok else 2


if __name__ == "__main__":
    sys.exit(main())
