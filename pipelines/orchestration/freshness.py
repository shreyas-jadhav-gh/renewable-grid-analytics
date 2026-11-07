"""Freshness report: the newest timestamp per zone and series against what should exist by now.

A series is 'behind' when its newest interval start is older than the threshold for its kind:
- day-ahead data (prices, load and generation forecasts): from `day_ahead_expected_after_utc_hour` UTC on,
  tomorrow's delivery day should be there, before that the end of today. The threshold is 3 h before that
  exclusive end, which accepts both the winter (22:00 or 22:45 UTC) and summer (21:00 or 21:45) last interval
  of the Central European delivery day;
- actual load and generation: newest interval start no older than `actual_max_lag_hours` before now;
- weather: no older than `weather_max_lag_days` before the last hour the weather loader should have.
Each default limit can be replaced per series in `global.incremental.freshness.overrides` (hours; see `override_hours`).
The freshness of weather does not depend on how often it is fetched, only on how far the newest hour trails.
A series that has never had a row is 'absent' (a known fact for some, e.g. IT_NORD wind offshore); it is listed but
not counted as behind. 'Behind' is a warning, never a failure.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from sqlalchemy.engine import Engine

from pipelines.common.config import ZonesConfig
from pipelines.ingestion.openmeteo_weather import default_end
from pipelines.orchestration.windows import end_of_tomorrow, floor_day

DAY_AHEAD_SLACK = timedelta(hours=3)
LOAD_MEASURES = ("load_actual", "load_forecast_da")
GENERATION_MEASURES = ("generation_actual", "generation_forecast_da")
DAY_AHEAD_MEASURES = ("load_forecast_da", "generation_forecast_da")


@dataclass(frozen=True)
class FreshnessRow:
    zone_id: str
    series: str  # 'prices', 'weather', or '<measure>' / '<measure>/<production type>'
    latest: datetime | None
    expected: datetime  # the threshold: latest should be at or after this
    behind_hours: float  # how far latest is below the threshold (0 if not behind)
    status: str  # ok | behind | absent


@dataclass(frozen=True)
class SeriesLatest:
    """Newest loaded interval start per series, as read from the raw tables."""

    prices: Mapping[str, datetime | None]  # zone_id
    quantities: Mapping[tuple[str, str, str], datetime | None]  # (zone_id, measure, psr_type)
    weather: Mapping[str, datetime | None]  # zone_id


def override_hours(cfg: ZonesConfig, zone_id: str, series: str) -> int | None:
    """The configured limit for one series, or None. The most specific key wins: 'ZONE/measure/PSR' over 'ZONE/measure'."""
    table = dict(cfg.global_.incremental.freshness_overrides)
    measure_key = f"{zone_id}/{series.split('/')[0]}"
    return table.get(f"{zone_id}/{series}", table.get(measure_key))


def _row(zone_id: str, series: str, latest: datetime | None, anchor: datetime, limit_hours: float) -> FreshnessRow:
    """`anchor` is the moment the newest value should reach; it may trail it by `limit_hours` before the series is 'behind'."""
    threshold = anchor - timedelta(hours=limit_hours)
    if latest is None:
        return FreshnessRow(zone_id, series, None, threshold, 0.0, "absent")
    behind = (threshold - latest).total_seconds() / 3600
    return FreshnessRow(zone_id, series, latest, threshold, max(behind, 0.0), "behind" if behind > 0 else "ok")


def day_ahead_threshold(cfg: ZonesConfig, now: datetime) -> datetime:
    """Oldest acceptable newest-interval for day-ahead data at `now` (see the module docstring)."""
    after = cfg.global_.incremental.day_ahead_expected_after_utc_hour
    end = end_of_tomorrow(now) if now.hour >= after else floor_day(now) + timedelta(days=1)
    return end - DAY_AHEAD_SLACK


def compute_freshness(cfg: ZonesConfig, now: datetime, latest: SeriesLatest) -> list[FreshnessRow]:
    """One row per expected series of every zone with `api: true`."""
    inc = cfg.global_.incremental
    day_ahead = day_ahead_threshold(cfg, now)  # anchor with no extra allowance (its 3 h slack is built in)
    weather = default_end(cfg, now) - timedelta(hours=1)
    weather_default = inc.weather_max_lag_days * 24
    rows: list[FreshnessRow] = []

    def limit(zone_id: str, series: str, default: float) -> float:
        found = override_hours(cfg, zone_id, series)
        return default if found is None else found

    for zone in cfg.zones:
        if not zone.api:
            continue
        rows.append(_row(zone.id, "prices", latest.prices.get(zone.id), day_ahead, limit(zone.id, "prices", 0)))
        for measure in (*LOAD_MEASURES, *GENERATION_MEASURES):
            anchor, default = (day_ahead, 0) if measure in DAY_AHEAD_MEASURES else (now, inc.actual_max_lag_hours)
            psr_types = ("-",) if measure in LOAD_MEASURES else zone.psr_types
            for psr in psr_types:
                name = measure if psr == "-" else f"{measure}/{psr}"
                rows.append(_row(zone.id, name, latest.quantities.get((zone.id, measure, psr)), anchor, limit(zone.id, name, default)))
        if zone.weather_points:
            rows.append(_row(zone.id, "weather", latest.weather.get(zone.id), weather, limit(zone.id, "weather", weather_default)))
    return rows


def format_report(rows: Sequence[FreshnessRow]) -> list[str]:
    """Plain-text table plus a one-line summary; behind series are marked."""
    lines = [f"{'zone':8s} {'series':28s} {'latest (UTC)':17s} {'should be >=':17s} {'behind_h':>8s} status"]

    def stamp(moment: datetime | None) -> str:
        return f"{moment:%Y-%m-%d %H:%M}" if moment is not None else "-"

    for r in rows:
        mark = "  <-- BEHIND" if r.status == "behind" else ""
        lines.append(f"{r.zone_id:8s} {r.series:28s} {stamp(r.latest):17s} {stamp(r.expected):17s} {r.behind_hours:8.1f} {r.status}{mark}")
    counts = {s: sum(r.status == s for r in rows) for s in ("ok", "behind", "absent")}
    lines.append(f"freshness: {counts['ok']} ok, {counts['behind']} behind, {counts['absent']} absent (never loaded)")
    return lines


def read_series_latest(engine: Engine) -> SeriesLatest:
    """Newest loaded interval start per series from the raw tables (read-only)."""
    with engine.connect() as conn:
        prices = {z: t for z, t in conn.exec_driver_sql("SELECT zone_id, max(utc_timestamp) FROM raw.entsoe_day_ahead_prices GROUP BY zone_id")}
        quantities = {
            (z, m, p): t
            for z, m, p, t in conn.exec_driver_sql("SELECT zone_id, measure, psr_type, max(utc_timestamp) FROM raw.entsoe_quantities GROUP BY zone_id, measure, psr_type")
        }
        weather = {z: t for z, t in conn.exec_driver_sql("SELECT zone_id, max(utc_timestamp) FROM raw.weather_hourly GROUP BY zone_id")}
    return SeriesLatest(prices, quantities, weather)
