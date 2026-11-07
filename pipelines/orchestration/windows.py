"""Which time window each incremental run fetches, per component, zone and measure.

All times are UTC and ranges are half-open [start, end). A window starts at (latest loaded value minus a
look-back), floored to the start of that UTC day, so a short outage or a late correction heals itself;
it ends at the end of tomorrow (day-ahead data), at 'now' (actuals) or at the weather loader's own
`lag_days` end. The look-back is the ONLY catch-up: a gap older than it is left for the manual loaders
and shows up as 'behind' in the freshness report.

This module only does the arithmetic and builds chunks with the existing planners; it never calls an API.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from sqlalchemy.engine import Engine

from pipelines.common.config import ZonesConfig
from pipelines.ingestion import entsoe_prices, entsoe_quantities, openmeteo_weather

logger = logging.getLogger(__name__)

COMPONENTS = ("prices", "quantities", "weather")
ACTUAL_MEASURES = ("load_actual", "generation_actual")
FORECAST_MEASURES = ("load_forecast_da", "generation_forecast_da")


def floor_day(moment: datetime) -> datetime:
    """Midnight UTC at the start of the day containing `moment`."""
    return moment.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)


def floor_hour(moment: datetime) -> datetime:
    """The start of the hour containing `moment`, UTC."""
    return moment.astimezone(UTC).replace(minute=0, second=0, microsecond=0)


def end_of_tomorrow(now: datetime) -> datetime:
    """Exclusive end of tomorrow (UTC): midnight two days after today's start.

    Why: tomorrow's delivery day in Central Europe ends at 22:00 or 23:00 UTC, so this bound covers it.
    """
    return floor_day(now) + timedelta(days=2)


@dataclass(frozen=True)
class Latest:
    """The newest value loaded so far (None = nothing loaded yet), read from the raw tables."""

    prices: Mapping[str, datetime | None]  # zone_id -> newest price interval start (any area)
    quantities: Mapping[tuple[str, str], datetime | None]  # (zone_id, measure) -> newest start over all production types
    weather: Mapping[str, datetime | None]  # zone_id -> newest weather hour (any point and variable)


@dataclass(frozen=True)
class Window:
    """One planned fetch: a component's window for one zone (and one measure for quantities)."""

    component: str
    zone_id: str
    start: datetime
    end: datetime
    measure: str | None = None
    latest: datetime | None = None  # what the window was derived from, for the log

    @property
    def label(self) -> str:
        what = f"{self.component}/{self.measure}" if self.measure else self.component
        return f"{self.zone_id} {what} [{self.start:%Y-%m-%dT%H:%MZ}, {self.end:%Y-%m-%dT%H:%MZ})"


def window_start(latest: datetime | None, now: datetime, lookback_days: int) -> datetime:
    """Start of a window: the day of (latest - look-back), or (now - look-back) when nothing is loaded yet.

    Why 'nothing loaded' does not mean 'from the beginning': a series that never had a row (IT_NORD wind
    offshore, NO_2 solar) would otherwise trigger a full backfill on every hourly run.
    """
    return floor_day((latest if latest is not None else now) - timedelta(days=lookback_days))


def plan_windows(
    cfg: ZonesConfig,
    latest: Latest,
    now: datetime,
    components: Sequence[str] = COMPONENTS,
    zone_ids: Sequence[str] | None = None,
) -> list[Window]:
    """The windows of one run. Zones with `api: false` get none; weather needs weather points."""
    unknown = set(components) - set(COMPONENTS)
    if unknown:
        raise ValueError(f"Unknown component(s) {sorted(unknown)}; known: {list(COMPONENTS)}")
    inc = cfg.global_.incremental
    zones = [cfg.zone(z) for z in zone_ids] if zone_ids else list(cfg.zones)
    windows: list[Window] = []
    for zone in zones:
        if not zone.api:
            continue
        if "prices" in components:
            seen = latest.prices.get(zone.id)
            windows.append(Window("prices", zone.id, window_start(seen, now, inc.lookback_prices), end_of_tomorrow(now), latest=seen))
        if "quantities" in components:
            for measure in (*ACTUAL_MEASURES, *FORECAST_MEASURES):
                seen = latest.quantities.get((zone.id, measure))
                end = floor_hour(now) if measure in ACTUAL_MEASURES else end_of_tomorrow(now)
                windows.append(Window("quantities", zone.id, window_start(seen, now, inc.lookback_quantities), end, measure, seen))
        if "weather" in components and zone.weather_points:
            end = openmeteo_weather.default_end(cfg, now)
            seen = latest.weather.get(zone.id)
            windows.append(Window("weather", zone.id, window_start(seen, end, inc.lookback_weather), end, latest=seen))
    return [w for w in windows if w.start < w.end]


def split_weather_due(
    windows: Sequence[Window], last_success: Mapping[str, datetime], now: datetime, interval_hours: int, force: bool = False,
) -> tuple[list[Window], list[tuple[Window, str]]]:
    """Split the windows into (to fetch, [(skipped window, reason)]). Only weather windows can be skipped.

    Why: ERA5 arrives about 6 days late, so fetching it every hour wastes a slow connection. A zone is due when it has never been
    fetched successfully, or its last success is at least `interval_hours` old (or lies in the future, a clock that went back).
    Due-ness follows the last SUCCESS, not the clock hour, so a missed hour or a failed zone is caught by the next run.
    """
    run: list[Window] = []
    skipped: list[tuple[Window, str]] = []
    for window in windows:
        last = last_success.get(window.zone_id) if window.component == "weather" and not force else None
        age_hours = (now - last).total_seconds() / 3600 if last is not None else None
        if age_hours is None or age_hours < 0 or age_hours >= interval_hours:
            run.append(window)
        else:
            skipped.append((window, f"not due: last success {age_hours:.1f} h ago, interval {interval_hours} h"))
    return run, skipped


def chunks_for(window: Window, cfg: ZonesConfig, now: datetime) -> list:
    """The loader chunks for one window, from the existing planners (clipped to the window, never wider)."""
    if window.component == "prices":
        return entsoe_prices.plan_chunks(cfg, [window.zone_id], window.start, window.end, now)[0]
    if window.component == "quantities":
        return entsoe_quantities.plan_quantity_chunks(cfg, [window.zone_id], [window.measure], window.start, window.end, now)[0]
    if window.component == "weather":
        return openmeteo_weather.plan_weather_chunks(cfg, [window.zone_id], window.start, window.end, now)[0]
    raise ValueError(f"Unknown component {window.component!r}")


def read_latest(engine: Engine) -> Latest:
    """Newest loaded timestamps from the three raw tables (read-only)."""
    with engine.connect() as conn:
        prices = {z: t for z, t in conn.exec_driver_sql("SELECT zone_id, max(utc_timestamp) FROM raw.entsoe_day_ahead_prices GROUP BY zone_id")}
        quantities = {(z, m): t for z, m, t in conn.exec_driver_sql("SELECT zone_id, measure, max(utc_timestamp) FROM raw.entsoe_quantities GROUP BY zone_id, measure")}
        weather = {z: t for z, t in conn.exec_driver_sql("SELECT zone_id, max(utc_timestamp) FROM raw.weather_hourly GROUP BY zone_id")}
    return Latest(prices, quantities, weather)
