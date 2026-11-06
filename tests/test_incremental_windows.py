"""Tests for pipelines.orchestration.windows: pure arithmetic, no API, no database (except read_latest).

The 'latest loaded' values used here are MADE UP to exercise the rules; the config is the real zones.yaml.
"""

from datetime import UTC, datetime, timedelta

import pytest

from pipelines.common import db
from pipelines.common.config import load_zones
from pipelines.orchestration import windows as w
from pipelines.orchestration.windows import Latest, Window, chunks_for, end_of_tomorrow, floor_day, floor_hour, plan_windows, window_start

CFG = load_zones()
NOW = datetime(2026, 11, 6, 14, 37, 12, tzinfo=UTC)
ZONES = ("DK_1", "DE", "IT_NORD", "NO_2")


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


def latest_all(prices: datetime | None, actual: datetime | None, forecast: datetime | None, weather: datetime | None) -> Latest:
    quantities = {}
    for z in ZONES:
        for m in w.ACTUAL_MEASURES:
            quantities[(z, m)] = actual
        for m in w.FORECAST_MEASURES:
            quantities[(z, m)] = forecast
    return Latest({z: prices for z in ZONES}, quantities, {z: weather for z in ZONES})


UP_TO_DATE = latest_all(utc(2026, 11, 7, 22, 45), utc(2026, 11, 6, 13, 0), utc(2026, 11, 7, 22, 45), utc(2026, 10, 31, 23))


def by(windows: list[Window], component: str, zone: str, measure: str | None = None) -> Window:
    (hit,) = [x for x in windows if (x.component, x.zone_id, x.measure) == (component, zone, measure)]
    return hit


def test_floors_and_end_of_tomorrow() -> None:
    assert floor_day(NOW) == utc(2026, 11, 6) and floor_hour(NOW) == utc(2026, 11, 6, 14)
    assert end_of_tomorrow(NOW) == utc(2026, 11, 8)  # exclusive: covers all of 7 Nov UTC


def test_prices_window_is_latest_minus_three_days_to_end_of_tomorrow() -> None:
    win = by(plan_windows(CFG, UP_TO_DATE, NOW), "prices", "DK_1")
    assert (win.start, win.end) == (utc(2026, 11, 4), utc(2026, 11, 8))  # latest 7 Nov 22:45 - 3 d = 4 Nov 22:45 -> day start


def test_actuals_run_to_now_and_forecasts_to_end_of_tomorrow() -> None:
    windows = plan_windows(CFG, UP_TO_DATE, NOW)
    actual = by(windows, "quantities", "DE", "load_actual")
    assert (actual.start, actual.end) == (utc(2026, 10, 30), utc(2026, 11, 6, 14))  # latest 6 Nov 13:00 - 7 d
    forecast = by(windows, "quantities", "DE", "generation_forecast_da")
    assert (forecast.start, forecast.end) == (utc(2026, 10, 31), utc(2026, 11, 8))  # latest 7 Nov 22:45 - 7 d


def test_weather_window_ends_where_the_weather_loader_ends() -> None:
    win = by(plan_windows(CFG, UP_TO_DATE, NOW), "weather", "NO_2")
    assert win.end == utc(2026, 11, 1)  # today - 6 days, inclusive 31 Oct -> exclusive bound
    assert win.start == utc(2026, 10, 21)  # latest 31 Oct 23:00 - 10 d


def test_downtime_heals_itself_the_window_starts_at_latest_minus_lookback_not_now_minus_lookback() -> None:
    """Nothing ran for 10 days: the window must reach back to the last loaded value, not just 3/7/10 days from now."""
    ten_days_ago = NOW - timedelta(days=10)
    down = latest_all(ten_days_ago, ten_days_ago, ten_days_ago, ten_days_ago)
    windows = plan_windows(CFG, down, NOW)
    prices = by(windows, "prices", "DK_1")
    assert prices.start == floor_day(ten_days_ago - timedelta(days=3)) < floor_day(NOW - timedelta(days=3))
    assert prices.start == utc(2026, 10, 24)  # latest 27 Oct 14:37 - 3 d, floored to the day
    actual = by(windows, "quantities", "IT_NORD", "generation_actual")
    assert actual.start == floor_day(ten_days_ago - timedelta(days=7)) < floor_day(NOW - timedelta(days=7))
    weather = by(windows, "weather", "DE")
    assert weather.start == floor_day(ten_days_ago - timedelta(days=10))  # 17 days back from now: it covers the whole outage


def test_nothing_loaded_yet_uses_now_minus_lookback_never_the_zone_start() -> None:
    windows = plan_windows(CFG, Latest({}, {}, {}), NOW)
    assert by(windows, "prices", "DK_1").start == utc(2026, 11, 3)
    assert by(windows, "quantities", "NO_2", "generation_actual").start == utc(2026, 10, 30)
    assert by(windows, "weather", "DK_1").start == utc(2026, 10, 22)  # 10 days before the weather end (1 Nov)


def test_zones_without_api_get_no_window_and_weather_needs_points() -> None:
    windows = plan_windows(CFG, UP_TO_DATE, NOW)
    assert {x.zone_id for x in windows} == set(ZONES)  # no GB_GBN
    assert len(windows) == 4 * (1 + 4 + 1)
    assert not [x for x in plan_windows(CFG, UP_TO_DATE, NOW, ["weather"], ["GB_GBN"])]


def test_components_and_zone_filters() -> None:
    only = plan_windows(CFG, UP_TO_DATE, NOW, ["prices"], ["DK_1", "NO_2"])
    assert [(x.component, x.zone_id) for x in only] == [("prices", "DK_1"), ("prices", "NO_2")]
    with pytest.raises(ValueError, match="Unknown component"):
        plan_windows(CFG, UP_TO_DATE, NOW, ["prices", "bogus"])


def test_a_window_that_would_be_empty_is_dropped() -> None:
    far_future = latest_all(None, None, None, utc(2026, 12, 31))  # weather 'loaded' beyond its end: start is after the end
    assert not [x for x in plan_windows(CFG, far_future, NOW, ["weather"])]


def test_window_start_helper() -> None:
    assert window_start(utc(2026, 11, 6, 13), NOW, 7) == utc(2026, 10, 30)
    assert window_start(None, NOW, 7) == utc(2026, 10, 30)


# ---------- chunks come from the existing planners and never exceed the window ----------


def test_chunks_are_clipped_to_the_window() -> None:
    windows = plan_windows(CFG, UP_TO_DATE, NOW)
    for win in windows:
        chunks = chunks_for(win, CFG, NOW)
        assert chunks, win.label
        assert min(c.start for c in chunks) >= win.start and max(c.end for c in chunks) <= win.end, win.label


def test_a_window_across_a_month_boundary_gives_two_price_chunks() -> None:
    win = Window("prices", "DK_1", utc(2026, 10, 29), utc(2026, 11, 8))
    chunks = chunks_for(win, CFG, NOW)
    assert [(c.start, c.end) for c in chunks] == [(utc(2026, 10, 29), utc(2026, 11, 1)), (utc(2026, 11, 1), utc(2026, 11, 8))]


def test_german_prices_use_the_current_area_only() -> None:
    chunks = chunks_for(by(plan_windows(CFG, UP_TO_DATE, NOW), "prices", "DE"), CFG, NOW)
    assert {c.area for c in chunks} == {"DE_LU"}


def test_quantity_chunks_have_one_per_production_type_for_actual_generation() -> None:
    chunks = chunks_for(by(plan_windows(CFG, UP_TO_DATE, NOW), "quantities", "DK_1", "generation_actual"), CFG, NOW)
    assert sorted(c.psr_type for c in chunks) == ["B16", "B18", "B19"]
    assert {c.measure for c in chunks} == {"generation_actual"}


def test_the_weather_window_becomes_whole_day_chunks_per_year() -> None:
    win = Window("weather", "DE", utc(2025, 12, 25), utc(2026, 11, 1))
    chunks = chunks_for(win, CFG, NOW)
    assert [(c.start, c.end) for c in chunks] == [(utc(2025, 12, 25), utc(2026, 1, 1)), (utc(2026, 1, 1), utc(2026, 11, 1))]


# ---------- read_latest (read-only, real database) ----------


def test_read_latest_reads_the_three_raw_tables() -> None:
    try:
        engine = db.get_engine()
        latest = w.read_latest(engine)
    except Exception as exc:
        pytest.skip(f"PostgreSQL not reachable ({type(exc).__name__})")
    engine.dispose()
    assert set(latest.prices) >= {"DK_1", "DE", "IT_NORD", "NO_2"}
    assert ("DK_1", "load_actual") in latest.quantities
    assert latest.weather["DK_1"].tzinfo is not None
