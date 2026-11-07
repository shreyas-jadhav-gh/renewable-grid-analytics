"""Weather is fetched only when due (pure logic, real config). Times are made up; nothing touches an API or a database.

The replay at the bottom is the proof that fetching weather about once a day never makes the weather freshness warn.
"""

from datetime import UTC, datetime, timedelta

from pipelines.common.config import load_zones
from pipelines.ingestion.openmeteo_weather import default_end
from pipelines.orchestration.freshness import SeriesLatest, compute_freshness
from pipelines.orchestration.windows import Window, split_weather_due

CFG = load_zones()
INTERVAL = CFG.global_.incremental.weather_min_interval_hours
NOW = datetime(2026, 11, 7, 12, 26, tzinfo=UTC)


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


def win(component: str, zone: str) -> Window:
    return Window(component, zone, utc(2026, 10, 25), utc(2026, 11, 2))


WINDOWS = [win("prices", "DE"), win("weather", "DE"), win("weather", "DK_1"), win("quantities", "DE")]


def test_the_configured_interval_is_20_hours() -> None:
    assert INTERVAL == 20


def test_a_zone_never_fetched_is_due() -> None:
    run, skipped = split_weather_due(WINDOWS, {}, NOW, INTERVAL)
    assert run == WINDOWS and skipped == []


def test_recent_success_is_skipped_with_a_reason_and_other_components_are_untouched() -> None:
    last = {"DE": NOW - timedelta(hours=3)}
    run, skipped = split_weather_due(WINDOWS, last, NOW, INTERVAL)
    assert [(w.component, w.zone_id) for w in run] == [("prices", "DE"), ("weather", "DK_1"), ("quantities", "DE")]
    assert [(w.component, w.zone_id) for w, _ in skipped] == [("weather", "DE")]
    assert skipped[0][1] == "not due: last success 3.0 h ago, interval 20 h"


def test_due_exactly_at_the_interval_and_not_one_minute_before() -> None:
    just_before = split_weather_due(WINDOWS, {"DE": NOW - timedelta(hours=20) + timedelta(minutes=1)}, NOW, INTERVAL)[1]
    exactly = split_weather_due(WINDOWS, {"DE": NOW - timedelta(hours=20)}, NOW, INTERVAL)[1]
    assert len(just_before) == 1 and exactly == []


def test_a_last_success_in_the_future_counts_as_due() -> None:
    """A clock that went back must not park weather for days."""
    assert split_weather_due(WINDOWS, {"DE": NOW + timedelta(hours=5)}, NOW, INTERVAL)[1] == []


def test_force_ignores_the_history() -> None:
    run, skipped = split_weather_due(WINDOWS, {"DE": NOW, "DK_1": NOW}, NOW, INTERVAL, force=True)
    assert run == WINDOWS and skipped == []


# ---------- replay: weather freshness never warns in normal operation ----------


def weather_status(now: datetime, loaded_until: dict[str, datetime]) -> list[str]:
    latest = SeriesLatest({}, {}, loaded_until)
    return [r.status for r in compute_freshness(CFG, now, latest) if r.series == "weather"]


def replay(hours: int, fetch_works=lambda t: True, runs_missed=lambda t: False) -> list[tuple[datetime, list[str]]]:
    """Hourly runs at :26 starting 1 Nov 2026 00:26 UTC. A due zone fetches (if `fetch_works`) and then holds weather up to default_end - 1 h."""
    zones = [z.id for z in CFG.zones if z.api and z.weather_points]
    last_success: dict[str, datetime] = {}
    loaded: dict[str, datetime] = {z: default_end(CFG, utc(2026, 11, 1)) - timedelta(hours=1) for z in zones}
    seen: list[tuple[datetime, list[str]]] = []
    for h in range(hours):
        t = utc(2026, 11, 1, 0, 26) + timedelta(hours=h)
        if runs_missed(t):
            continue
        windows = [Window("weather", z, t, t + timedelta(days=1)) for z in zones]
        due, _ = split_weather_due(windows, last_success, t, INTERVAL)
        if fetch_works(t):
            for w in due:
                last_success[w.zone_id] = t + timedelta(minutes=2)
                loaded[w.zone_id] = default_end(CFG, t) - timedelta(hours=1)
        seen.append((t, weather_status(t, loaded)))
    return seen


def test_hourly_runs_with_a_daily_weather_fetch_never_warn_over_ten_days() -> None:
    seen = replay(10 * 24)
    assert len(seen) == 240 and all(s == ["ok"] * 4 for _, s in seen)


def test_a_missed_block_of_hours_is_caught_up_by_the_first_run_after_it_and_does_not_warn() -> None:
    seen = replay(10 * 24, runs_missed=lambda t: utc(2026, 11, 4, 19) <= t < utc(2026, 11, 5, 4, 15))  # the 9 h standby of 7 Nov, moved
    assert all(s == ["ok"] * 4 for _, s in seen)


def test_if_fetching_keeps_failing_the_warning_appears_after_the_allowed_lag() -> None:
    seen = replay(6 * 24, fetch_works=lambda t: t < utc(2026, 11, 2))  # the connection is gone from 2 Nov on
    behind_from = next(t for t, s in seen if "behind" in s)
    assert utc(2026, 11, 3) <= behind_from < utc(2026, 11, 5)  # not at once: one day of lag is allowed
    assert all(s == ["behind"] * 4 for t, s in seen if t >= behind_from)
