"""Tests for pipelines.orchestration.freshness. Pure logic: the 'latest' values are MADE UP; the config is real."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta

from pipelines.common.config import load_zones
from pipelines.orchestration.freshness import SeriesLatest, compute_freshness, day_ahead_threshold, format_report

CFG = load_zones()
AFTER_16 = datetime(2026, 11, 6, 17, 0, tzinfo=UTC)
BEFORE_16 = datetime(2026, 11, 6, 9, 0, tzinfo=UTC)
ZONES = ("DK_1", "DE", "IT_NORD", "NO_2")


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


def everything_at(now: datetime, actual: datetime, day_ahead: datetime, weather: datetime) -> SeriesLatest:
    """Made-up 'latest' for every expected series."""
    quantities = {}
    for z in CFG.zones:
        if not z.api:
            continue
        for m in ("load_actual", "load_forecast_da"):
            quantities[(z.id, m, "-")] = actual if m == "load_actual" else day_ahead
        for m in ("generation_actual", "generation_forecast_da"):
            for psr in z.psr_types:
                quantities[(z.id, m, psr)] = actual if m == "generation_actual" else day_ahead
    return SeriesLatest({z: day_ahead for z in ZONES}, quantities, {z: weather for z in ZONES})


def rows_by_key(rows):
    return {(r.zone_id, r.series): r for r in rows}


def test_day_ahead_threshold_depends_on_the_hour_of_the_day() -> None:
    assert day_ahead_threshold(CFG, AFTER_16) == utc(2026, 11, 7, 21)  # tomorrow ends 8 Nov 00:00, minus 3 h of slack
    assert day_ahead_threshold(CFG, BEFORE_16) == utc(2026, 11, 6, 21)  # before 16:00 only today is required


def test_everything_current_is_ok() -> None:
    latest = everything_at(AFTER_16, utc(2026, 11, 6, 15), utc(2026, 11, 7, 22, 45), utc(2026, 10, 31, 23))
    rows = compute_freshness(CFG, AFTER_16, latest)
    assert {r.status for r in rows} == {"ok"}
    assert not any(r.zone_id == "GB_GBN" for r in rows)  # api: false


def test_series_list_per_zone() -> None:
    rows = compute_freshness(CFG, AFTER_16, everything_at(AFTER_16, AFTER_16, AFTER_16, AFTER_16))
    names = [r.series for r in rows if r.zone_id == "DK_1"]
    assert names == [
        "prices", "load_actual", "load_forecast_da",
        "generation_actual/B16", "generation_actual/B18", "generation_actual/B19",
        "generation_forecast_da/B16", "generation_forecast_da/B18", "generation_forecast_da/B19", "weather",
    ]
    assert len(rows) == 4 * len(names)


def test_yesterdays_prices_are_behind_after_the_publication_hour_but_fine_before() -> None:
    latest = everything_at(AFTER_16, utc(2026, 11, 6, 15), utc(2026, 11, 6, 22, 45), utc(2026, 10, 31, 23))  # day-ahead only to the end of today
    late = rows_by_key(compute_freshness(CFG, AFTER_16, latest))
    assert late[("DK_1", "prices")].status == "behind"
    assert late[("DK_1", "prices")].behind_hours == (utc(2026, 11, 7, 21) - utc(2026, 11, 6, 22, 45)).total_seconds() / 3600
    early = rows_by_key(compute_freshness(CFG, BEFORE_16, latest))
    assert early[("DK_1", "prices")].status == "ok" and early[("DK_1", "prices")].behind_hours == 0.0


def test_actuals_are_behind_when_older_than_the_allowed_lag() -> None:
    latest = everything_at(AFTER_16, utc(2026, 11, 6, 10), utc(2026, 11, 7, 22, 45), utc(2026, 10, 31, 23))  # 7 h old, limit 6 h
    rows = rows_by_key(compute_freshness(CFG, AFTER_16, latest))
    assert rows[("DE", "load_actual")].status == "behind" and rows[("DE", "load_actual")].behind_hours == 1.0
    assert rows[("DE", "prices")].status == "ok"


def test_exactly_at_the_threshold_is_ok() -> None:
    now = AFTER_16
    latest = everything_at(now, now - timedelta(hours=6), utc(2026, 11, 7, 21), utc(2026, 10, 31, 23))
    assert {r.status for r in compute_freshness(CFG, now, latest)} == {"ok"}


def test_weather_is_behind_when_more_than_a_day_older_than_its_last_expected_hour() -> None:
    ok = rows_by_key(compute_freshness(CFG, AFTER_16, everything_at(AFTER_16, AFTER_16, AFTER_16 + timedelta(days=1), utc(2026, 10, 30, 23))))
    assert ok[("NO_2", "weather")].status == "ok"  # one day older than 31 Oct 23:00: still inside the allowed lag
    late = rows_by_key(compute_freshness(CFG, AFTER_16, everything_at(AFTER_16, AFTER_16, AFTER_16 + timedelta(days=1), utc(2026, 10, 30, 22))))
    assert late[("NO_2", "weather")].status == "behind" and late[("NO_2", "weather")].behind_hours == 1.0


def cfg_with_overrides(*pairs: tuple[str, int]):
    inc = replace(CFG.global_.incremental, freshness_overrides=tuple(pairs))
    return replace(CFG, global_=replace(CFG.global_, incremental=inc))


def test_an_override_replaces_the_default_limit_of_that_series_only() -> None:
    latest = everything_at(AFTER_16, utc(2026, 11, 6, 10), utc(2026, 11, 7, 22, 45), utc(2026, 10, 31, 23))  # actuals 7 h old
    cfg = cfg_with_overrides(("DE/load_actual", 8))
    rows = rows_by_key(compute_freshness(cfg, AFTER_16, latest))
    assert rows[("DE", "load_actual")].status == "ok"  # 7 h old, limit 8 h
    assert rows[("DK_1", "load_actual")].status == "behind"  # default 6 h
    assert rows[("DE", "generation_actual/B16")].status == "behind"  # the override was for load only


def test_a_measure_key_covers_every_production_type_and_the_specific_key_wins() -> None:
    latest = everything_at(AFTER_16, utc(2026, 11, 6, 10), utc(2026, 11, 7, 22, 45), utc(2026, 10, 31, 23))
    cfg = cfg_with_overrides(("DK_1/generation_actual", 8), ("DK_1/generation_actual/B18", 2))
    rows = rows_by_key(compute_freshness(cfg, AFTER_16, latest))
    assert rows[("DK_1", "generation_actual/B16")].status == "ok" and rows[("DK_1", "generation_actual/B19")].status == "ok"
    assert rows[("DK_1", "generation_actual/B18")].status == "behind" and rows[("DK_1", "generation_actual/B18")].behind_hours == 5.0


def test_overrides_work_for_day_ahead_and_weather_series_too() -> None:
    latest = everything_at(AFTER_16, utc(2026, 11, 6, 15), utc(2026, 11, 6, 22, 45), utc(2026, 10, 29, 23))  # prices a day short, weather 2 days short
    plain = rows_by_key(compute_freshness(CFG, AFTER_16, latest))
    assert plain[("DE", "prices")].status == "behind" and plain[("NO_2", "weather")].status == "behind"
    cfg = cfg_with_overrides(("DE/prices", 24), ("NO_2/weather", 72))
    rows = rows_by_key(compute_freshness(cfg, AFTER_16, latest))
    assert rows[("DE", "prices")].status == "ok" and rows[("NO_2", "weather")].status == "ok"
    assert rows[("DK_1", "prices")].status == "behind"


def test_without_overrides_the_result_is_the_old_one() -> None:
    latest = everything_at(AFTER_16, utc(2026, 11, 6, 10), utc(2026, 11, 6, 22, 45), utc(2026, 10, 30, 22))
    assert compute_freshness(CFG, AFTER_16, latest) == compute_freshness(cfg_with_overrides(), AFTER_16, latest)


def test_never_loaded_series_are_absent_not_behind() -> None:
    latest = everything_at(AFTER_16, utc(2026, 11, 6, 15), utc(2026, 11, 7, 22, 45), utc(2026, 10, 31, 23))
    del latest.quantities[("IT_NORD", "generation_actual", "B18")]
    rows = rows_by_key(compute_freshness(CFG, AFTER_16, latest))
    absent = rows[("IT_NORD", "generation_actual/B18")]
    assert (absent.status, absent.latest, absent.behind_hours) == ("absent", None, 0.0)


def test_report_marks_behind_series_and_summarises() -> None:
    latest = everything_at(AFTER_16, utc(2026, 11, 6, 10), utc(2026, 11, 7, 22, 45), utc(2026, 10, 31, 23))
    del latest.quantities[("NO_2", "generation_actual", "B16")]
    text = "\n".join(format_report(compute_freshness(CFG, AFTER_16, latest)))
    assert "<-- BEHIND" in text and "absent" in text
    assert text.splitlines()[-1].startswith("freshness: ") and "behind" in text.splitlines()[-1]
