"""Tests for the pure helpers of pipelines.quality.weather_verification.

Series built here are MADE UP (synthetic) to test the maths; no result of the real data is asserted.
"""

from datetime import UTC, datetime, timedelta

import numpy as np
import pandas as pd
import pytest

from pipelines.quality.weather_verification import (
    expected_hours,
    lag_correlations,
    missing_split,
    night_mask,
    solar_elevation_deg,
)


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


# ---------- solar position ----------


def test_sun_is_high_at_the_equator_at_noon_on_the_equinox() -> None:
    el = solar_elevation_deg(pd.DatetimeIndex([utc(2019, 3, 20, 12)]), 0.0, 0.0)
    assert el[0] > 87  # the sun is nearly overhead (equinox was at 21:58 UTC, so not exactly 90)


def test_midsummer_noon_in_denmark_matches_the_textbook_angle() -> None:
    # Esbjerg, lat 55.5, lon 8.5: solar noon is about 11:25 UTC; elevation = 90 - 55.5 + 23.44 = 57.9 degrees
    el = solar_elevation_deg(pd.DatetimeIndex([utc(2019, 6, 21, 11, 25)]), 55.5, 8.5)
    assert el[0] == pytest.approx(57.9, abs=0.5)


def test_midwinter_noon_and_midnight_in_denmark() -> None:
    el = solar_elevation_deg(pd.DatetimeIndex([utc(2019, 12, 21, 11, 25), utc(2019, 12, 21, 0)]), 55.5, 8.5)
    assert el[0] == pytest.approx(90 - 55.5 - 23.44, abs=0.6)  # about 11 degrees
    assert el[1] < -30


def test_night_needs_the_sun_below_minus_3_at_both_ends_of_the_preceding_hour() -> None:
    times = pd.date_range("2019-06-21", periods=24, freq="h", tz="UTC")
    before = solar_elevation_deg(times - timedelta(hours=1), 55.5, 8.5)
    now = solar_elevation_deg(times, 55.5, 8.5)
    mask = night_mask(times, 55.5, 8.5)
    assert (mask == ((before < -3) & (now < -3))).all()
    boundary = (now < -3) & (before >= -3)  # the sun sets during this averaging interval: not night
    assert boundary.any() and not mask[boundary].any()
    assert mask[0]  # 00:00 UTC in Denmark at midsummer: the sun is about 11 degrees below the horizon


# ---------- alignment ----------


def test_lag_correlations_finds_a_one_hour_shift() -> None:
    rng = np.random.default_rng(0)
    index = pd.date_range("2019-01-01", periods=500, freq="h", tz="UTC")
    radiation = pd.Series(rng.random(500) * 800, index=index)
    generation = radiation.shift(-1).dropna()  # made up: generation at T equals radiation stamped T+1
    result = lag_correlations(generation, radiation)
    assert set(result) == {-1, 0, 1}
    assert result[1][0] == pytest.approx(1.0)
    assert max(result, key=lambda k: result[k][0]) == 1
    assert result[0][0] < 0.5 and result[-1][0] < 0.5
    assert result[1][1] == 499


def test_lag_correlations_uses_only_hours_present_in_both() -> None:
    index = pd.date_range("2019-01-01", periods=10, freq="h", tz="UTC")
    radiation = pd.Series(np.arange(10.0), index=index).drop(index[4])
    generation = pd.Series(np.arange(10.0), index=index)
    n = lag_correlations(generation, radiation, lags=(0,))[0][1]
    assert n == 9


# ---------- completeness ----------


def test_expected_hours_counts_a_half_open_range() -> None:
    assert expected_hours(utc(2015, 1, 1), utc(2015, 1, 2)) == 24
    assert expected_hours(utc(2015, 1, 1), utc(2026, 11, 1)) == 103_728  # 4,322 days


NOW = utc(2026, 11, 6)
START, END = utc(2015, 1, 1), utc(2026, 11, 1)


def test_missing_split_complete_series() -> None:
    assert missing_split(utc(2026, 10, 31, 23), 103_728, START, END, NOW) == (103_728, 0, 0)


def test_missing_split_recent_tail_is_not_yet_published() -> None:
    # the last 48 hours (30-31 Oct) are missing: they start within 8 days of now
    last = utc(2026, 10, 29, 23)
    assert missing_split(last, 103_728 - 48, START, END, NOW) == (103_728, 48, 0)


def test_missing_split_an_old_tail_and_interior_holes_are_gaps() -> None:
    assert missing_split(utc(2026, 10, 31, 23), 103_728 - 3, START, END, NOW) == (103_728, 0, 3)  # interior holes
    assert missing_split(utc(2026, 10, 29, 23), 103_728 - 48, START, END, utc(2026, 12, 20)) == (103_728, 0, 48)  # tail is old by then


def test_missing_split_recent_tail_plus_a_hole() -> None:
    assert missing_split(utc(2026, 10, 30, 23), 103_728 - 24 - 5, START, END, NOW) == (103_728, 24, 5)
