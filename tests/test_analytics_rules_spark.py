"""Spark tests for each analytics rule, on tiny made-up DataFrames. Marked `spark`: python -m pytest -m spark

Every number below is invented to exercise one rule; the expected values are worked out by hand in the comments.
No database, no network.
"""

import math
from datetime import UTC, date, datetime, timedelta

import pytest

pytestmark = pytest.mark.spark

from pipelines.common.config import AnalyticsConfig  # noqa: E402
from pipelines.processing import analytics_rules as a  # noqa: E402

CONFIG = AnalyticsConfig()  # deep negative -100, unstable below 10 EUR/MWh, daily volatility from 18 price hours
BUILT = datetime(2026, 11, 6, tzinfo=UTC)
VF_ZONES = {"DE": ("wind", "solar"), "DK_1": ("wind",)}
CLEAN_SCHEMA = (
    "zone_id string, utc_timestamp timestamp, price_eur_mwh double, price_area string, price_mtu_minutes int, load_actual_mw double, "
    "load_forecast_da_mw double, wind_total_actual_mw double, wind_total_forecast_da_mw double, solar_actual_mw double, solar_forecast_da_mw double"
)


@pytest.fixture(scope="module")
def spark():
    from pipelines.common.spark import get_spark

    session = get_spark("test-analytics-rules")
    session.conf.set("spark.sql.shuffle.partitions", "2")  # tiny frames: 200 shuffle partitions made each test take about 35 s
    yield session
    session.stop()


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


def hours(start: datetime, n: int) -> list[datetime]:
    return [start + timedelta(hours=i) for i in range(n)]


def row(zone: str, ts: datetime, price=None, load=None, wind=None, solar=None) -> tuple:
    return (zone, ts, price, zone, 60, load, None, wind, None, solar, None)


def zone_info(spark):
    return spark.createDataFrame(
        [("DE", "Europe/Berlin", True), ("DK_1", "Europe/Copenhagen", True), ("NO_2", "Europe/Oslo", False)],
        "zone_id string, tz string, has_solar boolean",
    )


def flags(spark, rows=()):
    return spark.createDataFrame(list(rows), "zone_id string, utc_timestamp timestamp, severity string")


def scores(spark, rows=()):
    return spark.createDataFrame(list(rows), "zone_id string, utc_timestamp timestamp, is_anomaly boolean")


def hourly(spark, rows, flag_rows=(), score_rows=()):
    """The analytics hourly frame (helper columns still attached) built from invented clean rows."""
    clean = spark.createDataFrame(rows, CLEAN_SCHEMA)
    return a.build_hourly(clean, flags(spark, flag_rows), scores(spark, score_rows), zone_info(spark), CONFIG, BUILT)


def by_epoch(df, *cols):
    """{epoch second: tuple of cols}; collected datetimes are avoided (PySpark returns local-time naive ones)."""
    rows = df.select(df["utc_timestamp"].cast("long").alias("_e"), *cols).collect()
    return {r["_e"]: tuple(r[c] for c in cols) for r in rows}


def epoch(moment: datetime) -> int:
    return int(moment.timestamp())


def period(spark, rows, flag_rows=(), keys=a.MONTH_KEYS):
    h = a.add_kpi_columns(hourly(spark, rows, flag_rows))
    d = a.daily_metrics(h, CONFIG, BUILT)
    return a.period_metrics(h, d, keys, CONFIG, VF_ZONES, BUILT).collect()


# ---------- value factor ----------


def test_value_factor_on_a_hand_computed_example(spark) -> None:
    # 4 hours with price and wind: prices 10,20,30,40; wind 10,20,30,40 MW.
    # generation-weighted price = (10*10 + 20*20 + 30*30 + 40*40) / 100 = 3000/100 = 30; time-weighted = 25; value factor = 1.2.
    # A 5th hour has price 1000 but NO wind: it must leave BOTH means out. A 6th hour has an error flag: also left out.
    t = hours(utc(2025, 1, 15, 0), 6)
    rows = [row("DE", t[i], price=10.0 * (i + 1), wind=10.0 * (i + 1), load=1000.0) for i in range(4)]
    rows += [row("DE", t[4], price=1000.0, load=1000.0), row("DE", t[5], price=-500.0, wind=500.0, load=1000.0)]
    (r,) = period(spark, rows, flag_rows=[("DE", t[5], "error")])
    assert r["value_factor_wind"] == pytest.approx(1.2)
    assert r["value_factor_wind_hours"] == 4
    assert r["value_factor_wind_mean_price_eur_mwh"] == pytest.approx(25.0)
    assert r["value_factor_wind_unstable"] is False
    assert r["price_mean_eur_mwh"] == pytest.approx((10 + 20 + 30 + 40 + 1000) / 5)  # the time-weighted mean keeps the hour without wind
    assert r["value_factor_solar"] is None and r["value_factor_solar_hours"] == 0  # material zone, but no solar hour: no ratio, 0 hours


def test_value_factor_is_null_where_the_technology_is_not_material(spark) -> None:
    rows = [row("NO_2", t, price=10.0, wind=5.0, load=100.0) for t in hours(utc(2025, 1, 15, 0), 3)]
    (r,) = period(spark, rows)
    assert r["value_factor_wind"] is None and r["value_factor_wind_hours"] is None and r["value_factor_wind_unstable"] is None


def test_value_factor_near_zero_mean_price_is_flagged_not_hidden(spark) -> None:
    # prices -2 and 4, equal wind: mean price 1 (< 10 EUR/MWh) -> ratio 1.0 is shown but marked unstable
    t = hours(utc(2025, 1, 15, 0), 2)
    (r,) = period(spark, [row("DE", t[0], price=-2.0, wind=1.0, load=10.0), row("DE", t[1], price=4.0, wind=1.0, load=10.0)])
    assert r["value_factor_wind"] == pytest.approx(1.0)
    assert r["value_factor_wind_unstable"] is True


# ---------- deciles ----------


def test_share_band_deciles_per_zone_and_ties(spark) -> None:
    t = hours(utc(2025, 1, 15, 0), 20)
    rows = [row("DE", t[i], price=1.0, load=100.0, wind=float(i + 1), solar=0.0) for i in range(20)]  # share 0.01 .. 0.20, all different
    rows += [row("DK_1", t[i], price=1.0, load=100.0, wind=50.0, solar=0.0) for i in range(10)]  # all equal -> same band
    rows += [row("DK_1", t[10], price=1.0)]  # no load, no share -> no band
    h = hourly(spark, rows)
    got = by_epoch(h.filter("zone_id = 'DE'"), "share_band")
    assert [got[epoch(t[i])][0] for i in range(20)] == [math.ceil((i + 1) / 2) for i in range(20)]  # two hours per band: 1,1,2,2,...,10,10
    dk = h.filter("zone_id = 'DK_1'").select("share_band").collect()
    assert sorted(str(r["share_band"]) for r in dk) == ["10"] * 10 + ["None"]


# ---------- local time, 23- and 25-hour days ----------


def test_a_23_hour_local_day(spark) -> None:
    # Berlin spring forward: Sunday 2025-03-30 has 23 hours, local midnight = 2025-03-29 23:00 UTC; the day ends at 2025-03-30 22:00 UTC.
    t = hours(utc(2025, 3, 29, 22), 26)  # from 22:00 UTC on the 29th (= 23:00 local on the 29th) to 23:00 UTC on the 30th
    rows = [row("DE", x, price=float(i), load=100.0, wind=10.0) for i, x in enumerate(t)]
    h = a.add_kpi_columns(hourly(spark, rows))
    local = by_epoch(h, "local_date", "local_hour")
    assert local[epoch(utc(2025, 3, 29, 22))] == (date(2025, 3, 29), 23)
    assert local[epoch(utc(2025, 3, 29, 23))] == (date(2025, 3, 30), 0)  # UTC evening is already the next local day
    days = {r["local_date"]: r for r in a.daily_metrics(h, CONFIG, BUILT).collect()}
    assert days[date(2025, 3, 30)]["hours_in_day"] == 23 and days[date(2025, 3, 30)]["hours_in_timeline"] == 23
    assert days[date(2025, 3, 29)]["hours_in_day"] == 24 and days[date(2025, 3, 29)]["hours_in_timeline"] == 1  # edge day of the frame
    assert days[date(2025, 3, 31)]["hours_in_day"] == 24 and days[date(2025, 3, 31)]["hours_in_timeline"] == 2
    assert days[date(2025, 3, 30)]["day_start_utc"].timestamp() == epoch(utc(2025, 3, 29, 23))


def test_a_25_hour_local_day(spark) -> None:
    # Berlin fall back: Sunday 2025-10-26 has 25 hours, from 2025-10-25 22:00 UTC (midnight CEST) to 2025-10-26 23:00 UTC (midnight CET).
    rows = [row("DE", x, price=float(i), load=100.0, wind=10.0) for i, x in enumerate(hours(utc(2025, 10, 25, 22), 25))]
    h = a.add_kpi_columns(hourly(spark, rows))
    (d,) = a.daily_metrics(h, CONFIG, BUILT).collect()
    assert d["local_date"] == date(2025, 10, 26) and d["hours_in_day"] == 25 and d["hours_in_timeline"] == 25 and d["hours_with_price"] == 25
    local_hours = sorted(r["local_hour"] for r in h.select("local_hour").collect())
    assert local_hours.count(2) == 2  # the repeated 02:00 hour: the UTC timestamp is the key, not the local hour


def test_local_month_and_year_are_cut_at_local_midnight(spark) -> None:
    # 2024-12-31 23:00 UTC is 00:00 on 1 Jan 2025 in Berlin
    h = hourly(spark, [row("DE", utc(2024, 12, 31, 23), price=1.0), row("DE", utc(2024, 12, 31, 22), price=1.0)])
    got = by_epoch(h, "local_year", "local_month", "hour_utc", "local_weekday")
    assert got[epoch(utc(2024, 12, 31, 23))] == (2025, 1, 23, 3)  # Wednesday 1 Jan 2025 -> ISO weekday 3
    assert got[epoch(utc(2024, 12, 31, 22))] == (2024, 12, 22, 2)  # Tuesday 31 Dec 2024


# ---------- daily volatility ----------


def test_daily_volatility_is_the_sample_standard_deviation_and_needs_18_price_hours(spark) -> None:
    # Prices 1..24 in one winter day: sum of squared deviations = 24*(24^2-1)/12 = 1150; sample variance = 1150/23 = 50; std = sqrt(50).
    t = hours(utc(2025, 1, 14, 23), 24)  # Berlin 15 Jan 00:00 to 23:00
    rows = [row("DE", x, price=float(i + 1), load=100.0) for i, x in enumerate(t)]
    # 16 Jan: only 17 price hours -> no volatility
    rows += [row("DE", x, price=float(i), load=100.0) for i, x in enumerate(hours(utc(2025, 1, 15, 23), 17))]
    days = {r["local_date"]: r for r in a.daily_metrics(a.add_kpi_columns(hourly(spark, rows)), CONFIG, BUILT).collect()}
    assert days[date(2025, 1, 15)]["daily_volatility"] == pytest.approx(math.sqrt(50))
    assert days[date(2025, 1, 15)]["price_mean_eur_mwh"] == pytest.approx(12.5)
    assert (days[date(2025, 1, 15)]["price_min_eur_mwh"], days[date(2025, 1, 15)]["price_max_eur_mwh"]) == (1.0, 24.0)
    assert days[date(2025, 1, 16)]["hours_with_price"] == 17 and days[date(2025, 1, 16)]["daily_volatility"] is None


def test_monthly_row_uses_hourly_mean_and_the_mean_of_daily_volatilities(spark) -> None:
    rows = [row("DE", x, price=float(i + 1), load=100.0) for i, x in enumerate(hours(utc(2025, 1, 14, 23), 24))]  # day 1: prices 1..24
    rows += [row("DE", x, price=7.0, load=100.0) for x in hours(utc(2025, 1, 15, 23), 24)]  # day 2: constant 7 -> volatility 0
    (r,) = period(spark, rows)
    assert r["days_in_timeline"] == 2 and r["days_with_volatility"] == 2 and r["hours_in_timeline"] == 48
    assert r["daily_volatility_mean"] == pytest.approx(math.sqrt(50) / 2)
    assert r["price_mean_eur_mwh"] == pytest.approx((300 + 7 * 24) / 48)
    assert r["period_start_utc"].timestamp() == epoch(utc(2025, 1, 14, 23))
    (y,) = period(spark, rows, keys=a.YEAR_KEYS)
    assert y["local_year"] == 2025 and y["hours_with_price"] == 48


# ---------- negative prices ----------


def test_negative_and_deep_negative_flags_and_counts(spark) -> None:
    prices = [-100.0, -100.01, -0.01, 0.0, 5.0, None]
    t = hours(utc(2025, 1, 14, 23), len(prices))
    rows = [row("DE", x, price=p, load=100.0) for x, p in zip(t, prices)]
    got = by_epoch(hourly(spark, rows), "is_negative", "is_deep_negative")
    assert [got[epoch(x)] for x in t] == [(True, True), (True, True), (True, False), (False, False), (False, False), (None, None)]
    (d,) = a.daily_metrics(a.add_kpi_columns(hourly(spark, rows)), CONFIG, BUILT).collect()
    assert (d["negative_hours"], d["deep_negative_hours"], d["hours_with_price"]) == (3, 2, 5)  # zero is not negative; NULL price is not counted


# ---------- error-flag exclusion ----------


def test_error_flagged_hours_leave_every_kpi_but_stay_in_the_hourly_table(spark) -> None:
    t = hours(utc(2025, 1, 14, 23), 3)
    rows = [row("DE", t[0], price=10.0, load=100.0, wind=10.0), row("DE", t[1], price=20.0, load=100.0, wind=10.0), row("DE", t[2], price=-30.0, load=100.0, wind=90.0)]
    h = hourly(spark, rows, flag_rows=[("DE", t[2], "error"), ("DE", t[2], "error"), ("DE", t[0], "warning")])
    got = by_epoch(h, "price_eur_mwh", "is_negative", "has_error_flag", "has_warning_flag")
    assert got[epoch(t[2])] == (-30.0, True, True, False)  # still there, still negative, flagged
    assert got[epoch(t[0])] == (10.0, False, False, True)  # warnings do NOT exclude
    (d,) = a.daily_metrics(a.add_kpi_columns(h), CONFIG, BUILT).collect()
    assert d["price_mean_eur_mwh"] == pytest.approx(15.0) and d["negative_hours"] == 0
    assert (d["hours_in_timeline"], d["hours_with_price"], d["hours_excluded_error"]) == (3, 2, 1)
    (c,) = a.exclusion_counts(h).collect()
    assert (c["hours"], c["price_null_hours"], c["error_flag_hours"], c["error_flag_hours_with_price"]) == (3, 0, 1, 1)


# ---------- residual load and vre_share ----------


def test_residual_load_and_share_with_and_without_a_solar_series(spark) -> None:
    t = utc(2025, 1, 15, 0)
    rows = [
        row("NO_2", t, load=100.0, wind=30.0),  # no solar series: solar counts as 0 -> residual 70, share 0.30
        row("DE", t, load=100.0, wind=30.0),  # has a solar series but this hour is missing -> NULL, not 70
        row("DE", t + timedelta(hours=1), load=100.0, wind=30.0, solar=20.0),  # residual 50, share 0.50
        row("DK_1", t, load=100.0, wind=150.0, solar=10.0),  # share above 1 is kept: 1.6, residual -60
        row("DK_1", t + timedelta(hours=1), load=0.0, wind=5.0, solar=1.0),  # load not positive -> no share
    ]
    h = hourly(spark, rows).select("zone_id", "utc_timestamp", "residual_load_mw", "vre_share").collect()
    got = {(r["zone_id"], int(r["utc_timestamp"].timestamp())): (r["residual_load_mw"], r["vre_share"]) for r in h}
    assert got[("NO_2", epoch(t))] == pytest.approx((70.0, 0.30))
    assert got[("DE", epoch(t))] == (None, None)
    assert got[("DE", epoch(t + timedelta(hours=1)))] == pytest.approx((50.0, 0.50))
    assert got[("DK_1", epoch(t))] == pytest.approx((-60.0, 1.6))
    assert got[("DK_1", epoch(t + timedelta(hours=1)))][1] is None


# ---------- anomaly: not scored is NULL ----------


def test_is_anomaly_is_null_for_hours_that_were_not_scored(spark) -> None:
    t = hours(utc(2025, 1, 15, 0), 3)
    rows = [row("DE", x, price=1.0, load=100.0, wind=1.0) for x in t]
    h = hourly(spark, rows, score_rows=[("DE", t[0], True), ("DE", t[1], False)])
    got = by_epoch(h, "is_anomaly")
    assert [got[epoch(x)][0] for x in t] == [True, False, None]  # "not checked" is not "checked and normal"


def test_output_has_exactly_the_table_columns_and_types(spark) -> None:
    rows = [row("DE", utc(2025, 1, 15, 0), price=1.0, load=100.0, wind=1.0)]
    h = a.add_kpi_columns(hourly(spark, rows))
    d = a.daily_metrics(h, CONFIG, BUILT)
    assert a.hourly_output(h).columns == list(a.HOURLY_TYPES)
    assert a.daily_output(d).columns == list(a.DAILY_TYPES)
    assert a.monthly_output(a.period_metrics(h, d, a.MONTH_KEYS, CONFIG, VF_ZONES, BUILT)).columns == list(a.MONTHLY_TYPES)
    assert a.yearly_output(a.period_metrics(h, d, a.YEAR_KEYS, CONFIG, VF_ZONES, BUILT)).columns == list(a.YEARLY_TYPES)
