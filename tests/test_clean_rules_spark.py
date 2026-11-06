"""Spark tests for each clean-layer rule, on tiny made-up DataFrames. Marked `spark`: python -m pytest -m spark

Every number below is invented to exercise one rule. No database, no network.
"""

from datetime import UTC, datetime, timedelta

import pytest

pytestmark = pytest.mark.spark

from pipelines.processing import hourly_rules as r  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    from pipelines.common.spark import get_spark

    session = get_spark("test-clean-rules")
    yield session
    session.stop()


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


def epoch(moment: datetime) -> int:
    return int(moment.timestamp())


def by_hour(df, *cols):
    """{epoch second: tuple of cols}; collected datetimes are avoided (PySpark returns local-time naive ones)."""
    rows = df.select(df["utc_timestamp"].cast("long").alias("e"), *cols).collect()
    return {row["e"]: tuple(row[c.split(".")[-1]] if isinstance(c, str) else row[i + 1] for i, c in enumerate(cols)) for row in rows}


# ---------- weighted hourly mean, incomplete hour, parallel series ----------

INTERVALS = "zone_id string, utc_timestamp timestamp, resolution_minutes int, series_key string, value double"


def intervals(spark, rows):
    return spark.createDataFrame([(z, t, m, k, v) for z, t, m, k, v in rows], INTERVALS)


def test_weighted_hourly_mean_uses_each_rows_own_resolution(spark) -> None:
    rows = (
        [("DK_1", utc(2025, 10, 1, 0, q), 15, "s", v) for q, v in [(0, 10.0), (15, 20.0), (30, 30.0), (45, 40.0)]]  # four 15-minute rows
        + [("DK_1", utc(2025, 10, 1, 1), 60, "s", 50.0)]  # one hourly row
        + [("DK_1", utc(2025, 10, 1, 2), 30, "s", 10.0), ("DK_1", utc(2025, 10, 1, 2, 30), 15, "s", 40.0), ("DK_1", utc(2025, 10, 1, 2, 45), 15, "s", 80.0)]
    )
    hourly = r.hourly_intervals(intervals(spark, rows), ["zone_id"])
    r.check_no_parallel_series(hourly, ["zone_id"])
    got = {row["e"]: (row["value"], row["covered_minutes"], row["mtu_minutes"]) for row in hourly.selectExpr("CAST(utc_timestamp AS BIGINT) AS e", "value", "CAST(covered_minutes AS INT) AS covered_minutes", "mtu_minutes").collect()}
    assert got[epoch(utc(2025, 10, 1, 0))] == (25.0, 60, 15)
    assert got[epoch(utc(2025, 10, 1, 1))] == (50.0, 60, 60)
    value, covered, mtu = got[epoch(utc(2025, 10, 1, 2))]
    assert value == pytest.approx((10 * 30 + 40 * 15 + 80 * 15) / 60) and (covered, mtu) == (60, 15)  # mixed hour: smallest resolution


def test_an_incomplete_hour_is_missing(spark) -> None:
    rows = [("DK_1", utc(2025, 10, 1, 0, q), 15, "s", 10.0) for q in (0, 15, 30)]  # 45 of 60 minutes
    rows += [("DK_1", utc(2025, 10, 1, 1, q), 15, "s", 20.0) for q in (0, 15, 30, 45)]
    complete = r.complete_hours(r.hourly_intervals(intervals(spark, rows), ["zone_id"]))
    assert list(by_hour(complete, "value")) == [epoch(utc(2025, 10, 1, 1))]
    assert set(complete.columns) == {"zone_id", "utc_timestamp", "value", "mtu_minutes"}


def test_two_series_on_the_same_slot_fail_the_build(spark) -> None:
    rows = [("DE", utc(2025, 10, 1, 0), 60, "auction_1", 10.0), ("DE", utc(2025, 10, 1, 0), 60, "auction_2", 99.0)]
    hourly = r.hourly_intervals(intervals(spark, rows), ["zone_id"])
    with pytest.raises(r.ParallelSeriesError, match="more than one series") as info:
        r.check_no_parallel_series(hourly, ["zone_id"])
    assert "DE" in str(info.value) and "2 series" in str(info.value)


def test_more_than_sixty_minutes_in_one_hour_fails_the_build(spark) -> None:
    rows = [("DE", utc(2025, 10, 1, 0), 60, "s", 10.0), ("DE", utc(2025, 10, 1, 0, 30), 15, "s", 11.0)]  # same series, overlapping slots
    with pytest.raises(r.ParallelSeriesError, match="75 min"):
        r.check_no_parallel_series(r.hourly_intervals(intervals(spark, rows), ["zone_id"]), ["zone_id"])


def test_a_clean_hourly_frame_passes_the_parallel_check(spark) -> None:
    rows = [("DE", utc(2025, 10, 1, h), 60, "s", float(h)) for h in range(3)]
    r.check_no_parallel_series(r.hourly_intervals(intervals(spark, rows), ["zone_id"]), ["zone_id"])


# ---------- timeline ----------


def test_timeline_has_every_hour_of_every_zone(spark) -> None:
    tl = r.build_timeline(spark, {"A": (utc(2015, 1, 1), utc(2015, 1, 1, 23)), "B": (utc(2020, 3, 1), utc(2020, 3, 2))})
    counts = {row["zone_id"]: row["count"] for row in tl.groupBy("zone_id").count().collect()}
    assert counts == {"A": 24, "B": 25}
    b = by_hour(tl.filter("zone_id = 'B'"), "idx")
    assert sorted(v[0] for v in b.values()) == list(range(25)) and b[epoch(utc(2020, 3, 2))] == (24,)


# ---------- price: source switch, German area switch ----------

PRICE_ROWS = "zone_id string, utc_timestamp timestamp, price double"


def run_price(spark, plan_rows, hours, api_rows, opsd_rows):
    timeline = r.build_timeline(spark, {"Z": (hours[0], hours[1])})
    plan = spark.createDataFrame(plan_rows, "zone_id string, valid_from timestamp, valid_to timestamp, source string, area string")
    api = spark.createDataFrame(api_rows, "zone_id string, area string, utc_timestamp timestamp, value double, mtu_minutes int")
    opsd = spark.createDataFrame(opsd_rows, "zone_id string, utc_timestamp timestamp, value double")
    out = r.assign_price(timeline, plan, api, opsd)
    return {row["e"]: (row["price_eur_mwh"], row["price_source"], row["price_area"], row["price_mtu_minutes"]) for row in out.selectExpr("CAST(utc_timestamp AS BIGINT) AS e", "price_eur_mwh", "price_source", "price_area", "price_mtu_minutes").collect()}


def test_price_comes_from_opsd_before_api_from_and_from_the_api_after(spark) -> None:
    api_from = utc(2020, 9, 1, 2)
    plan = [("Z", utc(2020, 9, 1), api_from, "OPSD", "Z"), ("Z", api_from, None, "API", "Z")]
    hours = (utc(2020, 9, 1), utc(2020, 9, 1, 4))
    opsd = [("Z", utc(2020, 9, 1, h), 100.0 + h) for h in range(5)]  # OPSD has a value in every hour, also after api_from
    api = [("Z", "Z", utc(2020, 9, 1, 2), 2.5, 15), ("Z", "Z", utc(2020, 9, 1, 3), 3.5, 60)]  # the API has no value at 04:00
    got = run_price(spark, plan, hours, api, opsd)
    e = lambda h: epoch(utc(2020, 9, 1, h))  # noqa: E731
    assert got[e(0)] == (100.0, "OPSD", "Z", 60) and got[e(1)] == (101.0, "OPSD", "Z", 60)
    assert got[e(2)] == (2.5, "API", "Z", 15)  # in the overlap the API wins over OPSD's 102.0
    assert got[e(3)] == (3.5, "API", "Z", 60)
    assert got[e(4)] == (None, "API", "Z", None)  # after api_from OPSD is NOT used to patch an API hole; source and area are still set


def test_german_price_area_switches_at_the_zone_split(spark) -> None:
    split = utc(2018, 9, 30, 22)
    plan = [("Z", split - timedelta(hours=2), split, "API", "DE_AT_LU"), ("Z", split, None, "API", "DE_LU")]
    api = [("Z", "DE_AT_LU", split - timedelta(hours=2), 1.0, 60), ("Z", "DE_AT_LU", split - timedelta(hours=1), 2.0, 60),
           ("Z", "DE_LU", split, 3.0, 60), ("Z", "DE_LU", split + timedelta(hours=1), 4.0, 15),
           ("Z", "DE_LU", split - timedelta(hours=1), 999.0, 60)]  # a DE_LU value before its window must not be picked
    got = run_price(spark, plan, (split - timedelta(hours=2), split + timedelta(hours=1)), api, [])
    areas = [(got[epoch(split + timedelta(hours=k))][:3]) for k in (-2, -1, 0, 1)]
    assert areas == [(1.0, "API", "DE_AT_LU"), (2.0, "API", "DE_AT_LU"), (3.0, "API", "DE_LU"), (4.0, "API", "DE_LU")]


def test_missing_german_prices_before_the_api_series_starts_stay_empty(spark) -> None:
    plan = [("Z", utc(2015, 1, 1), None, "API", "DE_AT_LU")]
    api = [("Z", "DE_AT_LU", utc(2015, 1, 1, 3), 7.0, 60)]
    got = run_price(spark, plan, (utc(2015, 1, 1), utc(2015, 1, 1, 3)), api, [])
    assert [got[epoch(utc(2015, 1, 1, h))][0] for h in range(4)] == [None, None, None, 7.0]
    assert {v[1:3] for v in got.values()} == {("API", "DE_AT_LU")}


# ---------- wide pivot ----------


def test_to_wide_adds_empty_columns_for_series_without_rows(spark) -> None:
    long = spark.createDataFrame([("Z", utc(2020, 1, 1), "a_mw", 1.5)], "zone_id string, utc_timestamp timestamp, column string, value double")
    wide = r.to_wide(long, ["a_mw", "b_mw"])
    row = wide.collect()[0]
    assert (row["a_mw"], row["b_mw"]) == (1.5, None) and wide.columns == ["zone_id", "utc_timestamp", "a_mw", "b_mw"]


# ---------- gap filling ----------

GAP_COLS = ["price_eur_mwh"]


def fill(spark, values, max_fill=2):
    rows = [("Z", utc(2020, 1, 1) + timedelta(hours=i), i, v) for i, v in enumerate(values)]
    df = spark.createDataFrame(rows, "zone_id string, utc_timestamp timestamp, idx long, price_eur_mwh double")
    out = r.fill_interior_gaps(df, GAP_COLS, max_fill).orderBy("idx").collect()
    return [(row["price_eur_mwh"], row["price_eur_mwh_filled"]) for row in out]


def test_a_one_hour_gap_is_interpolated_and_flagged(spark) -> None:
    assert fill(spark, [10.0, None, 20.0]) == [(10.0, False), (15.0, True), (20.0, False)]


def test_a_two_hour_gap_is_interpolated_linearly(spark) -> None:
    got = fill(spark, [10.0, None, None, 40.0])
    assert [v for v, _ in got] == pytest.approx([10.0, 20.0, 30.0, 40.0]) and [f for _, f in got] == [False, True, True, False]


def test_a_three_hour_gap_stays_empty_as_a_whole(spark) -> None:
    assert fill(spark, [10.0, None, None, None, 50.0]) == [(10.0, False), (None, False), (None, False), (None, False), (50.0, False)]


def test_leading_and_trailing_gaps_are_never_filled(spark) -> None:
    assert fill(spark, [None, 10.0, None, 30.0, None]) == [(None, False), (10.0, False), (20.0, True), (30.0, False), (None, False)]
    assert fill(spark, [None, None, 5.0]) == [(None, False), (None, False), (5.0, False)]
    assert fill(spark, [5.0, None, None]) == [(5.0, False), (None, False), (None, False)]


def test_several_gaps_and_the_fill_limit_are_independent(spark) -> None:
    got = fill(spark, [0.0, None, 2.0, None, None, None, 6.0, None, None, 9.0])
    assert [f for _, f in got] == [False, True, False, False, False, False, False, True, True, False]
    assert got[7][0] == pytest.approx(7.0) and got[8][0] == pytest.approx(8.0)
    assert fill(spark, [1.0, None, 3.0], max_fill=0) == [(1.0, False), (None, False), (3.0, False)]


def test_gaps_are_filled_per_zone_and_per_column(spark) -> None:
    rows = [("A", utc(2020, 1, 1), 0, 1.0, None), ("A", utc(2020, 1, 1, 1), 1, None, 5.0), ("A", utc(2020, 1, 1, 2), 2, 3.0, None),
            ("B", utc(2020, 1, 1), 0, None, 7.0), ("B", utc(2020, 1, 1, 1), 1, 9.0, 8.0)]
    df = spark.createDataFrame(rows, "zone_id string, utc_timestamp timestamp, idx long, x double, y double")
    out = {(row["zone_id"], row["idx"]): (row["x"], row["x_filled"], row["y"], row["y_filled"]) for row in r.fill_interior_gaps(df, ["x", "y"], 2).collect()}
    assert out[("A", 1)] == (2.0, True, 5.0, False) and out[("A", 2)] == (3.0, False, None, False)
    assert out[("B", 0)] == (None, False, 7.0, False)  # zone B's leading gap is not bridged by zone A's values


# ---------- wind total ----------


def wind_frame(spark, rows):
    cols = "zone_id string, idx long"
    names = ["wind_onshore_actual_mw", "wind_offshore_actual_mw", "wind_total_actual_mw", "wind_onshore_forecast_da_mw", "wind_offshore_forecast_da_mw", "wind_total_forecast_da_mw"]
    flags = [n + "_filled" for n in names]
    schema = cols + "".join(f", {n} double" for n in names) + "".join(f", {n} boolean" for n in flags)
    return spark.createDataFrame(rows, schema)


ZONES = ["zone_id string, has_onshore boolean, has_offshore boolean"]


def test_total_wind_sums_the_types_the_zone_has(spark) -> None:
    df = wind_frame(spark, [
        ("BOTH", 0, 100.0, 30.0, None, 90.0, 20.0, None, False, False, False, False, False, False),
        ("BOTH", 1, None, 30.0, None, 90.0, 20.0, None, False, False, False, False, False, False),  # onshore missing -> total missing
        ("ON", 0, 50.0, None, None, 40.0, None, None, False, False, False, False, False, False),  # onshore-only zone
        ("BOTH", 2, 10.0, 5.0, None, 9.0, 4.0, None, True, False, False, False, True, False),  # one part filled
    ])
    zones = spark.createDataFrame([("BOTH", True, True), ("ON", True, False)], ZONES[0])
    out = {(row["zone_id"], row["idx"]): row for row in r.derive_wind_total(df, zones).collect()}
    assert out[("BOTH", 0)]["wind_total_actual_mw"] == 130.0 and out[("BOTH", 0)]["wind_total_forecast_da_mw"] == 110.0
    assert out[("BOTH", 1)]["wind_total_actual_mw"] is None and out[("BOTH", 1)]["wind_total_forecast_da_mw"] == 110.0
    assert out[("ON", 0)]["wind_total_actual_mw"] == 50.0 and out[("ON", 0)]["wind_total_forecast_da_mw"] == 40.0
    assert out[("BOTH", 2)]["wind_total_actual_mw_filled"] is True and out[("BOTH", 2)]["wind_total_forecast_da_mw_filled"] is True
    assert out[("BOTH", 0)]["wind_total_actual_mw_filled"] is False
    assert "has_onshore" not in r.derive_wind_total(df, zones).columns


def test_a_total_that_stays_missing_is_never_flagged_filled(spark) -> None:
    """Regression (found in the real DK_1 data, 2025-04-08): onshore filled, offshore missing -> total NULL, not 'filled'."""
    df = wind_frame(spark, [("BOTH", 0, 10.0, None, None, 9.0, None, None, True, False, False, True, False, False)])
    zones = spark.createDataFrame([("BOTH", True, True)], ZONES[0])
    row = r.derive_wind_total(df, zones).collect()[0]
    assert row["wind_total_actual_mw"] is None and row["wind_total_actual_mw_filled"] is False
    assert row["wind_total_forecast_da_mw"] is None and row["wind_total_forecast_da_mw_filled"] is False


def test_a_zone_with_a_direct_total_keeps_it(spark) -> None:
    df = wind_frame(spark, [("GB", 0, None, None, 777.0, None, None, None, False, False, True, False, False, False)])
    zones = spark.createDataFrame([("GB", False, False)], ZONES[0])
    row = r.derive_wind_total(df, zones).collect()[0]
    assert (row["wind_total_actual_mw"], row["wind_total_actual_mw_filled"], row["wind_total_forecast_da_mw"]) == (777.0, True, None)


# ---------- weather ----------

RAW_WEATHER = "zone_id string, point_id string, variable string, utc_timestamp timestamp, value double"


def weather(spark, rows, n_points=3):
    raw = spark.createDataFrame(rows, RAW_WEATHER)
    points = spark.createDataFrame([("Z", n_points)], "zone_id string, n_points long")
    out = r.weather_zone_hourly(raw, points)
    return {row["e"]: row for row in out.withColumn("e", out["utc_timestamp"].cast("long")).collect()}


def three_points(variable, hour_values):
    """Raw rows for three points whose values at each hour are base, base+3, base+6 (their mean is base+3)."""
    return [("Z", p, variable, utc(2019, 7, 15, h), base + off) for h, base in hour_values.items() for p, off in (("a", 0.0), ("b", 3.0), ("c", 6.0))]


def test_preceding_hour_variables_take_the_value_at_t_plus_one_hour(spark) -> None:
    rows = three_points("shortwave_radiation", {10: 100.0, 11: 200.0, 12: 300.0}) + three_points("precipitation", {10: 1.0, 11: 2.0, 12: 3.0})
    got = weather(spark, rows)
    # clean 10:00 takes the raw 11:00 value (mean 203), clean 11:00 takes raw 12:00 (mean 303); there is no clean 12:00
    assert got[epoch(utc(2019, 7, 15, 10))]["shortwave_radiation_wm2"] == pytest.approx(203.0)
    assert got[epoch(utc(2019, 7, 15, 11))]["shortwave_radiation_wm2"] == pytest.approx(303.0)
    assert got[epoch(utc(2019, 7, 15, 10))]["precipitation_mm"] == pytest.approx(5.0)
    assert epoch(utc(2019, 7, 15, 12)) not in got and epoch(utc(2019, 7, 15, 9)) in got  # clean 09:00 takes raw 10:00


def test_instantaneous_variables_average_the_values_at_t_and_t_plus_one_hour(spark) -> None:
    rows = three_points("temperature_2m", {10: 10.0, 11: 20.0, 12: 40.0})
    got = weather(spark, rows)
    assert got[epoch(utc(2019, 7, 15, 10))]["temperature_2m_c"] == pytest.approx((13.0 + 23.0) / 2)  # mean of raw T and T+1 over 3 points
    assert got[epoch(utc(2019, 7, 15, 11))]["temperature_2m_c"] == pytest.approx((23.0 + 43.0) / 2)
    assert epoch(utc(2019, 7, 15, 12)) not in got or got[epoch(utc(2019, 7, 15, 12))]["temperature_2m_c"] is None  # no raw value at 13:00
    assert epoch(utc(2019, 7, 15, 9)) not in got or got[epoch(utc(2019, 7, 15, 9))]["temperature_2m_c"] is None  # no raw value at 09:00


def test_all_points_are_required(spark) -> None:
    rows = three_points("shortwave_radiation", {10: 100.0, 11: 200.0})
    rows = [row for row in rows if not (row[1] == "c" and row[3] == utc(2019, 7, 15, 11))]  # point c has no value at 11:00
    got = weather(spark, rows)
    assert got[epoch(utc(2019, 7, 15, 9))]["shortwave_radiation_wm2"] == pytest.approx(103.0)
    assert epoch(utc(2019, 7, 15, 10)) not in got  # clean 10:00 would need all 3 raw values at 11:00
    two_of_three = weather(spark, three_points("temperature_2m", {10: 10.0, 11: 20.0})[:5])  # five of the six values only
    assert epoch(utc(2019, 7, 15, 10)) not in two_of_three


def test_all_five_weather_columns_exist_even_without_data(spark) -> None:
    got = weather(spark, three_points("cloud_cover", {10: 50.0, 11: 70.0}))
    row = got[epoch(utc(2019, 7, 15, 10))]
    assert row["cloud_cover_pct"] == pytest.approx(((50 + 3) + (70 + 3)) / 2)
    assert row["shortwave_radiation_wm2"] is None and set(r.WEATHER_COLUMNS) <= set(row.asDict())


def test_weather_means_are_per_zone(spark) -> None:
    rows = [("A", p, "precipitation", utc(2020, 1, 1, 1), v) for p, v in (("a", 1.0), ("b", 2.0))] + [("B", "a", "precipitation", utc(2020, 1, 1, 1), 9.0)]
    raw = spark.createDataFrame(rows, RAW_WEATHER)
    points = spark.createDataFrame([("A", 2), ("B", 1)], "zone_id string, n_points long")
    out = {row["zone_id"]: row["precipitation_mm"] for row in r.weather_zone_hourly(raw, points).collect()}
    assert out == {"A": 1.5, "B": 9.0}
