"""Spark tests for each quality rule, on tiny made-up frames. Marked `spark`: python -m pytest -m spark

Every number below is invented to exercise one rule. No database, no network. Thresholds come from config/zones.yaml, so a
change there that breaks a rule's meaning shows up here.
"""

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

pytestmark = pytest.mark.spark

from pyspark.sql.types import BooleanType, DoubleType, StringType, StructField, StructType, TimestampType  # noqa: E402

from pipelines.common.config import load_zones  # noqa: E402
from pipelines.processing import hourly_rules as hr  # noqa: E402
from pipelines.processing import quality_rules as q  # noqa: E402

START = datetime(2020, 1, 1, tzinfo=UTC)
CFG = load_zones()
QC = CFG.global_.quality
ZONES = CFG.zones
SCHEMA = StructType(
    [StructField("zone_id", StringType()), StructField("utc_timestamp", TimestampType())]
    + [StructField(c, DoubleType()) for c in hr.VALUE_COLUMNS]
    + [StructField(c + "_filled", BooleanType()) for c in hr.VALUE_COLUMNS]
)


@pytest.fixture(scope="module")
def spark():
    from pipelines.common.spark import get_spark

    session = get_spark("test-quality-rules")
    yield session
    session.stop()


def _at(spec, i):
    return spec[i] if isinstance(spec, (list, tuple)) else spec


def make(spark, zone: str, n: int, **cols):
    """n consecutive hours from START for one zone. A column is a number (every hour) or a list (None = empty); `<col>_filled` too."""
    rows = []
    for i in range(n):
        values = [_at(cols[c], i) if c in cols else None for c in hr.VALUE_COLUMNS]
        flags = [bool(_at(cols.get(c + "_filled", False), i)) for c in hr.VALUE_COLUMNS]
        rows.append((zone, START + timedelta(hours=i), *[None if v is None else float(v) for v in values], *flags))
    return spark.createDataFrame(rows, SCHEMA)


def hits(flag_df) -> dict[tuple[str, int, str, str], tuple[str, float | None, str]]:
    """{(zone, hour index since START, column, rule): (severity, value, detail)}; instants are compared as epoch seconds."""
    base = int(START.timestamp())
    out = {}
    for r in flag_df.select("zone_id", flag_df["utc_timestamp"].cast("long").alias("e"), "column_name", "rule", "severity", "value", "detail").collect():
        out[(r["zone_id"], (r["e"] - base) // 3600, r["column_name"], r["rule"])] = (r["severity"], r["value"], r["detail"])
    return out


def hours_of(found, rule: str, column: str, zone: str = "DE") -> list[int]:
    return sorted(h for (z, h, c, r) in found if z == zone and c == column and r == rule)


# ---------- bounds ----------


def test_negative_generation_flags_actuals_and_forecasts_but_not_zero(spark) -> None:
    df = make(spark, "DE", 4, solar_actual_mw=[-1, 0, 5, 5], wind_total_forecast_da_mw=[3, 3, -0.5, 3], wind_onshore_actual_mw=[0, 0, 0, 0])
    found = hits(q.negative_generation(df))
    assert hours_of(found, "negative_generation", "solar_actual_mw") == [0]
    assert hours_of(found, "negative_generation", "wind_total_forecast_da_mw") == [2]
    assert hours_of(found, "negative_generation", "wind_onshore_actual_mw") == []
    assert found[("DE", 0, "solar_actual_mw", "negative_generation")][:2] == ("error", -1.0)


def test_load_not_positive_flags_zero_and_negative(spark) -> None:
    df = make(spark, "DK_1", 4, load_actual_mw=[0, -5, 1, None], load_forecast_da_mw=[2000, 2000, 0, 2000])
    found = hits(q.load_not_positive(df))
    assert hours_of(found, "load_not_positive", "load_actual_mw", "DK_1") == [0, 1]
    assert hours_of(found, "load_not_positive", "load_forecast_da_mw", "DK_1") == [2]
    assert found[("DK_1", 0, "load_actual_mw", "load_not_positive")][0] == "error"


def test_price_limits_are_inclusive(spark) -> None:
    df = make(spark, "DE", 6, price_eur_mwh=[-500.01, -500, 0, 4000, 4000.01, None])
    found = hits(q.price_outside_limits(df, QC))
    assert hours_of(found, "price_outside_limits", "price_eur_mwh") == [0, 4]
    assert found[("DE", 0, "price_eur_mwh", "price_outside_limits")][0] == "error"


def test_price_placeholder_flags_the_exact_value_only(spark) -> None:
    df = make(spark, "GB_GBN", 4, price_eur_mwh=[999, 998.99, 960, 999.0])
    found = hits(q.price_placeholder(df, QC))
    assert hours_of(found, "price_placeholder", "price_eur_mwh", "GB_GBN") == [0, 3]
    assert found[("GB_GBN", 0, "price_eur_mwh", "price_placeholder")][0] == "warning"
    assert hits(q.price_placeholder(df, replace(QC, price_placeholders=()))) == {}


# ---------- runs ----------


def test_with_run_length_counts_each_run_and_breaks_on_gaps_and_changes(spark) -> None:
    from pyspark.sql import functions as F

    df = make(spark, "DE", 8, load_actual_mw=[5, 5, 5, 7, 7, None, 7, 7])
    runs = q.with_run_length(df, F.col("load_actual_mw"), F.lit(True))
    got = {r["e"]: r["_run"] for r in runs.select(runs["utc_timestamp"].cast("long").alias("e"), "_run").collect()}
    base = int(START.timestamp())
    assert [got[base + 3600 * i] for i in range(8)] == [3, 3, 3, 2, 2, None, 2, 2]


def test_price_zero_run_needs_the_configured_length_and_ignores_filled_hours(spark) -> None:
    n = QC.zero_run_hours
    price = [0.0] * n + [5.0] + [0.0] * (n - 1) + [5.0] + [0.0] * n
    filled = [False] * len(price)
    filled[2 * n + 1 + 3] = True  # the third run starts at 2n+1; one interpolated zero inside it breaks it into pieces shorter than n
    df = make(spark, "GB_GBN", len(price), price_eur_mwh=price, price_eur_mwh_filled=filled)
    found = hits(q.price_zero_run(df, QC))
    assert hours_of(found, "price_zero_run", "price_eur_mwh", "GB_GBN") == list(range(n))  # only the first run reaches n hours
    sev, value, detail = found[("GB_GBN", 0, "price_eur_mwh", "price_zero_run")]
    assert (sev, value) == ("warning", 0.0) and f"{n} hours" in detail


def test_stuck_value_per_column_type_and_materiality(spark) -> None:
    n_load, n_solar = QC.stuck_load_hours, QC.stuck_solar_hours
    load = [1000.0] * n_load + [1001.0] + [2000.0] * (n_load - 1)  # one run of the limit, one just short
    df = make(spark, "DE", len(load), load_actual_mw=load)
    found = hits(q.stuck_value(df, QC, ZONES))
    assert hours_of(found, "stuck_value", "load_actual_mw") == list(range(n_load))
    assert found[("DE", 0, "load_actual_mw", "stuck_value")][0] == "warning"
    # solar: a high value repeated counts, a noise-floor value repeated (below 1 percent of the zone maximum) and zeros do not
    # The zone maximum is 5000, so 1 percent is 50: a repeated 3000 is flagged, a repeated 30 is below the floor, zeros are normal.
    solar = [5000.0] + [0.0] * 3 + [3000.0] * n_solar + [0.0] * n_solar + [30.0] * n_solar
    df = make(spark, "DE", len(solar), solar_actual_mw=solar)
    found = hits(q.stuck_value(df, QC, ZONES))
    assert hours_of(found, "stuck_value", "solar_actual_mw") == list(range(4, 4 + n_solar))  # the 3000 run; zeros and the 30 run are not flagged


def test_stuck_value_skips_filled_hours_and_exempt_zones(spark) -> None:
    n = QC.stuck_wind_hours
    wind = [200.0] * n
    filled = [False] * n
    filled[2] = True  # an interpolated hour breaks the run into 2 and n-3
    de = make(spark, "DE", n, wind_total_actual_mw=wind, wind_total_actual_mw_filled=filled)
    it = make(spark, "IT_NORD", n, wind_total_actual_mw=wind)
    both = de.unionByName(it)
    assert hits(q.stuck_value(both, QC, ZONES)) == {}  # DE broken by the filled hour, IT_NORD exempt from stuck_wind
    unbroken = make(spark, "DE", n, wind_total_actual_mw=wind).unionByName(it)
    found = hits(q.stuck_value(unbroken, QC, ZONES))
    assert hours_of(found, "stuck_value", "wind_total_actual_mw", "DE") == list(range(n))
    assert hours_of(found, "stuck_value", "wind_total_actual_mw", "IT_NORD") == []


# ---------- solar at night ----------


def test_solar_at_night_needs_darkness_on_both_sides_and_a_share_of_the_maximum(spark) -> None:
    n = 200
    solar = [100.0] * n
    rad = [300.0] * n
    for h, s in zip(range(190, 196), [10, 10, 10, 4, 10, 10]):
        solar[h], rad[h] = float(s), 0.0
    df = make(spark, "DK_1", n, solar_actual_mw=solar, shortwave_radiation_wm2=rad)
    found = hits(q.solar_at_night(df, QC))
    # dark at 190..195; an hour needs the hours before and after dark too: 191..194. Hour 193 has 4 (< 5 percent of 100).
    assert hours_of(found, "solar_at_night", "solar_actual_mw", "DK_1") == [191, 192, 194]
    assert found[("DK_1", 191, "solar_actual_mw", "solar_at_night")][:2] == ("warning", 10.0)


def test_solar_at_night_needs_a_week_of_history_and_radiation(spark) -> None:
    short = make(spark, "DK_1", 24, solar_actual_mw=[100.0] * 24, shortwave_radiation_wm2=[0.0] * 24)
    assert hits(q.solar_at_night(short, QC)) == {}  # fewer than 168 hours in the window
    no_weather = make(spark, "GB_GBN", 200, solar_actual_mw=[100.0] * 200)
    assert hits(q.solar_at_night(no_weather, QC)) == {}  # GB_GBN has no weather: nothing to compare with


# ---------- spikes ----------


def test_spike_flags_a_far_value_but_not_a_near_one_or_a_flat_series(spark) -> None:
    n = 200
    price = [30.0 + (i % 5) for i in range(n)]  # 30..34: median 32, MAD 1
    price[100] = 100.0  # far: z about 46, distance 68
    price[120] = 47.0  # z about 10.1 but only 15 EUR/MWh from the median: under the 20 EUR/MWh floor
    price[140] = 100.0
    filled = [False] * n
    filled[140] = True  # an interpolated hour is never flagged
    load = [1000.0 + (i % 5) for i in range(n)]  # median 1002, MAD 1
    load[100] = 1200.0  # distance 198 > 10 percent of the median
    load[110] = 1090.0  # z about 59 but distance 88 < 100 (10 percent of 1002)
    df = make(spark, "DE", n, price_eur_mwh=price, price_eur_mwh_filled=filled, load_actual_mw=load, wind_total_actual_mw=[500.0] * n)
    found = hits(q.spike_mad(df, QC))
    assert hours_of(found, "spike_mad", "price_eur_mwh") == [100]
    assert hours_of(found, "spike_mad", "load_actual_mw") == [100]
    assert hours_of(found, "spike_mad", "wind_total_actual_mw") == []  # flat series: MAD 0, cannot be scored
    sev, value, detail = found[("DE", 100, "price_eur_mwh", "spike_mad")]
    assert (sev, value) == ("info", 100.0) and "robust z" in detail


# ---------- forecast gaps ----------


def test_forecast_gap_uses_the_zones_own_percentages_and_exemptions(spark) -> None:
    n = 200  # the rule needs 168 hours of history before it scores, so the gaps sit at hours 180 and 181
    zones = {}
    for zone in ("DE", "DK_1", "IT_NORD"):
        wind_fc = [100.0] * n
        wind_fc[180] = 80.0  # 20 percent of the rolling maximum (100)
        wind_fc[181] = 60.0  # 40 percent
        load_fc = [1000.0] * n
        load_fc[180] = 700.0  # 30 percent of the rolling mean
        load_fc[181] = 850.0  # 15 percent
        zones[zone] = make(spark, zone, n, wind_total_actual_mw=100.0, wind_total_forecast_da_mw=wind_fc, load_actual_mw=1000.0, load_forecast_da_mw=load_fc)
    df = zones["DE"].unionByName(zones["DK_1"]).unionByName(zones["IT_NORD"])
    found = hits(q.forecast_gap(df, QC, ZONES))
    assert hours_of(found, "forecast_gap", "wind_total_actual_mw", "DE") == [180, 181]  # DE: 15 percent
    assert hours_of(found, "forecast_gap", "wind_total_actual_mw", "DK_1") == [181]  # DK_1: 30 percent
    assert hours_of(found, "forecast_gap", "wind_total_actual_mw", "IT_NORD") == []  # exempt
    assert hours_of(found, "forecast_gap", "load_actual_mw", "IT_NORD") == [180]  # load: 20 percent, not exempt
    sev, value, detail = found[("DE", 181, "wind_total_actual_mw", "forecast_gap")]
    assert (sev, value) == ("info", 40.0) and "percent" in detail  # value = actual minus forecast


# ---------- all rules together ----------


def test_all_flags_has_the_table_shape_and_only_known_severities(spark) -> None:
    df = make(spark, "GB_GBN", 6, price_eur_mwh=[999, 5, 5, 5, 5, 5], load_actual_mw=[0, 100, 101, 102, 103, 104], solar_actual_mw=[-3, 1, 1, 1, 1, 1])
    out = q.all_flags(df, QC, ZONES, datetime(2026, 11, 6, tzinfo=UTC))
    assert out.columns == [*q.FLAG_COLUMNS, "built_at"]
    rows = out.collect()
    assert {r["rule"] for r in rows} == {"price_placeholder", "load_not_positive", "negative_generation"}
    assert {r["severity"] for r in rows} == {"warning", "error"}
    assert all(r["detail"] for r in rows)
