"""Spark tests: they start a real local Spark session (slow), so they are marked and skipped by default.

Run them separately:   python -m pytest -m spark
The data are tiny, made-up rows; the JDBC and PostgreSQL parts are exercised by the smoke job itself
(python -m pipelines.processing.spark_smoke), not here.
"""

from datetime import UTC, datetime

import pytest

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def spark():
    from pipelines.common.spark import get_spark

    session = get_spark("test-spark-smoke")
    yield session
    session.stop()


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


def make_df(spark, rows):
    from pyspark.sql import functions as F

    df = spark.createDataFrame(rows, "ts string, resolution_minutes int, value double")
    return df.withColumn("utc_timestamp", F.to_timestamp("ts")).drop("ts")


# made-up prices: hour 00 = four 15-minute rows, hour 01 = one 60-minute row,
# hour 02 = two 15-minute rows only (incomplete hour), hour 03 = rows of 30 + 15 + 15 minutes (unequal weights)
ROWS = [
    ("2025-10-01T00:00:00+00:00", 15, 10.0), ("2025-10-01T00:15:00+00:00", 15, 20.0),
    ("2025-10-01T00:30:00+00:00", 15, 30.0), ("2025-10-01T00:45:00+00:00", 15, 40.0),
    ("2025-10-01T01:00:00+00:00", 60, 50.0),
    ("2025-10-01T02:00:00+00:00", 15, 10.0), ("2025-10-01T02:15:00+00:00", 15, 30.0),
    ("2025-10-01T03:00:00+00:00", 30, 10.0), ("2025-10-01T03:30:00+00:00", 15, 40.0), ("2025-10-01T03:45:00+00:00", 15, 80.0),
]


def collect_by_epoch(df):
    rows = df.selectExpr("CAST(hour_utc AS BIGINT) AS e", "value_hourly", "CAST(covered_minutes AS INT) AS c", "CAST(n_intervals AS INT) AS n", "is_complete").collect()
    return {r["e"]: (r["value_hourly"], r["c"], r["n"], r["is_complete"]) for r in rows}


def test_hourly_average_uses_each_rows_own_resolution(spark) -> None:
    from pipelines.processing.spark_smoke import hourly_average

    result = collect_by_epoch(hourly_average(make_df(spark, ROWS)))
    base = int(utc(2025, 10, 1).timestamp())
    assert len(result) == 4
    assert result[base] == (25.0, 60, 4, True)  # mean of 10, 20, 30, 40
    assert result[base + 3600] == (50.0, 60, 1, True)  # one hourly value is itself
    assert result[base + 7200] == (20.0, 30, 2, False)  # incomplete hour: mean of what exists, flagged
    assert result[base + 10800] == (pytest.approx((10 * 30 + 40 * 15 + 80 * 15) / 60), 60, 3, True)  # weights 30/15/15 minutes


def test_the_result_does_not_depend_on_a_date(spark) -> None:
    """The same rows a year apart (the 15-minute regime of DE_LU started 2025-09-30) average the same way."""
    from pipelines.processing.spark_smoke import hourly_average

    later = [(ts.replace("2025-10-01", "2023-03-05"), res, v) for ts, res, v in ROWS]
    a = sorted(v[:3] for v in collect_by_epoch(hourly_average(make_df(spark, ROWS))).values())
    b = sorted(v[:3] for v in collect_by_epoch(hourly_average(make_df(spark, later))).values())
    assert a == b


def test_session_is_utc_everywhere(spark) -> None:
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
    assert spark.sparkContext._jvm.java.lang.System.getProperty("user.timezone") == "UTC"  # noqa: SLF001
    assert spark.sparkContext.master == "local[4]"


def test_hour_of_a_utc_timestamp_is_the_utc_hour(spark) -> None:
    from pyspark.sql import functions as F

    df = make_df(spark, [("2025-10-01T23:00:00+00:00", 60, 1.0), ("2025-10-02T00:00:00+00:00", 60, 2.0), ("2025-10-26T01:00:00+00:00", 60, 3.0)])
    got = {r["e"]: r["h"] for r in df.select(F.col("utc_timestamp").cast("long").alias("e"), F.hour("utc_timestamp").alias("h")).collect()}
    assert got == {int(utc(2025, 10, 1, 23).timestamp()): 23, int(utc(2025, 10, 2).timestamp()): 0, int(utc(2025, 10, 26, 1).timestamp()): 1}


def test_the_jdbc_driver_is_on_the_classpath(spark) -> None:
    driver = spark.sparkContext._jvm.java.lang.Class.forName("org.postgresql.Driver")  # noqa: SLF001
    assert driver.getName() == "org.postgresql.Driver"


def test_python_workers_use_the_venv_interpreter(spark) -> None:
    import sys

    paths = spark.sparkContext.parallelize([0], 1).map(lambda _: __import__("sys").executable).collect()
    assert paths == [sys.executable]
