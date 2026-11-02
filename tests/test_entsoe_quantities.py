"""Tests for the ENTSO-E quantities parser.

`real_*.xml` fixtures are real one-day answers saved from live probes (see tests/fixtures/entsoe); the
small documents built here use MADE-UP numbers.
"""

from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
import pytest

from pipelines.ingestion.entsoe_common import DuplicateSeriesError, EntsoeParseError
from pipelines.ingestion.entsoe_quantities import parse_quantity_document

FIXTURES = Path(__file__).parent / "fixtures" / "entsoe"


def parse(name: str):
    return parse_quantity_document((FIXTURES / name).read_bytes())


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


# ---------- real documents ----------


def test_hourly_load_has_24_rows_with_direction_domain_and_unit() -> None:
    result = parse("real_DK_1_load_actual_2020-09-15.xml")
    rows = result.rows
    assert len(rows) == 24 and set(rows["resolution_minutes"]) == {60}
    assert rows["utc_timestamp"].iloc[0] == utc(2020, 9, 14, 22)  # the day starts at 00:00 CEST = 22:00 UTC
    assert rows["utc_timestamp"].iloc[-1] == utc(2020, 9, 15, 21)
    (series,) = result.series
    assert (series.psr_type, series.direction, series.domain, series.unit) == ("-", "out", "10YDK-1--------W", "MAW")
    assert series.key == "A65|A16|A04|-|out|10YDK-1--------W|A03|MAW"


def test_a03_repeat_fills_the_hours_between_points_and_counts_them() -> None:
    """DK_1 solar has 17 points for 24 hours; night hours repeat the last point (0), which is right for solar."""
    result = parse("real_DK_1_gen_actual_B16_2020-09-15.xml")
    by_time = result.rows.set_index("utc_timestamp")["value"]
    assert len(by_time) == 24 and result.filled_positions == 7 and result.missing_positions == 0
    assert by_time[utc(2020, 9, 15, 4)] == pytest.approx(0.07)  # position 7
    assert by_time[utc(2020, 9, 15, 5)] == pytest.approx(11.81)  # position 8
    assert by_time[utc(2020, 9, 15, 11)] == pytest.approx(462.72)  # position 14, the noon peak
    assert by_time[utc(2020, 9, 15, 21)] == 0  # after the last point (0 at position 22) the 0 repeats
    assert by_time[utc(2020, 9, 14, 23)] == 0  # position 1 = 0 repeated until position 7


def test_german_15_minute_load_keeps_native_resolution() -> None:
    result = parse("real_DE_LU_load_actual_2020-09-15.xml")
    rows = result.rows
    assert len(rows) == 96 and set(rows["resolution_minutes"]) == {15}
    assert rows["utc_timestamp"].diff().dropna().eq(pd.Timedelta(minutes=15)).all()
    assert result.series[0].domain == "10Y1001A1001A82H"


def test_forecast_document_without_psr_type_keeps_all_three_types_apart() -> None:
    result = parse("real_DE_LU_wsfc_allpsr_2020-09-15.xml")
    assert sorted(s.psr_type for s in result.series) == ["B16", "B18", "B19"]
    assert len(result.rows) == 3 * 96
    assert result.rows.groupby("psr_type").size().to_dict() == {"B16": 96, "B18": 96, "B19": 96}
    assert result.rows["series_key"].nunique() == 3
    assert {s.document_type for s in result.series} == {"A69"} and {s.process_type for s in result.series} == {"A01"}
    assert {s.key.split("|")[2] for s in result.series} == {"A93", "A94"}  # wind / solar business types


def test_one_point_series_is_one_value_repeated_over_the_period() -> None:
    """NO_2 B16 and B18 forecasts are a single 0 repeated for 24 hours: all-zero series, flagged as such."""
    result = parse("real_NO_2_wsfc_allpsr_2020-09-15.xml")
    info = {s.psr_type: s for s in result.series}
    assert (info["B16"].n_values, info["B16"].all_zero) == (24, True)
    assert (info["B18"].n_values, info["B18"].all_zero) == (24, True)
    assert info["B19"].all_zero is False
    assert result.filled_positions == 23 + 23 + 0


def test_consumption_series_is_kept_with_direction_out_and_all_zero() -> None:
    result = parse("real_DE_AT_LU_gen_actual_B16_2016-06-15.xml")
    directions = {s.direction: s for s in result.series}
    assert set(directions) == {"in", "out"}
    assert directions["out"].all_zero is True and directions["out"].n_values == 96
    assert directions["in"].all_zero is False
    assert directions["in"].key != directions["out"].key  # different keys, so the primary key keeps them apart
    assert result.rows.duplicated(["utc_timestamp", "resolution_minutes", "series_key"]).sum() == 0


def test_acknowledgement_document_is_an_empty_result() -> None:
    result = parse("real_IT_NORD_gen_actual_B18_2020-09-15.xml")
    assert result.rows.empty and result.series == [] and result.n_timeseries == 0
    assert isinstance(result.rows["utc_timestamp"].dtype, pd.DatetimeTZDtype)  # typed, so time filters still work


def test_german_load_forecast_2016_is_also_15_minute() -> None:
    result = parse("real_DE_load_fc_2016-06-15.xml")
    assert set(result.rows["resolution_minutes"]) == {15} and len(result.rows) == 96
    assert result.series[0].key.startswith("A65|A01|")


# ---------- small made-up documents ----------


def doc(series: str, doc_type: str = "A75", process: str = "A16") -> bytes:
    return (
        '<?xml version="1.0" encoding="utf-8"?>'
        '<GL_MarketDocument xmlns="urn:iec62325.351:tc57wg16:451-6:generationloaddocument:3:0">'
        f"<type>{doc_type}</type><process.processType>{process}</process.processType>{series}</GL_MarketDocument>"
    ).encode()


def ts(points: str, *, domain: str = "inBiddingZone_Domain.mRID", psr: str | None = "B19", curve: str = "A01",
       resolution: str = "PT60M", end: str = "2020-09-15T03:00Z", unit: str = "MAW", code: str = "10YDK-1--------W") -> str:
    psr_xml = f"<MktPSRType><psrType>{psr}</psrType></MktPSRType>" if psr else ""
    return (
        f"<TimeSeries><mRID>1</mRID><businessType>A01</businessType><{domain}>{code}</{domain}>"
        f"<quantity_Measure_Unit.name>{unit}</quantity_Measure_Unit.name><curveType>{curve}</curveType>{psr_xml}"
        f"<Period><timeInterval><start>2020-09-15T00:00Z</start><end>{end}</end></timeInterval>"
        f"<resolution>{resolution}</resolution>{points}</Period></TimeSeries>"
    )


def pts(*values: tuple[int, float]) -> str:
    return "".join(f"<Point><position>{p}</position><quantity>{v}</quantity></Point>" for p, v in values)


def test_a01_missing_position_stays_missing() -> None:
    result = parse_quantity_document(doc(ts(pts((1, 10), (3, 30)))))
    assert result.rows["value"].tolist() == [10, 30]
    assert result.rows["utc_timestamp"].tolist() == [utc(2020, 9, 15, 0), utc(2020, 9, 15, 2)]
    assert result.missing_positions == 1 and result.filled_positions == 0


def test_a03_without_position_one_is_an_error() -> None:
    with pytest.raises(EntsoeParseError, match="A03 without position 1"):
        parse_quantity_document(doc(ts(pts((2, 5)), curve="A03")))


def test_unknown_resolution_is_refused_not_guessed() -> None:
    with pytest.raises(EntsoeParseError, match="Unsupported resolution"):
        parse_quantity_document(doc(ts(pts((1, 1)), resolution="PT30M", end="2020-09-15T01:00Z")))


def test_two_series_that_cannot_be_told_apart_raise() -> None:
    same = ts(pts((1, 10), (2, 11), (3, 12)))
    with pytest.raises(DuplicateSeriesError):
        parse_quantity_document(doc(same + same))


def test_same_interval_but_different_psr_type_is_two_series_not_a_duplicate() -> None:
    both = ts(pts((1, 10)), psr="B18") + ts(pts((1, 20)), psr="B19")
    result = parse_quantity_document(doc(both))
    assert sorted(result.rows["psr_type"]) == ["B18", "B19"] and result.n_timeseries == 2


def test_in_and_out_for_the_same_type_are_two_series() -> None:
    both = ts(pts((1, 10))) + ts(pts((1, 0)), domain="outBiddingZone_Domain.mRID")
    result = parse_quantity_document(doc(both))
    assert sorted(result.rows["direction"]) == ["in", "out"]


def test_series_without_or_with_both_domain_elements_is_an_error() -> None:
    no_domain = ts(pts((1, 1))).replace("<inBiddingZone_Domain.mRID>10YDK-1--------W</inBiddingZone_Domain.mRID>", "")
    with pytest.raises(EntsoeParseError, match="exactly one of"):
        parse_quantity_document(doc(no_domain))
    both = ts(pts((1, 1))).replace("<quantity_Measure_Unit", "<outBiddingZone_Domain.mRID>X</outBiddingZone_Domain.mRID><quantity_Measure_Unit")
    with pytest.raises(EntsoeParseError, match="exactly one of"):
        parse_quantity_document(doc(both))


def test_load_series_has_psr_dash() -> None:
    result = parse_quantity_document(doc(ts(pts((1, 5)), psr=None, domain="outBiddingZone_Domain.mRID"), "A65"))
    assert result.rows["psr_type"].tolist() == ["-"]


def test_position_outside_the_period_is_an_error() -> None:
    with pytest.raises(EntsoeParseError, match="outside 1..3"):
        parse_quantity_document(doc(ts(pts((4, 1)))))


def test_other_root_and_invalid_xml_are_parse_errors() -> None:
    with pytest.raises(EntsoeParseError, match="Unexpected document"):
        parse_quantity_document(b'<Publication_MarketDocument xmlns="urn:x"/>')
    with pytest.raises(EntsoeParseError, match="Not valid XML"):
        parse_quantity_document(b"<GL_MarketDocument")
