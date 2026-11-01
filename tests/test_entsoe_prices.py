"""Tests for the ENTSO-E price parser. Fixtures in tests/fixtures/entsoe are hand-made with MADE-UP prices."""

from datetime import UTC, datetime
from pathlib import Path

import pytest

from pipelines.ingestion.entsoe_prices import DuplicateSeriesError, PriceParseError, parse_price_document

FIXTURES = Path(__file__).parent / "fixtures" / "entsoe"


def parse(name: str):
    return parse_price_document((FIXTURES / name).read_bytes())


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


def test_a01_hourly_day_is_converted_exactly_to_utc() -> None:
    result = parse("a01_hourly_24.xml")
    rows = result.rows
    assert len(rows) == 24 and result.n_timeseries == 1
    assert rows["utc_timestamp"].iloc[0] == utc(2020, 9, 14, 22)  # period start, no local-time shift
    assert rows["utc_timestamp"].iloc[-1] == utc(2020, 9, 15, 21)
    assert str(rows["utc_timestamp"].dt.tz) == "UTC"
    assert (rows["resolution_minutes"] == 60).all() and (rows["currency"] == "EUR").all()
    assert rows["value"].iloc[0] == 11.0 and rows["value"].iloc[-1] == 34.0  # made-up 10 + position
    assert rows["series_key"].iloc[0] == "A62|A01|-|EUR|MWH|A01"
    assert result.missing_positions == 0 and result.filled_positions == 0


def test_a01_missing_positions_stay_missing() -> None:
    result = parse("a01_missing_positions.xml")
    assert len(result.rows) == 22
    assert result.missing_positions == 2
    hours = set(result.rows["utc_timestamp"])
    assert utc(2020, 9, 15, 0) not in hours and utc(2020, 9, 15, 1) not in hours  # positions 3 and 4


def test_a03_missing_position_repeats_the_previous_value() -> None:
    result = parse("a03_missing_positions.xml")
    values = result.rows["value"].tolist()
    assert len(values) == 24
    assert values[:5] == [50.0, 51.0, 51.0, 51.0, 40.0]  # positions 3-4 repeat position 2
    assert values[5:23] == [40.0] * 18  # positions 6-23 repeat position 5
    assert values[23] == 45.0
    assert result.filled_positions == 20 and result.missing_positions == 0
    assert result.rows["series_key"].iloc[0].endswith("|A03")


def test_a03_without_position_one_is_an_error() -> None:
    with pytest.raises(PriceParseError, match="position 1"):
        parse("a03_missing_first_position.xml")


def test_15_minute_document_keeps_native_resolution() -> None:
    rows = parse("a01_15min_96.xml").rows
    assert len(rows) == 96
    assert (rows["resolution_minutes"] == 15).all()
    assert rows["utc_timestamp"].iloc[0] == utc(2025, 9, 30, 22, 0)
    assert rows["utc_timestamp"].iloc[1] == utc(2025, 9, 30, 22, 15)
    assert rows["utc_timestamp"].iloc[-1] == utc(2025, 10, 1, 21, 45)
    assert rows["value"].iloc[1] == 20.2  # not averaged


def test_dst_spring_day_has_23_hours() -> None:
    rows = parse("dst_spring_23.xml").rows
    assert len(rows) == 23
    assert rows["utc_timestamp"].iloc[0] == utc(2020, 3, 28, 23)
    assert rows["utc_timestamp"].iloc[-1] == utc(2020, 3, 29, 21)
    assert rows["utc_timestamp"].diff().dropna().eq(rows["utc_timestamp"].diff().dropna().iloc[0]).all()


def test_dst_autumn_day_has_25_hours_without_a_repeated_hour() -> None:
    rows = parse("dst_autumn_25.xml").rows
    assert len(rows) == 25 and rows["utc_timestamp"].is_unique
    assert rows["utc_timestamp"].iloc[-1] == utc(2020, 10, 25, 22)


def test_two_periods_across_the_changeover_are_contiguous() -> None:
    rows = parse("dst_two_periods.xml").rows
    assert len(rows) == 49 and rows["utc_timestamp"].is_unique
    steps = rows["utc_timestamp"].diff().dropna()
    assert steps.eq(steps.iloc[0]).all()  # one-hour steps, no gap, no overlap
    assert rows["utc_timestamp"].iloc[25] == utc(2020, 10, 25, 23)


def test_parallel_series_are_both_kept_and_distinguishable() -> None:
    result = parse("two_series_same_interval.xml")
    rows = result.rows
    assert result.n_timeseries == 2 and len(rows) == 48
    assert sorted(rows["series_key"].unique()) == ["A62|A01|1|EUR|MWH|A01", "A62|A01|2|EUR|MWH|A01"]
    first_hour = rows[rows["utc_timestamp"] == utc(2020, 9, 14, 22)].set_index("series_key")["value"]
    assert first_hour["A62|A01|1|EUR|MWH|A01"] == 11.0 and first_hour["A62|A01|2|EUR|MWH|A01"] == 501.0


def test_series_that_cannot_be_told_apart_raise() -> None:
    with pytest.raises(DuplicateSeriesError, match="48 rows"):
        parse("duplicate_series.xml")


def test_hourly_and_quarter_hourly_series_for_the_same_hour_are_both_kept() -> None:
    rows = parse("mixed_60_and_15.xml").rows
    assert sorted(rows["resolution_minutes"].tolist()) == [15, 15, 15, 15, 60]
    hourly = rows[rows["resolution_minutes"] == 60]
    assert hourly["utc_timestamp"].iloc[0] == utc(2025, 9, 30, 22) and hourly["value"].iloc[0] == 30.0


@pytest.mark.parametrize("name", ["no_matching_data.xml"])
def test_acknowledgement_document_is_an_empty_result(name: str) -> None:
    result = parse(name)
    assert result.rows.empty and result.n_timeseries == 0
    assert list(result.rows.columns) == ["utc_timestamp", "resolution_minutes", "series_key", "value", "currency"]


def test_currency_is_read_from_the_document_and_unexpected_ones_warn() -> None:
    result = parse("non_eur_currency.xml")
    assert result.rows["currency"].tolist() == ["GBP"]
    assert result.rows["series_key"].iloc[0] == "A62|A01|-|GBP|MWH|A01"
    assert len(result.warnings) == 1 and "GBP" in result.warnings[0]


def test_unknown_resolution_is_refused_not_guessed() -> None:
    with pytest.raises(PriceParseError, match="PT7M"):
        parse("unknown_resolution.xml")


def test_invalid_xml_raises_a_parse_error() -> None:
    with pytest.raises(PriceParseError, match="Not valid XML"):
        parse_price_document(b"<oops")


def test_sequences_in_the_document_are_reported() -> None:
    assert parse("two_series_same_interval.xml").sequences == {"1", "2"}
    assert parse("single_sequence_1.xml").sequences == {"1"}
    assert parse("a01_hourly_24.xml").sequences == {"-"}  # no sequence element
