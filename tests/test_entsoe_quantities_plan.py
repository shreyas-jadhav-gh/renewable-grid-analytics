"""Tests for quantity chunk planning, request parameters and the series guards (no network, no database)."""

from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import pytest

from pipelines.common.config import load_zones
from pipelines.ingestion import entsoe_quantities as eq
from pipelines.ingestion.entsoe_quantities import (
    ConsumptionSeriesError,
    QuantityChunk,
    UnexpectedSeriesError,
    check_series,
    drop_zero_consumption,
    parse_quantity_document,
    plan_quantity_chunks,
    quantity_params,
)

FIXTURES = Path(__file__).parent / "fixtures" / "entsoe"
NOW = datetime(2026, 11, 2, 12, 0, tzinfo=UTC)


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


def plan(**kwargs):
    return plan_quantity_chunks(load_zones(), now=NOW, **kwargs)


# ---------- planning ----------


def test_full_plan_counts_per_measure_match_the_estimate() -> None:
    chunks, skipped = plan()
    assert skipped == ["GB_GBN"]
    assert Counter(c.measure for c in chunks) == {
        "load_actual": 96,  # 4 zones x 24 half-years (2015 H1 .. 2026 H2)
        "load_forecast_da": 96,
        "generation_actual": 288,  # x 3 production types
        "generation_forecast_da": 96,  # one request returns every type
    }
    assert len(chunks) == 576


def test_every_measure_starts_in_2015_not_at_api_from() -> None:
    chunks, _ = plan()
    for measure in eq.KINDS:
        assert min(c.start for c in chunks if c.measure == measure) == utc(2015, 1, 1)


def test_chunks_are_aligned_half_years_and_the_last_one_ends_at_the_end_of_this_month() -> None:
    chunks, _ = plan(zone_ids=["DK_1"], measures=["load_actual"])
    assert [(c.start.month, c.start.day) for c in chunks] == [(1, 1), (7, 1)] * 12
    assert chunks[-1].start == utc(2026, 7, 1) and chunks[-1].end == utc(2026, 12, 1)
    assert all(a.end == b.start for a, b in zip(chunks, chunks[1:]))


def test_german_quantities_use_the_germany_only_area_without_a_split() -> None:
    chunks, _ = plan(zone_ids=["DE"])
    assert {c.area for c in chunks} == {"DE"}
    de_load = [c for c in chunks if c.measure == "load_actual"]
    assert len(de_load) == 24 and de_load[0].start == utc(2015, 1, 1)


def test_other_zones_use_their_own_area() -> None:
    chunks, _ = plan()
    assert {(c.zone_id, c.area) for c in chunks} == {("DK_1", "DK_1"), ("DE", "DE"), ("IT_NORD", "IT_NORD"), ("NO_2", "NO_2")}


def test_actual_generation_has_one_chunk_per_production_type() -> None:
    chunks, _ = plan(zone_ids=["IT_NORD"], measures=["generation_actual"])
    assert Counter(c.psr_type for c in chunks) == {"B16": 24, "B18": 24, "B19": 24}
    assert all(c.allowed_psr == ("B16", "B18", "B19") for c in chunks)


def test_forecast_generation_chunk_asks_for_no_type_but_allows_the_zone_types() -> None:
    chunks, _ = plan(zone_ids=["NO_2"], measures=["generation_forecast_da"])
    assert all(c.psr_type is None and c.allowed_psr == ("B16", "B18", "B19") for c in chunks)


def test_load_chunks_allow_no_production_type() -> None:
    chunks, _ = plan(measures=["load_actual", "load_forecast_da"])
    assert all(c.psr_type is None and c.allowed_psr == () for c in chunks)


def test_start_and_end_only_clip_and_september_2020_is_one_chunk() -> None:
    chunks, _ = plan(zone_ids=["DK_1"], measures=["load_actual"], start=utc(2020, 9, 1), end=utc(2020, 10, 1))
    assert [(c.start, c.end) for c in chunks] == [(utc(2020, 9, 1), utc(2020, 10, 1))]


def test_a_range_across_a_half_year_boundary_is_cut_there() -> None:
    chunks, _ = plan(zone_ids=["DK_1"], measures=["load_actual"], start=utc(2016, 5, 1), end=utc(2016, 8, 1))
    assert [(c.start, c.end) for c in chunks] == [(utc(2016, 5, 1), utc(2016, 7, 1)), (utc(2016, 7, 1), utc(2016, 8, 1))]


def test_gb_is_skipped_even_when_named() -> None:
    chunks, skipped = plan(zone_ids=["GB_GBN"])
    assert chunks == [] and skipped == ["GB_GBN"]


def test_unknown_measure_is_refused() -> None:
    with pytest.raises(ValueError, match="Unknown measure"):
        plan(measures=["load_actaul"])


# ---------- parameters and paths ----------


def chunk(measure: str, psr: str | None = None, area: str = "DE", allowed: tuple[str, ...] = ()) -> QuantityChunk:
    return QuantityChunk("DE", area, utc(2020, 9, 1), utc(2020, 10, 1), measure, psr, allowed)


def test_load_params_use_the_out_domain_and_no_psr_type() -> None:
    assert quantity_params(chunk("load_actual")) == {"documentType": "A65", "processType": "A16", "outBiddingZone_Domain": "10Y1001A1001A83F"}
    assert quantity_params(chunk("load_forecast_da"))["processType"] == "A01"


def test_generation_params_use_in_domain_and_psr_type_only_when_per_type() -> None:
    actual = quantity_params(chunk("generation_actual", "B16"))
    assert actual == {"documentType": "A75", "processType": "A16", "in_Domain": "10Y1001A1001A83F", "psrType": "B16"}
    forecast = quantity_params(chunk("generation_forecast_da"))
    assert forecast == {"documentType": "A69", "processType": "A01", "in_Domain": "10Y1001A1001A83F"}
    with pytest.raises(ValueError):
        quantity_params(chunk("generation_actual"))


def test_raw_path_separates_series_and_fetches(tmp_path: Path) -> None:
    t = datetime(2026, 11, 2, 12, 0, 0, 5, tzinfo=UTC)
    assert eq.raw_path(chunk("generation_actual", "B18"), t, tmp_path) == tmp_path / "DE" / "generation_actual__B18" / "2020-09-01__20261102T120000000005Z.xml"
    assert eq.raw_path(chunk("load_actual"), t, tmp_path).parent.name == "load_actual"


# ---------- guards ----------


def parsed(name: str):
    return parse_quantity_document((FIXTURES / name).read_bytes())


DK = lambda measure, psr=None, allowed=(): QuantityChunk("DK_1", "DK_1", utc(2020, 9, 14), utc(2020, 9, 16), measure, psr, allowed)  # noqa: E731
ALL = ("B16", "B18", "B19")


def test_matching_load_and_generation_answers_pass() -> None:
    check_series(DK("load_actual"), parsed("real_DK_1_load_actual_2020-09-15.xml"))
    check_series(DK("generation_actual", "B16", ALL), parsed("real_DK_1_gen_actual_B16_2020-09-15.xml"))
    check_series(DK("generation_forecast_da", None, ALL), parsed("real_DK_1_wsfc_allpsr_2020-09-15.xml"))


def test_another_areas_answer_is_refused() -> None:
    with pytest.raises(UnexpectedSeriesError, match="area code 10Y1001A1001A82H instead of 10YDK-1--------W"):
        check_series(DK("load_actual"), parsed("real_DE_LU_load_actual_2020-09-15.xml"))


def test_wrong_document_type_is_refused() -> None:
    with pytest.raises(UnexpectedSeriesError, match="document A65/A16 instead of A65/A01"):
        check_series(DK("load_forecast_da"), parsed("real_DK_1_load_actual_2020-09-15.xml"))


def test_load_answer_on_a_generation_request_is_refused_by_direction() -> None:
    with pytest.raises(UnexpectedSeriesError, match="direction out instead of in"):
        check_series(DK("generation_forecast_da", None, ALL), parsed("real_DK_1_load_actual_2020-09-15.xml"))


def test_a_production_type_that_was_not_requested_is_refused() -> None:
    with pytest.raises(UnexpectedSeriesError, match="production type B16 .*requested B19"):
        check_series(DK("generation_actual", "B19", ALL), parsed("real_DK_1_gen_actual_B16_2020-09-15.xml"))


def test_a_production_type_outside_the_zone_list_is_refused() -> None:
    with pytest.raises(UnexpectedSeriesError, match="production type B18"):
        check_series(DK("generation_forecast_da", None, ("B16", "B19")), parsed("real_DK_1_wsfc_allpsr_2020-09-15.xml"))


def test_unexpected_unit_is_refused() -> None:
    result = parse_quantity_document((FIXTURES / "real_DK_1_load_actual_2020-09-15.xml").read_bytes().replace(b"<quantity_Measure_Unit.name>MAW<", b"<quantity_Measure_Unit.name>KWH<"))
    with pytest.raises(UnexpectedSeriesError, match="unit 'KWH'"):
        check_series(DK("load_actual"), result)


def test_a_zero_consumption_series_is_dropped_and_the_rest_passes() -> None:
    result = parsed("real_DE_AT_LU_gen_actual_B16_2016-06-15.xml")
    c = QuantityChunk("DE", "DE_AT_LU", utc(2016, 6, 14), utc(2016, 6, 16), "generation_actual", "B16", ALL)
    rows, dropped = drop_zero_consumption(c, result)
    assert len(dropped) == 1 and "|out|" in dropped[0]
    assert set(rows["direction"]) == {"in"} and len(rows) == 96
    with pytest.raises(UnexpectedSeriesError):  # without the drop, the consumption series is refused by direction
        check_series(c, result)
    check_series(c, result, ignore_keys=dropped)


def test_a_consumption_series_with_values_fails_the_chunk() -> None:
    xml = (FIXTURES / "real_DE_AT_LU_gen_actual_B16_2016-06-15.xml").read_bytes()
    # make the single consumption point non-zero: the only "<quantity>0</quantity>" of the file belongs to it
    assert xml.count(b"<quantity>0</quantity>") == 1
    result = parse_quantity_document(xml.replace(b"<quantity>0</quantity>", b"<quantity>12.5</quantity>"))
    c = QuantityChunk("DE", "DE_AT_LU", utc(2016, 6, 14), utc(2016, 6, 16), "generation_actual", "B16", ALL)
    with pytest.raises(ConsumptionSeriesError, match="non-zero"):
        drop_zero_consumption(c, result)


def test_zero_consumption_rule_applies_only_to_actual_generation() -> None:
    result = parsed("real_DK_1_load_actual_2020-09-15.xml")  # a direction-out series, but on a load measure
    rows, dropped = drop_zero_consumption(DK("load_actual"), result)
    assert dropped == [] and len(rows) == 24
