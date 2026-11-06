"""Fast tests (no Spark) for the config-driven planning in pipelines.processing.hourly_rules and the DDL file."""

import re
from datetime import UTC, datetime, timedelta

import pytest

from pipelines.common.config import load_zones
from pipelines.ingestion.entsoe_common import REPO_ROOT
from pipelines.processing import hourly_rules as r

CFG = load_zones()
DDL = (REPO_ROOT / "sql" / "008_clean_zone_hourly.sql").read_text(encoding="utf-8")


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


# ---------- the DDL and the code agree on the columns ----------


def ddl_columns() -> list[str]:
    body = DDL.split("CREATE TABLE IF NOT EXISTS clean.zone_hourly (")[1].split("PRIMARY KEY")[0]
    return re.findall(r"^\s{4}([a-z_0-9]+)\s", body, flags=re.MULTILINE)


def test_the_ddl_has_exactly_the_output_columns() -> None:
    assert ddl_columns() == list(r.OUTPUT_COLUMNS)
    assert len(r.OUTPUT_COLUMNS) == 38 and len(r.VALUE_COLUMNS) == 16


def test_every_value_column_has_a_filled_flag() -> None:
    columns = ddl_columns()
    for name in r.VALUE_COLUMNS:
        assert name + "_filled" in columns


def test_flags_are_not_null_and_timestamps_are_timestamptz() -> None:
    assert len(re.findall(r"_filled\s+boolean NOT NULL DEFAULT false", DDL)) == 16
    assert re.search(r"utc_timestamp\s+timestamptz\s+NOT NULL", DDL) and re.search(r"built_at\s+timestamptz\s+NOT NULL", DDL)
    assert not re.findall(r"(?<![\w])timestamp(?![\w])", DDL)  # never a plain "timestamp" type (without time zone)
    assert "%" not in DDL  # the driver would read a percent sign as a parameter
    assert "PRIMARY KEY (zone_id, utc_timestamp)" in DDL and "zone_hourly_staging (LIKE clean.zone_hourly INCLUDING ALL)" in DDL


# ---------- price plan ----------


def plan(zone_id: str):
    return r.price_plan(CFG, CFG.zone(zone_id))


def test_opsd_zones_switch_to_the_api_at_api_from() -> None:
    api_from = CFG.global_.api_from
    for zone_id in ("DK_1", "IT_NORD", "NO_2"):
        first, second = plan(zone_id)
        assert (first.source, first.valid_from, first.valid_to, first.area) == ("OPSD", utc(2015, 1, 1), api_from, zone_id)
        assert (second.source, second.valid_from, second.valid_to, second.area) == ("API", api_from, None, zone_id)


def test_germany_uses_the_api_throughout_and_switches_area_at_the_split() -> None:
    first, second = plan("DE")
    split = utc(2018, 9, 30, 22)
    assert [(p.source, p.area, p.valid_from, p.valid_to) for p in (first, second)] == [
        ("API", "DE_AT_LU", utc(2015, 1, 1), split), ("API", "DE_LU", split, None)]


def test_gb_is_opsd_only_to_its_end() -> None:
    (only,) = plan("GB_GBN")
    assert (only.source, only.area, only.valid_from, only.valid_to) == ("OPSD", "GB_GBN", utc(2015, 1, 1), utc(2020, 9, 30, 23))


@pytest.mark.parametrize("zone_id", ["DK_1", "DE", "IT_NORD", "NO_2", "GB_GBN"])
def test_price_plan_is_contiguous_without_gaps_or_overlaps(zone_id: str) -> None:
    rows = plan(zone_id)
    assert rows[0].valid_from == CFG.zone(zone_id).start
    assert all(a.valid_to == b.valid_from for a, b in zip(rows, rows[1:]))
    assert rows[-1].valid_to == CFG.zone(zone_id).end


# ---------- column maps ----------


def test_quantity_columns_follow_the_clean_block() -> None:
    dk = r.quantity_column_map(CFG.zone("DK_1"))
    assert dk[("generation_actual", "B16")] == "solar_actual_mw" and dk[("generation_forecast_da", "B16")] == "solar_forecast_da_mw"
    assert dk[("generation_actual", "B19")] == "wind_onshore_actual_mw" and dk[("generation_actual", "B18")] == "wind_offshore_actual_mw"
    assert dk[("load_actual", "-")] == "load_actual_mw" and dk[("load_forecast_da", "-")] == "load_forecast_da_mw"
    assert len(dk) == 2 + 2 + 4


def test_no2_has_no_solar_and_ignores_b18_on_purpose() -> None:
    no2 = r.quantity_column_map(CFG.zone("NO_2"))
    assert set(no2.values()) == {"load_actual_mw", "load_forecast_da_mw", "wind_onshore_actual_mw", "wind_onshore_forecast_da_mw"}
    assert ("generation_actual", "B18") not in no2 and ("generation_actual", "B16") not in no2


def test_it_nord_has_onshore_wind_only() -> None:
    assert not [c for c in r.quantity_column_map(CFG.zone("IT_NORD")).values() if "offshore" in c]


def test_gb_reads_opsd_columns_and_has_no_api_quantities() -> None:
    gb = CFG.zone("GB_GBN")
    assert r.quantity_column_map(gb) == {}
    assert r.opsd_column_map(gb) == {"load_actual": "load_actual_mw", "solar_generation": "solar_actual_mw", "wind_generation": "wind_total_actual_mw"}
    assert r.opsd_column_map(CFG.zone("DK_1")) == {}  # OPSD is only a validation source for API zones


# ---------- timeline ----------


def test_timeline_spans_run_to_the_newest_hour_and_stop_at_a_zone_end() -> None:
    newest = {z.id: utc(2026, 11, 7, 22) for z in CFG.zones}
    spans = r.timeline_spans(CFG, newest)
    assert spans["DK_1"] == (utc(2015, 1, 1), utc(2026, 11, 7, 22))
    assert spans["GB_GBN"] == (utc(2015, 1, 1), utc(2020, 9, 30, 22))  # configured end 23:00 is excluded
    assert r.expected_hours(spans["GB_GBN"]) == int((utc(2020, 9, 30, 23) - utc(2015, 1, 1)) / timedelta(hours=1))
    assert r.expected_hours((utc(2020, 1, 1), utc(2020, 1, 1))) == 1


def test_a_zone_without_any_raw_data_is_an_error() -> None:
    with pytest.raises(ValueError, match="No raw data"):
        r.timeline_spans(CFG, {"DK_1": utc(2026, 1, 1)})
