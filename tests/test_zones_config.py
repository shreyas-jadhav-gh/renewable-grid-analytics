"""Tests for pipelines.common.config: strict UTC parsing and the contents of config/zones.yaml."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from pipelines.common.config import OPSD_MEASURES, load_zones, parse_utc


def test_parse_utc_returns_aware_utc() -> None:
    ts = parse_utc("2020-09-30T22:00:00Z")
    assert ts == datetime(2020, 9, 30, 22, 0, tzinfo=UTC)
    assert ts.utcoffset() == timedelta(0)


@pytest.mark.parametrize(
    "bad",
    ["2020-09-30", "2020-09-30T22:00:00", "2020-09-30T22:00:00+02:00", "2020-09-30 22:00:00Z", 20200930, None],
)
def test_parse_utc_rejects_non_utc_strings(bad: object) -> None:
    with pytest.raises(ValueError):
        parse_utc(bad)


def test_load_zones_lists_the_five_zones() -> None:
    cfg = load_zones()
    assert [z.id for z in cfg.zones] == ["DK_1", "DE", "IT_NORD", "NO_2", "GB_GBN"]
    assert cfg.zone("GB_GBN").role == "comparison"
    with pytest.raises(KeyError):
        cfg.zone("FR")


def test_every_zone_has_measures_and_area_inside_its_range() -> None:
    for z in load_zones().zones:
        assert z.opsd_measures
        assert z.entsoe_areas
        assert z.start.tzinfo is not None
        for a in z.entsoe_areas:
            assert a.start >= z.start
            assert a.end is None or a.start < a.end


def test_german_split_is_contiguous_half_open() -> None:
    de = load_zones().zone("DE")
    before, after = de.entsoe_areas
    assert (before.area, after.area) == ("DE_AT_LU", "DE_LU")
    assert before.end == after.start == datetime(2018, 9, 30, 22, 0, tzinfo=UTC)
    assert after.end is None


def test_gb_ends_with_last_hour_starting_22_00() -> None:
    gb = load_zones().zone("GB_GBN")
    assert gb.end == datetime(2020, 9, 30, 23, 0, tzinfo=UTC)
    assert gb.entsoe_areas[-1].end == gb.end


def test_handover_keys_leave_no_gap() -> None:
    g = load_zones().global_
    assert g.api_from == g.overlap_start
    assert g.overlap_start < g.overlap_end
    assert g.opsd_last_complete_utc == datetime(2020, 9, 30, 22, 0, tzinfo=UTC)
    assert g.api_wins_on_overlap is True


def test_15_minute_regime_starts_at_22_00_utc_on_30_sep_2025() -> None:
    assert load_zones().global_.mtu_15min_from == datetime(2025, 9, 30, 22, 0, tzinfo=UTC)


def test_opsd_measures_exact_columns_for_the_four_pitfall_zones() -> None:
    cfg = load_zones()
    # German price is API-only; NO_2 has no solar series.
    assert "price_day_ahead" not in cfg.zone("DE").opsd_measures
    assert "solar_generation" not in cfg.zone("NO_2").opsd_measures
    # Onshore-only wind for IT_NORD and NO_2, total wind elsewhere.
    assert cfg.zone("IT_NORD").opsd_measures["wind_generation"] == "IT_NORD_wind_onshore_generation_actual"
    assert cfg.zone("NO_2").opsd_measures["wind_generation"] == "NO_2_wind_onshore_generation_actual"
    assert cfg.zone("DK_1").opsd_measures["wind_generation"] == "DK_1_wind_generation_actual"
    # The border price must never be picked for the zone price.
    assert cfg.zone("IT_NORD").opsd_measures["price_day_ahead"] == "IT_NORD_price_day_ahead"


def test_each_zone_maps_each_column_once_and_uses_known_measures() -> None:
    for z in load_zones().zones:
        cols = list(z.opsd_measures.values())
        assert len(cols) == len(set(cols))
        assert set(z.opsd_measures) <= set(OPSD_MEASURES)


def test_opsd_csv_path_is_configured() -> None:
    assert load_zones().global_.opsd_csv_path == Path("data/raw/time_series_60min_singleindex.csv")


def _zones_text_with(old: str, new: str) -> str:
    text = Path("config/zones.yaml").read_text(encoding="utf-8")
    assert old in text
    return text.replace(old, new, 1)


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ("      load_actual: DK_1_load_actual_entsoe_transparency", "      load_actaul: DK_1_load_actual_entsoe_transparency"),
        ("      solar_generation: DK_1_solar_generation_actual", "      solar_generation: DK_1_wind_generation_actual"),
    ],
    ids=["unknown-measure", "column-used-twice"],
)
def test_bad_opsd_measures_are_rejected(tmp_path: Path, old: str, new: str) -> None:
    f = tmp_path / "zones.yaml"
    f.write_text(_zones_text_with(old, new), encoding="utf-8")
    with pytest.raises(ValueError):
        load_zones(f)


def test_unquoted_yaml_timestamp_is_rejected(tmp_path: Path) -> None:
    """PyYAML turns an unquoted timestamp into a datetime; the loader must refuse it."""
    text = Path("config/zones.yaml").read_text(encoding="utf-8")
    broken = text.replace('opsd_last_complete_utc: "2020-09-30T22:00:00Z"', "opsd_last_complete_utc: 2020-09-30T22:00:00Z")
    assert broken != text
    f = tmp_path / "zones.yaml"
    f.write_text(broken, encoding="utf-8")
    with pytest.raises(ValueError):
        load_zones(f)


def test_api_flag_defaults_to_true_and_only_gb_is_off() -> None:
    cfg = load_zones()
    assert {z.id: z.api for z in cfg.zones} == {
        "DK_1": True,
        "DE": True,
        "IT_NORD": True,
        "NO_2": True,
        "GB_GBN": False,
    }


@pytest.mark.parametrize("bad", ['"false"', "0", "maybe"], ids=["string", "int", "word"])
def test_api_flag_must_be_a_real_boolean(tmp_path: Path, bad: str) -> None:
    f = tmp_path / "zones.yaml"
    f.write_text(_zones_text_with("    api: false\n", f"    api: {bad}\n"), encoding="utf-8")
    with pytest.raises(ValueError, match="api must be true or false"):
        load_zones(f)


def test_sequence_is_set_only_on_the_de_lu_window() -> None:
    cfg = load_zones()
    seqs = {(z.id, a.area): a.sequence for z in cfg.zones for a in z.entsoe_areas}
    assert seqs[("DE", "DE_LU")] == 1
    assert [k for k, v in seqs.items() if v is not None] == [("DE", "DE_LU")]


@pytest.mark.parametrize("bad", ['"1"', "0", "-1", "1.5", "true"], ids=["string", "zero", "negative", "float", "bool"])
def test_sequence_must_be_a_whole_number_of_at_least_one(tmp_path: Path, bad: str) -> None:
    f = tmp_path / "zones.yaml"
    f.write_text(_zones_text_with("        sequence: 1\n", f"        sequence: {bad}\n"), encoding="utf-8")
    with pytest.raises(ValueError, match="sequence must be a whole number"):
        load_zones(f)


def test_ignore_sequences_is_set_only_on_the_dk_1_window() -> None:
    cfg = load_zones()
    ignored = {(z.id, a.area): a.ignore_sequences for z in cfg.zones for a in z.entsoe_areas}
    assert ignored[("DK_1", "DK_1")] == (2,)
    assert [k for k, v in ignored.items() if v] == [("DK_1", "DK_1")]


@pytest.mark.parametrize(
    "bad",
    ['"2"', "[]", "[0]", '["2"]', "[2, 2]", "[true]", "2"],
    ids=["string", "empty-list", "zero", "string-item", "repeated", "bool-item", "bare-number"],
)
def test_ignore_sequences_must_be_a_list_of_whole_numbers(tmp_path: Path, bad: str) -> None:
    f = tmp_path / "zones.yaml"
    f.write_text(_zones_text_with("        ignore_sequences: [2]", f"        ignore_sequences: {bad}"), encoding="utf-8")
    with pytest.raises(ValueError, match="ignore_sequences"):
        load_zones(f)


def test_the_kept_sequence_cannot_also_be_ignored(tmp_path: Path) -> None:
    f = tmp_path / "zones.yaml"
    f.write_text(_zones_text_with("        sequence: 1", "        sequence: 1\n        ignore_sequences: [1]"), encoding="utf-8")
    with pytest.raises(ValueError, match="cannot also be in ignore_sequences"):
        load_zones(f)
