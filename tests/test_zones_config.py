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


# ---------- psr_types and quantities_areas ----------


def test_every_api_zone_requests_all_three_production_types_and_gb_none() -> None:
    cfg = load_zones()
    for z in cfg.zones:
        assert z.psr_types == (() if not z.api else ("B16", "B18", "B19")), z.id


def test_german_quantities_use_the_germany_only_area_for_the_whole_range() -> None:
    de = load_zones().zone("DE")
    (window,) = de.quantity_windows
    assert (window.area, window.start, window.end) == ("DE", datetime(2015, 1, 1, tzinfo=UTC), None)
    # prices keep the two bidding zones
    assert [a.area for a in de.entsoe_areas] == ["DE_AT_LU", "DE_LU"]


def test_other_zones_use_their_price_areas_for_quantities() -> None:
    cfg = load_zones()
    for zone_id in ("DK_1", "IT_NORD", "NO_2", "GB_GBN"):
        z = cfg.zone(zone_id)
        assert z.quantities_areas == () and z.quantity_windows == z.entsoe_areas


@pytest.mark.parametrize(
    "bad",
    ["[B16, B99]", "[]", "[B16, B16]", "B16", '["b16"]'],
    ids=["unknown-code", "empty", "repeated", "bare-string", "lowercase"],
)
def test_psr_types_must_be_known_codes_without_repeats(tmp_path: Path, bad: str) -> None:
    f = tmp_path / "zones.yaml"
    f.write_text(_zones_text_with("    psr_types: [B16, B18, B19]", f"    psr_types: {bad}"), encoding="utf-8")
    with pytest.raises(ValueError, match="psr_types"):
        load_zones(f)


def test_quantities_areas_cannot_carry_price_sequence_settings(tmp_path: Path) -> None:
    f = tmp_path / "zones.yaml"
    f.write_text(
        _zones_text_with('      - area: DE\n        start: "2015-01-01T00:00:00Z"\n        end: null\n',
                         '      - area: DE\n        start: "2015-01-01T00:00:00Z"\n        end: null\n        sequence: 1\n'),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="quantities_areas"):
        load_zones(f)


# ---------- consumption_exceptions ----------

EXCEPTION_BLOCK = """    consumption_exceptions:
      - measure: generation_actual
        psr_type: B19
        start: "2017-07-01T00:00:00Z"
        end: "2019-01-01T00:00:00Z"
"""


def test_consumption_exception_is_set_only_on_it_nord_wind_onshore() -> None:
    cfg = load_zones()
    found = {z.id: z.consumption_exceptions for z in cfg.zones if z.consumption_exceptions}
    assert list(found) == ["IT_NORD"]
    (x,) = found["IT_NORD"]
    assert (x.measure, x.psr_type) == ("generation_actual", "B19")
    assert x.start == datetime(2017, 7, 1, tzinfo=UTC) and x.end == datetime(2019, 1, 1, tzinfo=UTC)


@pytest.mark.parametrize(
    ("old", "new", "match"),
    [
        ("measure: generation_actual", "measure: load_actual", "measure must be one of"),
        ("psr_type: B19", "psr_type: B99", "not in the zone's psr_types"),
        ('start: "2017-07-01T00:00:00Z"', 'start: "2019-01-01T00:00:00Z"', "start must be before end"),
        ('start: "2017-07-01T00:00:00Z"', "start: 2017-07-01", "quoted ISO string"),
        ('        end: "2019-01-01T00:00:00Z"\n', '        end: "2019-01-01T00:00:00Z"\n        extra: 1\n', "exactly the keys"),
        (
            '        end: "2019-01-01T00:00:00Z"\n',
            '        end: "2019-01-01T00:00:00Z"\n      - measure: generation_actual\n        psr_type: B19\n'
            '        start: "2018-06-01T00:00:00Z"\n        end: "2020-01-01T00:00:00Z"\n',
            "overlap",
        ),
    ],
    ids=["bad-measure", "unknown-type", "start-after-end", "unquoted-date", "extra-key", "overlap"],
)
def test_bad_consumption_exceptions_are_rejected(tmp_path: Path, old: str, new: str, match: str) -> None:
    f = tmp_path / "zones.yaml"
    f.write_text(_zones_text_with(old, new), encoding="utf-8")
    with pytest.raises(ValueError, match=match):
        load_zones(f)


def test_consumption_exceptions_must_be_a_non_empty_list(tmp_path: Path) -> None:
    f = tmp_path / "zones.yaml"
    f.write_text(_zones_text_with(EXCEPTION_BLOCK, "    consumption_exceptions: []\n"), encoding="utf-8")
    with pytest.raises(ValueError, match="non-empty list"):
        load_zones(f)


# ---------- weather_points and global.weather ----------


def test_weather_global_settings_pin_era5_with_a_six_day_lag() -> None:
    g = load_zones().global_
    assert (g.weather_model, g.weather_lag_days) == ("era5", 6)


def test_every_api_zone_has_three_weather_points_and_gb_none() -> None:
    cfg = load_zones()
    assert {z.id: [p.point_id for p in z.weather_points] for z in cfg.zones} == {
        "DK_1": ["esbjerg", "aarhus", "aalborg"],
        "DE": ["husum", "kassel", "munich"],
        "IT_NORD": ["turin", "milan", "bologna"],
        "NO_2": ["stavanger", "kristiansand", "arendal"],
        "GB_GBN": [],
    }


def test_weather_point_coordinates_are_read_as_floats() -> None:
    p = load_zones().zone("DK_1").weather_points[0]
    assert (p.name, p.lat, p.lon) == ("Esbjerg", 55.47, 8.45)


@pytest.mark.parametrize(
    ("old", "new", "match"),
    [
        ("lat: 55.47, lon: 8.45", "lat: 155.47, lon: 8.45", "lat must be"),
        ("lat: 55.47, lon: 8.45", "lat: 55.47, lon: 208.45", "lon must be"),
        ("lat: 55.47, lon: 8.45", 'lat: "55.47", lon: 8.45', "lat must be"),
        ("lat: 55.47, lon: 8.45", "lat: true, lon: 8.45", "lat must be"),
        ("point_id: esbjerg", "point_id: Esbjerg", "point_id must be"),
        ("point_id: aarhus", "point_id: esbjerg", "appears twice"),
        ("{point_id: esbjerg, name: Esbjerg, lat: 55.47, lon: 8.45}", "{point_id: esbjerg, name: Esbjerg, lat: 55.47}", "exactly the keys"),
        ("name: Esbjerg", 'name: ""', "name must be"),
    ],
    ids=["lat-range", "lon-range", "lat-string", "lat-bool", "id-uppercase", "id-repeated", "missing-key", "empty-name"],
)
def test_bad_weather_points_are_rejected(tmp_path: Path, old: str, new: str, match: str) -> None:
    f = tmp_path / "zones.yaml"
    f.write_text(_zones_text_with(old, new), encoding="utf-8")
    with pytest.raises(ValueError, match=match):
        load_zones(f)


def test_weather_points_must_be_a_non_empty_list(tmp_path: Path) -> None:
    text = Path("config/zones.yaml").read_text(encoding="utf-8")
    block = text[text.index("    weather_points:\n      - {point_id: esbjerg"):]
    block = block[: block.index("    start:")]
    f = tmp_path / "zones.yaml"
    f.write_text(text.replace(block, "    weather_points: []\n", 1), encoding="utf-8")
    with pytest.raises(ValueError, match="weather_points must be a non-empty list"):
        load_zones(f)


@pytest.mark.parametrize(
    ("old", "new", "match"),
    [
        ("    model: era5\n", "    model: ''\n", "model must be"),
        ("    lag_days: 6\n", "    lag_days: -1\n", "lag_days must be"),
        ("    lag_days: 6\n", "    lag_days: '6'\n", "lag_days must be"),
        ("    lag_days: 6\n", "", "global.weather needs"),
    ],
    ids=["empty-model", "negative-lag", "string-lag", "missing-lag"],
)
def test_bad_weather_settings_are_rejected(tmp_path: Path, old: str, new: str, match: str) -> None:
    f = tmp_path / "zones.yaml"
    f.write_text(_zones_text_with(old, new), encoding="utf-8")
    with pytest.raises(ValueError, match=match):
        load_zones(f)


# ---------- global.incremental ----------


def test_incremental_settings_are_read() -> None:
    inc = load_zones().global_.incremental
    assert (inc.lookback_prices, inc.lookback_quantities, inc.lookback_weather) == (3, 7, 10)
    assert inc.stale_lock_hours == 2
    assert (inc.day_ahead_expected_after_utc_hour, inc.actual_max_lag_hours, inc.weather_max_lag_days) == (16, 6, 1)
    assert inc.weather_min_interval_hours == 20 and inc.freshness_overrides == ()


def test_freshness_overrides_are_read(tmp_path: Path) -> None:
    f = tmp_path / "zones.yaml"
    f.write_text(_zones_text_with("      overrides: {}", "      overrides: {DK_1/load_actual: 9, DE/generation_actual/B16: 12}"), encoding="utf-8")
    assert load_zones(f).global_.incremental.freshness_overrides == (("DK_1/load_actual", 9), ("DE/generation_actual/B16", 12))


@pytest.mark.parametrize(
    ("new", "match"),
    [
        ("{XX_9/load_actual: 9}", "not a series"),
        ("{DK_1/bogus: 9}", "not a series"),
        ("{DK_1/load_actual/B16: 9}", "not a series"),
        ("{DK_1/generation_actual/B99: 9}", "not a series"),
        ("{GB_GBN/prices: 9}", "not a series"),
        ("{DK_1/load_actual: 0}", "overrides"),
        ("{DK_1/load_actual: 241}", "overrides"),
        ("{DK_1/load_actual: 1.5}", "overrides"),
        ("[]", "must be a mapping"),
    ],
    ids=["unknown-zone", "unknown-measure", "psr-on-load", "unknown-psr", "api-false-zone", "zero-hours", "too-many-hours", "float-hours", "not-a-mapping"],
)
def test_bad_freshness_overrides_are_rejected(tmp_path: Path, new: str, match: str) -> None:
    f = tmp_path / "zones.yaml"
    f.write_text(_zones_text_with("      overrides: {}", f"      overrides: {new}"), encoding="utf-8")
    with pytest.raises(ValueError, match=match):
        load_zones(f)


@pytest.mark.parametrize("value", ["0", "169", "'20'", "true", "2.5"])
def test_bad_weather_interval_is_rejected(tmp_path: Path, value: str) -> None:
    f = tmp_path / "zones.yaml"
    f.write_text(_zones_text_with("    weather_min_interval_hours: 20\n", f"    weather_min_interval_hours: {value}\n"), encoding="utf-8")
    with pytest.raises(ValueError, match="weather_min_interval_hours"):
        load_zones(f)


@pytest.mark.parametrize(
    ("old", "new", "match"),
    [
        ("{prices: 3, quantities: 7, weather: 10}", "{prices: 0, quantities: 7, weather: 10}", "lookback_days.prices"),
        ("{prices: 3, quantities: 7, weather: 10}", "{prices: 3, quantities: '7', weather: 10}", "lookback_days.quantities"),
        ("{prices: 3, quantities: 7, weather: 10}", "{prices: 3, quantities: 7, weather: 10.5}", "lookback_days.weather"),
        ("{prices: 3, quantities: 7, weather: 10}", "{prices: 3, quantities: 7}", "exactly the keys"),
        ("{prices: 3, quantities: 7, weather: 10}", "{prices: 3, quantities: 7, weather: 10, extra: 1}", "exactly the keys"),
        ("    stale_lock_hours: 2\n", "    stale_lock_hours: 0\n", "stale_lock_hours"),
        ("    stale_lock_hours: 2\n", "    stale_lock_hours: true\n", "stale_lock_hours"),
        ("day_ahead_expected_after_utc_hour: 16", "day_ahead_expected_after_utc_hour: 24", "day_ahead_expected_after_utc_hour"),
        ("actual_max_lag_hours: 6", "actual_max_lag_hours: 0", "actual_max_lag_hours"),
        ("weather_max_lag_days: 1", "weather_max_lag_days: -1", "weather_max_lag_days"),
    ],
    ids=["zero-lookback", "string-lookback", "float-lookback", "missing-key", "extra-key", "zero-lock-hours", "bool-lock-hours",
         "hour-24", "zero-lag", "negative-weather-lag"],
)
def test_bad_incremental_settings_are_rejected(tmp_path: Path, old: str, new: str, match: str) -> None:
    f = tmp_path / "zones.yaml"
    f.write_text(_zones_text_with(old, new), encoding="utf-8")
    with pytest.raises(ValueError, match=match):
        load_zones(f)


def test_the_incremental_block_is_required(tmp_path: Path) -> None:
    text = Path("config/zones.yaml").read_text(encoding="utf-8")
    start = text.index("  incremental:\n")
    end = text.index("  # Start of the last complete OPSD hour")
    f = tmp_path / "zones.yaml"
    f.write_text(text[:start] + text[end:], encoding="utf-8")
    with pytest.raises(ValueError, match="global.incremental"):
        load_zones(f)


# ---------- clean layer settings ----------


def test_clean_settings_and_zone_blocks_are_read() -> None:
    cfg = load_zones()
    assert cfg.global_.clean.max_fill_hours == 2
    got = {z.id: (z.clean.solar_types, z.clean.wind_types) if z.clean else None for z in cfg.zones}
    assert got == {
        "DK_1": (("B16",), ("B18", "B19")),
        "DE": (("B16",), ("B18", "B19")),
        "IT_NORD": (("B16",), ("B19",)),
        "NO_2": ((), ("B19",)),  # no solar series; B18 left out on purpose (zeros from 2025-08)
        "GB_GBN": None,
    }


def test_no2_comment_explains_why_b18_is_left_out() -> None:
    text = Path("config/zones.yaml").read_text(encoding="utf-8")
    assert "B18 is left out ON PURPOSE" in text


@pytest.mark.parametrize(
    ("old", "new", "match"),
    [
        ("    max_fill_hours: 2\n", "    max_fill_hours: -1\n", "max_fill_hours"),
        ("    max_fill_hours: 2\n", "    max_fill_hours: '2'\n", "max_fill_hours"),
        ("    max_fill_hours: 2\n", "    max_fill_hours: 2\n    extra: 1\n", "exactly the keys"),
        ("clean: {solar_types: [B16], wind_types: [B19]}", "clean: {solar_types: [B16], wind_types: [B19, B19]}", "twice"),
        ("clean: {solar_types: [B16], wind_types: [B19]}", "clean: {solar_types: [B16], wind_types: [B99]}", "not allowed"),
        ("clean: {solar_types: [B16], wind_types: [B19]}", "clean: {solar_types: [B19], wind_types: [B19]}", "not allowed"),
        ("clean: {solar_types: [B16], wind_types: [B19]}", "clean: {solar_types: [B16]}", "exactly the keys"),
        ("clean: {solar_types: [B16], wind_types: [B19]}", "clean: {solar_types: B16, wind_types: [B19]}", "must be a list"),
    ],
    ids=["negative-fill", "string-fill", "extra-global-key", "repeated-type", "unknown-wind-type", "wind-type-as-solar", "missing-key", "bare-string"],
)
def test_bad_clean_settings_are_rejected(tmp_path: Path, old: str, new: str, match: str) -> None:
    f = tmp_path / "zones.yaml"
    f.write_text(_zones_text_with(old, new), encoding="utf-8")
    with pytest.raises(ValueError, match=match):
        load_zones(f)


def test_a_clean_type_the_zone_does_not_request_is_rejected(tmp_path: Path) -> None:
    text = Path("config/zones.yaml").read_text(encoding="utf-8")
    start = text.index("  - id: IT_NORD")
    cut = text.index("    psr_types: [B16, B18, B19]", start)
    broken = text[:cut] + "    psr_types: [B16]" + text[cut + len("    psr_types: [B16, B18, B19]"):]
    f = tmp_path / "zones.yaml"
    f.write_text(broken, encoding="utf-8")
    with pytest.raises(ValueError, match="not in the zone's psr_types"):
        load_zones(f)


def test_the_clean_block_is_required_for_api_zones_but_not_for_gb(tmp_path: Path) -> None:
    f = tmp_path / "zones.yaml"
    f.write_text(_zones_text_with("    clean: {solar_types: [B16], wind_types: [B18, B19]}\n", ""), encoding="utf-8")
    with pytest.raises(ValueError, match="clean block .* is required"):
        load_zones(f)
    assert load_zones().zone("GB_GBN").clean is None


def test_the_global_clean_block_is_required(tmp_path: Path) -> None:
    f = tmp_path / "zones.yaml"
    f.write_text(_zones_text_with("  clean:\n    max_fill_hours: 2\n", ""), encoding="utf-8")
    with pytest.raises(ValueError, match="global.clean"):
        load_zones(f)


# ---------- quality layer settings ----------


def test_quality_settings_are_read() -> None:
    q = load_zones().global_.quality
    assert q is not None
    assert (q.price_min, q.price_max) == (-500.0, 4000.0)
    assert q.price_placeholders == (999.0,)
    assert q.zero_run_hours == 12
    assert (q.stuck_price_hours, q.stuck_load_hours, q.stuck_wind_hours, q.stuck_solar_hours) == (12, 4, 6, 12)
    assert q.stuck_materiality_pct == 1.0
    assert (q.night_solar_pct, q.night_rolling_hours) == (5.0, 720)
    assert (q.spike_window_hours, q.spike_z, q.spike_price_floor, q.spike_level_floor_pct) == (168, 10.0, 20.0, 10.0)
    assert (q.gap_load_pct_of_mean, q.gap_default_pct_of_max, q.gap_rolling_hours) == (20.0, 30.0, 720)
    assert (q.if_n_estimators, q.if_random_state, q.if_top_share_pct, q.if_price_mad_floor) == (200, 42, 0.5, 5.0)


def test_zone_quality_blocks_are_read() -> None:
    cfg = load_zones()
    got = {z.id: (z.quality.gap_wind_pct, z.quality.gap_solar_pct, z.quality.exempt) for z in cfg.zones}
    assert got == {
        "DK_1": (30.0, 30.0, ()),
        "DE": (15.0, 15.0, ()),
        "IT_NORD": (None, 30.0, ("stuck_wind", "forecast_gap_wind")),
        "NO_2": (25.0, None, ()),
        "GB_GBN": (None, None, ()),
    }


def test_the_price_limit_comment_cites_the_acer_sources() -> None:
    text = Path("config/zones.yaml").read_text(encoding="utf-8")
    assert "ACER Decision 02/2026" in text and "ACER Decision 01/2023" in text
    assert "NOT comparable across zones" in text


@pytest.mark.parametrize(
    ("old", "new", "match"),
    [
        ("min_eur_mwh: -500", "min_eur_mwh: 500", "min_eur_mwh"),
        ("max_eur_mwh: 4000", "max_eur_mwh: '4000'", "max_eur_mwh"),
        ("price_placeholders: [999]", "price_placeholders: [999, 999]", "distinct"),
        ("price_placeholders: [999]", "price_placeholders: 999", "list"),
        ("price_zero_run_hours: 12", "price_zero_run_hours: 1", "price_zero_run_hours"),
        ("wind_hours: 6,", "wind_hours: 6.5,", "wind_hours"),
        ("materiality_pct_of_max: 1}", "materiality_pct_of_max: 1, extra: 2}", "exactly the keys"),
        ("{min_pct_of_rolling_max: 5, rolling_hours: 720}", "{min_pct_of_rolling_max: 0, rolling_hours: 720}", "min_pct_of_rolling_max"),
        ("window_hours: 168, z: 10,", "window_hours: 168, z: -1,", "spike.z"),
        ("default_pct_of_max: 30,", "default_pct_of_max: true,", "default_pct_of_max"),
        ("random_state: 42", "random_state: -1", "random_state"),
        ("forecast_gap_pct_of_max: {wind: 30, solar: 30}", "forecast_gap_pct_of_max: {wind: 30, solr: 30}", "needs keys"),
        ("forecast_gap_pct_of_max: {wind: 15, solar: 15}", "forecast_gap_pct_of_max: {wind: 0, solar: 15}", "gap wind"),
        ("exempt: [stuck_wind, forecast_gap_wind]", "exempt: [stuck_wind, stuck_wnd]", "exempt"),
        ("exempt: [stuck_wind, forecast_gap_wind]", "exempt: [stuck_wind, stuck_wind]", "distinct"),
    ],
    ids=["positive-min", "string-max", "repeated-placeholder", "placeholder-not-list", "zero-run-too-short", "float-hours", "extra-key",
         "zero-night-share", "negative-z", "bool-default-gap", "negative-seed", "unknown-gap-key", "zero-zone-gap", "unknown-exempt", "repeated-exempt"],
)
def test_bad_quality_settings_are_rejected(tmp_path: Path, old: str, new: str, match: str) -> None:
    f = tmp_path / "zones.yaml"
    f.write_text(_zones_text_with(old, new), encoding="utf-8")
    with pytest.raises(ValueError, match=match):
        load_zones(f)


def test_the_global_quality_block_is_required(tmp_path: Path) -> None:
    text = Path("config/zones.yaml").read_text(encoding="utf-8")
    start = text.index("  quality:\n    # SDAC harmonised")
    end = text.index("  # Open-Meteo Historical Weather API.")
    f = tmp_path / "zones.yaml"
    f.write_text(text[:start] + text[end:], encoding="utf-8")
    with pytest.raises(ValueError, match="global.quality"):
        load_zones(f)


# ---------- analytics settings: local time zone, value-factor technologies, thresholds ----------

import yaml  # noqa: E402

from pipelines.common.config import DEFAULT_ZONES_PATH  # noqa: E402


def _load_variant(tmp_path: Path, edit) -> object:
    """Load a copy of zones.yaml after `edit(raw_dict)` changed it."""
    raw = yaml.safe_load(DEFAULT_ZONES_PATH.read_text(encoding="utf-8"))
    edit(raw)
    path = tmp_path / "zones.yaml"
    path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    return load_zones(path)


def test_every_zone_has_its_local_time_zone_and_value_factor_list() -> None:
    cfg = load_zones()
    assert {z.id: z.timezone for z in cfg.zones} == {
        "DK_1": "Europe/Copenhagen", "DE": "Europe/Berlin", "IT_NORD": "Europe/Rome", "NO_2": "Europe/Oslo", "GB_GBN": "Europe/London",
    }
    assert {z.id: z.analytics.value_factors for z in cfg.zones} == {
        "DK_1": ("wind",), "DE": ("wind", "solar"), "IT_NORD": ("solar",), "NO_2": ("wind",), "GB_GBN": ("wind", "solar"),
    }


def test_global_analytics_thresholds() -> None:
    a = load_zones().global_.analytics
    assert (a.deep_negative_eur_mwh, a.unstable_mean_price_eur_mwh, a.min_hours_for_daily_volatility) == (-100.0, 10.0, 18)


@pytest.mark.parametrize("bad", ["Europe/Atlantis", "", None, 5, "Berlin"])
def test_a_bad_timezone_is_refused(tmp_path: Path, bad: object) -> None:
    with pytest.raises(ValueError, match="timezone"):
        _load_variant(tmp_path, lambda raw: raw["zones"][0].__setitem__("timezone", bad))


def test_a_missing_timezone_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="timezone is required"):
        _load_variant(tmp_path, lambda raw: raw["zones"][1].pop("timezone"))


@pytest.mark.parametrize("bad", [["hydro"], ["wind", "wind"], "wind", [1]])
def test_bad_value_factor_lists_are_refused(tmp_path: Path, bad: object) -> None:
    with pytest.raises(ValueError, match="value_factors"):
        _load_variant(tmp_path, lambda raw: raw["zones"][0]["analytics"].__setitem__("value_factors", bad))


def test_unknown_analytics_keys_are_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="analytics"):
        _load_variant(tmp_path, lambda raw: raw["zones"][0]["analytics"].__setitem__("typo", 1))
    with pytest.raises(ValueError, match="global.analytics"):
        _load_variant(tmp_path, lambda raw: raw["global"]["analytics"].__setitem__("typo", 1))


@pytest.mark.parametrize(("key", "bad"), [("deep_negative_eur_mwh", 5), ("unstable_mean_price_eur_mwh", 0), ("min_hours_for_daily_volatility", 30), ("min_hours_for_daily_volatility", 18.5)])
def test_out_of_range_analytics_thresholds_are_refused(tmp_path: Path, key: str, bad: object) -> None:
    with pytest.raises(ValueError, match=key):
        _load_variant(tmp_path, lambda raw: raw["global"]["analytics"].__setitem__(key, bad))
