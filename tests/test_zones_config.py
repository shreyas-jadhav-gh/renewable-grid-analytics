"""Tests for pipelines.common.config: strict UTC parsing and the contents of config/zones.yaml."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from pipelines.common.config import load_zones, parse_utc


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


def test_every_zone_has_prefix_and_area_inside_its_range() -> None:
    for z in load_zones().zones:
        assert z.opsd_prefix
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


def test_unquoted_yaml_timestamp_is_rejected(tmp_path: Path) -> None:
    """PyYAML turns an unquoted timestamp into a datetime; the loader must refuse it."""
    text = Path("config/zones.yaml").read_text(encoding="utf-8")
    broken = text.replace('opsd_last_complete_utc: "2020-09-30T22:00:00Z"', "opsd_last_complete_utc: 2020-09-30T22:00:00Z")
    assert broken != text
    f = tmp_path / "zones.yaml"
    f.write_text(broken, encoding="utf-8")
    with pytest.raises(ValueError):
        load_zones(f)
