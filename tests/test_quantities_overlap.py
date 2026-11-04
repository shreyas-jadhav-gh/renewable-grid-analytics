"""Tests for the quantities verification checks. All series here are small and MADE UP."""

from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
import pytest

from pipelines.common.config import load_zones
from pipelines.quality import quantities_overlap as qo


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


def rows(values: list[float], start: str, res: int, zone="DE", measure="generation_actual", psr="B16") -> pd.DataFrame:
    stamps = pd.date_range(start, periods=len(values), freq=f"{res}min", tz="UTC")
    return pd.DataFrame(
        {"zone_id": zone, "area": zone, "measure": measure, "psr_type": psr, "utc_timestamp": stamps, "resolution_minutes": res, "value": values}
    )


# ---------- hourly means ----------


def test_quarter_hours_are_averaged_per_hour() -> None:
    s = qo.hourly_means(rows([10, 20, 30, 40, 100, 100, 100, 100], "2020-09-01T00:00", 15))
    assert s.tolist() == [25.0, 100.0] and s.index[0] == pd.Timestamp("2020-09-01T00:00", tz="UTC")


def test_an_hour_missing_a_quarter_is_dropped_not_averaged() -> None:
    frame = rows([10, 20, 30, 40, 5, 5, 5, 5], "2020-09-01T00:00", 15).drop(index=2)  # hour 00 has 3 of 4
    s = qo.hourly_means(frame)
    assert s.tolist() == [5.0] and s.index[0].hour == 1


def test_hourly_rows_pass_through() -> None:
    assert qo.hourly_means(rows([1, 2, 3], "2020-09-01T00:00", 60)).tolist() == [1.0, 2.0, 3.0]


def test_empty_input_gives_an_empty_series() -> None:
    assert qo.hourly_means(rows([], "2020-09-01T00:00", 60)).empty


# ---------- API series (wind sum) ----------


def test_wind_is_the_sum_of_the_present_types_per_hour() -> None:
    q = pd.concat([rows([10, 20], "2020-09-01T00:00", 60, psr="B18"), rows([1, 2], "2020-09-01T00:00", 60, psr="B19")])
    assert qo.api_series(q, "DE", "generation_actual", ("B18", "B19")).tolist() == [11.0, 22.0]


def test_a_type_with_no_rows_at_all_counts_as_absent_not_zero() -> None:
    q = rows([1, 2], "2020-09-01T00:00", 60, psr="B19")  # no offshore for this zone
    assert qo.api_series(q, "DE", "generation_actual", ("B18", "B19")).tolist() == [1.0, 2.0]


def test_an_hour_missing_one_present_type_is_left_out() -> None:
    q = pd.concat([rows([10, 20], "2020-09-01T00:00", 60, psr="B18").iloc[[0]], rows([1, 2], "2020-09-01T00:00", 60, psr="B19")])
    s = qo.api_series(q, "DE", "generation_actual", ("B18", "B19"))
    assert s.dropna().tolist() == [11.0] and len(s.dropna()) == 1


def test_load_uses_the_dash_type_only() -> None:
    q = rows([5, 6], "2020-09-01T00:00", 60, measure="load_actual", psr="-")
    assert qo.api_series(q, "DE", "load_actual", ()).tolist() == [5.0, 6.0]


# ---------- comparison ----------


def hourly(values: list[float], start="2020-09-01T00:00") -> pd.Series:
    return pd.Series(values, index=pd.date_range(start, periods=len(values), freq="h", tz="UTC"), dtype="float64")


def test_compare_reports_the_statistics_on_matched_hours() -> None:
    opsd, api = hourly([100, 200, 0, 300]), hourly([100, 210, 5, 330])
    c = qo.compare("DE", "load", "load", opsd, api)
    assert (c.opsd_hours, c.api_hours, c.matched, c.coverage) == (4, 4, 4, 1.0)
    assert c.within_1mw == 0.25 and c.mean_abs_diff == pytest.approx((0 + 10 + 5 + 30) / 4) and c.max_abs_diff == 30
    assert c.ratio_of_means == pytest.approx(645 / 600)
    assert c.mean_hourly_ratio == pytest.approx((1.0 + 1.05 + 1.1) / 3)  # the OPSD zero hour is left out of the hourly ratio


def test_compare_only_uses_hours_both_have() -> None:
    c = qo.compare("DE", "load", "load", hourly([1, 2, 3, 4]), hourly([9, 3, 4], start="2020-09-01T01:00"))
    assert c.matched == 3 and c.coverage == 0.75


def test_compare_with_no_common_hours_does_not_fail() -> None:
    c = qo.compare("DE", "load", "load", hourly([1, 2]), hourly([1, 2], start="2020-10-01T00:00"))
    assert c.matched == 0 and c.coverage == 0.0 and pd.isna(c.max_abs_diff)
    assert "matched=   0" in c.line()


def test_opsd_nan_hours_are_not_matches() -> None:
    opsd = hourly([1, float("nan"), 3])
    assert qo.compare("DE", "solar", "B16", opsd, hourly([1, 2, 3])).matched == 2


def test_wind_types_follow_the_opsd_column_name() -> None:
    cfg = load_zones()
    assert qo.wind_types(cfg.zone("DK_1")) == ("B18", "B19")
    assert qo.wind_types(cfg.zone("DE")) == ("B18", "B19")
    assert qo.wind_types(cfg.zone("IT_NORD")) == ("B19",)  # OPSD column is onshore only
    assert qo.wind_types(cfg.zone("NO_2")) == ("B19",)


def test_zone_comparisons_skip_quantities_opsd_does_not_have() -> None:
    cfg = load_zones()
    quantities = pd.concat([rows([1, 2], "2020-09-01T00:00", 60, zone="NO_2", psr="B19")])
    opsd = pd.DataFrame({"zone_id": "NO_2", "measure": "wind_generation", "utc_timestamp": pd.date_range("2020-09-01", periods=2, freq="h", tz="UTC"), "value": [1.0, 2.0]})
    results = qo.zone_comparisons(cfg.zone("NO_2"), quantities, opsd)
    assert [r.quantity for r in results] == ["load", "wind"]  # NO_2 has no OPSD solar column
    assert results[1].matched == 2 and results[1].api_types == "B19"


# ---------- gaps ----------


def test_a_complete_series_has_no_gap() -> None:
    q = rows(list(range(24)), "2020-09-01T00:00", 60, measure="load_actual", psr="-")
    (g,) = qo.gap_report(q, utc(2020, 9, 1), utc(2020, 9, 2))
    assert (g.expected, g.present, g.missing, g.longest_gap_hours) == (24, 24, 0, 0.0)


def test_missing_timestamps_and_the_longest_hole_are_found() -> None:
    q = rows(list(range(24)), "2020-09-01T00:00", 60, measure="load_actual", psr="-").drop(index=[5, 6, 7, 20])
    (g,) = qo.gap_report(q, utc(2020, 9, 1), utc(2020, 9, 2))
    assert (g.present, g.missing, g.longest_gap_hours) == (20, 4, 3.0) and "<-- gaps" in g.line()


def test_a_series_that_stops_early_counts_the_tail_as_a_gap() -> None:
    q = rows(list(range(20)), "2020-09-01T00:00", 15, measure="load_forecast_da", psr="-")  # 5 hours of 15-minute data
    (g,) = qo.gap_report(q, utc(2020, 9, 1), utc(2020, 9, 1, 6))
    assert (g.expected, g.present, g.missing, g.longest_gap_hours) == (24, 20, 4, 1.0)


def test_missing_series_names_what_zones_yaml_expects_but_has_no_rows_for() -> None:
    cfg = load_zones()
    q = rows([1.0], "2020-09-01T00:00", 60, zone="DK_1", measure="load_actual", psr="-")
    gone = qo.missing_series(q, cfg, utc(2020, 9, 1), utc(2020, 9, 2))
    assert "DK_1 load_actual" not in gone and "DK_1 load_forecast_da" in gone
    assert "IT_NORD generation_actual B18" in gone and not any(g.startswith("GB_GBN") for g in gone)


# ---------- token scan ----------


def test_token_scan_counts_files_without_returning_content(tmp_path: Path) -> None:
    (tmp_path / "a").mkdir()
    (tmp_path / "a" / "clean.xml").write_bytes(b"<x>12.5</x>")
    (tmp_path / "leak1.xml").write_bytes(b"<x>abc-SECRET-123</x>")
    (tmp_path / "leak2.xml").write_bytes(b"GET /api?securityToken=zzz")
    assert qo.scan_for_token(tmp_path, "abc-SECRET-123") == (3, 1, 1)


def test_token_scan_of_clean_files_is_all_zero(tmp_path: Path) -> None:
    (tmp_path / "ok.xml").write_bytes(b"<GL_MarketDocument/>")
    assert qo.scan_for_token(tmp_path, "tok-123") == (1, 0, 0)


# ---------- whole-range coverage ----------


def cov(frame: pd.DataFrame, end: str):
    return qo.series_coverage(frame, datetime.fromisoformat(end).replace(tzinfo=UTC))


def test_a_complete_series_has_no_holes() -> None:
    (c,) = cov(rows(list(range(48)), "2020-09-01T00:00", 60, measure="load_actual", psr="-"), "2020-09-03T00:00")
    assert (c.present, c.missing_slots, c.missing_hours, c.partial_hours, c.holes, c.longest_gap_hours, c.gap_months) == (48, 0, 0, 0, 0, 0.0, {})
    assert "gap months" not in c.line()


def test_a_hole_is_attributed_to_the_months_it_falls_in() -> None:
    frame = rows(list(range(72)), "2020-09-29T00:00", 60, measure="load_actual", psr="-")  # 29 Sep .. 1 Oct 23:00
    frame = frame.drop(index=range(46, 52))  # missing 30 Sep 22:00 .. 1 Oct 03:00 (6 hours)
    (c,) = cov(frame, "2020-10-02T00:00")
    assert (c.missing_slots, c.missing_hours, c.partial_hours, c.holes, c.longest_gap_hours) == (6, 6, 0, 1, 6.0)
    assert c.missing_by_resolution == {60: 6}
    assert c.gap_months == {"2020-09": 2, "2020-10": 4}
    assert "2020-09:2" in c.line() and "2020-10:4" in c.line()


def test_a_series_that_stops_early_has_a_tail_hole() -> None:
    (c,) = cov(rows(list(range(10)), "2020-09-01T00:00", 60, measure="load_actual", psr="-"), "2020-09-01T12:00")
    assert (c.present, c.missing_slots, c.missing_hours, c.holes, c.longest_gap_hours) == (10, 2, 2, 1, 2.0)


def test_a_series_that_starts_late_is_not_blamed_for_the_months_before() -> None:
    (c,) = cov(rows(list(range(24)), "2020-06-15T00:00", 60, measure="load_actual", psr="-"), "2020-06-16T00:00")
    assert c.missing_slots == 0 and c.first == pd.Timestamp("2020-06-15", tz="UTC")


def test_a_change_of_resolution_is_not_a_gap() -> None:
    hourly_part = rows([1, 2, 3], "2020-09-01T00:00", 60, measure="generation_actual", psr="B19")  # 00:00, 01:00, 02:00
    quarter_part = rows([4, 5, 6, 7, 8], "2020-09-01T03:00", 15, measure="generation_actual", psr="B19")  # 03:00 .. 04:00
    (c,) = cov(pd.concat([hourly_part, quarter_part], ignore_index=True), "2020-09-01T04:15")
    assert (c.missing_slots, c.missing_hours, c.holes, c.resolutions) == (0, 0, 0, "60/15")


def test_a_gap_inside_the_quarter_hour_part_is_counted_in_slots_and_partial_hours() -> None:
    frame = rows(list(range(8)), "2020-09-01T00:00", 15, measure="load_actual", psr="-").drop(index=[3, 4])  # 00:45 and 01:00
    (c,) = cov(frame, "2020-09-01T02:00")
    assert (c.missing_slots, c.missing_by_resolution, c.holes, c.longest_gap_hours) == (2, {15: 2}, 1, 0.5)
    # each of the two hours (00:00 and 01:00) still has three of its four quarter-hours, so none is wholly missing
    assert (c.missing_hours, c.partial_hours) == (0, 2)
    assert "missing_slots=    2 (2 x 15-min)" in c.line()


def test_a_whole_missing_hour_of_quarter_hours_counts_once_in_hours_and_four_times_in_slots() -> None:
    frame = rows(list(range(12)), "2020-09-01T00:00", 15, measure="load_actual", psr="-").drop(index=[4, 5, 6, 7, 8])  # 01:00-01:45 and 02:00
    (c,) = cov(frame, "2020-09-01T03:00")
    assert (c.missing_slots, c.missing_hours, c.partial_hours) == (5, 1, 1)  # 01:xx wholly missing, 02:xx partly


def test_each_series_is_reported_on_its_own() -> None:
    frame = pd.concat(
        [rows([1, 2], "2020-09-01T00:00", 60, psr="B16"), rows([1, 2, 3], "2020-09-01T00:00", 60, psr="B19")], ignore_index=True
    )
    result = {c.psr_type: c.present for c in cov(frame, "2020-09-01T03:00")}
    assert result == {"B16": 2, "B19": 3}
