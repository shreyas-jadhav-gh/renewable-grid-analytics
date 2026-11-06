"""The parts of pipelines.processing.quality_rules that need no Spark session: severities, per-zone thresholds, settings hash."""

from dataclasses import replace

from pipelines.common.config import ZoneQuality, load_zones
from pipelines.processing import quality_rules as q

CFG = load_zones()
QC = CFG.global_.quality


def test_severities_follow_the_agreed_split() -> None:
    errors = {r for r, s in q.RULE_SEVERITY.items() if s == "error"}
    warnings = {r for r, s in q.RULE_SEVERITY.items() if s == "warning"}
    infos = {r for r, s in q.RULE_SEVERITY.items() if s == "info"}
    assert errors == {"negative_generation", "load_not_positive", "price_outside_limits"}
    assert warnings == {"price_placeholder", "price_zero_run", "solar_at_night", "stuck_value"}
    assert infos == {"spike_mad", "forecast_gap"}


def test_every_bound_rule_has_a_severity() -> None:
    assert set(q.rule_functions(QC, CFG.zones)) == set(q.RULE_SEVERITY)


def test_gap_threshold_uses_the_zone_value_or_the_default() -> None:
    de, dk, it, no = (CFG.zone(z) for z in ("DE", "DK_1", "IT_NORD", "NO_2"))
    assert (q.gap_threshold(QC, de, "wind"), q.gap_threshold(QC, de, "solar")) == (15.0, 15.0)
    assert (q.gap_threshold(QC, dk, "wind"), q.gap_threshold(QC, dk, "solar")) == (30.0, 30.0)
    assert q.gap_threshold(QC, it, "wind") == QC.gap_default_pct_of_max  # no own value: the default
    assert q.gap_threshold(QC, no, "wind") == 25.0


def test_exempt_zones() -> None:
    assert q.exempt_zones(CFG.zones, "stuck_wind") == ["IT_NORD"]
    assert q.exempt_zones(CFG.zones, "forecast_gap_wind") == ["IT_NORD"]
    assert q.exempt_zones(CFG.zones, "stuck_load") == []


def test_thresholds_sha_changes_with_any_setting() -> None:
    base = q.thresholds_sha(QC, CFG.zones)
    assert base == q.thresholds_sha(QC, CFG.zones)  # stable
    assert base != q.thresholds_sha(replace(QC, spike_z=11.0), CFG.zones)
    changed = tuple(replace(z, quality=ZoneQuality(gap_wind_pct=99.0)) if z.id == "DE" else z for z in CFG.zones)
    assert base != q.thresholds_sha(QC, changed)
    assert len(base) == 64
