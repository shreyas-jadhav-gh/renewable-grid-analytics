"""Tests for the read-only checks of clean.zone_hourly: the pure helper, and the report against the real table (skipped without it)."""

import pytest

from pipelines.common import db
from pipelines.quality import clean_zone_hourly_verification as v


def test_within_passes_inside_the_tolerance_and_fails_outside_or_on_none() -> None:
    assert v.within("x", 39.02, 39.02, 0.005).ok and v.within("x", 928.4, 928.0, 1.0).ok
    assert not v.within("x", 930.0, 928.0, 1.0).ok and not v.within("x", None, 1.0, 1.0).ok


def test_the_report_runs_and_has_no_filled_flag_on_a_null() -> None:
    try:
        engine = db.get_engine()
        classes = v.null_classes(engine)
    except Exception as exc:
        pytest.skip(f"clean.zone_hourly not available ({type(exc).__name__})")
    finally:
        pass
    assert list(classes.columns) == ["zone_id", "col", "leading", "trailing", "interior", "filled", "filled_but_null"]
    assert classes["filled_but_null"].sum() == 0
