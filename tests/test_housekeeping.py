"""Tests for the Spark temp housekeeping: it may only delete old top-level spark-* / blockmgr-* directories of the one temp directory."""

import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from pipelines.orchestration import housekeeping as hk

NOW = datetime(2026, 11, 6, 12, 0, tzinfo=UTC)


def make(path: Path, age_hours: float, file_inside: bool = False) -> Path:
    path.mkdir(parents=True)
    if file_inside:
        (path / "data.bin").write_text("x")
    stamp = (NOW - timedelta(hours=age_hours)).timestamp()
    os.utime(path, (stamp, stamp))
    return path


@pytest.fixture
def root(tmp_path: Path) -> Path:
    r = tmp_path / "spark_tmp"
    r.mkdir()
    return r


def test_only_old_top_level_spark_and_blockmgr_directories_are_deleted(root: Path, tmp_path: Path) -> None:
    old_spark = make(root / "spark-aaaa", 30, file_inside=True)
    old_block = make(root / "blockmgr-bbbb", 48)
    young = make(root / "spark-young", 23)
    other_old = make(root / "keep-me", 100)
    nested = make(root / "keep-me" / "spark-nested", 100)
    old_file = root / "spark-file"
    old_file.write_text("x")
    os.utime(old_file, ((NOW - timedelta(hours=100)).timestamp(),) * 2)
    outside = make(tmp_path / "spark-outside", 100)  # next to the temp dir, not inside it

    result = hk.clean_spark_tmp(root, NOW)

    assert sorted(p.name for p in result.deleted) == ["blockmgr-bbbb", "spark-aaaa"]
    assert not old_spark.exists() and not old_block.exists()
    for survivor in (young, other_old, nested, old_file, outside):
        assert survivor.exists(), survivor


def test_a_dry_run_lists_but_deletes_nothing(root: Path) -> None:
    old = make(root / "spark-aaaa", 30, file_inside=True)
    result = hk.clean_spark_tmp(root, NOW, dry_run=True)
    assert [p.name for p in result.candidates] == ["spark-aaaa"] and result.deleted == []
    assert old.exists() and (old / "data.bin").exists()


def test_exactly_one_day_old_is_kept_and_just_over_is_removed(root: Path) -> None:
    make(root / "spark-edge", 24)
    make(root / "spark-over", 24.01)
    result = hk.clean_spark_tmp(root, NOW)
    assert [p.name for p in result.deleted] == ["spark-over"]


def test_a_directory_with_another_name_is_refused(tmp_path: Path) -> None:
    other = tmp_path / "somewhere_else"
    old = make(other / "spark-aaaa", 100)
    result = hk.clean_spark_tmp(other, NOW)
    assert result.refused and result.deleted == [] and old.exists()


def test_a_missing_directory_is_refused_not_created(tmp_path: Path) -> None:
    missing = tmp_path / "spark_tmp"
    result = hk.clean_spark_tmp(missing, NOW)
    assert result.refused and not missing.exists()


def test_a_directory_that_cannot_be_removed_is_a_warning_not_an_error(root: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    make(root / "spark-locked", 30)
    make(root / "spark-fine", 30)

    real_rmtree = hk.shutil.rmtree

    def fake_rmtree(path: Path) -> None:
        if Path(path).name == "spark-locked":
            raise PermissionError("in use")
        real_rmtree(path)

    monkeypatch.setattr(hk.shutil, "rmtree", fake_rmtree)
    result = hk.clean_spark_tmp(root, NOW)
    assert [p.name for p in result.deleted] == ["spark-fine"]
    assert [p.name for p, _ in result.failed] == ["spark-locked"]
    assert "Could not remove" in caplog.text


def test_a_junction_or_symlink_is_never_followed(root: Path, tmp_path: Path) -> None:
    target = make(tmp_path / "precious", 100, file_inside=True)
    link = root / "spark-link"
    try:
        os.symlink(target, link, target_is_directory=True)
    except (OSError, NotImplementedError):
        pytest.skip("cannot create a symlink here")
    result = hk.clean_spark_tmp(root, NOW)
    assert result.deleted == [] and (target / "data.bin").exists()
