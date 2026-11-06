"""The quality run's guards that need no Spark and no database writes: the shared lock and the file layout."""

from datetime import timedelta
from pathlib import Path

from pipelines.orchestration.lock import RunLock
from pipelines.quality import run_quality as rq


def test_a_held_run_lock_stops_the_run_before_anything_else(tmp_path: Path) -> None:
    lock_file = tmp_path / "run_incremental.lock"
    holder = RunLock(lock_file, stale_hours=2)
    holder.acquire()  # held by this (live) process, as the hourly update would hold it
    try:
        assert rq.run_quality(lock_path=lock_file, lock_wait=timedelta(seconds=0)) == rq.EXIT_NO_LOCK
    finally:
        holder.release()
    assert not lock_file.exists()


def test_the_quality_run_shares_the_lock_file_of_the_incremental_update() -> None:
    from pipelines.orchestration.run_incremental import LOCK_PATH

    assert rq.LOCK_PATH == LOCK_PATH


def test_the_advisory_key_differs_from_the_clean_build() -> None:
    from pipelines.processing import clean_zone_hourly as cz

    assert rq.ADVISORY_KEY != cz.ADVISORY_KEY


def test_the_ddl_and_report_paths_exist() -> None:
    assert rq.DDL_PATH.is_file()
    assert rq.LOGS_DIR.name == "logs"


def test_the_fingerprint_sql_uses_an_exact_integer_checksum() -> None:
    assert "::bigint" in rq.FINGERPRINT_SQL and "count(*)" in rq.FINGERPRINT_SQL
