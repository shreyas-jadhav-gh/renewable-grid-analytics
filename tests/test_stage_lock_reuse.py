"""The lock rules of the stage runners: inside the chain they reuse the HELD lock, on their own they behave as before.

`db.get_engine` is replaced by a function that raises, so each runner stops right after the lock step: no database, no Spark. That is enough
to see what each runner does with the lock (take it, wait for it, leave it alone, release it).
"""

import json
import os
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from pipelines.common import db
from pipelines.orchestration.lock import LockWaitTimeout, RunLock, enter_lock
from pipelines.processing import build_analytics, clean_zone_hourly
from pipelines.quality import run_quality

RUNNERS: list[tuple[str, Callable]] = [
    ("clean", clean_zone_hourly.run_build),
    ("quality", run_quality.run_quality),
    ("analytics", build_analytics.run_build),
]
NO_WAIT = timedelta(0)


class NoDatabase(RuntimeError):
    pass


@pytest.fixture(autouse=True)
def no_database(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(*args, **kwargs):
        raise NoDatabase("test: no database")

    monkeypatch.setattr(db, "get_engine", boom)


def another_run_holds(path: Path) -> None:
    """A live, recent lock: this process's own pid counts as alive, so a second acquire sees 'another run is active'."""
    path.write_text(json.dumps({"pid": os.getpid(), "started_at": datetime.now(UTC).isoformat()}), encoding="utf-8")


# ---------- enter_lock ----------


def test_enter_lock_with_a_held_lock_acquires_nothing_and_does_not_own_it(tmp_path: Path) -> None:
    held = RunLock(tmp_path / "run.lock", 2)
    held.acquire()
    lock, owned = enter_lock(held, tmp_path / "other.lock", 2, NO_WAIT)
    assert lock is held and owned is False
    assert not (tmp_path / "other.lock").exists()  # the path argument is ignored when a lock is passed
    held.release()


def test_enter_lock_refuses_a_lock_that_is_not_held(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match="not held"):
        enter_lock(RunLock(tmp_path / "run.lock", 2), tmp_path / "run.lock", 2, NO_WAIT)


def test_enter_lock_without_one_takes_it_and_owns_it(tmp_path: Path) -> None:
    lock, owned = enter_lock(None, tmp_path / "run.lock", 2, NO_WAIT)
    assert owned is True and lock.held and (tmp_path / "run.lock").exists()
    lock.release()
    assert not (tmp_path / "run.lock").exists()


def test_enter_lock_gives_up_when_another_run_keeps_the_lock(tmp_path: Path) -> None:
    another_run_holds(tmp_path / "run.lock")
    with pytest.raises(LockWaitTimeout):
        enter_lock(None, tmp_path / "run.lock", 2, NO_WAIT)


def test_the_same_process_cannot_take_the_lock_twice(tmp_path: Path) -> None:
    """The reason the chain must pass its lock down: a second acquire in this process waits for ourselves."""
    first = RunLock(tmp_path / "run.lock", 2)
    first.acquire()
    with pytest.raises(LockWaitTimeout):
        enter_lock(None, tmp_path / "run.lock", 2, NO_WAIT)
    first.release()


# ---------- the three runners ----------


@pytest.mark.parametrize(("name", "runner"), RUNNERS)
def test_inside_the_chain_the_held_lock_is_reused_not_waited_for_and_not_released(name: str, runner: Callable, tmp_path: Path) -> None:
    path = tmp_path / "run.lock"
    held = RunLock(path, 2)
    held.acquire()
    code = runner(lock_path=path, lock_wait=NO_WAIT, held_lock=held)
    assert code == 1  # it got past the lock and failed at the (missing) database, instead of exiting 3 for a lock held by ourselves
    assert held.held and path.exists()  # the chain's lock is still there for the next stage
    held.release()


@pytest.mark.parametrize(("name", "runner"), RUNNERS)
def test_standalone_the_runner_takes_its_own_lock_and_releases_it(name: str, runner: Callable, tmp_path: Path) -> None:
    path = tmp_path / "run.lock"
    assert runner(lock_path=path, lock_wait=NO_WAIT) == 1  # stopped at the missing database
    assert not path.exists()  # its own lock was released even though the run failed early


@pytest.mark.parametrize(("name", "runner"), RUNNERS)
def test_standalone_with_another_run_holding_the_lock_exits_3_and_leaves_that_lock(name: str, runner: Callable, tmp_path: Path) -> None:
    path = tmp_path / "run.lock"
    another_run_holds(path)
    assert runner(lock_path=path, lock_wait=NO_WAIT) == 3
    assert path.exists()
