"""Tests for pipelines.orchestration.lock. Real files in tmp_path, a controllable clock and pid check."""

import json
import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from pipelines.orchestration.lock import LockHeldError, RunLock, pid_alive, read_lock

T0 = datetime(2026, 11, 6, 12, 0, tzinfo=UTC)


def write_lock(path: Path, pid: int, started_at: datetime) -> None:
    path.write_text(json.dumps({"pid": pid, "started_at": started_at.isoformat()}), encoding="utf-8")


def make(path: Path, now: datetime = T0, alive=lambda pid: True) -> RunLock:
    return RunLock(path, 2, now=lambda: now, alive=alive)


def test_acquire_writes_pid_and_time_and_release_removes_the_file(tmp_path: Path) -> None:
    path = tmp_path / "logs" / "run.lock"
    lock = make(path)
    lock.acquire()
    info = read_lock(path)
    assert info is not None and info.pid == os.getpid() and info.started_at == T0
    lock.release()
    assert not path.exists()


def test_a_second_run_is_refused_while_the_first_is_alive_and_recent(tmp_path: Path) -> None:
    path = tmp_path / "run.lock"
    write_lock(path, 4242, T0 - timedelta(minutes=30))
    with pytest.raises(LockHeldError, match="pid 4242") as info:
        make(path).acquire()
    assert info.value.age == timedelta(minutes=30)
    assert read_lock(path).pid == 4242  # the other run's lock is untouched


def test_two_real_acquires_in_a_row_cannot_both_succeed(tmp_path: Path) -> None:
    path = tmp_path / "run.lock"
    first, second = make(path), make(path)
    first.acquire()
    with pytest.raises(LockHeldError):
        second.acquire()
    first.release()
    second.acquire()  # free again
    second.release()


def test_a_lock_older_than_the_limit_is_reported_and_cleared(tmp_path: Path) -> None:
    path = tmp_path / "run.lock"
    write_lock(path, 4242, T0 - timedelta(hours=2, minutes=1))  # its process is 'alive', but it is too old
    lock = make(path)
    lock.acquire()
    assert len(lock.notes) == 1 and "2.0 h old" in lock.notes[0] and "pid 4242" in lock.notes[0]
    assert read_lock(path).pid == os.getpid()
    lock.release()


def test_a_lock_exactly_at_the_limit_is_still_valid(tmp_path: Path) -> None:
    path = tmp_path / "run.lock"
    write_lock(path, 4242, T0 - timedelta(hours=2))
    with pytest.raises(LockHeldError):
        make(path).acquire()


def test_a_lock_of_a_dead_process_is_cleared_at_once(tmp_path: Path) -> None:
    path = tmp_path / "run.lock"
    write_lock(path, 4242, T0 - timedelta(minutes=5))
    lock = make(path, alive=lambda pid: False)
    lock.acquire()
    assert lock.notes == ["stale lock cleared: its process (pid 4242) is no longer running"]
    lock.release()


@pytest.mark.parametrize("content", ["", "not json", '{"pid": "x"}', '{"started_at": "2026-11-06T12:00:00+00:00"}'])
def test_an_unreadable_lock_is_cleared_and_reported(tmp_path: Path, content: str) -> None:
    path = tmp_path / "run.lock"
    path.write_text(content, encoding="utf-8")
    lock = make(path)
    lock.acquire()
    assert lock.notes == ["stale lock cleared: the lock file is unreadable"]
    lock.release()


def test_release_never_removes_another_runs_lock(tmp_path: Path) -> None:
    path = tmp_path / "run.lock"
    lock = make(path)
    lock.acquire()
    write_lock(path, 4242, T0)  # someone replaced it (for example after clearing it as stale)
    lock.release()
    assert read_lock(path).pid == 4242


def test_context_manager_releases_on_error(tmp_path: Path) -> None:
    path = tmp_path / "run.lock"
    with pytest.raises(RuntimeError):
        with make(path):
            assert path.exists()
            raise RuntimeError("boom")
    assert not path.exists()


def test_pid_alive_is_true_for_this_process_and_false_for_a_finished_one() -> None:
    assert pid_alive(os.getpid())
    proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        assert pid_alive(proc.pid)
    finally:
        proc.kill()
        proc.wait()
    assert not pid_alive(proc.pid)


@pytest.mark.parametrize("bad", [0, -5])
def test_pid_alive_rejects_nonsense_pids(bad: int) -> None:
    assert not pid_alive(bad)


# ---------- waiting for the lock ----------

from pipelines.orchestration.lock import LockWaitTimeout, acquire_waiting  # noqa: E402


class FakeTime:
    """A fake clock: sleeping advances it, and a hook can run at a chosen time (for example to release the lock)."""

    def __init__(self) -> None:
        self.now, self.sleeps, self.at = 0.0, [], {}

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds
        for when in [t for t in self.at if t <= self.now]:
            self.at.pop(when)()


def test_waiting_takes_the_lock_at_once_when_it_is_free(tmp_path: Path) -> None:
    ft, lock = FakeTime(), make(tmp_path / "run.lock")
    acquire_waiting(lock, timedelta(minutes=15), sleep=ft.sleep, clock=ft.clock)
    assert ft.sleeps == [] and read_lock(tmp_path / "run.lock").pid == os.getpid()
    lock.release()


def test_waiting_picks_the_lock_up_when_the_holder_finishes(tmp_path: Path) -> None:
    path = tmp_path / "run.lock"
    write_lock(path, 4242, T0 - timedelta(minutes=1))
    ft = FakeTime()
    ft.at[90.0] = path.unlink  # the other run ends after 90 seconds
    lock = make(path)
    acquire_waiting(lock, timedelta(minutes=15), poll_seconds=30, sleep=ft.sleep, clock=ft.clock)
    assert ft.sleeps == [30, 30, 30] and read_lock(path).pid == os.getpid()
    lock.release()


def test_waiting_gives_up_after_the_limit_with_a_clear_message(tmp_path: Path) -> None:
    path = tmp_path / "run.lock"
    write_lock(path, 4242, T0 - timedelta(minutes=1))
    ft = FakeTime()
    with pytest.raises(LockWaitTimeout, match=r"Gave up after 15 min: another run is active: pid 4242"):
        acquire_waiting(make(path), timedelta(minutes=15), poll_seconds=60, sleep=ft.sleep, clock=ft.clock)
    assert ft.now == 900.0 and read_lock(path).pid == 4242  # waited the full 15 minutes; the other lock is untouched


def test_waiting_never_sleeps_past_the_deadline(tmp_path: Path) -> None:
    path = tmp_path / "run.lock"
    write_lock(path, 4242, T0)
    ft = FakeTime()
    with pytest.raises(LockWaitTimeout):
        acquire_waiting(make(path), timedelta(seconds=100), poll_seconds=60, sleep=ft.sleep, clock=ft.clock)
    assert ft.sleeps == [60, 40]


def test_waiting_clears_a_stale_lock_instead_of_waiting_for_it(tmp_path: Path) -> None:
    path = tmp_path / "run.lock"
    write_lock(path, 4242, T0 - timedelta(hours=3))
    ft, lock = FakeTime(), make(path)
    acquire_waiting(lock, timedelta(minutes=15), sleep=ft.sleep, clock=ft.clock)
    assert ft.sleeps == [] and "stale lock cleared" in lock.notes[0]
    lock.release()
