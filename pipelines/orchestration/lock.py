"""A lock file so two incremental runs can never overlap.

The lock is a small JSON file created atomically (O_EXCL), holding the pid and start time of its owner.
A second run that finds a live, recent lock stops (LockHeldError). A lock is stale, reported and cleared,
if it is older than `stale_hours` OR its process no longer exists (a crashed run must not block the
hourly schedule for two hours) OR it cannot be read. Only standard library: no new packages.
"""

from __future__ import annotations

import json
import logging
import os
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import TracebackType

logger = logging.getLogger(__name__)

_ATTEMPTS = 3  # create, clear a stale lock, create again (a third try covers a race with another clearing run)


class LockHeldError(Exception):
    """Another run holds a fresh lock; this run must not start."""

    def __init__(self, pid: int, started_at: datetime, age: timedelta) -> None:
        self.pid, self.started_at, self.age = pid, started_at, age
        super().__init__(f"another run is active: pid {pid}, started {started_at:%Y-%m-%dT%H:%M:%SZ} ({age.total_seconds() / 60:.0f} min ago)")


@dataclass(frozen=True)
class LockInfo:
    pid: int
    started_at: datetime


def pid_alive(pid: int) -> bool:
    """True if a process with this pid exists.

    Windows uses OpenProcess through ctypes: `os.kill(pid, 0)` must not be used there, because signal 0 is
    CTRL_C_EVENT on Windows and can interrupt the target. Elsewhere `os.kill(pid, 0)` only checks.
    """
    if pid <= 0:
        return False
    if sys.platform == "win32":
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.OpenProcess.restype = wintypes.HANDLE
        handle = kernel32.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
        if not handle:
            return ctypes.get_last_error() == 5  # ERROR_ACCESS_DENIED: it exists but belongs to someone else
        try:
            code = wintypes.DWORD()
            return bool(kernel32.GetExitCodeProcess(handle, ctypes.byref(code))) and code.value == 259  # STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def read_lock(path: Path) -> LockInfo | None:
    """The lock's owner, or None if the file is missing or unreadable."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return LockInfo(int(data["pid"]), datetime.fromisoformat(data["started_at"]))
    except (OSError, ValueError, KeyError, TypeError):
        return None


class RunLock:
    """Context manager around the lock file. `notes` collects what was cleared, for the run log."""

    def __init__(
        self,
        path: Path,
        stale_hours: int,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
        alive: Callable[[int], bool] = pid_alive,
    ) -> None:
        self.path, self.stale_after, self._now, self._alive = path, timedelta(hours=stale_hours), now, alive
        self.notes: list[str] = []
        self._held = False

    def _stale_reason(self, info: LockInfo | None) -> str | None:
        """Why an existing lock may be cleared, or None if it is a live, recent lock."""
        if info is None:
            return "the lock file is unreadable"
        age = self._now() - info.started_at
        if age > self.stale_after:
            return f"the lock is {age.total_seconds() / 3600:.1f} h old (limit {self.stale_after.total_seconds() / 3600:.0f} h), pid {info.pid}"
        if not self._alive(info.pid):
            return f"its process (pid {info.pid}) is no longer running"
        return None

    def acquire(self) -> None:
        """Take the lock, clearing a stale one first (and reporting it), or raise LockHeldError."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        for _ in range(_ATTEMPTS):
            try:
                fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            except FileExistsError:
                info = read_lock(self.path)
                reason = self._stale_reason(info)
                if reason is None:
                    assert info is not None
                    raise LockHeldError(info.pid, info.started_at, self._now() - info.started_at) from None
                note = f"stale lock cleared: {reason}"
                logger.warning("%s", note)
                self.notes.append(note)
                try:
                    self.path.unlink()
                except FileNotFoundError:
                    pass  # another run cleared it first; try to create again
                continue
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump({"pid": os.getpid(), "started_at": self._now().isoformat()}, f)
            self._held = True
            return
        raise RuntimeError(f"Could not take the lock {self.path} after {_ATTEMPTS} attempts")

    @property
    def held(self) -> bool:
        """True while this object holds the lock (acquired and not yet released)."""
        return self._held

    def release(self) -> None:
        """Remove the lock if it is ours (never another run's)."""
        if not self._held:
            return
        info = read_lock(self.path)
        if info is not None and info.pid == os.getpid():
            try:
                self.path.unlink()
            except FileNotFoundError:
                pass
        self._held = False

    def __enter__(self) -> RunLock:
        self.acquire()
        return self

    def __exit__(self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None) -> None:
        self.release()


class LockWaitTimeout(Exception):
    """The lock stayed held for the whole waiting time."""


def acquire_waiting(
    lock: RunLock,
    max_wait: timedelta,
    poll_seconds: float = 30.0,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> None:
    """Take the lock, waiting for the current holder to finish for at most `max_wait`; then raise LockWaitTimeout.

    Why: the hourly incremental run holds this lock for a few minutes. A job that needs a consistent view of
    the raw tables (the clean build) waits for it instead of failing, but not forever: a hung holder must
    become a clear error. Stale locks are still cleared by RunLock.acquire itself.
    """
    deadline = clock() + max_wait.total_seconds()
    announced = False
    while True:
        try:
            lock.acquire()
            return
        except LockHeldError as exc:
            remaining = deadline - clock()
            if remaining <= 0:
                raise LockWaitTimeout(f"Gave up after {max_wait.total_seconds() / 60:.0f} min: {exc}") from exc
            if not announced:
                logger.info("Waiting up to %.0f min for the run that holds the lock (%s)", max_wait.total_seconds() / 60, exc)
                announced = True
            sleep(min(poll_seconds, remaining))


def enter_lock(
    existing: RunLock | None, path: Path, stale_hours: int, max_wait: timedelta,
    sleep: Callable[[float], None] = time.sleep,
) -> tuple[RunLock, bool]:
    """The lock a stage runs under: (lock, owned).

    Why: the hourly chain takes the run lock ONCE and passes it to every stage. The lock file holds a pid, so this process
    cannot take it a second time (it would see its own live pid and wait for itself). With `existing` given nothing is
    acquired, `owned` is False and the stage must not release it. Without one, the stage takes the lock itself, waiting up
    to `max_wait` (LockWaitTimeout if it stays held), and `owned` is True: release it in a finally.
    """
    if existing is not None:
        if not existing.held:
            raise RuntimeError("A lock was passed to the stage but it is not held; the chain must acquire it first")
        return existing, False
    lock = RunLock(path, stale_hours)
    acquire_waiting(lock, max_wait, sleep=sleep)
    return lock, True
