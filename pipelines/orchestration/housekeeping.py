"""Housekeeping before a pipeline run: remove old Spark scratch directories.

Why: every Spark session on Windows leaves empty `spark-*` (and `blockmgr-*`) directories in `spark.local.dir`
(data/spark_tmp/); Windows does not remove them at exit and an hourly run would collect 24 sets a day.

Deliberately narrow, because this is a delete: only DIRECT children of the one Spark temp directory, only real
directories (never a symlink or junction, never a file), only names starting `spark-` or `blockmgr-`, only older
than the age limit. Nothing else is ever touched, and a directory that cannot be removed (Windows file lock) is a
warning, not an error. Call it while holding the run lock: then no pipeline Spark session can be using them.
"""

from __future__ import annotations

import logging
import os
import shutil
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

logger = logging.getLogger(__name__)

PREFIXES = ("spark-", "blockmgr-")
MAX_AGE = timedelta(days=1)
REQUIRED_NAME = "spark_tmp"  # the directory's own name (data/spark_tmp); any other directory is refused


@dataclass
class HousekeepingResult:
    candidates: list[Path] = field(default_factory=list)  # old Spark directories found
    deleted: list[Path] = field(default_factory=list)
    failed: list[tuple[Path, str]] = field(default_factory=list)
    refused: str | None = None  # why nothing was looked at


def old_spark_dirs(root: Path, now: datetime, max_age: timedelta = MAX_AGE) -> list[Path]:
    """Direct children of `root` that are real directories named spark-* or blockmgr-* and older than `max_age`."""
    cutoff = (now - max_age).timestamp()
    found = []
    for entry in sorted(root.iterdir()):
        if not entry.name.startswith(PREFIXES):
            continue
        if entry.is_symlink() or os.path.isjunction(entry) or not entry.is_dir():
            continue
        try:
            if entry.stat().st_mtime < cutoff:
                found.append(entry)
        except OSError:
            continue
    return found


def clean_spark_tmp(root: Path, now: datetime | None = None, max_age: timedelta = MAX_AGE, dry_run: bool = False, required_name: str | None = REQUIRED_NAME) -> HousekeepingResult:
    """Delete (or with `dry_run` only list) old Spark scratch directories directly under `root`."""
    result = HousekeepingResult()
    now = now or datetime.now(UTC)
    if required_name is not None and root.name != required_name:
        result.refused = f"{root} is not a directory named {required_name!r}"
    elif root.is_symlink() or os.path.isjunction(root) or not root.is_dir():
        result.refused = f"{root} does not exist or is not a plain directory"
    if result.refused:
        logger.warning("Spark temp housekeeping skipped: %s", result.refused)
        return result
    result.candidates = old_spark_dirs(root, now, max_age)
    if dry_run:
        return result
    for path in result.candidates:
        try:
            shutil.rmtree(path)
            result.deleted.append(path)
        except OSError as exc:
            result.failed.append((path, f"{type(exc).__name__}: {exc}"))
            logger.warning("Could not remove %s: %s", path, exc)
    logger.info("Spark temp housekeeping: %d old directories removed, %d could not be removed (%s)", len(result.deleted), len(result.failed), root)
    return result
