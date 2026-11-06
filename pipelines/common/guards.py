"""The no-shrink guard shared by the raw loaders (used by the incremental run).

Why: every loader replaces a chunk with delete-then-insert. For a full backfill that is right, but an
unattended run re-fetches a short window again and again, and a source that retracts a value or answers
with a partial document would silently delete good stored rows. This guard runs inside the loader's
transaction, just before the delete: if the stored window holds a value that the new answer lacks, the
chunk fails and nothing is written, so a person can review. It also counts the values that were revised
(same key, different value), for information only.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from typing import Any

import numpy as np
import pandas as pd
from sqlalchemy.engine import Connection

VALUE_TOLERANCE = 1e-9  # values closer than this are the same number (the API text is parsed to the same float)
# (connection, rows about to be written, chunk) -> number of revised values; raises ShrinkError to refuse
BeforeReplace = Callable[[Connection, pd.DataFrame, Any], int]


class ShrinkError(Exception):
    """The new answer lacks values that are already stored inside the window; nothing is written."""


def _ns_utc(frame: pd.DataFrame, time_col: str) -> pd.DataFrame:
    """Copy with the time column as nanosecond UTC, so database and parsed timestamps compare equal."""
    out = frame.copy()
    out[time_col] = pd.to_datetime(out[time_col], utc=True).astype("datetime64[ns, UTC]")
    return out


def check_no_shrink(
    conn: Connection,
    table: str,
    rows: pd.DataFrame,
    key_cols: Sequence[str],
    scope: Mapping[str, Any],
    start: datetime,
    end: datetime,
    label: str,
    time_col: str = "utc_timestamp",
    value_col: str = "value",
) -> int:
    """Compare the stored window with the new rows; return the number of revised values, or raise ShrinkError.

    `key_cols` are the columns (all present in `rows`) that identify a value inside the scope, including
    the time column. `scope` holds the constant filters of the chunk (zone, area, measure, ...); a list
    value means 'any of'. The window is the half-open [start, end), the same range the loader deletes.
    """
    if table.count(".") > 1 or not table.replace(".", "").replace("_", "").isalnum():
        raise ValueError(f"Refusing unsafe table name {table!r}")
    clauses, params = [], []
    for column, value in scope.items():
        if not column.replace("_", "").isalnum():
            raise ValueError(f"Refusing unsafe column name {column!r}")
        if isinstance(value, (list, tuple)):
            clauses.append(f"{column} = ANY(%s)")
            params.append(list(value))
        else:
            clauses.append(f"{column} = %s")
            params.append(value)
    cols = ", ".join([*key_cols, value_col])
    where = " AND ".join([*clauses, f"{time_col} >= %s", f"{time_col} < %s"])
    stored = pd.DataFrame(conn.exec_driver_sql(f"SELECT {cols} FROM {table} WHERE {where}", (*params, start, end)).fetchall(), columns=[*key_cols, value_col])
    if stored.empty:
        return 0
    old = _ns_utc(stored, time_col)
    new = _ns_utc(rows[[*key_cols, value_col]], time_col)
    merged = old.merge(new, on=list(key_cols), how="left", suffixes=("_old", "_new"), indicator=True)
    lost = merged[merged["_merge"] == "left_only"]
    if not lost.empty:
        first = lost.sort_values(time_col).iloc[0]
        raise ShrinkError(
            f"{label}: the new answer lacks {len(lost)} of {len(stored)} stored values in the window "
            f"[{start:%Y-%m-%dT%H:%MZ}, {end:%Y-%m-%dT%H:%MZ}) (first missing: {first[time_col]:%Y-%m-%dT%H:%MZ}); nothing written"
        )
    both = merged[f"{value_col}_old"].to_numpy(dtype="float64"), merged[f"{value_col}_new"].to_numpy(dtype="float64")
    return int((~np.isclose(both[0], both[1], rtol=0, atol=VALUE_TOLERANCE)).sum())
