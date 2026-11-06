"""Writing the quality tables: staging first, then ONE transaction replaces the final table (quality layer, part B).

Same pattern as the clean build (pipelines/processing/clean_zone_hourly.py): the data go to a staging table after a TRUNCATE; a
single transaction then does DELETE + INSERT ... SELECT into the final table, so readers keep seeing the old table until the commit
and a failure leaves it untouched. Flags and scores are recomputed in full on every run, so a smaller table is normal (a rule can stop
flagging); the only refusal is an EMPTY staging table for scores, which would mean the model produced nothing.
"""

from __future__ import annotations

import io
import logging
import re
from collections.abc import Sequence

import pandas as pd
from sqlalchemy.engine import Connection, Engine

from pipelines.common.spark import jdbc_options

logger = logging.getLogger(__name__)

FLAGS, FLAGS_STAGING = "clean.quality_flags", "clean.quality_flags_staging"
SCORES, SCORES_STAGING = "clean.anomaly_scores", "clean.anomaly_scores_staging"
FLAG_TABLE_COLUMNS = ("zone_id", "utc_timestamp", "column_name", "rule", "severity", "value", "detail", "built_at")
SCORE_TABLE_COLUMNS = ("zone_id", "utc_timestamp", "anomaly_score", "is_anomaly", "model_version", "built_at")
# Spark write settings: small batches and no statement rewriting, the settings that ended the pgjdbc write deadlock seen on the wide
# clean table (see CLAUDE.md). The flag table is narrow and small, so the cost is nothing.
SPARK_WRITE_OVERRIDES = {"batchsize": "1000", "reWriteBatchedInserts": "false"}
_TABLE = re.compile(r"^(?:[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*|pg_temp\.[a-z_][a-z0-9_]*)$")


class StagingEmpty(RuntimeError):
    """Staging holds no rows where rows are required; the final table was not touched."""


def _check(name: str) -> str:
    if not _TABLE.match(name):
        raise ValueError(f"Refusing unsafe table name {name!r}")
    return name


def count_rows(conn: Connection, table: str) -> int:
    return int(conn.exec_driver_sql(f"SELECT count(*) FROM {_check(table)}").scalar_one())


def replace_from_staging(conn: Connection, staging: str, final: str, columns: Sequence[str], allow_empty: bool = False) -> tuple[int, int]:
    """Replace `final` with `staging` on the caller's transaction; return (rows before, rows after).

    Raises StagingEmpty (nothing changed) if staging is empty and `allow_empty` is false. After the insert it checks that final holds
    exactly the staging rows; a mismatch raises, and the caller's rollback leaves the old table in place.
    """
    new, old = count_rows(conn, staging), count_rows(conn, final)
    if new == 0 and not allow_empty:
        raise StagingEmpty(f"{staging} is empty; {final} was not touched")
    cols = ", ".join(columns)
    conn.exec_driver_sql(f"DELETE FROM {_check(final)}")
    conn.exec_driver_sql(f"INSERT INTO {final} ({cols}) SELECT {cols} FROM {_check(staging)}")
    after = count_rows(conn, final)
    if after != new:
        raise RuntimeError(f"{final} holds {after} rows after the insert but staging has {new}; rolling back")
    return old, after


def write_flags_staging(engine: Engine, flags) -> None:
    """TRUNCATE the flag staging table and append the Spark DataFrame `flags` (columns in clean.quality_flags order)."""
    with engine.begin() as conn:
        conn.exec_driver_sql(f"TRUNCATE {FLAGS_STAGING}")
    (
        flags.select(*FLAG_TABLE_COLUMNS).write.format("jdbc").options(**{**jdbc_options("write"), **SPARK_WRITE_OVERRIDES})
        .option("dbtable", FLAGS_STAGING).mode("append").save()
    )


def write_scores_staging(conn: Connection, scores: pd.DataFrame, table: str = SCORES_STAGING) -> None:
    """TRUNCATE the score staging table and fill it from a pandas frame with PostgreSQL COPY (on the caller's transaction).

    Columns must be those of clean.anomaly_scores, timestamps tz-aware UTC. COPY loads about 465,000 rows in a few seconds; a multi-row
    INSERT took 40 seconds for the same frame.
    """
    if list(scores.columns) != list(SCORE_TABLE_COLUMNS):
        raise ValueError(f"scores must have the columns {list(SCORE_TABLE_COLUMNS)}, got {list(scores.columns)}")
    conn.exec_driver_sql(f"TRUNCATE {_check(table)}")
    buffer = io.StringIO()
    scores.to_csv(buffer, index=False, header=False, date_format="%Y-%m-%d %H:%M:%S%z")
    buffer.seek(0)
    with conn.connection.cursor() as cursor:  # the DBAPI cursor of the same connection, so it joins the caller's transaction
        cursor.copy_expert(f"COPY {table} ({', '.join(SCORE_TABLE_COLUMNS)}) FROM STDIN WITH (FORMAT csv)", buffer)
