"""Shared by the run-log tests: the ops tables as TEMP tables made from the real DDL files (sql/007 and sql/011), schema name swapped.

They live in a transaction the test rolls back, so a test needs neither the ops schema nor leaves anything behind.
"""

from sqlalchemy.engine import Connection

from pipelines.ingestion.entsoe_common import REPO_ROOT
from pipelines.orchestration.run_log import LogTables

DDL_007 = (REPO_ROOT / "sql" / "007_ops_run_log.sql").read_text(encoding="utf-8")
DDL_011 = (REPO_ROOT / "sql" / "011_ops_run_stages.sql").read_text(encoding="utf-8")
TEMP = LogTables("pg_temp.runs_t", "pg_temp.items_t", "pg_temp.fresh_t", "pg_temp.stages_t")


def swap_names(ddl: str) -> str:
    """The DDL text with every ops table renamed to its temp table (run_stages first: no name is a prefix of another)."""
    return (
        ddl.replace("ops.run_stages", TEMP.stages).replace("ops.run_items", TEMP.items)
        .replace("ops.freshness", TEMP.freshness).replace("ops.runs", TEMP.runs)
    )


def create_temp_ops_tables(conn: Connection) -> None:
    conn.exec_driver_sql(swap_names(DDL_007))
    conn.exec_driver_sql(swap_names(DDL_011))
