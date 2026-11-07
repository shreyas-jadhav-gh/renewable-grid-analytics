"""Database helper: one place that builds the connection to grid_analytics.

Why: pipeline code must connect as the dedicated `grid_pipeline` role, never as `postgres`, and the
password must come only from the environment (.env via python-dotenv), never from code or logs.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL, Engine
from sqlalchemy.exc import OperationalError

logger = logging.getLogger(__name__)

DEFAULT_HOST = "localhost"
DEFAULT_PORT = 5432
DEFAULT_DB_NAME = "grid_analytics"


def _require_env(name: str) -> str:
    """Return a required environment variable or raise a clear error (never echoing its value)."""
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Missing required environment variable {name}; set it in .env")
    return value


def build_url() -> URL:
    """Build the connection URL from PIPELINE_DB_USER / PIPELINE_DB_PASSWORD.

    Host, port and database name default to the local setup and can be overridden with the optional
    DB_HOST, DB_PORT and DB_NAME variables. URL.create keeps the password out of string formatting.
    """
    load_dotenv()
    return URL.create(
        "postgresql+psycopg2",
        username=_require_env("PIPELINE_DB_USER"),
        password=_require_env("PIPELINE_DB_PASSWORD"),
        host=os.getenv("DB_HOST", DEFAULT_HOST),
        port=int(os.getenv("DB_PORT", DEFAULT_PORT)),
        database=os.getenv("DB_NAME", DEFAULT_DB_NAME),
    )


def get_engine() -> Engine:
    """Return a SQLAlchemy engine for the pipeline role. Connects lazily on first use."""
    return create_engine(build_url())


def check_connection() -> tuple[str, str]:
    """Connect, log who we are, and return (current_user, server version).

    Why: a one-call check that the role, password and database are set up correctly. Logs only the
    user name and version, never the URL.
    """
    engine = get_engine()
    try:
        with engine.connect() as conn:
            user, version = conn.execute(text("select current_user, version()")).one()
    finally:
        engine.dispose()
    logger.info("Connected as %s to %s", user, version)
    return user, version


class DdlLockTimeout(RuntimeError):
    """A startup DDL file could not get its lock in time (usually a reader transaction that is still open)."""


DDL_LOCK_TIMEOUT = "30s"


def apply_sql_file(path: Path | str, engine: Engine | None = None, lock_timeout: str = DDL_LOCK_TIMEOUT) -> None:
    """Run a plain-SQL file (e.g. sql/002_raw_opsd.sql) as the pipeline role, in one transaction.

    Why: DDL for tables the pipeline owns must be applied by `grid_pipeline`, not `postgres`, so the
    owner is right. One transaction means a file applies fully or not at all. The whole file goes to the
    server as ONE string (no splitting on semicolons), so `DO $$ ... $$` blocks work. Only for plain SQL:
    files with psql meta-commands (like 001_roles_and_schemas.sql) must be run with psql.

    `SET LOCAL lock_timeout` lasts for this transaction only: a statement that cannot get its lock within
    `lock_timeout` fails with a clear message instead of waiting for ever behind someone else's open
    transaction (an unattended hourly run must not hang). The files also check the catalog first, so in
    steady state they ask for no lock at all.
    """
    path = Path(path)
    sql = path.read_text(encoding="utf-8")
    own_engine = engine is None
    engine = engine or get_engine()
    try:
        with engine.begin() as conn:
            conn.exec_driver_sql(f"SET LOCAL lock_timeout = '{lock_timeout}'")
            conn.exec_driver_sql(sql)  # driver-level: no ':name' bind parsing of the file's text
    except OperationalError as exc:
        if "lock timeout" in str(exc).lower() or "could not obtain lock" in str(exc).lower():
            raise DdlLockTimeout(
                f"{path.name}: could not get a lock within {lock_timeout}. Another session probably holds an open transaction on one of its "
                "tables (a notebook or report that was left open). Close it and run again. Nothing was changed."
            ) from exc
        raise
    finally:
        if own_engine:
            engine.dispose()
    logger.info("Applied %s", path.name)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    check_connection()
