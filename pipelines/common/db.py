"""Database helper: one place that builds the connection to grid_analytics.

Why: pipeline code must connect as the dedicated `grid_pipeline` role, never as `postgres`, and the
password must come only from the environment (.env via python-dotenv), never from code or logs.
"""

from __future__ import annotations

import logging
import os

from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL, Engine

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


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    check_connection()
