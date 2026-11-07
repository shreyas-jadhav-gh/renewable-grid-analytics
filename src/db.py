"""Read-only database access for the analysis workspace.

Connection settings come from the PG* variables in the analysis folder's .env
(loaded with python-dotenv, never opened or printed here). libpq reads the PG*
variables itself, so the URL below carries no host, user or password.
Nothing secret is ever printed: errors name missing variables, not values.
"""
from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path

import pandas as pd
import sqlalchemy as sa
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]          # the analysis folder
ENV_FILE = ROOT / ".env"
REQUIRED_VARS = ("PGHOST", "PGDATABASE", "PGUSER", "PGPASSWORD")


@lru_cache(maxsize=1)
def get_engine() -> sa.Engine:
    """SQLAlchemy engine for the read-only login (cached; call engine.dispose() when done)."""
    load_dotenv(ENV_FILE)
    missing = [v for v in REQUIRED_VARS if not os.environ.get(v)]
    if missing:
        raise RuntimeError(f"Missing environment variables (names only): {', '.join(missing)}")
    return sa.create_engine(
        "postgresql+psycopg://",
        pool_pre_ping=True,
        connect_args={
            "application_name": "analysis",
            # belt and braces: the login is read-only already; also cap runaway queries at 5 minutes
            "options": "-c default_transaction_read_only=on -c statement_timeout=300000 -c timezone=UTC",
        },
    )


def read_sql(query: str, params: dict | None = None) -> pd.DataFrame:
    """Run one SELECT and return a DataFrame.

    The connection lives only inside the with-block, so no transaction is left open.
    Use :name placeholders in the query and pass values through params.
    """
    with get_engine().connect() as conn:
        return pd.read_sql(sa.text(query), conn, params=params)
