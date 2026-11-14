# runs_summary.py - one line per run since the official start (read-only login)
from pathlib import Path

from dotenv import load_dotenv
import sqlalchemy as sa
import pandas as pd

load_dotenv(Path(__file__).resolve().parent / ".env")
engine = sa.create_engine("postgresql+psycopg://")
q = """
SELECT run_id,
       to_char(started_at AT TIME ZONE 'Asia/Kolkata', 'DD Mon HH24:MI') AS start_ist,
       round((extract(epoch FROM finished_at - started_at) / 60.0)::numeric, 1) AS minutes,
       status, exit_code, git_dirty,
       left(message, 80) AS message
FROM ops.runs
WHERE run_id >= 20
ORDER BY run_id
"""
with engine.connect() as conn:
    print(pd.read_sql(sa.text(q), conn).to_string(index=False))