# last_runs.py - show the latest pipeline runs (read-only login)
from pathlib import Path

from dotenv import load_dotenv
import sqlalchemy as sa
import pandas as pd

load_dotenv(Path(__file__).resolve().parent / ".env")
engine = sa.create_engine("postgresql+psycopg://")
pd.set_option("display.max_colwidth", 120)

with engine.connect() as conn:
    runs = pd.read_sql(sa.text("SELECT * FROM ops.runs ORDER BY started_at DESC LIMIT 3"), conn)
print(runs.T.to_string())