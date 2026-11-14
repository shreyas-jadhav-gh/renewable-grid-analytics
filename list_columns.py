# list_columns.py - column names of the ops and analytics tables (read-only login)
from pathlib import Path

from dotenv import load_dotenv
import sqlalchemy as sa
import pandas as pd

load_dotenv(Path(__file__).resolve().parent / ".env")
engine = sa.create_engine("postgresql+psycopg://")
q = """
SELECT table_schema || '.' || table_name AS tbl,
       string_agg(column_name, ', ' ORDER BY ordinal_position) AS cols
FROM information_schema.columns
WHERE table_schema IN ('ops', 'analytics') AND table_name NOT LIKE '%staging'
GROUP BY 1 ORDER BY 1
"""
with engine.connect() as conn:
    df = pd.read_sql(sa.text(q), conn)
for _, r in df.iterrows():
    print(r.tbl, ":", r.cols, "\n")