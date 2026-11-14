# test_queries.py - run each dashboard query with the read-only login and print row counts
import re
import sys
from pathlib import Path

from dotenv import load_dotenv
import sqlalchemy as sa
import pandas as pd

load_dotenv(Path(__file__).resolve().parents[1] / ".env")
engine = sa.create_engine("postgresql+psycopg://")
text = Path(sys.argv[1]).read_text(encoding="utf-8")
parts = re.split(r"^-- name: *(\S+) *$", text, flags=re.M)
with engine.connect() as conn:
    for name, sql in zip(parts[1::2], parts[2::2]):
        df = pd.read_sql(sa.text(sql), conn)
        print(f"{name}: {len(df)} rows; columns: {', '.join(df.columns)}")