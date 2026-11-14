# check_db.py - read-only connection test for the analysis folder
from pathlib import Path

from dotenv import load_dotenv
import sqlalchemy as sa
import pandas as pd
import numpy, sklearn, lightgbm, statsmodels, matplotlib

load_dotenv(Path(__file__).resolve().parent / ".env")
engine = sa.create_engine("postgresql+psycopg://")

print("pandas", pd.__version__, "| numpy", numpy.__version__, "| scikit-learn", sklearn.__version__,
      "| lightgbm", lightgbm.__version__, "| statsmodels", statsmodels.__version__, "| matplotlib", matplotlib.__version__)

with engine.connect() as conn:
    print(pd.read_sql(sa.text(
        "SELECT current_user AS login, "
        "current_setting('default_transaction_read_only') AS read_only, "
        "current_setting('idle_in_transaction_session_timeout') AS idle_timeout, "
        "has_table_privilege('clean.zone_hourly', 'INSERT') AS can_insert, "
        "has_table_privilege('clean.zone_hourly_staging', 'SELECT') AS can_read_staging"), conn).to_string(index=False))
    print(pd.read_sql(sa.text("SELECT count(*) AS clean_rows FROM clean.zone_hourly"), conn).to_string(index=False))
    print(pd.read_sql(sa.text("SELECT status, count(*) AS runs FROM ops.runs GROUP BY status ORDER BY status"), conn).to_string(index=False))

try:
    with engine.connect() as conn:
        conn.execute(sa.text("CREATE TEMP TABLE write_test (x int)"))
    print("WRITE TEST: write was allowed - this should not happen")
except Exception as e:
    print("WRITE TEST: blocked as expected ->", type(getattr(e, "orig", e)).__name__)