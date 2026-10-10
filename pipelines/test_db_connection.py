import os
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

load_dotenv()
url = URL.create(
    "postgresql+psycopg2",
    username="postgres",
    password=os.getenv("DB_PASSWORD"),
    host="localhost",
    port=5432,
    database="grid_analytics",
)
engine = create_engine(url)
with engine.connect() as conn:
    print(conn.execute(text("select version()")).scalar())