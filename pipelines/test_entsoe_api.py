import os
import pandas as pd
from dotenv import load_dotenv
from entsoe import EntsoePandasClient

load_dotenv()
client = EntsoePandasClient(api_key=os.getenv("ENTSOE_API_KEY"))

start = pd.Timestamp("2020-09-28", tz="UTC")
end = pd.Timestamp("2020-10-02", tz="UTC")

prices = client.query_day_ahead_prices("DK_1", start=start, end=end)
print(prices.head())
print(len(prices), "rows")