# Project Scope

**Project:** Renewable Grid Integration and Price Volatility Analytics
**Programme:** M.Tech (AIML), Symbiosis Institute of Technology, Pune
**Courses:** Data Engineering Essentials + Exploratory Data Analysis (common capstone)
**Project ID:** 7 | Energy & Smart Grid Analytics | SDG 7
**Last updated:** 2 November 2026 (aligned with `CLAUDE.md`, `config/zones.yaml` and the data dictionary; on 21 October 2026 Apache Spark, two machine-learning components and a novelty comparison were added, after feedback from other groups' reviews and the course guidelines)

## 1. Problem framing

The growing integration of renewable energy is reshaping electricity prices in Europe. Wind and solar are the primary variable drivers, because their output follows the weather rather than demand. The project builds a quality-checked dataset and pipeline, and uses it to study how renewable output relates to price level, volatility, negative-price hours and the market value of wind and solar.

## 2. Unit of analysis: bidding zones

Electricity prices in Europe are set per **bidding zone**, not per country. Germany and Luxembourg share one zone (`DE_LU`), Denmark has two (`DK_1`, `DK_2`), and Norway and Sweden have several each. The project compares zones with contrasting generation mixes. Zones are listed in a configuration file, so adding one needs no code change.

## 3. Zones

| Zone | Grid character | Role | Coverage |
|---|---|---|---|
| `DK_1` West Denmark | Very wind-heavy | Committed | 2015 to present |
| Germany (`DE_AT_LU`, then `DE_LU`) | Wind, solar and coal; Europe's largest market | Committed | 2015 to present; price from the API (see 5.2) |
| `IT_NORD` Northern Italy | Solar and gas | Committed | 2015 to present |
| `NO_2` Southern Norway | Hydro-dominated price contrast | Committed | 2015 to present (no solar series; small wind) |
| `GB_GBN` Great Britain | Offshore wind and gas | Stretch: historical comparison | 2015 to Sep 2020, from OPSD only (`api: false` in `config/zones.yaml`) |

This replaces the earlier five-zone plan.

## 4. Data sources and periods

| Layer | Source | Period | Status |
|---|---|---|---|
| Batch history | Open Power System Data, hourly time series CSV | 2015 to 30 Sep 2020 | Downloaded and inspected |
| Recent data | ENTSO-E Transparency Platform REST API (entsoe-py) | Prices from 1 Sep 2020 (September 2020 is the overlap check), German prices for the whole period; actual load, actual generation by type and day-ahead forecasts (load, wind, solar) for every zone over its whole range from 2015. OPSD is a validation source for load, wind and solar | API access granted 12 Oct 2026; token in `.env`, never in git; test calls passed |
| Weather | Open-Meteo Historical Weather API, model ERA5 only; 5 variables at 3 proxy points per zone (DE, DK_1, IT_NORD, NO_2; none for GB_GBN) | 2015-01-01 to 2026-10-31 UTC (ERA5 lags about 5 days; default end = today minus 6 days) | Loaded into `raw.weather_hourly` on 6 Nov 2026: 6,223,680 rows, complete (details and verification in `docs/data_dictionary.md` section 8). Attribution: see below |

Weather data by [Open-Meteo.com](https://open-meteo.com/) (CC BY 4.0, changes made: hourly values are aligned and averaged). "Generated using Copernicus Climate Change Service information 2022." (ERA5, Hersbach et al. 2023, https://doi.org/10.24381/cds.adbb2d47).

Weather alignment rule: ENTSO-E values are stamped with the start of their interval, Open-Meteo `shortwave_radiation` and `precipitation` with the end of theirs (the preceding hour). The clean layer therefore joins those two at `T+1h`; raw is not shifted. Confirmed on 2019 German solar data: correlation with radiation at `T-1h`, `T`, `T+1h` is 0.8185, 0.9337, 0.9774.

## 5. Integration rules

### 5.1 OPSD to API handover
- OPSD is treated as complete up to 22:00 UTC on 30 Sep 2020. Its final row (23:00 UTC) is only partly populated and has no prices.
- The API is pulled from 1 Sep 2020, so September 2020 overlaps OPSD and serves as the consistency check. For prices, where both sources have a value, the API wins. Load, generation and forecasts are taken from the API for the whole range from 2015, and OPSD only validates them (and is GB's only source). GB is never pulled (`api: false`). Raw values are stored as published; nothing is spliced or scaled.
- Overlap hours are a consistency check. For DK_1 in September 2020, 719 overlapping price hours matched exactly. This is expected, because OPSD draws much of its data from ENTSO-E.
- The API returns local time. Everything is converted to UTC immediately after ingestion.
- Resolution varies by zone and day, so code uses `resolution_minutes` per row and never a date. Day-ahead prices are 15-minute from 2024-12-31 23:00 UTC in IT_NORD, from 2025-02-20 23:00 UTC in NO_2 (some days are published hourly again) and from 2025-09-30 22:00 UTC in DE_LU and DK_1. Before 2025-09-30 22:00 UTC, the 15-minute values of IT_NORD and NO_2 are hourly prices repeated four times (all four quarter-hours identical in every checked hour). Raw values are kept and averaged to hourly in the clean layer, and the original resolution is recorded in `mtu_minutes`. Load and generation resolution is checked per series at ingestion.

### 5.2 German price
- The German price comes from the API for the whole period: joint zone `DE_AT_LU` until 21:00 UTC on 30 Sep 2018, then `DE_LU` from 22:00 UTC. For `DE_LU` the loader takes only sequence 1 (the SDAC day-ahead price) of the two parallel auctions the API returns. For DK_1, the duplicate sequence 2 that appears from 2026 is dropped after a tolerance check against the main series.
- The OPSD Austrian column (`AT_price_day_ahead`) is **not** used as a German price. All its values are whole numbers, and it differed from the API joint-zone price by about 6.4 EUR/MWh on average over the 46 hours compared. (This replaces the earlier stitching idea.)
- `DE_LU_price_day_ahead` in OPSD is empty at 22:00 UTC on 30 Sep 2018; the API fills it.
- German load, wind, solar and the day-ahead forecasts come from the API area `DE` (Germany only; it equals the sum of the four control areas to the last decimal), not from `DE_AT_LU` / `DE_LU`, which include Austria or Luxembourg. The OPSD national `DE_` columns (which exclude Luxembourg, 0.0 to 0.2% missing) are the validation source. Pilot comparison with OPSD (September 2020 and June 2016, all four zones, hourly; ratios are API mean / OPSD mean): DK_1 and NO_2 match exactly (0 MW difference) in both windows, and IT_NORD matches exactly in June 2016. IT_NORD in September 2020 differs: load -0.9% (mean abs 208 MW, max 416 MW), solar +0.7% (max 612 MW), wind at most 6 MW. Germany (API `DE`) differs in both windows: load +2.05% (Sep 2020) and +2.30% (Jun 2016), mean abs about 1.2 GW; wind -0.3% and +1.9%; solar -0.2% and -0.1% (mean abs 43 and 108 MW, max 312 and 1,108 MW); the cause is not found. Luxembourg (`DE_LU` vs `DE`, Sep 2020) adds about 1.0% to load; Austria (`DE_AT_LU` vs `DE`, one day in 2016) adds about 13% to load. These are documented differences between the two sources (OPSD validates the API); our German series is API-only, so it has no OPSD-to-API step and nothing is corrected. Source gap: ENTSO-E published no IT_NORD solar forecast for the local days 21, 26 and 29 Sep 2020 (72 hours); it stays empty. The whole-range check per year (2015 to Sep 2020) is in `docs/data_dictionary.md` section 6.1: the German load ratio is 1.047 in 2015, 1.014 in 2019 and 1.024 in 2020; DK_1 matches every year.
- The October 2018 split is flagged as a **regime break** in the German series.

## 6. Findings from inspecting the OPSD file

- 50,401 rows by 299 data columns, hourly, 2014-12-31 23:00 UTC to 2020-09-30 23:00 UTC. No duplicate or missing timestamps.
- Only actual load, day-ahead price, wind (total, onshore, offshore) and solar exist per zone, plus forecasts, capacity and profiles for some zones. **No hydro, nuclear, coal or gas generation.**
- So the OPSD renewable metric is the **variable renewable share (wind + solar) of load**. The full generation mix comes from the API (generation by production type) where available.

| Zone | Observation |
|---|---|
| `DK_1` | Cleanest zone. 15 missing price hours. 539 negative-price hours in total. |
| Germany | Negative-price hours (`DE_LU`) rise from 27 in late 2018 to 211 in 2019 and 246 in Jan to Sep 2020. |
| `IT_NORD` | Price never below 0.00. Wind negligible (max 98 MW), so solar is its renewable signal. 136 missing price hours. |
| `NO_2` | No solar column. Wind small (max about 1.1 GW). Hydro, its main source, is not in OPSD. |
| `GB_GBN` | 111 missing price hours. Spikes up to 999 in Sept 2016. Two 24-hour stretches of exactly 0.0 (10 and 14 Jan 2015), likely placeholders. Price currency to be verified (possibly GBP). |

Excluded columns: `HR_solar_generation_actual` (100% missing), `PL_solar_generation_actual` (91.7%), `PT_wind_generation_actual` (94.3%).

## 7. Pipelines

The project has two separate pipelines. The DEE pipeline produces the processed dataset; the EDA pipeline only reads from it. Diagrams: `dee_pipeline.png` and `eda_pipeline.png`.

### 7.1 Data engineering (DEE) pipeline
1. **Sources:** OPSD CSV (batch), ENTSO-E API (micro-batch: hourly load and generation, daily prices), Open-Meteo.
2. **Ingestion:** Python scripts (requests, entsoe-py); zones from a config file; throttled to 6 to 7 requests per second with retries; raw files kept untouched. The 2 Nov 2026 whole-range backfill of load, generation and forecasts took 576 requests and 82 minutes (about 6.16 M rows in `raw.entsoe_quantities`).
3. **Cleaning and validation (Apache Spark, PySpark in local mode):** UTC conversion; values averaged to hourly using `resolution_minutes` per row (original resolution kept in `mtu_minutes`); expected vs actual timestamps; duplicates and daylight-saving hours; outliers; OPSD vs API overlap; marker columns for filled values; **Isolation Forest** anomaly flags (reviewed, never deleted automatically); quality report per series.
   *Status (6 Nov 2026):* part A of this step is built: `clean.zone_hourly` (hourly values, price source/area, weather aligned to the hour, gaps of up to 2 hours filled and marked; full rebuild about 107 s). Part B is built too: nine rule checks in Spark (`clean.quality_flags`, with severity error / warning / info), a per-zone Isolation Forest (`clean.anomaly_scores`) and a quality report per run (`ops.quality_runs`, `ops.quality_report` and `logs/quality_report_<UTC>.md`); a full run takes about 110 s and is not yet part of the hourly run. Nothing is deleted or changed: flags and scores are for a person to review. The forest complements the rules (it finds unusual combinations of values); persistent faults such as stuck runs, zero runs and night solar are caught by the rules. See data dictionary sections 11 and 12.
   *Status (6 Nov 2026), step 5 (processing):* the analytics layer is built: `analytics.zone_hourly` (residual load, variable renewable share, share decile, negative-price flags, local calendar, quality flags), `zone_daily` (local delivery days with 23 to 25 hours, daily volatility), `zone_monthly` and `zone_yearly` (time-weighted mean price, negative hours, value factors where the technology is material, completeness counts). A full rebuild takes about 40 s and is not yet part of the hourly run. KPIs leave out hours with an error-severity flag (2 hours today). GB_GBN prices have an unconfirmed currency (EUR or GBP). See data dictionary sections 7 and 13.
   *Status (6 Nov 2026), orchestration:* the four steps now run as one hourly chain, `python -m pipelines.orchestration.run_pipeline` (ingestion, clean build, quality run, analytics build): one process, one run lock, one Spark session, one `ops.run_stages` row per stage. Failed ingestion chunks do not stop the chain; any other failed stage skips the later ones and the run exits 1. Two real runs took 12 min 35 s and 11 min 23 s, most of it ingestion. See data dictionary section 10.
4. **Storage:** PostgreSQL database `grid_analytics` with raw, clean and analytics tables.
5. **Processing:** Spark SQL aggregations for the KPIs in section 8.3, written to PostgreSQL.
6. **Processed dataset:** one hourly table per zone in UTC with price, load, wind, solar, weather, quality and regime flags, and derived KPIs.

Orchestration: Apache Airflow DAG (fallback: scheduled Python script). No cloud service is used.

**Incremental update run (built 6 Nov 2026).** One entry point, `python -m pipelines.orchestration.run_incremental [--components prices,quantities,weather] [--zone Z] [--dry-run]`, is what the scheduler calls every hour for the 7-day unattended run (the scheduling itself is a separate step). It fetches only new data plus a look-back window, for every zone with `api: true`:
- **Windows** (UTC, half-open, starting at the day of *latest loaded value minus look-back*): prices from latest minus 3 days to the end of tomorrow; actual load and generation from latest minus 7 days to now; day-ahead forecasts from latest minus 7 days to the end of tomorrow; weather from latest minus 10 days to the weather loader's own end (today minus 6 days). The look-back lengths are in `config/zones.yaml` (`global.incremental`). The look-back is the only catch-up: after an outage of up to the look-back length the next run heals itself (tested), and an older gap is left to the manual loaders and shows as *behind* in the freshness report.
- **Safety:** the existing loaders, parsers and guards are reused; each window replaces only rows inside itself (tested for all three loaders, and checked on the live run); a **no-shrink guard** fails a chunk whose answer lacks values already stored in the window (nothing is written) and counts values whose number changed (`revised_values`, information only). A guard failure fails only that chunk; the other zones still run.
- **Run log** in the `ops` schema (`ops.runs`, `ops.run_items`, `ops.freshness`; DDL in `sql/006` run once by an admin and `sql/007` applied by the pipeline), plus a plain-text log per run in `logs/` (git-ignored). Every run row stores the git commit and whether the working tree had uncommitted changes, as evidence that the code stayed frozen.
- **Lock:** `logs/run_incremental.lock`; a second run exits with code 3. A lock older than 2 hours, or whose process is gone, is reported and cleared.
- **Freshness report** at the end of each run: newest timestamp per zone and series against what should exist by now. A series that is behind makes the run status `warning` (exit code 0). Exit codes: 0 fine, 1 a chunk failed, 3 lock held, 4 `ops` schema missing.

**Why Spark:** the course guidelines ask for Spark/Databricks or other distributed processing "where justified". For the four zones studied (about 100,000 hourly rows per series, 2015 to 2026), pandas alone would cope. Spark is justified by the design target: all European bidding zones at 15-minute resolution. It runs in local mode on the laptop at no cost, and the same code can run on a cluster or Databricks. Fallback: the same steps in pandas if Spark setup fails on Windows.

**Why no streaming:** day-ahead prices are published once a day, so scheduled micro-batches are enough. Kafka or Flink are future scope (near-real-time actual load and generation).

### 7.2 EDA pipeline
1. **Processed dataset** (input from DEE).
2. **Data understanding:** quality review, weather vs output plausibility, regime breaks.
3. **Univariate:** distributions by zone and year; negative-price hours, mild vs deep.
4. **Bivariate:** Spearman correlation; price vs residual load; outcomes by renewable-share band.
5. **Multivariate:** regression with month-by-year effects and autocorrelation-robust errors; explainable LightGBM model with SHAP; zone and period comparisons; benchmark check.
6. **Insights and dashboard:** Power BI, three pages (anomaly flags on page 1, SHAP contributions on page 3).

## 8. Analysis approach

### 8.1 Analytical questions
1. What is the variable renewable share (wind + solar) by zone, hour and season?
2. How is price distributed, and how does it change year to year?
3. How does price relate to residual load, and is the relationship linear across renewable-share bands?
4. When do negative-price hours occur (hour, weekday, residual load), and how often are they deeply negative?
5. How does volatility differ by zone, and does it rise with renewable share?
6. Do wind and solar earn less than the average price as their share rises (value factor)?
7. Do these relationships differ before and after 2020, and around the 2018 German zone split?

The earlier question "Do weather variables track wind and solar output?" is now a data-validation check, not an analytical question.

### 8.2 Methods
- **Spearman correlation**, because it is less distorted by price spikes.
- **Renewable-share bands** (for example deciles of wind + solar share within each zone). The literature shows the effect is not linear [6], so outcomes are compared band by band, not only with a single slope.
- **Regression** of price on wind, solar and load with **month-by-year fixed effects**, to absorb slow-moving costs such as gas and carbon prices that our sources lack. Standard errors are **autocorrelation-robust** (Newey-West type), because each hour depends on the previous ones.
- **Volatility:** standard deviation of hourly prices within each day, compared by zone and share band. A GARCH model, as used in [7], is a stretch goal (`arch` package).
- **Negative prices:** two thresholds, any negative and at or below -100 EUR/MWh, following [8]; conditions examined by hour, weekday and residual load. Negative prices stay in every sample (unlike [3]).
- **Explainable ML price model:** LightGBM [15] predicts each hour's price from wind, solar, load, hour, weekday and month, per zone. Target: price minus its monthly average (so slow fuel-cost shifts do not dominate). Train 2015 to 2022, tune on 2023, test on 2024 onwards (no random split: neighbouring hours would leak). Baselines: linear regression and same-hour-last-week (MAE, RMSE). SHAP [16] shows how much wind and solar moved each hour's modelled price, per zone and year. Extends the boosting approach of [3]. SHAP explains the model, not causation.
- **Anomaly detection:** Isolation Forest [17] in the DEE quality layer scores each hour on its combination of price, load, wind, solar and time; flags go to the quality report for review. Checked against known issues (GB 999 spikes, zero stretches, night-time solar).
- **Regime flags:** the October 2018 German zone split and the price resolution per row (`resolution_minutes`) are marked and analysed. The move to 15-minute prices happens on different dates in different zones (see 5.1).

### 8.3 KPIs (computed with Spark SQL in the DEE pipeline)
- Variable renewable share (wind + solar) of load
- Average price and volatility
- **Value factor** of wind and of solar: generation-weighted average price divided by the time-weighted average price, per zone and year. Computed only where the technology is material: wind for DK_1, Germany, NO_2 and GB; solar for Germany, IT_NORD and GB.
- Negative-price hours: any, and at or below -100 EUR/MWh
- Data completeness per series
- SHAP contribution of wind and solar to the modelled price, per zone and year

### 8.4 Validation
- **Benchmark:** Keeley et al. [3] report a combined wind and solar effect of about -9.6 EUR/MWh on German prices for 2010 to 2017. Our German estimate for 2015 to 2017 should be in the same general range. This is a plausibility check, not a replication; the periods, controls and models differ.
- **Consistency:** OPSD vs API overlap hours; weather vs output plausibility.
- **Robustness:** results per zone and per period, with and without extreme hours.
- **ML evaluation:** price model tested on unseen years against linear and naive baselines; anomaly flags checked against known issues.

### 8.5 Stated limitations
- No fuel or CO2 prices in our sources; month-by-year effects absorb slow-moving costs only partly.
- The 2021 to 2022 gas price crisis confounds the before and after 2020 comparison.
- OPSD starts in 2015, so 2010 to 2014 estimates cannot be reproduced.
- Prices are 15-minute in some zones from late 2024 or 2025 (dates in 5.1). Hourly averages smooth out swings within the hour, but only from 2025-09-30 22:00 UTC do the quarter-hours differ within the hour in all four zones.
- Results describe associations, not causal effects; SHAP explains the model's behaviour, not causation.

## 9. Out of scope

- Price forecasting for trading; the ML model is explanatory.
- Distributional analysis of who gains and loses (as in [5]).
- Causal claims.
- Fuel and CO2 price data collection.
- Real-time streaming (Kafka, Flink) and a managed Spark cluster (Databricks): future scope.

**Rejected on purpose:** the OPSD Austrian price column (whole numbers, about 6.4 EUR/MWh off), NASA POWER, any cloud service (no S3, no Databricks), streaming (no Kafka/Flink).

## 10. Literature basis

| Ref | Paper | What we take from it |
|---|---|---|
| [1] | Wiese et al. (2019), Open Power System Data | UTC convention; OPSD as batch source |
| [2] | Hirth et al. (2018), ENTSO-E Transparency Platform review | Users must check data quality themselves |
| [3] | Keeley et al. (2020), MPRA 102314 | Study we extend, including its boosting approach; benchmark; they excluded negative prices |
| [4] | Würzburg et al. (2013), Energy Economics 40(S1) | Effect size depends on method, so we state ours |
| [5] | Cludius et al. (2014), Energy Economics 44 | Size of the merit-order effect in Germany (about 6 EUR/MWh in 2010, 10 in 2012) |
| [6] | Hirth (2013), Energy Economics 38 | Value factor; effect is not linear in share |
| [7] | Ketterer (2014), Energy Economics 44 | Wind raises volatility; GARCH; regime changes matter |
| [8] | Nicolosi (2010), Energy Policy 38(11) | Negative prices and their conditions; -100 EUR/MWh threshold |
| [14] | Zaharia et al. (2016), Communications of the ACM 59(11) | Apache Spark, the processing engine |
| [15] | Ke et al. (2017), NeurIPS 30 | LightGBM, the price model |
| [16] | Lundberg & Lee (2017), NeurIPS 30 | SHAP, the explanation method |
| [17] | Liu, Ting & Zhou (2008), ICDM | Isolation Forest, the anomaly detector |

### Novelty against the reviewed studies

| Dimension | Reviewed studies [3] to [8] | This project |
|---|---|---|
| Time period | Data up to 2017 at the latest | 2015 to 2026, incl. the 2021 to 2022 gas crisis and the 15-minute era |
| Geography | Mostly Germany or Germany-Austria | Four contrasting zones, plus Great Britain |
| Negative prices | Removed in [3]; studied for 2008 to 2009 in [8] | Kept everywhere; mild and deep counted |
| Outcomes | Mostly price level; volatility [7] and value [6] separately | Level, volatility, negative hours, value factors together |
| Machine learning | Boosting for Germany, 2010 to 2017 [3] | LightGBM + SHAP per zone, tested on unseen years; Isolation Forest for data quality |
| Data quality | Not assessed in the price studies | Rule-based and ML checks; report on every run |
| Engineering | Not a focus of the price studies | Automated Spark + PostgreSQL pipeline; zones by configuration |

Full citations are in the Phase 1 deck (section 9).

## 11. Open items to verify

- GB price currency, and whether the 999 spikes and 0.0 stretches are real or artefacts.
- Load and generation units (MW inferred from magnitudes) against the OPSD documentation.
- ENTSO-E data completeness for each zone from Oct 2020 onwards. (The whole range from 2015 was checked on 4 Nov 2026; the gaps are listed in `docs/data_dictionary.md` section 6.1.)
- Current ENTSO-E reuse terms.
- Whether Keeley et al. (2020) has since been published in a journal.

## 12. Environment

- Apache Spark (PySpark, local mode; needs Java), LightGBM, SHAP, scikit-learn
- **Spark versions (set up 6 Nov 2026):** PySpark 4.1.4 with py4j 0.10.9.9, on Java 21 (Temurin 21.0.13) and Python 3.12.1. Spark 4.1 supports Java 17/21 and Python 3.10+; 4.3 (not used) needs Python 3.11+. PostgreSQL JDBC driver 42.7.14 (a pinned, checksummed jar in the git-ignored `jars/` folder, put on the classpath; no network access at run time). `pyarrow` is not installed and pandas 3 is outside PySpark's supported pandas range, so Spark is used only through its DataFrame/SQL API and JDBC; the EDA and the ML read from PostgreSQL with pandas. Spark runs in local mode with `local[4]`, 4 GB driver memory and UTC forced for the session and the JVM. The setup and the Windows problems found are in `CLAUDE.md`.
- **Spark smoke test (`python -m pipelines.processing.spark_smoke`, 6 Nov 2026):** 11 of 11 checks pass. Hourly averages of DE_LU prices for October 2025 (744 hours, weighted by `resolution_minutes` per row) equal the same average in PostgreSQL exactly; the hour of day in Spark equals PostgreSQL's in UTC for every row; a `timestamptz` table created by our own DDL can be filled by Spark (append, or overwrite with `truncate=true`) with every instant identical after reading back. Sizing for the clean layer: all 3.32 M DE rows of `raw.entsoe_quantities` read in about 5 seconds with 8 JDBC partitions.

- PostgreSQL 18.6 (the server version the code connects to; local), database `grid_analytics`, schemas `raw`, `clean`, `analytics`. The pipeline logs in as the dedicated `grid_pipeline` role, not as `postgres`.
- Python virtual environment; packages pinned in `requirements.txt`
- `.env` holds `ENTSOE_API_KEY`, `PIPELINE_DB_USER` and `PIPELINE_DB_PASSWORD`, plus `DB_PASSWORD` (admin, used only by `pipelines/test_db_connection.py`). It is never committed; `data/` is excluded from git
