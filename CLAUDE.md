# Renewable Grid Integration and Price Volatility Analytics

M.Tech AIML capstone (Data Engineering Essentials + EDA), Project ID 7, SIT Pune. Phase 1 proposal submitted 31 Oct 2026.
Final demo and viva: **19 Nov 2026**. Owner of this repo: Shreyas Jadhav.

Goal: build an automated pipeline that turns public European power data into one quality-checked hourly table per
bidding zone, then use it to study how wind and solar relate to price level, volatility, negative prices and value factors.

## How to work with me

- I am learning. Before writing code, give a short plan (use plan mode for anything bigger than one small file).
- Explain new concepts in plain words, in 2-4 sentences, the first time they come up.
- One small step at a time: one module or one function per change. Run it and show me the real output.
- Never say something works unless you ran it in this session. If you could not run it, say so.
- Ask before installing any package or tool. Python packages go into `.venv` only, and add them to `requirements.txt`.
- Do not commit or push unless I ask. When a step is done, suggest a short commit message.
- If a task would change a locked decision below, stop and ask first.

## Environment (Windows laptop, 16 GB RAM)

- Shells: PowerShell 5.1 and Git Bash. Repo: `C:\EDA_DEE_Project\GitHub\renewable-grid-analytics`, branch `main`.
- Python 3.12.1 with the venv in `.venv`
  - PowerShell: `.venv\Scripts\Activate.ps1`
  - Git Bash: `source .venv/Scripts/activate`
- Java 21 (Temurin 21.0.13), `JAVA_HOME` set. **PySpark 4.1.4** (+ `py4j 0.10.9.9`, its only mandatory dependency), both pinned in
  `requirements.txt`. Spark 4.1 runs on Java 17/21 and Python 3.10+ (the 4.3 line needs Python 3.11+, and adds Java 25).
  Not installed on purpose: `pyarrow`, and pandas 3.0.6 is outside PySpark's supported range for its pandas features (it lists
  pandas 2.2 to <3.0), so never use `toPandas()`, pandas UDFs or `createDataFrame(pandas_df)`; EDA and ML read from PostgreSQL
  with pandas. PostgreSQL JDBC driver: `jars/postgresql-42.7.14.jar` (git-ignored; `python -m pipelines.common.spark fetch-jdbc`
  downloads it once and checks Maven's SHA-1 and our pinned SHA-256).
- PostgreSQL 18.6, Windows service `postgresql-x64-18`, database `grid_analytics`, `psql` on PATH.
- Existing scripts: `pipelines/test_db_connection.py`, `pipelines/test_entsoe_api.py` (use the same `.env` variable names).
- Existing notebooks: `notebooks/01_opsd_exploration.ipynb`, `notebooks/02_api_vs_opsd.ipynb`.

## Secrets and safety (hard rules)

- Never open, print, echo or copy `.env`. Load secrets with python-dotenv inside the code only.
- Never put tokens or passwords in code, logs, notebooks, docs or commit messages.
- `.env`, `data/` and `.venv` are git-ignored. Keep it that way; never `git add` them.
- No fabricated results. Never invent numbers. Any figure in docs, README or slides must come from code in this
  repo that actually ran. Illustrative values must be labelled as made up.

## Locked scope

| Zone | Mix | Role |
|---|---|---|
| DK_1 | very wind-heavy | core |
| DE | wind, solar, coal | core; DE-AT-LU until 2018-09-30 21:00 UTC, DE-LU from 22:00 UTC |
| IT_NORD | solar and gas | core |
| NO_2 | hydro (contrast) | core |
| GB_GBN | offshore wind, gas | comparison 2015 to Sep 2020 only |

Sources:
- **OPSD** hourly CSV (`time_series_60min_singleindex`, 50,401 rows x 299 columns): treat as complete up to
  **2020-09-30 22:00 UTC** (its last row is only partly filled). Downloaded copy lives in `data/` (git-ignored).
- **ENTSO-E Transparency REST API** via `entsoe-py`: day-ahead prices from Sep 2020 (German prices for the whole
  period); actual load, actual generation by type (B16 solar, B18 wind offshore, B19 wind onshore) and day-ahead
  forecasts of load, wind and solar for **every `api: true` zone over its whole range from 2015**. German quantities use
  the Germany-only area `Area.DE` (= the four control areas), not DE_AT_LU / DE_LU; prices keep those bidding zones.
  Limit is 400 requests/min: throttle to about 6-7 requests/s with retries and backoff.
- **Open-Meteo** Historical Weather API (JSON, no key), ONE model for the whole period, `models=era5` ("best match" mixes in
  other models over time). Hourly `temperature_2m`, `wind_speed_100m` (m/s), `shortwave_radiation`, `cloud_cover`,
  `precipitation`, `timezone=GMT`, at 3 proxy points per zone (`weather_points` in `config/zones.yaml`: DE Husum/Kassel/Munich,
  DK_1 Esbjerg/Aarhus/Aalborg, IT_NORD Turin/Milan/Bologna, NO_2 Stavanger/Kristiansand/Arendal; none for GB_GBN). ERA5 is
  about 5 days late: default end = today minus 6 days. Loader: `python -m pipelines.ingestion.openmeteo_weather`, one request
  per zone-year, 6 s pause; tables `raw.weather_hourly` and `raw.weather_points` (`sql/005`).
- Rejected on purpose: the OPSD Austrian price column (whole numbers, about 6.4 EUR/MWh off), NASA POWER, any cloud
  service (no S3, no Databricks), streaming (no Kafka/Flink).

Integration rules:
- Prices: where OPSD and the API overlap, the API wins; the overlap is a consistency check (DK_1 Sep 2020: 719/719 matched).
- Load, generation and forecasts: the API is the primary source for the whole range from 2015; OPSD is only a
  validation source (and GB's only source). Raw stays as published; nothing is spliced or scaled. Pilot comparison with OPSD (September 2020 and
  June 2016, all four zones, hourly; ratios are API mean / OPSD mean): DK_1 and NO_2 match exactly (0 MW difference) in both windows, and IT_NORD matches exactly in June 2016. IT_NORD in
  September 2020 differs: load -0.9% (mean abs 208 MW, max 416 MW), solar +0.7% (max 612 MW), wind at most 6 MW.
  Germany (API `DE`) differs in both windows: load +2.05% (Sep 2020) and +2.30% (Jun 2016), mean abs about 1.2 GW;
  wind -0.3% and +1.9%; solar -0.2% and -0.1% (mean abs 43 and 108 MW, max 312 and 1,108 MW); the cause is not found.
  Luxembourg (`DE_LU` vs `DE`, Sep 2020) adds about 1.0% to load; Austria (`DE_AT_LU` vs `DE`, one day in 2016) adds
  about 13% to load. These are documented differences between the two sources (OPSD validates the API); our German
  series is API-only, so it has no OPSD-to-API step and nothing is corrected. Source gap: ENTSO-E published no
  IT_NORD solar forecast for the local days 21, 26 and 29 Sep 2020 (72 hours); it stays empty.
- Whole-range check against OPSD, 2015 to Sep 2020 (`python -m pipelines.quality.quantities_overlap`; tables in
  `docs/data_dictionary.md` 6.1). German API/OPSD mean ratios for 2015, 2016, 2017, 2018, 2019, 2020 (Jan-Sep):
  load 1.047 / 1.035 / 1.030 / 1.021 / 1.014 / 1.024; wind 1.028 / 1.020 / 1.007 / 0.998 / 1.002 / 1.000;
  solar 0.996 / 1.013 / 0.997 / 0.999 / 0.995 / 1.000. DK_1 matches every year; NO_2 wind matches and NO_2 load is
  within 0.3% (0.9970 in 2015, max 5,881 MW in one hour); IT_NORD matches 2015-2019 and differs slightly in 2020
  (load 0.9984, solar 1.0013, wind 0.9980). Gaps stay empty: DE load and actual generation are complete (forecasts miss
  one day each); DK_1, IT_NORD and NO_2 have holes listed in 6.1 (IT_NORD B18 and NO_2 B16 actuals have no rows).
  The 2 Nov backfill took 576 requests and 82 min and gave about 6.16 M rows.
- Weather: raw keeps what the API returned (no shifting, no averaging over points). A missing value has no row (value NOT NULL);
  the saved JSON keeps the null. Open-Meteo `end_date` is inclusive; our ranges stay half-open and are converted only in
  `request_params`. **One-hour alignment rule:** `shortwave_radiation` and `precipitation` cover the hour BEFORE their
  timestamp, ENTSO-E values cover the hour AFTER theirs, so the clean layer joins those two at `T+1h` (temperature, wind
  speed, cloud cover at `T`). Confirmed for DE solar 2019: Pearson 0.8185 / 0.9337 / 0.9774 for radiation at T-1h / T / T+1h.
  A point answered from a different grid cell than before, or more than 0.25 degrees from the request, fails the chunk.
  Backfill 6 Nov 2026: 48 requests, 6,223,680 rows = 4,322 days x 24 x 60 series, no gaps, no unpublished hours; all
  ranges physical; no night radiation above 5 W/m2; DK_1 2019 wind generation vs wind speed: Pearson 0.9252, Spearman 0.9489
  (`python -m pipelines.quality.weather_verification`, results in `docs/data_dictionary.md` section 8.5).
  Attribution (CC BY 4.0) and the Copernicus/ERA5 credit line: `docs/data_dictionary.md` section 9; use them in the report,
  slides and dashboard.
- Consumption-series guard: an actual-generation answer with a non-zero `outBiddingZone` series fails the chunk. One
  deliberate exception, in `config/zones.yaml` (`consumption_exceptions`): IT_NORD, `generation_actual`, B19, only within
  [2017-07-01, 2019-01-01) UTC. There the out series (29 hours, 262 MWh, only in hours where the in series is empty) is
  dropped and logged, the in series alone matches OPSD, and the 29 hours stay empty. Do not remove it or widen it.
- Resolution varies by zone and day; it is not one date. Day-ahead prices are 15-minute from
  2024-12-31 23:00 UTC in IT_NORD, from 2025-02-20 23:00 UTC in NO_2 (with some days published hourly again), and from
  2025-09-30 22:00 UTC in DE_LU and DK_1. Code must use `resolution_minutes` per row, never a date. Before
  2025-09-30 22:00 UTC the 15-minute values of IT_NORD and NO_2 are hourly prices repeated four times (all four
  quarter-hours identical in every checked hour). Keep raw, average to hourly in the clean layer, record the original
  resolution in `mtu_minutes`. Load and generation resolution is checked per series at ingestion.

## Architecture

```
OPSD CSV (batch, once) ----\
ENTSO-E API (micro-batch) ---> raw layer -> Spark cleaning + checks -> clean layer -> Spark SQL -> analytics layer
Open-Meteo (micro-batch) ---/      (PostgreSQL grid_analytics: schemas raw, clean, analytics)        -> EDA, ML, Power BI
```

- Ingestion: Python (`requests`, `entsoe-py`). Zones come from a config file (`config/zones.yaml`), never hard-coded.
  Schedule: prices daily (auction once a day), actual load/generation hourly, forecasts with the prices.
  Save raw responses exactly as received.
- Processing: PySpark in **local mode** with Spark SQL, writing to PostgreSQL over JDBC.
  - Set `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` to `sys.executable` in the session builder (Windows).
  - Keep `spark.driver.memory` modest (about 4g).
  - If Spark fails on Windows with a winutils / HADOOP_HOME error, stop and tell me before installing anything.
  - Always start Spark with `pipelines.common.spark.get_spark()` and take JDBC settings from `jdbc_options("read" | "write")`
    (fetchsize 10000; batchsize 10000 and `reWriteBatchedInserts=true`; the password never appears in any repr or log).
    Clean-layer pattern, proved by `python -m pipelines.processing.spark_smoke`: our own SQL DDL with `timestamptz` columns,
    Spark only writes rows (append after a scoped delete, or `mode("overwrite")` with `truncate=true`, which keeps the schema);
    never let Spark create the table (it would make `timestamp` without time zone).
  - Spark tests start a JVM, so they are marked `spark` and skipped by default (`pytest.ini`): run them with
    `python -m pytest -m spark`.
  - **Windows problems met on 6 Nov 2026 and their fixes** (nothing had to be installed; no winutils):
    1. `JAVA_GATEWAY_EXITED` / "No FileSystem for scheme C" when the JDBC jar is given as `spark.jars=C:/...`: Hadoop reads the
       drive letter as a URI scheme. Even as a `file:///` URI it then fails with "HADOOP_HOME and hadoop.home.dir are unset",
       because Spark copies the jar into the executor directory and `chmod`s it through `winutils.exe`. Fix: put the jar on the
       classpath with `spark.driver.extraClassPath` and `spark.executor.extraClassPath` (local mode: the driver is the executor).
       Do not use `spark.jars` (proved to fail); `spark.jars.packages`, `addFile` and `--py-files` were not tried, but they go
       through the same fetch step, so ask first.
    2. `WARN Shell: Did not find winutils.exe ... HADOOP_HOME and hadoop.home.dir are unset` and `WARN NativeCodeLoader: Unable to
       load native-hadoop library`: harmless warnings at every start, left visible on purpose. They are only fatal on the file-copy
       paths of problem 1. Writing Spark files to local disk (for example parquet) was NOT tested; if it fails with a winutils
       error, stop and ask before installing winutils.
    3. `WARN SparkConf: spark.local.dir will be overridden by the value set by the cluster manager`: a harmless note; the setting is
       honoured (`data/spark_tmp/`, git-ignored). A "suspicious URI" warning for `C:/...` is avoided by passing the native path.
    4. Each session leaves empty `spark-*` directories behind (0 to 4 KB) in `data/spark_tmp/` and `%TEMP%`; Windows does not remove
       them at exit. Harmless; delete old ones now and then.
    5. `SUCCESS: The process with PID ... has been terminated.` lines at exit are `taskkill` output from PySpark's shutdown.
    6. Console progress bars (`[Stage 45:>`) fill log files: `spark.ui.showConsoleProgress=false`.
    7. `collect()` returns timestamps as naive datetimes in the PYTHON process's local zone (IST here), not UTC. We avoid it by
       design: compare instants as epoch seconds (`CAST(ts AS BIGINT)`) or keep the work in Spark/SQL. Never compare collected datetimes.
    8. `get_spark()` settings only apply when it starts the JVM; an existing session is returned unchanged (call `spark.stop()` first).
  - Smoke test result, 6 Nov 2026 (all 11 checks pass, 19 s end to end, Spark start-up 4.7 s): DE_LU October 2025 is 2,976
    quarter-hour rows (all `resolution_minutes` = 15); the 744 hourly averages equal the SQL answer exactly (max difference 0.0);
    `hour()` equals `EXTRACT(hour)` on all 2,976 rows; the timestamptz append/read-back/truncate-overwrite round trip is lossless;
    all 3,323,327 DE rows of `raw.entsoe_quantities` are read with 8 partitions in about 4.7 s (about 710,000 rows/s; count-only 1.2 s).
- Incremental updates: `python -m pipelines.orchestration.run_incremental [--components prices,quantities,weather] [--zone Z] [--dry-run]`
  (every zone with `api: true`). Window per source, UTC half-open, start = day of (latest loaded - look-back): prices -3 days to
  the end of tomorrow; actuals -7 days to now; day-ahead forecasts -7 days to the end of tomorrow; weather -10 days to its own
  `lag_days` end. Look-backs are in `global.incremental` of `config/zones.yaml`. The look-back is the ONLY catch-up (tested:
  latest 10 days old -> window starts at latest minus look-back); older gaps go to the manual loaders and show as 'behind'.
  Never change a loader so that it deletes more than the chunk it fetched: each window replaces only rows inside itself
  (`tests/test_incremental_window_scope.py`). The `before_replace` hook (`pipelines/common/guards.py`) is the no-shrink guard:
  an answer that lacks a stored value in the window fails that chunk and writes nothing; it also counts `revised_values`
  (same key, new value; information only). Run log in schema `ops` (`ops.runs` with `git_commit`/`git_dirty`, `ops.run_items`,
  `ops.freshness`; `sql/006_ops_schema_admin.sql` was run once by the admin: `psql -U postgres -d grid_analytics -f
  sql/006_ops_schema_admin.sql`; `sql/007` is applied by the pipeline); text log per run in `logs/` (git-ignored). Lock file
  `logs/run_incremental.lock` (stale after 2 h or dead pid, reported and cleared). Exit codes: 0 fine (series 'behind' =
  status 'warning', still 0), 1 the run crashed (status 'failed'), 3 lock held, 4 ops schema missing, **6 partial** (since 7 Nov 2026: some downloads
  failed after their retries, status 'partial', message `partial: 12 of 40 chunks failed (5 of 12 groups)`; before that this was exit 1 / 'failed', runs 13 and 14).
  **Weather is due-based** (7 Nov 2026): a zone is fetched only if its last successful weather fetch in `ops.run_items` is at least
  `global.incremental.weather_min_interval_hours` (20) old, or never; otherwise its item is `skipped` ("not due"), never a failure, and a failed zone is retried next
  hour. `--force-weather` overrides. Prices and quantities stay hourly. Per-series 'behind' limits: `global.incremental.freshness.overrides` (empty: the 14 usable runs of
  6 Nov gave no series that needs one; `python -m pipelines.orchestration.freshness_history [--since/--until | --run-min/--run-max]` recomputes the numbers; section
  10.2 of `docs/data_dictionary.md`). DK_1 actual generation B16/B18/B19 stops at 2026-11-04 07:45 UTC at the source: 'behind' in every run and status 'warning'
  are expected until it recovers (data dictionary section 6). Trial 6 Nov 2026 (`dirty` tree): run 1
  added 1,920 price rows and 9,057 quantity rows (prices +480 per zone = 5 days), 0 weather, 669 revised values, 0 failed;
  run 2 (4 min later) added 0 price/weather rows and 13 quantity rows the source had just published, 17 revised values.
  Freshness: 34 ok, 3 absent (known), 3 behind: DK_1 actual generation B16/B18/B19 stops at 2026-11-04 07:45 UTC in the
  ENTSO-E answer itself (source lag, about 41 h at the time).
- Clean layer, part A: `python -m pipelines.processing.clean_zone_hourly [--allow-shrink]` builds `clean.zone_hourly` (one row per zone and
  hour, `timestamptz`, 16 `*_filled` flags; columns and rules in `docs/data_dictionary.md` section 11; DDL `sql/008`; per-zone `clean`
  block with `solar_types`/`wind_types` and `global.clean.max_fill_hours` in `config/zones.yaml`; NO_2 B18 ignored on purpose). Spark reads raw over
  JDBC, writes `clean.zone_hourly_staging` (TRUNCATE, append), then ONE transaction does DELETE + INSERT...SELECT into the final table, then
  `VACUUM (ANALYZE)` outside it. Full rebuild every time (stage 2 of the hourly chain `run_pipeline`, see below). Locking: it takes the SAME lock file as
  `run_incremental` (waits up to 15 min, then exit 3 with a clear message; the hourly Task Scheduler run is at :26) plus PG advisory lock
  80000008 for staging. Shrink guard: the swap is refused (exit 5) if any zone would have fewer rows than now, or staging is empty; `--allow-shrink`
  overrides the first only. Hourly rules are in `pipelines/processing/hourly_rules.py`; Spark rule tests: `python -m pytest -m spark` (about 4.5 min).
  Check afterwards (read-only): `python -m pipelines.quality.clean_zone_hourly_verification` (known answers, leading/interior/trailing NULLs, filled counts).
  Runtime 6 Nov 2026, full rebuild: 106.7 s (lock wait 0, Spark start and plan 7.1 s, build + staging write 91.6 s, swap 6.3 s, VACUUM ANALYZE 0.9 s);
  465,955 rows.
  **pgjdbc write deadlock (found 6 Nov 2026):** with the shared write defaults (`batchsize=10000`, `reWriteBatchedInserts=true`) the staging write
  of this wide table (38 columns) hung twice: the client blocked in `executeBatch`/`sendParse` on the socket while the PostgreSQL backends
  waited in `ClientWrite` (each side waiting for the other to read; about 207,790 of 465,955 rows were committed, then nothing moved). Synthetic data
  of the same shape did NOT reproduce it, so the exact trigger is unproven. A diagnostic on the real frame hung again with the default settings. Fix in
  `clean_zone_hourly.py` (`STAGING_WRITE_OVERRIDES`): `batchsize=1000`, `reWriteBatchedInserts=false` for this write only; two full builds
  then ran cleanly. `jdbc_options("write")` keeps the old defaults for narrow tables (the smoke test used them fine); re-test before using them on a wide one.
- Quality layer, part B: `python -m pipelines.quality.run_quality` (stage 3 of the hourly chain) reads `clean.zone_hourly` and NEVER changes it (row
  count, newest `built_at` and an exact integer checksum are compared before and after). It writes `clean.quality_flags` (long format, one row per zone,
  hour, column, rule; `severity` error = impossible: `negative_generation`, `load_not_positive`, `price_outside_limits`; warning = suspicious:
  `price_placeholder`, `price_zero_run`, `solar_at_night`, `stuck_value`; info = often real: `spike_mad`, `forecast_gap`), `clean.anomaly_scores`
  (Isolation Forest, one model per zone: price as robust z, load, total wind, solar, cyclic hour and weekday; scikit-learn 1.9.1, seed 42; top 0.5 percent
  `is_anomaly`) and a report per run (`ops.quality_runs`, `ops.quality_report`, `logs/quality_report_<UTC>.md`). DDL `sql/009` (applied by the run);
  rules `pipelines/processing/quality_rules.py` (Spark), model `pipelines/quality/anomaly_scores.py`, writes `pipelines/quality/quality_store.py`
  (staging, then ONE transaction; scores via COPY). All thresholds are in `config/zones.yaml` `global.quality` plus per-zone `quality` blocks (validated in
  `config.py`); price limits -500/+4000 EUR/MWh inclusive cite ACER Decisions 02/2026 and 01/2023. Wind/solar forecast-gap percentages are chosen per zone to
  flag about 1 percent of hours, so those counts are NOT comparable across zones. IT_NORD wind is exempt from the stuck and forecast-gap rules.
  Same lock file as the incremental update and the clean build (exit 3 if not obtained), advisory lock 80000009; exit 5 if the scores would be empty.
  Result 6 Nov 2026: 10,803 flags (2 error, 126 warning, 10,675 info), 465,116 hours scored, 2,328 marked; 109 s (rules and flag staging 56.9 s the longest
  stage). The forest ranks none of the 128 known cases (rule errors/warnings) among its marked anomalies: it complements the rules (unusual combinations
  vs persistent faults); the validation rests on few cases. The temporal-feature variants were tried and NOT adopted (they shifted the top anomalies to
  dawn and dusk); numbers in `docs/data_dictionary.md` section 12. Tests: `tests/test_quality_*.py`, `tests/test_anomaly_scores.py`, `tests/test_run_quality.py`
  (rule tests are Spark-marked, about 5 min).
- Analytics layer, part C: `python -m pipelines.processing.build_analytics` (stage 4 of the hourly chain) reads `clean.zone_hourly`, `clean.quality_flags` and
  `clean.anomaly_scores` (read only) and builds `analytics.zone_hourly` (465,979 rows), `zone_daily` (19,416), `zone_monthly` (641) and `zone_yearly` (54); DDL `sql/010`, rules
  `pipelines/processing/analytics_rules.py` (Spark, one function per metric), read-only checks `python -m pipelines.quality.analytics_verification`. Same pattern as part A: shared
  lock file, advisory lock 80000010, four `*_staging` tables written with `batchsize=1000` and no rewriting, then ONE transaction replaces all four finals (refused, exit 5, if a
  staging table is empty or its hours do not add up to the clean rows), `VACUUM (ANALYZE)`, full rebuild. Each zone has a `timezone` and an `analytics.value_factors` list in
  `config/zones.yaml`, plus `global.analytics` thresholds (deep negative -100, unstable value factor below 10 EUR/MWh mean price, daily volatility needs 18 price hours); all validated in
  `config.py`. Days, months and years are LOCAL (a day has 23, 24 or 25 hours); storage is UTC. KPI hours = hours without an error-severity flag (hour level; 2 hours today, both
  DK_1); filled values count. Residual load and `vre_share` treat NO_2 solar as 0 (no solar series); in other zones a missing solar hour gives NULL. `share_band` is a per-zone decile
  by `cume_dist` (ties share a band) and moves when data are added. `is_negative`, `is_deep_negative` and `is_anomaly` are NULL when the price (or the score) is missing, never false.
  Value factors only for the material technologies, with `_unstable` flagged, never hidden. GB_GBN prices come from OPSD with the currency (EUR or GBP) still unconfirmed; ratios are
  not affected. Verified 6 Nov 2026: DE negative hours 211 (2019), 246 (Jan to 30 Sep 22:00 UTC 2020), 27 (DE_LU start to end of 2018), 576 (2025, equal to `sql/queries/03`; all by UTC
  year), DK_1 539 until 2020-09-30 22:00 UTC; DE negative hours by UTC / local year differ by one hour in 2018, 2022 and 2023, so state the year definition. Full rebuild 37.5 s and
  39.4 s with identical table checksums. Tests: `tests/test_analytics_*.py` (the rule tests are Spark-marked and slow, about 8 min, because every test plans several joins).
- Hourly chain: `python -m pipelines.orchestration.run_pipeline [--dry-run] [--skip-ingestion] [--components ...] [--zone Z] [--lock-wait-minutes 10]` runs
  ingestion (the `run_incremental` logic as functions: `run_ingestion`), the clean build, the quality run and the analytics build in ONE process under ONE run lock
  and ONE shared Spark session (stopped in a finally). The lock is taken once (waits up to 10 min; if still held it writes an `ops.runs` row with status
  `skipped_lock_held`, exit code 3 and no stages, so every scheduled hour leaves a trace). The three builds take `held_lock=` and `spark=` parameters: given a held
  lock they do not acquire or release it (the lock file holds a pid, so the same process cannot take it twice), given a session they never stop it; run on their
  own they behave exactly as before (own lock, own session). At the start, under the lock, housekeeping deletes `spark-*` and `blockmgr-*` directories older than
  one day, directly under `data/spark_tmp` only (real directories, never links; a failure is a warning). Stage policy: failed ingestion chunks (stage exit 1) still
  let clean, quality and analytics run; a stage that raises or returns non-zero (1, 3 or 5) makes every later stage `skipped`, and the run exits 1. Every swap is one
  transaction, so a failed stage leaves the previous good table, with ONE exception that the log says out loud: the quality stage replaces `clean.quality_flags`
  and `clean.anomaly_scores` in two transactions, so a failure in between leaves new flags next to the previous scores (analytics is skipped; the next good run
  repairs it). Run log: `ops.runs` (new column `entry_point`: `run_incremental` or `run_pipeline`; `git_commit`, `git_dirty` as before) and the new table
  `ops.run_stages` (`sql/011`): one row per stage per run, also for skipped stages (`seq`, `stage`, `status` running / ok / partial / failed / skipped / abandoned, the stage's own
  `exit_code`, `started_at`, `finished_at`, `runtime_seconds`, `message`); ingestion detail stays in `ops.run_items` and `ops.freshness`. It is a new table because
  `run_items` is keyed by component and zone and has chunk counters. Exit codes of `run_pipeline`: 0 all stages ok (series 'behind' = status `warning`, still 0);
  1 a stage failed, was refused (its own 3 or 5 stays in its stage row) or the run crashed (status `failed`); 2 usage error; 3 the lock was held for the whole wait;
  4 the `ops` schema is missing; **6 partial** (every stage finished, but some downloads failed after their retries: the ingestion stage row is `partial` with its own
  exit code 1, the run status `partial`; precedence failed > partial > warning > ok; `sql/012` allows the stage status, it is a no-op once applied). Standalone commands
  keep their codes (`run_incremental` 0/1/3/4/6; clean, quality, analytics 0/1/3/5). **Readers must never make a run hang:** every startup DDL file is guarded by a catalog
  check (no ACCESS EXCLUSIVE lock in steady state; `ALTER TABLE ... IF NOT EXISTS` still takes one) and `db.apply_sql_file` sets `lock_timeout` 30 s, so a blocked file fails
  with a message naming it (`tests/test_ddl_no_lock.py`; data dictionary 10.3). Readers must not query the seven `*_staging` tables (TRUNCATE). `--dry-run` reads the database and
  the lock file and prints the plan (lock state, Spark directories it would delete, the ingestion windows, the stages); it writes, locks and deletes nothing. Real runs
  6 Nov 2026 (tree not yet committed, `git_dirty` true): run 10 took 12 min 35 s (ingestion 427.7 s, clean 149.5 s, quality 139.5 s, analytics 38.2 s), run 11 took
  11 min 23 s (453.9 / 98.6 / 101.2 / 29.0 s), both status `warning`, exit 0 (the 3 DK_1 actual-generation series behind at the source, 3 absent, 34 ok). Ingestion is
  56 and 66 percent of the two runs; the whole chain is longer than the 6 to 9 minutes estimated before the first run. After the plumbing change the standalone
  `python -m pipelines.processing.build_analytics` still worked (own lock, own Spark session, 46.9 s). Tests: `tests/test_run_pipeline.py` (fake stages, real run log on
  TEMP tables), `tests/test_stage_lock_reuse.py`, `tests/test_housekeeping.py`. `tests/test_run_incremental.py::test_dry_run_prints_the_windows_and_touches_nothing` now points `LOCK_PATH` at
  `tmp_path` (7 Nov 2026), so the suite no longer depends on whether a scheduled run holds the real lock.
  The Task Scheduler task `\GridAnalytics\Incremental-Hourly` runs `run_pipeline` hourly at :26; do not start Spark, tests or the pipeline between :24 and :40 while it is enabled.
- Database: create a dedicated login role for the pipeline (password in `.env`); do not use `postgres` in pipeline code.
- Orchestration: Apache Airflow is the target, but it does not run natively on Windows (needs WSL2 or Docker).
  Fallback: a scheduled Python script via Windows Task Scheduler. Do not install Airflow without asking.
  The pipeline must run 7 days unattended, starting by 10 Nov.

## Data rules

- All timestamps are timezone-aware **UTC** (`utc_timestamp` = start of the hour). Convert API local time at ingestion.
- Data quality: expected-vs-actual timestamps, duplicates, daylight-saving errors, outliers (price spikes, runs of
  zeros, solar at night), OPSD vs API overlap, weather vs output sanity check.
- Fill only gaps of up to 2 hours, by interpolation, and mark them (`is_filled`).
- Never delete suspect data. Flag it (rule flags, plus Isolation Forest `anomaly_score` / `is_anomaly`) for a person
  to review. Every run writes a quality report per series.
- Regime flags: German zone split (2018-09-30 22:00 UTC); price resolution per row (`resolution_minutes`; the quarter-hours
  differ within the hour in all four zones only from 2025-09-30 22:00 UTC, see Integration rules).
- Known issues: OPSD has no hydro/nuclear/fossil generation (so the share is wind + solar only); IT_NORD prices never
  go negative and its wind is negligible; NO_2 has no solar series; GB prices have spikes up to 999 and two 24-hour
  runs of zeros, currency unconfirmed.
- Field names and units: `docs/data_dictionary.md` is the source of truth. Derived fields include `residual_load`,
  `vre_share`, `value_factor_wind`, `value_factor_solar`, `is_negative`, `is_deep_negative` (<= -100 EUR/MWh).

## Analysis rules (EDA and ML)

Seven questions:
1. Wind + solar share by zone, hour and season
2. Price distributions by zone and year
3. Price vs residual load across 10 renewable-share bands
4. When negative and deep-negative prices happen
5. Volatility by zone, and whether it rises with share
6. Value factors of wind and solar as share rises
7. Changes after 2020 and at the 2018 German split

Methods:
- Spearman correlation; 10 share bands; regression of price on wind, solar and load with month-by-year fixed effects
  and Newey-West errors; daily volatility = standard deviation of hourly prices within the day.
- Negative prices always stay in the sample.
- Sanity check: the German estimate for 2015-2017 should be near Keeley et al. (about 9.6 EUR/MWh for 2010-2017).
- Language: we report associations, not causes. SHAP explains the model, not the market.

Price model:
- LightGBM per zone. Target = price minus its monthly mean. Features: wind, solar, load, hour, weekday, month.
- Time split only: train 2015-2022, tune 2023, test 2024 onwards. Never a random split.
- Must beat a linear regression and a same-hour-last-week baseline. SHAP for explanations.

Extras, in this cut order if time runs short:
1. Negative-price classifier (stretch): uses only day-ahead forecasts and calendar features, same time split,
   judged by precision, recall and PR-AUC, and must beat a forecast-share threshold rule.
2. GARCH volatility model.
3. Forecast robustness check: rerun the regressions and the price model with day-ahead forecasts instead of actuals.

Power BI: 3 pages (data quality; zone comparison; prices, renewables, value factors and SHAP), reading the
PostgreSQL analytics tables.

## Plan (2026)

| Dates | Work |
|---|---|
| 30 Oct - 3 Nov | Ingestion: prices, actuals, forecasts, weather |
| 2 - 7 Nov | Quality checks, Isolation Forest, processed dataset |
| 6 - 10 Nov | Orchestration set-up |
| 6 - 14 Nov | EDA and ML price model on historical data |
| 10 - 17 Nov | 7-day unattended run (must start by 10 Nov) |
| 12 - 16 Nov | Power BI dashboard |
| 14 - 17 Nov | Stretch: negative-price classifier |
| 15 - 18 Nov | Integration, reproducibility test, report |
| 19 Nov | Final evaluation |

## Code conventions

- Target layout: `config/`, `pipelines/ingestion/`, `pipelines/quality/`, `pipelines/processing/`,
  `pipelines/orchestration/`, `sql/` (DDL), `notebooks/` (numbered), `tests/` (pytest), `docs/`, `data/` (ignored).
- Python 3.12, type hints, short functions, docstrings that say why. Use `logging` in pipeline code, not `print`.
- Settings and zone lists live in config files, not in code.
- Add a pytest test for each parser and each quality rule.
