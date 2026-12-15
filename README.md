# Renewable Grid Integration and Price Volatility Analytics

[![tests](https://github.com/shreyas-jadhav-gh/renewable-grid-analytics/actions/workflows/tests.yml/badge.svg)](https://github.com/shreyas-jadhav-gh/renewable-grid-analytics/actions/workflows/tests.yml)
![Python 3.12](https://img.shields.io/badge/python-3.12-blue)
![PySpark 4.1](https://img.shields.io/badge/PySpark-4.1-orange)
![PostgreSQL 18](https://img.shields.io/badge/PostgreSQL-18-336791)
![Power BI](https://img.shields.io/badge/Power%20BI-dashboard-F2C811)
![License: MIT](https://img.shields.io/badge/license-MIT-green)

An hourly data pipeline, and an analysis on top of it, of how wind and solar move European electricity prices.
It pulls day-ahead prices, load, wind and solar output, forecasts and weather for five bidding zones (West Denmark,
Germany, North Italy, South Norway and Great Britain) from ENTSO-E, Open Power System Data and Open-Meteo, builds one
quality-checked row per zone and hour in PostgreSQL with PySpark, and refreshes itself every hour. Notebooks 00 to 12
answer seven questions about prices, and a three-page Power BI report shows the results.

Built by **Shreyas Jadhav** for the M.Tech (AI & ML) capstone in Data Engineering Essentials and Exploratory Data
Analysis at Symbiosis Institute of Technology, Pune (Project ID 7, guides Dr. Pooja Kamat and Dr. Anjali Dalvi,
Nov 2026). The course registered it as a five-member team project; I designed and built the pipeline, the tests, the
analysis and the dashboard. The final report and slides are in [`docs/final/`](docs/final/).

## At a glance

- **466,699 checked zone-hours** (2015 to Nov 2026) built from about 12.9 million raw rows, with no duplicate keys and
  under 1% missing values per core series.
- **A week of unattended hourly runs:** 166 of 168 slots ran, none failed, and all 130 downloads that failed (network
  drops, a phone hotspot running flat) were fetched again by later runs. Median run: 7.0 minutes.
- **612 test functions** in 44 files: loaders, window planning, the no-shrink guard, the run lock, freshness checks,
  cleaning and quality rules, and the staging swap.
- **Findings:** in Germany a price is negative in 25.0% of the hours with the lowest residual load, against 2.6% of all
  hours; the solar value factor falls by 0.45 for every 10 extra points of solar share (German solar went from 0.97 to
  0.52 of the average price between 2015 and 2025); and per GW, wind and solar cut prices 2.9 to 6.0 times as much after
  2021 as before 2020.

![Architecture](docs/images/architecture.png)

## Engineering choices worth a look

| What | Why | Where |
|---|---|---|
| Raw answers stored exactly as published, in long format | a new cleaning rule never needs a new download, and a 15-minute series needs no schema change | `pipelines/ingestion/`, `sql/002` to `sql/005` |
| No-shrink guard inside the load transaction | a truncated API answer can't delete rows that are already stored; the chunk fails and the next run retries it | `pipelines/common/guards.py` |
| Duration-weighted hourly means and a refusal of parallel series | 15- and 60-minute data share one grid, and two series for one slot stop the build instead of being averaged | `pipelines/processing/hourly_rules.py` |
| Staging tables swapped in one transaction | readers never see a half-built table; a failed or shrinking build keeps the old version | `pipelines/processing/` |
| Run lock, ops tables and a freshness check | every run, stage, download and stale series is recorded and can be queried | `pipelines/orchestration/`, `sql/006` to `sql/012` |
| Rules plus an Isolation Forest, flags only | faults are marked for review, never deleted | `pipelines/quality/` |
| Read-only login for every notebook and the dashboard | analysis cannot change the data it reads | `sql/013_grid_reader.sql`, `analysis/src/db.py` |
| Comparisons within each zone-year | the 2022 gas crisis would otherwise swamp every pooled correlation (Simpson's paradox) | `analysis/notebooks/03` to `05` |

## Dashboard

| Pipeline health | Drivers and model |
|---|---|
| ![Pipeline health page](docs/images/dashboard_pipeline_health.png) | ![Drivers and model page](docs/images/dashboard_drivers_model.png) |

## Selected results

| When German prices go negative | Solar earns less as its share grows |
|---|---|
| ![Negative-price heatmap](analysis/figures/04_negative_prices_heatmap_hour_weekday.png) | ![Value factor against share](analysis/figures/06_value_factor_vf_vs_share.png) |

## 1. The problem

Wind and solar output follows the weather, not demand. This project asks how that variable output relates to
electricity price level, price volatility, negative-price hours and the market value of wind and solar in Europe.
Prices are set per bidding zone, so the unit of analysis is the zone. Zones are listed in `config/zones.yaml`;
`docs/scope.md` has the full framing.

| Zone | Mix | Role |
|---|---|---|
| DK_1 | very wind-heavy | core |
| DE (DE-AT-LU until 2018-09-30 21:00 UTC, DE-LU after) | wind, solar, coal | core |
| IT_NORD | solar and gas | core |
| NO_2 | hydro (contrast) | core |
| GB_GBN | offshore wind, gas | comparison, 2015 to Sep 2020 only |

Two deliverables: (a) an automated pipeline that turns public data into one quality-checked hourly table per zone,
and (b) an analysis of seven questions on top of that table. We report associations, not causes.

## 2. Architecture

```
OPSD CSV (batch, once) ----\
ENTSO-E API (micro-batch) ---> raw -> Spark cleaning -> clean -> quality checks -> analytics -> EDA, ML, Power BI
Open-Meteo (micro-batch) ---/            (PostgreSQL grid_analytics: schemas raw, clean, analytics, ops)
```

| Layer | What it does | Code |
|---|---|---|
| Ingestion | OPSD CSV once; ENTSO-E day-ahead prices, actual load and generation, day-ahead forecasts; Open-Meteo ERA5 weather at 3 proxy points per zone. Retries, throttling, raw kept as published. | `pipelines/ingestion/` |
| Raw | Tables as received (`raw.*`). | `sql/002` to `sql/005` |
| Clean (part A) | PySpark in local mode: one row per zone and hour, UTC `timestamptz`, 15-minute prices averaged to hourly, gaps of up to 2 hours interpolated and flagged (`*_filled`). | `pipelines/processing/clean_zone_hourly.py`, `sql/008` |
| Quality (part B) | Rule flags (impossible, suspicious, informational) and an Isolation Forest score per zone. Suspect data is flagged, never deleted. A report per run. | `pipelines/quality/run_quality.py`, `sql/009` |
| Analytics (part C) | PySpark DataFrame API: hourly, daily, monthly and yearly tables with residual load, VRE share, negative-price flags, volatility and value factors. Days, months and years are local. | `pipelines/processing/build_analytics.py`, `sql/010` |
| Orchestration | `run_pipeline` runs ingestion, clean, quality and analytics in one process, under one lock, with one Spark session, and logs every run and stage in the `ops` schema. Windows Task Scheduler runs it hourly at :26 (task `\GridAnalytics\Incremental-Hourly`). | `pipelines/orchestration/`, `sql/006`, `sql/007`, `sql/011`, `sql/012` |

Apache Airflow was the stated target but does not run natively on Windows, so the scheduler is a Windows Task
Scheduler task. Its exported definition and how to import and enable it are in `docs/scheduler/` (the task has been
disabled since 14 Nov 2026). Design rules, locked decisions and the Windows/Spark problems met are in `CLAUDE.md`; field
definitions are in `docs/data_dictionary.md`.

## 3. The 7-day unattended run

The pipeline was frozen at tag `freeze-2026-11-07` (commit `060744a`) and ran hourly from 7 Nov 2026 12:26 IST to 14 Nov
2026 11:26 IST. Source: `analysis/notebooks/12_seven_day_run.ipynb` (reads the `ops` tables; run 187 was the last).

- **Coverage:** 168 hourly slots; 166 runs started (98.8%); 165 of them finished (98.2%); 2 slots missed.
- **Status of the 166 runs:** 152 `warning`, 13 `partial`, 1 `abandoned`, **0 `failed`**, 0 plain `ok`. `warning` means
  every download worked but at least one series was behind its freshness limit. Every run had at least 3 such series, the
  DK_1 actual-generation series that stopped at the ENTSO-E source on 4 Nov (`CLAUDE.md`); without them, 100 of 165 runs
  with freshness rows had none behind.
- **The 13 partial runs (130 failed chunks in all):**
  - 6 runs (65, 66, 67, 168, 173, 183) had network errors: 122 `ConnectionError` and 1 `ConnectTimeout` chunks. In 4 of them
    (65, 66, 67, 183) every download failed (28 of 28 chunks) and all stages still finished.
  - 7 runs (42, 104, 105, 139, 176, 181, 184) lost one chunk each to the consumption-series guard on IT_NORD quantities
    (a deliberate check that fails a chunk rather than store a suspicious answer).
  - All 43 failed groups were followed by a clean run of the same group (median 1 run later, at most 3), and every failed
    series ended `ok`, known-absent or in the DK_1 source stall.
- **The 2 missed slots and the abandoned run** (causes from my own checks of the Windows event log, not from
  the database): the laptop restarted during run 75 (9 Nov); it slept 16:15 to 17:22 IST on 10 Nov; it was on battery on
  12 Nov 15:39 to 16:33 IST (cause not logged).
- **Timing (165 finished runs):** whole run median 7.0 minutes, 90th percentile 11.7, maximum 21.6.
- All 166 runs used commit `060744a` with a clean working tree.

## 4. Main analysis findings

All numbers are from the saved outputs of the notebooks named, computed on one frozen database snapshot
(`analytics.built_at` max 2026-11-14 08:02 UTC). They are associations, not causal effects. Prices are day-ahead,
EUR/MWh (GB_GBN's currency is unconfirmed, so it is not compared). Complete years 2015 to 2025 unless stated.

1. **Share of wind and solar (notebook 01).** Energy-weighted share of load, 2015 to 2025: DK_1 0.566 to 0.793,
   DE 0.227 to 0.444, IT_NORD 0.044 to 0.083, NO_2 0.022 to 0.104. Hydro is not in the data, so NO_2 is understated.
2. **Price distributions (notebook 02).** In all four core zones the highest yearly mean price is 2022: DK_1 219.0
   (6.75 times its 2015 to 2019 mean), DE 235.4 (6.64), IT_NORD 307.8 (5.88), NO_2 211.3 (6.76). Negative-price hours
   2015 to 2025: DK_1 1,808, DE 2,538, NO_2 426, IT_NORD 0. The 2021 to 22 gas crisis confounds before/after readings.
3. **Price against residual load (notebook 03).** DE Spearman rho 0.644 with price demeaned by zone-year (0.263 on raw
   price), 0.296 to 0.562 across the 10 share bands.
4. **Negative prices (notebook 04).** In DE, 25.0% of hours in the lowest residual-load decile (within zone-year) have a
   negative price against a 2.6% base rate (lift 9.5); 95% of DE negative hours fall in that decile; 61% fall on a weekend
   (29% of hours are weekend); 83% fall between 03:00 and 16:59 local time. DE has 28 deep-negative (<= -100) hours, DK_1 8.
5. **Volatility (notebook 05).** Year-demeaned Spearman rho of daily volatility with daily share: DE +0.142, DK_1 -0.076,
   IT_NORD -0.055, NO_2 -0.027. There is no consistent rise of volatility with share across the zones.
6. **Value factors (notebook 06).** Change in value factor per +10 percentage points of technology share: wind -0.050
   (4 zones, 37 zone-years), solar -0.449 (3 zones, 27 zone-years). The wind estimate is not robust: across the
   sensitivities it runs from -0.067 to +0.035; the solar estimate stays between -0.461 and -0.392.
7. **Change after 2020 and the 2018 German split (notebook 07).** Equal pre/post slopes are rejected in 4 of 4 zones.
   For DE the load-weighted total effect of wind and solar goes from -16.17 EUR/MWh (2015 to 2019) to -80.43 (2021 to
   2025), while the mean price goes from 35.43 to 119.04, so part of the change is the price level. The German split in
   2018 shows no clear slope change (joint Wald p = 0.113).
   *Keeley check:* our slopes match Keeley et al. (2020) (wind -0.89 vs -0.88, solar -0.93 vs -0.93 EUR/MWh per GW), but
   our total effect for DE 2015 to 2017 is -12.78 against their -9.64, outside the 5.0 to 10.13 range they cite. Our total
   effect is larger than theirs because of the load-weighted output, not the slopes: our load-weighted wind is 9.75 GW
   against their 7.04 and our solar 4.39 GW against 3.71 (ours is 2015 to 2017 only, ENTSO-E data), and our slopes times their
   load-weighted outputs give -9.73 (notebook 07, an illustration, not a result of either study). This is a plausibility
   check, not a replication.
8. **Price model (notebook 08, LightGBM, test years 2024 onwards).** Test MAE against the better of linear regression and
   same-hour-last-week: DK_1 -10.3%, DE -7.5%, IT_NORD +8.4%, NO_2 +1.8%. LightGBM beats both baselines in 2 of 4 zones; it
   does not in IT_NORD and NO_2, and that is reported as a result. SHAP explains the model, not the market.
9. **Forecast robustness (notebook 09).** With day-ahead forecasts instead of actuals, 11 of 11 main-model slopes keep their
   sign and the regime change is still rejected in 4 of 4 zones.
10. **Negative-price classifier (notebook 10, stretch).** Test PR-AUC for LightGBM against the best simple rule: DK_1 0.349
    vs 0.133, DE 0.697 vs 0.687 (a margin the notebook calls within noise), NO_2 0.016 vs 0.057 (exploratory: 10 negative
    hours in the training years; it does not beat the baseline).
11. **GARCH (notebook 11, stretch).** DE persistence 0.913 before 2020 and 0.999 from 2021; 5 of 6 fits carry a warning flag
    (small sample, near unit root or parameter at a bound), so the post-2021 half-lives are unreliable.

Figures are in `analysis/figures/`, named after the notebook that made them.

## 5. Dashboard

`analysis/dashboard/grid_dashboard.pbix` is a three-page Power BI report: **Pipeline health**, **Market KPIs**, and
**Drivers and model**. Pages 1 and 2 are built from the queries in `analysis/dashboard/page1_queries.sql` and
`page2_queries.sql` against the PostgreSQL analytics and ops tables; page 3 uses the CSV extracts in
`analysis/dashboard_data/` (written by the notebooks, because SHAP results are not stored in the database).
It connects as the read-only `grid_reader` login in import mode. Weather data by [Open-Meteo.com](https://open-meteo.com/),
CC BY 4.0 (see section 9).

## 6. Repository map

```
config/            zones.yaml: zones, weather points, thresholds (no zone is hard-coded)
pipelines/
  ingestion/       OPSD, ENTSO-E and Open-Meteo loaders
  processing/      Spark clean build, quality rules, analytics build
  quality/         quality run, Isolation Forest, read-only verification scripts
  orchestration/   run_pipeline, run_incremental, lock, run log, freshness
  common/          config, database, Spark session, guards
sql/               numbered DDL (001 to 013) and sql/queries/
tests/             pytest suite (Spark tests are marked `spark` and skipped by default)
notebooks/         01 and 02: OPSD exploration and API-vs-OPSD (pipeline phase)
docs/              scope.md, data_dictionary.md (source of truth for fields), pipeline diagrams,
                   scheduler/ (Task Scheduler export and import guide), final/ (ESE report and slides)
.env.example       names-only template for the pipeline .env (analysis/.env.example is the analysis one)
analysis/          EDA, models, figures and dashboard (see section 8): notebooks/ 00 to 12,
                   figures/, dashboard/, dashboard_data/, src/, results/, EDA_PLAN.md
CLAUDE.md          project rules and decisions for the pipeline (analysis/CLAUDE.md has its own)
data/, logs/, jars/, .env, .venv/   git-ignored
```

## 7. How to reproduce

You need Windows (the project was built on it), Python 3.12, Java 21, PostgreSQL 18 and an ENTSO-E API key.
`.env` is never committed; keep your own, and never paste its content anywhere.

1. **Python and Spark.** Create a venv, then `pip install -r requirements.txt` (PySpark 4.1.4 is pinned; `requirements-dev.txt`
   adds pytest). Fetch the JDBC driver once: `python -m pipelines.common.spark fetch-jdbc`.
2. **Database setup, in this order.** Only three steps are manual; everything else is applied by the code. Each SQL file's
   header says which role applies it.
   1. *Admin (`postgres`), by hand:* create the database `grid_analytics`. No SQL file or script in this repo does this.
   2. *Admin, by hand:* `psql -U postgres -d grid_analytics -f sql/001_roles_and_schemas.sql` creates the login role
      `grid_pipeline` and the schemas `raw`, `clean` and `analytics`, all owned by that role. It sets no password: run
      `\password grid_pipeline` in psql yourself.
   3. *Admin, by hand:* `psql -U postgres -d grid_analytics -f sql/006_ops_schema_admin.sql` creates the schema `ops`
      (owned by `grid_pipeline`, which has no CREATE right on the database). `run_pipeline` and `run_incremental` stop with
      exit code 4 until this is done.
   4. *Create `.env`* in the repo root from the names-only template `.env.example` (`ENTSOE_API_KEY`, `PIPELINE_DB_USER`,
      `PIPELINE_DB_PASSWORD`; optional `DB_HOST`, `DB_PORT`, `DB_NAME`). The names come from `pipelines/common/db.py` and
      `pipelines/ingestion/entsoe_client.py`.
   5. *Automatic, as `grid_pipeline`* (through `db.apply_sql_file`, safe to re-run): `sql/002` by the OPSD loader; `sql/003`,
      `004` and `005` by the ENTSO-E price, ENTSO-E quantity and weather loaders, and again at the start of every
      `run_pipeline` / `run_incremental` run; `sql/007`, `011` and `012` (the `ops` tables) at the start of those two commands;
      `sql/008` by the clean build, `sql/009` by the quality run and `sql/010` by the analytics build.
   6. *Admin (`postgres`), by hand, after the first pipeline run has created the tables:*
      `psql -U postgres -d grid_analytics -f sql/013_grid_reader.sql` creates the read-only login `grid_reader`
      (used by the analysis notebooks and the dashboard) with SELECT on an explicit list of tables and views, and
      never on the `*_staging` tables. It sets no password: on a fresh database run `\password grid_reader` in psql yourself (not needed when re-running it
      on an existing role).
   7. *Not applied by the code:* the files in `sql/queries/`.
3. **Backfill.** Put the OPSD `time_series_60min_singleindex.csv` in `data/`, then run
   `python -m pipelines.ingestion.opsd_loader`, `entsoe_prices`, `entsoe_quantities` and `openmeteo_weather` (each has
   `--zone`, `--start`, `--end`). The ENTSO-E backfill made 576 requests in 82 minutes (`CLAUDE.md`).
4. **Pipeline.** `python -m pipelines.orchestration.run_pipeline [--dry-run]` runs all four stages. The stages also run
   alone: `pipelines.processing.clean_zone_hourly`, `pipelines.quality.run_quality`, `pipelines.processing.build_analytics`.
   Tests: `python -m pytest` (add `-m spark` for the slow Spark tests; avoid :24 to :40 past the hour if the scheduled task
   is enabled).
5. **Analysis.** The notebooks in `analysis/notebooks/` run in numeric order against a read-only database login (settings
   from `.env` through python-dotenv in `analysis/src/db.py`). Use a separate venv for it and install
   `analysis/requirements.txt` (pinned, for example pandas 3.0.6, LightGBM 4.7.0, statsmodels 0.15.0, `arch` 8.0.0). Copy
   `analysis/.env.example` to `analysis/.env` and fill in the read-only login (`PGHOST`, `PGDATABASE`, `PGUSER`,
   `PGPASSWORD`). The pipeline's own `.env` is a different file with different names (step 2).
   The notebooks' numbers belong to one database snapshot, so a fresh backfill gives close but not identical values.

## 8. Working on `analysis/` (how edits flow)

`analysis/` is a copy of the separate analysis repository, brought in with `git subtree add` (history kept). The
author keeps editing in `C:\EDA_DEE_Project\analysis` (its own repo and private GitHub remote) and brings changes here with

```
git subtree pull --prefix=analysis C:/EDA_DEE_Project/analysis main
```

Do not edit files under `analysis/` directly in this repo, or the two copies diverge and the next pull conflicts. If a
fix is made here by accident, send it back with `git subtree push --prefix=analysis C:/EDA_DEE_Project/analysis <branch>`
and then merge it there. Commit or stash the analysis repo first, since only committed work is pulled.

## 9. Data sources, licences and terms

| Source | Used for | Terms (as recorded in `docs/data_dictionary.md` section 9) |
|---|---|---|
| [ENTSO-E Transparency Platform](https://transparency.entsoe.eu/), REST API via `entsoe-py` | prices, actual load and generation, day-ahead forecasts | Free of charge under Regulation (EU) No 543/2013. The Terms and Conditions are published on the platform (https://transparency.entsoe.eu/); reuse terms have varied over time, so read the current version before reuse. |
| [Open Power System Data (OPSD)](https://open-power-system-data.org/), hourly time series | 2015 to Sep 2020 validation, and the only source for GB_GBN | OPSD notes that most of its source data is not under an open licence. Raw data files are not in version control. |
| [Open-Meteo](https://open-meteo.com/) Historical Weather API, model ERA5 | temperature, wind speed, radiation, cloud, precipitation | CC BY 4.0. Credit line: Weather data by Open-Meteo.com, CC BY 4.0; "Generated using Copernicus Climate Change Service information 2022." Our use changes the data (aligned and averaged). Reference: Hersbach et al. (2023), ERA5 hourly data on single levels, https://doi.org/10.24381/cds.adbb2d47. |

`analysis/figures/` and `analysis/dashboard_data/` hold derived aggregates only, no raw ENTSO-E or OPSD files. The only
ENTSO-E answers in the repository are the small test fixtures in `tests/fixtures/entsoe/` (two real extracts, one day of
actual generation and one of actual load; the others are short test cases). To rebuild the data, fetch it yourself with your own
ENTSO-E token (section 7).

## 10. Licence

The code is released under the MIT licence (`LICENSE`). The licence covers our code and documentation only, not the
source data: ENTSO-E, OPSD and Open-Meteo data keep their own terms (section 9).
