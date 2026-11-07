# EDA plan: Renewable Grid Integration and Price Volatility Analytics (Project 7)

Written 7 Nov 2026. Plan only: no result below has been computed yet. Every number in the report will come from an executed notebook in `notebooks/` and be labelled with the data snapshot (`max(built_at)` of the analytics layer) it was computed on. The pipeline is frozen and rebuilds the tables hourly until 14 Nov 2026, so snapshots can differ slightly.

## 1. Ground rules
- Source: `analytics.*` (KPIs), `clean.zone_hourly` (weather, quality), `ops.*` (pipeline health) through the read-only `grid_reader` login (`src/db.py`). No `*_staging` table is ever read.
- Hourly analyses use `analytics.zone_hourly` with `has_error_flag = false` (the KPI tables already leave these 2 DK_1 hours out). Calendar fields are local (`local_*`); seasons come from `local_month` (DJF, MAM, JJA, SON). Complete years 2015-2025 are used for trends; 2026 is shown as partial.
- Zone ids in the tables: `DK_1`, `DE` (price_area `DE_AT_LU` to 2018-09-30 21:00 UTC, then `DE_LU`), `IT_NORD`, `NO_2`, `GB_GBN` (to Sep 2020; price currency unconfirmed, so its price levels carry that caveat).
- Known data limits: DK_1 actual generation stops 2026-11-04 07:45 UTC; NO_2 has no solar series; IT_NORD wind is negligible; the Oct 2018 German split is a regime break; no fuel or CO2 prices; the 2021-22 gas crisis confounds before/after comparisons. Results are associations, not causal effects.
- Colours: one zone colour map in `src/style.py` (below), used by every figure and by Power BI.

| Zone | Hex | Zone | Hex |
|---|---|---|---|
| DK_1 | `#2a78d6` | NO_2 | `#eda100` |
| DE | `#eb6834` | GB_GBN | `#e87ba4` (dashed lines) |
| IT_NORD | `#1baf7a` | | |

Checked with a Python port of the dataviz validator (Node was not available): adjacent pairs pass (worst colour-blind dE 9.1, normal vision 19.6); all-pairs fails beyond three slots (6.1 / 12.9). So a zone is never identified by colour alone: legends or direct labels plus line style/markers are used. Aqua, yellow and magenta are under 3:1 contrast on the light surface, so labels or tables accompany them.

## 2. The seven questions
Columns are in `analytics.zone_hourly` (H), `zone_daily` (D), `zone_monthly` (M), `zone_yearly` (Y) unless stated.

| # | Question | Tables and columns | Method | Headline statistic | Figures | Notebook |
|---|---|---|---|---|---|---|
| 1 | Wind + solar share by zone, hour, season | H: `vre_share, local_hour, local_month, local_year`; Y: `vre_share_mean` | Median and mean share per zone x local hour x season; yearly trend. Share is not capped (DK_1 can exceed 1) | Mean VRE share per zone in 2025 and its change vs 2015 | Hour x season heatmap per zone; yearly share lines | `01_renewable_share` |
| 2 | Price distribution and change by year | H: `price_eur_mwh, local_year`; Y: `price_mean_eur_mwh` | Quantiles (p1, p5, median, p95, p99), skew, share of hours below 0 per zone-year | Per zone: year of highest mean price and its multiple of the 2015-2019 mean | Violins by year; ECDF 2015-19 vs 2022 vs 2025 | `02_price_distribution` |
| 3 | Price vs residual load across share bands (Spearman; Hirth 2013) | H: `price_eur_mwh, residual_load_mw, share_band, local_year` | Spearman overall and inside each of the 10 bands per zone (Fisher-z CIs, labelled approximate because hours are autocorrelated); binned mean-price curve; band-by-band slopes vs one linear slope; robustness with price demeaned by year | DE Spearman rho(price, residual load): overall and range across bands | Binned curves per zone; rho by band | `03_price_residual_load` |
| 4 | When do negative and deep (<= -100) prices occur (Nicolosi 2010) | H: `is_negative, is_deep_negative, price_eur_mwh, local_hour, local_weekday, residual_load_mw, local_year, price_area, price_mtu_minutes` | Counts and rates per zone-year; rate by hour, weekday and residual-load decile (deciles within zone-year, since capacity grows); mild vs deep | DE probability of a negative hour in the lowest residual-load decile vs the base rate (lift), and the local-hour range holding most negative hours | Hour x weekday heatmap; rate by residual-load decile; negative and deep hours per year | `04_negative_prices` |
| 5 | Which zones are volatile; does volatility rise with share (Ketterer 2014) | D: `daily_volatility, vre_share_mean` | Deciles of daily mean share within zone; mean/median volatility per decile; Spearman per zone; robustness with year fixed effects | Spearman rho(daily volatility, daily mean share) per zone, and top vs bottom decile ratio for DE | Volatility by share decile; yearly mean volatility | `05_volatility` |
| 6 | Do wind and solar earn less as share rises (Hirth 2013) | Y: `value_factor_wind/solar, *_unstable, *_hours`; technology share per zone-year = sum(generation) / sum(load) from H, aggregated in SQL | Value factor vs technology share; pooled slope with zone fixed effects; unstable years shown and flagged, excluded from the slope (sensitivity both ways). Only material technologies (wind: DK_1, DE, NO_2, GB; solar: DE, IT_NORD, GB). At most 11 points per zone, so no per-zone significance claims | Pooled change in value factor per +10 percentage points of technology share (wind and solar separately), plus the DE solar series | Value factor vs share (zone paths); value factor by year | `06_value_factor` |
| 7 | Change after 2020 and at the Oct 2018 German split | H: `price_eur_mwh, wind_total_actual_mw, solar_actual_mw, load_actual_mw` (GW), `local_year, local_month, price_area` | OLS with month-by-year fixed effects and Newey-West errors (lags 24/48/168 as sensitivity). Period interaction: pre 2015-2019, post 2021-2025, 2020 reported separately (sensitivities: 2020 in post; 2022 dropped); HAC Wald test of equal slopes. DE-only test around 2018-09-30 22:00 UTC on 2015-2019 (month-by-year effects absorb the level shift, so only a change in slopes is identified) | DE wind + solar effect on price, 2015-2017, next to Keeley et al. (about -9.6 EUR/MWh) | Coefficients pre vs post per zone; DE split coefficients | `07_regime_regression` |

**Open item (Q7):** the quantity comparable to Keeley et al.'s -9.6 EUR/MWh will be fixed from the paper before notebook 07 is written. No number is derived here. It stays a plausibility check, as in `scope.md` section 8.4.

## 3. Machine-learning part (`08_lightgbm_shap`)
- Zones: DK_1, DE, IT_NORD, NO_2 (GB_GBN cannot be tested on 2024+).
- Features: `wind_total_actual_mw`, `solar_actual_mw` (not NO_2), `load_actual_mw`, `local_hour`, `local_weekday`, `local_month`. No year feature.
- Target: `price_eur_mwh` minus the zone-month mean (`zone_monthly.price_mean_eur_mwh`). The month mean uses the same month's prices, so the model is explanatory, not a forecast tool (`scope.md` section 9). Stated as a limitation.
- Split: train 2015-2022, tune 2023 (early stopping and a small search on 2023 only), test 2024 to the latest hour; the test years are not touched during tuning.
- Baselines on the same rows and the same target: linear regression (same features, calendar as dummies) and same-hour-last-week (the demeaned value 168 h earlier). Metrics MAE and RMSE (R2 extra); price-level MAE after adding the month mean back, for context.
- SHAP: TreeExplainer; mean and signed SHAP of wind and solar per zone and year, written to `dashboard_data/08_shap_zone_year.csv` (with `snapshot_built_at`; not `outputs/`, which is git-ignored and never reaches Power BI). Model-vs-baseline test errors go to `dashboard_data/08_model_metrics.csv` the same way. SHAP explains the model, not causation.
- Headline: test-set MAE of LightGBM vs the better baseline per zone (% change).
- Packages: `shap` is not in the `.venv` yet (and `arch` for GARCH); each is installed only into `.venv`, after asking.

## 4. Stretch goals (cut order: first cut is first in the list)
1. `10_negative_classifier`: day-ahead negative-price classifier using only forecasts (`wind_total_forecast_da_mw`, `solar_forecast_da_mw`, `load_forecast_da_mw`) and calendar; same year split; PR-AUC and recall at fixed precision vs a rule baseline.
2. `11_garch`: GARCH(1,1) on daily prices for DE and DK_1 (needs `arch`); does share enter the variance (Ketterer 2014).
3. `09_forecast_robustness` (cut last): rerun the ML part with day-ahead forecasts instead of actuals. Source holes in the forecasts (IT_NORD solar, DK_1) shrink the sample; reported.

## 5. Power BI dashboard (3 pages)
Connection: read-only `grid_reader`, import mode; no password stored in the file. The login is read-only and the pipeline frozen, so there is no SHAP table in the database. Extracts for Power BI go in `dashboard_data/` (small, committed; not `outputs/`, which is git-ignored). Each CSV is written by a notebook, named after it (for example `08_shap_zone_year.csv`), and carries a `snapshot_built_at` column.
1. **Pipeline and data health:** `ops.runs` (status, started_at, finished_at, exit_code, git_dirty, message), `ops.run_stages` (stage, status, runtime_seconds), `ops.freshness` (series, latest_utc, expected_utc, behind_hours, status), `ops.quality_report` (completeness, severity counts), `clean.quality_flags` (counts by rule and severity), anomaly counts from `analytics.zone_hourly.is_anomaly`.
2. **Market KPIs by zone and year:** `zone_yearly` / `zone_monthly` (`vre_share_mean`, `price_mean_eur_mwh`, `daily_volatility_mean`, `negative_hours`, `deep_negative_hours`, `value_factor_wind/solar` with `_unstable`, `hours_with_price` / `hours_in_timeline` as completeness) and `zone_daily` for volatility vs share. Zone and year slicers; GB_GBN with a currency note.
3. **Drivers and model (SHAP):** SHAP of wind and solar per zone-year, model vs baseline test errors, price vs residual load by share band (from `dashboard_data/` extracts of notebooks 03 and 08).

## 6. Notebook list
`00_data_overview` (this session), `01_renewable_share`, `02_price_distribution`, `03_price_residual_load`, `04_negative_prices`, `05_volatility`, `06_value_factor`, `07_regime_regression`, `08_lightgbm_shap`, then stretch `09_forecast_robustness`, `10_negative_classifier`, `11_garch`. Figures: `figures/<notebook>_<name>.png`.

## 7. Success criteria (below, then section 8)
- Each of the 7 questions has its stated headline statistic with method, sample and caveats, from an executed notebook.
- LightGBM beats linear regression and same-hour-last-week on MAE and RMSE for each zone on 2024 onwards. If it does not for a zone, that is reported as a result, not hidden.
- Every figure is traceable to a numbered notebook; no hand-typed numbers.

## 8. Assumptions and limits found while checking the data (numbers in `notebooks/00_data_overview.ipynb`)
- **Unresolved gaps.** Every core series passes "under 1% unresolved" over the whole period, except NO_2 solar, which does not exist. A few single zone-years exceed 1%; each has a documented reason in the notebook's list (my reading of the pipeline's data dictionary, which is frozen and not edited from here): DE price 2015 and IT_NORD price 2015 are start-of-data gaps (1-4 Jan 2015: 95 h and 96 h, one contiguous block each, ending where the first price starts), and DK_1 solar and wind 2026 come from the DK_1 source outage after 2026-11-04 07:45 UTC and the March 2026 source gap. The cause of IT_NORD's gap is not verified: its 2015 price comes from OPSD, DE's from the API; only the pattern is the same. Evidence: the contiguous-run query in notebook 00, section 2.
- **Weak weather-to-output links.** DK_1 solar vs radiation and NO_2 wind vs wind speed correlate clearly less than the other zones. The weather points are proxies, so weather-based features or checks for these two zones need care; cause not investigated yet. See notebook 00, section 5.
- **Isolation Forest flags are not spread evenly over time.** They concentrate in 2024 and later (the share is in notebook 00, section 4), so the forest's idea of "normal" shifts with the market (non-stationarity). Flags are for review only and are not used to drop data. Any model or statistic that treats the flagged hours as a clean set of outliers would be misleading.
- **Rule flags** match the pipeline's own report exactly; the forest and the rules flag different hours (no overlap), so they complement each other.
- **Colour limits.** The five zone colours are not safe for all pairs at once for colour-blind readers; figures always add legends, labels and line styles.
