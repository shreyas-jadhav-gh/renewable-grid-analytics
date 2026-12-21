# Journal paper analysis

These scripts produce the estimates, tables and figures of the journal paper on why the merit-order effect of wind and solar rose after 2021 (Germany, West Denmark, North Italy and South Norway, 2015–2025, with 2026 held out). They start from a frozen export of the pipeline's `analytics.zone_hourly` table and three public price series. The data checks quoted in the paper's data section (the 719 overlapping Danish hours and the correlation of German solar output with solar radiation) come from the pipeline itself. Tag `paper-draft-v7` holds the code behind the current draft.

## Files

- `paper_analysis.py` builds the sample, runs the regressions in euros and scaled by the price level, the robustness checks, the supply-curve split, the total-effect decomposition and the 2026 holdout, and draws Figures 1 to 3.
- `review_checks.py` holds the checks added after internal review: other fixed effects and errors (down to month-by-year × hour effects), direct tests of proportionality, a model of the monthly price drops that estimates the elasticity of the effect with respect to the price level together with the change at a given level and position, intervals for the position and shape terms and a split of the position term by source, coal and carbon scalers, public holidays, the flagged hours left out, years as observations with heterogeneity and equivalence tests, 2026 against the model and against 2025, the total effect read off the fitted curve, and value factors.
- `run_review_checks.py` runs those checks and writes their tables.
- `v7_checks.py` holds the checks added for draft v7. For the monthly model: other weights, covariances and forms of the position term, elasticities and position terms that differ by period, a curvature term, the month price instrumented by the fuel cost, intervals from a bootstrap over 12-month blocks, and 2026 predictions whose intervals include the model's own estimation error. For the supply curve: the regression's weights against the output weights, a curve whose segment slopes need not scale with the price level, and a bootstrap over months of the position-shape split. For Table II: intervals on the log ratio, a wild cluster bootstrap with month and year clusters, and equivalence tests on the log scale.
- `run_v7_checks.py` runs those checks and writes their tables.

## 1. Rebuild the dataset

The paper uses an export of `analytics.zone_hourly` built on 30 November 2026 (see the `built_at` column). To make your own:

1. Set up the database and run the pipeline as described in section 7 of the main README ("How to reproduce"), so that `analytics.zone_hourly` covers 2015 to the present.
2. Export the table to a CSV file with a header row, for example in `psql`:

   ```
   \copy (SELECT * FROM analytics.zone_hourly ORDER BY zone_id, utc_timestamp) TO 'zone_hourly_frozen.csv' WITH (FORMAT csv, HEADER)
   ```

A new build runs past 30 November 2026 and picks up any data ENTSO-E has revised since then, so the last digits of some results can differ from the paper. The scripts use the zones DE, DK_1, IT_NORD and NO_2 and the years 2015 to 2026.

With the paper's export, the sample works out as follows. In 2015–2025 the four zones have 385,724 zone-hours; dropping 2 error-flagged hours and 217 hours without a price leaves 385,505, and the regressions use the 385,383 hours in which wind, solar (where published) and load are all present. The 59 hours with a warning flag and the 1,112 hours marked by the Isolation Forest stay in (1,171 in all: DE 254, DK1 214, IT-North 307, NO2 396). Models scaled by an electricity price drop months in which that price is below 10 €/MWh, nine months of NO2 for the month mean.

## 2. Download the price series

Three inputs are not in the repository:

- **Gas.** FRED series PNGASEUUSDM (IMF global price of natural gas, EU, US dollars per MMBtu, monthly), as CSV from https://fred.stlouisfed.org/series/PNGASEUUSDM. The script reads the first column as the date and the second as the price. If FRED blocks the download, the same series is column PNGASEU of the IMF workbook below; save it as a two-column CSV with the first day of each month as the date.
- **Carbon price and exchange rate.** The daily EU ETS series from the ICAP Allowance Price Explorer (https://icapcarbonaction.com/en/ets-prices), downloaded as CSV. It holds the columns Date, Exchange rate EUR/USD, Primary Market and Secondary Market. You can pass several files, and where they overlap the later one wins. ICAP's terms do not allow these files to be shared, so keep them out of the repository.
- **Coal** (review checks only). The IMF Primary Commodity Prices workbook, `external-data.xlsx`, from https://www.imf.org/en/research/commodity-prices. The scripts read its columns PCOALAU (Australian thermal coal, 12,000 Btu per pound) and PCOALSA_USD (South African coal, 6,000 kcal/kg), both in US dollars per tonne.

## 3. Install

Python 3.10 or newer. From the repository root:

```
pip install -r analysis/requirements.txt
pip install holidays openpyxl
```

Only the review checks need `holidays` and `openpyxl`. The paper's results were made with holidays 0.111.

## 4. Run

From the repository root, with the input files in the current folder:

```
python analysis/journal_paper/paper_analysis.py --frozen zone_hourly_frozen.csv --gas PNGASEUUSDM.csv --icap icap_2015_2018.csv icap_2019_2026.csv --out paper_run
python analysis/journal_paper/run_review_checks.py --frozen zone_hourly_frozen.csv --imf external-data.xlsx --out paper_run
python analysis/journal_paper/run_v7_checks.py --frozen zone_hourly_frozen.csv --out paper_run
```

The first two commands take five to six minutes each and the third three to six. Run them in this order: the third reads `monthly_fuel_cost.csv` and `yearly_slopes.csv` from the first. Every random step (bootstraps and the wild cluster bootstrap) uses the seed 20261221, so a rerun on the same export gives the same tables. Adding `--figures-only` to the first command redraws the three figures from the saved tables in a few seconds.

## Outputs

Tables go to `paper_run/tables_v2/` and figures to `paper_run/figures_v2/`. Where each part of the paper comes from:

- Table I: `table_sample_summary.csv`, `review_per_load_effects.csv` (1 GW as a share of load)
- Table II and Section VI-A: `v7_ratio_table.csv` (slopes, ratios, 95% intervals on the log ratio, Wald p), `v7_forecast_ratio_table.csv` (forecast column), `review_implied_levels.csv`
- Fig. 1(a) and (b): `yearly_slopes.csv`; Fig. 1(c): `main_prepost_all_scalers.csv` (the rows with scaler `absolute` are the euro slopes)
- Section VI-B and Table III(A) and (C), how the effect follows the level: `v7_monthly_model_bootstrap.csv` (Table III(A)), `v7_monthly_model_variants.csv` and `v7_monthly_model_iv.csv` (Table III(C) and the text), `v7_monthly_slopes.csv`, `review_monthly_slope_diagnostics.csv`
- Sections VI-C and VI-D, Figs. 2 and 3 and Table III(B), the curve and solar's position: `supply_curve_germany_bins.csv`, `germany_supply_curve_slopes.csv`, `germany_output_by_residual_load.csv`, `germany_low_residual_load_hours.csv`, `curve_position_shape_decomposition.csv`, `curve_decomposition_knot_sensitivity_DE.csv`, `v7_decomposition_bootstrap.csv` (Table III(B)), `review_position_split.csv`, `review_position_checks.csv`, `review_euro_position.csv`, `v7_solar_weights.csv`, `v7_solar_weights_segments.csv`, `v7_separable_curve_segments.csv`, `v7_separable_curve_tests.csv`, `v7_separable_curve_split.csv`
- Section VI-E, coupled zones: `robustness_neighbour_controls.csv`, `denmark_west_low_residual_load_hours.csv`, `review_per_load_effects.csv`
- Section VI-F, total effect: `decomposition_total_effect.csv`, `review_curve_total_effect.csv`
- Section VI-G, 2026: `v7_monthly_model_variants.csv` (the holdout columns of the rows `base`, `kappa` and `e_period`), `v7_residual_months_2025.csv`
- Section VII and Table IV, robustness: `main_prepost_all_scalers.csv` (the other scalers), `review_round3_specs.csv` (Australian coal, load, holidays, flagged hours), `review_more_scalers.csv` (South African coal, carbon only), `robustness_post_2023_25.csv`, `review_month_hour_fe.csv`, `review_spec_checks.csv`, `review_year_level.csv`, `review_yearly_heterogeneity.csv`, `robustness_hac_lags_DE.csv`, `keeley_overlap_check.csv`, `v7_spec_log_intervals.csv`, `v7_year_level_log.csv`, `v7_equivalence_log.csv`, `v7_wild_cluster_bootstrap.csv`
- Section VIII, value factors: `review_value_factors.csv`

`monthly_fuel_cost.csv` and `review_coal_cost.csv` contain ICAP's carbon prices and exchange rates, so keep them out of the repository as well.
