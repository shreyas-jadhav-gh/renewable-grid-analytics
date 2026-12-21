#!/usr/bin/env python3
"""Run the extra checks in review_checks.py and write the review_*.csv tables that the paper quotes.

Run paper_analysis.py first: this script reads three of its outputs from --out/tables_v2
(monthly_fuel_cost.csv, yearly_slopes.csv and holdout_2026.csv) and writes its own tables next to them.

Inputs, given as arguments:
  --frozen   zone_hourly_frozen.csv, the same export that paper_analysis.py used
  --imf      the IMF Primary Commodity Prices workbook (external-data.xlsx); its column PCOALAU
             (Australian thermal coal, US$ per tonne) gives the coal-plant cost
  --out      the --out folder of paper_analysis.py

Outputs, under --out/tables_v2:
  review_spec_checks.csv, review_proportionality.csv, review_decomposition_ci.csv,
  review_euro_position.csv, review_holdout_test.csv, review_position_checks.csv,
  review_euro_position_checks.csv, review_price_mix.csv, review_within_year_corr.csv,
  review_coal_cost.csv (holds ICAP-derived carbon prices: keep it out of the repository),
  review_round3_specs.csv, review_year_level.csv, review_holdout_same_months.csv,
  review_curve_total_effect.csv, review_monthly_slopes.csv, review_monthly_slope_diagnostics.csv,
  review_level_position_shape.csv, review_period_elasticities.csv, review_yearly_heterogeneity.csv,
  review_equivalence.csv, review_position_split.csv, review_month_hour_fe.csv,
  review_decomposition_month_hour.csv, review_more_scalers.csv, review_implied_levels.csv,
  review_per_load_effects.csv, review_value_factors.csv

Needs what paper_analysis.py needs, plus the packages holidays and openpyxl.

Example (from the repository root):
  python analysis/journal_paper/run_review_checks.py \
      --frozen zone_hourly_frozen.csv --imf external-data.xlsx --out paper_run
"""
import argparse
import importlib.util
import time
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent


def _load(name):
    spec = importlib.util.spec_from_file_location(name, HERE / f'{name}.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    ap.add_argument('--frozen', required=True, type=Path)
    ap.add_argument('--imf', required=True, type=Path)
    ap.add_argument('--out', required=True, type=Path)
    a = ap.parse_args(argv)
    pa, rc = _load('paper_analysis'), _load('review_checks')
    tdir = a.out / 'tables_v2'
    fuel = tdir / 'monthly_fuel_cost.csv'
    t0 = time.time()

    def save(df, name):
        df.to_csv(tdir / name, index=False)
        print(f'{name}: {len(df)} rows ({time.time() - t0:.0f} s)', flush=True)

    s, _ = rc.setup(pa, a.frozen, fuel)
    s25 = s[s.local_year <= 2025]
    medload = s25[s25.zone_id.isin(pa.ZONES)].groupby('zone_id').load.median().to_dict()
    yearly = pd.read_csv(tdir / 'yearly_slopes.csv')
    holdout = pd.read_csv(tdir / 'holdout_2026.csv')

    # checks 1 to 5 (after the first internal review)
    save(rc.run_spec_checks(s25), 'review_spec_checks.csv')
    save(rc.run_proportionality(s25), 'review_proportionality.csv')
    save(pd.DataFrame([rc.decomp_with_ci(s25, medload, 'DE', tech, sc) for tech in ('solar', 'wind') for sc in ('mp', 'srmc')]),
         'review_decomposition_ci.csv')
    save(pd.DataFrame([rc.euro_position(s25, medload, 'DE', tech) for tech in ('solar', 'wind')]), 'review_euro_position.csv')
    save(rc.run_holdout_test(yearly, holdout), 'review_holdout_test.csv')
    dec, eur, mix = rc.run_position_checks(s25, medload, 'DE')
    save(dec, 'review_position_checks.csv')
    save(eur, 'review_euro_position_checks.csv')
    save(mix, 'review_price_mix.csv')
    save(pd.concat([rc.within_year_corr(s25, z) for z in pa.ZONES]), 'review_within_year_corr.csv')

    # check 6 (after the reviews of draft v4)
    s2, coal = rc.add_coal_cost(s, fuel, a.imf)
    s2 = rc.add_flags(rc.add_holidays(s2), a.frozen)
    s25b = s2[s2.local_year <= 2025]
    save(coal, 'review_coal_cost.csv')
    save(rc.run_round3_specs(s25b), 'review_round3_specs.csv')
    save(rc.year_level_check(yearly), 'review_year_level.csv')
    save(rc.holdout_same_months(s2), 'review_holdout_same_months.csv')
    save(rc.curve_total_effect(s25b, medload), 'review_curve_total_effect.csv')

    # check 7 (after the reviews of draft v5)
    s3, _ = rc.add_sa_coal_cost(s2, fuel, a.imf)
    ms = rc.monthly_slopes(s3)
    save(ms, 'review_monthly_slopes.csv')
    save(rc.monthly_diagnostics(ms), 'review_monthly_slope_diagnostics.csv')
    save(rc.run_level_position_shape(ms), 'review_level_position_shape.csv')
    save(pd.DataFrame([rc.period_elasticities(ms, z, tech, sc) for z, tech in pa.PAIRS for sc in ('mp', 'srmc')]),
         'review_period_elasticities.csv')
    save(rc.yearly_heterogeneity(yearly), 'review_yearly_heterogeneity.csv')
    main = pd.read_csv(tdir / 'main_prepost_all_scalers.csv')
    save(rc.run_equivalence(main, pd.read_csv(tdir / 'review_spec_checks.csv'), pd.read_csv(tdir / 'review_year_level.csv')),
         'review_equivalence.csv')
    save(pd.DataFrame([rc.position_split(s25, medload, 'DE', tech, sc) for tech in ('solar', 'wind') for sc in ('mp', 'srmc')]),
         'review_position_split.csv')
    save(rc.run_month_hour_fe(s25), 'review_month_hour_fe.csv')
    save(pd.DataFrame([rc.decomp_absorbed(s25, medload, 'DE', tech, sc) for tech in ('solar', 'wind') for sc in ('mp', 'srmc')]),
         'review_decomposition_month_hour.csv')
    save(rc.run_more_scalers(s3[s3.local_year <= 2025]), 'review_more_scalers.csv')
    save(rc.implied_levels(s25), 'review_implied_levels.csv')
    save(rc.per_load_effects(s25, main), 'review_per_load_effects.csv')
    save(rc.value_factors(s, 'DE'), 'review_value_factors.csv')


if __name__ == '__main__':
    main()
