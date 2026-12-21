#!/usr/bin/env python3
"""Run the checks in v7_checks.py and write the v7_*.csv tables that draft v7 of the paper quotes.

Run paper_analysis.py first: this script reads two of its outputs from --out/tables_v2 (monthly_fuel_cost.csv and
yearly_slopes.csv) and writes its own tables next to them. Every random procedure uses the seed 20261221.

Inputs, given as arguments:
  --frozen   zone_hourly_frozen.csv, the same export that paper_analysis.py used
  --out      the --out folder of paper_analysis.py

Outputs, under --out/tables_v2:
  v7_monthly_slopes.csv            one slope per zone, technology and month, with the output's own variation
  v7_monthly_model_variants.csv    model (5) under other weights, covariances, forms, period-specific slopes, years left out
  v7_monthly_model_bootstrap.csv   12-month block bootstrap intervals of model (5)
  v7_monthly_model_iv.csv          model (5) with the month price instrumented by the fuel cost
  v7_residual_months_2025.csv      fit of model (5) in October-December 2025 and in 2026
  v7_solar_weights.csv, v7_solar_weights_segments.csv   regression weights against output weights on the fitted curve
  v7_separable_curve_segments.csv, v7_separable_curve_tests.csv, v7_separable_curve_split.csv
                                   the curve whose segment slopes need not scale with the level
  v7_decomposition_bootstrap.csv   month-block bootstrap of the position-shape split
  v7_ratio_table.csv, v7_forecast_ratio_table.csv       Table II with intervals on the log ratio
  v7_wild_cluster_bootstrap.csv    wild cluster bootstrap-t, month and year clusters
  v7_equivalence_log.csv, v7_year_level_log.csv          equivalence tests and years-as-observations on the log scale
  v7_spec_log_intervals.csv        log-ratio intervals of the month-clustered and month-by-year x hour versions

Needs what paper_analysis.py needs. Takes about six minutes on a laptop.

Example (from the repository root):
  python analysis/journal_paper/run_v7_checks.py --frozen zone_hourly_frozen.csv --out paper_run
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
    ap.add_argument('--out', required=True, type=Path)
    a = ap.parse_args(argv)
    pa, rc, v7 = _load('paper_analysis'), _load('review_checks'), _load('v7_checks')
    v7.setup(pa, rc)
    tdir = a.out / 'tables_v2'
    t0 = time.time()

    def save(df, name):
        df.to_csv(tdir / name, index=False)
        print(f'{name}: {len(df)} rows ({time.time() - t0:.0f} s)', flush=True)

    s, _ = rc.setup(pa, a.frozen, tdir / 'monthly_fuel_cost.csv')
    s25 = s[s.local_year <= 2025]
    medload = s25[s25.zone_id.isin(pa.ZONES)].groupby('zone_id').load.median().to_dict()
    yearly = pd.read_csv(tdir / 'yearly_slopes.csv')

    # 1. the monthly model (5)
    ms = v7.monthly_slopes_v2(s)
    save(ms, 'v7_monthly_slopes.csv')
    save(v7.run_monthly_variants(ms), 'v7_monthly_model_variants.csv')
    save(v7.run_monthly_bootstrap(ms), 'v7_monthly_model_bootstrap.csv')
    save(pd.DataFrame([v7.iv_models(ms, z, tech, 'mp', 'srmc', B=1999, seed=20261221) for z, tech in v7.TRIO]),
         'v7_monthly_model_iv.csv')
    save(pd.concat([v7.residual_months(ms, z, tech, sc) for z, tech in v7.TRIO for sc in ('mp', 'srmc')], ignore_index=True),
         'v7_residual_months_2025.csv')

    # 2. regression weights against output weights
    rows, segs = [], []
    for fe in ('base', 'mxh'):
        for sc in ('mp', 'srmc'):
            for tech in ('solar', 'wind'):
                r, sg = v7.solar_weights(s25, medload, 'DE', tech, sc, fe)
                rows.append(r)
                segs.append(sg)
    save(pd.DataFrame(rows), 'v7_solar_weights.csv')
    save(pd.concat(segs, ignore_index=True), 'v7_solar_weights_segments.csv')

    # 3. the curve whose segment slopes need not scale with the level
    out = [v7.curve_separable(s25, medload, 'DE', sc, fe) for fe in ('base', 'mxh') for sc in ('mp', 'srmc')]
    for i, name in enumerate(('v7_separable_curve_segments.csv', 'v7_separable_curve_tests.csv', 'v7_separable_curve_split.csv')):
        save(pd.concat([o[i] for o in out], ignore_index=True), name)

    # 4. month-block bootstrap of the position-shape split
    save(pd.concat([v7.decomp_bootstrap(s25, medload, 'DE', ('solar', 'wind'), ('mp', 'srmc'), fe, B=1999, seed=20261221)[0]
                    for fe in ('base', 'mxh')], ignore_index=True), 'v7_decomposition_bootstrap.csv')

    # 5. Table II inference
    save(v7.ratio_table(s25), 'v7_ratio_table.csv')
    save(v7.forecast_ratio_table(s25), 'v7_forecast_ratio_table.csv')
    save(v7.run_wild_cluster(s25, B=9999, seed=20261221), 'v7_wild_cluster_bootstrap.csv')
    save(v7.run_equivalence_log(s25, yearly), 'v7_equivalence_log.csv')
    save(v7.year_level_log(yearly), 'v7_year_level_log.csv')
    save(v7.spec_log_intervals(s25), 'v7_spec_log_intervals.csv')


if __name__ == '__main__':
    main()
