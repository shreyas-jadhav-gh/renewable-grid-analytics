#!/usr/bin/env python3
"""Reproduce every number, table and figure of the journal paper on the merit-order
effect of wind and solar (renewable-grid-analytics project) from the frozen export.

Inputs, given as arguments:
  --frozen   zone_hourly_frozen.csv: export of analytics.zone_hourly (built 2026-11-30)
  --gas      PNGASEUUSDM.csv: FRED series PNGASEUUSDM (IMF global price of natural gas,
             EU, USD per MMBtu, monthly)
  --icap     one or more daily EU ETS price downloads from the ICAP Allowance Price
             Explorer (columns Date, Exchange rate EUR/USD, Primary Market, Secondary
             Market). Where files overlap, the later file wins. ICAP's terms do not allow
             redistribution, so these files stay out of the repository.
  --report-effects  optional: analysis/dashboard_data/07_regression_effects.csv, to check
             that the euro slopes match the capstone report.
  --figures-only  redraw the three figures from the tables already in --out/tables_v2 (seconds).

Outputs, under --out (default: the folder that holds the frozen CSV):
  tables_v2/*.csv     every table and robustness check
  tables_v2/paper_numbers.csv   each number quoted in the paper, with its source
  tables_v2/monthly_fuel_cost.csv   holds ICAP-derived carbon prices: keep it out of the repository
  figures_v2/*.png    Figures 1-3

Requires Python 3.10+, numpy, pandas, scipy, statsmodels and matplotlib.
Runs in about five minutes on a laptop.

Example (from the repository root; README.md in this folder says where each input comes from):
  python analysis/journal_paper/paper_analysis.py --frozen zone_hourly_frozen.csv \
      --gas PNGASEUUSDM.csv --icap icap_2015_2018.csv icap_2019_2026.csv --out paper_run
"""
import argparse
import csv
import io
import time
from pathlib import Path

import numpy as np
import pandas as pd
from scipy import stats

ZONES = ['DE', 'DK_1', 'IT_NORD', 'NO_2']
REGS = {'DK_1': ['wind', 'solar', 'load'], 'DE': ['wind', 'solar', 'load'],
        'IT_NORD': ['wind', 'solar', 'load'], 'NO_2': ['wind', 'load']}   # ENTSO-E has no NO_2 solar series
PAIRS = [('DE', 'wind'), ('DE', 'solar'), ('DK_1', 'wind'), ('IT_NORD', 'solar'), ('NO_2', 'wind')]
SCALERS = {'mp': 'month mean price', 'mmed': 'month median price', 'ptop': 'median price, top-20% residual-load hours',
           'mp_lag': "previous month's mean price", 'gas_eur': 'gas cost', 'srmc': 'gas plant fuel + carbon cost'}
PRICE_SCALERS = {'mp', 'mmed', 'ptop', 'mp_lag'}      # months where these are below 10 EUR/MWh are dropped
ALT = list(SCALERS)
NEIGH = {'DK_1': ['wind_DE', 'solar_DE'], 'NO_2': ['wind_DE', 'solar_DE', 'wind_DK_1']}
T0 = time.time()


def log(msg):
    print(f'[{time.time() - T0:6.1f} s] {msg}', flush=True)


# ----------------------------------------------------------------------------------------------
# data
# ----------------------------------------------------------------------------------------------
def load_frozen(path):
    fz = pd.read_csv(path, low_memory=False)
    h = pd.DataFrame({
        'zone_id': fz.zone_id, 'hour': pd.to_datetime(fz.utc_timestamp.str.slice(0, 19)).dt.tz_localize('UTC'),
        'price': fz.price_eur_mwh, 'wind': fz.wind_total_actual_mw, 'solar': fz.solar_actual_mw, 'load': fz.load_actual_mw,
        'wind_fc': fz.wind_total_forecast_da_mw, 'solar_fc': fz.solar_forecast_da_mw, 'load_fc': fz.load_forecast_da_mw,
        'local_year': fz.local_year, 'local_month': fz.local_month, 'local_hour': fz.local_hour,
        'local_weekday': fz.local_weekday, 'err': fz.has_error_flag.eq('t')})
    in_sample = h.local_year.between(2015, 2025) & h.zone_id.isin(ZONES)
    counts = dict(rows_2015_25=int(in_sample.sum()), error_flagged=int((in_sample & h.err).sum()),
                  no_price=int((in_sample & ~h.err & h.price.isna()).sum()))
    counts['kept'] = counts['rows_2015_25'] - counts['error_flagged'] - counts['no_price']
    return h[~h.err].drop(columns=['err']), counts


def icap_eu(path):
    rows = list(csv.reader(io.StringIO(Path(path).read_text(encoding='utf-8'))))
    head = rows[1]
    df = pd.DataFrame([r[:len(head)] for r in rows[2:] if r and r[0]], columns=head)
    df['date'] = pd.to_datetime(df['Date'])
    for c in ['Exchange rate EUR/USD', 'Primary Market', 'Secondary Market']:
        df[c] = pd.to_numeric(df[c], errors='coerce') if c in df else np.nan
    df['co2'] = df['Primary Market'].fillna(df['Secondary Market'])   # auction price, else exchange price
    return df[['date', 'Exchange rate EUR/USD', 'co2']]


def load_fuel(gas_path, icap_paths):
    gas = pd.read_csv(gas_path)
    gas.columns = ['date', 'gas_usd_mmbtu']
    gas['date'] = pd.to_datetime(gas.date)
    gas['local_year'], gas['local_month'] = gas.date.dt.year, gas.date.dt.month
    cc = pd.concat([icap_eu(p) for p in icap_paths]).drop_duplicates('date', keep='last').sort_values('date')
    cm = cc.groupby([cc.date.dt.year.rename('local_year'), cc.date.dt.month.rename('local_month')]).agg(
        co2=('co2', 'mean'), eurusd=('Exchange rate EUR/USD', 'mean'), co2_days=('co2', 'count')).reset_index()
    fuel = gas.merge(cm, on=['local_year', 'local_month'], how='inner')
    fuel['gas_eur'] = fuel.gas_usd_mmbtu / fuel.eurusd / 0.293071      # EUR per MWh of gas (1 MMBtu = 0.293071 MWh)
    fuel['srmc'] = (fuel.gas_eur + 0.202 * fuel.co2) / 0.50             # gas plant: 0.202 t CO2 per MWh of gas, 50% efficiency
    return fuel[fuel.local_year.between(2015, 2026)].reset_index(drop=True)


def build_sample(h, fuel):
    s = h[(h.local_year >= 2015) & h.price.notna()].copy()
    s['t'] = ((s.hour - pd.Timestamp('2015-01-01', tz='UTC')) // pd.Timedelta(hours=1)).astype(int)
    for c in ('wind', 'solar', 'load', 'wind_fc', 'solar_fc', 'load_fc'):
        s[c] = s[c] / 1000.0                                              # MW -> GW
    grp = [s.zone_id, s.local_year, s.local_month]
    s['mp'] = s.price.groupby(grp).transform('mean')
    s['mmed'] = s.price.groupby(grp).transform('median')
    s['resid'] = s.load - s.wind - s.solar.fillna(0)
    s['rshare'] = s.resid / s.load
    q80 = s.resid.groupby(grp).transform(lambda x: x.quantile(0.8))
    s['ptop'] = s.price.where(s.resid >= q80).groupby(grp).transform('median')
    m = s.groupby(['zone_id', 'local_year', 'local_month']).price.mean().rename('mp_lag').reset_index()
    m['ym'] = m.local_year * 12 + m.local_month + 1                       # previous month's mean, attached to this month
    s['ym'] = s.local_year * 12 + s.local_month
    s = s.merge(m[['zone_id', 'ym', 'mp_lag']], on=['zone_id', 'ym'], how='left')
    s = s.merge(fuel[['local_year', 'local_month', 'gas_eur', 'co2', 'srmc']], on=['local_year', 'local_month'], how='left')
    return s.sort_values(['zone_id', 't']).reset_index(drop=True)


# ----------------------------------------------------------------------------------------------
# estimation: OLS with month-by-year, hour and weekday fixed effects, Newey-West errors
# ----------------------------------------------------------------------------------------------
def fe_design(df):
    parts = [pd.get_dummies(df.local_year * 100 + df.local_month, prefix='my', drop_first=True),
             pd.get_dummies(df.local_hour, prefix='h', drop_first=True),
             pd.get_dummies(df.local_weekday, prefix='wd', drop_first=True)]
    return np.column_stack([np.ones(len(df)), pd.concat(parts, axis=1).to_numpy(dtype=float)])


def hac_omega(scores, t, lags):
    """Bartlett-kernel long-run covariance of scores placed on the full hourly clock (gaps stay zero)."""
    k = scores.shape[1]
    full = np.zeros((int(t.max() - t.min() + 1), k))
    full[t - t.min()] = scores
    om = full.T @ full
    for lag in range(1, lags + 1):
        g = full[lag:].T @ full[:-lag]
        om += (1 - lag / (lags + 1)) * (g + g.T)
    return om


def design(df, regs, period):
    cols, names = [], []
    for pnm in pd.unique(period):
        m = (period == pnm).to_numpy()
        for r in regs:
            cols.append(df[r].to_numpy() * m)
            names.append((pnm, r))
    return np.column_stack(cols), pd.MultiIndex.from_tuples(names, names=['period', 'regressor'])


def ols_multi(df, regs, period, ys, lags=168):
    """OLS of several outcomes on the same regressors and fixed effects; joint HAC covariance of all coefficients."""
    x, idx = design(df, regs, period)
    qd, _ = np.linalg.qr(fe_design(df))
    y = np.column_stack([df[c].to_numpy(dtype=float) for c in ys])
    mm = np.column_stack([y, x])
    mm = mm - qd @ (qd.T @ mm)                                          # partial out the fixed effects
    yt, xt = mm[:, :len(ys)], mm[:, len(ys):]
    xtx_inv = np.linalg.inv(xt.T @ xt)
    b = xtx_inv @ xt.T @ yt
    e = yt - xt @ b
    sc = np.column_stack([xt * e[:, [j]] for j in range(len(ys))])      # stacked scores of all outcomes
    om = hac_omega(sc, df.t.to_numpy(), lags)
    bi = np.kron(np.eye(len(ys)), xtx_inv)
    return dict(beta=pd.DataFrame(b, index=idx, columns=ys), V=bi @ om @ bi, idx=idx, ys=ys, n=len(df))


def per(y):
    return 'pre' if y <= 2019 else ('2020' if y == 2020 else 'post')


def coef_pos(res, y, key):
    return res['ys'].index(y) * len(res['idx']) + list(res['idx']).index(key)


def zone_data(s, z):
    return s[s.zone_id == z].dropna(subset=['price'] + REGS[z]).sort_values('t').reset_index(drop=True)


def prepost(d, z, scaler=None, years_fn=per, lags=168, regs=None):
    regs = regs or REGS[z]
    if scaler is not None:
        d = d[d[scaler].notna()]
        if scaler in PRICE_SCALERS:
            d = d[d[scaler] >= 10]
        d = d.copy()
        d['p_s'] = 100 * d.price / d[scaler]                            # percent of the scaler
        ys = ['price', 'p_s']
    else:
        ys = ['price']
    d = d.sort_values('t').reset_index(drop=True)
    return ols_multi(d, regs, d.local_year.map(years_fn), ys, lags)


def summarize(res, tech, y):
    i0, i1 = coef_pos(res, y, ('pre', tech)), coef_pos(res, y, ('post', tech))
    b0, b1 = res['beta'].loc[('pre', tech), y], res['beta'].loc[('post', tech), y]
    v = res['V']
    v0, v1, c01 = v[i0, i0], v[i1, i1], v[i0, i1]
    r = b1 / b0
    se_r = abs(r) * np.sqrt(v1 / b1 ** 2 + v0 / b0 ** 2 - 2 * c01 / (b0 * b1))   # delta method
    z_eq = (b1 - b0) / np.sqrt(v0 + v1 - 2 * c01)                               # Wald test of equal slopes
    return dict(pre=b0, se_pre=np.sqrt(v0), post=b1, se_post=np.sqrt(v1), ratio=r, ratio_lo=r - 1.96 * se_r,
                ratio_hi=r + 1.96 * se_r, z_equal=z_eq, p_equal=2 * stats.norm.sf(abs(z_eq)))


def share(res, tech):
    """Price-level share s = 1 - ln(scaled ratio)/ln(euro ratio), delta-method interval from the joint covariance."""
    ia0, ia1 = coef_pos(res, 'price', ('pre', tech)), coef_pos(res, 'price', ('post', tech))
    is0, is1 = coef_pos(res, 'p_s', ('pre', tech)), coef_pos(res, 'p_s', ('post', tech))
    b = res['beta']
    a0, a1 = b.loc[('pre', tech), 'price'], b.loc[('post', tech), 'price']
    s0, s1 = b.loc[('pre', tech), 'p_s'], b.loc[('post', tech), 'p_s']
    la, lb = np.log(a1 / a0), np.log(s1 / s0)
    sh = 1 - lb / la
    g = np.zeros(res['V'].shape[0])
    g[ia0], g[ia1] = -lb / (la ** 2 * a0), lb / (la ** 2 * a1)
    g[is0], g[is1] = 1 / (la * s0), -1 / (la * s1)
    se = np.sqrt(g @ res['V'] @ g)
    return dict(abs_ratio_same_sample=a1 / a0, share=100 * sh, share_lo=100 * (sh - 1.96 * se), share_hi=100 * (sh + 1.96 * se))


# ----------------------------------------------------------------------------------------------
# analyses
# ----------------------------------------------------------------------------------------------
def run_main(s25):
    rows = []
    for z in ZONES:
        d = zone_data(s25, z)
        ra = prepost(d, z)
        for _, tech in [p for p in PAIRS if p[0] == z]:
            rows.append(dict(zone=z, tech=tech, scaler='absolute', n=ra['n'], **summarize(ra, tech, 'price')))
        for sc in SCALERS:
            rs = prepost(d, z, sc)
            for _, tech in [p for p in PAIRS if p[0] == z]:
                rows.append(dict(zone=z, tech=tech, scaler=sc, n=rs['n'], **summarize(rs, tech, 'p_s'), **share(rs, tech)))
    return pd.DataFrame(rows)


def run_yearly(s):
    rows = []
    for z in ZONES:
        d = zone_data(s, z)
        for kind, sc in (('absolute', None), ('mp', 'mp'), ('srmc', 'srmc')):
            r = prepost(d, z, sc, years_fn=lambda y: y)
            yv = r['ys'][-1]
            for (y, rg) in r['idx']:
                if rg == 'load':
                    continue
                i = coef_pos(r, yv, (y, rg))
                rows.append(dict(zone=z, kind=kind, year=int(y), tech=rg, slope=r['beta'].loc[(y, rg), yv], se=np.sqrt(r['V'][i, i])))
    return pd.DataFrame(rows)


def run_forecasts(s25):
    rows = []
    for z in ZONES:
        fregs = [r + '_fc' for r in REGS[z]]
        d = s25[s25.zone_id == z].dropna(subset=['price'] + fregs).sort_values('t').reset_index(drop=True)
        for sc in (None, 'mp', 'srmc'):
            r = prepost(d, z, sc, regs=fregs)
            yv = r['ys'][-1]
            for _, tech in [p for p in PAIRS if p[0] == z]:
                row = dict(zone=z, tech=tech, scaler=sc or 'absolute', n=r['n'], **summarize(r, tech + '_fc', yv))
                if sc:
                    row.update(share(r, tech + '_fc'))
                rows.append(row)
    return pd.DataFrame(rows)


def run_hac_lags(s25):
    rows = []
    d = zone_data(s25, 'DE')
    for lags in (24, 48, 168, 336):
        for sc in (None, 'mp', 'srmc'):
            r = prepost(d, 'DE', sc, lags=lags)
            yv = r['ys'][-1]
            for tech in ('wind', 'solar'):
                a = summarize(r, tech, yv)
                rows.append(dict(lags=lags, scaler=sc or 'absolute', tech=tech, pre=a['pre'], se_pre=a['se_pre'], post=a['post'],
                                 se_post=a['se_post'], ratio=a['ratio'], lo=a['ratio_lo'], hi=a['ratio_hi'], p_equal=a['p_equal']))
    return pd.DataFrame(rows)


def run_neighbours(s25):
    nb = s25[s25.zone_id.isin(['DE', 'DK_1'])].pivot_table(index='t', columns='zone_id', values=['wind', 'solar', 'wind_fc', 'solar_fc'])
    nb.columns = [f'{v}_{z}' for v, z in nb.columns]
    nb = nb.reset_index()
    rows = []
    for z, extra in NEIGH.items():
        for fc in (False, True):
            own = [r + '_fc' for r in REGS[z]] if fc else REGS[z]
            ex = [e.replace('wind_', 'wind_fc_').replace('solar_', 'solar_fc_') for e in extra] if fc else extra
            d = s25[s25.zone_id == z].merge(nb[['t'] + ex], on='t', how='inner').dropna(subset=['price'] + own + ex)
            d = d.sort_values('t').reset_index(drop=True)
            for sc in (None, 'mp', 'srmc'):
                for regs, lab in ((own, 'own only'), (own + ex, '+ neighbours')):
                    r = prepost(d, z, sc, regs=regs)
                    yv = r['ys'][-1]
                    a = summarize(r, own[0], yv)
                    out = dict(zone=z, output='forecast' if fc else 'actual', scaler=sc or 'absolute', n=r['n'])
                    rows.append(dict(out, model=lab, pre=a['pre'], post=a['post'], ratio=a['ratio'], lo=a['ratio_lo'],
                                     hi=a['ratio_hi'], p_equal=a['p_equal']))
                    if lab == '+ neighbours':
                        for e in ex:
                            a2 = summarize(r, e, yv)
                            rows.append(dict(out, model='  ' + e, pre=a2['pre'], post=a2['post'], ratio=a2['ratio'],
                                             lo=a2['ratio_lo'], hi=a2['ratio_hi'], p_equal=a2['p_equal']))
    return pd.DataFrame(rows)


def partial_fe(df, cols):
    qd, _ = np.linalg.qr(fe_design(df))
    m = df[cols].to_numpy(dtype=float)
    return m - qd @ (qd.T @ m)


def curve_fit(d, scaler, knots):
    """Piecewise-linear supply curve: scaled price on residual load (GW), same fixed effects. Returns segment slopes."""
    d = d.copy()
    d['ps'] = 100 * d.price / d[scaler]
    r = d.resid.to_numpy()
    basis = {'R': r}
    for kn in knots:
        basis[f'k{kn}'] = np.clip(r - kn, 0, None)
    b = pd.DataFrame(basis, index=d.index)
    d = pd.concat([d, b], axis=1)
    mm = partial_fe(d, ['ps'] + list(b.columns))
    coef = np.linalg.lstsq(mm[:, 1:], mm[:, 0], rcond=None)[0]
    return np.cumsum(coef), np.r_[-np.inf, knots, np.inf]


def seg_of(r, edges):
    return np.clip(np.searchsorted(edges, r, side='right') - 1, 0, len(edges) - 2)


def knots_for(dd, step, min_side=200):
    """Knots every `step` GW between the 0.2nd and 99.8th percentiles, with at least `min_side` hours on each side."""
    lo, hi = dd.resid.quantile(0.002), dd.resid.quantile(0.998)
    kn = np.arange(np.floor(lo / step) * step + step, hi, step)
    kn = np.array([k for k in kn if (dd.resid < k).sum() >= min_side and (dd.resid > k).sum() >= min_side])
    return kn, lo, hi


def curve_decomp(s, z, tech, scaler, medload, pre=range(2015, 2020), post=range(2021, 2026), frac=0.08):
    """Split the change in the output-weighted curve slope into position (newer curve) and shape (older output)."""
    step = frac * medload[z]
    d = zone_data(s, z)
    d = d[d.resid.notna() & d[scaler].notna() & (d[scaler] >= 10)]
    dp, dq = d[d.local_year.isin(pre)], d[d.local_year.isin(post)]
    curves, nk = {}, {}
    for lab, dd in (('pre', dp), ('post', dq)):
        kn, lo, hi = knots_for(dd, step)
        curves[lab] = curve_fit(dd, scaler, kn) + ((lo, hi),)
        nk[lab] = len(kn)

    def m(curve_lab, w_df):
        sl, ed, (lo, hi) = curves[curve_lab]
        r, w = w_df.resid.to_numpy(), w_df[tech].to_numpy()
        keep = (r >= lo) & (r <= hi) & (w > 0)
        return np.sum(w[keep] * sl[seg_of(r[keep], ed)]) / np.sum(w[keep]), np.sum(w[keep]) / np.sum(w[w > 0])

    m_pp, _ = m('pre', dp)
    m_qq, _ = m('post', dq)
    m_qp, c_qp = m('post', dp)
    tot = m_qq - m_pp
    return dict(zone=z, tech=tech, scaler=scaler, post=f'{min(post)}-{max(post) % 100:02d}', step_gw=round(step, 2),
                knots_pre=nk['pre'], knots_post=nk['post'], m_pre=m_pp, m_post=m_qq, m_postcurve_prew=m_qp, total=tot,
                position=m_qq - m_qp, shape=m_qp - m_pp, position_share=(m_qq - m_qp) / tot, cover=c_qp)


def curve_fit_se(d, scaler, knots, lags=168):
    """Segment slopes of the scaled supply curve with Newey-West standard errors."""
    d = d.sort_values('t').reset_index(drop=True).copy()
    d['ps'] = 100 * d.price / d[scaler]
    r = d.resid.to_numpy()
    b = {'R': r}
    for kn in knots:
        b[f'k{kn:.2f}'] = np.clip(r - kn, 0, None)
    b = pd.DataFrame(b)
    cols = list(b.columns)
    d = pd.concat([d, b], axis=1)
    mm = partial_fe(d, ['ps'] + cols)
    y, x = mm[:, 0], mm[:, 1:]
    xtxi = np.linalg.inv(x.T @ x)
    c = xtxi @ x.T @ y
    e = y - x @ c
    v = xtxi @ hac_omega(x * e[:, None], d.t.to_numpy(), lags) @ xtxi
    lt = np.tril(np.ones((len(c), len(c))))                            # segment slope = cumulative sum
    return lt @ c, np.sqrt(np.diag(lt @ v @ lt.T))


def run_curve_de(s25, medload):
    step = 0.08 * medload['DE']
    d = zone_data(s25, 'DE')
    d = d[d.resid.notna() & (d.mp >= 10)]
    curves = []
    for lab, yrs in (('2015-19', range(2015, 2020)), ('2021-25', range(2021, 2026))):
        dd = d[d.local_year.isin(yrs)]
        kn, lo, hi = knots_for(dd, step)
        s, se = curve_fit_se(dd, 'mp', kn)
        edges = np.r_[lo, kn, hi]
        curves.append(pd.DataFrame({'period': lab, 'r_lo': edges[:-1], 'r_hi': edges[1:], 'slope': s, 'se': se}))
    curv = pd.concat(curves, ignore_index=True)
    d = d.copy()
    d['rbin'] = np.floor(d.resid / 5) * 5 + 2.5
    d['per2'] = np.where(d.local_year <= 2019, '2015-19', np.where(d.local_year >= 2021, '2021-25', 'x'))
    d = d[d.per2 != 'x']
    dist = d.groupby(['per2', 'rbin']).agg(solar=('solar', 'sum'), wind=('wind', 'sum'), hours=('price', 'size')).reset_index()
    for t in ('solar', 'wind'):
        dist[t + '_share'] = 100 * dist[t] / dist.groupby('per2')[t].transform('sum')
    wres = {(t, p): (g[t] * g.resid).sum() / g[t].sum() for t in ('solar', 'wind') for p, g in d.groupby('per2')}
    return curv, dist, wres


def run_supply_bins(s25):
    d = s25[s25.zone_id == 'DE'].dropna(subset=['price', 'resid']).copy()
    d['relp'] = 100 * d.price / d.mp
    d['grp'] = pd.cut(d.local_year, [2014, 2019, 2021, 2022, 2025], labels=['2015-19', '2020-21', '2022', '2023-25'])
    d = d[d.grp != '2020-21']
    d['bin'] = (d.resid // 5) * 5 + 2.5
    sc = d.groupby(['grp', 'bin'], observed=True).agg(n=('price', 'size'), raw=('price', 'mean'), rel=('relp', 'mean')).reset_index()
    sc = sc[sc.n >= 50].reset_index(drop=True)
    return sc, supply_slopes(sc)


def supply_slopes(sc):
    """Least-squares slopes through the bin means: 20-50 GW (raw and scaled) and below 20 GW (scaled)."""
    sl = {}
    for g in ['2015-19', '2022', '2023-25']:
        x = sc[(sc.grp == g) & sc.bin.between(20, 50)]
        lo = sc[(sc.grp == g) & (sc.bin < 20)]
        sl[g] = dict(raw_mid=np.polyfit(x.bin, x.raw, 1)[0], rel_mid=np.polyfit(x.bin, x.rel, 1)[0],
                     rel_low=np.polyfit(lo.bin, lo.rel, 1)[0] if len(lo) > 1 else np.nan, hours_below_20=int(lo.n.sum()))
    return sl


def low_share_by_year(s, z, techs):
    d = s[s.zone_id == z].dropna(subset=['price', 'wind', 'solar', 'load']).copy()
    d['low'] = d.rshare < 0.20
    rows = []
    for y, g in d.groupby('local_year'):
        row = {'local_year': y}
        for t in techs:
            row[f'{t}_share_low_pct'] = 100 * g[t][g.low].sum() / g[t].sum()
        mid = (g.rshare >= 0.2) & (g.rshare < 0.3)
        row.update(hours_low=int(g.low.sum()), hours_negative=int((g.price < 0).sum()),
                   neg_share_at_rshare_20_30_pct=100 * (g.price[mid] < 0).mean(), hours_rshare_20_30=int(mid.sum()), hours=len(g))
        rows.append(row)
    return pd.DataFrame(rows).set_index('local_year')


def table_one(s25):
    rows = []
    for z in ZONES:
        g = s25[s25.zone_id == z]
        vre = (g.wind.fillna(0) + g.solar.fillna(0)).groupby(g.local_year).sum() / g.load.groupby(g.local_year).sum() * 100
        rows.append(dict(zone=z, hours=len(g), hours_regression=len(zone_data(s25, z)),
                         price_15_19=g.price[g.local_year <= 2019].mean(), price_21_25=g.price[g.local_year >= 2021].mean(),
                         price_2022=g.price[g.local_year == 2022].mean(), vre_2015=vre.loc[2015], vre_2025=vre.loc[2025],
                         neg_15_25=int((g.price < 0).sum()), neg_2025=int((g.price[g.local_year == 2025] < 0).sum()),
                         mean_wind_gw_15_19=g.wind[g.local_year <= 2019].mean(), mean_wind_gw_21_25=g.wind[g.local_year >= 2021].mean(),
                         mean_solar_gw_15_19=g.solar[g.local_year <= 2019].mean(), mean_solar_gw_21_25=g.solar[g.local_year >= 2021].mean()))
    return pd.DataFrame(rows)


def run_total_effect(s25, main):
    """TE = scaled slope/100 x sum of load weights x month price x output; its ratio splits into four log shares."""
    def parts(d, tech, beta_s):
        w = d.load / d.load.sum()
        p, x, px = (w * d.mp).sum(), (w * d[tech]).sum(), (w * d.mp * d[tech]).sum()
        return dict(slope=beta_s, P=p, X=x, cov=px / (p * x), TE=beta_s / 100 * px)
    rows = []
    for z, tech in PAIRS:
        d = zone_data(s25, z)
        d = d[d.mp >= 10]
        m = main[(main.zone == z) & (main.tech == tech) & (main.scaler == 'mp')].iloc[0]
        a, b = parts(d[d.local_year <= 2019], tech, m.pre), parts(d[d.local_year >= 2021], tech, m.post)
        lnt = np.log(b['TE'] / a['TE'])
        rows.append(dict(zone=z, tech=tech, TE_pre=a['TE'], TE_post=b['TE'], ratio=b['TE'] / a['TE'],
                         price_pct=100 * np.log(b['P'] / a['P']) / lnt, output_pct=100 * np.log(b['X'] / a['X']) / lnt,
                         slope_pct=100 * np.log(b['slope'] / a['slope']) / lnt, comove_pct=100 * np.log(b['cov'] / a['cov']) / lnt,
                         P_pre=a['P'], P_post=b['P'], X_pre=a['X'], X_post=b['X']))
    return pd.DataFrame(rows)


def run_holdout(yr, s):
    yrw = yr.pivot_table(index=['zone', 'tech', 'year'], columns='kind', values='slope').reset_index()
    pr = s.groupby(['zone_id', 'local_year']).price.mean()
    rows = []
    for z, tech in PAIRS:
        y = yrw[(yrw.zone == z) & (yrw.tech == tech)].set_index('year')
        p = pr.loc[z]
        rows.append(dict(zone=z, tech=tech, abs_2025=y.loc[2025, 'absolute'], abs_2026=y.loc[2026, 'absolute'],
                         abs_ratio=y.loc[2026, 'absolute'] / y.loc[2025, 'absolute'], price_2025=p.loc[2025], price_2026=p.loc[2026],
                         price_ratio=p.loc[2026] / p.loc[2025], mp_2023_25=y.loc[[2023, 2024, 2025], 'mp'].mean(),
                         mp_2026=y.loc[2026, 'mp'], srmc_2023_25=y.loc[[2023, 2024, 2025], 'srmc'].mean(), srmc_2026=y.loc[2026, 'srmc'],
                         mp_min_2015_25=y.loc[2015:2025, 'mp'].abs().min(), mp_max_2015_25=y.loc[2015:2025, 'mp'].abs().max()))
    return pd.DataFrame(rows)


def run_keeley(s):
    """Keeley et al. (2020): AR(1) errors, year/month/weekday/hour dummies, negative prices removed; on 2015 to 18 Dec 2017."""
    import statsmodels.api as sm
    k = s[s.zone_id == 'DE'].dropna(subset=['price', 'wind', 'solar', 'load']).copy()
    k['ldate'] = k.hour.dt.tz_convert('Europe/Berlin').dt.tz_localize(None)
    k = k[(k.ldate >= '2015-01-01') & (k.ldate < '2017-12-19') & (k.price >= 0)].sort_values('t').reset_index(drop=True)
    x = pd.concat([k[['load', 'wind', 'solar']],
                   pd.get_dummies(k.local_year, prefix='y', drop_first=True), pd.get_dummies(k.local_month, prefix='m', drop_first=True),
                   pd.get_dummies(k.local_weekday, prefix='d', drop_first=True), pd.get_dummies(k.local_hour, prefix='h', drop_first=True)],
                  axis=1).astype(float)
    x = sm.add_constant(x)
    gl = sm.GLSAR(k.price.to_numpy(), x.to_numpy(), rho=1)
    res = gl.iterative_fit(maxiter=20)
    names = list(x.columns)
    rows = [dict(model='glsar_ar1', regressor=v, slope=res.params[names.index(v)], se=res.bse[names.index(v)], n=len(k),
                 rho=float(np.ravel(gl.rho)[0])) for v in ('load', 'wind', 'solar')]
    r = ols_multi(k, ['wind', 'solar', 'load'], pd.Series(['all'] * len(k)), ['price'], 168)
    for v in ('load', 'wind', 'solar'):
        i = coef_pos(r, 'price', ('all', v))
        rows.append(dict(model='main_spec_same_window', regressor=v, slope=r['beta'].loc[('all', v), 'price'], se=np.sqrt(r['V'][i, i]),
                         n=len(k), rho=np.nan))
    return pd.DataFrame(rows)


def run_post_2023_25(s25):
    rows = []
    for z in ZONES:
        d = zone_data(s25, z)
        d = d[~d.local_year.isin([2020, 2021, 2022])]
        for sc in (None, 'mp', 'srmc'):
            r = prepost(d, z, sc)
            yv = r['ys'][-1]
            for _, tech in [p for p in PAIRS if p[0] == z]:
                row = dict(zone=z, tech=tech, scaler=sc or 'absolute', n=r['n'], **summarize(r, tech, yv))
                if sc:
                    row.update(share(r, tech))
                rows.append(row)
    return pd.DataFrame(rows)


# ----------------------------------------------------------------------------------------------
# figures (one journal column, 3.5 in wide)
# ----------------------------------------------------------------------------------------------
COL = {'wind': '#1f5fa8', 'solar': '#c46a00'}
MK = {'wind': 'o', 'solar': 's'}
SHORT = {('DE', 'wind'): 'DE wind', ('DE', 'solar'): 'DE solar', ('DK_1', 'wind'): 'DK1 wind',
         ('IT_NORD', 'solar'): 'IT-North solar', ('NO_2', 'wind'): 'NO2 wind'}


def figure_style():
    import matplotlib as mpl
    mpl.rcParams.update({
        'font.family': 'sans-serif', 'font.size': 9, 'axes.labelsize': 9, 'axes.titlesize': 9, 'legend.fontsize': 8,
        'xtick.labelsize': 8, 'ytick.labelsize': 8, 'axes.linewidth': 0.6, 'xtick.direction': 'out', 'ytick.direction': 'out',
        'xtick.major.size': 3, 'ytick.major.size': 3, 'xtick.major.width': 0.6, 'ytick.major.width': 0.6,
        'axes.spines.top': False, 'axes.spines.right': False, 'axes.grid': False, 'legend.frameon': False,
        'savefig.dpi': 400, 'savefig.bbox': 'tight', 'savefig.pad_inches': 0.03, 'axes.titleweight': 'normal', 'axes.titlelocation': 'left',
        'lines.linewidth': 1.5, 'patch.linewidth': 0.6, 'pdf.fonttype': 42, 'ps.fonttype': 42})


def panel_letter(ax, letter, dx=-0.24):
    ax.text(dx, 1.02, letter, transform=ax.transAxes, fontweight='bold', fontsize=10, va='bottom', ha='left')


def fig_merit_order(yr, main):
    import matplotlib.pyplot as plt
    from matplotlib.lines import Line2D
    dey = yr[yr.zone == 'DE']
    yrs = np.arange(2015, 2027)
    fig = plt.figure(figsize=(3.5, 7.6))
    gs = fig.add_gridspec(3, 1, height_ratios=[1, 1, 1.35], hspace=0.62, left=0.27, right=0.96)  # room for the zone labels within 3.5 in
    axa, axb, axc = [fig.add_subplot(gs[i]) for i in range(3)]
    for ax, kind in [(axa, 'absolute'), (axb, 'mp')]:
        ax.axvspan(2021.5, 2022.5, color='0.92', zorder=0, lw=0)
        for rg in ('wind', 'solar'):
            v = dey[(dey.kind == kind) & (dey.tech == rg)].sort_values('year')
            b, se = -v.slope.to_numpy(), v.se.to_numpy()
            ax.errorbar(yrs[:-1], b[:-1], yerr=1.96 * se[:-1], color=COL[rg], marker=MK[rg], ms=3.5, lw=1.1, elinewidth=0.8,
                        capsize=0, label=rg.capitalize())
            ax.plot(yrs[-2:], b[-2:], color=COL[rg], lw=1.0, ls=':')
            ax.errorbar(yrs[-1:], b[-1:], yerr=1.96 * se[-1:], color=COL[rg], marker=MK[rg], ms=3.5, mfc='white', mew=1.0, lw=0,
                        elinewidth=0.8, capsize=0)
        ax.set_xticks([2015, 2018, 2021, 2024])
        ax.set_xlim(2014.4, 2026.6)
        ax.set_ylim(0, None)
    axa.set_ylabel('Drop per GW (€/MWh)')
    axb.set_ylabel('Drop per GW (% of mean)')
    axb.set_ylim(0, 5.4)
    axa.set_title('Germany, in €/MWh: the effect jumped\nafter 2021', loc='left')
    axb.set_title('Relative to the price: wind flat,\nsolar up after 2022', loc='left')
    axa.legend(loc='upper left', handlelength=1.6)
    axa.text(2022, 0.25, 'gas\ncrisis', ha='center', va='bottom', fontsize=8, color='#6B6B6B')
    for i, (zn, rg) in enumerate(PAIRS):
        yy = len(PAIRS) - 1 - i
        m = main[(main.zone == zn) & (main.tech == rg)].set_index('scaler')
        axc.plot([m.loc['srmc', 'ratio'], m.loc['absolute', 'ratio']], [yy, yy], color='0.82', lw=1.0, zorder=1)
        axc.plot([m.loc[ALT, 'ratio'].min(), m.loc[ALT, 'ratio'].max()], [yy, yy], color=COL[rg], lw=2.4, alpha=0.35,
                 solid_capstyle='butt', zorder=2)
        # 95% interval on the log ratio, as in Table II: the delta interval r +/- h becomes r * exp(+/- h / r)
        r_mp, half = m.loc['mp', 'ratio'], (m.loc['mp', 'ratio_hi'] - m.loc['mp', 'ratio_lo']) / (2 * m.loc['mp', 'ratio'])
        axc.plot([r_mp * np.exp(-half), r_mp * np.exp(half)], [yy - 0.2, yy - 0.2], color=COL[rg], lw=0.9, zorder=3)
        axc.plot(m.loc['absolute', 'ratio'], yy, marker=MK[rg], color=COL[rg], ms=5.5, ls='none', zorder=4)
        axc.plot(m.loc['mp', 'ratio'], yy - 0.2, marker=MK[rg], mfc='white', mec=COL[rg], mew=1.2, ms=5.5, ls='none', zorder=4)
        axc.plot(m.loc['srmc', 'ratio'], yy + 0.2, marker='D', mfc='white', mec='#333333', mew=1.0, ms=4.2, ls='none', zorder=4)
    axc.set_xscale('log')
    axc.axvline(1, color='#6B6B6B', lw=0.8, ls='--', zorder=0)
    axc.set_xticks([1, 2, 4, 6])
    axc.set_xticklabels(['1', '2', '4', '6'])
    axc.minorticks_off()
    axc.set_xlim(0.8, 8)
    axc.set_yticks(range(len(PAIRS)))
    axc.set_yticklabels([SHORT[p] for p in PAIRS][::-1])
    axc.set_ylim(-0.55, len(PAIRS) + 1.55)
    axc.set_xlabel('Ratio, 2021-25 to 2015-19 (log scale)')
    axc.set_title('Most of the rise disappears once\nprices are scaled', loc='left')
    axc.legend(handles=[Line2D([], [], marker='o', color='#555555', ls='none', ms=5, label='€/MWh per GW'),
                        Line2D([], [], marker='o', mfc='white', mec='#555555', mew=1.2, color='#555555', ls='-', lw=0.9, ms=5,
                               label='% of month price, 95% CI'),
                        Line2D([], [], marker='D', mfc='white', mec='#333333', mew=1.0, color='#333333', ls='none', ms=4.2,
                               label='% of gas + carbon cost')],
               loc='upper right', ncol=1, handlelength=1.6, fontsize=8, borderaxespad=0.2)
    for ax, letter in ((axa, 'a'), (axb, 'b'), (axc, 'c')):
        panel_letter(ax, letter)
    return fig


def fig_supply_curve(sc, sl):
    import matplotlib.pyplot as plt
    pcol = {'2015-19': '#8a8a8a', '2022': '#6a3d9a', '2023-25': '#1b7f79'}
    pmk = {'2015-19': 'o', '2022': '^', '2023-25': 's'}
    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(3.5, 5.0), sharex=True, gridspec_kw=dict(hspace=0.42))
    for g in pcol:
        s = sc[sc.grp == g].sort_values('bin')
        ax1.plot(s.bin, s.raw, color=pcol[g], marker=pmk[g], ms=3, lw=1.2, label=g)
        ax2.plot(s.bin, s.rel, color=pcol[g], marker=pmk[g], ms=3, lw=1.2, label=g)
    for ax in (ax1, ax2):
        ax.axhline(0, color='#6B6B6B', lw=0.6, zorder=0)
        ax.set_xlim(-7, 76)
        ax.margins(y=0.05)
    ax2.set_xlabel('Residual load (GW)')
    ax1.set_ylabel('Mean price (€/MWh)')
    ax2.set_ylabel('Price (% of month mean)')
    ax1.set_title('In €/MWh the curve steepened (slope\n' + ' → '.join(f"{sl[g]['raw_mid']:.2f}" for g in pcol) + ' per GW)', loc='left')
    ax2.set_title('Scaled, its slope barely moved\n(' + ' → '.join(f"{sl[g]['rel_mid']:.2f}" for g in pcol) + '% per GW)', loc='left')
    ax1.legend(loc='upper left', handlelength=1.6)
    panel_letter(ax1, 'a')
    panel_letter(ax2, 'b')
    return fig


def fig_solar_position(dist, curv):
    import matplotlib.pyplot as plt
    from matplotlib.lines import Line2D
    pc = {'2015-19': '#8a8a8a', '2021-25': '#1b7f79'}
    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(3.5, 5.1), sharex=True, gridspec_kw=dict(hspace=0.42))
    for t in ('solar', 'wind'):
        for p, ls in (('2015-19', '--'), ('2021-25', '-')):
            v = dist[dist.per2 == p].sort_values('rbin')
            ax1.plot(v.rbin, v[t + '_share'], color=COL[t], ls=ls, lw=1.3, marker=MK[t], ms=2.8,
                     mfc='white' if p == '2015-19' else COL[t])
    ax1.set_ylabel('Share of output (% per 5 GW)')
    ax1.set_title('Solar output moved to low residual load', loc='left')
    ax1.legend(handles=[Line2D([], [], color=COL['solar'], marker='s', ms=3, label='Solar'),
                        Line2D([], [], color=COL['wind'], marker='o', ms=3, label='Wind'),
                        Line2D([], [], color='#555555', ls='--', label='2015-19'), Line2D([], [], color='#555555', ls='-', label='2021-25')],
               loc='upper left', ncol=2, handlelength=1.8, columnspacing=0.8, fontsize=8, borderaxespad=0.1)
    ax1.set_ylim(-0.8, 28)
    for p in ('2015-19', '2021-25'):
        v = curv[curv.period == p]
        xs = np.r_[v.r_lo.to_numpy(), v.r_hi.to_numpy()[-1]]
        s = np.r_[v.slope.to_numpy(), v.slope.to_numpy()[-1]]
        se = np.r_[v.se.to_numpy(), v.se.to_numpy()[-1]]
        ax2.fill_between(xs, s - 1.96 * se, s + 1.96 * se, step='post', color=pc[p], alpha=0.18, lw=0)
        ax2.step(xs, s, where='post', color=pc[p], lw=1.4, label=p)
    ax2.set_ylim(-1.0, 24)
    ax2.set_xlim(-10, 80)
    ax2.set_ylabel('Curve slope (% of mean per GW)')
    ax2.set_xlabel('Residual load (GW)')
    ax2.set_title('The scaled curve is steep at both ends;\nbelow 35 GW it got flatter', loc='left')
    ax2.legend(loc='upper center', ncol=2, handlelength=1.6, fontsize=8)
    panel_letter(ax1, 'a')
    panel_letter(ax2, 'b')
    return fig


# ----------------------------------------------------------------------------------------------
# numbers quoted in the paper
# ----------------------------------------------------------------------------------------------
def paper_numbers(R):
    out = []

    def add(key, value, shown, note=''):
        out.append(dict(key=key, value=value, shown=shown, note=note))

    c = R['counts']
    for k, v in c.items():
        add(f'sample.{k}', v, f'{v:,}', 'zone-hours of the four zones, 2015-25')
    for _, r in R['table1'].iterrows():
        add(f'sample.hours.{r.zone}', r.hours, f'{r.hours:,}', 'Table I: hours with a price')
        add(f'sample.hours_regression.{r.zone}', r.hours_regression, f'{r.hours_regression:,}', 'hours with all regressors')
    add('sample.hours_regression.total', int(R['table1'].hours_regression.sum()), f"{int(R['table1'].hours_regression.sum()):,}", '')
    for z, n in R['months_below_10'].items():
        add(f'sample.months_mp_below_10.{z}', n, str(n), 'months dropped when scaling by the month mean')
    fy = R['fuel'].groupby('local_year')[['srmc', 'co2', 'gas_eur']].mean()
    for y, r in fy.iterrows():
        add(f'fuel.srmc.{y}', r.srmc, f'{r.srmc:.0f}', 'gas-plant fuel + carbon cost, EUR/MWh, yearly mean')
        add(f'fuel.co2.{y}', r.co2, f'{r.co2:.0f}', 'EU ETS price, EUR/t, yearly mean')
    m = R['main'].set_index(['zone', 'tech', 'scaler']).sort_index()
    for z, t in PAIRS:
        a = m.loc[(z, t, 'absolute')]
        add(f'abs.{z}.{t}', a.ratio, f'{a.pre:.2f} -> {a.post:.2f} ({a.ratio:.2f}x)', 'EUR/MWh per GW, pre -> post')
        for sc in ALT:
            r = m.loc[(z, t, sc)]
            p = '<0.001' if r.p_equal < 0.001 else f'{r.p_equal:.3f}' if r.p_equal < 0.01 else f'{r.p_equal:.2f}'
            add(f'scaled.{sc}.{z}.{t}', r.ratio, f'{r.pre:.2f} ({r.se_pre:.2f}) -> {r.post:.2f} ({r.se_post:.2f}); '
                f'{r.ratio:.2f} ({r.ratio_lo:.2f}-{r.ratio_hi:.2f}), p {p}; share {r.share:.0f}% ({r.share_lo:.0f}-{r.share_hi:.0f})',
                SCALERS[sc])
        v = m.loc[(z, t)].loc[ALT].ratio
        add(f'scaled.range6.{z}.{t}', v.max() - v.min(), f'{v.min():.2f}-{v.max():.2f}', 'range over six scalers')
    for lab, tab in (('forecast', R['forecasts']), ('post2325', R['post2325'])):
        tb = tab.set_index(['zone', 'tech', 'scaler']).sort_index()
        for z, t in PAIRS:
            for sc in ('mp', 'srmc'):
                r = tb.loc[(z, t, sc)]
                add(f'{lab}.{sc}.{z}.{t}', r.ratio, f"{r.ratio:.2f}{'*' if r.p_equal < 0.05 else ''} (p {r.p_equal:.3f}); share {r.share:.0f}%", '')
    yr = R['yearly']
    for z, t in PAIRS:
        for kind in ('absolute', 'mp', 'srmc'):
            v = yr[(yr.zone == z) & (yr.tech == t) & (yr.kind == kind)].set_index('year').slope.abs()
            add(f'yearly.{kind}.{z}.{t}', np.nan, ', '.join(f'{y}: {s:.2f}' for y, s in v.items()), 'minus slope, by year')
    for g, v in R['supply_slopes'].items():
        add(f'fig2.{g}', v['rel_mid'], f"raw {v['raw_mid']:.2f}, scaled {v['rel_mid']:.2f}, scaled below 20 GW {v['rel_low']:.2f} "
            f"({v['hours_below_20']:,} hours)", 'Fig. 2 slopes')
    for (t, p), v in R['weighted_resid'].items():
        add(f'resid.weighted.{t}.{p}', v, f'{v:.1f}', 'output-weighted mean residual load, GW')
    dist = R['dist']
    for p in ('2015-19', '2021-25'):
        g = dist[dist.per2 == p]
        for t in ('solar', 'wind'):
            v = g[g.rbin < 20][t + '_share'].sum()
            add(f'share_below_20gw.{t}.{p}', v, f'{v:.1f}%', 'share of output in hours with residual load below 20 GW')
    for y, r in R['mech_de'].iterrows():
        add(f'mech.de.{y}', r.solar_share_low_pct, f"solar {r.solar_share_low_pct:.1f}%, wind {r.wind_share_low_pct:.1f}%, "
            f"low hours {int(r.hours_low)}, negative hours {int(r.hours_negative)}, negative at 20-30% {r.neg_share_at_rshare_20_30_pct:.1f}%",
            'Germany, residual load below 20% of load')
    dk = R['mech_dk']
    add('mech.dk.wind_low_2015_19', np.nan, f"{dk.loc[2015:2019, 'wind_share_low_pct'].min():.0f}-{dk.loc[2015:2019, 'wind_share_low_pct'].max():.0f}%", '')
    add('mech.dk.wind_low_2021_25', np.nan, f"{dk.loc[2021:2025, 'wind_share_low_pct'].min():.0f}-{dk.loc[2021:2025, 'wind_share_low_pct'].max():.0f}%", '')
    dec = R['decomp']
    for _, r in dec[(dec.zone == 'DE') & (dec.post == '2021-25')].iterrows():
        add(f'decomp.{r.tech}.{r.scaler}', r.total, f'{r.m_pre:.2f} -> {r.m_post:.2f}: {r.total:+.2f} ({100 * r.total / r.m_pre:+.0f}%) = '
            f"position {r.position:+.2f} ({100 * r.position / r.m_pre:+.0f}%) + shape {r['shape']:+.2f} ({100 * r['shape'] / r.m_pre:+.0f}%); "
            f'cover {100 * r.cover:.1f}%', 'Table III(B)')
    sens = R['knot_sens']
    v = sens[(sens.tech == 'solar') & (sens.scaler == 'mp')]
    add('decomp.knots.solar.mp', np.nan, f'step {v.step_gw.min():.1f}-{v.step_gw.max():.1f} GW: position {v.position.min():.2f}-{v.position.max():.2f}', '')
    cv = R['curve']
    for p in ('2015-19', '2021-25'):
        r = cv[(cv.period == p) & (cv.r_lo.round(2) == 26.65)]
        if len(r):
            add(f'curve.27_31.{p}', r.slope.iloc[0], f'{r.slope.iloc[0]:.2f}', 'scaled curve slope at 26.6-31.1 GW, % per GW')
    add('curve.pre.lowest_knot_range', cv[cv.period == '2015-19'].r_lo.min(), f"{cv[cv.period == '2015-19'].r_lo.min():.1f}", 'GW')
    nb = R['neighbours']
    for _, r in nb.iterrows():
        add(f"neigh.{r.zone}.{r.output}.{r.scaler}.{r.model.strip()}", r.ratio, f'{r.ratio:.2f}' + (f' (p {r.p_equal:.3f})' if pd.notna(r.p_equal) else ''), '')
    te = R['total_effect']
    for _, r in te.iterrows():
        add(f'te.{r.zone}.{r.tech}', r.ratio, f'{r.TE_pre:.1f} -> {r.TE_post:.1f} ({r.ratio:.2f}x): price {r.price_pct:.0f}%, output '
            f'{r.output_pct:.0f}%, slope {r.slope_pct:.0f}%, co-movement {r.comove_pct:.0f}%; output x{r.X_post / r.X_pre:.2f}', 'Table III(A)')
    de = te[te.zone == 'DE']
    add('te.DE.wind_plus_solar', np.nan, f'{de.TE_pre.sum():.1f} -> {de.TE_post.sum():.1f}', 'EUR/MWh, sum of wind and solar')
    for _, r in R['holdout'].iterrows():
        add(f'holdout.{r.zone}.{r.tech}', r.abs_ratio, f'price x{r.price_ratio:.2f}, EUR slope x{r.abs_ratio:.2f}; month-price scaled '
            f'{abs(r.mp_2026):.2f} vs {abs(r.mp_2023_25):.2f} ({100 * (abs(r.mp_2026) / abs(r.mp_2023_25) - 1):+.0f}%), 2015-25 range '
            f'{r.mp_min_2015_25:.2f}-{r.mp_max_2015_25:.2f}; fuel-cost scaled {abs(r.srmc_2026):.2f} vs {abs(r.srmc_2023_25):.2f}', '')
    for _, r in R['keeley'].iterrows():
        add(f'keeley.{r.model}.{r.regressor}', r.slope, f'{r.slope:.2f}', f'n {r.n:,}')
    lg = R['lags']
    sc_se = lg[lg.scaler != 'absolute'][['se_pre', 'se_post']]
    add('lags.scaled_se_range', np.nan, f'{sc_se.min().min():.3f}-{sc_se.max().max():.3f}', 'Germany, 24-336 lags')
    for sc in ('mp', 'srmc'):
        v = lg[(lg.scaler == sc) & (lg.tech == 'wind')].p_equal
        add(f'lags.DE.wind.p.{sc}', v.min(), f'{v.min():.3f}-{v.max():.3f}', 'equality test across lag lengths')
    return pd.DataFrame(out)


def draw_figures(fdir, yearly, main, bins, slopes, dist, curve):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    figure_style()
    for name, make in (('fig1_merit_order_scaled.png', lambda: fig_merit_order(yearly, main)),
                       ('fig2_supply_curve_germany.png', lambda: fig_supply_curve(bins, slopes)),
                       ('fig3_solar_position_on_curve.png', lambda: fig_solar_position(dist, curve))):
        fig = make()
        fig.savefig(fdir / name)
        plt.close(fig)


def check_report(path, main):
    rep = pd.read_csv(path)
    rep = rep[rep.model.eq('B_period')]
    m = main[main.scaler == 'absolute']
    diffs = []
    for _, r in m.iterrows():
        for lab, col in (('pre', 'pre'), ('post', 'post')):
            hit = rep[(rep.zone == r.zone) & (rep.regressor == r.tech) & rep.period.str.startswith(lab)]
            if len(hit):
                diffs.append(abs(hit.slope_eur_mwh_per_gw.iloc[0] - r[col]))
    return max(diffs) if diffs else np.nan, len(diffs)


# ----------------------------------------------------------------------------------------------
def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    ap.add_argument('--frozen', required=True, type=Path)
    ap.add_argument('--gas', required=True, type=Path)
    ap.add_argument('--icap', required=True, type=Path, nargs='+')
    ap.add_argument('--report-effects', type=Path)
    ap.add_argument('--out', type=Path)
    ap.add_argument('--figures-only', action='store_true', help='redraw the figures from tables already in --out/tables_v2')
    a = ap.parse_args(argv)
    out = a.out or a.frozen.resolve().parent
    tdir, fdir = out / 'tables_v2', out / 'figures_v2'
    tdir.mkdir(parents=True, exist_ok=True)
    fdir.mkdir(parents=True, exist_ok=True)
    if a.figures_only:
        sc = pd.read_csv(tdir / 'supply_curve_germany_bins.csv')
        draw_figures(fdir, pd.read_csv(tdir / 'yearly_slopes.csv'), pd.read_csv(tdir / 'main_prepost_all_scalers.csv'), sc,
                     supply_slopes(sc), pd.read_csv(tdir / 'germany_output_by_residual_load.csv'),
                     pd.read_csv(tdir / 'germany_supply_curve_slopes.csv'))
        log(f'figures redrawn in {fdir}')
        return None

    log('loading data')
    h, counts = load_frozen(a.frozen)
    fuel = load_fuel(a.gas, a.icap)
    s = build_sample(h, fuel)
    s25 = s[s.local_year <= 2025]
    medload = s25.groupby('zone_id').load.median().to_dict()
    mm = s25[s25.zone_id.isin(ZONES)].groupby(['zone_id', 'local_year', 'local_month']).price.mean()
    months_below_10 = mm[mm < 10].groupby(level=0).size().to_dict()
    log(f"sample: {counts}; fuel months {len(fuel)}")

    R = dict(counts=counts, fuel=fuel, months_below_10=months_below_10)
    log('main pre/post estimates (euro and six scalings)')
    R['main'] = run_main(s25)
    R['main'].to_csv(tdir / 'main_prepost_all_scalers.csv', index=False)
    if a.report_effects:
        dmax, n = check_report(a.report_effects, R['main'])
        log(f'report check: largest difference in {n} euro slopes = {dmax:.2e} EUR/MWh per GW')
    log('year-by-year slopes')
    R['yearly'] = run_yearly(s)
    R['yearly'].to_csv(tdir / 'yearly_slopes.csv', index=False)
    log('day-ahead forecasts')
    R['forecasts'] = run_forecasts(s25)
    R['forecasts'].to_csv(tdir / 'robustness_forecasts.csv', index=False)
    log('Newey-West lag lengths')
    R['lags'] = run_hac_lags(s25)
    R['lags'].to_csv(tdir / 'robustness_hac_lags_DE.csv', index=False)
    log('neighbour controls')
    R['neighbours'] = run_neighbours(s25)
    R['neighbours'].to_csv(tdir / 'robustness_neighbour_controls.csv', index=False)
    log('supply-curve position/shape split')
    R['decomp'] = pd.DataFrame([curve_decomp(s25, z, t, sc, medload, post=post) for z, t in PAIRS for sc in ('mp', 'srmc')
                                for post in (range(2021, 2026), range(2023, 2026))])
    R['decomp'].to_csv(tdir / 'curve_position_shape_decomposition.csv', index=False)
    R['knot_sens'] = pd.DataFrame([curve_decomp(s25, 'DE', t, sc, medload, frac=f) for t in ('solar', 'wind') for sc in ('mp', 'srmc')
                                   for f in (0.04, 0.06, 0.08, 0.12)])
    R['knot_sens'].to_csv(tdir / 'curve_decomposition_knot_sensitivity_DE.csv', index=False)
    log('mechanism statistics, Table I, total effect, 2026, Keeley check, 2023-25 window')
    R['mech_de'] = low_share_by_year(s, 'DE', ('solar', 'wind'))
    R['mech_de'].to_csv(tdir / 'germany_low_residual_load_hours.csv')
    R['mech_dk'] = low_share_by_year(s, 'DK_1', ('wind',))
    R['mech_dk'].to_csv(tdir / 'denmark_west_low_residual_load_hours.csv')
    R['table1'] = table_one(s25)
    R['table1'].to_csv(tdir / 'table_sample_summary.csv', index=False)
    R['total_effect'] = run_total_effect(s25, R['main'])
    R['total_effect'].to_csv(tdir / 'decomposition_total_effect.csv', index=False)
    R['holdout'] = run_holdout(R['yearly'], s)
    R['holdout'].to_csv(tdir / 'holdout_2026.csv', index=False)
    R['keeley'] = run_keeley(s)
    R['keeley'].to_csv(tdir / 'keeley_overlap_check.csv', index=False)
    R['post2325'] = run_post_2023_25(s25)
    R['post2325'].to_csv(tdir / 'robustness_post_2023_25.csv', index=False)
    log('German supply curve and output by residual load')
    R['curve'], R['dist'], R['weighted_resid'] = run_curve_de(s25, medload)
    R['curve'].to_csv(tdir / 'germany_supply_curve_slopes.csv', index=False)
    R['dist'].to_csv(tdir / 'germany_output_by_residual_load.csv', index=False)
    R['supply_bins'], R['supply_slopes'] = run_supply_bins(s25)
    R['supply_bins'].to_csv(tdir / 'supply_curve_germany_bins.csv', index=False)
    fuel.to_csv(tdir / 'monthly_fuel_cost.csv', index=False)
    pn = paper_numbers(R)
    pn.to_csv(tdir / 'paper_numbers.csv', index=False)

    log('figures')
    draw_figures(fdir, R['yearly'], R['main'], R['supply_bins'], R['supply_slopes'], R['dist'], R['curve'])
    log(f'done: {len(list(tdir.glob("*.csv")))} tables in {tdir}, 3 figures in {fdir}')
    return R


if __name__ == '__main__':
    main()
