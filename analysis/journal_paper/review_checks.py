"""Extra checks added after the internal review of the paper draft (December 2026).

Uses the data handling and estimators of paper_analysis.py (passed in as `pa`) and adds:
  1. specification checks: hour-by-period and hour-by-season-by-period fixed effects, errors clustered by month,
     and a pre-period that starts in October 2018 (one German price zone and the TTF-based IMF gas price throughout);
  2. a direct test of proportionality: does the scaled slope move with the monthly price level?
  3. 95% intervals for the position and shape terms of the supply-curve split, and the position term in euros;
  4. the 2026 holdout year as a prediction test;
  5. two descriptive checks used to read 2 and 3: the month price of the hours where the output falls, and how the
     month price moves with output within a year.

Run from a Python session:  rc.setup(pa, frozen_csv, fuel_csv) and then the run_* functions.
"""
import numpy as np
import pandas as pd
from scipy import stats

pa = None                                                   # set by setup()


def setup(module, frozen_csv, fuel_csv):
    """Load the frozen export and the saved monthly fuel-cost series exactly as the paper's script uses them."""
    global pa
    pa = module
    h, counts = pa.load_frozen(frozen_csv)
    fuel = pd.read_csv(fuel_csv)[['local_year', 'local_month', 'gas_eur', 'co2', 'srmc']]
    return pa.build_sample(h, fuel), counts


# ------------------------------------------------------------------------------------------------
# estimation with a choice of fixed effects and of covariance
# ------------------------------------------------------------------------------------------------
def fe_matrix(df, kind='base'):
    """Month-by-year and weekday effects plus hour effects: common ('base'), by period, or by season and period.

    Hour dummies are built within each period (or period-season cell) with hour 0 left out, so the design stays of full
    rank: the period and season levels are already absorbed by the month-by-year effects.
    """
    parts = [pd.get_dummies(df.local_year * 100 + df.local_month, prefix='my', drop_first=True),
             pd.get_dummies(df.local_weekday, prefix='wd', drop_first=True)]
    if kind == 'base':
        parts.append(pd.get_dummies(df.local_hour, prefix='h', drop_first=True))
    else:
        cell = df['_per'].astype(str)
        if kind == 'hour_season_period':
            cell = cell + '_s' + ((df.local_month % 12) // 3).astype(str)
        hrs = pd.get_dummies(df.local_hour, prefix='h').drop(columns='h_0')
        for c in pd.unique(cell):
            m = (cell == c).to_numpy()[:, None]
            parts.append(pd.DataFrame(hrs.to_numpy() * m, columns=[f'{c}_{h}' for h in hrs.columns], index=df.index))
    f = np.column_stack([np.ones(len(df)), pd.concat(parts, axis=1).to_numpy(dtype=float)])
    return f


def ols_x(df, x, idx, ys, fe_kind='base', lags=168, cluster=None):
    """OLS of the outcomes `ys` on regressors `x` (n x p) after partialling out the fixed effects.

    Covariance: Newey-West (Bartlett, `lags` hours, scores on the full hourly clock) or, with `cluster`, clustered by
    the given group labels (for example the month), with the usual G/(G-1) factor.
    """
    q, r = np.linalg.qr(fe_matrix(df, fe_kind))
    dg = np.abs(np.diag(r))
    if dg.min() < 1e-9 * dg.max():
        raise ValueError('fixed-effect design is rank deficient')
    y = np.column_stack([df[c].to_numpy(dtype=float) for c in ys])
    mm = np.column_stack([y, x])
    mm = mm - q @ (q.T @ mm)
    yt, xt = mm[:, :len(ys)], mm[:, len(ys):]
    xtx_inv = np.linalg.inv(xt.T @ xt)
    b = xtx_inv @ xt.T @ yt
    e = yt - xt @ b
    sc = np.column_stack([xt * e[:, [j]] for j in range(len(ys))])
    if cluster is None:
        om = pa.hac_omega(sc, df.t.to_numpy(), lags)
    else:
        g = pd.factorize(pd.Series(cluster))[0]
        sums = np.zeros((g.max() + 1, sc.shape[1]))
        np.add.at(sums, g, sc)
        ng = g.max() + 1
        om = sums.T @ sums * ng / (ng - 1)
    bi = np.kron(np.eye(len(ys)), xtx_inv)
    return dict(beta=pd.DataFrame(b, index=idx, columns=ys), V=bi @ om @ bi, idx=idx, ys=ys, n=len(df))


def scaled_frame(d, scaler):
    d = d[d[scaler].notna()]
    if scaler in pa.PRICE_SCALERS:
        d = d[d[scaler] >= 10]
    d = d.sort_values('t').reset_index(drop=True).copy()
    d['p_s'] = 100 * d.price / d[scaler]
    return d


def prepost_spec(d, z, scaler=None, fe_kind='base', cluster=False):
    """The paper's pre/2020/post model with other fixed effects or month-clustered errors."""
    if scaler is None:
        d, ys = d.sort_values('t').reset_index(drop=True).copy(), ['price']
    else:
        d, ys = scaled_frame(d, scaler), ['price', 'p_s']
    d['_per'] = d.local_year.map(pa.per).to_numpy()
    x, idx = pa.design(d, pa.REGS[z], d['_per'])
    cl = (d.local_year * 100 + d.local_month).to_numpy() if cluster else None
    return ols_x(d, x, idx, ys, fe_kind, 168, cl)


SPECS = {'hour_by_period': dict(fe_kind='hour_period'),
         'hour_by_season_period': dict(fe_kind='hour_season_period'),
         'month_clusters': dict(cluster=True),
         'pre_from_2018_10': dict(start=201810)}


def run_spec_checks(s25, specs=SPECS):
    rows = []
    for z in pa.ZONES:
        d0 = pa.zone_data(s25, z)
        for name, kw in specs.items():
            d = d0[(d0.local_year * 100 + d0.local_month) >= kw['start']] if 'start' in kw else d0
            kk = {k: v for k, v in kw.items() if k != 'start'}
            ra = prepost_spec(d, z, None, **kk)
            for _, tech in [p for p in pa.PAIRS if p[0] == z]:
                rows.append(dict(spec=name, zone=z, tech=tech, scaler='absolute', n=ra['n'], **pa.summarize(ra, tech, 'price')))
            for sc in ('mp', 'srmc'):
                rs = prepost_spec(d, z, sc, **kk)
                for _, tech in [p for p in pa.PAIRS if p[0] == z]:
                    rows.append(dict(spec=name, zone=z, tech=tech, scaler=sc, n=rs['n'], **pa.summarize(rs, tech, 'p_s'),
                                     **pa.share(rs, tech)))
    return pd.DataFrame(rows)


# ------------------------------------------------------------------------------------------------
# proportionality: does the scaled slope depend on the monthly price level?
# ------------------------------------------------------------------------------------------------
def run_proportionality(s25):
    """Scaled price on output x period (pooled) or x year (within-year), plus output x deviation of ln(scaler).

    If the effect in euros is proportional to the level, the interaction c is zero. The implied elasticity of the euro
    effect with respect to the level is e = 1 + c / b, with b the scaled slope at the mean level (for the within-year
    variant, the average of the yearly slopes). 2020 is included, so all 132 months enter.
    """
    rows = []
    for z in pa.ZONES:
        d0 = pa.zone_data(s25, z)
        regs = pa.REGS[z]
        for sc in ('mp', 'srmc'):
            d = scaled_frame(d0, sc)
            lns = np.log(d[sc].to_numpy())
            for variant in ('pooled', 'within_year'):
                if variant == 'pooled':
                    dev, per = lns - lns.mean(), pd.Series(['all'] * len(d))
                else:
                    dev = lns - pd.Series(lns).groupby(d.local_year.to_numpy()).transform('mean').to_numpy()
                    per = d.local_year.astype(str).reset_index(drop=True)
                x1, idx1 = pa.design(d, regs, per)
                x2 = np.column_stack([d[r].to_numpy() * dev for r in regs])
                idx = idx1.append(pd.MultiIndex.from_tuples([('lnS', r) for r in regs], names=idx1.names))
                res = ols_x(d, np.column_stack([x1, x2]), idx, ['p_s'])
                b, v = res['beta']['p_s'], res['V']
                for _, tech in [p for p in pa.PAIRS if p[0] == z]:
                    pos = list(idx)
                    ib = [pos.index(k) for k in idx1 if k[1] == tech]
                    ic = pos.index(('lnS', tech))
                    bbar = b.iloc[ib].mean()
                    c = b.iloc[ic]
                    g = np.zeros(len(pos))
                    g[ic] = 1 / bbar
                    g[ib] = -c / (bbar ** 2 * len(ib))
                    e = 1 + c / bbar
                    se_e = np.sqrt(g @ v @ g)
                    se_c = np.sqrt(v[ic, ic])
                    rows.append(dict(zone=z, tech=tech, scaler=sc, variant=variant, n=res['n'], slope_at_mean=bbar, c=c, se_c=se_c,
                                     p_c=2 * stats.norm.sf(abs(c / se_c)), elasticity=e, el_lo=e - 1.96 * se_e, el_hi=e + 1.96 * se_e))
    return pd.DataFrame(rows)


# ------------------------------------------------------------------------------------------------
# supply-curve split with intervals, and the position term in euros
# ------------------------------------------------------------------------------------------------
def curve_with_cov(dd, scaler, knots, lags=168):
    """Segment slopes of the piecewise-linear curve (scaled price on residual load, same fixed effects) and their
    full Newey-West covariance."""
    d = dd.sort_values('t').reset_index(drop=True).copy()
    d['ps'] = 100 * d.price / d[scaler]
    r = d.resid.to_numpy()
    basis = pd.DataFrame({'R': r, **{f'k{i}': np.clip(r - kn, 0, None) for i, kn in enumerate(knots)}})
    d = pd.concat([d, basis], axis=1)
    mm = pa.partial_fe(d, ['ps'] + list(basis.columns))
    y, x = mm[:, 0], mm[:, 1:]
    xtxi = np.linalg.inv(x.T @ x)
    c = xtxi @ x.T @ y
    e = y - x @ c
    v = xtxi @ pa.hac_omega(x * e[:, None], d.t.to_numpy(), lags) @ xtxi
    lt = np.tril(np.ones((len(c), len(c))))
    return lt @ c, lt @ v @ lt.T


def output_weights(curve, w_df, tech):
    """Share of a technology's output in each segment of a curve, counting only hours inside the curve's range."""
    sl, v, edges, lo, hi = curve
    r, w = w_df.resid.to_numpy(), w_df[tech].to_numpy()
    keep = (r >= lo) & (r <= hi) & (w > 0)
    seg = pa.seg_of(r[keep], edges)
    a = np.bincount(seg, weights=w[keep], minlength=len(sl))
    return a / a.sum()


def decomp_with_ci(s, medload, z='DE', tech='solar', scaler='mp', pre=range(2015, 2020), post=range(2021, 2026), frac=0.08):
    step = frac * medload[z]
    d = pa.zone_data(s, z)
    d = d[d.resid.notna() & d[scaler].notna() & (d[scaler] >= 10)]
    dp, dq = d[d.local_year.isin(pre)], d[d.local_year.isin(post)]
    cur = {}
    for lab, dd in (('pre', dp), ('post', dq)):
        kn, lo, hi = pa.knots_for(dd, step)
        sl, v = curve_with_cov(dd, scaler, kn)
        cur[lab] = (sl, v, np.r_[-np.inf, kn, np.inf], lo, hi)
    a00, a10, a11 = output_weights(cur['pre'], dp, tech), output_weights(cur['post'], dp, tech), output_weights(cur['post'], dq, tech)
    s0, v0, s1, v1 = cur['pre'][0], cur['pre'][1], cur['post'][0], cur['post'][1]
    g_pre, g_post, g_mix = a00 @ s0, a11 @ s1, a10 @ s1
    pos, shp, tot = g_post - g_mix, g_mix - g_pre, g_post - g_pre
    se_pos = np.sqrt((a11 - a10) @ v1 @ (a11 - a10))
    se_shp = np.sqrt(a10 @ v1 @ a10 + a00 @ v0 @ a00)
    se_tot = np.sqrt(a11 @ v1 @ a11 + a00 @ v0 @ a00)
    return dict(zone=z, tech=tech, scaler=scaler, G_pre=g_pre, G_post=g_post, total=tot, total_lo=tot - 1.96 * se_tot,
                total_hi=tot + 1.96 * se_tot, position=pos, position_lo=pos - 1.96 * se_pos, position_hi=pos + 1.96 * se_pos,
                shape=shp, shape_lo=shp - 1.96 * se_shp, shape_hi=shp + 1.96 * se_shp)


def euro_position(s, medload, z='DE', tech='solar', pre=range(2015, 2020), post=range(2021, 2026), frac=0.08):
    """Position term on the 2021-25 curve fitted in euros (no scaling): how much steeper, in EUR/MWh per GW, the hours
    in which the technology produced in 2021-25 are than those of 2015-19, at 2021-25 prices."""
    d = pa.zone_data(s, z)
    d = d[d.resid.notna() & d.mp.notna() & (d.mp >= 10)].copy()
    d['_one'] = 100.0
    dp, dq = d[d.local_year.isin(pre)], d[d.local_year.isin(post)]
    kn, lo, hi = pa.knots_for(dq, frac * medload[z])
    sl, v = curve_with_cov(dq, '_one', kn)
    cur = (sl, v, np.r_[-np.inf, kn, np.inf], lo, hi)
    a10, a11 = output_weights(cur, dp, tech), output_weights(cur, dq, tech)
    pos = (a11 - a10) @ sl
    se = np.sqrt((a11 - a10) @ v @ (a11 - a10))
    return dict(zone=z, tech=tech, G_eur_old_hours=a10 @ sl, G_eur_new_hours=a11 @ sl, position_eur=pos,
                position_eur_lo=pos - 1.96 * se, position_eur_hi=pos + 1.96 * se, position_pct=100 * pos / (a10 @ sl))


# ------------------------------------------------------------------------------------------------
# 2026 as a prediction test
# ------------------------------------------------------------------------------------------------
def run_holdout_test(yearly, holdout):
    """Compare each 2026 slope with the mean of 2023-25, in scaled terms, and the 2026 euro slope with the value the
    2023-25 scaled slope predicts at the 2026 mean price (yearly estimates treated as independent)."""
    rows = []
    for _, h in holdout.iterrows():
        z, tech = h.zone, h.tech
        out = dict(zone=z, tech=tech)
        for kind in ('mp', 'srmc'):
            y = yearly[(yearly.zone == z) & (yearly.tech == tech) & (yearly.kind == kind)].set_index('year')
            m = -y.loc[[2023, 2024, 2025], 'slope'].mean()
            vm = (y.loc[[2023, 2024, 2025], 'se'] ** 2).sum() / 9
            b26, se26 = -y.loc[2026, 'slope'], y.loc[2026, 'se']
            zst = (b26 - m) / np.sqrt(se26 ** 2 + vm)
            out.update({f'{kind}_2023_25': m, f'{kind}_2026': b26, f'{kind}_z': zst, f'{kind}_p': 2 * stats.norm.sf(abs(zst))})
            if kind == 'mp':
                ya = yearly[(yearly.zone == z) & (yearly.tech == tech) & (yearly.kind == 'absolute')].set_index('year')
                pred, se_pred = m * h.price_2026 / 100, np.sqrt(vm) * h.price_2026 / 100
                act, se_act = -ya.loc[2026, 'slope'], ya.loc[2026, 'se']
                ze = (act - pred) / np.sqrt(se_act ** 2 + se_pred ** 2)
                out.update(eur_pred=pred, eur_pred_lo=pred - 1.96 * se_pred, eur_pred_hi=pred + 1.96 * se_pred, eur_actual=act,
                           eur_actual_lo=act - 1.96 * se_act, eur_actual_hi=act + 1.96 * se_act, eur_z=ze, eur_p=2 * stats.norm.sf(abs(ze)))
        rows.append(out)
    return pd.DataFrame(rows)


# ------------------------------------------------------------------------------------------------
# descriptive checks behind the reading of the position term and of the within-year elasticity
# ------------------------------------------------------------------------------------------------
def price_mix(s, medload, z='DE', tech='solar', pre=range(2015, 2020), post=range(2021, 2026), frac=0.08):
    """Mean month price of the post-period hours in each segment of the post-period curve, averaged with the
    technology's output shares by segment in the pre period (old hours) and in the post period (new hours)."""
    d = pa.zone_data(s, z)
    d = d[d.resid.notna() & d.mp.notna() & (d.mp >= 10)]
    dp, dq = d[d.local_year.isin(pre)], d[d.local_year.isin(post)]
    kn, lo, hi = pa.knots_for(dq, frac * medload[z])
    edges = np.r_[-np.inf, kn, np.inf]
    curve = (np.zeros(len(kn) + 1), None, edges, lo, hi)
    a10, a11 = output_weights(curve, dp, tech), output_weights(curve, dq, tech)
    r = dq.resid.to_numpy()
    keep = (r >= lo) & (r <= hi)
    seg = pa.seg_of(r[keep], edges)
    sbar = pd.Series(dq.mp.to_numpy()[keep]).groupby(seg).mean().reindex(range(len(kn) + 1)).to_numpy()
    ok = ~np.isnan(sbar)
    return dict(zone=z, tech=tech, post=f'{min(post)}-{max(post)}', price_old_hours=(a10[ok] @ sbar[ok]) / a10[ok].sum(),
                price_new_hours=(a11[ok] @ sbar[ok]) / a11[ok].sum())


def within_year_corr(s, z='DE'):
    """Correlation, across months, of the deviation of ln(scaler) from its year mean with the deviation of mean
    output (and load) from its year mean."""
    d = pa.zone_data(s, z)
    techs = [r for r in pa.REGS[z]]
    m = d.groupby(['local_year', 'local_month']).agg(mp=('mp', 'first'), srmc=('srmc', 'first'),
                                                       **{r: (r, 'mean') for r in techs}).reset_index()
    rows = []
    for sc in ('mp', 'srmc'):
        mm = m[m[sc].notna() & (m[sc] >= 10)] if sc == 'mp' else m[m[sc].notna()]
        lns = np.log(mm[sc])
        dev = lns - lns.groupby(mm.local_year).transform('mean')
        for r in techs:
            dv = mm[r] - mm[r].groupby(mm.local_year).transform('mean')
            rows.append(dict(zone=z, scaler=sc, regressor=r, months=len(mm), corr=np.corrcoef(dev, dv)[0, 1]))
    return pd.DataFrame(rows)


def run_position_checks(s, medload, z='DE'):
    """The split and the euro position term with the post curve fitted on 2021-25 and on 2023-25, and the price mix."""
    dec, eur, mix = [], [], []
    for post in (range(2021, 2026), range(2023, 2026)):
        lab = f'{min(post)}-{max(post)}'
        for tech in ('solar', 'wind'):
            for sc in ('mp', 'srmc'):
                dec.append(dict(post=lab, **decomp_with_ci(s, medload, z, tech, sc, post=post)))
            eur.append(dict(post=lab, **euro_position(s, medload, z, tech, post=post)))
            mix.append(price_mix(s, medload, z, tech, post=post))
    return pd.DataFrame(dec), pd.DataFrame(eur), pd.DataFrame(mix)
