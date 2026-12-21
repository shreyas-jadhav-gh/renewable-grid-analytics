"""Extra checks added after the internal review of the paper draft (December 2026).

Uses the data handling and estimators of paper_analysis.py (passed in as `pa`) and adds:
  1. specification checks: hour-by-period and hour-by-season-by-period fixed effects, errors clustered by month,
     and a pre-period that starts in October 2018 (one German price zone and the TTF-based IMF gas price throughout);
  2. a direct test of proportionality: does the scaled slope move with the monthly price level?
  3. 95% intervals for the position and shape terms of the supply-curve split, and the position term in euros;
  4. the 2026 holdout year as a prediction test;
  5. two descriptive checks used to read 2 and 3: the month price of the hours where the output falls, and how the
     month price moves with output within a year;
  6. checks added after the reviews of draft v4: a coal-plant cost scaler, load's own scaled ratio, public-holiday
     dummies, the flagged hours left out, a year-level comparison, 2026 against the same months of 2025, and the total
     effect read off the fitted supply curve instead of the straight line;
  7. checks added after the reviews of draft v5: one slope per month and a model of the monthly slopes that estimates the
     elasticity of the effect with respect to the level together with the change at a given level and position; the
     main model with month-by-year x hour effects (also for the position-shape split); the position term split by source;
     tests of year-to-year heterogeneity and of equivalence; carbon-only and South African coal scalers; the level each
     scaled slope implies; effects per percentage point of load; and value factors.

run_review_checks.py runs them all and writes their tables. From a Python session: rc.setup(pa, frozen_csv, fuel_csv), then
the functions below.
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
    rank: the period and season levels are already absorbed by the month-by-year effects. A kind ending in '+hol' adds a
    public-holiday dummy (column 'holiday', see add_holidays).
    """
    hol = kind.endswith('+hol')
    kind = kind.replace('+hol', '')
    parts = [pd.get_dummies(df.local_year * 100 + df.local_month, prefix='my', drop_first=True),
             pd.get_dummies(df.local_weekday, prefix='wd', drop_first=True)]
    if hol:
        parts.append(df[['holiday']].astype(float))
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


# ------------------------------------------------------------------------------------------------
# checks added after the reviews of draft v4
# ------------------------------------------------------------------------------------------------
COAL_MWH_PER_T = 12000 * 2204.62 / 1e6 * 0.293071   # Australian thermal coal, 12,000 Btu per lb: MWh of heat per tonne (7.75)
COAL_CO2 = 0.341         # t CO2 per MWh of coal heat (IPCC default for bituminous coal, 94.6 t per TJ)
COAL_EFF = 0.38          # efficiency of a coal plant; it cancels in every ratio
COUNTRY = {'DE': 'DE', 'DK_1': 'DK', 'IT_NORD': 'IT', 'NO_2': 'NO'}


def add_coal_cost(s, fuel_csv, imf_xlsx):
    """Coal-plant fuel and carbon cost per MWh of electricity, from the IMF price of Australian thermal coal (US$ per t,
    series PCOALAU of the IMF Primary Commodity Prices file), with the same monthly EUR/USD rate and carbon price as the
    gas-plant cost."""
    raw = pd.read_excel(imf_xlsx, header=None)
    codes = raw.iloc[0].tolist()
    d = raw.iloc[4:, [0, codes.index('PCOALAU')]].copy()
    d.columns = ['period', 'coal_usd_t']
    d = d[d.period.astype(str).str.match(r'^\d{4}M\d{1,2}$')].copy()
    d['local_year'] = d.period.str.slice(0, 4).astype(int)
    d['local_month'] = d.period.str.split('M').str[1].astype(int)
    d['coal_usd_t'] = pd.to_numeric(d.coal_usd_t, errors='coerce')
    f = pd.read_csv(fuel_csv)[['local_year', 'local_month', 'eurusd', 'co2']].merge(
        d[['local_year', 'local_month', 'coal_usd_t']], on=['local_year', 'local_month'], how='left')
    f['coal_eur'] = f.coal_usd_t / f.eurusd / COAL_MWH_PER_T          # EUR per MWh of coal heat
    f['coal'] = (f.coal_eur + COAL_CO2 * f.co2) / COAL_EFF            # EUR per MWh of electricity
    s = s.drop(columns=[c for c in ('coal_eur', 'coal') if c in s.columns])
    s = s.merge(f[['local_year', 'local_month', 'coal_eur', 'coal']], on=['local_year', 'local_month'], how='left')
    return s.sort_values(['zone_id', 't']).reset_index(drop=True), f


def add_holidays(s):
    """National public holidays of each zone's country (python package 'holidays'), on the local calendar date. All four
    zones keep Central European time, so one conversion serves them all."""
    import holidays
    local = pd.Series(s.hour.dt.tz_convert('Europe/Berlin').dt.date.to_numpy(), index=s.index)
    hol = pd.Series(False, index=s.index)
    for z, c in COUNTRY.items():
        days = {k for k, v in holidays.country_holidays(c, years=range(2015, 2027)).items() if 'sunday' not in v.lower() and 'søndag' not in v.lower()}
        m = s.zone_id == z
        hol[m] = local[m].isin(days)
    s = s.copy()
    s['holiday'] = hol.astype(float).to_numpy()
    return s


def add_flags(s, frozen_csv):
    """Warning flags and Isolation Forest marks from the frozen export, by zone and hour."""
    fl = pd.read_csv(frozen_csv, usecols=['zone_id', 'utc_timestamp', 'has_warning_flag', 'is_anomaly'])
    tf = lambda c: c.astype(str).str.lower().isin(['t', 'true', '1'])
    fl['hour'] = pd.to_datetime(fl.utc_timestamp.str.slice(0, 19)).dt.tz_localize('UTC')
    fl['flagged'] = tf(fl.has_warning_flag) | tf(fl.is_anomaly)
    s = s.drop(columns=[c for c in ('flagged',) if c in s.columns])
    s = s.merge(fl[['zone_id', 'hour', 'flagged']], on=['zone_id', 'hour'], how='left')
    s['flagged'] = s.flagged.fillna(False).astype(bool)
    return s.sort_values(['zone_id', 't']).reset_index(drop=True)


def run_round3_specs(s25):
    """Load's own scaled ratio and the coal-plant scaler on the main specification; holiday dummies; flagged hours left out."""
    rows = []
    for z in pa.ZONES:
        d0 = pa.zone_data(s25, z)
        techs = [t for zz, t in pa.PAIRS if zz == z]
        ra = prepost_spec(d0, z, None)
        rows.append(dict(spec='main', zone=z, tech='load', scaler='absolute', n=ra['n'], **pa.summarize(ra, 'load', 'price')))
        for sc in ('mp', 'srmc', 'coal'):
            rs = prepost_spec(d0, z, sc)
            for tech in (techs if sc == 'coal' else []) + ['load']:
                rows.append(dict(spec='main', zone=z, tech=tech, scaler=sc, n=rs['n'], **pa.summarize(rs, tech, 'p_s'), **pa.share(rs, tech)))
        for name, dd, fe in (('holidays', d0, 'base+hol'), ('no_flagged_hours', d0[~d0.flagged], 'base')):
            for sc in ('mp', 'srmc'):
                rs = prepost_spec(dd, z, sc, fe_kind=fe)
                for tech in techs:
                    rows.append(dict(spec=name, zone=z, tech=tech, scaler=sc, n=rs['n'], **pa.summarize(rs, tech, 'p_s'), **pa.share(rs, tech)))
    return pd.DataFrame(rows)


def year_level_check(yearly):
    """Each year's slope as one observation: mean of 2021-25 against mean of 2015-19, Welch t test, ratio of means with
    a delta-method interval on the Welch degrees of freedom."""
    rows = []
    for z, tech in pa.PAIRS:
        g = yearly[(yearly.zone == z) & (yearly.tech == tech)]
        for kind in ('absolute', 'mp', 'srmc'):
            y = g[g.kind == kind].set_index('year')
            a, b = -y.loc[2015:2019, 'slope'], -y.loc[2021:2025, 'slope']
            va, vb = a.var(ddof=1) / len(a), b.var(ddof=1) / len(b)
            tt = stats.ttest_ind(b, a, equal_var=False)
            dfw = (va + vb) ** 2 / (va ** 2 / (len(a) - 1) + vb ** 2 / (len(b) - 1))
            r = b.mean() / a.mean()
            se_r = abs(r) * np.sqrt(vb / b.mean() ** 2 + va / a.mean() ** 2)
            q = stats.t.ppf(0.975, dfw)
            rows.append(dict(zone=z, tech=tech, kind=kind, pre_mean=a.mean(), pre_sd=a.std(ddof=1), post_mean=b.mean(),
                             post_sd=b.std(ddof=1), ratio=r, ratio_lo=r - q * se_r, ratio_hi=r + q * se_r, df=dfw, p_welch=tt.pvalue))
    return pd.DataFrame(rows)


def holdout_same_months(s):
    """2026 against the same months of 2025: January-November for prices, euro and month-price slopes; January-September
    for the fuel-cost slope (the fuel series ends in September 2026). Yearly slopes from the paper's model, years treated as
    independent."""
    rows = []
    for z, tech in pa.PAIRS:
        out = dict(zone=z, tech=tech)
        for kind, sc, mmax in (('eur', None, 11), ('mp', 'mp', 11), ('srmc', 'srmc', 9)):
            d = pa.zone_data(s[(s.local_month <= mmax) & s.local_year.between(2015, 2026)], z)
            r = pa.prepost(d, z, sc, years_fn=lambda y: y)
            yv = r['ys'][-1]
            for yr in (2025, 2026):
                i = pa.coef_pos(r, yv, (yr, tech))
                out[f'{kind}_{yr}'] = -r['beta'].loc[(yr, tech), yv]
                out[f'{kind}_se_{yr}'] = np.sqrt(r['V'][i, i])
            out[f'{kind}_change_pct'] = 100 * (out[f'{kind}_2026'] / out[f'{kind}_2025'] - 1)
            zst = (out[f'{kind}_2026'] - out[f'{kind}_2025']) / np.sqrt(out[f'{kind}_se_2025'] ** 2 + out[f'{kind}_se_2026'] ** 2)
            out[f'{kind}_p'] = 2 * stats.norm.sf(abs(zst))
        pz = s[(s.zone_id == z) & (s.local_month <= 11)].groupby('local_year').price.mean()
        out.update(price_2025=pz.loc[2025], price_2026=pz.loc[2026], price_change_pct=100 * (pz.loc[2026] / pz.loc[2025] - 1))
        rows.append(out)
    return pd.DataFrame(rows)


def _integrate(sl, edges, a, b):
    """Integral of a piecewise-constant slope from a to b (b >= a), segment by segment."""
    out = np.zeros(len(a))
    for k in range(len(sl)):
        ov = np.clip(np.minimum(b, edges[k + 1]) - np.maximum(a, edges[k]), 0, None)
        out += sl[k] * ov
    return out


def curve_total_effect(s, medload, z='DE', techs=('wind', 'solar'), scaler='mp', frac=0.08):
    """Total effect read off each period's fitted scaled supply curve: load-weighted mean of S_m/100 x [F(R + x) - F(R)],
    the price change if the technology's output were added back to residual load. Beside it, the linear total effect of
    the paper and the share of output in hours where R + x lies above the curve's estimated range."""
    rows = []
    d = pa.zone_data(s, z)
    d = d[d.resid.notna() & d[scaler].notna() & (d[scaler] >= 10)]
    for lab, yrs in (('pre', range(2015, 2020)), ('post', range(2021, 2026))):
        dd = d[d.local_year.isin(yrs)]
        kn, lo, hi = pa.knots_for(dd, frac * medload[z])
        sl, edges = pa.curve_fit(dd, scaler, kn)
        w = (dd.load / dd.load.sum()).to_numpy()
        R, S = dd.resid.to_numpy(), dd[scaler].to_numpy()
        for tech in techs:
            x = dd[tech].fillna(0).to_numpy()
            te = (w * S / 100 * _integrate(sl, edges, R, R + x)).sum()
            above = (x * (R + x > hi)).sum() / x.sum()
            rows.append(dict(zone=z, tech=tech, period=lab, TE_curve=te, output_share_above_range=above))
    return pd.DataFrame(rows)


# ------------------------------------------------------------------------------------------------
# 7. checks added after the reviews of draft v5
# ------------------------------------------------------------------------------------------------
SA_COAL_MWH_PER_T = 6000 * 4.1868 / 3600                   # Richards Bay coal, 6,000 kcal/kg NAR: 6.98 MWh of heat per t


def add_sa_coal_cost(s, fuel_csv, imf_xlsx):
    """Coal-plant cost from the IMF South African coal price (series PCOALSA_USD, Richards Bay 6,000 kcal/kg NAR FOB),
    with the same exchange rate, carbon price, emission factor and efficiency as the Australian-coal cost."""
    raw = pd.read_excel(imf_xlsx, header=None)
    codes = raw.iloc[0].tolist()
    d = raw.iloc[4:, [0, codes.index('PCOALSA_USD')]].copy()
    d.columns = ['period', 'coal_sa_usd_t']
    d = d[d.period.astype(str).str.match(r'^\d{4}M\d{1,2}$')].copy()
    d['local_year'] = d.period.str.slice(0, 4).astype(int)
    d['local_month'] = d.period.str.split('M').str[1].astype(int)
    d['coal_sa_usd_t'] = pd.to_numeric(d.coal_sa_usd_t, errors='coerce')
    f = pd.read_csv(fuel_csv)[['local_year', 'local_month', 'eurusd', 'co2']].merge(
        d[['local_year', 'local_month', 'coal_sa_usd_t']], on=['local_year', 'local_month'], how='left')
    f['coal_sa'] = (f.coal_sa_usd_t / f.eurusd / SA_COAL_MWH_PER_T + COAL_CO2 * f.co2) / COAL_EFF
    s = s.drop(columns=[c for c in ('coal_sa',) if c in s.columns])
    s = s.merge(f[['local_year', 'local_month', 'coal_sa']], on=['local_year', 'local_month'], how='left')
    return s.sort_values(['zone_id', 't']).reset_index(drop=True), f


def run_more_scalers(s25, scalers=('co2', 'coal_sa')):
    """Main specification scaled by the carbon price alone (a stand-in for lignite, whose cost is mostly carbon) and by
    the South African coal-plant cost."""
    rows = []
    for z in pa.ZONES:
        d = pa.zone_data(s25, z)
        for sc in scalers:
            rs = pa.prepost(d, z, sc)
            for _, tech in [p for p in pa.PAIRS if p[0] == z]:
                rows.append(dict(zone=z, tech=tech, scaler=sc, n=rs['n'], **pa.summarize(rs, tech, 'p_s'), **pa.share(rs, tech)))
    return pd.DataFrame(rows)


def demean_groups(m, groups, tol=1e-9, maxit=1000):
    """Remove several sets of fixed effects from the columns of m by alternating projections."""
    m = np.array(m, dtype=float, copy=True)
    scale = np.abs(m).max(axis=0) + 1e-12
    for _ in range(maxit):
        worst = 0.0
        for g in groups:
            cnt = np.bincount(g)
            means = np.column_stack([np.bincount(g, weights=m[:, j]) / cnt for j in range(m.shape[1])])
            m -= means[g]
            worst = max(worst, float(np.max(np.abs(means) / scale)))
        if worst < tol:
            break
    return m


def prepost_absorbed(d, z, scaler=None, lags=168):
    """The paper's pre/2020/post model with month-by-year x hour-of-day and weekday effects, absorbed by alternating
    projections (about 3,200 cells per zone)."""
    if scaler is None:
        d, ys = d.sort_values('t').reset_index(drop=True).copy(), ['price']
    else:
        d, ys = scaled_frame(d, scaler), ['price', 'p_s']
    perd = d.local_year.map(pa.per)
    x, idx = pa.design(d, pa.REGS[z], perd)
    cell = pd.factorize(d.local_year * 10000 + d.local_month * 100 + d.local_hour)[0]
    wday = pd.factorize(d.local_weekday)[0]
    y = np.column_stack([d[c].to_numpy(dtype=float) for c in ys])
    mm = demean_groups(np.column_stack([y, x]), [cell, wday])
    yt, xt = mm[:, :len(ys)], mm[:, len(ys):]
    xtx_inv = np.linalg.inv(xt.T @ xt)
    b = xtx_inv @ xt.T @ yt
    e = yt - xt @ b
    sc = np.column_stack([xt * e[:, [j]] for j in range(len(ys))])
    om = pa.hac_omega(sc, d.t.to_numpy(), lags)
    bi = np.kron(np.eye(len(ys)), xtx_inv)
    return dict(beta=pd.DataFrame(b, index=idx, columns=ys), V=bi @ om @ bi, idx=idx, ys=ys, n=len(d))


def run_month_hour_fe(s25):
    rows = []
    for z in pa.ZONES:
        d = pa.zone_data(s25, z)
        ra = prepost_absorbed(d, z)
        for _, tech in [p for p in pa.PAIRS if p[0] == z]:
            rows.append(dict(spec='month_year_x_hour', zone=z, tech=tech, scaler='absolute', n=ra['n'], **pa.summarize(ra, tech, 'price')))
        for sc in ('mp', 'srmc'):
            rs = prepost_absorbed(d, z, sc)
            for _, tech in [p for p in pa.PAIRS if p[0] == z]:
                rows.append(dict(spec='month_year_x_hour', zone=z, tech=tech, scaler=sc, n=rs['n'], **pa.summarize(rs, tech, 'p_s'),
                                 **pa.share(rs, tech)))
    return pd.DataFrame(rows)


def monthly_slopes(s, lags=24, min_hours=400, scalers=('mp', 'srmc', 'coal')):
    """One regression per zone and month: price on wind, solar and load with hour-of-day and weekday effects, so the
    hour effects are the month's own. Returns each technology's price drop per GW, its Newey-West standard error, the
    month's scalers and the output-weighted mean residual load (the technology's position on the curve)."""
    rows = []
    for z in pa.ZONES:
        d = pa.zone_data(s, z)
        regs = pa.REGS[z]
        for (yr, mo), g in d.groupby(['local_year', 'local_month']):
            if len(g) < min_hours:
                continue
            g = g.sort_values('t')
            fe = np.column_stack([np.ones(len(g)), pd.get_dummies(g.local_hour, drop_first=True).to_numpy(dtype=float),
                                  pd.get_dummies(g.local_weekday, drop_first=True).to_numpy(dtype=float)])
            q, _ = np.linalg.qr(fe)
            x = g[regs].to_numpy(dtype=float)
            yv = g.price.to_numpy(dtype=float)
            xt, yt = x - q @ (q.T @ x), yv - q @ (q.T @ yv)
            xtxi = np.linalg.inv(xt.T @ xt)
            b = xtxi @ xt.T @ yt
            v = xtxi @ pa.hac_omega(xt * (yt - xt @ b)[:, None], g.t.to_numpy(), lags) @ xtxi
            for i, r in enumerate(regs):
                if r == 'load':
                    continue
                w = g[r].to_numpy(dtype=float)
                rbar = float(np.sum(w * g.resid.to_numpy()) / np.sum(w)) if w.sum() > 0 else np.nan
                row = dict(zone=z, year=int(yr), month=int(mo), tech=r, drop=-b[i], se=float(np.sqrt(v[i, i])), n=len(g),
                           out_gw=float(w.mean()), rbar=rbar, load_gw=float(g.load.mean()))
                for sc in scalers:
                    row[sc] = float(g[sc].iloc[0]) if sc in g else np.nan
                rows.append(row)
    return pd.DataFrame(rows)


def _nls_exp(x, y, w, offset=None):
    """Weighted least squares of y on exp(x @ theta + offset), started from a log-linear fit."""
    from scipy.optimize import least_squares
    off = np.zeros(len(y)) if offset is None else offset
    pos = y > 0
    th0 = np.linalg.lstsq(x[pos] * np.sqrt(w[pos])[:, None], (np.log(y[pos]) - off[pos]) * np.sqrt(w[pos]), rcond=None)[0]
    sw = np.sqrt(w)
    fit = least_squares(lambda th: sw * (y - np.exp(x @ th + off)),
                        th0, jac=lambda th: -(sw * np.exp(x @ th + off))[:, None] * x, method='lm', xtol=1e-12, ftol=1e-12)
    return fit.x


def level_position_shape(ms, z, tech, scaler, position=False, weighted=True, nw_lags=6, pre=range(2015, 2020),
                         post=range(2021, 2026), holdout=(2026,)):
    """Level, position and shape in one model of the monthly price drops.

    drop_m = exp(a_period + e * ln S_m + phi * Rbar_m + calendar-month effect), fitted by weighted nonlinear least
    squares (weights 1/se_m^2) on the 120 months of 2015-19 and 2021-25. e is the elasticity of the euro effect with
    respect to the level, identified within periods and net of the seasons; exp(a_post - a_pre) is the change of the
    effect at a given level (and, with position=True, at a given output-weighted residual load). Covariance: sandwich
    with Newey-West weights over the monthly clock. The fitted model then predicts the 2026 months.
    """
    m = ms[(ms.zone == z) & (ms.tech == tech) & ms[scaler].notna() & (ms[scaler] > 0)].copy()
    if scaler in pa.PRICE_SCALERS:
        m = m[m[scaler] >= 10]
    est = m[m.year.isin(list(pre) + list(post))].sort_values(['year', 'month']).reset_index(drop=True)
    ln_s = np.log(est[scaler].to_numpy())
    c_s, c_r = ln_s.mean(), est.rbar.mean()
    d_post = est.year.isin(post).to_numpy(dtype=float)

    def design_of(df, dp):
        cal = np.column_stack([(df.month.to_numpy() == k).astype(float) for k in range(1, 13)])
        cols = [1 - dp, dp, np.log(df[scaler].to_numpy()) - c_s]
        if position:
            cols.append(df.rbar.to_numpy() - c_r)
        return np.column_stack(cols + [cal[:, 1:] - cal[:, [0]]])

    x = design_of(est, d_post)
    y, se = est['drop'].to_numpy(), est.se.to_numpy()
    w = 1 / se ** 2 if weighted else np.ones(len(est))
    th = _nls_exp(x, y, w)
    mu = np.exp(x @ th)
    jac = mu[:, None] * x
    a_inv = np.linalg.pinv((jac * w[:, None]).T @ jac)    # pinv: a near-singular fit (noisy pairs) gives wide, not failed, intervals
    clock = (est.year * 12 + est.month).to_numpy()
    v = a_inv @ pa.hac_omega(jac * (w * (y - mu))[:, None], clock, nw_lags) @ a_inv
    k = x.shape[1]

    def lin(g):                                            # value and standard error of a linear combination g @ th
        return float(g @ th), float(np.sqrt(g @ v @ g))

    dpre, dpo = est.year.isin(pre).to_numpy(), est.year.isin(post).to_numpy()
    g_shape = np.zeros(k); g_shape[0], g_shape[1] = -1, 1
    g_level = np.zeros(k); g_level[2] = ln_s[dpo].mean() - ln_s[dpre].mean()
    g_pos = np.zeros(k)
    if position:
        g_pos[3] = est.rbar[dpo].mean() - est.rbar[dpre].mean()
    g_cal = np.zeros(k); g_cal[3 + position:] = x[dpo, 3 + position:].mean(axis=0) - x[dpre, 3 + position:].mean(axis=0)
    g_tot = g_shape + g_level + g_pos + g_cal
    out = dict(zone=z, tech=tech, scaler=scaler, position=position, weighted=weighted, months=len(est),
               months_nonpositive=int((y <= 0).sum()))
    e, se_e = lin(np.eye(k)[2])
    out.update(e=e, e_lo=e - 1.96 * se_e, e_hi=e + 1.96 * se_e, p_e_eq_1=2 * stats.norm.sf(abs((e - 1) / se_e)))
    if position:
        ph, se_ph = lin(np.eye(k)[3])
        out.update(phi=ph, phi_lo=ph - 1.96 * se_ph, phi_hi=ph + 1.96 * se_ph)
    sh, se_sh = lin(g_shape)
    out.update(shape_ratio=np.exp(sh), shape_lo=np.exp(sh - 1.96 * se_sh), shape_hi=np.exp(sh + 1.96 * se_sh),
               p_shape=2 * stats.norm.sf(abs(sh / se_sh)))
    tot, _ = lin(g_tot)
    out['total_ratio'] = np.exp(tot)
    for nm, g in (('level', g_level), ('position', g_pos), ('shape', g_shape), ('calendar', g_cal)):
        val = float(g @ th)
        gs = g / tot - val * g_tot / tot ** 2           # delta method for the share val / tot
        sd = float(np.sqrt(gs @ v @ gs))
        out[f'{nm}_share'] = 100 * val / tot
        out[f'{nm}_share_lo'], out[f'{nm}_share_hi'] = 100 * (val / tot - 1.96 * sd), 100 * (val / tot + 1.96 * sd)
    out['level_ratio'] = float(np.exp(ln_s[dpo].mean() - ln_s[dpre].mean()))
    # the same model with e fixed at 1, for comparison with the hourly scaled ratios and for the 2026 prediction
    th1 = _nls_exp(np.delete(x, 2, axis=1), y, w, offset=ln_s - c_s)
    out['shape_ratio_e1'] = float(np.exp(th1[1] - th1[0]))
    ho = m[m.year.isin(holdout)].sort_values(['year', 'month'])
    if len(ho):
        xh = design_of(ho, np.ones(len(ho)))
        pred = np.exp(xh @ th)
        pred1 = np.exp(np.delete(xh, 2, axis=1) @ th1 + np.log(ho[scaler].to_numpy()) - c_s)
        for nm, p in (('', pred), ('_e1', pred1)):
            if (ho['drop'] > 0).all():                      # mean log ratio of actual to predicted, t interval over months
                r = np.log(ho['drop'].to_numpy() / p)
                mr, sr = r.mean(), r.std(ddof=1) / np.sqrt(len(r))
                tq = stats.t.ppf(0.975, len(r) - 1)
                out[f'holdout_ratio{nm}'] = float(np.exp(mr))
                out[f'holdout_lo{nm}'], out[f'holdout_hi{nm}'] = float(np.exp(mr - tq * sr)), float(np.exp(mr + tq * sr))
            out[f'holdout_sum_ratio{nm}'] = float(ho['drop'].sum() / p.sum())
        out['holdout_months'] = len(ho)
    return out


def run_level_position_shape(ms):
    rows = []
    for z, tech in pa.PAIRS:
        for sc in ('mp', 'srmc'):
            for position in (False, True):
                rows.append(level_position_shape(ms, z, tech, sc, position=position))
            rows.append(level_position_shape(ms, z, tech, sc, position=False, weighted=False))
    return pd.DataFrame(rows)


def period_elasticities(ms, z, tech, scaler, nw_lags=6, pre=range(2015, 2020), post=range(2021, 2026)):
    """Separate elasticities for 2015-19 and 2021-25 in the monthly model (does e fall at high price levels?)."""
    m = ms[(ms.zone == z) & (ms.tech == tech) & ms[scaler].notna() & (ms[scaler] > 0)].copy()
    if scaler in pa.PRICE_SCALERS:
        m = m[m[scaler] >= 10]
    est = m[m.year.isin(list(pre) + list(post))].sort_values(['year', 'month']).reset_index(drop=True)
    ln_s = np.log(est[scaler].to_numpy())
    dp = est.year.isin(post).to_numpy(dtype=float)
    dev = ln_s - np.where(dp == 1, ln_s[dp == 1].mean(), ln_s[dp == 0].mean())
    cal = np.column_stack([(est.month.to_numpy() == k).astype(float) for k in range(1, 13)])
    x = np.column_stack([1 - dp, dp, dev * (1 - dp), dev * dp, cal[:, 1:] - cal[:, [0]]])
    y, w = est['drop'].to_numpy(), 1 / est.se.to_numpy() ** 2
    th = _nls_exp(x, y, w)
    mu = np.exp(x @ th)
    jac = mu[:, None] * x
    a_inv = np.linalg.pinv((jac * w[:, None]).T @ jac)
    v = a_inv @ pa.hac_omega(jac * (w * (y - mu))[:, None], (est.year * 12 + est.month).to_numpy(), nw_lags) @ a_inv
    se = np.sqrt(np.diag(v))
    z_eq = (th[3] - th[2]) / np.sqrt(v[2, 2] + v[3, 3] - 2 * v[2, 3])
    return dict(zone=z, tech=tech, scaler=scaler, e_pre=th[2], e_pre_lo=th[2] - 1.96 * se[2], e_pre_hi=th[2] + 1.96 * se[2],
                e_post=th[3], e_post_lo=th[3] - 1.96 * se[3], e_post_hi=th[3] + 1.96 * se[3], p_equal=2 * stats.norm.sf(abs(z_eq)))


def yearly_heterogeneity(yearly, pre=range(2015, 2020), post=range(2021, 2026)):
    """Cochran's Q: do the yearly slopes within a period differ by more than their sampling errors?"""
    rows = []
    for (z, tech, kind), g in yearly[yearly.kind.isin(['absolute', 'mp', 'srmc'])].groupby(['zone', 'tech', 'kind']):
        if (z, tech) not in pa.PAIRS:
            continue
        for lab, yrs in (('pre', pre), ('post', post)):
            h = g[g.year.isin(yrs)]
            wv = 1 / h.se ** 2
            bw = np.sum(wv * h.slope) / np.sum(wv)
            q = float(np.sum(wv * (h.slope - bw) ** 2))
            df = len(h) - 1
            rows.append(dict(zone=z, tech=tech, kind=kind, period=lab, years=len(h), Q=q, df=df, p=stats.chi2.sf(q, df),
                             I2=max(0.0, (q - df) / q) if q > 0 else 0.0))
    return pd.DataFrame(rows)


def equivalence(ratio, lo, hi, df=None, margins=(0.10, 0.15, 0.20)):
    """Two one-sided tests that a ratio lies within 1 +/- margin, from its symmetric 95% interval (normal, or t with df).
    Also the smallest margin passed at the 5% level: the 90% interval's largest distance from 1."""
    q95 = stats.norm.ppf(0.975) if df is None else stats.t.ppf(0.975, df)
    se = (hi - lo) / (2 * q95)
    cdf = stats.norm.cdf if df is None else (lambda u: stats.t.cdf(u, df))
    q90 = stats.norm.ppf(0.95) if df is None else stats.t.ppf(0.95, df)
    out = dict(ratio=ratio, se=se, smallest_margin=max(1 - (ratio - q90 * se), (ratio + q90 * se) - 1))
    for mg in margins:
        p_low = 1 - cdf((ratio - (1 - mg)) / se)
        p_up = cdf((ratio - (1 + mg)) / se)
        out[f'p_tost_{int(round(100 * mg))}'] = max(p_low, p_up)
    return out


def position_split(s, medload, z='DE', tech='solar', scaler='mp', pre=range(2015, 2020), post=range(2021, 2026), frac=0.08):
    """Split the position term on the fitted 2021-25 curve by source: post-period hours with solar output, wind output
    and load each scaled back to its 2015-19 mean (keeping the hour-by-hour profile), Shapley-averaged over the six
    orders. What is left compared with the 2015-19 hours is put down to other differences in the hours."""
    from itertools import permutations
    step = frac * medload[z]
    d = pa.zone_data(s, z)
    d = d[d.resid.notna() & d[scaler].notna() & (d[scaler] >= 10)]
    dp, dq = d[d.local_year.isin(pre)], d[d.local_year.isin(post)].copy()
    kn, lo, hi = pa.knots_for(dq, step)
    sl, _ = curve_with_cov(dq, scaler, kn)
    curve = (sl, None, np.r_[-np.inf, kn, np.inf], lo, hi)
    comps = ('solar', 'wind', 'load')
    k = {c: dp[c].mean() / dq[c].mean() for c in comps}

    def g_of(back):
        h = dq.copy()
        for c in back:
            h[c] = h[c] * k[c]
        h['resid'] = h.load - h.wind - h.solar.fillna(0)
        return float(output_weights(curve, h, tech) @ sl)

    g_now, g_old = g_of(()), float(output_weights(curve, dp, tech) @ sl)
    vals = {}
    for order in permutations(comps):
        back = set(comps)                                   # start with every component at its 2015-19 level
        prev = g_of(tuple(back))
        for c in order:                                     # restore one component at a time to its 2021-25 level
            back.discard(c)
            cur = g_of(tuple(back))
            vals.setdefault(c, []).append(cur - prev)
            prev = cur
    out = dict(zone=z, tech=tech, scaler=scaler, G_post_hours=g_now, G_pre_hours=g_old, position=g_now - g_old,
               all_back=g_of(comps), other=g_of(comps) - g_old)
    for c in comps:
        out[f'from_{c}'] = float(np.mean(vals[c]))
        out[f'scale_{c}'] = k[c]
    return out


def implied_levels(s25):
    """The price level each scaled slope implies, 100 x euro slope / scaled slope, next to the mean price of the hours
    and the mean monthly scaler, by period (same sample for both slopes)."""
    rows = []
    for z in pa.ZONES:
        d0 = pa.zone_data(s25, z)
        for sc in ('mp', 'srmc'):
            d = scaled_frame(d0, sc)
            r = pa.prepost(d0, z, sc)
            for _, tech in [p for p in pa.PAIRS if p[0] == z]:
                row = dict(zone=z, tech=tech, scaler=sc)
                for lab, yrs in (('pre', range(2015, 2020)), ('post', range(2021, 2026))):
                    be, bs = r['beta'].loc[(lab, tech), 'price'], r['beta'].loc[(lab, tech), 'p_s']
                    h = d[d.local_year.isin(yrs)]
                    row[f'implied_{lab}'] = 100 * be / bs
                    row[f'mean_price_{lab}'] = h.price.mean()
                    row[f'mean_scaler_{lab}'] = h.groupby(['local_year', 'local_month'])[sc].first().mean()
                rows.append(row)
    return pd.DataFrame(rows)


def per_load_effects(s25, main):
    """Price drop per percentage point of the zone's mean load (euro slope x mean load / 100), by period."""
    rows = []
    ab = main[main.scaler == 'absolute']
    for z, tech in pa.PAIRS:
        d = pa.zone_data(s25, z)
        r = ab[(ab.zone == z) & (ab.tech == tech)].iloc[0]
        lp, lq = d[d.local_year.between(2015, 2019)].load.mean(), d[d.local_year.between(2021, 2025)].load.mean()
        rows.append(dict(zone=z, tech=tech, load_pre_gw=lp, load_post_gw=lq, gw_as_pct_of_load_pre=100 / lp,
                         drop_per_pct_load_pre=-r.pre * lp / 100, drop_per_pct_load_post=-r.post * lq / 100))
    return pd.DataFrame(rows)


def value_factors(s, z='DE', techs=('solar', 'wind')):
    """Output-weighted price over the mean price, by year (value factor), and the output-weighted price itself."""
    d = pa.zone_data(s, z)
    rows = []
    for yr, g in d.groupby('local_year'):
        row = dict(zone=z, year=int(yr), mean_price=g.price.mean())
        for tch in techs:
            w = g[tch]
            row[f'{tch}_price'] = float((w * g.price).sum() / w.sum())
            row[f'{tch}_value_factor'] = row[f'{tch}_price'] / row['mean_price']
        rows.append(row)
    return pd.DataFrame(rows)


def curve_with_cov_absorbed(dd, scaler, knots, lags=168):
    """As curve_with_cov, with month-by-year x hour-of-day and weekday effects instead of the paper's fixed effects."""
    d = dd.sort_values('t').reset_index(drop=True).copy()
    d['ps'] = 100 * d.price / d[scaler]
    r = d.resid.to_numpy()
    basis = pd.DataFrame({'R': r, **{f'k{i}': np.clip(r - kn, 0, None) for i, kn in enumerate(knots)}})
    cell = pd.factorize(d.local_year * 10000 + d.local_month * 100 + d.local_hour)[0]
    wday = pd.factorize(d.local_weekday)[0]
    mm = demean_groups(np.column_stack([d.ps.to_numpy(dtype=float), basis.to_numpy(dtype=float)]), [cell, wday])
    y, x = mm[:, 0], mm[:, 1:]
    xtxi = np.linalg.pinv(x.T @ x)
    c = xtxi @ x.T @ y
    e = y - x @ c
    v = xtxi @ pa.hac_omega(x * e[:, None], d.t.to_numpy(), lags) @ xtxi
    lt = np.tril(np.ones((len(c), len(c))))
    return lt @ c, lt @ v @ lt.T


def decomp_absorbed(s, medload, z='DE', tech='solar', scaler='mp', pre=range(2015, 2020), post=range(2021, 2026), frac=0.08):
    """The position-shape split of decomp_with_ci, with the curves fitted under month-by-year x hour effects."""
    step = frac * medload[z]
    d = pa.zone_data(s, z)
    d = d[d.resid.notna() & d[scaler].notna() & (d[scaler] >= 10)]
    dp, dq = d[d.local_year.isin(pre)], d[d.local_year.isin(post)]
    cur = {}
    for lab, dd in (('pre', dp), ('post', dq)):
        kn, lo, hi = pa.knots_for(dd, step)
        sl, v = curve_with_cov_absorbed(dd, scaler, kn)
        cur[lab] = (sl, v, np.r_[-np.inf, kn, np.inf], lo, hi)
    a00, a10, a11 = output_weights(cur['pre'], dp, tech), output_weights(cur['post'], dp, tech), output_weights(cur['post'], dq, tech)
    s0, v0, s1, v1 = cur['pre'][0], cur['pre'][1], cur['post'][0], cur['post'][1]
    g_pre, g_post, g_mix = a00 @ s0, a11 @ s1, a10 @ s1
    pos, shp, tot = g_post - g_mix, g_mix - g_pre, g_post - g_pre
    se_pos = np.sqrt((a11 - a10) @ v1 @ (a11 - a10))
    se_shp = np.sqrt(a10 @ v1 @ a10 + a00 @ v0 @ a00)
    se_tot = np.sqrt(a11 @ v1 @ a11 + a00 @ v0 @ a00)
    return dict(zone=z, tech=tech, scaler=scaler, fe='month_year_x_hour', G_pre=g_pre, G_post=g_post, total=tot,
                total_lo=tot - 1.96 * se_tot, total_hi=tot + 1.96 * se_tot, position=pos, position_lo=pos - 1.96 * se_pos,
                position_hi=pos + 1.96 * se_pos, shape=shp, shape_lo=shp - 1.96 * se_shp, shape_hi=shp + 1.96 * se_shp,
                slopes_pre=';'.join(f'{x:.2f}' for x in s0), slopes_post=';'.join(f'{x:.2f}' for x in s1))


def monthly_diagnostics(ms, years=range(2015, 2026), skip=(2020,)):
    """How noisy the monthly slopes are: months, negative drops and median t-ratio over the estimation months."""
    e = ms[ms.year.isin(list(years)) & ~ms.year.isin(list(skip))]
    return e.groupby(['zone', 'tech']).apply(lambda g: pd.Series(dict(
        months=len(g), negative=int((g['drop'] <= 0).sum()), median_t=float(np.median(g['drop'] / g.se))))).reset_index()


def run_equivalence(main, spec, year_level, zone='DE'):
    """Equivalence tests for the German pairs: Newey-West (main), month-clustered and years-as-observations intervals."""
    rows = []
    for tech in ('wind', 'solar'):
        for sc in ('mp', 'srmc'):
            r = main[(main.zone == zone) & (main.tech == tech) & (main.scaler == sc)].iloc[0]
            rows.append(dict(tech=tech, scaler=sc, basis='newey_west', **equivalence(r.ratio, r.ratio_lo, r.ratio_hi)))
            r = spec[(spec.spec == 'month_clusters') & (spec.zone == zone) & (spec.tech == tech) & (spec.scaler == sc)].iloc[0]
            rows.append(dict(tech=tech, scaler=sc, basis='month_clusters', **equivalence(r.ratio, r.ratio_lo, r.ratio_hi)))
            r = year_level[(year_level.zone == zone) & (year_level.tech == tech) & (year_level.kind == sc)].iloc[0]
            rows.append(dict(tech=tech, scaler=sc, basis='years_as_obs', **equivalence(r.ratio, r.ratio_lo, r.ratio_hi, df=r.df)))
    return pd.DataFrame(rows)
