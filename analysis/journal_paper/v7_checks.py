"""Checks added for draft v7 of the paper (December 2026), after five further reviews of draft v6.

Uses the data handling and estimators of paper_analysis.py (pa) and review_checks.py (rc), and adds:
  1. the monthly model (5) under other weights, covariances and functional forms: no weights, weights from the fitted
     level, weights from the output's own variation; Newey-West lags of 0 to 12 months; separate elasticities and
     position slopes for each period; a curvature term in ln S; a quadratic position term; each year left out in turn;
     the month price instrumented by the fuel cost; the previous month's price as the scaler; a bootstrap over 12-month
     blocks; and 2026 predictions whose intervals include the uncertainty of the fitted model;
  2. German solar: the linear scaled slope and the output-weighted slope of the fitted curve as two weightings of the
     same segment slopes (regression weights against output weights);
  3. the supply curve with a part of each segment slope that does not scale with the price level (a test of the
     proportional scaling behind the position-shape split), and the split recomputed on that curve;
  4. a bootstrap of the position-shape split that resamples whole months, so that the curves and the output weights
     vary together;
  5. Table II inference: intervals for the ratio built on its log, a wild cluster bootstrap-t with month and with year
     clusters, and the equivalence tests on the log scale;
  6. the fit of model (5) in October-December 2025, the first months of 15-minute day-ahead products.

run_v7_checks.py runs them all and writes the v7_*.csv tables. Every random procedure takes a fixed seed.
"""
import numpy as np
import pandas as pd
from scipy import stats
from scipy.optimize import least_squares

pa = None                                                   # set by setup()
rc = None
PRE, POST = range(2015, 2020), range(2021, 2026)


def setup(pa_module, rc_module):
    global pa, rc
    pa, rc = pa_module, rc_module


# ------------------------------------------------------------------------------------------------
# 1. the monthly model (5)
# ------------------------------------------------------------------------------------------------
def monthly_slopes_v2(s, lags=24, min_hours=400, scalers=('mp', 'srmc', 'mp_lag')):
    """rc.monthly_slopes plus ssx, the sum of squares of the technology's output once the month's hour and weekday effects
    and the other regressors are taken out (the precision of the monthly slope apart from the residual variance), and the
    previous month's mean price."""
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
                           out_gw=float(w.mean()), rbar=rbar, load_gw=float(g.load.mean()), ssx=float(1 / xtxi[i, i]))
                for sc in scalers:
                    row[sc] = float(g[sc].iloc[0]) if sc in g else np.nan
                rows.append(row)
    return pd.DataFrame(rows)


def _select(ms, z, tech, scaler):
    m = ms[(ms.zone == z) & (ms.tech == tech) & ms[scaler].notna() & (ms[scaler] > 0)].copy()
    if scaler in pa.PRICE_SCALERS:
        m = m[m[scaler] >= 10]
    return m


def _nls(x, y, w, off, start=None):
    """Weighted least squares of y on exp(x @ theta + off)."""
    if start is None:
        pos = y > 0
        start = np.linalg.lstsq(x[pos] * np.sqrt(w[pos])[:, None], (np.log(y[pos]) - off[pos]) * np.sqrt(w[pos]), rcond=None)[0]
    sw = np.sqrt(w)
    fit = least_squares(lambda th: sw * (y - np.exp(x @ th + off)), start,
                        jac=lambda th: -(sw * np.exp(x @ th + off))[:, None] * x, method='lm', xtol=1e-12, ftol=1e-12,
                        max_nfev=20000)
    return fit.x


def mm_fit(ms, z, tech, scaler, position='linear', e_mode='common', phi_mode='common', kappa=False, e_fixed=None,
           weights='inv_se2', nw_lags=6, drop_years=(), extra=(), lns_col=None, need_cov=True, return_fit=False,
           pre=PRE, post=POST, holdout=(2026,)):
    """Model (5) of the paper with options.

    drop_m = exp(a_period + e (ln S_m - c) [+ k2 (ln S_m - c)^2] + phi (Rbar_m - c_R) [+ phi2 (Rbar_m - c_R)^2]
                 + calendar-month effects summing to zero [+ extra regressors]) + v_m,
    fitted by weighted nonlinear least squares on the months of `pre` and `post`; c and c_R are the means over those
    months, so a_post - a_pre is the change of the log effect at the mean level and position of all estimation months.
      position: None, 'linear' or 'quadratic'.   e_mode / phi_mode: 'common' or 'period' (separate slopes per period).
      kappa: add the squared term (local elasticity e + 2 k2 (ln S - c)).   e_fixed: hold e at this value.
      weights: 'inv_se2' (the paper: 1/se^2), 'none', 'ssx' (the output's own variation, no residual variance) or
               'inv_mu2' (1/fitted^2, iterated: equal weight to each month in relative terms).
      lns_col: a column of ms that replaces ln S (used for the instrumented month price).
    Covariance: sandwich with Newey-West weights over the monthly calendar clock (a missing month or the left-out year
    2020 is a gap, never bridged). The log change of the effect between the periods splits into level, position,
    shape and calendar parts; with period-specific slopes the split depends on the reference, so three are given:
    'pooled' (shape at the mean level and position of all months), 'pre' (level and position valued with the 2015-19
    slopes) and 'post' (with the 2021-25 slopes). The 2026 months are predicted with the 2021-25 coefficients; the
    interval of the mean log ratio of actual to predicted adds the variance of the prediction to the month-to-month
    variance."""
    m = _select(ms, z, tech, scaler)
    est = m[m.year.isin(list(pre) + list(post)) & ~m.year.isin(list(drop_years))].sort_values(['year', 'month']).reset_index(drop=True)

    def lns_of(df):
        return df[lns_col].to_numpy(dtype=float) if lns_col else np.log(df[scaler].to_numpy(dtype=float))

    ln_s = lns_of(est)
    c_s, c_r = ln_s.mean(), est.rbar.mean()

    def design_of(df, dp):
        u = lns_of(df) - c_s
        r = df.rbar.to_numpy(dtype=float) - c_r
        cal = np.column_stack([(df.month.to_numpy() == k).astype(float) for k in range(1, 13)])
        cols, nm = [1 - dp, dp], ['a_pre', 'a_post']
        if e_fixed is None:
            if e_mode == 'common':
                cols.append(u); nm.append('e')
            else:
                cols += [u * (1 - dp), u * dp]; nm += ['e_pre', 'e_post']
        if kappa:
            cols.append(u ** 2); nm.append('k2')
        if position == 'linear':
            if phi_mode == 'common':
                cols.append(r); nm.append('phi')
            else:
                cols += [r * (1 - dp), r * dp]; nm += ['phi_pre', 'phi_post']
        elif position == 'quadratic':
            cols += [r, r ** 2]; nm += ['phi', 'phi2']
        for c in extra:
            cols.append(df[c].to_numpy(dtype=float)); nm.append(c)
        cols += list((cal[:, 1:] - cal[:, [0]]).T)
        nm += [f'cal{k}' for k in range(2, 13)]
        off = e_fixed * u if e_fixed is not None else np.zeros(len(df))
        return np.column_stack(cols), nm, off, u, r

    dp = est.year.isin(post).to_numpy(dtype=float)
    x, names, off, u, rr = design_of(est, dp)
    y, se = est['drop'].to_numpy(dtype=float), est.se.to_numpy(dtype=float)
    w = {'inv_se2': 1 / se ** 2, 'none': np.ones(len(est)), 'ssx': est.ssx.to_numpy(dtype=float) if 'ssx' in est else None,
         'inv_mu2': 1 / se ** 2}[weights]
    w = w / w.mean()
    th = _nls(x, y, w, off)
    if weights == 'inv_mu2':                                  # iterate: weights 1/fitted^2 until the fit settles
        for _ in range(200):
            w_new = 1 / np.exp(x @ th + off) ** 2
            w_new = w_new / w_new.mean()
            th_new = _nls(x, y, w_new, off, start=th)
            done = np.max(np.abs(th_new - th)) < 1e-10
            th, w = th_new, w_new
            if done:
                break
    mu = np.exp(x @ th + off)
    k = len(names)
    ix = {n: i for i, n in enumerate(names)}
    out = dict(zone=z, tech=tech, scaler=scaler, position=str(position), e_mode=e_mode, phi_mode=phi_mode, kappa=kappa,
               e_fixed=e_fixed, weights=weights, nw_lags=nw_lags, drop_years=';'.join(map(str, drop_years)),
               lns_col=lns_col or '', extra=';'.join(extra), months=len(est), months_nonpositive=int((y <= 0).sum()))
    for n in names:
        if not n.startswith('cal'):
            out[n] = float(th[ix[n]])
    if not need_cov:
        out['_theta'], out['_names'] = th, names
        _shares(out, th, None, names, x, dp, u, rr, off, e_fixed, e_mode, phi_mode, position, kappa, extra)
        if return_fit:
            return out, est.assign(mu=mu)
        return out
    jac = mu[:, None] * x
    amat = (jac * w[:, None]).T @ jac
    a_inv = np.linalg.pinv(amat)
    clock = (est.year * 12 + est.month).to_numpy()
    v = a_inv @ pa.hac_omega(jac * (w * (y - mu))[:, None], clock, nw_lags) @ a_inv
    ev = np.linalg.eigvalsh(amat)
    out['cond_number'] = float(ev.max() / max(ev.min(), 1e-300))
    for n in names:
        if not n.startswith('cal'):
            sd = float(np.sqrt(max(v[ix[n], ix[n]], 0)))
            out[n + '_se'] = sd
            out[n + '_lo'], out[n + '_hi'] = out[n] - 1.96 * sd, out[n] + 1.96 * sd
    if 'e' in ix:
        out['p_e_eq_1'] = float(2 * stats.norm.sf(abs((out['e'] - 1) / out['e_se'])))
    if 'e_pre' in ix:
        g = np.zeros(k); g[ix['e_post']], g[ix['e_pre']] = 1, -1
        dlt, sdd = float(g @ th), float(np.sqrt(g @ v @ g))
        out.update(e_diff=dlt, e_diff_lo=dlt - 1.96 * sdd, e_diff_hi=dlt + 1.96 * sdd, p_e_equal=float(2 * stats.norm.sf(abs(dlt / sdd))))
    if 'phi_pre' in ix:
        g = np.zeros(k); g[ix['phi_post']], g[ix['phi_pre']] = 1, -1
        dlt, sdd = float(g @ th), float(np.sqrt(g @ v @ g))
        out.update(phi_diff=dlt, p_phi_equal=float(2 * stats.norm.sf(abs(dlt / sdd))))
    if 'k2' in ix:
        out['kappa_value'], out['kappa_se'] = 2 * out['k2'], 2 * out['k2_se']
        out['p_kappa'] = float(2 * stats.norm.sf(abs(out['k2'] / out['k2_se'])))
    if 'phi2' in ix:
        out['p_phi2'] = float(2 * stats.norm.sf(abs(out['phi2'] / out['phi2_se'])))
    _shares(out, th, v, names, x, dp, u, rr, off, e_fixed, e_mode, phi_mode, position, kappa, extra)
    # 2026
    ho = m[m.year.isin(holdout)].sort_values(['year', 'month']).reset_index(drop=True)
    if len(ho):
        xh, _, offh, _, _ = design_of(ho, np.ones(len(ho)))
        lp = xh @ th + offh
        out['holdout_months'] = len(ho)
        out['holdout_sum_ratio'] = float(ho['drop'].sum() / np.exp(lp).sum())
        if (ho['drop'] > 0).all():
            r = np.log(ho['drop'].to_numpy()) - lp
            n = len(r)
            mr, s_m = r.mean(), r.std(ddof=1) / np.sqrt(n)
            gbar = xh.mean(axis=0)
            s_p = float(np.sqrt(max(gbar @ v @ gbar, 0)))
            s_c = np.sqrt(s_m ** 2 + s_p ** 2)
            tq = stats.t.ppf(0.975, n - 1)
            out.update(holdout_ratio=float(np.exp(mr)), holdout_lo=float(np.exp(mr - tq * s_m)), holdout_hi=float(np.exp(mr + tq * s_m)),
                       holdout_lo_full=float(np.exp(mr - tq * s_c)), holdout_hi_full=float(np.exp(mr + tq * s_c)),
                       holdout_se_months=float(s_m), holdout_se_model=s_p, holdout_p_full=float(2 * stats.t.sf(abs(mr) / s_c, n - 1)))
    if return_fit:
        return out, est.assign(mu=mu)
    return out


def _shares(out, th, v, names, x, dp, u, rr, off, e_fixed, e_mode, phi_mode, position, kappa, extra):
    """Level, position, shape and calendar parts of the log change between the periods, with delta-method intervals."""
    k = len(names)
    ix = {n: i for i, n in enumerate(names)}
    pre, po = dp == 0, dp == 1
    u0, u1, r0, r1 = u[pre].mean(), u[po].mean(), rr[pre].mean(), rr[po].mean()
    g_tot = x[po].mean(axis=0) - x[pre].mean(axis=0)
    c_tot = float(off[po].mean() - off[pre].mean())
    g_cal = np.zeros(k)
    for n in names:
        if n.startswith('cal'):
            g_cal[ix[n]] = g_tot[ix[n]]
    g_ext = np.zeros(k)
    for n in extra:
        g_ext[ix[n]] = g_tot[ix[n]]
    refs = ['pooled'] + (['pre', 'post'] if (e_mode == 'period' or phi_mode == 'period') else [])
    tot = float(g_tot @ th + c_tot)
    out['total_ratio'] = float(np.exp(tot))
    if v is not None:
        sd = float(np.sqrt(g_tot @ v @ g_tot))
        out['total_ratio_lo'], out['total_ratio_hi'] = float(np.exp(tot - 1.96 * sd)), float(np.exp(tot + 1.96 * sd))
    for ref in refs:
        g_lev, c_lev, g_pos = np.zeros(k), 0.0, np.zeros(k)
        if e_fixed is not None:
            c_lev = c_tot
        elif e_mode == 'common':
            g_lev[ix['e']] = u1 - u0
        elif ref == 'pooled':
            g_lev[ix['e_post']], g_lev[ix['e_pre']] = u1, -u0
        else:
            g_lev[ix['e_' + ref]] = u1 - u0
        if kappa:
            g_lev[ix['k2']] = (u[po] ** 2).mean() - (u[pre] ** 2).mean()
        if position == 'linear':
            if phi_mode == 'common':
                g_pos[ix['phi']] = r1 - r0
            elif ref == 'pooled':
                g_pos[ix['phi_post']], g_pos[ix['phi_pre']] = r1, -r0
            else:
                g_pos[ix['phi_' + ref]] = r1 - r0
        elif position == 'quadratic':
            g_pos[ix['phi']] = r1 - r0
            g_pos[ix['phi2']] = (rr[po] ** 2).mean() - (rr[pre] ** 2).mean()
        g_shp = g_tot - g_lev - g_pos - g_cal - g_ext          # what is left: the change at the reference level and position
        c_shp = c_tot - c_lev
        tag = '' if ref == 'pooled' else f'_ref{ref}'
        for nm, g, c in (('level', g_lev, c_lev), ('position', g_pos, 0.0), ('shape', g_shp, c_shp), ('calendar', g_cal, 0.0)):
            val = float(g @ th + c)
            out[f'{nm}_share{tag}'] = 100 * val / tot
            if v is not None:
                gs = g / tot - val * g_tot / tot ** 2
                sd = float(np.sqrt(max(gs @ v @ gs, 0)))
                out[f'{nm}_share{tag}_lo'], out[f'{nm}_share{tag}_hi'] = 100 * (val / tot - 1.96 * sd), 100 * (val / tot + 1.96 * sd)
        val = float(g_shp @ th + c_shp)
        out[f'shape_ratio{tag}'] = float(np.exp(val))
        if v is not None:
            sd = float(np.sqrt(max(g_shp @ v @ g_shp, 0)))
            out[f'shape_ratio{tag}_lo'], out[f'shape_ratio{tag}_hi'] = float(np.exp(val - 1.96 * sd)), float(np.exp(val + 1.96 * sd))
            out[f'p_shape{tag}'] = float(2 * stats.norm.sf(abs(val / sd))) if sd > 0 else np.nan


def _blocks(months_idx, rng, block=12):
    """Circular blocks of `block` consecutive months within one period; with whole years (60 months) each block holds
    every calendar month once, so the calendar-month effects stay identified."""
    n = len(months_idx)
    nb = int(np.ceil(n / block))
    starts = rng.integers(0, n, nb)
    take = np.concatenate([(st + np.arange(block)) % n for st in starts])[:n]
    return months_idx[take]


def mm_bootstrap(ms, z, tech, scaler, B=1999, seed=20261221, block=12, stats_keys=None, prep=None, **kw):
    """Bootstrap of model (5) over circular 12-month blocks within each period. Each replicate refits the model; the
    monthly slopes carry their own first-stage noise, so resampling months covers both stages. `prep`, if given, is a
    function applied to each resampled frame before the fit (used for the two-step instrumented model)."""
    rng = np.random.default_rng(seed)
    m = _select(ms, z, tech, scaler)
    pre, post = kw.get('pre', PRE), kw.get('post', POST)
    est = m[m.year.isin(list(pre) + list(post))].sort_values(['year', 'month']).reset_index(drop=True)
    ho = m[m.year.isin([2026])]
    ipre, ipost = np.flatnonzero(est.year.isin(pre)), np.flatnonzero(est.year.isin(post))
    draws = []
    for _ in range(B):
        take = np.r_[_blocks(ipre, rng, block), _blocks(ipost, rng, block)]
        bs = pd.concat([est.iloc[take], ho], ignore_index=True)
        if prep is not None:
            bs = prep(bs)
        try:
            o = mm_fit(bs, z, tech, scaler, need_cov=False, **kw)
        except Exception:                                   # a failed fit is counted, not hidden
            draws.append({'failed': 1})
            continue
        keys = stats_keys or [kk for kk in o if not kk.startswith('_') and isinstance(o[kk], (float, int, np.floating))]
        draws.append({kk: o[kk] for kk in keys if kk in o})
    return pd.DataFrame(draws)


def first_stage_iv(ms, z, tech, endog='mp', instr='srmc', pre=PRE, post=POST):
    """First stage for the instrumented month price: ln(month price) on ln(fuel cost), period intercepts, the position
    and calendar-month effects, by OLS on the estimation months. Adds the fitted value ('lnS_iv') and the residual
    ('eta_iv') to the frame (2026 months get the 2021-25 intercept)."""
    m = ms[(ms.zone == z) & (ms.tech == tech) & ms[endog].notna() & ms[instr].notna() & (ms[endog] >= 10)].copy()
    est = m.year.isin(list(pre) + list(post))
    dp = m.year.isin(post).to_numpy(dtype=float) + m.year.isin([2026]).to_numpy(dtype=float)
    li = np.log(m[instr].to_numpy())
    rr = m.rbar.to_numpy()
    cal = np.column_stack([(m.month.to_numpy() == k).astype(float) for k in range(1, 13)])
    x = np.column_stack([1 - dp, dp, li - li[est].mean(), rr - rr[est].mean(), cal[:, 1:] - cal[:, [0]]])
    yv = np.log(m[endog].to_numpy())
    b = np.linalg.lstsq(x[est], yv[est], rcond=None)[0]
    fit = x @ b
    res = yv[est] - fit[est]
    xe = x[est]
    xtxi = np.linalg.inv(xe.T @ xe)
    vb = xtxi @ ((xe * res[:, None]).T @ (xe * res[:, None])) @ xtxi    # heteroskedasticity-robust
    m['lnS_iv'] = fit
    m['eta_iv'] = yv - fit
    return m, dict(pi=float(b[2]), pi_se=float(np.sqrt(vb[2, 2])), F=float(b[2] ** 2 / vb[2, 2]),
                   r2=float(1 - res.var() / yv[est].var()))


def iv_models(ms, z, tech, endog='mp', instr='srmc', B=1999, seed=20261221, position='linear'):
    """Model (5) by month price, with ln(month price) replaced by its fitted value from the fuel cost (plug-in) or with the
    first-stage residual added (control function); intervals from the block bootstrap of both steps."""
    m, fs = first_stage_iv(ms, z, tech, endog, instr)
    plug = mm_fit(m, z, tech, endog, position=position, lns_col='lnS_iv')
    cf = mm_fit(m, z, tech, endog, position=position, extra=('eta_iv',))

    def prep(bs):
        bs = bs.drop(columns=['lnS_iv', 'eta_iv'])
        out, _ = first_stage_iv(bs, z, tech, endog, instr)
        return out

    base_cols = [c for c in ms.columns]
    mb = m[base_cols]
    bp = mm_bootstrap(mb.assign(lnS_iv=m.lnS_iv, eta_iv=m.eta_iv), z, tech, endog, B=B, seed=seed, prep=prep,
                      position=position, lns_col='lnS_iv', stats_keys=['e', 'level_share', 'shape_ratio'])
    bc = mm_bootstrap(mb.assign(lnS_iv=m.lnS_iv, eta_iv=m.eta_iv), z, tech, endog, B=B, seed=seed + 1, prep=prep,
                      position=position, extra=('eta_iv',), stats_keys=['e', 'eta_iv', 'level_share', 'shape_ratio'])
    q = lambda s, a: float(np.nanpercentile(s, a))
    return dict(zone=z, tech=tech, endog=endog, instr=instr, first_stage_pi=fs['pi'], first_stage_pi_se=fs['pi_se'],
                first_stage_F=fs['F'], first_stage_r2=fs['r2'],
                e_plugin=plug['e'], e_plugin_boot_lo=q(bp.e, 2.5), e_plugin_boot_hi=q(bp.e, 97.5),
                level_share_plugin=plug['level_share'], level_share_plugin_boot_lo=q(bp.level_share, 2.5),
                level_share_plugin_boot_hi=q(bp.level_share, 97.5), shape_ratio_plugin=plug['shape_ratio'],
                shape_ratio_plugin_boot_lo=q(bp.shape_ratio, 2.5), shape_ratio_plugin_boot_hi=q(bp.shape_ratio, 97.5),
                e_cf=cf['e'], e_cf_boot_lo=q(bc.e, 2.5), e_cf_boot_hi=q(bc.e, 97.5), psi_cf=cf['eta_iv'],
                psi_cf_boot_lo=q(bc.eta_iv, 2.5), psi_cf_boot_hi=q(bc.eta_iv, 97.5),
                level_share_cf=cf['level_share'], shape_ratio_cf=cf['shape_ratio'],
                shape_ratio_cf_boot_lo=q(bc.shape_ratio, 2.5), shape_ratio_cf_boot_hi=q(bc.shape_ratio, 97.5),
                boot_failed=int(bp.get('failed', pd.Series(dtype=float)).fillna(0).sum() + bc.get('failed', pd.Series(dtype=float)).fillna(0).sum()))


TRIO = (('DE', 'wind'), ('DE', 'solar'), ('DK_1', 'wind'))      # the pairs whose monthly slopes are precise enough for (5)
VARIANTS = {
    'base': dict(),
    'w_none': dict(weights='none'), 'w_ssx': dict(weights='ssx'), 'w_inv_mu2': dict(weights='inv_mu2'),
    'nw0': dict(nw_lags=0), 'nw3': dict(nw_lags=3), 'nw12': dict(nw_lags=12),
    'e_period': dict(e_mode='period'), 'phi_period': dict(phi_mode='period'), 'e_phi_period': dict(e_mode='period', phi_mode='period'),
    'kappa': dict(kappa=True), 'pos_quadratic': dict(position='quadratic'), 'no_position': dict(position=None),
    'e_fixed_1': dict(e_fixed=1.0), 'e_fixed_1_no_position': dict(e_fixed=1.0, position=None),
    'no_position_unweighted': dict(position=None, weights='none'), 'e_period_no_position': dict(e_mode='period', position=None),
}


def run_monthly_variants(ms, pairs=TRIO):
    """Model (5) under every variant above, by month price and by fuel cost; each year of 2015-19 and 2021-25 left out in
    turn; and the previous month's mean price as the scaler."""
    rows = []
    for z, tech in pairs:
        for sc in ('mp', 'srmc'):
            for lab, kw in VARIANTS.items():
                o = mm_fit(ms, z, tech, sc, **kw)
                rows.append(dict(variant=lab, **{k: v for k, v in o.items() if not k.startswith('_')}))
            for yr in list(PRE) + list(POST):
                o = mm_fit(ms, z, tech, sc, drop_years=(yr,))
                rows.append(dict(variant=f'drop_{yr}', **{k: v for k, v in o.items() if not k.startswith('_')}))
        o = mm_fit(ms, z, tech, 'mp_lag')
        rows.append(dict(variant='scaler_mp_lag', **{k: v for k, v in o.items() if not k.startswith('_')}))
    return pd.DataFrame(rows)


def run_monthly_bootstrap(ms, pairs=TRIO, B=1999, seed=20261221):
    """Percentile intervals of the paper's model (5) from the 12-month block bootstrap, next to the sandwich intervals."""
    keys = ['e', 'phi', 'level_share', 'position_share', 'shape_share', 'shape_ratio', 'total_ratio']
    rows = []
    for z, tech in pairs:
        for sc in ('mp', 'srmc'):
            base = mm_fit(ms, z, tech, sc)
            dr = mm_bootstrap(ms, z, tech, sc, B=B, seed=seed, stats_keys=keys, position='linear')
            row = dict(zone=z, tech=tech, scaler=sc, B=B, seed=seed, block_months=12,
                       failed=int(dr['failed'].fillna(0).sum()) if 'failed' in dr else 0)
            for k in keys:
                x = dr[k].dropna()
                row[k] = base[k]
                row[k + '_boot_lo'], row[k + '_boot_hi'] = float(np.percentile(x, 2.5)), float(np.percentile(x, 97.5))
                row[k + '_boot_se'] = float(x.std(ddof=1))
                if k + '_lo' in base:
                    row[k + '_sandwich_lo'], row[k + '_sandwich_hi'] = base[k + '_lo'], base[k + '_hi']
            rows.append(row)
    return pd.DataFrame(rows)


def residual_months(ms, z, tech, scaler, **kw):
    """Mean log ratio of actual to fitted monthly drops by group of months, from the paper's model (5) with position:
    January-September and October-December of 2025 (before and after the switch to 15-minute day-ahead products on
    1 October 2025), October-December 2024 and the 2026 holdout months."""
    o, est = mm_fit(ms, z, tech, scaler, return_fit=True, **kw)
    est = est[est['drop'] > 0]
    lr = np.log(est['drop'] / est.mu)
    rows = []
    for lab, mask in (('2025_jan_sep', (est.year == 2025) & (est.month <= 9)), ('2025_oct_dec', (est.year == 2025) & (est.month >= 10)),
                      ('2024_oct_dec', (est.year == 2024) & (est.month >= 10)), ('2023_oct_dec', (est.year == 2023) & (est.month >= 10))):
        r = lr[mask]
        rows.append(dict(zone=z, tech=tech, scaler=scaler, months=lab, n=len(r), mean_log_ratio=float(r.mean()),
                         ratio=float(np.exp(r.mean())), se=float(r.std(ddof=1) / np.sqrt(len(r))) if len(r) > 1 else np.nan))
    rows.append(dict(zone=z, tech=tech, scaler=scaler, months='2026_holdout', n=o.get('holdout_months'),
                     mean_log_ratio=float(np.log(o['holdout_ratio'])) if 'holdout_ratio' in o else np.nan,
                     ratio=o.get('holdout_ratio'), se=o.get('holdout_se_months')))
    return pd.DataFrame(rows)


# ------------------------------------------------------------------------------------------------
# 2. German solar: regression weights against output weights on the same fitted curve
# ------------------------------------------------------------------------------------------------
def _hinge(r, knots):
    return np.column_stack([r] + [np.clip(r - k, 0, None) for k in knots])


def _seg_len(r, knots):
    """l_j(R) with f(R) = const + sum_j c_j l_j(R) for a piecewise-linear f with segment slopes c_j."""
    edges = np.r_[-np.inf, knots, np.inf]
    nseg = len(knots) + 1
    out = np.zeros((len(r), nseg))
    for j in range(nseg):
        lo, hi = edges[j], edges[j + 1]
        if j == 0:
            out[:, j] = np.minimum(r, hi) - hi
        elif j == nseg - 1:
            out[:, j] = np.maximum(r, lo) - lo
        else:
            out[:, j] = np.clip(r, lo, hi) - lo
    return out


def _partial(d, mat, fe):
    """Take out the paper's fixed effects ('base': month-by-year, hour, weekday) or month-by-year x hour and weekday ('mxh')."""
    if fe == 'base':
        q, _ = np.linalg.qr(pa.fe_design(d))
        return mat - q @ (q.T @ mat)
    cell = pd.factorize(d.local_year * 10000 + d.local_month * 100 + d.local_hour)[0]
    wday = pd.factorize(d.local_weekday)[0]
    return rc.demean_groups(mat, [cell, wday])


def _curve_sample(s, z, scaler):
    d = pa.zone_data(s, z)
    return d[d.resid.notna() & d[scaler].notna() & (d[scaler] >= 10)]


def solar_weights(s, medload, z='DE', tech='solar', scaler='mp', fe='base', frac=0.08, low_gw=22.0, high_gw=58.0):
    """For each period: the linear scaled slope of the technology (price on wind, solar and load with the fixed effects),
    the same slope recomputed as the projection of the fitted curve on the technology's own variation
    (sum_j nu_j c_j, nu_j = -sum_t s~_t l_j(R_t) / sum_t s~_t^2, with s~ the output net of the fixed effects and the other
    regressors; the nu_j sum to one), and the output-weighted slope G = sum_j omega_j c_j of the paper. Both are weighted
    means of the same segment slopes c_j; the weights by residual-load band show where each looks."""
    step = frac * medload[z]
    d0 = _curve_sample(s, z, scaler)
    regs = pa.REGS[z]
    res, seg_rows = {}, []
    for lab, yrs in (('pre', PRE), ('post', POST)):
        d = d0[d0.local_year.isin(yrs)].sort_values('t').reset_index(drop=True)
        kn, lo, hi = pa.knots_for(d, step)
        r = d.resid.to_numpy()
        hb = _hinge(r, kn)
        zm = _partial(d, np.column_stack([100 * d.price.to_numpy() / d[scaler].to_numpy(), hb, d[regs].to_numpy(dtype=float)]), fe)
        yv, ht, xt = zm[:, 0], zm[:, 1:1 + hb.shape[1]], zm[:, 1 + hb.shape[1]:]
        sl = np.cumsum(np.linalg.lstsq(ht, yv, rcond=None)[0])
        bl = np.linalg.lstsq(xt, yv, rcond=None)[0]
        it = regs.index(tech)
        io = [i for i in range(len(regs)) if i != it]
        st = xt[:, it] - xt[:, io] @ np.linalg.lstsq(xt[:, io], xt[:, it], rcond=None)[0]
        nu = -(st @ _seg_len(r, kn)) / (st @ st)
        w = d[tech].to_numpy(dtype=float)
        keep = (r >= lo) & (r <= hi) & (w > 0)
        om = np.bincount(pa.seg_of(r[keep], np.r_[-np.inf, kn, np.inf]), weights=w[keep], minlength=len(sl))
        om = om / om.sum()
        e_lo, e_hi = np.r_[lo, kn], np.r_[kn, hi]
        mid = (e_lo + e_hi) / 2
        band = np.where(mid < low_gw, 'low', np.where(mid < high_gw, 'middle', 'high'))
        res[lab] = dict(drop_lin=float(-bl[it]), drop_proj=float(nu @ sl), G=float(om @ sl), nu_sum=float(nu.sum()),
                        **{f'nu_{b}': float(nu[band == b].sum()) for b in ('low', 'middle', 'high')},
                        **{f'omega_{b}': float(om[band == b].sum()) for b in ('low', 'middle', 'high')},
                        **{f'slope_{b}_nu': float((nu[band == b] @ sl[band == b]) / nu[band == b].sum()) if abs(nu[band == b].sum()) > 1e-9 else np.nan
                           for b in ('low', 'middle', 'high')},
                        **{f'slope_{b}_omega': float((om[band == b] @ sl[band == b]) / om[band == b].sum()) if om[band == b].sum() > 1e-9 else np.nan
                           for b in ('low', 'middle', 'high')})
        for j in range(len(sl)):
            seg_rows.append(dict(zone=z, tech=tech, scaler=scaler, fe=fe, period=lab, r_lo=e_lo[j], r_hi=e_hi[j], slope=sl[j],
                                 nu=nu[j], omega=om[j]))
    row = dict(zone=z, tech=tech, scaler=scaler, fe=fe)
    for lab in ('pre', 'post'):
        for kk, vv in res[lab].items():
            row[f'{kk}_{lab}'] = vv
    for kk in ('drop_lin', 'drop_proj', 'G'):
        row[f'{kk}_ratio'] = res['post'][kk] / res['pre'][kk]
    return row, pd.DataFrame(seg_rows)


# ------------------------------------------------------------------------------------------------
# 3. a supply curve whose segment slopes need not scale with the level
# ------------------------------------------------------------------------------------------------
def curve_separable(s, medload, z='DE', scaler='mp', fe='base', frac=0.08, low_gw=22.0, high_gw=58.0, lags=168,
                    techs=('solar', 'wind'), levels=(60.0, 80.0, 100.0)):
    """Euro price on a piecewise-linear function of residual load whose segment slopes are A_j + B_j S_m: A_j is the part
    that does not scale with the monthly level S_m, B_j the part that does (proportional scaling: A_j = 0). Fixed
    effects: month-by-year, hour and weekday, each hour and weekday effect also allowed to scale with S_m ('base'), or
    month-by-year x hour and weekday ('mxh'). Newey-West covariance, 168 hours. Reports A_j and B_j by segment, Wald
    tests of A_j = 0 in the low, middle and high bands, and the position-shape split on this curve evaluated at the
    2015-19 and 2021-25 mean levels, at the middle of the range of levels that both periods' months reach ('overlap'),
    and at the fixed `levels`, in percent of that level per GW. Values outside a period's own range of monthly levels
    extrapolate that period's curve."""
    step = frac * medload[z]
    d0 = _curve_sample(s, z, scaler)
    cur, seg_rows, test_rows = {}, [], []
    for lab, yrs in (('pre', PRE), ('post', POST)):
        d = d0[d0.local_year.isin(yrs)].sort_values('t').reset_index(drop=True)
        kn, lo, hi = pa.knots_for(d, step)
        r, sv = d.resid.to_numpy(), d[scaler].to_numpy(dtype=float)
        hb = _hinge(r, kn)
        mat = np.column_stack([d.price.to_numpy(dtype=float), hb, hb * sv[:, None]])
        if fe == 'base':
            hrs = pd.get_dummies(d.local_hour, drop_first=True).to_numpy(dtype=float)
            wds = pd.get_dummies(d.local_weekday, drop_first=True).to_numpy(dtype=float)
            q, _ = np.linalg.qr(np.column_stack([pa.fe_design(d), hrs * sv[:, None], wds * sv[:, None]]))
            mt = mat - q @ (q.T @ mat)
        else:
            mt = _partial(d, mat, 'mxh')
        yv, xv = mt[:, 0], mt[:, 1:]
        xtxi = np.linalg.inv(xv.T @ xv)
        cf = xtxi @ xv.T @ yv
        v = xtxi @ pa.hac_omega(xv * (yv - xv @ cf)[:, None], d.t.to_numpy(), lags) @ xtxi
        ns = hb.shape[1]
        lt = np.tril(np.ones((ns, ns)))
        tm = np.block([[lt, np.zeros((ns, ns))], [np.zeros((ns, ns)), lt]])
        ab, vab = tm @ cf, tm @ v @ tm.T
        e_lo, e_hi = np.r_[lo, kn], np.r_[kn, hi]
        mid = (e_lo + e_hi) / 2
        band = np.where(mid < low_gw, 'low', np.where(mid < high_gw, 'middle', 'high'))
        smon = d.groupby(['local_year', 'local_month'])[scaler].first()
        sbar = float(smon.mean())
        cur[lab] = dict(A=ab[:ns], B=ab[ns:], V=vab, edges=np.r_[-np.inf, kn, np.inf], lo=lo, hi=hi, band=band, sbar=sbar, d=d,
                        smin=float(smon.min()), smax=float(smon.max()))
        for j in range(ns):
            seg_rows.append(dict(zone=z, scaler=scaler, fe=fe, period=lab, r_lo=e_lo[j], r_hi=e_hi[j], band=band[j],
                                 A=ab[j], A_se=np.sqrt(vab[j, j]), B_pct=100 * ab[ns + j], B_pct_se=100 * np.sqrt(vab[ns + j, ns + j]),
                                 slope_at_mean_level_pct=100 * (ab[j] + ab[ns + j] * sbar) / sbar,
                                 nonscaling_share_at_mean_level=ab[j] / (ab[j] + ab[ns + j] * sbar)))
        for b in ('low', 'middle', 'high'):
            idx = np.flatnonzero(band == b)
            if len(idx) == 0:
                continue
            a_b, v_b = ab[idx], vab[np.ix_(idx, idx)]
            wald = float(a_b @ np.linalg.solve(v_b, a_b))
            # hours-weighted mean of A over the band, with its standard error
            hrs_in = np.bincount(pa.seg_of(r, np.r_[-np.inf, kn, np.inf]), minlength=ns)[idx].astype(float)
            wb = hrs_in / hrs_in.sum()
            test_rows.append(dict(zone=z, scaler=scaler, fe=fe, period=lab, band=b, segments=len(idx), wald=wald, df=len(idx),
                                  p=float(stats.chi2.sf(wald, len(idx))), A_mean=float(wb @ a_b), A_mean_se=float(np.sqrt(wb @ v_b @ wb)),
                                  B_mean_pct=float(100 * wb @ ab[ns + idx]), mean_level=sbar))

    def weights(cv, dd, tech):
        rr, w = dd.resid.to_numpy(), dd[tech].to_numpy(dtype=float)
        keep = (rr >= cv['lo']) & (rr <= cv['hi']) & (w > 0)
        a = np.bincount(pa.seg_of(rr[keep], cv['edges']), weights=w[keep], minlength=len(cv['A']))
        return a / a.sum()

    split_rows = []
    c0, c1 = cur['pre'], cur['post']
    lo_ov, hi_ov = max(c0['smin'], c1['smin']), min(c0['smax'], c1['smax'])
    refs = [('pre_level', c0['sbar']), ('post_level', c1['sbar'])]
    if hi_ov > lo_ov:
        refs.append(('overlap', (lo_ov + hi_ov) / 2))
    refs += [(f'level_{lv:g}', float(lv)) for lv in levels]
    for tech in techs:
        w00, w10, w11 = weights(c0, c0['d'], tech), weights(c1, c0['d'], tech), weights(c1, c1['d'], tech)
        for ref_lab, sref in refs:
            n0, n1 = len(c0['A']), len(c1['A'])
            # gradients w.r.t. [A0, B0] and [A1, B1], in percent of the reference level
            f = 100 / sref
            g_pos1 = np.r_[(w11 - w10), (w11 - w10) * sref] * f
            g_shp1, g_shp0 = np.r_[w10, w10 * sref] * f, -np.r_[w00, w00 * sref] * f
            g_g1, g_g0 = np.r_[w11, w11 * sref] * f, np.r_[w00, w00 * sref] * f
            th1, th0 = np.r_[c1['A'], c1['B']], np.r_[c0['A'], c0['B']]
            pos, shp = float(g_pos1 @ th1), float(g_shp1 @ th1 + g_shp0 @ th0)
            gpre, gpost = float(g_g0 @ th0), float(g_g1 @ th1)
            se_pos = float(np.sqrt(g_pos1 @ c1['V'] @ g_pos1))
            se_shp = float(np.sqrt(g_shp1 @ c1['V'] @ g_shp1 + g_shp0 @ c0['V'] @ g_shp0))
            se_tot = float(np.sqrt(g_g1 @ c1['V'] @ g_g1 + g_g0 @ c0['V'] @ g_g0))
            split_rows.append(dict(zone=z, tech=tech, scaler=scaler, fe=fe, reference=ref_lab, level=sref,
                                   pre_range=f'{c0["smin"]:.1f}-{c0["smax"]:.1f}', post_range=f'{c1["smin"]:.1f}-{c1["smax"]:.1f}',
                                   G_pre=gpre, G_post=gpost,
                                   total=gpost - gpre, total_lo=gpost - gpre - 1.96 * se_tot, total_hi=gpost - gpre + 1.96 * se_tot,
                                   position=pos, position_lo=pos - 1.96 * se_pos, position_hi=pos + 1.96 * se_pos,
                                   shape=shp, shape_lo=shp - 1.96 * se_shp, shape_hi=shp + 1.96 * se_shp))
    return pd.DataFrame(seg_rows), pd.DataFrame(test_rows), pd.DataFrame(split_rows)


# ------------------------------------------------------------------------------------------------
# 4. bootstrap of the position-shape split over whole months
# ------------------------------------------------------------------------------------------------
def _month_stats(d, scaler, knots, lo, hi, fe, techs, other_curves=()):
    """Per-month cross-products for the curve fit, after the within-month (base) or within month-hour (mxh) means are
    taken out; the hour and weekday (base) or weekday (mxh) effects are then removed from the summed cross-products, so
    any integer weighting of months gives the exact fit on the resampled months. Also each month's output by curve
    segment, for this period's curve and for any other curve given (edges, lo, hi)."""
    d = d.sort_values('t').reset_index(drop=True)
    r = d.resid.to_numpy()
    zmat = np.column_stack([100 * d.price.to_numpy() / d[scaler].to_numpy(), _hinge(r, knots)])
    mon = pd.factorize(d.local_year * 100 + d.local_month, sort=True)[0]
    if fe == 'base':
        grp = mon
        dmat = np.column_stack([pd.get_dummies(d.local_hour, drop_first=True).to_numpy(dtype=float),
                                pd.get_dummies(d.local_weekday, drop_first=True).to_numpy(dtype=float)])
    else:
        grp = pd.factorize(d.local_year * 10000 + d.local_month * 100 + d.local_hour)[0]
        dmat = pd.get_dummies(d.local_weekday, drop_first=True).to_numpy(dtype=float)

    def demean(mat):
        cnt = np.bincount(grp)
        means = np.column_stack([np.bincount(grp, weights=mat[:, j]) / cnt for j in range(mat.shape[1])])
        return mat - means[grp]

    zd, dd = demean(zmat), demean(dmat)
    nm = mon.max() + 1
    zz = np.zeros((nm, zd.shape[1], zd.shape[1]))
    dz = np.zeros((nm, dd.shape[1], zd.shape[1]))
    ddm = np.zeros((nm, dd.shape[1], dd.shape[1]))
    for mi in range(nm):
        sel = mon == mi
        zz[mi], dz[mi], ddm[mi] = zd[sel].T @ zd[sel], dd[sel].T @ zd[sel], dd[sel].T @ dd[sel]
    curves = [(np.r_[-np.inf, knots, np.inf], lo, hi)] + list(other_curves)
    segout = {}
    for ci, (edges, clo, chi) in enumerate(curves):
        for tech in techs:
            w = d[tech].to_numpy(dtype=float)
            keep = (r >= clo) & (r <= chi) & (w > 0)
            seg = pa.seg_of(r, edges)
            mat = np.zeros((nm, len(edges) - 1))
            np.add.at(mat, (mon[keep], seg[keep]), w[keep])
            segout[(ci, tech)] = mat
    return dict(zz=zz, dz=dz, dd=ddm, segout=segout, months=nm)


def _fit_weighted(st, wts):
    zz = np.einsum('m,mij->ij', wts, st['zz'])
    dz = np.einsum('m,mij->ij', wts, st['dz'])
    ddm = np.einsum('m,mij->ij', wts, st['dd'])
    sm = zz - dz.T @ np.linalg.solve(ddm, dz)
    c = np.linalg.solve(sm[1:, 1:], sm[1:, 0])
    return np.cumsum(c)


def decomp_bootstrap(s, medload, z='DE', techs=('solar', 'wind'), scalers=('mp', 'srmc'), fe='base', B=1999, seed=20261221,
                     frac=0.08):
    """Position-shape split of the paper with intervals from a bootstrap that draws whole months with replacement
    within each period: each replicate refits both curves and recomputes all output weights, so the dependence between
    the fitted curve and where the output sits is kept. With every month drawn once, the point estimates equal the
    paper's. Percentile intervals."""
    rng = np.random.default_rng(seed)
    step = frac * medload[z]
    rows, draws_all = [], []
    for sc in scalers:
        d0 = _curve_sample(s, z, sc)
        dp, dq = d0[d0.local_year.isin(PRE)], d0[d0.local_year.isin(POST)]
        kp, lop, hip = pa.knots_for(dp, step)
        kq, loq, hiq = pa.knots_for(dq, step)
        post_curve = (np.r_[-np.inf, kq, np.inf], loq, hiq)
        stp = _month_stats(dp, sc, kp, lop, hip, fe, techs, other_curves=(post_curve,))
        stq = _month_stats(dq, sc, kq, loq, hiq, fe, techs)

        def split(wp, wq):
            s0, s1 = _fit_weighted(stp, wp), _fit_weighted(stq, wq)
            out = {}
            for tech in techs:
                a00 = wp @ stp['segout'][(0, tech)]
                a10 = wp @ stp['segout'][(1, tech)]
                a11 = wq @ stq['segout'][(0, tech)]
                a00, a10, a11 = a00 / a00.sum(), a10 / a10.sum(), a11 / a11.sum()
                gp, gq, gm = a00 @ s0, a11 @ s1, a10 @ s1
                out[tech] = dict(G_pre=gp, G_post=gq, total=gq - gp, position=gq - gm, shape=gm - gp)
            return out

        point = split(np.ones(stp['months']), np.ones(stq['months']))
        reps = {t: [] for t in techs}
        for _ in range(B):
            wp = np.bincount(rng.integers(0, stp['months'], stp['months']), minlength=stp['months']).astype(float)
            wq = np.bincount(rng.integers(0, stq['months'], stq['months']), minlength=stq['months']).astype(float)
            o = split(wp, wq)
            for t in techs:
                reps[t].append(o[t])
        for t in techs:
            dr = pd.DataFrame(reps[t])
            row = dict(zone=z, tech=t, scaler=sc, fe=fe, B=B, seed=seed, **point[t])
            for kk in ('total', 'position', 'shape', 'G_pre', 'G_post'):
                row[f'{kk}_lo'], row[f'{kk}_hi'] = float(np.percentile(dr[kk], 2.5)), float(np.percentile(dr[kk], 97.5))
                row[f'{kk}_boot_se'] = float(dr[kk].std(ddof=1))
            rows.append(row)
            draws_all.append(dr.assign(zone=z, tech=t, scaler=sc, fe=fe))
    return pd.DataFrame(rows), pd.concat(draws_all, ignore_index=True)


# ------------------------------------------------------------------------------------------------
# 5. Table II inference
# ------------------------------------------------------------------------------------------------
def _ratio_parts(res, tech, y):
    i0, i1 = pa.coef_pos(res, y, ('pre', tech)), pa.coef_pos(res, y, ('post', tech))
    b0, b1 = res['beta'].loc[('pre', tech), y], res['beta'].loc[('post', tech), y]
    v = res['V']
    return b0, b1, v[i0, i0], v[i1, i1], v[i0, i1]


def log_ratio(b0, b1, v0, v1, c01, q=1.959963984540054):
    """Ratio b1/b0 with an interval built on its log (delta method on ln b1 - ln b0), next to the paper's delta-method
    interval on the ratio itself and Fieller's interval."""
    r = b1 / b0
    lr = np.log(r)
    se_lr = np.sqrt(v1 / b1 ** 2 + v0 / b0 ** 2 - 2 * c01 / (b0 * b1))
    se_r = abs(r) * se_lr
    # Fieller: values rho with (b1 - rho b0)^2 <= q^2 (v1 - 2 rho c01 + rho^2 v0)
    a = b0 ** 2 - q ** 2 * v0
    bq = -2 * (b0 * b1 - q ** 2 * c01)
    c = b1 ** 2 - q ** 2 * v1
    disc = bq ** 2 - 4 * a * c
    fl, fh = ((-bq - np.sqrt(disc)) / (2 * a), (-bq + np.sqrt(disc)) / (2 * a)) if (a > 0 and disc >= 0) else (np.nan, np.nan)
    return dict(ratio=r, log_ratio=lr, se_log_ratio=se_lr, ratio_lo_log=np.exp(lr - q * se_lr), ratio_hi_log=np.exp(lr + q * se_lr),
                ratio_lo_delta=r - q * se_r, ratio_hi_delta=r + q * se_r, ratio_lo_fieller=min(fl, fh), ratio_hi_fieller=max(fl, fh),
                z_equal=(b1 - b0) / np.sqrt(v0 + v1 - 2 * c01), p_equal=2 * stats.norm.sf(abs((b1 - b0) / np.sqrt(v0 + v1 - 2 * c01))),
                p_log=2 * stats.norm.sf(abs(lr / se_lr)))


def ratio_table(s25):
    """Table II with intervals on the log ratio (and the paper's delta-method and Fieller intervals beside them)."""
    rows = []
    for z in pa.ZONES:
        d = pa.zone_data(s25, z)
        for sc in (None, 'mp', 'srmc'):
            r = pa.prepost(d, z, sc)
            yv = r['ys'][-1]
            for _, tech in [p for p in pa.PAIRS if p[0] == z]:
                b0, b1, v0, v1, c01 = _ratio_parts(r, tech, yv)
                rows.append(dict(zone=z, tech=tech, scaler=sc or 'absolute', pre=-b0, post=-b1, **log_ratio(b0, b1, v0, v1, c01)))
    return pd.DataFrame(rows)


def forecast_ratio_table(s25):
    """The forecast column of Table II with log-ratio intervals."""
    rows = []
    for z in pa.ZONES:
        fregs = [r + '_fc' for r in pa.REGS[z]]
        d = s25[s25.zone_id == z].dropna(subset=['price'] + fregs).sort_values('t').reset_index(drop=True)
        for sc in (None, 'mp', 'srmc'):
            r = pa.prepost(d, z, sc, regs=fregs)
            yv = r['ys'][-1]
            for _, tech in [p for p in pa.PAIRS if p[0] == z]:
                b0, b1, v0, v1, c01 = _ratio_parts(r, tech + '_fc', yv)
                rows.append(dict(zone=z, tech=tech, scaler=sc or 'absolute', **log_ratio(b0, b1, v0, v1, c01)))
    return pd.DataFrame(rows)


def spec_log_intervals(s25, zones=('DE', 'DK_1', 'IT_NORD')):
    """Log-ratio intervals for the month-clustered and month-by-year x hour versions of the main model (quoted in the
    text next to Table II's intervals)."""
    rows = []
    for z in zones:
        d0 = pa.zone_data(s25, z)
        for sc in ('mp', 'srmc'):
            for lab, r in (('month_clusters', rc.prepost_spec(d0, z, sc, cluster=True)), ('month_year_x_hour', rc.prepost_absorbed(d0, z, sc))):
                for _, tech in [p for p in pa.PAIRS if p[0] == z]:
                    b0, b1, v0, v1, c01 = _ratio_parts(r, tech, 'p_s')
                    rows.append(dict(spec=lab, zone=z, tech=tech, scaler=sc, **log_ratio(b0, b1, v0, v1, c01)))
        ra = rc.prepost_absorbed(d0, z)
        for _, tech in [p for p in pa.PAIRS if p[0] == z]:
            b0, b1, v0, v1, c01 = _ratio_parts(ra, tech, 'price')
            rows.append(dict(spec='month_year_x_hour', zone=z, tech=tech, scaler='absolute', **log_ratio(b0, b1, v0, v1, c01)))
    return pd.DataFrame(rows)


def _webb(rng, shape):
    vals = np.array([-np.sqrt(1.5), -1.0, -np.sqrt(0.5), np.sqrt(0.5), 1.0, np.sqrt(1.5)])
    return vals[rng.integers(0, 6, shape)]


def wild_cluster(y, x, names, tech, clusters, B=9999, seed=20261221, dist='rademacher'):
    """Wild cluster bootstrap-t of equal pre and post slopes of `tech` (restricted residuals: the null is imposed),
    CR1 variance, on data from which the fixed effects were already taken out. Returns the CR1 t statistic, its
    normal p-value and the bootstrap p-value (symmetric)."""
    rng = np.random.default_rng(seed)
    k = x.shape[1]
    c = np.zeros(k)
    c[names.index(('post', tech))], c[names.index(('pre', tech))] = 1, -1
    minv = np.linalg.inv(x.T @ x)
    beta = minv @ x.T @ y
    g = pd.factorize(pd.Series(clusters))[0]
    ng = g.max() + 1
    fac = ng / (ng - 1)
    q = minv @ c
    su = np.zeros((ng, k))
    np.add.at(su, g, x * (y - x @ beta)[:, None])
    t0 = float(c @ beta / np.sqrt(fac * np.sum((su @ q) ** 2)))
    beta_r = beta - q * (c @ beta) / (c @ q)
    sr = np.zeros((ng, k))
    np.add.at(sr, g, x * (y - x @ beta_r)[:, None])
    hq = np.zeros((ng, k))
    np.add.at(hq, g, x * (x @ q)[:, None])
    a = sr @ q
    tb = np.empty(B)
    for lo_i in range(0, B, 2000):                          # in chunks, to keep memory small
        nb = min(2000, B - lo_i)
        vv = rng.choice([-1.0, 1.0], size=(nb, ng)) if dist == 'rademacher' else _webb(rng, (nb, ng))
        delta = (vv @ sr) @ minv
        sg = vv * a[None, :] - delta @ hq.T
        tb[lo_i:lo_i + nb] = (vv @ a) / np.sqrt(fac * np.sum(sg ** 2, axis=1))
    return dict(t_cr1=t0, p_cr1=float(2 * stats.norm.sf(abs(t0))), p_boot=float((1 + np.sum(np.abs(tb) >= abs(t0))) / (B + 1)),
                clusters=int(ng), B=B, seed=seed, dist=dist)


def run_wild_cluster(s25, B=9999, seed=20261221):
    """The ten scaled comparisons of Table II: wild cluster bootstrap with month-by-year clusters (Rademacher weights)
    and with year clusters (Webb's six-point weights, suited to few clusters)."""
    rows = []
    for z in pa.ZONES:
        d0 = pa.zone_data(s25, z)
        for sc in ('mp', 'srmc'):
            d = rc.scaled_frame(d0, sc)
            x, idx = pa.design(d, pa.REGS[z], d.local_year.map(pa.per))
            q, _ = np.linalg.qr(pa.fe_design(d))
            mm = np.column_stack([d.p_s.to_numpy(dtype=float), x])
            mm = mm - q @ (q.T @ mm)
            yv, xv, names = mm[:, 0], mm[:, 1:], list(idx)
            for _, tech in [p for p in pa.PAIRS if p[0] == z]:
                for lab, cl, dist in (('month', (d.local_year * 100 + d.local_month).to_numpy(), 'rademacher'),
                                      ('year', d.local_year.to_numpy(), 'webb')):
                    o = wild_cluster(yv, xv, names, tech, cl, B=B, seed=seed, dist=dist)
                    rows.append(dict(zone=z, tech=tech, scaler=sc, cluster=lab, **o))
    return pd.DataFrame(rows)


def equivalence_log(lr, se, df=None, margins=(0.10, 0.15, 0.20)):
    """Two one-sided tests that the ratio lies within [1 - m, 1 + m], on the log scale; the smallest margin passed at
    the 5% level is the largest distance from 1 of the 90% interval exp(ln r -/+ q se)."""
    q90 = stats.norm.ppf(0.95) if df is None else stats.t.ppf(0.95, df)
    sf = stats.norm.sf if df is None else (lambda u: stats.t.sf(u, df))
    lo90, hi90 = np.exp(lr - q90 * se), np.exp(lr + q90 * se)
    out = dict(ratio=float(np.exp(lr)), lo90=float(lo90), hi90=float(hi90), smallest_margin=float(max(1 - lo90, hi90 - 1)))
    for m in margins:
        out[f'p_tost_{int(round(100 * m))}'] = float(max(sf((lr - np.log(1 - m)) / se), sf((np.log(1 + m) - lr) / se)))
    return out


def run_equivalence_log(s25, yearly, zone='DE'):
    """Equivalence tests of the German scaled ratios on the log scale: Newey-West, month-clustered and years-as-observations."""
    rows = []
    d0 = pa.zone_data(s25, zone)
    for sc in ('mp', 'srmc'):
        r_nw = pa.prepost(d0, zone, sc)
        r_cl = rc.prepost_spec(d0, zone, sc, cluster=True)
        for tech in ('wind', 'solar'):
            for basis, r in (('newey_west', r_nw), ('month_clusters', r_cl)):
                b0, b1, v0, v1, c01 = _ratio_parts(r, tech, 'p_s')
                lr = np.log(b1 / b0)
                se = np.sqrt(v1 / b1 ** 2 + v0 / b0 ** 2 - 2 * c01 / (b0 * b1))
                rows.append(dict(tech=tech, scaler=sc, basis=basis, **equivalence_log(lr, se)))
            y = yearly[(yearly.zone == zone) & (yearly.tech == tech) & (yearly.kind == sc)].set_index('year')
            a, b = -y.loc[2015:2019, 'slope'], -y.loc[2021:2025, 'slope']
            va, vb = a.var(ddof=1) / len(a), b.var(ddof=1) / len(b)
            dfw = (va + vb) ** 2 / (va ** 2 / (len(a) - 1) + vb ** 2 / (len(b) - 1))
            lr = np.log(b.mean() / a.mean())
            se = np.sqrt(vb / b.mean() ** 2 + va / a.mean() ** 2)
            rows.append(dict(tech=tech, scaler=sc, basis='years_as_obs', df=dfw, **equivalence_log(lr, se, df=dfw),
                             ratio_lo95=float(np.exp(lr - stats.t.ppf(0.975, dfw) * se)), ratio_hi95=float(np.exp(lr + stats.t.ppf(0.975, dfw) * se))))
    return pd.DataFrame(rows)


def year_level_log(yearly):
    """The years-as-observations check of Table IV with the interval on the log ratio (Welch degrees of freedom)."""
    rows = []
    for z, tech in pa.PAIRS:
        for kind in ('absolute', 'mp', 'srmc'):
            y = yearly[(yearly.zone == z) & (yearly.tech == tech) & (yearly.kind == kind)].set_index('year')
            a, b = -y.loc[2015:2019, 'slope'], -y.loc[2021:2025, 'slope']
            va, vb = a.var(ddof=1) / len(a), b.var(ddof=1) / len(b)
            dfw = (va + vb) ** 2 / (va ** 2 / (len(a) - 1) + vb ** 2 / (len(b) - 1))
            lr = np.log(b.mean() / a.mean())
            se = np.sqrt(vb / b.mean() ** 2 + va / a.mean() ** 2)
            qq = stats.t.ppf(0.975, dfw)
            rows.append(dict(zone=z, tech=tech, kind=kind, ratio=float(np.exp(lr)), ratio_lo_log=float(np.exp(lr - qq * se)),
                             ratio_hi_log=float(np.exp(lr + qq * se)), df=dfw, p_welch=float(stats.ttest_ind(b, a, equal_var=False).pvalue)))
    return pd.DataFrame(rows)
