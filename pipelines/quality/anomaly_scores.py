"""Isolation Forest anomaly scores per zone (quality layer, part B).

What it is, in plain words: the forest builds many random decision trees that try to isolate single hours; an hour that is easy to
isolate (few random cuts) has an unusual COMBINATION of values, for example a price far from its month together with a load and wind
that would not explain it. The score is higher for more unusual hours. It does not know why an hour is unusual, and a high score is
not an error: real market events score high too. It complements the rules in quality_rules.py, which catch persistent faults (stuck
runs, zero runs, night solar) that look normal one hour at a time.

One model per zone, trained on the whole history of that zone (a description of the data we have, not a forecast). Features: price as a
robust z-score (so the 2021-22 gas crisis does not dominate), load, total wind, solar (not for a zone without a solar series), and hour and
weekday as sine/cosine pairs. All features are standardised, only hours with every feature present are scored, the seed is fixed, and
numpy arrays go into scikit-learn (pandas 3 is only used to read the table). The temporal variants tried on 6 Nov 2026 (change from the
previous hour, rolling 6-hour spread) moved the top anomalies towards dawn and dusk and were not adopted; see docs/data_dictionary.md 12.
"""

from __future__ import annotations

import hashlib
import logging
from collections.abc import Sequence

import numpy as np
import pandas as pd
import sklearn
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler

from pipelines.common.config import QualityConfig

logger = logging.getLogger(__name__)

MAD_TO_SIGMA = 1.4826
READ_COLUMNS = ("zone_id", "utc_timestamp", "price_eur_mwh", "load_actual_mw", "wind_total_actual_mw", "solar_actual_mw")
SCORE_COLUMNS = ("zone_id", "utc_timestamp", "anomaly_score", "is_anomaly", "model_version")
KNOWN_SEVERITIES = ("error", "warning")  # persistent faults and impossible values; spikes and forecast gaps are information, not faults
TOP_RANKS = (10, 50)


def price_robust_z(price: pd.Series, window_hours: int, mad_floor: float) -> pd.Series:
    """(price - rolling median) / (1.4826 * rolling MAD), centred window, MAD at least `mad_floor` EUR/MWh.

    Why: a price level that shifts for months (the 2021-22 gas crisis) would otherwise make every hour of that period "unusual". The
    floor keeps flat stretches (a month near 0 EUR/MWh) from turning a small wiggle into a huge z. The window needs a quarter of its
    hours to score a value.
    """
    min_periods = max(2, window_hours // 4)
    med = price.rolling(window_hours, center=True, min_periods=min_periods).median()
    mad = (price - med).abs().rolling(window_hours, center=True, min_periods=min_periods).median()
    return (price - med) / (MAD_TO_SIGMA * mad.clip(lower=mad_floor))


def build_features(zone_df: pd.DataFrame, qc: QualityConfig) -> pd.DataFrame:
    """The model's feature frame for one zone (index as the input). A column with no value at all in the zone (NO_2 solar) is dropped."""
    ts = pd.to_datetime(zone_df["utc_timestamp"], utc=True)
    hour, weekday = ts.dt.hour, ts.dt.weekday
    features = pd.DataFrame(
        {
            "price_z": price_robust_z(zone_df["price_eur_mwh"], qc.if_price_window_hours, qc.if_price_mad_floor),
            "load": zone_df["load_actual_mw"],
            "wind": zone_df["wind_total_actual_mw"],
            "solar": zone_df["solar_actual_mw"],
            "hour_sin": np.sin(2 * np.pi * hour / 24), "hour_cos": np.cos(2 * np.pi * hour / 24),
            "weekday_sin": np.sin(2 * np.pi * weekday / 7), "weekday_cos": np.cos(2 * np.pi * weekday / 7),
        },
        index=zone_df.index,
    )
    return features.loc[:, features.notna().any()]


def model_version(features: Sequence[str], qc: QualityConfig) -> str:
    """Library version, settings and a short hash of the feature list and price settings: what produced a score."""
    spec = f"{','.join(features)}|{qc.if_price_window_hours}|{qc.if_price_mad_floor}"
    digest = hashlib.sha256(spec.encode()).hexdigest()[:8]
    return f"iforest-skl{sklearn.__version__}-n{qc.if_n_estimators}-seed{qc.if_random_state}-{digest}"


def score_zone(zone_df: pd.DataFrame, qc: QualityConfig) -> pd.DataFrame:
    """Scores for one zone: columns SCORE_COLUMNS, one row per hour that has every feature.

    `anomaly_score` is minus scikit-learn's score_samples (higher = more unusual). `is_anomaly` marks the highest `if_top_share_pct`
    percent of the zone's scores, so the share is the same in every zone and every run (ties at the cut are included).
    """
    zone_df = zone_df.sort_values("utc_timestamp").reset_index(drop=True)
    features = build_features(zone_df, qc)
    complete = features.notna().all(axis=1)
    if complete.sum() < 100:
        raise ValueError(f"Zone {zone_df['zone_id'].iloc[0]}: only {int(complete.sum())} hours have every feature; refusing to fit a model")
    x = StandardScaler().fit_transform(features[complete].to_numpy(dtype=float))
    model = IsolationForest(n_estimators=qc.if_n_estimators, random_state=qc.if_random_state, n_jobs=1).fit(x)
    score = -model.score_samples(x)
    cut = np.quantile(score, 1 - qc.if_top_share_pct / 100.0)
    out = pd.DataFrame(
        {
            "zone_id": zone_df.loc[complete, "zone_id"].to_numpy(),
            "utc_timestamp": pd.to_datetime(zone_df.loc[complete, "utc_timestamp"], utc=True).to_numpy(),
            "anomaly_score": score,
            "is_anomaly": score >= cut,
            "model_version": model_version(list(features.columns), qc),
        }
    )
    out["utc_timestamp"] = pd.to_datetime(out["utc_timestamp"], utc=True)
    return out[list(SCORE_COLUMNS)]


def score_all(df: pd.DataFrame, qc: QualityConfig) -> pd.DataFrame:
    """Scores for every zone in `df` (the READ_COLUMNS of clean.zone_hourly), one model per zone."""
    parts = []
    for zone, d in df.groupby("zone_id", sort=True):
        parts.append(score_zone(d, qc))
        logger.info("Isolation Forest %s: %d hours scored, %d marked", zone, len(parts[-1]), int(parts[-1]["is_anomaly"].sum()))
    return pd.concat(parts, ignore_index=True)


# --- validation against the rule flags -------------------------------------------------------------


def validate_against_flags(scores: pd.DataFrame, flags: pd.DataFrame, qc: QualityConfig) -> pd.DataFrame:
    """How many known cases does the forest rank among its top anomalies? One row per zone and rule.

    Known cases = hours the rules flagged as an error or warning (impossible or suspicious values: not spikes or forecast gaps, which
    are often real events). `flags` needs zone_id, utc_timestamp, rule, severity. A case is scorable if the forest scored that hour (all
    features present). Columns: cases (flagged hours), scorable, in_top_share (inside the is_anomaly share), in_top_<M> (rank <= M within
    the zone), best_rank, median_rank. The validation rests on few known cases in some zones; read the counts, not just the ratios.
    """
    known = flags[flags["severity"].isin(KNOWN_SEVERITIES)][["zone_id", "utc_timestamp", "rule"]].drop_duplicates()
    ranked = scores[["zone_id", "utc_timestamp", "is_anomaly"]].copy()
    ranked["rank"] = scores.groupby("zone_id")["anomaly_score"].rank(ascending=False, method="first")
    merged = known.merge(ranked, on=["zone_id", "utc_timestamp"], how="left")
    rows = []
    for (zone, rule), g in merged.groupby(["zone_id", "rule"], sort=True):
        r = g["rank"].dropna()
        row = {"zone_id": zone, "rule": rule, "cases": len(g), "scorable": len(r), "in_top_share": int(g["is_anomaly"].fillna(False).astype(bool).sum())}
        row.update({f"in_top_{m}": int((r <= m).sum()) for m in TOP_RANKS})
        row.update({"best_rank": int(r.min()) if len(r) else None, "median_rank": float(r.median()) if len(r) else None})
        rows.append(row)
    return pd.DataFrame(rows)


def top_anomalies(scores: pd.DataFrame, df: pd.DataFrame, n: int = 10) -> pd.DataFrame:
    """The `n` highest-scoring hours of each zone with their values (price, load, wind, solar), highest first, with a rank column."""
    top = scores.sort_values(["zone_id", "anomaly_score"], ascending=[True, False]).groupby("zone_id").head(n).copy()
    top["rank"] = top.groupby("zone_id").cumcount() + 1
    values = df[["zone_id", "utc_timestamp", "price_eur_mwh", "load_actual_mw", "wind_total_actual_mw", "solar_actual_mw"]]
    return top.merge(values, on=["zone_id", "utc_timestamp"], how="left")[
        ["zone_id", "rank", "utc_timestamp", "anomaly_score", "price_eur_mwh", "load_actual_mw", "wind_total_actual_mw", "solar_actual_mw"]
    ]
