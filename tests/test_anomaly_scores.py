"""Isolation Forest scoring (pipelines/quality/anomaly_scores.py): robust price z, an injected outlier with a fixed seed, validation counts.

Plain pandas/numpy/scikit-learn, no database and no Spark: part of the default suite. All numbers are made up.
"""

from dataclasses import replace

import numpy as np
import pandas as pd
import pytest

from pipelines.common.config import load_zones
from pipelines.quality import anomaly_scores as a

QC = load_zones().global_.quality


def synthetic(n: int = 2000, zone: str = "Z", seed: int = 7, solar: bool = True) -> pd.DataFrame:
    """A zone with daily cycles and a little noise; every hour present."""
    rng = np.random.default_rng(seed)
    t = pd.date_range("2020-01-01", periods=n, freq="h", tz="UTC")
    hour = t.hour.to_numpy()
    return pd.DataFrame(
        {
            "zone_id": zone,
            "utc_timestamp": t,
            "price_eur_mwh": 40 + 5 * np.sin(2 * np.pi * hour / 24) + rng.normal(0, 1, n),
            "load_actual_mw": 5000 + 800 * np.sin(2 * np.pi * (hour - 6) / 24) + rng.normal(0, 50, n),
            "wind_total_actual_mw": 1000 + rng.normal(0, 150, n),
            "solar_actual_mw": np.clip(1500 * np.sin(np.pi * (hour - 6) / 12), 0, None) + rng.normal(0, 20, n) if solar else np.nan,
        }
    )


def test_price_robust_z_known_answer() -> None:
    price = pd.Series([10.0] * 20)
    price[10] = 30.0
    z = a.price_robust_z(price, window_hours=5, mad_floor=1.0)
    assert z[10] == pytest.approx(20 / (1.4826 * 1.0))  # the window median is 10, the MAD is 0 and floored to 1
    assert z[5] == 0.0


def test_the_mad_floor_stops_a_flat_stretch_from_exploding() -> None:
    price = pd.Series([0.0] * 20)
    price[10] = 2.0
    assert a.price_robust_z(price, 5, mad_floor=5.0)[10] == pytest.approx(2 / (1.4826 * 5.0))


def test_an_injected_outlier_is_the_top_score_and_is_marked() -> None:
    df = synthetic()
    df.loc[1000, ["price_eur_mwh", "load_actual_mw", "wind_total_actual_mw"]] = [900.0, 12000.0, 4000.0]
    out = a.score_zone(df, QC)
    top = out.sort_values("anomaly_score", ascending=False).iloc[0]
    assert top["utc_timestamp"] == df.loc[1000, "utc_timestamp"]
    assert bool(top["is_anomaly"])
    assert list(out.columns) == list(a.SCORE_COLUMNS)
    assert str(out["utc_timestamp"].dtype).endswith("UTC]")  # timezone-aware UTC


def test_the_same_data_and_seed_give_the_same_scores() -> None:
    df = synthetic()
    first, second = a.score_zone(df, QC), a.score_zone(df, QC)
    assert np.array_equal(first["anomaly_score"].to_numpy(), second["anomaly_score"].to_numpy())
    assert first["model_version"].iloc[0] == second["model_version"].iloc[0]
    other_seed = a.score_zone(df, replace(QC, if_random_state=QC.if_random_state + 1))
    assert not np.array_equal(first["anomaly_score"].to_numpy(), other_seed["anomaly_score"].to_numpy())


def test_the_marked_share_follows_the_config() -> None:
    out = a.score_zone(synthetic(n=2000), replace(QC, if_top_share_pct=1.0))
    assert int(out["is_anomaly"].sum()) == pytest.approx(0.01 * len(out), abs=2)


def test_only_hours_with_every_feature_are_scored() -> None:
    df = synthetic()
    df.loc[[10, 11, 500], "load_actual_mw"] = np.nan
    out = a.score_zone(df, QC)
    missing = set(df.loc[[10, 11, 500], "utc_timestamp"])
    assert not missing & set(out["utc_timestamp"])
    assert len(out) <= len(df) - 3


def test_a_zone_without_solar_drops_that_feature_and_gets_its_own_model_version() -> None:
    with_solar, without = synthetic(solar=True), synthetic(solar=False)
    assert "solar" in a.build_features(with_solar, QC).columns
    assert "solar" not in a.build_features(without, QC).columns
    assert a.score_zone(with_solar, QC)["model_version"].iloc[0] != a.score_zone(without, QC)["model_version"].iloc[0]


def test_too_few_hours_refuses_to_fit() -> None:
    with pytest.raises(ValueError, match="refusing to fit"):
        a.score_zone(synthetic(n=60), QC)


def test_score_all_fits_one_model_per_zone() -> None:
    df = pd.concat([synthetic(zone="A", seed=1), synthetic(zone="B", seed=2, solar=False)], ignore_index=True)
    out = a.score_all(df, QC)
    assert set(out["zone_id"]) == {"A", "B"}
    assert out.groupby("zone_id")["model_version"].nunique().tolist() == [1, 1]


def test_validation_counts_known_cases_by_rank_and_ignores_information_flags() -> None:
    t = pd.date_range("2020-01-01", periods=6, freq="h", tz="UTC")
    scores = pd.DataFrame({"zone_id": "A", "utc_timestamp": t, "anomaly_score": [0.9, 0.8, 0.7, 0.6, 0.5, 0.4], "is_anomaly": [True, False, False, False, False, False],
                           "model_version": "v"})
    flags = pd.DataFrame(
        {
            "zone_id": "A",
            "utc_timestamp": [t[0], t[5], t[2], t[1]],
            "rule": ["price_placeholder", "price_placeholder", "stuck_value", "spike_mad"],
            "severity": ["warning", "warning", "warning", "info"],
        }
    )
    got = a.validate_against_flags(scores, flags, QC).set_index("rule")
    assert set(got.index) == {"price_placeholder", "stuck_value"}  # the info flag is not a known fault
    p = got.loc["price_placeholder"]
    assert (p["cases"], p["scorable"], p["in_top_share"], p["in_top_10"], p["best_rank"]) == (2, 2, 1, 2, 1)
    assert got.loc["stuck_value", "median_rank"] == 3.0


def test_a_known_case_the_forest_could_not_score_is_counted_but_not_scorable() -> None:
    t = pd.date_range("2020-01-01", periods=3, freq="h", tz="UTC")
    scores = pd.DataFrame({"zone_id": "A", "utc_timestamp": t[:2], "anomaly_score": [0.9, 0.1], "is_anomaly": [True, False], "model_version": "v"})
    flags = pd.DataFrame({"zone_id": "A", "utc_timestamp": [t[2]], "rule": ["load_not_positive"], "severity": ["error"]})
    row = a.validate_against_flags(scores, flags, QC).iloc[0]
    assert (row["cases"], row["scorable"], row["in_top_share"]) == (1, 0, 0)
    assert pd.isna(row["best_rank"])


def test_top_anomalies_are_ranked_per_zone_with_their_values() -> None:
    df = pd.concat([synthetic(n=300, zone="A"), synthetic(n=300, zone="B", seed=3)], ignore_index=True)
    scores = pd.DataFrame({"zone_id": df["zone_id"], "utc_timestamp": df["utc_timestamp"], "anomaly_score": np.arange(len(df), dtype=float), "is_anomaly": False, "model_version": "v"})
    top = a.top_anomalies(scores, df, n=3)
    assert top.groupby("zone_id")["rank"].apply(list).to_dict() == {"A": [1, 2, 3], "B": [1, 2, 3]}
    assert top[top["zone_id"] == "A"]["anomaly_score"].tolist() == [299.0, 298.0, 297.0]
    assert {"price_eur_mwh", "load_actual_mw", "wind_total_actual_mw", "solar_actual_mw"} <= set(top.columns)
