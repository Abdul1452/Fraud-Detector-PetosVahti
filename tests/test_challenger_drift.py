"""Autoencoder challenger (shadow mode) and PSI drift monitoring."""

import dataclasses
from pathlib import Path

import numpy as np
import pytest
from sklearn.neural_network import MLPRegressor

from conftest import make_tx
from petosvahti.scoring.autoencoder import Autoencoder
from petosvahti.scoring.drift import DriftMonitor, DriftReference, Histogram, status_of
from petosvahti.scoring.features import FEATURE_NAMES
from petosvahti.scoring.model import FraudModel
from petosvahti.scoring.scorer import Scorer
from petosvahti.training import TrainingResult
from petosvahti.training.report import render


@pytest.mark.filterwarnings("ignore::sklearn.exceptions.ConvergenceWarning")
def test_numpy_forward_pass_matches_scikit_learn() -> None:
    rng = np.random.default_rng(0)
    x = rng.normal(size=(500, 5))
    mlp = MLPRegressor(hidden_layer_sizes=(8, 3, 8), max_iter=30, random_state=0).fit(x, x)
    ae = Autoencoder(
        mean=np.zeros(5),
        scale=np.ones(5),
        weights=list(mlp.coefs_),
        biases=list(mlp.intercepts_),
        calibration=(np.array([0.0, 1.0]), np.array([0.0, 1.0])),
    )
    np.testing.assert_allclose(ae.reconstruct(x), mlp.predict(x), atol=1e-10)


def test_autoencoder_scores_outliers_higher() -> None:
    rng = np.random.default_rng(1)
    x = rng.normal(size=(3000, 4))
    ae = Autoencoder.fit(x, seed=0, max_iter=40)
    normal = ae.error(rng.normal(size=(200, 4))).mean()
    outliers = ae.error(rng.normal(loc=6.0, size=(200, 4))).mean()
    assert outliers > 5 * normal


def test_challenger_runs_in_shadow(quick_model: FraudModel) -> None:
    assert quick_model.challenger is not None
    result = Scorer(quick_model).score(make_tx())
    assert result.challenger_risk is not None and 0 <= result.challenger_risk <= 100
    # The decision is the champion's alone: removing the challenger changes nothing else.
    bare = dataclasses.replace(quick_model, challenger=None)
    again = Scorer(bare).score(make_tx())
    assert again.challenger_risk is None
    assert (again.risk_score, again.decision) == (result.risk_score, result.decision)


def test_challenger_is_evaluated_on_the_replay(quick_result: TrainingResult) -> None:
    c = quick_result.evaluation["challenger"]
    assert 0 < c["pr_auc"] <= 1 and 0 < c["champion_pr_auc"] <= 1
    assert 0 <= c["decision_agreement"] <= 1
    assert set(c["patterns_recall_flagged"]) <= {"app_scam", "account_takeover", "card_testing"}
    report = render(quick_result, "models/x.joblib", "abc")
    assert "## Challenger: autoencoder (shadow mode)" in report
    assert "## Drift reference" in report


def test_old_artifacts_without_challenger_still_load(
    quick_model: FraudModel, tmp_path: Path
) -> None:
    legacy = dataclasses.replace(quick_model)
    del legacy.__dict__["challenger"], legacy.__dict__["drift_reference"]  # pre-1.1 pickle shape
    path = tmp_path / "legacy.joblib"
    legacy.save(path)
    loaded = FraudModel.load(path)
    assert loaded.challenger is None and loaded.drift_reference is None
    assert loaded.challenger_risk_one(tuple(0.0 for _ in FEATURE_NAMES)) is None
    assert loaded.describe()["challenger"] is None


def test_psi_is_zero_for_same_distribution_and_large_for_shift() -> None:
    rng = np.random.default_rng(2)
    h = Histogram.fit(rng.normal(size=20_000))
    assert h.psi(rng.normal(size=20_000)) < 0.01
    assert h.psi(rng.normal(loc=1.0, size=20_000)) > 0.25


def test_psi_handles_binary_features() -> None:
    rng = np.random.default_rng(3)
    h = Histogram.fit((rng.random(10_000) < 0.05).astype(float))
    assert len(h.expected) == 2  # collapses to "0" vs "1"
    assert h.psi((rng.random(10_000) < 0.05).astype(float)) < 0.01
    assert h.psi((rng.random(10_000) < 0.40).astype(float)) > 0.25


def test_status_bands() -> None:
    assert [status_of(v) for v in (0.05, 0.1, 0.3)] == ["stable", "moderate", "significant"]


def test_drift_monitor_lifecycle() -> None:
    rng = np.random.default_rng(4)
    names = ("a", "b")
    ref = DriftReference.fit(rng.normal(size=(5000, 2)), names, rng.random(5000))
    monitor = DriftMonitor(ref, names, window=1000, min_samples=100)
    assert monitor.report()["status"] == "insufficient_data"
    assert monitor.prometheus_lines() == []
    for _ in range(300):
        a, b = rng.normal(size=2)
        monitor.observe({"a": float(a), "b": float(b) + 3.0}, float(rng.random()))
    report = monitor.report()
    assert report["status"] == "significant"
    assert report["features"]["b"] > 0.25 > report["features"]["a"]
    lines = monitor.prometheus_lines()
    assert 'petosvahti_drift_psi{feature="b"}' in "\n".join(lines)
    assert DriftMonitor(None, names).report()["status"] == "unavailable"


def test_training_window_reference_reads_stable_on_test(quick_result: TrainingResult) -> None:
    model = quick_result.model
    assert model.drift_reference is not None
    assert set(model.drift_reference.features) == set(FEATURE_NAMES)
    drift = quick_result.evaluation["drift"]
    assert max(drift["features"].values()) < 0.25
