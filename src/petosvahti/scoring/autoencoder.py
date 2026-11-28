"""Autoencoder challenger: reconstruction error as a second anomaly score.

Same contract as the Isolation Forest champion — unsupervised fit on the
train window, isotonic calibration to P(fraud) on the calibration window —
but a different inductive bias. The forest isolates points one feature at a
time; an autoencoder squeezes all features through a bottleneck, so it learns
*joint* structure and should, in principle, be better at combinations such as
"large + instant + new payee" (the APP-scam signature the forest needed an
interaction feature for).

It runs in **shadow mode**: every decision carries its `challenger_risk`, it
is persisted in the audit log and evaluated on the same replay harness, but it
never changes a decision. Promotion is a deliberate, documented step.

Inference is a plain numpy forward pass over the fitted weights (tested equal
to `MLPRegressor.predict`), so the artifact carries arrays rather than a
scikit-learn estimator; shadow scoring adds roughly 0.1-0.2 ms per call.
"""

import warnings
from dataclasses import dataclass

import numpy as np
import numpy.typing as npt
from sklearn.exceptions import ConvergenceWarning
from sklearn.neural_network import MLPRegressor

FloatArray = npt.NDArray[np.float64]

HIDDEN_LAYERS: tuple[int, ...] = (16, 6, 16)
_MIN_SCALE = 1e-6


@dataclass
class Autoencoder:
    """Standardise → MLP(x → x) → mean squared reconstruction error → P(fraud)."""

    mean: FloatArray
    scale: FloatArray
    weights: list[FloatArray]
    biases: list[FloatArray]
    calibration: tuple[FloatArray, FloatArray]  # isotonic knots: error → P(fraud)

    @classmethod
    def fit(cls, x: FloatArray, *, seed: int, max_iter: int = 60) -> "Autoencoder":
        mean = x.mean(axis=0)
        scale = np.maximum(x.std(axis=0), _MIN_SCALE)
        z = (x - mean) / scale
        mlp = MLPRegressor(
            hidden_layer_sizes=HIDDEN_LAYERS,
            activation="relu",
            solver="adam",
            batch_size=256,
            learning_rate_init=1e-3,
            max_iter=max_iter,
            early_stopping=True,
            n_iter_no_change=5,
            random_state=seed,
        )
        with warnings.catch_warnings():
            # max_iter is a deliberate time budget (quick/CI runs), not a bug to warn about.
            warnings.simplefilter("ignore", ConvergenceWarning)
            mlp.fit(z, z)
        return cls(
            mean=np.asarray(mean, dtype=np.float64),
            scale=np.asarray(scale, dtype=np.float64),
            weights=[np.asarray(w, dtype=np.float64) for w in mlp.coefs_],
            biases=[np.asarray(b, dtype=np.float64) for b in mlp.intercepts_],
            # Identity until calibrated: error passes through unchanged.
            calibration=(np.asarray([0.0, 1.0]), np.asarray([0.0, 1.0])),
        )

    def reconstruct(self, x: FloatArray) -> FloatArray:
        """Reconstruction in standardised space (ReLU hidden layers, identity output)."""
        h = (x - self.mean) / self.scale
        last = len(self.weights) - 1
        for i, (w, b) in enumerate(zip(self.weights, self.biases, strict=True)):
            h = h @ w + b
            if i < last:
                np.maximum(h, 0.0, out=h)
        return np.asarray(h, dtype=np.float64)

    def error(self, x: FloatArray) -> FloatArray:
        """Mean squared reconstruction error per row; higher = more anomalous."""
        z = (x - self.mean) / self.scale
        return np.asarray(((self.reconstruct(x) - z) ** 2).mean(axis=1), dtype=np.float64)

    def calibrate(self, knots: tuple[FloatArray, FloatArray]) -> None:
        self.calibration = knots

    def risk(self, x: FloatArray) -> FloatArray:
        knots_x, knots_y = self.calibration
        return np.asarray(100.0 * np.interp(self.error(x), knots_x, knots_y), dtype=np.float64)
