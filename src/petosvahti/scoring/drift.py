"""Population Stability Index (PSI) drift monitoring.

At training time a `DriftReference` records, for every feature and for the
risk score, decile bin edges and the share of training traffic in each bin.
Online, `DriftMonitor` keeps a rolling window of the latest scored traffic and
compares its bin shares with the reference:

    PSI = Σ (actual - expected) · ln(actual / expected)

Conventional reading: < 0.10 stable, 0.10-0.25 moderate shift (investigate),
> 0.25 significant shift (the model is scoring a population it was not
trained on; consider retraining). PSI says *that* the input changed, not that
the model got worse — with late fraud labels it is the earliest available
warning.
"""

import threading
from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np
import numpy.typing as npt

FloatArray = npt.NDArray[np.float64]

RISK = "risk_score"
MODERATE = 0.10
SIGNIFICANT = 0.25
_EPS = 1e-4
_QUANTILES = np.linspace(0.1, 0.9, 9)


def _shares(values: FloatArray, edges: FloatArray) -> FloatArray:
    idx = np.searchsorted(edges, values, side="left")
    counts = np.bincount(idx, minlength=len(edges) + 1).astype(np.float64)
    return np.asarray(counts / max(len(values), 1), dtype=np.float64)


@dataclass(frozen=True)
class Histogram:
    edges: tuple[float, ...]  # bins: (-inf, e0], (e0, e1], ..., (e_last, inf)
    expected: tuple[float, ...]

    @classmethod
    def fit(cls, values: FloatArray) -> "Histogram":
        edges = np.unique(np.quantile(values, _QUANTILES))
        shares = _shares(values, edges)
        return cls(tuple(float(e) for e in edges), tuple(float(s) for s in shares))

    def psi(self, values: FloatArray) -> float:
        actual = np.maximum(_shares(values, np.asarray(self.edges)), _EPS)
        expected = np.maximum(np.asarray(self.expected), _EPS)
        return float(((actual - expected) * np.log(actual / expected)).sum())


@dataclass(frozen=True)
class DriftReference:
    features: Mapping[str, Histogram]
    risk: Histogram
    n_reference: int

    @classmethod
    def fit(cls, x: FloatArray, feature_names: Sequence[str], risk: FloatArray) -> "DriftReference":
        return cls(
            features={name: Histogram.fit(x[:, i]) for i, name in enumerate(feature_names)},
            risk=Histogram.fit(risk),
            n_reference=int(x.shape[0]),
        )


def status_of(psi: float) -> str:
    if psi >= SIGNIFICANT:
        return "significant"
    if psi >= MODERATE:
        return "moderate"
    return "stable"


class DriftMonitor:
    """Rolling window of live features + risk, compared with the training reference."""

    def __init__(
        self,
        reference: DriftReference | None,
        feature_names: Sequence[str],
        window: int = 5000,
        min_samples: int = 500,
    ) -> None:
        self.reference = reference
        self.feature_names = tuple(feature_names)
        self.min_samples = min_samples
        self._rows: deque[tuple[float, ...]] = deque(maxlen=window)
        self._lock = threading.Lock()

    def observe(self, features: Mapping[str, float], risk: float) -> None:
        row = (*(features[n] for n in self.feature_names), risk)
        with self._lock:
            self._rows.append(row)

    def report(self) -> dict[str, Any]:
        with self._lock:
            rows = list(self._rows)
        base: dict[str, Any] = {
            "window": len(rows),
            "min_samples": self.min_samples,
            "thresholds": {"moderate": MODERATE, "significant": SIGNIFICANT},
        }
        if self.reference is None:
            return {**base, "status": "unavailable", "features": {}, "risk_score": None}
        if len(rows) < self.min_samples:
            return {**base, "status": "insufficient_data", "features": {}, "risk_score": None}
        x = np.asarray(rows, dtype=np.float64)
        features = {
            name: round(self.reference.features[name].psi(x[:, i]), 4)
            for i, name in enumerate(self.feature_names)
        }
        risk_psi = round(self.reference.risk.psi(x[:, -1]), 4)
        worst = max([*features.values(), risk_psi])
        return {
            **base,
            "status": status_of(worst),
            "max_psi": worst,
            "risk_score": risk_psi,
            "features": features,
        }

    def prometheus_lines(self) -> list[str]:
        r = self.report()
        if not r["features"]:
            return []
        lines = [
            "# HELP petosvahti_drift_psi Population stability index vs. training data.",
            "# TYPE petosvahti_drift_psi gauge",
        ]
        lines += [f'petosvahti_drift_psi{{feature="{k}"}} {v}' for k, v in r["features"].items()]
        lines.append(f'petosvahti_drift_psi{{feature="{RISK}"}} {r["risk_score"]}')
        return lines
