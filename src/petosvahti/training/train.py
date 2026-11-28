"""Training + replay-evaluation pipeline.

Time-ordered splits over one continuous simulated stream (no shuffling, so
no leakage from the future):

    | warm-up | train | calibrate | test (replay) |
      profiles   fit     isotonic    scored online by the real Scorer

The autoencoder challenger is fitted and calibrated on the same windows and
scored in shadow on the same replay, so champion and challenger are compared
on identical traffic. The train window also becomes the drift reference.

The test window is not scored as a static matrix: every transaction goes
through `Scorer.score` in order, so the evaluation includes the online
learning policy (blocked payments do not teach the profile) and yields real
per-call latency.
"""

import collections
import hashlib
import time
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import numpy.typing as npt
from sklearn.ensemble import HistGradientBoostingClassifier, IsolationForest
from sklearn.isotonic import IsotonicRegression
from sklearn.metrics import average_precision_score, roc_auc_score

from petosvahti.domain import HELSINKI, FraudPattern, Transaction
from petosvahti.generator import Simulator
from petosvahti.scoring.autoencoder import Autoencoder
from petosvahti.scoring.drift import DriftReference
from petosvahti.scoring.features import FEATURE_NAMES, FeatureStore, FeatureVector
from petosvahti.scoring.forest import CompiledForest
from petosvahti.scoring.model import FraudModel
from petosvahti.scoring.policy import Decision, decide
from petosvahti.scoring.reasons import base_rates
from petosvahti.scoring.scorer import Scorer, ScoreResult

FloatArray = npt.NDArray[np.float64]
BoolArray = npt.NDArray[np.bool_]


@dataclass(frozen=True)
class TrainConfig:
    n_customers: int = 2000
    seed: int = 2026
    start: datetime = datetime(2026, 8, 1, tzinfo=HELSINKI)
    warmup_days: int = 31  # one full month, so every customer's rent payee is known
    train_days: int = 21
    calib_days: int = 7
    test_days: int = 14
    fraud_incidents_per_1000_per_day: float = 3.5
    n_estimators: int = 300
    max_samples: int = 1024
    challenger: bool = True
    challenger_max_iter: int = 60


# Small enough for CI and first-run demos (~10 s), still enough fraud to calibrate.
QUICK_CONFIG = TrainConfig(
    n_customers=400,
    train_days=10,
    calib_days=7,
    test_days=5,
    fraud_incidents_per_1000_per_day=10.0,
    n_estimators=100,
    max_samples=256,
    challenger_max_iter=25,
)


@dataclass
class Window:
    rows: list[FeatureVector] = field(default_factory=list)
    patterns: list[FraudPattern | None] = field(default_factory=list)

    def x(self) -> FloatArray:
        return np.asarray(self.rows, dtype=np.float64)

    def y(self) -> npt.NDArray[np.int_]:
        return np.asarray([p is not None for p in self.patterns], dtype=np.int_)


@dataclass(frozen=True)
class ReplayRecord:
    transaction: Transaction
    pattern: FraudPattern | None
    result: ScoreResult


@dataclass
class TrainingResult:
    model: FraudModel
    config: TrainConfig
    evaluation: dict[str, Any]
    records: list[ReplayRecord]


def _collect(sim: Simulator, store: FeatureStore, until: datetime) -> Window:
    window = Window()
    for lt in sim.take_until(until):
        window.rows.append(store.extract_and_update(lt.transaction, learn=True))
        window.patterns.append(lt.fraud_pattern)
    return window


def train(cfg: TrainConfig | None = None, log: Callable[[str], None] = print) -> TrainingResult:
    cfg = cfg or TrainConfig()
    sim = Simulator(cfg.n_customers, cfg.seed, cfg.start, cfg.fraud_incidents_per_1000_per_day)
    store = FeatureStore()
    t_warm = cfg.start + timedelta(days=cfg.warmup_days)
    t_train = t_warm + timedelta(days=cfg.train_days)
    t_calib = t_train + timedelta(days=cfg.calib_days)
    t_test = t_calib + timedelta(days=cfg.test_days)

    # Warm-up: historic traffic before any model existed, so profiles learn from everything.
    warmup = sim.take_until(t_warm)
    for lt in warmup:
        store.update(lt.transaction, learn=True)
    train_w = _collect(sim, store, t_train)
    calib_w = _collect(sim, store, t_calib)
    log(
        f"simulated {len(warmup):,} warm-up, {len(train_w.rows):,} train, "
        f"{len(calib_w.rows):,} calibration transactions"
    )

    forest = IsolationForest(
        n_estimators=cfg.n_estimators,
        max_samples=cfg.max_samples,
        contamination="auto",
        random_state=cfg.seed,
    ).fit(train_w.x())

    # Isotonic calibration: anomaly score -> P(fraud), fitted on the calibration window only.
    calib_anomaly = -forest.score_samples(calib_w.x())
    if not calib_w.y().any():
        raise RuntimeError("calibration window has no fraud; lengthen it or raise the fraud rate")
    knots = _isotonic(calib_anomaly, calib_w.y())

    challenger = None
    if cfg.challenger:
        challenger = Autoencoder.fit(train_w.x(), seed=cfg.seed, max_iter=cfg.challenger_max_iter)
        challenger.calibrate(_isotonic(challenger.error(calib_w.x()), calib_w.y()))
        log("fitted autoencoder challenger (shadow mode)")

    trained_at = datetime.now(UTC)
    model = FraudModel(
        forest=forest,
        compiled=CompiledForest.from_sklearn(forest),
        calibration=knots,
        reason_rates=base_rates(train_w.rows),
        version=f"iforest-{trained_at:%Y%m%d}-s{cfg.seed}",
        trained_at=trained_at.isoformat(timespec="seconds"),
        challenger=challenger,
    )
    train_x = train_w.x()
    model.drift_reference = DriftReference.fit(train_x, FEATURE_NAMES, model.risk(train_x))

    scorer = Scorer(model, store)
    records = [
        ReplayRecord(lt.transaction, lt.fraud_pattern, scorer.score(lt.transaction))
        for lt in sim.take_until(t_test)
    ]
    log(f"replayed {len(records):,} test transactions through the online scorer")

    evaluation = evaluate(records, train_w, cfg)
    evaluation["challenger"] = evaluate_challenger(model, records)
    evaluation["drift"] = drift_self_check(model, records)
    # Policy cut-offs are chosen on this curve, never on the test window.
    calib_risk = model.risk_from_anomaly(calib_anomaly)
    calib_y: BoolArray = np.asarray(calib_w.y(), dtype=np.bool_)
    evaluation["calibration_thresholds"] = threshold_curve(calib_risk, calib_y)
    model.summary = {
        "pr_auc": evaluation["headline"]["pr_auc"],
        "recall_flagged": evaluation["headline"]["recall_flagged"],
        "alerts_per_1000": evaluation["headline"]["alerts_per_1000"],
        "p99_latency_ms": evaluation["latency_ms"]["p99"],
        "config": {k: str(v) for k, v in asdict(cfg).items()},
    }
    return TrainingResult(model, cfg, evaluation, records)


def _isotonic(score: FloatArray, y: npt.NDArray[np.int_]) -> tuple[FloatArray, FloatArray]:
    """Monotone map score -> P(fraud) as interpolation knots."""
    iso = IsotonicRegression(y_min=0.0, y_max=1.0, out_of_bounds="clip").fit(score, y)
    return (
        np.asarray(iso.X_thresholds_, dtype=np.float64),
        np.asarray(iso.y_thresholds_, dtype=np.float64),
    )


# -- evaluation ----------------------------------------------------------------


def _precision_recall(mask: BoolArray, y: BoolArray) -> dict[str, float]:
    tp = int((mask & y).sum())
    return {
        "precision": tp / max(int(mask.sum()), 1),
        "recall": tp / max(int(y.sum()), 1),
        "alerts_per_1000": 1000 * float(mask.mean()) if mask.size else 0.0,
    }


def threshold_curve(risk: FloatArray, y: BoolArray) -> list[dict[str, float]]:
    return [
        {"threshold": t, **_precision_recall(risk >= t, y)}
        for t in (10, 20, 30, 40, 50, 60, 70, 80, 85, 90, 95)
    ]


def _test_matrix(records: Sequence[ReplayRecord]) -> FloatArray:
    return np.asarray([[r.result.features[n] for n in FEATURE_NAMES] for r in records])


def evaluate(records: Sequence[ReplayRecord], train_w: Window, cfg: TrainConfig) -> dict[str, Any]:
    y: BoolArray = np.asarray([r.pattern is not None for r in records], dtype=np.bool_)
    risk = np.asarray([r.result.risk_score for r in records])
    amount = np.asarray([r.transaction.amount_eur for r in records])
    decision = [r.result.decision for r in records]
    flagged: BoolArray = np.asarray([d is not Decision.APPROVE for d in decision], dtype=np.bool_)
    blocked: BoolArray = np.asarray([d is Decision.BLOCK for d in decision], dtype=np.bool_)
    reviewed: BoolArray = np.asarray([d is Decision.REVIEW for d in decision], dtype=np.bool_)
    n = len(records)

    top_k = max(1, n // 100)
    top_idx = np.argsort(-risk, kind="stable")[:top_k]

    patterns: dict[str, dict[str, float]] = {}
    for pattern in FraudPattern:
        mask: BoolArray = np.asarray([r.pattern is pattern for r in records], dtype=np.bool_)
        if mask.any():
            patterns[pattern.value] = {
                "transactions": int(mask.sum()),
                "recall_flagged": float(flagged[mask].mean()),
                "blocked_share": float(blocked[mask].mean()),
                "median_risk": float(np.median(risk[mask])),
            }

    thresholds = threshold_curve(risk, y)

    # Baseline 1: the kind of static rules a bank starts with.
    x_test = _test_matrix(records)
    col = {name: i for i, name in enumerate(FEATURE_NAMES)}
    rules = (
        ((amount >= 1000) & (x_test[:, col["new_payee"]] > 0))
        | (x_test[:, col["tx_count_1h"]] >= 5)
        | ((x_test[:, col["new_device"]] > 0) & (x_test[:, col["new_country"]] > 0))
    )
    # Baseline 2 (upper-bound reference): a supervised model that sees labels.
    supervised = HistGradientBoostingClassifier(random_state=cfg.seed).fit(train_w.x(), train_w.y())
    supervised_ap = float(average_precision_score(y, supervised.predict_proba(x_test)[:, 1]))

    latency = np.asarray([r.result.latency_ms for r in records])

    fn = [r for r, f, yy in zip(records, flagged, y, strict=True) if yy and not f]
    fp = [r for r, f, yy in zip(records, flagged, y, strict=True) if f and not yy]

    def reason_combos(rs: Sequence[ReplayRecord]) -> list[tuple[str, int]]:
        counter = collections.Counter(
            " + ".join(sorted(x.code for x in r.result.reasons)) or "(none)" for r in rs
        )
        return counter.most_common(5)

    return {
        "dataset": {
            "test_transactions": n,
            "test_fraud": int(y.sum()),
            "test_fraud_rate": float(y.mean()),
            "train_transactions": len(train_w.rows),
            "train_fraud_rate": float(train_w.y().mean()),
        },
        "headline": {
            "pr_auc": float(average_precision_score(y, risk)),
            "roc_auc": float(roc_auc_score(y, risk)),
            "precision_top1pct": float(y[top_idx].mean()),
            "precision_flagged": _precision_recall(flagged, y)["precision"],
            "recall_flagged": _precision_recall(flagged, y)["recall"],
            "precision_blocked": _precision_recall(blocked, y)["precision"],
            "recall_blocked": _precision_recall(blocked, y)["recall"],
            "alerts_per_1000": 1000 * float(reviewed.mean()),
            "legit_blocked_per_1000": 1000 * float((blocked & ~y).sum()) / n,
            "fraud_value_eur": float(amount[y].sum()),
            "fraud_value_stopped_eur": float(amount[y & blocked].sum()),
            "fraud_value_held_eur": float(amount[y & reviewed].sum()),
        },
        "baselines": {
            "rules": _precision_recall(rules, y),
            "supervised_pr_auc": supervised_ap,
        },
        "thresholds": thresholds,
        "patterns": patterns,
        "latency_ms": {
            "p50": float(np.percentile(latency, 50)),
            "p95": float(np.percentile(latency, 95)),
            "p99": float(np.percentile(latency, 99)),
            "max": float(latency.max()),
            "calls_over_10ms": int((latency > 10.0).sum()),
        },
        "errors": {
            "false_negatives": len(fn),
            "false_negative_patterns": collections.Counter(
                r.pattern.value for r in fn if r.pattern
            ).most_common(),
            "false_negative_median_eur": float(np.median([r.transaction.amount_eur for r in fn]))
            if fn
            else 0.0,
            "false_negative_reasons": reason_combos(fn),
            "false_positives": len(fp),
            "false_positives_blocked": sum(r.result.decision is Decision.BLOCK for r in fp),
            "false_positive_channels": collections.Counter(
                r.transaction.channel.value for r in fp
            ).most_common(),
            "false_positive_reasons": reason_combos(fp),
        },
    }


def evaluate_challenger(model: FraudModel, records: Sequence[ReplayRecord]) -> dict[str, Any]:
    """Shadow evaluation: what the challenger *would* have decided on the same replay.

    Caveat: profiles evolved under the champion's decisions (only its approvals
    taught them) — exactly as in a real shadow deployment.
    """
    if model.challenger is None or not records:
        return {}
    y: BoolArray = np.asarray([r.pattern is not None for r in records], dtype=np.bool_)
    champion = np.asarray([r.result.risk_score for r in records])
    risk = np.asarray([r.result.challenger_risk or 0.0 for r in records])
    decisions = [decide(float(v)) for v in risk]
    flagged: BoolArray = np.asarray([d is not Decision.APPROVE for d in decisions], dtype=np.bool_)
    blocked: BoolArray = np.asarray([d is Decision.BLOCK for d in decisions], dtype=np.bool_)
    champion_decisions = [r.result.decision for r in records]

    patterns: dict[str, float] = {}
    for pattern in FraudPattern:
        mask: BoolArray = np.asarray([r.pattern is pattern for r in records], dtype=np.bool_)
        if mask.any():
            patterns[pattern.value] = float(flagged[mask].mean())

    x = _test_matrix(records[:1000])
    started = time.perf_counter()
    for row in x:
        model.challenger.risk(row[np.newaxis, :])
    per_call_ms = 1000 * (time.perf_counter() - started) / max(len(x), 1)

    return {
        "pr_auc": float(average_precision_score(y, risk)),
        "champion_pr_auc": float(average_precision_score(y, champion)),
        "recall_flagged": _precision_recall(flagged, y)["recall"],
        "precision_flagged": _precision_recall(flagged, y)["precision"],
        "recall_blocked": _precision_recall(blocked, y)["recall"],
        "precision_blocked": _precision_recall(blocked, y)["precision"],
        "decision_agreement": float(
            np.mean([a is b for a, b in zip(decisions, champion_decisions, strict=True)])
        ),
        "patterns_recall_flagged": patterns,
        "latency_ms_per_call": per_call_ms,
    }


def drift_self_check(model: FraudModel, records: Sequence[ReplayRecord]) -> dict[str, Any]:
    """PSI of the test window against the training reference: should read 'stable'."""
    if model.drift_reference is None or not records:
        return {}
    ref = model.drift_reference
    x = _test_matrix(records)
    risk = np.asarray([r.result.risk_score for r in records])
    features = {n: ref.features[n].psi(x[:, i]) for i, n in enumerate(FEATURE_NAMES)}
    return {"features": features, "risk_score": ref.risk.psi(risk)}


def file_sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()[:12]
