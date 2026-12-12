"""Out-of-distribution check: run the PetosVahti pipeline, untuned, on PaySim.

WHY
    Every number in docs/ so far (PR-AUC 0.943) comes from the project's own
    simulator, whose fraud patterns I also wrote. That proves the pipeline,
    not the detector. PaySim (Lopez-Rojas et al., 2016) is an independent
    synthetic dataset, built by other people from a real mobile-money
    operator's logs. It's still synthetic, but its fraud wasn't designed
    around my features.

WHAT "UNTUNED" MEANS HERE (all fixed before the first run)
    - Same feature code (scoring/features.py), same 12 features.
    - Same Isolation Forest settings as TrainConfig defaults
      (300 trees, max_samples 1024, seed 2026), same isotonic calibration,
      same decision policy thresholds, same online learning policy.
    - Same time-ordered split design, scaled to PaySim's 743 hourly steps:
        warm-up  steps   1-168 (7 days)   profiles only
        train    steps 169-408 (10 days)  forest fitted, labels unused
        calib    steps 409-504 (4 days)   isotonic map score -> P(fraud)
        test     steps 505-743 (~10 days) replayed through the real Scorer
    - Same metrics: evaluate() from training/train.py.

THE ADAPTER (PaySim row -> Transaction), decided before looking at results
    customer_id = nameOrig          payee_id = nameDest
    timestamp   = 2026-01-01 00:00 Helsinki + (step - 1) hours
    amount_eur  = amount (PaySim's currency unit, taken as-is)
    channel     = TRANSFER, CASH_OUT -> SEPA_INSTANT (instant, irrevocable)
                  PAYMENT            -> CARD
                  DEBIT, CASH_IN     -> ONLINE_BANK
    device_id   = one per customer (PaySim has no devices)
    country     = FI (PaySim has no countries)
    Transactions are built with model_construct(): PaySim amounts go up to
    ~92 million, above the API's 1,000,000 validation cap, and dropping
    them would quietly remove the largest frauds.

    `--all-non-instant` re-runs with every channel mapped to ONLINE_BANK, as
    a sensitivity check on the one judgement call in the mapping.

SAMPLE
    The feature store keeps one profile per customer and PaySim has about
    6.3 million customers, too many for an 8 GB machine. `--fraction` keeps a
    fixed share of customers, chosen by hashing nameOrig, so every kept
    customer keeps their whole history and the fraud rate stays natural.

USAGE
    python scripts/eval_paysim.py path/to/paysim.zip            # or the .csv
    python scripts/eval_paysim.py paysim.zip --fraction 0.2 --out docs/07-validation/paysim.json
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from collections.abc import Iterator
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.metrics import average_precision_score, roc_auc_score

from petosvahti.domain import HELSINKI, Channel, FraudPattern, Transaction
from petosvahti.scoring.features import FEATURE_NAMES, FeatureStore
from petosvahti.scoring.forest import CompiledForest
from petosvahti.scoring.model import FraudModel
from petosvahti.scoring.reasons import base_rates
from petosvahti.scoring.scorer import Scorer
from petosvahti.training.train import (
    ReplayRecord,
    TrainConfig,
    Window,
    _isotonic,
    evaluate,
    threshold_curve,
)

START = datetime(2026, 1, 1, tzinfo=HELSINKI)
WARMUP_END, TRAIN_END, CALIB_END = 168, 408, 504  # last step of each window

CHANNELS = {
    "TRANSFER": Channel.SEPA_INSTANT,
    "CASH_OUT": Channel.SEPA_INSTANT,
    "PAYMENT": Channel.CARD,
    "DEBIT": Channel.ONLINE_BANK,
    "CASH_IN": Channel.ONLINE_BANK,
}

# PaySim has no fraud typology; evaluate() needs a non-None pattern to mark
# fraud. Per-pattern numbers are dropped from the report for that reason.
FRAUD_MARK = FraudPattern.APP_SCAM


def load(path: Path, fraction: float) -> pd.DataFrame:
    cols = ["step", "type", "amount", "nameOrig", "nameDest", "isFraud", "isFlaggedFraud"]
    df = pd.read_csv(path, usecols=cols)  # pandas reads a single-file .zip directly
    if fraction < 1.0:
        cut = int(fraction * 10_000)
        keep = df["nameOrig"].map(
            lambda s: int(hashlib.md5(s.encode()).hexdigest()[:8], 16) % 10_000 < cut
        )
        df = df[keep]
    # A handful of zero-amount rows: not payments, so they're left out.
    df = df[df["amount"] > 0]
    return df.sort_values("step", kind="stable").reset_index(drop=True)


def transactions(
    df: pd.DataFrame, all_non_instant: bool
) -> Iterator[tuple[int, Transaction, bool]]:
    for i, (step, typ, amount, orig, dest, fraud) in enumerate(
        zip(
            df["step"],
            df["type"],
            df["amount"],
            df["nameOrig"],
            df["nameDest"],
            df["isFraud"],
            strict=True,
        )
    ):
        channel = Channel.ONLINE_BANK if all_non_instant else CHANNELS[typ]
        tx = Transaction.model_construct(
            transaction_id=f"ps{i}",
            customer_id=orig,
            timestamp=START + timedelta(hours=int(step) - 1),
            amount_eur=float(amount),
            channel=channel,
            payee_id=dest,
            payee_name=dest,
            country="FI",
            device_id=f"dev-{orig}",
        )
        yield int(step), tx, bool(fraud)


def run(path: Path, fraction: float, all_non_instant: bool, log=print) -> dict[str, Any]:
    t0 = time.perf_counter()
    df = load(path, fraction)
    cfg = TrainConfig()  # defaults, untouched
    log(
        f"loaded {len(df):,} rows ({df['nameOrig'].nunique():,} customers, "
        f"{int(df['isFraud'].sum()):,} fraud) in {time.perf_counter() - t0:.0f}s"
    )

    store = FeatureStore()
    train_w, calib_w = Window(), Window()
    test: list[tuple[Transaction, bool]] = []
    rule_flags: list[bool] = []  # PaySim's own isFlaggedFraud rule, for context
    for (step, tx, fraud), flagged in zip(
        transactions(df, all_non_instant), df["isFlaggedFraud"], strict=True
    ):
        if step <= WARMUP_END:
            store.update(tx, learn=True)
        elif step <= TRAIN_END:
            train_w.rows.append(store.extract_and_update(tx, learn=True))
            train_w.patterns.append(FRAUD_MARK if fraud else None)
        elif step <= CALIB_END:
            calib_w.rows.append(store.extract_and_update(tx, learn=True))
            calib_w.patterns.append(FRAUD_MARK if fraud else None)
        else:
            test.append((tx, fraud))
            rule_flags.append(bool(flagged))
    log(
        f"features: {len(train_w.rows):,} train, {len(calib_w.rows):,} calib, "
        f"{len(test):,} test ({time.perf_counter() - t0:.0f}s)"
    )

    forest = IsolationForest(
        n_estimators=cfg.n_estimators,
        max_samples=cfg.max_samples,
        contamination="auto",
        random_state=cfg.seed,
    ).fit(train_w.x())
    calib_anomaly = -forest.score_samples(calib_w.x())
    knots = _isotonic(calib_anomaly, calib_w.y())
    trained_at = datetime.now(UTC)
    model = FraudModel(
        forest=forest,
        compiled=CompiledForest.from_sklearn(forest),
        calibration=knots,
        reason_rates=base_rates(train_w.rows),
        version=f"iforest-paysim-{trained_at:%Y%m%d}-s{cfg.seed}",
        trained_at=trained_at.isoformat(timespec="seconds"),
        challenger=None,
    )

    scorer = Scorer(model, store)
    records = [
        ReplayRecord(tx, FRAUD_MARK if fraud else None, scorer.score(tx)) for tx, fraud in test
    ]
    log(f"replayed {len(records):,} test transactions ({time.perf_counter() - t0:.0f}s)")

    evaluation = evaluate(records, train_w, cfg)
    evaluation.pop("patterns", None)  # meaningless: PaySim has no typology
    evaluation["errors"].pop("false_negative_patterns", None)

    y = np.asarray([fraud for _, fraud in test], dtype=bool)
    risk = np.asarray([r.result.risk_score for r in records])
    # Unsupervised anomaly score before calibration, to show calibration didn't do the work.
    raw = -forest.score_samples(
        np.asarray([[r.result.features[n] for n in FEATURE_NAMES] for r in records])
    )
    by_type: dict[str, dict[str, float]] = {}
    test_types = df.loc[df["step"] > CALIB_END, "type"].to_numpy()
    for typ in sorted(set(test_types)):
        m = test_types == typ
        entry: dict[str, float] = {"transactions": int(m.sum()), "fraud": int(y[m].sum())}
        if 0 < y[m].sum() < m.sum():
            entry["pr_auc"] = float(average_precision_score(y[m], risk[m]))
        by_type[typ] = entry

    evaluation["paysim"] = {
        "file": path.name,
        "customer_fraction": fraction,
        "channel_mapping": "all ONLINE_BANK"
        if all_non_instant
        else {k: v.value for k, v in CHANNELS.items()},
        "windows_steps": {
            "warmup": [1, WARMUP_END],
            "train": [WARMUP_END + 1, TRAIN_END],
            "calib": [TRAIN_END + 1, CALIB_END],
            "test": [CALIB_END + 1, 743],
        },
        "pr_auc_random_baseline": float(y.mean()),
        "pr_auc_uncalibrated_anomaly": float(average_precision_score(y, raw)),
        "roc_auc_uncalibrated_anomaly": float(roc_auc_score(y, raw)),
        "paysim_isFlaggedFraud_rule": {
            "precision": float(y[np.asarray(rule_flags)].mean()) if any(rule_flags) else 0.0,
            "recall": float(np.asarray(rule_flags)[y].mean()) if y.any() else 0.0,
        },
        "customers_with_one_transaction_share": float((df["nameOrig"].value_counts() == 1).mean()),
        "by_type": by_type,
        "calibration_thresholds": threshold_curve(
            model.risk_from_anomaly(calib_anomaly), calib_w.y().astype(bool)
        ),
        "config": {k: str(v) for k, v in asdict(cfg).items()},
        "runtime_s": round(time.perf_counter() - t0, 1),
    }
    return evaluation


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("path", type=Path, help="PaySim .zip or .csv from Kaggle")
    ap.add_argument(
        "--fraction", type=float, default=0.2, help="share of customers kept (default 0.2)"
    )
    ap.add_argument(
        "--all-non-instant", action="store_true", help="sensitivity run: no instant channels"
    )
    ap.add_argument("--out", type=Path, help="write the evaluation JSON here")
    args = ap.parse_args()

    result = run(args.path, args.fraction, args.all_non_instant)
    h, ps = result["headline"], result["paysim"]
    print(
        f"\nPR-AUC {h['pr_auc']:.3f}  (random baseline {ps['pr_auc_random_baseline']:.4f}, "
        f"synthetic result 0.943)"
    )
    print(
        f"ROC-AUC {h['roc_auc']:.3f}  recall flagged {h['recall_flagged']:.3f}  "
        f"precision flagged {h['precision_flagged']:.3f}  supervised upper bound "
        f"{result['baselines']['supervised_pr_auc']:.3f}"
    )
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(result, indent=2, default=str))
        print(f"wrote {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
