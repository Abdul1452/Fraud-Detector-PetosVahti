# Independent check — the same pipeline, untuned, on PaySim

**Date:** 2026-12-12 · **Dataset:** PaySim [R26], 20 % of customers (1,272,048 transactions, 1,270,191 customers, 1,660 fraud) · **Script:** [`scripts/eval_paysim.py`](../../scripts/eval_paysim.py) · **Raw results:** [`paysim/results.json`](paysim/results.json), [`paysim/results-all-non-instant.json`](paysim/results-all-non-instant.json)

## Why this exists

Every number in [model-evaluation-v2](model-evaluation-v2.md), including PR-AUC 0.943, comes from my own simulator, whose fraud patterns I also wrote. That shows the pipeline works and the features carry signal **on fraud designed around them**. It doesn't show the detector works on anything else. This check runs the same pipeline on data I didn't make.

PaySim is not real bank data either: it's a public synthetic dataset built by other researchers from one month of a real mobile-money operator's logs. What matters here is that its fraud wasn't designed around my features.

## What "untuned" means

Fixed before the first run, and not changed after seeing results:

- **Same code:** the feature store, the 12 features, `IsolationForest(n_estimators=300, max_samples=1024, seed 2026)`, isotonic calibration, the decision policy (approve < 20 ≤ review ≤ 85 < block) and the online learning rule. `evaluate()` from `training/train.py` produces the metrics.
- **Same split design**, scaled to PaySim's 743 hourly steps: warm-up steps 1–168 (profiles only), train 169–408 (forest fitted, labels unused), calibration 409–504, test 505–743 replayed through the real `Scorer`.
- **An adapter, decided in advance:** `nameOrig` → customer, `nameDest` → payee, step → hour from 1 Jan 2026 (Helsinki), amount as-is. TRANSFER and CASH_OUT map to an instant, irrevocable rail; PAYMENT to card; DEBIT and CASH_IN to online bank. PaySim has no devices or countries, so each customer gets one device and country FI.
- **Sample:** the feature store keeps one profile per customer, and PaySim's ~6.3 million customers don't fit in 8 GB of memory. A fixed 20 % of customers is kept by hashing `nameOrig`, so each kept customer keeps their whole history and the fraud rate stays natural.

## Results

Test window: 59,862 transactions, 522 fraud (0.87 %).

| Metric | PaySim (untuned) | Own synthetic data (v2) |
|---|---|---|
| PR-AUC | **0.057** (random: 0.009) | 0.943 |
| ROC-AUC | 0.800 | 0.993 |
| Supervised reference on the same features (sees labels) | 0.072 | 0.906 |
| Fraud flagged (review + block) | 2.5 % at 34.2 % precision | 95.2 % at 88.2 % precision |
| Fraud blocked outright | 0 % | 81.6 % |
| Precision @ top-1 % | 6.5 % | 43.1 % |
| Scoring latency p50 / p95 / p99 | 0.13 / 0.24 / 0.37 ms | 0.37 / 0.59 / 0.78 ms |

By transaction type (PaySim only has fraud in two): TRANSFER PR-AUC 0.181, CASH_OUT 0.101. PaySim's own built-in rule (`isFlaggedFraud`) catches 0.4 % of test fraud, at 100 % precision.

**Sensitivity:** the one judgement call in the adapter is which PaySim types count as instant. With every channel mapped to a non-instant rail instead, PR-AUC is 0.051 (ROC-AUC 0.756). The conclusion doesn't depend on that choice.

## What it means

**The 0.943 does not transfer.** On PaySim the detector ranks fraud about 6.5 times better than random, but it flags almost none of it, and nothing gets blocked. I'm reporting this as it is.

Three reasons, from the numbers above:

1. **The features need customer history, and PaySim has almost none.** 99.85 % of PaySim customers make exactly one transaction. Every feature that compares a payment with the customer's own past (unusual amount for them, first payment to this payee, new device, velocity) is the same for everyone: every customer is a first-time customer. Detection is left with amount, rail and time of day. This is the main finding: **customers with no history are a blind spot.** In a bank that means new customers and new accounts, which is exactly where account-opening fraud and mule accounts sit.
2. **It's the features, not the model.** A supervised model trained on the same features with labels gets only 0.072. Retuning the forest wouldn't fix this; the information isn't in the features.
3. **Calibration doesn't survive a base-rate shift.** In the full PaySim file, legitimate traffic falls from about 17,000 to about 1,000 transactions an hour after hour 408, while fraud stays at about 11 an hour throughout. So the fraud rate goes from 0.064 % in the training window to 0.87 % in the test window, a 14× shift. The isotonic map and the policy thresholds were learned at the old rate, so almost every risk score lands below the review line. In production, that is a reason to recalibrate per deployment and to treat a change in base rate as drift, not to trust thresholds carried over from another dataset.

What held up: the pipeline ran unchanged on 1.27 million foreign transactions, and scoring latency stayed under 0.4 ms at p99.

## What would actually improve it

Not done here, because that would be tuning on the test data:

- **Cold-start features** that don't need the customer's past: the payee's history (how many different senders a payee has had in the last hour is a classic mule signal), and the balance fields PaySim has (`oldbalanceOrg`, `newbalanceOrig`): 98 % of PaySim frauds leave the sender's balance at zero.
- **A recalibration step** for a new deployment, with the policy thresholds chosen on that deployment's own calibration window.
- **A fair test of the history features** needs data where customers transact repeatedly. Neither PaySim nor the ULB credit-card set [R17] has that. ULB has no customer IDs at all, so the pipeline can't run on it; `scripts/benchmark_kaggle.py` already runs the bare algorithm there as a separate sanity check.

## Reproduce

```bash
pip install -e .
# PaySim from Kaggle ("Synthetic Financial Datasets For Fraud Detection"), kept zipped
python scripts/eval_paysim.py archive.zip --out docs/05-evaluation/paysim/results.json
python scripts/eval_paysim.py archive.zip --all-non-instant --out docs/05-evaluation/paysim/results-all-non-instant.json
```

Deterministic: the same file and fraction give the same numbers (runtime about a minute).
