# Final Report — Petosvahti

*Closure report for the project (backlog story S7.3). Audience: course reviewers and anyone evaluating the project. Release 1.1.0, November 2026. Citations `[Rn]` resolve in [`docs/references.md`](../references.md).*

## 1. Summary

Petosvahti is a working real-time fraud-scoring service for Finnish payment rails. A seeded simulator produces a month of synthetic Finnish payments with three fraud typologies; per-customer behavioural features feed an Isolation Forest compiled for sub-millisecond inference; an isotonic calibration turns the anomaly score into a fraud probability and a three-way decision (approve / review / block) with reason codes. The same scoring core runs behind a FastAPI service, an in-process simulator and a Kafka consumer, with a live dashboard, Prometheus metrics, a persisted audit trail with analyst reviews, API-key access control, durable customer state, a shadow challenger and drift monitoring.

All five objectives in the [charter](../01-governance/project-charter.md) were met — on synthetic data, which is the central limitation (§5).

## 2. Objectives vs. results

| Objective | Target | Result |
|---|---|---|
| O1 detection | PR-AUC ≥ 0.70 | **0.943**; 95.2 % of fraud flagged at 88.2 % precision; 81.6 % blocked at 97.7 % precision; 0.085 legitimate payments blocked per 1 000 |
| O2 latency | p99 < 100 ms | 0.78 ms in-process; ≈ 9 ms over HTTP |
| O3 streaming | ≥ 50 tx/s, end-to-end latency reported | ≈ 1 900 tx/s in-process; produce → decision latency in `/health` and `/metrics` |
| O4 explainable, auditable | Reasons + persisted decisions | Reason codes on every decision; SQLite/PostgreSQL audit log with append-only analyst reviews |
| O5 delivery quality | CI, ≥ 80 % coverage, decision log | Ruff, strict mypy, 95 % coverage gate, PostgreSQL in CI, Docker smoke test; decisions D1–D16 |

Source: [model evaluation v2](../05-evaluation/model-evaluation-v2.md), regenerated from seed 2026; the champion numbers are identical to v1.

## 3. What was built

| Area | Delivered |
|---|---|
| Data | Seeded Finnish simulator: 5 rails, merchants, P2P friends, rent, travel, Helsinki daily rhythm; APP scam, account takeover, card testing ([assumptions](../03-architecture/generator-assumptions.md)) |
| Model | 12 stateful features; Isolation Forest compiled to flat arrays (identical scores, ~100× faster per row); isotonic calibration; thresholds 20 / 85 chosen on a separate calibration window |
| Evaluation | Time-ordered splits; test window replayed through the live scorer; rules and supervised baselines; error analysis; shadow challenger comparison; drift self-check |
| Service | FastAPI `/score`, dashboard, `/metrics`, `/health`; simulator and Kafka sources; API keys and rate limiting |
| Operations | Audit log + review queue; feature-store snapshots with Kafka offset checkpoints; PSI drift; end-to-end latency; Docker Compose with Kafka and PostgreSQL; [runbook](../07-operations/runbook.md) |
| Governance | Business case, charter, risk register, backlog, ways of working, regulatory context, sprint records, ADR-style decision log |

## 4. What was not done

| Item | Why / where it stands |
|---|---|
| Demo video (S7.2) | Not recorded; the [demo guide](../06-demo/demo-guide.md) is its script |
| Clean-machine stranger test (S6.2) | CI installs from scratch and smoke-tests the image on every push; no human test recorded |
| Regulatory re-verification (S7.1, risk R7) | Facts as verified July 2026; must be re-checked before external presentation |
| Generator calibrated to Bank of Finland statistics (S3.4) | Market structure is sourced; numeric parameters are hand-set and documented as such |
| Supervised challenger, automated retraining | Icebox; the audit log already collects the labels it needs |

## 5. Limitations

- **Circular evaluation (risk R3).** The same author wrote the fraud patterns and the detector. The numbers show the pipeline works and the features carry signal; they do not predict performance on real bank traffic, where fraud adapts and labels are late and incomplete.
- **Stationary simulation.** No seasonality or behaviour change, so drift monitoring is exercised only by the demo's higher fraud rate.
- **Single-instance state.** Snapshots make one instance durable; horizontal scaling needs partition-aligned instances or an external state store.
- **Minimal access control.** Static API keys, no roles; production needs a gateway and analyst/operator separation.

## 6. Retrospective (whole project)

*Grounded in what the repository records — decisions, reports and sprint records. Personal reflections (energy, what felt hard) belong to the project owner and are not written here on their behalf.*

**What worked**

- *One scoring path for everything.* The API, simulator, Kafka consumer and evaluation all call `Scorer.score`, so the evaluation measures the production code path, and new features (audit, drift, shadow challenger) plugged in at one place (`Recorder`).
- *Error analysis over hyper-parameter search.* The largest gains came from understanding misses: isotonic instead of Platt calibration (D6), the APP-scam interaction feature, and the 24 h beneficiary cooling-off (D4) took APP-scam recall from 18–37 % during development to 99 % on the final test window.
- *Measuring before optimising.* The ~30 ms per-row cost of scikit-learn was found by measurement and fixed by compiling the forest (D5), with a parity test proving identical scores.
- *Honesty sections.* Every report states the synthetic-data limitation; a challenger that lost is reported as a loss.

**What cost more than expected**

- Sprint 0 tooling friction (≈ 2 weeks instead of 1, per the Sprint 0 review).
- State in a streaming system: making restarts correct needed offsets and profiles saved together, and surfaced a double-count bug in consumer retries that had been invisible in demos.

**What to do differently next time**

- Build the audit log and the analyst review loop early. They are what turn a scorer into a fraud *system*, and they produce the labels a better model needs.
- Calibrate the generator against published statistics from the start, so the evaluation's optimism could at least be bounded.

## 7. Handover

- Run: `petosvahti demo` (local) or `docker compose up --build` (full stack). Operate: [runbook](../07-operations/runbook.md).
- Next steps, in order: supervised challenger on audit-log reviews compared on the same replay harness; drift-triggered retraining with a promotion checklist; external keyed state store; gateway-based auth with roles.
