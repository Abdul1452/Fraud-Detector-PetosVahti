# Architecture Overview — Petosvahti

*Audience: engineers and reviewers who want to know how the system fits together and why. Citations `[Rn]` resolve in [`docs/references.md`](../references.md).*

## 1. Shape of the system

```
                       ┌──────────────────────── petosvahti.scoring (framework-free core) ───────────────────────┐
 Transaction ─────────▶│ FeatureStore ──▶ CompiledForest ──▶ isotonic map ──▶ decide() ──▶ ScoreResult + reasons │
                       │ (per customer)    (Isolation Forest)  (→ P(fraud))     (20 / 85)                          │
                       └──────────────────────────────────────────────▲──────────────────────────────────────────┘
                                                                      │ Scorer.score(tx)
          ┌───────────────────────────────┬───────────────────────────┼──────────────────────────────┐
   api/app.py (POST /score)     api/sources.SimulatorSource   api/sources.KafkaSource       training/train.py
   HTTP adapter                 in-process demo stream        petosvahti.transactions →     offline replay
                                                              petosvahti.decisions          evaluation
                                       │
                                       ▼ every ScoreResult (API, simulator, Kafka)
                     api/recorder.Recorder ──▶ Feed (dashboard, /metrics)
                                           ├──▶ DriftMonitor (PSI vs. training window)
                                           └──▶ AuditLog ──▶ SQLite / PostgreSQL  ◀── analyst reviews
```

The scoring package knows nothing about HTTP, Kafka or threads beyond one lock. Every adapter — the API, the simulator loop, the Kafka consumer and the training replay — calls the same `Scorer.score(tx)`. The evaluation therefore measures exactly the code path that serves traffic.

Every decision then goes through one sink, `Recorder.add`, so nothing can reach the dashboard without also reaching the audit trail and the drift window. Each `ScoreResult` also carries `challenger_risk`, the autoencoder challenger's shadow score, which never influences the decision.

## 2. Components

| Module | Responsibility |
|---|---|
| `domain.py` | `Transaction` (validated, label-free), `Channel`, `FraudPattern`, Helsinki time zone |
| `generator/` | Seeded event simulation of Finnish customers and three fraud typologies |
| `scoring/features.py` | Per-customer profile store and the 12-feature vector |
| `scoring/forest.py` | Isolation Forest compiled to flat arrays for sub-millisecond single-row inference |
| `scoring/model.py` | Forest + calibration + reason base rates; joblib persistence with a feature-schema check |
| `scoring/reasons.py` | Reason-code rules, ranked by rarity |
| `scoring/policy.py` | Risk → `approve` / `review` / `block` |
| `scoring/scorer.py` | Thread-safe extract → predict → decide → learn |
| `training/` | Time-ordered splits, fit, calibrate, replay-evaluate, render the report |
| `scoring/autoencoder.py` | Challenger: reconstruction-error anomaly score, numpy inference, shadow mode |
| `scoring/drift.py` | Training-window drift reference and live PSI monitor |
| `scoring/snapshot.py` | Gzip-JSON feature-store snapshots with Kafka offsets, atomic writes |
| `audit/` | Decision audit log (SQLite / PostgreSQL), batched async writer, append-only analyst reviews |
| `api/` | FastAPI app, live feed + Prometheus metrics, stream sources, dashboard, recorder sink |
| `api/security.py` | API-key authentication and per-client token-bucket rate limiting |
| `streaming/kafka.py` | Wire format, topic creation, producer, consume-score-publish loop, offset tracking, end-to-end latency |

Generator assumptions and their sources: [`generator-assumptions.md`](generator-assumptions.md). Operating the service: [`../07-operations/runbook.md`](../07-operations/runbook.md).

## 3. Key decisions

Each entry records the decision, the alternative and the reason — a lightweight decision log in the spirit of ADRs [R24].

**D1 — Synthetic Finnish data instead of training on Kaggle.** The Kaggle set [R17] is PCA-anonymised card data: no customer, payee, device, rail or local time, so none of the behavioural features this product is about can be computed on it. A seeded generator gives Finnish rails, labelled typologies and unlimited, GDPR-free data. *Cost:* circularity — I wrote both the fraud and the detector. Mitigated, not removed, by realistic legit look-alikes (new merchants, second-hand purchases, travel, rent, family transfers) and by a separate Kaggle sanity check (`scripts/benchmark_kaggle.py`).

**D2 — Unsupervised Isolation Forest [R18][R19] as the baseline.** Real fraud labels arrive weeks late and incomplete; an anomaly model works from day one on unlabelled traffic. Labels are used only on a held-out window to calibrate and choose thresholds. A supervised model is the natural challenger once analysts confirm `review` outcomes; the report includes an untuned gradient-boosting reference for scale.

**D3 — Stateful per-customer features.** "€4 800" means nothing; "€4 800 by Siirto to someone this customer has never paid, 40× their usual amount" is the signal. The store is in-memory for the demo. Production would use a keyed state store (Kafka Streams / Flink) or Redis, partitioned by customer id — which is why Kafka messages are keyed by customer.

**D4 — Learn only from approved payments, with a 24 h beneficiary cooling-off.** Without this, a blocked transfer would teach the profile that the mule's IBAN is a known payee, and an approved first APP-scam transfer would whitelist the mule for the second. Found through error analysis; it lifted APP-scam detection substantially (see the evaluation report).

**D5 — Compile the forest instead of calling `score_samples`.** scikit-learn costs ~30 ms per single-row call (Python loop over trees) — a third of the p99 < 100 ms budget that IPR's ≤ 10 s instant-payment window leaves us. Flattening the trees and walking all of them in ~10 vectorised numpy steps gives identical scores (tested to 1e-12) in ~0.05–0.4 ms. Batches still use scikit-learn, which is faster there.

**D6 — Isotonic, not Platt, calibration.** At a ~0.4 % base rate the logistic curve was badly under-confident in the tail: at the provisional review threshold of 60 it flagged only a third of fraud, while transactions it scored ≥ 20 were ~89 % fraud. Isotonic regression is monotone (ranking unchanged) and fits the actual shape.

**D7 — Thresholds 20 / 85, chosen on the calibration window.** Review ≥ 20 (one-in-five or better odds of fraud is worth an analyst's minute; ≈ 1 review case per 1 000 tx). Block > 85 (precision ≈ 98 % on test). The review band is the GDPR Art. 22 human-in-the-loop path [R9].

**D8 — Reason codes are descriptive rules, not SHAP.** Isolation Forest has no native attribution. Rules over the model's own features, ranked by surprisal in training data, tell an analyst or a disputing customer *what was unusual*. They do not claim to decompose the score; this is stated in the code and the report.

**D9 — Kafka consumer replays the topic on start.** *Superseded by D13 when a snapshot exists.* Profiles are in memory, so on startup the API consumes from the earliest offset with a fresh group id: `replay=1` messages only warm profiles, live ones are scored. The log is the source of truth. Still the behaviour on a cold start.

**D10 — Polling dashboard, no front-end build.** One static HTML file with vanilla JS polls `/api/events?since=N` every second. No bundler, no CDN, works offline; all user-supplied strings are rendered with `textContent`.

**D11 — Audit log written asynchronously, append-only, two backends.** Writing to a database inside the scoring call would put disk and network latency into the ≤ 10 s instant-payment path. `record()` only enqueues; a background thread inserts in batches. If the queue (20 000) fills, records are dropped *and counted* in `/health` and `/metrics` — scoring is never slowed, and in streaming mode the decisions topic is a second durable copy. *Alternative:* synchronous insert per decision (simpler, guaranteed, but couples scoring latency to the DB). Analyst verdicts are rows in a separate `reviews` table; the model's decision is never edited, so the trail shows what the machine decided and what a human concluded. SQLite for zero-setup local use, PostgreSQL in Compose and CI; one URL setting chooses.

**D12 — API keys in-process, not a gateway.** A shared network is the minimum threat model: keys via `PETOSVAHTI_API_KEYS`, constant-time comparison, a hashed key identity for logs and rate-limit buckets. Liveness, metrics, model info and docs stay open because probes and scrapers must not need secrets and none of them expose customer data. With no keys configured the API is open and logs a warning — the local demo stays zero-setup. Production would front this with a gateway/mTLS and role separation (analyst vs. operator).

**D13 — Feature-store snapshots consistent with Kafka offsets.** Supersedes D9 on restart. The consumer tracks the next offset per partition and, from its own thread between messages, saves profiles and offsets together (gzip JSON, atomic rename), so the pair is always consistent. On restart it assigns partitions at the stored offsets. Stored offsets beyond the log end mean the topic was recreated: the restored state is discarded and the topic replayed. The same in-memory offsets also fix a latent double-count — a consumer retry after a broker error used to replay the topic onto profiles that already contained it. JSON, not pickle: a snapshot is data and must never execute code. *Alternative:* external keyed store (Redis, Kafka Streams state store) — the production path, out of scope for a laptop demo.

**D14 — Autoencoder challenger in shadow mode, not promoted.** Same train/calibrate windows, same isotonic calibration, scored on every decision and persisted, never decides. On the v2 replay it reaches PR-AUC 0.66 vs. the forest's 0.94 and misses almost all APP scams, so it stays in shadow. The infrastructure — shadow score in every result, audit column, side-by-side report — is what a supervised challenger trained on analyst reviews will reuse. Inference is a numpy forward pass over the fitted weights (tested equal to scikit-learn), adding < 0.1 ms per call.

**D15 — PSI drift monitoring against the training window.** Labels arrive late; input drift is the earliest warning available. Decile bins per feature and for the risk score are stored in the model; the service compares a rolling window (5 000 decisions) and reports PSI with the conventional 0.10 / 0.25 bands. PSI says the population changed, not that the model got worse — it is a trigger for investigation and retraining, not an automatic action.

**D16 — End-to-end latency from a producer timestamp header.** In-process latency says nothing about queueing. The producer stamps `produced-at-ms`; the consumer measures produce → decision-published. Both clocks are wall clocks on the same host in Compose; across hosts this would need synchronised clocks and is reported, not alarmed on.

## 4. Non-functional properties

| Property | Status |
|---|---|
| Latency | p99 ≈ 1 ms in-process, ≈ 9 ms through HTTP on a laptop (target < 100 ms) |
| Throughput | Scoring is serialised by one lock: ≈ 1 900 tx/s in-process on a laptop (0.5 ms average, including Pydantic result building); scale out by partitioning on customer id |
| Reproducibility | Every number in the evaluation report regenerates from the seed; the Docker image trains at build time |
| Auditability | Each decision persisted (SQLite/PostgreSQL) with model version, reasons, features, latency and challenger score; analyst reviews append-only; also streamed to `petosvahti.decisions` |
| Observability | `/health`, Prometheus `/metrics` (decisions, latency quantiles, model info, audit writer counters, drift PSI, Kafka end-to-end latency), `/api/drift` |
| Security | API-key auth on data endpoints, rate limit on `/score`; secrets only via environment |
| Durability | Feature-store snapshots (API-only and Kafka modes) with offset checkpoints; audit DB on a named volume in Compose |
| Privacy | Synthetic data only; data, model files, runtime state and audit DBs are git-ignored and docker-ignored |

## 5. Known gaps (deliberately out of scope)

- **Single-instance state.** Profiles live in one process with snapshots; scaling out needs partition-aligned instances or an external keyed store (D13).
- **Authentication is minimal.** Static API keys, no roles, no key rotation endpoint; production would use a gateway, OAuth2/mTLS and analyst/operator roles (D12).
- **No automated retraining.** Drift is detected and reviews are collected as labels, but retraining and promotion are manual (D14, D15).
- **Audit writes can be dropped under extreme load** — counted and visible, not prevented (D11).
- **Generator is stationary and hand-parameterised** — see [generator assumptions](generator-assumptions.md).
