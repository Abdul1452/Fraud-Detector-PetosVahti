# Petosvahti 🇫🇮

**Real-time transaction fraud detection for the Finnish payments market.**

![Live dashboard: an account takeover and a "safe account" scam are injected, sent to review, then blocked with reason codes](docs/06-demo/demo.gif)

Petosvahti (*Finnish: "fraud guard"*) is a Stripe Radar-style fraud detection service: transactions stream in (in-process simulator or Kafka), an Isolation Forest scores each one for fraud risk in under a millisecond, and a FastAPI service returns `approve` / `review` / `block` with human-readable reason codes — watched live on an ops dashboard, persisted in an audit log, and worked by analysts in a review queue.

> Portfolio & learning project by [Abdullahi Olamilekan Abdulwasiu](https://github.com/Abdul1452) — Software Engineering & Project Management, Turku UAS. Run with the documentation and governance discipline of a real Finnish enterprise (Nordea/Wärtsilä-style).

## Run the demo (2 minutes)

```bash
git clone https://github.com/Abdul1452/Fraud-Detector-PetosVahti.git
cd Fraud-Detector-PetosVahti
python -m venv .venv
.venv\Scripts\activate            # Windows   (macOS/Linux: source .venv/bin/activate)
pip install -e ".[dev]"
petosvahti demo                   # trains the model on first run (~2 min), opens the dashboard
```

`petosvahti demo --quick` trains a small model in ~15 s instead. The dashboard is at <http://localhost:8000>, interactive API docs at <http://localhost:8000/docs>. Decisions are written to a local audit log (`data/audit.sqlite3`).

What to try — the full walkthrough is in [`docs/06-demo/demo-guide.md`](docs/06-demo/demo-guide.md):

1. **Watch the stream**: 500 simulated Finnish customers paying at Prisma, K-Citymarket, Wolt, by MobilePay and Siirto — almost all approved at risk ≈ 0.
2. **Launch an attack**: inject a "safe account" APP scam, an account takeover or a card-testing burst and watch it get held or blocked, with the reasons.
3. **Try a payment yourself**: score an everyday purchase vs. a €4 800 Siirto transfer to a stranger for the *same* customer.
4. **Be the analyst**: confirm or release payments in the review queue — verdicts are stored next to, never over, the model's decision.
5. **Check the numbers**: fraud caught, false alarms, p99 latency, drift (PSI) — and `/metrics` in Prometheus format.

### With Kafka and PostgreSQL (Docker)

```bash
docker compose up --build         # Kafka (KRaft) + producer + scoring API + PostgreSQL audit log → http://localhost:8000
PETOSVAHTI_API_KEYS=change-me docker compose up --build    # same, with API keys required
```

The producer replays 35 days of synthetic history to `petosvahti.transactions` (warms customer profiles), then streams live; the API consumes, scores, publishes every decision to `petosvahti.decisions` and persists it in PostgreSQL. Profiles are checkpointed together with the consumed offsets, so `docker compose restart api` resumes instead of replaying. The dashboard works the same, minus the simulator-only panels (attack injection, "try it"). `docker compose down` gives a clean stream; `down -v` also wipes the audit database.

## Results

From the [model evaluation report](docs/05-evaluation/model-evaluation-v2.md) — 2 000 synthetic customers, time-ordered splits, the 14-day test window replayed through the real online scorer:

| | Petosvahti | Static rules baseline |
|---|---|---|
| PR-AUC | **0.943** (supervised reference: 0.906; autoencoder challenger: 0.663) | — |
| Fraud flagged (review + block) | **95.2 %** at 88.2 % precision | 84.9 % at 74.4 % precision |
| Fraud blocked outright | 81.6 % at 97.7 % precision | — |
| Legit payments blocked | 0.085 per 1 000 | — |
| Scoring latency p99 | **~1 ms** in-process · ~9 ms over HTTP | target < 100 ms |

These are numbers on **synthetic data whose fraud patterns I also wrote** — they show the pipeline works and the features carry signal, not what it would achieve on real bank traffic. The report's limitations section and the [generator assumptions](docs/03-architecture/generator-assumptions.md) say this at length.

**Independent check:** run untuned on PaySim, a public synthetic dataset I didn't make, the same pipeline scores **PR-AUC 0.057** (random: 0.009; ROC-AUC 0.80). The 0.943 doesn't transfer. 99.85 % of PaySim customers make a single transaction, so the per-customer history features have nothing to compare against: customers with no history are this detector's blind spot. Details and what would fix it: [independent check on PaySim](docs/05-evaluation/independent-check-paysim.md).

## Why Finland?

- **PSD3/PSR (agreed 2025–2026)** shifts liability for authorised push payment (APP) fraud onto payment service providers that fail to meet detection standards — real-time fraud scoring is becoming a regulatory necessity, not a nice-to-have.
- **SEPA Instant Payments Regulation**: since October 2025 all euro-area banks must send/receive instant credit transfers (≤10 s). Instant money means instant fraud — batch detection is obsolete.
- Finland's payment mix is distinctive: online bank transfers dominate e-commerce, Siirto (OP + Nordea joint venture) handles phone-number-based instant payments, and Vipps MobilePay is ubiquitous for P2P.

## How it works

```
 Simulator (in-process)  ─┐
                          ├─▶ Scorer ─▶ FeatureStore ─▶ IsolationForest ─▶ isotonic ─▶ policy ─▶ decision + reasons
 Kafka transactions topic ┘     │       (per-customer,    (compiled,       calibration   20 / 85      │
                                │        snapshotted)      <1 ms)          → P(fraud)                 │
                                │                          autoencoder challenger (shadow) ───────────┤
                                ├─▶ FastAPI  POST /score · /health · /metrics · dashboard             ▼
                                └─▶ Kafka decisions topic          Recorder ─▶ live feed · PSI drift · audit log (SQLite / PostgreSQL)
```

- **Synthetic Finnish data** ([`generator/`](src/petosvahti/generator/)): seeded event simulation of customers with home cities, regular merchants, MobilePay/Siirto friends, monthly rent, trips abroad and Helsinki-time daily rhythms; format-valid FI IBANs on a synthetic bank code. Three injected fraud typologies: APP "safe account" scams, account takeover, card testing.
- **Features** ([`scoring/features.py`](src/petosvahti/scoring/features.py)): 12 per-customer signals — amount vs. the customer's own history, new payee / device / country, velocity, night-time, instant rail, and an APP-scam interaction term. Blocked payments never teach the profile, and new payees have a 24 h cooling-off.
- **Model** ([`scoring/model.py`](src/petosvahti/scoring/model.py)): unsupervised Isolation Forest; labels are used only to calibrate the score into a probability and pick thresholds. scikit-learn needs ~30 ms per single prediction, so [`scoring/forest.py`](src/petosvahti/scoring/forest.py) compiles the trees into flat arrays — identical scores, ~0.05–0.4 ms. An [autoencoder challenger](src/petosvahti/scoring/autoencoder.py) is scored in shadow on every decision and compared on the same replay; it lost, so it stays in shadow.
- **Decisions** ([`scoring/policy.py`](src/petosvahti/scoring/policy.py)): `review` ≥ 20, `block` > 85. The review band is the GDPR Art. 22 human-in-the-loop path, worked through the analyst review queue.
- **Operations**: decision [audit log](src/petosvahti/audit/) with append-only analyst reviews; API-key auth and rate limiting ([`api/security.py`](src/petosvahti/api/security.py)); feature-store [snapshots](src/petosvahti/scoring/snapshot.py) consistent with Kafka offsets; [PSI drift](src/petosvahti/scoring/drift.py) against the training window; Kafka end-to-end latency.

Design decisions and trade-offs (D1–D16): [`docs/03-architecture/architecture-overview.md`](docs/03-architecture/architecture-overview.md). Running it: [`docs/07-operations/runbook.md`](docs/07-operations/runbook.md).

## API

| Method & path | Purpose | Key required* |
|---|---|---|
| `POST /score` | Score one transaction → `risk_score`, `decision`, `reasons`, `features`, `challenger_risk`, `latency_ms` | ✔ (rate-limited) |
| `GET /health` | Liveness, model version, source, audit writer, snapshot state | |
| `GET /metrics` | Prometheus: decisions, latency quantiles, audit counters, drift PSI, Kafka end-to-end latency | |
| `GET /api/audit/decisions`, `/api/audit/decisions/{id}` | Persisted decisions with analyst reviews | ✔ |
| `POST /api/audit/decisions/{id}/review` | Record an analyst verdict (`fraud` / `legit`) | ✔ |
| `GET /api/review-queue` | `review` decisions awaiting an analyst | ✔ |
| `GET /api/drift` | PSI per feature and for the risk score | ✔ |
| `GET /api/stats`, `/api/events` · `GET /api/model` | Dashboard feeds · model info | ✔ · |
| `POST /api/simulator/inject`, `/api/simulator/control`, `GET /api/scenarios` | Demo controls (simulator mode) | ✔ |

\* Only when `PETOSVAHTI_API_KEYS` is set; send it as `X-API-Key`. Without keys the API is open — for local use only.

```bash
curl -X POST localhost:8000/score -H "Content-Type: application/json" -d '{
  "customer_id": "C00042", "amount_eur": 4800, "channel": "siirto",
  "payee_id": "FI2179900000000001", "payee_name": "Matti Virtanen", "device_id": "dev-0000000000"}'
```

Configuration is via `PETOSVAHTI_*` environment variables ([`config.py`](src/petosvahti/config.py), [`.env.example`](.env.example)): `SOURCE`, `AUDIT_URL`, `API_KEYS`, `RATE_LIMIT_PER_MINUTE`, `STATE_PATH`, `KAFKA_BOOTSTRAP`, `MODEL_PATH`, …

## Commands

| Command | What it does |
|---|---|
| `petosvahti demo [--quick] [--audit-url URL\|off]` | Train if needed, serve with the live simulator and a SQLite audit log, open the browser |
| `petosvahti train [--quick] [--report PATH]` | Simulate data, train champion + challenger, replay-evaluate, save `models/fraud_model.joblib` |
| `petosvahti serve [--source kafka] [--audit-url URL]` | Run the API + dashboard |
| `petosvahti produce --bootstrap HOST:PORT` | Stream synthetic transactions into Kafka |
| `make check` | ruff + mypy (strict) + pytest with an 80 % coverage gate — same as CI |
| `make report` | Retrain and regenerate the committed evaluation report |
| `python scripts/benchmark_kaggle.py` | Same algorithm on the Kaggle credit-card set (after `make data`) |
| `python scripts/eval_paysim.py archive.zip` | Full pipeline, untuned, on PaySim — the [independent check](docs/05-evaluation/independent-check-paysim.md) |

If the `petosvahti` script is not on your PATH, `python -m petosvahti …` works the same. For the PostgreSQL backend outside Docker: `pip install -e ".[postgres]"`.

## Tech stack

Python 3.12 · scikit-learn · NumPy · FastAPI · Apache Kafka (KRaft) · PostgreSQL / SQLite · Docker Compose · pytest · ruff · mypy (strict) · GitHub Actions

## Repository map

| Path | Contents |
|---|---|
| `src/petosvahti/generator/` | Synthetic Finnish transaction simulator |
| `src/petosvahti/scoring/` | Features, compiled forest, model, challenger, drift, snapshots, reasons, policy, scorer (framework-free core) |
| `src/petosvahti/training/` | Training + replay evaluation + report rendering |
| `src/petosvahti/audit/` | Decision audit log and analyst reviews |
| `src/petosvahti/api/` | FastAPI app, security, recorder, live feed/metrics, stream sources, dashboard |
| `src/petosvahti/streaming/` | Kafka producer/consumer adapter |
| `docs/01-governance/` | Business case, project charter, risk register |
| `docs/02-planning/` | Product backlog, ways of working, sprint reviews, final report |
| `docs/03-architecture/` | Architecture overview and decision log, generator assumptions |
| `docs/04-compliance/` | Finnish/EU regulatory context (PSD2/PSD3, IPR, AI Act, GDPR) |
| `docs/05-evaluation/` | Generated model evaluation reports (v1 baseline, v2 with challenger) |
| `docs/06-demo/` | Demo guide |
| `docs/07-operations/` | Runbook |
| `tests/` | 93 tests: generator, features, model parity, challenger, drift, snapshots, audit (SQLite + PostgreSQL in CI), auth, API, Kafka loop, CLI |

## Project status

| Sprint | Goal | Status |
|---|---|---|
| 0 | Governance, repo, environment | ✅ |
| 1 | Baseline model | ✅ Isolation Forest + compiled inference |
| 2 | Training pipeline + Finnish data generator | ✅ Replay evaluation, report, threshold tuning |
| 3 | FastAPI scoring service | ✅ `/score`, `/health`, `/metrics` |
| 4 | Kafka real-time streaming | ✅ Producer, consumer, decisions topic, Compose |
| 5 | Hardening, metrics dashboard, demo | ✅ Live dashboard, attack injection, demo guide |
| 6 | Production gaps (release 1.1.0) | ✅ Audit log + review queue, API auth, durable state, shadow challenger, drift monitoring |

Open items — demo video, a recorded clean-machine test, regulatory re-verification — are tracked in the [product backlog](docs/02-planning/product-backlog.md); the [final report](docs/02-planning/final-report.md) closes the project.

## License

MIT
