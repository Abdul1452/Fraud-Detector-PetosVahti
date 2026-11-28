# Product Backlog — Petosvahti

*Source of truth for scope. The original 27 stories were created as GitHub issues by [`scripts/github_setup.sh`](../../scripts/github_setup.sh); this file records their final status with evidence, plus the Sprint 6 stories that closed the production gaps (release 1.1.0). Status: ✅ done · ◐ partly done · ⏭ replaced · ❌ not done.*

## Epics

| Epic | Theme |
|---|---|
| E1 | Foundation: governance, environment, CI |
| E2 | Baseline model and evaluation |
| E3 | Finnish synthetic data |
| E4 | Scoring service |
| E5 | Real-time streaming |
| E6 | Monitoring and usability |
| E7 | Compliance, demo, closure |
| E8 | Production gaps (Sprint 6) |

## Stories

| ID | Story | Pts | Status | Evidence |
|---|---|---|---|---|
| S1.1 | Governance doc set committed | 3 | ✅ | [`docs/01-governance/`](../01-governance/), this backlog |
| S1.2 | One-command dev environment | 2 | ✅ | `make setup` |
| S1.3 | CI runs lint + types + tests on every push | 2 | ✅ | [`.github/workflows/ci.yml`](../../.github/workflows/ci.yml) |
| S1.4 | Scripted Kaggle dataset download, git-ignored | 1 | ✅ | `scripts/download_dataset.py`, `.gitignore` |
| S2.1 | EDA notebook — dataset, imbalance, limits | 3 | ⏭ | Replaced by decision D1 (synthetic data): the Kaggle set cannot carry the behavioural features. Its imbalance and limits are covered by `scripts/benchmark_kaggle.py` and the evaluation report |
| S2.2 | Reproducible Isolation Forest training script | 3 | ✅ | `petosvahti train`; v1 and v2 reports give identical champion metrics from seed 2026 |
| S2.3 | Evaluation report with PR-AUC + threshold curve | 5 | ✅ | [`model-evaluation-v2.md`](../05-evaluation/model-evaluation-v2.md): PR-AUC 0.943 ≥ 0.70 |
| S2.4 | ADR-002 reviewed against results | 1 | ✅ | Decisions D2, D6, D7 in the [architecture overview](../03-architecture/architecture-overview.md) |
| S3.1 | Finnish transaction generator | 5 | ✅ | `src/petosvahti/generator/` |
| S3.2 | Labelled fraud pattern injection | 5 | ✅ | APP scam, account takeover, card testing; configurable rate |
| S3.3 | Feature mapping generator → model space | 5 | ✅ | `scoring/features.py`, `tests/test_features.py` |
| S3.4 | Generator assumptions cite Nordic statistics | 2 | ◐ | [Generator assumptions](../03-architecture/generator-assumptions.md): market structure sourced; numeric parameters are hand-set, not fitted to Bank of Finland statistics, and the page says so |
| S4.1 | POST /score endpoint < 100 ms p99 | 5 | ✅ | p99 ≈ 0.8 ms in-process, ≈ 9 ms over HTTP |
| S4.2 | Dockerised service via compose | 2 | ✅ | `docker compose up --build`; CI builds and smoke-tests the image |
| S4.3 | Decisions persisted to PostgreSQL | 3 | ✅ | `src/petosvahti/audit/`; PostgreSQL in Compose and CI, SQLite locally (Sprint 6) |
| S4.4 | Coverage ≥ 80 % incl. API contract tests | 3 | ✅ | `--cov-fail-under=80` gate; ~95 % (Sprint 6) |
| S4.5 | ADR-001 reality check + architecture update | 1 | ✅ | Architecture overview v2 |
| SPIKE | Kafka KRaft single-broker de-risk | 2 | ✅ | Compose Kafka service; risk R2 closed |
| S5.1 | Producer streams generator output to Kafka | 3 | ✅ | `petosvahti produce` (topic is `petosvahti.transactions`, not `transactions.raw`) |
| S5.2 | Scoring consumer sustains ≥ 50 tx/s | 5 | ✅ | ≈ 1 900 tx/s in-process scoring; consumer loop has no per-message I/O besides Kafka |
| S5.3 | End-to-end latency measured | 3 | ✅ | `produced-at-ms` header → `e2e_latency_ms` in `/health`, `petosvahti_e2e_latency_ms` in `/metrics` (Sprint 6) |
| S5.4 | Full stack one-command startup | 3 | ✅ | Kafka + producer + API + PostgreSQL via `docker compose up --build` (Sprint 6 added the DB) |
| S6.1 | Minimal monitoring dashboard | 3 | ✅ | Live dashboard; drift (PSI) card and review queue added in Sprint 6 |
| S6.2 | README quickstart verified on clean machine | 2 | ◐ | CI installs from scratch on every push and the Docker job smoke-tests the image; a human stranger test (< 15 min) has not been recorded |
| S7.1 | Compliance notes refreshed (as-of dates) | 2 | ◐ | Design consequences updated for 1.1.0; regulatory facts are still as verified in July 2026 (risk R7 open) |
| S7.2 | Demo video recorded and linked | 2 | ❌ | Not recorded. The [demo guide](../06-demo/demo-guide.md) is the script for it |
| S7.3 | Final report + whole-project retrospective | 3 | ✅ | [Final report](final-report.md) |

### Sprint 6 — production gaps (release 1.1.0)

| ID | Story | Pts | Status | Evidence |
|---|---|---|---|---|
| S8.1 | As a compliance officer, every decision is persisted with model version, reasons, features and latency, so a supervisor can audit it | 3 | ✅ | Audit log (S4.3), `GET /api/audit/decisions` |
| S8.2 | As a fraud analyst, I work a queue of `review` decisions and record a verdict that never overwrites the model's decision | 3 | ✅ | `/api/review-queue`, `POST …/review`, dashboard card |
| S8.3 | As an operator, the API refuses unauthenticated access to transaction data and rate-limits scoring | 3 | ✅ | `X-API-Key`, 401/429 tests |
| S8.4 | As an operator, a restart does not wipe customer profiles or replay the whole Kafka topic | 5 | ✅ | Snapshots + offset checkpoints; resume and recreated-topic tests |
| S8.5 | As a data scientist, a challenger model is scored in shadow and compared on the same replay | 5 | ✅ | Autoencoder challenger; report section; stays in shadow (PR-AUC 0.66 vs 0.94) |
| S8.6 | As an operator, I see when live traffic drifts from the training data | 3 | ✅ | PSI per feature + risk score at `/api/drift` and in `/metrics` |

**Velocity (story points delivered):** S0 8 · S1–S5 per sprint records · S6 22 (S8.1–S8.6) + 9 carried (S4.3, S4.4, S5.3).

## Icebox (not planned)

- Supervised challenger trained on analyst-confirmed reviews from the audit log.
- Automated retraining triggered by drift; model registry and champion/challenger promotion workflow.
- Keyed external state store (Redis / Kafka Streams) instead of in-process profiles + snapshots.
- OAuth2 / mTLS and per-role authorisation (analyst vs. operator).
- Calibrating generator parameters to Bank of Finland payment statistics (completes S3.4).
