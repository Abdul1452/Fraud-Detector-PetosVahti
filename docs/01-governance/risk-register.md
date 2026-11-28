# Risk Register — Petosvahti

*Probability (P) and impact (I) on a 1–5 scale; score = P × I. Reviewed at every sprint boundary. Risk IDs are referenced from other documents (e.g. `.gitignore` → R6, the Kafka spike → R2, `references.md` → R7, the retrospective template → R10). Citations `[Rn]` in other documents are **references**, not risks — see [`docs/references.md`](../references.md).*

*Version 2.0 (Nov 2026, release 1.1.0): reconstructed from the risk IDs used across the repository and brought up to date with the delivered system. Where an earlier register exists outside the repository, it takes precedence for history; this version is authoritative for current status.*

## Register

| ID | Risk | P | I | Score | Owner | Mitigation | Status |
|---|---|---|---|---|---|---|---|
| R1 | Scope exceeds the ~100 h budget | 3 | 4 | 12 | PM | Descope from the end (stretch → streaming), never thin quality everywhere (business case §6); kill criterion: two sprints < 50 % delivered | **Closed** — all committed sprints delivered; stretch goals completed in release 1.1.0 |
| R2 | Kafka (KRaft) setup and debugging consume a sprint | 3 | 3 | 9 | Dev | Time-boxed 3 h spike before Sprint 4; single-broker Compose; the service runs without Kafka (simulator source) | **Closed** — stack starts with one command; consumer loop tested against a fake broker in CI |
| R3 | Synthetic data is circular: the same author writes fraud and detector | 5 | 3 | 15 | Dev | Realistic legitimate look-alikes; Kaggle sanity benchmark; limitations stated in every evaluation report and the README | **Accepted** — inherent to a project without bank data; disclosed, not solved |
| R4 | Model misses the PR-AUC ≥ 0.70 objective | 2 | 4 | 8 | Dev | Replay evaluation harness, error analysis, threshold tuning on a separate calibration window | **Closed** — PR-AUC 0.94 on synthetic test data (see evaluation reports) |
| R5 | Latency budget (p99 < 100 ms) missed | 2 | 4 | 8 | Dev | Compiled Isolation Forest (D5); latency measured on every replay and live in `/metrics` | **Closed** — p99 ≈ 1 ms in-process |
| R6 | Real or large data files committed (GDPR, repo hygiene) | 2 | 5 | 10 | Dev | Synthetic data only; `data/`, models, runtime state and audit DBs git-ignored and docker-ignored; pre-commit `check-added-large-files` | **Open (controlled)** — standing control, re-checked each release |
| R7 | Regulatory facts go stale (PSD3/PSR, IPR, AI Act timelines move) | 4 | 2 | 8 | PM | "As of" dates on every regulatory claim; re-verify references before each release | **Open** — facts verified July 2026; re-verification before the next external presentation is an outstanding action |
| R8 | Tooling/environment friction (venvs, Windows paths, tokens) | 3 | 2 | 6 | Dev | One venv, `make setup`, Docker as the reproducible fallback, CI as the reference environment | **Closed** — CI green on Linux; local Windows development works |
| R9 | Service exposed without access control or with secrets in the repo | 2 | 4 | 8 | Dev | API-key auth + rate limiting (release 1.1.0); keys and DB passwords only via environment; `.env` git-ignored; `detect-private-key` hook | **Open (controlled)** — demo defaults are open on localhost by design; production would add a gateway/mTLS |
| R10 | Motivation/energy drop in a solo project | 3 | 4 | 12 | PM | Retrospective energy score each sprint; visible demo milestones; descoping per R1 | **Closed** — project completed |
| R11 | Audit trail loses decisions under load or DB outage | 2 | 3 | 6 | Dev | Bounded async writer; drops and failures counted in `/health` and `/metrics`; Kafka decisions topic as second durable copy in streaming mode | **Open (controlled)** — new in 1.1.0 |
| R12 | Concept drift silently degrades the model | 3 | 3 | 9 | Dev | PSI drift monitoring against the training window (`/api/drift`, `petosvahti_drift_psi`); analyst reviews collected as labels for retraining | **Open (controlled)** — monitoring in place, retraining loop is manual |

## Change log

| Date | Change |
|---|---|
| Jul 2026 | R2 mitigated by the Kafka spike; R6 control (pre-commit hook) in place |
| Oct 2026 | R4, R5 closed by the Sprint 2 evaluation and compiled forest |
| Nov 2026 | Release 1.1.0: R9 control added (auth, rate limiting); new R11, R12 with their controls; R1, R2, R8, R10 closed; register reconstructed in the repository |
