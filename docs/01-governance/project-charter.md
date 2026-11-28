# Project Charter — Petosvahti

*Version 2.0 (Nov 2026). Reconstructed in the repository from the business case, the backlog (`scripts/github_setup.sh`) and the sprint records; objectives O1–O5 are the ones the evaluation reports and backlog acceptance criteria refer to. Citations `[Rn]` resolve in [`docs/references.md`](../references.md).*

## 1. Purpose

Build a real-time transaction fraud-scoring service for the Finnish payments market — card, online bank transfer, SEPA Instant, Siirto and MobilePay — and run the build with the governance discipline of a Finnish enterprise project. The product rationale is in the [business case](business-case.md): instant payments [R1] and PSD3/PSR liability for APP fraud [R5][R6] make sub-second, explainable fraud scoring a regulatory necessity.

The actual project goal is learning and a portfolio: end-to-end ML engineering plus project-management practice, evidenced in a public repository.

## 2. Objectives and success criteria

| ID | Objective | Measure | Result (release 1.1.0) |
|---|---|---|---|
| O1 | Detect fraud usefully | PR-AUC ≥ 0.70 on a held-out, time-ordered test window | ✅ 0.943 (synthetic data — see limitations) |
| O2 | Score inside the instant-payment window | p99 scoring latency < 100 ms | ✅ ≈ 0.8 ms in-process, ≈ 9 ms over HTTP |
| O3 | Real-time streaming | Kafka consumer sustains ≥ 50 tx/s; end-to-end latency reported | ✅ ≈ 1 900 tx/s in-process; produce → decision latency in `/health` and `/metrics` |
| O4 | Explainable, auditable decisions | Reason codes on every decision; decisions persisted with model version | ✅ Reason codes; PostgreSQL/SQLite audit log with analyst reviews |
| O5 | Enterprise-grade delivery | CI (lint, strict types, tests ≥ 80 % coverage), documented decisions, sprint records | ✅ CI green, ~95 % coverage, decision log D1–D16 |

## 3. Scope

**In scope:** synthetic Finnish transaction generator; per-customer feature engineering; unsupervised anomaly model with calibration and thresholds; FastAPI scoring service; Kafka streaming; live dashboard; Docker Compose; governance and compliance documentation.

**Stretch (delivered in 1.1.0):** decision audit log (PostgreSQL), API authentication, persistent feature store, autoencoder challenger, drift monitoring.

**Out of scope:** real customer data of any kind; production deployment; AML transaction monitoring (adjacent, different purpose — see the regulatory context); a supervised model trained on real labels.

## 4. Constraints and assumptions

- ~100 hours over 10 weeks (Jul–Oct 2026), one person; €0 cash budget (local Docker, free tiers, public data [R17]).
- Synthetic data only (GDPR [R9]); no data or model files in git (risk R6).
- Python 3.12, open-source stack; must run on a laptop.

## 5. Organisation

| Role | Who | Responsibility |
|---|---|---|
| Sponsor / Product owner | Abdullahi Olamilekan Abdulwasiu | Priorities, acceptance |
| Scrum master / PM | same | Cadence, risk register, sprint records |
| Developer | same | Build, test, document |
| Reviewers | Course lecturer, peers | Sprint review feedback |

Solo-project caveat: roles are separated by *time* (plan on Monday, review cold the next day) rather than by people. See [ways of working](../02-planning/ways-of-working.md).

## 6. Milestones

| Sprint | Goal | Status |
|---|---|---|
| 0 | Governance, repo, environment, CI | ✅ |
| 1 | Baseline model + evaluation | ✅ |
| 2 | Training pipeline + Finnish generator | ✅ |
| 3 | FastAPI scoring service | ✅ |
| 4 | Kafka real-time streaming | ✅ |
| 5 | Hardening, dashboard, demo | ✅ |
| 6 | Production gaps: audit log, auth, state, challenger, drift (release 1.1.0) | ✅ |

## 7. Risks

Tracked in the [risk register](risk-register.md). Top risks at charter time: scope vs. budget (R1), Kafka complexity (R2), circular synthetic data (R3), stale regulatory facts (R7).

## 8. Governance

Two-week sprints [R23] with review and retrospective records in `docs/02-planning/reviews/`; architecture decisions logged in the architecture overview in ADR style [R24]; Conventional Commits [R25]; every change through CI. Kill criterion (business case §7): two consecutive sprints below 50 % of committed points forces a scope reset.
