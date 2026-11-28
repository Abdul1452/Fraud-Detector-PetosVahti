# Sprint 6 Review — Production gaps (release 1.1.0)

**Completed:** 28 Nov 2026 · **Goal:** Close the gaps the architecture overview listed as out of scope — persistent decision audit, access control, durable customer state, a challenger model and drift monitoring — without weakening latency or test quality.

## Outcome vs commitment

| Story | Pts | Status | Evidence |
|---|---|---|---|
| S4.3 / S8.1 Decisions persisted (PostgreSQL + SQLite) | 3 + 3 | ✅ | `src/petosvahti/audit/`; tests run against both backends in CI |
| S8.2 Analyst review queue and verdicts | 3 | ✅ | `/api/review-queue`, `POST /api/audit/decisions/{id}/review`, dashboard card |
| S8.3 API-key auth + rate limiting | 3 | ✅ | `api/security.py`; 401/429 tests |
| S8.4 Feature-store snapshots + Kafka offset checkpoints | 5 | ✅ | `scoring/snapshot.py`; restart and resume tests with a fake broker |
| S8.5 Autoencoder challenger in shadow | 5 | ✅ | Evaluation report v2; not promoted (PR-AUC 0.66 vs 0.94) |
| S8.6 PSI drift monitoring | 3 | ✅ | `/api/drift`, `petosvahti_drift_psi` |
| S5.3 End-to-end latency | 3 | ✅ | `produced-at-ms` header → `/health`, `/metrics` |
| S4.4 Coverage gate ≥ 80 % | 3 | ✅ | `--cov-fail-under=80`; 95 % |

**Velocity:** committed 31 → delivered 31.

## Demo

`petosvahti demo` now shows two new cards: the **analyst review queue** (confirm fraud / release) and **model health** (PSI). Every decision is in `data/audit.sqlite3`. `docker compose up --build` adds PostgreSQL as the audit store; `docker compose restart api` resumes from the snapshot instead of replaying the topic.

## Goal met?

Yes. Champion metrics are unchanged from v1 (PR-AUC 0.943, 95.2 % of fraud flagged, p99 0.78 ms), so none of the additions changed scoring behaviour. A latent bug was found and fixed on the way: a Kafka consumer retry after a broker error replayed the topic onto profiles that already contained it.

## Changes to plan

- The challenger lost clearly; the next challenger is supervised, trained on reviews from the audit log (icebox).
- S6.2 (stranger test), S7.1 (regulatory re-verification) and S7.2 (demo video) remain open — see the [backlog](../product-backlog.md).
- New risks R11 (audit drops) and R12 (drift) added to the [risk register](../../01-governance/risk-register.md) with their controls.
