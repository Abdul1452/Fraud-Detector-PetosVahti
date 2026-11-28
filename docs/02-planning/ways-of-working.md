# Ways of Working — Petosvahti

*How the project is run. Citations `[Rn]` resolve in [`docs/references.md`](../references.md).*

## Cadence

Two-week sprints in the Scrum shape [R23]: planning (commit to stories from the [backlog](product-backlog.md)), daily notes, review and retrospective at the end, recorded with the [templates](../templates/) in [`reviews/`](reviews/). As a solo project, roles are separated in time: plan at the start of a session, review a change cold the next day.

## Definition of Done

A story is done when all of these hold — the same checklist as the [pull-request template](../../.github/PULL_REQUEST_TEMPLATE.md):

1. Acceptance criteria met, with evidence (test output, numbers, screenshot).
2. Tests added or updated; total coverage stays ≥ 80 % (CI gate).
3. `ruff` and strict `mypy` clean; CI green, including the Docker build and smoke test.
4. Docs updated: README, architecture decision log, runbook or report as relevant.
5. No data files, secrets, model artifacts or runtime state committed (risk R6).

## Branching and commits

- `main` is always releasable; work happens on short-lived branches merged through a pull request after CI passes.
- Conventional Commits [R25]: `feat:`, `fix:`, `docs:`, `build:`, `test:`, `refactor:`.
- Issues use the templates in [`.github/ISSUE_TEMPLATE/`](../../.github/ISSUE_TEMPLATE/) (user story, bug, spike).

## Decisions

Architecture decisions are logged in the [architecture overview](../03-architecture/architecture-overview.md) §3 in ADR style [R24]: decision, alternative, reason, cost. A decision is superseded, not edited, when evidence changes it (e.g. D9 → D13).

## Quality gates

| Gate | Where |
|---|---|
| Lint + format | `ruff check`, `ruff format --check` (pre-commit and CI) |
| Types | `mypy --strict` (CI) |
| Tests + coverage ≥ 80 % | `pytest` (CI, with PostgreSQL service) |
| Image builds and serves | CI `docker` job |
| Large files / private keys | pre-commit hooks |
