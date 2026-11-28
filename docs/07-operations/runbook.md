# Operations Runbook — Petosvahti

*Audience: whoever runs the service — locally, in Docker Compose, or on a shared host. Design reasons are in the [architecture overview](../03-architecture/architecture-overview.md) (decisions D11–D16).*

## 1. Configuration

All settings are `PETOSVAHTI_*` environment variables (or a `.env` file); [`.env.example`](../../.env.example) lists them.

| Variable | Default | Purpose |
|---|---|---|
| `SOURCE` | `simulator` | `simulator`, `kafka` or `none` (API calls only) |
| `MODEL_PATH` | `models/fraud_model.joblib` | Model artifact; trained on first start if missing and `AUTO_TRAIN` is true |
| `AUDIT_URL` | unset (off) | `sqlite:///data/audit.sqlite3` or `postgresql://user:pw@host:5432/db`. `petosvahti demo` defaults to the SQLite path |
| `API_KEYS` | empty (open) | Comma-separated keys; required as `X-API-Key` on data endpoints when set |
| `RATE_LIMIT_PER_MINUTE` | `0` (off) | `POST /score` requests per client (key identity, or IP when open) |
| `STATE_PATH` | unset (off) | Feature-store snapshot file (API-only and Kafka modes) |
| `STATE_CHECKPOINT_SECONDS` | `60` | Snapshot interval |
| `DRIFT_WINDOW` | `5000` | Live decisions compared with the training window |
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Kafka brokers (`localhost:29092` from the host with Compose) |

## 2. Starting

| Goal | Command |
|---|---|
| Local demo (simulator, SQLite audit log, browser) | `petosvahti demo` |
| API only, protected, persistent | `PETOSVAHTI_SOURCE=none PETOSVAHTI_API_KEYS=… PETOSVAHTI_AUDIT_URL=sqlite:///data/audit.sqlite3 PETOSVAHTI_STATE_PATH=state/profiles.json.gz petosvahti serve --host 0.0.0.0` |
| Full stack (Kafka, producer, API, PostgreSQL) | `docker compose up --build` |
| Full stack with auth | `PETOSVAHTI_API_KEYS=change-me docker compose up --build` |

The service logs `auth=OFF` and a warning when no API keys are set. Never expose an open instance beyond localhost.

## 3. Health and metrics

- `GET /health` (open): model version, source status, `auth_required`, audit writer counters, snapshot state. Use it as the liveness/readiness probe.
- `GET /metrics` (open, Prometheus text format):

| Metric | Watch for |
|---|---|
| `petosvahti_transactions_scored_total{decision}` | Sudden change in the block or review share |
| `petosvahti_scoring_latency_ms{quantile="0.99"}` | > 100 ms (budget for the ≤ 10 s instant-payment window) |
| `petosvahti_e2e_latency_ms{quantile="0.99"}` | Growing values = consumer lag (Kafka mode) |
| `petosvahti_audit_records_total{outcome="dropped"\|"failed"}` | Any increase = audit trail gap; check the database |
| `petosvahti_drift_psi{feature}` | > 0.10 investigate, > 0.25 consider retraining |

- `GET /api/drift` (key): PSI per feature and for the risk score, with a status (`stable`, `moderate`, `significant`, `insufficient_data` before 500 decisions).

## 4. Analyst review workflow

1. `GET /api/review-queue` lists `review` decisions nobody has ruled on (also the dashboard's *Analyst review queue* card).
2. `POST /api/audit/decisions/{transaction_id}/review` with `{"outcome": "fraud" | "legit", "note": "…"}`. The reviewer defaults to the caller's key identity; pass `"reviewer"` to name a person.
3. `GET /api/audit/decisions/{transaction_id}` returns every decision for the transaction with its reviews; `GET /api/audit/decisions?customer_id=…&decision=block` searches.

Reviews are append-only. To correct a verdict, add a new review; the latest one is the current view.

## 5. Audit database

Tables `decisions` (one row per scored attempt) and `reviews`, created automatically. Inspect the Compose database from the host:

```bash
psql -h localhost -p 55432 -U petosvahti petosvahti     # password: $POSTGRES_PASSWORD or petosvahti-local
SELECT decision, count(*) FROM decisions GROUP BY 1;
SELECT d.transaction_id, d.risk_score, r.outcome FROM decisions d JOIN reviews r USING (transaction_id);
```

Retention is not automated: delete old rows with a scheduled job according to the retention policy agreed with compliance. The Compose volume `audit-db` survives `docker compose down`; `down -v` deletes it.

## 6. Restarts and state

| Mode | On restart |
|---|---|
| Simulator | Rebuilds its synthetic world; `STATE_PATH` is ignored |
| API only (`none`) | Restores profiles from `STATE_PATH` (saved every interval and on clean shutdown) |
| Kafka | Restores profiles **and** offsets, resumes after the last processed message. Without a snapshot, or if stored offsets are beyond the log end (topic recreated), it replays the topic from the beginning |

A corrupt or incompatible snapshot (different feature schema after a code change) is logged and ignored: the service starts cold rather than failing. After retraining with new features, delete the snapshot.

## 7. Troubleshooting

| Symptom | Likely cause / fix |
|---|---|
| `401 Missing or invalid X-API-Key` | Send the header; in the dashboard use the *API key* link in the footer |
| `429 Rate limit exceeded` | Client exceeded `RATE_LIMIT_PER_MINUTE`; wait `Retry-After` seconds |
| `409 Audit log disabled` | Set `PETOSVAHTI_AUDIT_URL` |
| `PostgreSQL audit log needs psycopg` | `pip install -e ".[postgres]"` |
| Audit `failed` counter rising | Database down or full; scoring continues, decisions are lost from the audit trail until fixed (Kafka topic still has them) |
| Model error after pulling new code | Feature schema changed: delete `models/fraud_model.joblib` and the snapshot, retrain |
| Kafka status `Waiting for Kafka…` | Broker not reachable at `KAFKA_BOOTSTRAP`; the consumer retries every 5 s |
| Drift `significant` in the demo | Expected: the demo simulator injects ~3× the training fraud rate |
