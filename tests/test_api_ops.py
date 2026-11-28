"""API: authentication, rate limiting, audit/review endpoints, drift, snapshots."""

from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from conftest import make_tx
from petosvahti.api import create_app
from petosvahti.api.app import AppContext
from petosvahti.api.security import ApiKeyAuth, RateLimiter
from petosvahti.config import Settings
from petosvahti.scoring.model import FraudModel

KEY = "test-key-123"


def _payload(**overrides: Any) -> dict[str, Any]:
    return make_tx(**overrides).model_dump(mode="json", exclude={"transaction_id"})


def _settings(**overrides: Any) -> Settings:
    return Settings(source="none", auto_train=False, **overrides)


# -- unit ------------------------------------------------------------------------


def test_api_key_auth() -> None:
    assert ApiKeyAuth([]).identify(None) == "anonymous"
    auth = ApiKeyAuth(["a-key", "b-key"])
    assert auth.enabled
    assert auth.identify(None) is None and auth.identify("wrong") is None
    ident = auth.identify("b-key")
    assert ident is not None and ident.startswith("key-") and "b-key" not in ident


def test_settings_parse_comma_separated_keys() -> None:
    s = _settings(api_keys=SecretStr(" k3y-alpha, k3y-beta ,,"))
    assert s.api_key_set() == frozenset({"k3y-alpha", "k3y-beta"})
    assert "k3y-alpha" not in repr(s)


def test_rate_limiter_token_bucket(monkeypatch: pytest.MonkeyPatch) -> None:
    now = [1000.0]
    monkeypatch.setattr("petosvahti.api.security.time.monotonic", lambda: now[0])
    rl = RateLimiter(per_minute=3, max_clients=2)
    assert [rl.acquire("a") for _ in range(3)] == [0.0, 0.0, 0.0]
    assert rl.acquire("a") == pytest.approx(20.0)  # one token per 20 s
    now[0] += 20.0
    assert rl.acquire("a") == 0.0
    assert rl.acquire("b") == 0.0
    assert rl.acquire("c") == 0.0  # evicts the stalest client; memory stays bounded
    assert len(rl._buckets) == 2
    assert RateLimiter(0).acquire("anyone") == 0.0


# -- auth over HTTP ----------------------------------------------------------------


def test_protected_endpoints_need_a_key(quick_model: FraudModel) -> None:
    app = create_app(_settings(api_keys=SecretStr(KEY)), model=quick_model)
    with TestClient(app) as c:
        for path in ("/api/events", "/api/stats", "/api/drift"):
            assert c.get(path).status_code == 401
        assert c.post("/score", json=_payload()).status_code == 401
        assert c.post("/score", json=_payload(), headers={"X-API-Key": "nope"}).status_code == 401
        ok = c.post("/score", json=_payload(), headers={"X-API-Key": KEY})
        assert ok.status_code == 200
        # Probes, scrapers, docs and the dashboard shell stay open.
        for path in ("/health", "/metrics", "/api/model", "/", "/openapi.json"):
            assert c.get(path).status_code == 200, path
        assert c.get("/health").json()["auth_required"] is True
        assert c.get("/api/model").json()["auth_required"] is True
        schemes = c.get("/openapi.json").json()["components"]["securitySchemes"]
        assert schemes["APIKeyHeader"]["name"] == "X-API-Key"


def test_rate_limit_returns_429(quick_model: FraudModel) -> None:
    app = create_app(_settings(rate_limit_per_minute=2), model=quick_model)
    with TestClient(app) as c:
        codes = [c.post("/score", json=_payload()).status_code for _ in range(3)]
        assert codes == [200, 200, 429]
        r = c.post("/score", json=_payload())
        assert r.status_code == 429 and int(r.headers["Retry-After"]) >= 1


# -- audit + review over HTTP --------------------------------------------------------


def test_audit_and_review_flow(quick_model: FraudModel, tmp_path: Path) -> None:
    app = create_app(
        _settings(audit_url=f"sqlite:///{tmp_path / 'audit.sqlite3'}"), model=quick_model
    )
    with TestClient(app) as c:
        ctx: AppContext = app.state.ctx
        now = make_tx().timestamp
        for i in range(30):
            ctx.scorer.observe(make_tx(timestamp=now - timedelta(days=30 - i), amount_eur=20.0 + i))
        scam = _payload(
            amount_eur=1500.0,
            channel="sepa_instant",
            payee_id="FI2179900000000001",
            timestamp=(now + timedelta(hours=3)).isoformat(),
        )
        scored = c.post("/score", json=scam).json()
        tid = scored["transaction_id"]

        review = c.post(f"/api/audit/decisions/{tid}/review", json={"outcome": "fraud"})
        assert review.status_code == 201
        assert review.json()["reviewer"] == "anonymous"  # defaults to the caller identity

        rows = c.get(f"/api/audit/decisions/{tid}").json()
        assert rows[0]["decision"] == scored["decision"]
        assert rows[0]["reviews"][0]["outcome"] == "fraud"
        assert rows[0]["challenger_risk"] == scored["challenger_risk"]

        listed = c.get("/api/audit/decisions", params={"customer_id": "C1"}).json()
        assert [r["transaction_id"] for r in listed] == [tid]
        queue = c.get("/api/review-queue").json()
        assert tid not in {r["transaction_id"] for r in queue["items"]}
        assert queue["stats"]["reviews"]["fraud"] == 1

        assert c.get("/api/audit/decisions/unknown").status_code == 404
        bad = c.post("/api/audit/decisions/unknown/review", json={"outcome": "legit"})
        assert bad.status_code == 404
        invalid = c.post(f"/api/audit/decisions/{tid}/review", json={"outcome": "maybe"})
        assert invalid.status_code == 422

        health = c.get("/health").json()
        assert health["audit"]["backend"] == "sqlite" and health["audit"]["written"] == 1
        assert 'petosvahti_audit_records_total{outcome="written"} 1' in c.get("/metrics").text
        assert c.get("/api/model").json()["audit_enabled"] is True


def test_audit_endpoints_report_when_disabled(quick_model: FraudModel) -> None:
    with TestClient(create_app(_settings(), model=quick_model)) as c:
        assert c.get("/api/review-queue").status_code == 409
        assert c.get("/api/audit/decisions").status_code == 409
        assert c.get("/health").json()["audit"] == {"enabled": False}


# -- drift + snapshots ------------------------------------------------------------------


def test_drift_endpoint_and_metrics(quick_model: FraudModel) -> None:
    app = create_app(_settings(drift_window=100), model=quick_model)
    with TestClient(app) as c:
        ctx: AppContext = app.state.ctx
        ctx.drift.min_samples = 20
        assert c.get("/api/drift").json()["status"] == "insufficient_data"
        start = make_tx().timestamp
        for i in range(25):
            c.post("/score", json=_payload(timestamp=(start + timedelta(minutes=i)).isoformat()))
        report = c.get("/api/drift").json()
        assert report["status"] in {"stable", "moderate", "significant"}
        assert "amount_z" in report["features"]
        assert 'petosvahti_drift_psi{feature="risk_score"}' in c.get("/metrics").text


def test_feature_store_survives_restart(quick_model: FraudModel, tmp_path: Path) -> None:
    state = tmp_path / "state.json.gz"
    settings = _settings(state_path=state, state_checkpoint_seconds=3600)
    start = make_tx().timestamp
    with TestClient(create_app(settings, model=quick_model)) as c:
        for i in range(10):
            ts = (start + timedelta(days=i)).isoformat()
            c.post("/score", json=_payload(timestamp=ts, payee_id="landlord"))
        assert c.get("/health").json()["state"]["restored_profiles"] == 0
    assert state.exists()  # saved on shutdown

    app = create_app(settings, model=quick_model)
    with TestClient(app) as c:
        health = c.get("/health").json()
        assert health["state"]["restored_profiles"] == 1
        ctx: AppContext = app.state.ctx
        features = ctx.scorer.store.extract(
            make_tx(timestamp=start + timedelta(days=20), payee_id="landlord")
        )
        assert features[2] == 0.0  # new_payee: the restored profile knows the landlord


def test_simulator_ignores_state_path(quick_model: FraudModel, tmp_path: Path) -> None:
    settings = Settings(
        source="simulator",
        sim_customers=5,
        sim_history_days=0,
        auto_train=False,
        state_path=tmp_path / "s.json.gz",
    )
    with TestClient(create_app(settings, model=quick_model)) as c:
        assert c.get("/health").json()["state"]["snapshots_saved"] is None
