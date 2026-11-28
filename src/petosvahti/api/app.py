"""FastAPI service: scoring endpoint, health, Prometheus metrics and live dashboard.

A thin adapter: all decisions are made by `petosvahti.scoring.Scorer`; this
module only translates HTTP to and from it, and wires the operational pieces
around it — API-key auth and rate limiting (`security.py`), the decision audit
log (`petosvahti.audit`), drift monitoring and feature-store snapshots.
"""

import logging
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Annotated, Any

from fastapi import Depends, FastAPI, HTTPException, Query, Request, Security
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import FileResponse, PlainTextResponse
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from petosvahti import __version__
from petosvahti.api.feed import Feed, FeedEvent
from petosvahti.api.recorder import Recorder
from petosvahti.api.security import API_KEY_HEADER, ApiKeyAuth, RateLimiter
from petosvahti.api.sources import KafkaSource, SimulatorSource, StreamSource
from petosvahti.audit import AuditLog, AuditRecord, Outcome, Review
from petosvahti.config import Settings
from petosvahti.domain import HELSINKI, HOME_COUNTRY, Channel, FraudPattern, Transaction
from petosvahti.scoring.drift import DriftMonitor
from petosvahti.scoring.features import FEATURE_NAMES
from petosvahti.scoring.model import FraudModel
from petosvahti.scoring.policy import APPROVE_BELOW, BLOCK_ABOVE, Decision
from petosvahti.scoring.reasons import REASON_RULES
from petosvahti.scoring.scorer import Scorer, ScoreResult
from petosvahti.scoring.snapshot import Snapshot, load_snapshot, save_snapshot

log = logging.getLogger("petosvahti")

STATIC_DIR = Path(__file__).parent / "static"


class ScoreRequest(BaseModel):
    """A transaction to score. `transaction_id` and `timestamp` are filled in if omitted."""

    model_config = ConfigDict(extra="forbid")

    transaction_id: str | None = Field(default=None, min_length=1, max_length=64)
    customer_id: str = Field(min_length=1, max_length=64, examples=["C00042"])
    timestamp: AwareDatetime | None = None
    amount_eur: float = Field(gt=0, le=1_000_000, examples=[4800.0])
    channel: Channel = Field(examples=[Channel.SIIRTO])
    payee_id: str = Field(min_length=1, max_length=64, examples=["FI4979900000012345"])
    payee_name: str = Field(min_length=1, max_length=120, examples=["Matti Virtanen"])
    country: str = Field(default=HOME_COUNTRY, pattern=r"^[A-Z]{2}$")
    device_id: str = Field(min_length=1, max_length=64, examples=["dev-0123456789"])


class InjectRequest(BaseModel):
    pattern: FraudPattern
    customer_id: str | None = None


class ControlRequest(BaseModel):
    paused: bool | None = None
    rate: float | None = Field(default=None, gt=0, le=200)


class ReviewRequest(BaseModel):
    """An analyst's verdict on a scored transaction (normally one sent to `review`)."""

    model_config = ConfigDict(extra="forbid")

    outcome: Outcome
    reviewer: str | None = Field(
        default=None, min_length=1, max_length=64, description="defaults to the API-key identity"
    )
    note: str | None = Field(default=None, max_length=500)


class _PeriodicSnapshot:
    """API-only mode: save the feature store every N seconds and on shutdown."""

    def __init__(self, scorer: Scorer, path: Path, every: float) -> None:
        self._scorer = scorer
        self._path = path
        self._every = every
        self._stop = threading.Event()
        self.saved = 0
        self._thread = threading.Thread(target=self._run, name="petosvahti-state", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def save(self) -> None:
        try:
            save_snapshot(self._path, self._scorer.export_state())
            self.saved += 1
        except OSError as exc:
            log.warning("feature-store snapshot to %s failed: %s", self._path, exc)

    def _run(self) -> None:
        while not self._stop.wait(self._every):
            self.save()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=5)
        self.save()


@dataclass
class AppContext:
    settings: Settings
    model: FraudModel
    scorer: Scorer
    feed: Feed
    source: StreamSource | None
    recorder: Recorder
    drift: DriftMonitor
    audit: AuditLog | None
    snapshots: _PeriodicSnapshot | None = None
    restored: Snapshot | None = None


def load_or_train(settings: Settings) -> FraudModel:
    if settings.model_path.exists():
        return FraudModel.load(settings.model_path)
    if not settings.auto_train:
        raise FileNotFoundError(f"No model at {settings.model_path}. Run `petosvahti train` first.")
    from petosvahti.training import QUICK_CONFIG, train

    log.warning(
        "No model at %s: training the quick demo model now (~15 s). "
        "Run `petosvahti train` for the full model.",
        settings.model_path,
    )
    model = train(QUICK_CONFIG, log=log.info).model
    model.save(settings.model_path)
    return model


def get_ctx(request: Request) -> AppContext:
    ctx: AppContext = request.app.state.ctx
    return ctx


Ctx = Annotated[AppContext, Depends(get_ctx)]


def _restore(settings: Settings) -> Snapshot | None:
    """Snapshot to start from, if one applies to this source."""
    if settings.state_path is None:
        return None
    if settings.source == "simulator":
        log.info("PETOSVAHTI_STATE_PATH is ignored with the simulator (it rebuilds its world)")
        return None
    snapshot = load_snapshot(settings.state_path)
    if snapshot is None:
        return None
    if settings.source == "kafka" and not snapshot.offsets:
        # Profiles without offsets would be double-counted by the replay: start cold.
        log.warning("snapshot %s has no Kafka offsets; replaying the topic", settings.state_path)
        return None
    log.info(
        "restored %d customer profiles from %s (saved %s)",
        len(snapshot.store),
        settings.state_path,
        snapshot.saved_at,
    )
    return snapshot


def _make_source(
    settings: Settings, scorer: Scorer, recorder: Recorder, snapshot: Snapshot | None
) -> StreamSource | None:
    if settings.source == "simulator":
        return SimulatorSource(scorer, recorder, settings)
    if settings.source == "kafka":
        return KafkaSource(scorer, recorder, settings, snapshot)
    return None


def create_app(settings: Settings | None = None, model: FraudModel | None = None) -> FastAPI:
    settings = settings or Settings()
    auth = ApiKeyAuth(settings.api_key_set())
    limiter = RateLimiter(settings.rate_limit_per_minute)
    if not auth.enabled:
        log.warning("PETOSVAHTI_API_KEYS is empty: the API is open. Do not expose it.")

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        loaded = model if model is not None else await run_in_threadpool(load_or_train, settings)
        loaded.risk_one(tuple(0.0 for _ in FEATURE_NAMES))  # warm numpy paths before traffic
        snapshot = await run_in_threadpool(_restore, settings)
        scorer = Scorer(loaded, snapshot.store if snapshot else None)
        feed = Feed()
        drift = DriftMonitor(loaded.drift_reference, FEATURE_NAMES, window=settings.drift_window)
        audit = AuditLog(settings.audit_url) if settings.audit_url else None
        recorder = Recorder(feed, drift, audit)
        source = _make_source(settings, scorer, recorder, snapshot)
        snapshots = None
        if settings.state_path is not None and settings.source == "none":
            snapshots = _PeriodicSnapshot(
                scorer, settings.state_path, settings.state_checkpoint_seconds
            )
        ctx = AppContext(
            settings, loaded, scorer, feed, source, recorder, drift, audit, snapshots, snapshot
        )
        app.state.ctx = ctx
        log.info(
            "serving model %s, source=%s, audit=%s, auth=%s",
            loaded.version,
            settings.source,
            audit.backend if audit else "off",
            "on" if auth.enabled else "OFF",
        )
        if source:
            source.start()
        if snapshots:
            snapshots.start()
        try:
            yield
        finally:
            if source:
                source.stop()
            if snapshots:
                snapshots.stop()
            if audit:
                audit.close()

    app = FastAPI(
        title="Petosvahti",
        version=__version__,
        summary="Real-time transaction fraud scoring for the Finnish payments market",
        lifespan=lifespan,
    )

    def require_key(key: Annotated[str | None, Security(API_KEY_HEADER)]) -> str:
        identity = auth.identify(key)
        if identity is None:
            raise HTTPException(
                401, "Missing or invalid X-API-Key", headers={"WWW-Authenticate": "APIKey"}
            )
        return identity

    Caller = Annotated[str, Depends(require_key)]  # noqa: N806 - a type alias, not a variable
    protected = [Depends(require_key)]

    def simulator(ctx: AppContext) -> SimulatorSource:
        if not isinstance(ctx.source, SimulatorSource):
            raise HTTPException(409, "Only available when PETOSVAHTI_SOURCE=simulator")
        return ctx.source

    def audit_log(ctx: AppContext) -> AuditLog:
        if ctx.audit is None:
            raise HTTPException(409, "Audit log disabled: set PETOSVAHTI_AUDIT_URL")
        return ctx.audit

    @app.get("/", include_in_schema=False)
    def dashboard() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    @app.get("/health", tags=["ops"])
    def health(ctx: Ctx) -> dict[str, Any]:
        return {
            "status": "ok",
            "version": __version__,
            "model_version": ctx.model.version,
            "source": ctx.source.status() if ctx.source else {"kind": "none"},
            "auth_required": auth.enabled,
            "audit": ctx.audit.counters() if ctx.audit else {"enabled": False},
            "state": {
                "path": str(ctx.settings.state_path) if ctx.settings.state_path else None,
                "restored_profiles": len(ctx.restored.store) if ctx.restored else 0,
                "snapshots_saved": ctx.snapshots.saved if ctx.snapshots else None,
            },
        }

    @app.post("/score", response_model=ScoreResult, tags=["scoring"])
    def score(req: ScoreRequest, ctx: Ctx, caller: Caller, request: Request) -> ScoreResult:
        """Score one transaction: risk 0-100, decision, and reason codes."""
        client = caller
        if caller == "anonymous" and request.client is not None:
            client = request.client.host
        wait = limiter.acquire(client)
        if wait > 0:
            raise HTTPException(
                429, "Rate limit exceeded", headers={"Retry-After": str(max(1, round(wait)))}
            )
        clock: datetime = ctx.source.clock() if ctx.source else datetime.now(HELSINKI)
        fields = req.model_dump(exclude={"transaction_id", "timestamp"})
        if req.transaction_id:
            fields["transaction_id"] = req.transaction_id
        tx = Transaction(timestamp=req.timestamp or clock, **fields)
        result = ctx.scorer.score(tx)
        ctx.recorder.add(tx, result, "api", None)
        return result

    @app.get("/metrics", response_class=PlainTextResponse, tags=["ops"])
    def metrics(ctx: Ctx) -> PlainTextResponse:
        lines = [ctx.feed.prometheus(ctx.model.version).rstrip("\n")]
        lines += ctx.drift.prometheus_lines()
        if ctx.audit:
            a = ctx.audit.counters()
            lines += [
                "# HELP petosvahti_audit_records_total Decisions handled by the audit writer.",
                "# TYPE petosvahti_audit_records_total counter",
                *(
                    f'petosvahti_audit_records_total{{outcome="{k}"}} {a[k]}'
                    for k in ("written", "dropped", "failed")
                ),
            ]
        status = ctx.source.status() if ctx.source else {}
        e2e = status.get("e2e_latency_ms")
        if e2e:
            lines += [
                "# HELP petosvahti_e2e_latency_ms Kafka produce to decision published.",
                "# TYPE petosvahti_e2e_latency_ms summary",
                *(
                    f'petosvahti_e2e_latency_ms{{quantile="{q}"}} {e2e[k]:.4f}'
                    for q, k in (("0.5", "p50"), ("0.95", "p95"), ("0.99", "p99"))
                ),
            ]
        return PlainTextResponse("\n".join(lines) + "\n", media_type="text/plain; version=0.0.4")

    @app.get("/api/model", tags=["dashboard"])
    def model_info(ctx: Ctx) -> dict[str, Any]:
        return {
            **ctx.model.describe(),
            "thresholds": {"review_from": APPROVE_BELOW, "block_above": BLOCK_ABOVE},
            "features": list(FEATURE_NAMES),
            "reason_codes": {r.code: r.description for r in REASON_RULES},
            "auth_required": auth.enabled,
            "audit_enabled": ctx.audit is not None,
        }

    @app.get("/api/stats", tags=["dashboard"], dependencies=protected)
    def stats(ctx: Ctx) -> dict[str, Any]:
        return {
            **ctx.feed.stats(),
            "source": ctx.source.status() if ctx.source else {"kind": "none"},
            "model_version": ctx.model.version,
            "customers_profiled": len(ctx.scorer.store),
            "audit": ctx.audit.counters() if ctx.audit else {"enabled": False},
        }

    @app.get("/api/events", tags=["dashboard"], dependencies=protected)
    def events(
        ctx: Ctx,
        since: Annotated[int, Query(ge=0)] = 0,
        limit: Annotated[int, Query(ge=1, le=500)] = 100,
    ) -> list[FeedEvent]:
        return ctx.feed.since(since, limit)

    @app.get("/api/drift", tags=["ops"], dependencies=protected)
    def drift(ctx: Ctx) -> dict[str, Any]:
        """Population stability index of live traffic vs. the training window."""
        return ctx.drift.report()

    @app.get("/api/audit/decisions", tags=["audit"], dependencies=protected)
    def audit_search(
        ctx: Ctx,
        customer_id: Annotated[str | None, Query(max_length=64)] = None,
        decision: Decision | None = None,
        limit: Annotated[int, Query(ge=1, le=500)] = 50,
    ) -> list[AuditRecord]:
        """Persisted decisions, newest first."""
        return audit_log(ctx).search(customer_id, decision.value if decision else None, limit)

    @app.get("/api/audit/decisions/{transaction_id}", tags=["audit"], dependencies=protected)
    def audit_get(transaction_id: str, ctx: Ctx) -> list[AuditRecord]:
        """Every persisted decision for one transaction, with analyst reviews."""
        records = audit_log(ctx).get(transaction_id)
        if not records:
            raise HTTPException(404, f"No audited decision for {transaction_id}")
        return records

    @app.post("/api/audit/decisions/{transaction_id}/review", tags=["audit"], status_code=201)
    def audit_review(transaction_id: str, req: ReviewRequest, ctx: Ctx, caller: Caller) -> Review:
        """Record an analyst verdict (append-only; the decision itself is never edited)."""
        audit = audit_log(ctx)
        audit.flush(timeout=2.0)  # a decision scored a moment ago may still be queued
        review = audit.review(transaction_id, req.outcome, req.reviewer or caller, req.note)
        if review is None:
            raise HTTPException(404, f"No audited decision for {transaction_id}")
        return review

    @app.get("/api/review-queue", tags=["audit"], dependencies=protected)
    def review_queue(ctx: Ctx, limit: Annotated[int, Query(ge=1, le=200)] = 20) -> dict[str, Any]:
        """`review` decisions awaiting an analyst, plus review totals."""
        audit = audit_log(ctx)
        return {"items": audit.review_queue(limit), "stats": audit.stats()}

    @app.get("/api/scenarios", tags=["dashboard"], dependencies=protected)
    def scenarios(ctx: Ctx, customer_id: str | None = None) -> dict[str, Any]:
        return simulator(ctx).scenarios(customer_id)

    @app.post("/api/simulator/inject", tags=["dashboard"], dependencies=protected)
    def inject(req: InjectRequest, ctx: Ctx) -> dict[str, str]:
        sim = simulator(ctx)
        if not sim.ready:
            raise HTTPException(409, "Simulator is still warming up")
        try:
            victim = sim.inject(req.pattern, req.customer_id)
        except KeyError:
            raise HTTPException(404, f"Unknown customer {req.customer_id}") from None
        return {"pattern": req.pattern.value, "customer_id": victim}

    @app.post("/api/simulator/control", tags=["dashboard"], dependencies=protected)
    def control(req: ControlRequest, ctx: Ctx) -> dict[str, Any]:
        sim = simulator(ctx)
        if req.paused is not None:
            sim.set_paused(req.paused)
        if req.rate is not None:
            sim.rate = req.rate
        return sim.status()

    return app
