"""Decision audit log: every scored transaction, persisted, plus analyst reviews.

Two backends behind one URL setting (`PETOSVAHTI_AUDIT_URL`):

- ``sqlite:///data/audit.sqlite3`` — zero-setup default for the local demo;
- ``postgresql://user:pass@host:5432/db`` — the production-shaped store
  (``pip install -e ".[postgres]"``; used by Docker Compose and CI).

Writes leave the scoring path immediately: `record()` only enqueues, and a
background thread inserts in batches. The queue is bounded; if the database
cannot keep up, records are dropped *and counted* (`dropped` in `/health` and
`/metrics`) rather than slowing payments down — the Kafka decisions topic is
the second, durable copy in streaming mode.

Tables are append-only. An analyst's verdict on a `review` decision is a new
row in `reviews`, never an update of the decision: the audit trail shows what
the model decided, when, with which version and reasons, and separately what
a human concluded. Those reviews are the labels a supervised challenger will
be trained on.
"""

import json
import logging
import queue
import sqlite3
import threading
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field

from petosvahti.domain import Transaction
from petosvahti.scoring.scorer import ScoreResult

log = logging.getLogger(__name__)

Outcome = Literal["fraud", "legit"]

_COLUMNS = (
    "transaction_id",
    "customer_id",
    "tx_timestamp",
    "scored_at",
    "source",
    "amount_eur",
    "channel",
    "payee_id",
    "payee_name",
    "country",
    "device_id",
    "risk_score",
    "decision",
    "reasons",
    "features",
    "model_version",
    "latency_ms",
    "challenger_risk",
)

_SQLITE_DDL = (
    """CREATE TABLE IF NOT EXISTS decisions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        transaction_id TEXT NOT NULL, customer_id TEXT NOT NULL,
        tx_timestamp TEXT NOT NULL, scored_at TEXT NOT NULL, source TEXT NOT NULL,
        amount_eur REAL NOT NULL, channel TEXT NOT NULL, payee_id TEXT NOT NULL,
        payee_name TEXT NOT NULL, country TEXT NOT NULL, device_id TEXT NOT NULL,
        risk_score REAL NOT NULL, decision TEXT NOT NULL, reasons TEXT NOT NULL,
        features TEXT NOT NULL, model_version TEXT NOT NULL, latency_ms REAL NOT NULL,
        challenger_risk REAL)""",
    """CREATE TABLE IF NOT EXISTS reviews (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        transaction_id TEXT NOT NULL,
        outcome TEXT NOT NULL CHECK (outcome IN ('fraud', 'legit')),
        reviewer TEXT NOT NULL, note TEXT, reviewed_at TEXT NOT NULL)""",
)

_POSTGRES_DDL = (
    """CREATE TABLE IF NOT EXISTS decisions (
        id BIGSERIAL PRIMARY KEY,
        transaction_id TEXT NOT NULL, customer_id TEXT NOT NULL,
        tx_timestamp TIMESTAMPTZ NOT NULL, scored_at TIMESTAMPTZ NOT NULL,
        source TEXT NOT NULL, amount_eur DOUBLE PRECISION NOT NULL, channel TEXT NOT NULL,
        payee_id TEXT NOT NULL, payee_name TEXT NOT NULL, country TEXT NOT NULL,
        device_id TEXT NOT NULL, risk_score DOUBLE PRECISION NOT NULL, decision TEXT NOT NULL,
        reasons JSONB NOT NULL, features JSONB NOT NULL, model_version TEXT NOT NULL,
        latency_ms DOUBLE PRECISION NOT NULL, challenger_risk DOUBLE PRECISION)""",
    """CREATE TABLE IF NOT EXISTS reviews (
        id BIGSERIAL PRIMARY KEY,
        transaction_id TEXT NOT NULL,
        outcome TEXT NOT NULL CHECK (outcome IN ('fraud', 'legit')),
        reviewer TEXT NOT NULL, note TEXT, reviewed_at TIMESTAMPTZ NOT NULL)""",
)

_INDEXES = (
    "CREATE INDEX IF NOT EXISTS decisions_tx ON decisions (transaction_id)",
    "CREATE INDEX IF NOT EXISTS decisions_customer ON decisions (customer_id, id)",
    "CREATE INDEX IF NOT EXISTS decisions_decision ON decisions (decision, id)",
    "CREATE INDEX IF NOT EXISTS reviews_tx ON reviews (transaction_id)",
)


class Review(BaseModel):
    transaction_id: str
    outcome: Outcome
    reviewer: str
    note: str | None = None
    reviewed_at: str


class AuditRecord(BaseModel):
    id: int
    transaction_id: str
    customer_id: str
    tx_timestamp: str
    scored_at: str
    source: str
    amount_eur: float
    channel: str
    payee_id: str
    payee_name: str
    country: str
    device_id: str
    risk_score: float
    decision: str
    reasons: list[str]
    features: dict[str, float]
    model_version: str
    latency_ms: float
    challenger_risk: float | None
    reviews: list[Review] = Field(default_factory=list)


def _iso(value: Any) -> str:
    return value.isoformat() if isinstance(value, datetime) else str(value)


def _json(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str) else value


class AuditLog:
    """Asynchronous, batched writer + synchronous query API over one DB connection."""

    def __init__(self, url: str, max_queue: int = 20_000, batch: int = 200) -> None:
        self.backend, self._conn, self._param = _connect(url)
        self._db_lock = threading.Lock()
        self._queue: queue.Queue[tuple[Any, ...] | None] = queue.Queue(maxsize=max_queue)
        self._batch = batch
        self._counts = threading.Condition()
        self.enqueued = 0
        self.written = 0
        self.dropped = 0
        self.failed = 0
        self._init_schema()
        self._thread = threading.Thread(target=self._run, name="petosvahti-audit", daemon=True)
        self._thread.start()

    def _sql(self, sql: str) -> str:
        return sql.replace("?", self._param)

    def _init_schema(self) -> None:
        ddl = _POSTGRES_DDL if self.backend == "postgresql" else _SQLITE_DDL
        with self._db_lock:
            cur = self._conn.cursor()
            for stmt in (*ddl, *_INDEXES):
                cur.execute(stmt)
            self._conn.commit()

    # -- writes ----------------------------------------------------------------

    def record(self, tx: Transaction, result: ScoreResult, source: str) -> None:
        """Enqueue one decision for persistence; never blocks the caller."""
        row = (
            tx.transaction_id,
            tx.customer_id,
            tx.timestamp.isoformat(),
            datetime.now(UTC).isoformat(),
            source,
            tx.amount_eur,
            tx.channel.value,
            tx.payee_id,
            tx.payee_name,
            tx.country,
            tx.device_id,
            result.risk_score,
            result.decision.value,
            json.dumps([r.code for r in result.reasons]),
            json.dumps(result.features),
            result.model_version,
            result.latency_ms,
            result.challenger_risk,
        )
        with self._counts:
            try:
                self._queue.put_nowait(row)
            except queue.Full:
                self.dropped += 1
                return
            self.enqueued += 1

    def _run(self) -> None:
        insert = self._sql(
            f"INSERT INTO decisions ({', '.join(_COLUMNS)}) "
            f"VALUES ({', '.join('?' for _ in _COLUMNS)})"
        )
        stopping = False
        while not stopping:
            item = self._queue.get()
            rows: list[tuple[Any, ...]] = []
            while True:
                if item is None:
                    stopping = True
                    break
                rows.append(item)
                if len(rows) >= self._batch:
                    break
                try:
                    item = self._queue.get_nowait()
                except queue.Empty:
                    break
            if rows:
                self._write(insert, rows)

    def _write(self, insert: str, rows: list[tuple[Any, ...]]) -> None:
        ok = 0
        try:
            with self._db_lock:
                self._conn.cursor().executemany(insert, rows)
                self._conn.commit()
            ok = len(rows)
        except Exception as exc:  # DB down/full: count, log, keep scoring alive
            log.warning("audit write of %d rows failed: %s", len(rows), exc)
            self._rollback()
        with self._counts:
            self.written += ok
            self.failed += len(rows) - ok
            self._counts.notify_all()

    def _rollback(self) -> None:
        try:
            with self._db_lock:
                self._conn.rollback()
        except Exception:  # pragma: no cover - connection already broken
            log.debug("audit rollback failed", exc_info=True)

    def flush(self, timeout: float = 10.0) -> bool:
        """Block until everything enqueued so far is written (or has failed)."""
        with self._counts:
            target = self.enqueued
            return self._counts.wait_for(
                lambda: self.written + self.failed >= target, timeout=timeout
            )

    def review(
        self, transaction_id: str, outcome: Outcome, reviewer: str, note: str | None = None
    ) -> Review | None:
        """Record an analyst verdict; None if the transaction was never scored."""
        reviewed_at = datetime.now(UTC).isoformat()
        with self._db_lock:
            cur = self._conn.cursor()
            cur.execute(
                self._sql("SELECT 1 FROM decisions WHERE transaction_id = ? LIMIT 1"),
                (transaction_id,),
            )
            if cur.fetchone() is None:
                self._conn.commit()
                return None
            cur.execute(
                self._sql(
                    "INSERT INTO reviews (transaction_id, outcome, reviewer, note, reviewed_at) "
                    "VALUES (?, ?, ?, ?, ?)"
                ),
                (transaction_id, outcome, reviewer, note, reviewed_at),
            )
            self._conn.commit()
        return Review(
            transaction_id=transaction_id,
            outcome=outcome,
            reviewer=reviewer,
            note=note,
            reviewed_at=reviewed_at,
        )

    # -- reads -----------------------------------------------------------------

    def _query(self, sql: str, params: Sequence[Any]) -> list[dict[str, Any]]:
        with self._db_lock:
            cur = self._conn.cursor()
            cur.execute(self._sql(sql), tuple(params))
            names = [d[0] for d in cur.description]
            rows = cur.fetchall()
            self._conn.commit()  # end the read transaction (PostgreSQL)
        return [dict(zip(names, row, strict=True)) for row in rows]

    def _records(self, rows: list[dict[str, Any]]) -> list[AuditRecord]:
        if not rows:
            return []
        ids = sorted({r["transaction_id"] for r in rows})
        marks = ", ".join("?" for _ in ids)
        reviews: dict[str, list[Review]] = {}
        for r in self._query(
            "SELECT transaction_id, outcome, reviewer, note, reviewed_at FROM reviews "
            f"WHERE transaction_id IN ({marks}) ORDER BY id",
            ids,
        ):
            reviews.setdefault(r["transaction_id"], []).append(
                Review(**{**r, "reviewed_at": _iso(r["reviewed_at"])})
            )
        return [
            AuditRecord(
                **{
                    **r,
                    "tx_timestamp": _iso(r["tx_timestamp"]),
                    "scored_at": _iso(r["scored_at"]),
                    "reasons": _json(r["reasons"]),
                    "features": _json(r["features"]),
                    "reviews": reviews.get(r["transaction_id"], []),
                }
            )
            for r in rows
        ]

    def get(self, transaction_id: str) -> list[AuditRecord]:
        """Every decision recorded for one transaction id (a re-score is a new row)."""
        return self._records(
            self._query(
                "SELECT * FROM decisions WHERE transaction_id = ? ORDER BY id", [transaction_id]
            )
        )

    def search(
        self, customer_id: str | None = None, decision: str | None = None, limit: int = 50
    ) -> list[AuditRecord]:
        """Newest decisions first, optionally filtered by customer and/or decision."""
        where: list[str] = []
        params: list[Any] = []
        if customer_id:
            where.append("customer_id = ?")
            params.append(customer_id)
        if decision:
            where.append("decision = ?")
            params.append(decision)
        clause = f"WHERE {' AND '.join(where)} " if where else ""
        sql = f"SELECT * FROM decisions {clause}ORDER BY id DESC LIMIT ?"
        return self._records(self._query(sql, [*params, limit]))

    def review_queue(self, limit: int = 50) -> list[AuditRecord]:
        """`review` decisions no analyst has ruled on yet, newest first."""
        return self._records(
            self._query(
                "SELECT * FROM decisions d WHERE d.decision = 'review' AND NOT EXISTS "
                "(SELECT 1 FROM reviews r WHERE r.transaction_id = d.transaction_id) "
                "ORDER BY d.id DESC LIMIT ?",
                [limit],
            )
        )

    def counters(self) -> dict[str, Any]:
        """Writer counters only — no database round trip (safe for /health)."""
        with self._counts:
            return {
                "enabled": True,
                "backend": self.backend,
                "written": self.written,
                "pending": self.enqueued - self.written - self.failed,
                "dropped": self.dropped,
                "failed": self.failed,
            }

    def stats(self) -> dict[str, Any]:
        """Counters plus analyst review totals."""
        outcomes = {
            str(r["outcome"]): int(r["n"])
            for r in self._query("SELECT outcome, COUNT(*) AS n FROM reviews GROUP BY outcome", [])
        }
        return {
            **self.counters(),
            "reviews": {"fraud": outcomes.get("fraud", 0), "legit": outcomes.get("legit", 0)},
        }

    def close(self) -> None:
        """Drain the queue, then close the connection."""
        self._queue.put(None)
        self._thread.join(timeout=10)
        with self._db_lock:
            self._conn.close()


def _connect(url: str) -> tuple[str, Any, str]:
    """(backend name, DB-API connection, parameter placeholder) for an audit URL."""
    if url.startswith("sqlite:///"):
        target = url.removeprefix("sqlite:///")
        if target != ":memory:":
            Path(target).parent.mkdir(parents=True, exist_ok=True)
        # One connection shared by the writer thread and request threads, serialised by
        # AuditLog._db_lock, hence check_same_thread=False.
        conn = sqlite3.connect(target, check_same_thread=False)
        if target != ":memory:":
            conn.execute("PRAGMA journal_mode=WAL")
        return "sqlite", conn, "?"
    if url.startswith(("postgresql://", "postgres://")):
        try:
            import psycopg
        except ImportError as exc:  # pragma: no cover - depends on installed extras
            raise RuntimeError(
                'PostgreSQL audit log needs psycopg: pip install -e ".[postgres]"'
            ) from exc
        return "postgresql", psycopg.connect(url), "%s"
    raise ValueError(f"unsupported audit URL {url!r}: use sqlite:///path or postgresql://...")
