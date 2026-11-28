"""Feature-store snapshots and the decision audit log (SQLite always, PostgreSQL in CI)."""

import gzip
import json
import os
from collections.abc import Iterator
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import pytest

from conftest import make_tx
from petosvahti.audit import AuditLog
from petosvahti.scoring.features import FeatureStore
from petosvahti.scoring.model import FraudModel
from petosvahti.scoring.policy import Decision
from petosvahti.scoring.scorer import Scorer
from petosvahti.scoring.snapshot import load_snapshot, save_snapshot

# -- snapshots -----------------------------------------------------------------


def _history(store: FeatureStore, n: int = 20) -> None:
    now = make_tx().timestamp
    for i in range(n):
        store.update(
            make_tx(timestamp=now - timedelta(days=n - i), amount_eur=20.0 + i, device_id="dev-1")
        )
    store.update(make_tx(timestamp=now - timedelta(minutes=5), payee_id="new"), learn=False)


def test_store_state_roundtrip_gives_identical_features() -> None:
    store = FeatureStore()
    _history(store)
    restored = FeatureStore.from_state(json.loads(json.dumps(store.to_state())))
    probes = [
        make_tx(amount_eur=4800.0, channel="siirto", payee_id="stranger"),
        make_tx(device_id="dev-new", country="NL"),
        make_tx(customer_id="never-seen"),
    ]
    for tx in probes:
        assert restored.extract(tx) == store.extract(tx)
    assert len(restored) == len(store)


def test_snapshot_file_roundtrip_with_offsets(tmp_path: Path) -> None:
    store = FeatureStore()
    _history(store)
    path = tmp_path / "state" / "profiles.json.gz"
    save_snapshot(path, store.to_state(), {"petosvahti.transactions:0": 42})
    snap = load_snapshot(path)
    assert snap is not None
    assert snap.offsets == {"petosvahti.transactions:0": 42}
    assert snap.saved_at and len(snap.store) == 1
    assert not path.with_name(path.name + ".tmp").exists()  # atomic write cleaned up


def test_bad_snapshots_are_ignored_not_fatal(tmp_path: Path) -> None:
    assert load_snapshot(tmp_path / "missing.json.gz") is None
    garbage = tmp_path / "garbage.json.gz"
    garbage.write_bytes(b"not gzip")
    assert load_snapshot(garbage) is None
    other_schema = tmp_path / "schema.json.gz"
    with gzip.open(other_schema, "wt", encoding="utf-8") as f:
        json.dump({"format": 1, "feature_names": ["x"], "profiles": {}}, f)
    assert load_snapshot(other_schema) is None
    future = tmp_path / "future.json.gz"
    with gzip.open(future, "wt", encoding="utf-8") as f:
        json.dump({"format": 99}, f)
    assert load_snapshot(future) is None


def test_scorer_export_and_reset(quick_model: FraudModel) -> None:
    scorer = Scorer(quick_model)
    scorer.score(make_tx())
    assert set(scorer.export_state()) == {"C1"}
    scorer.reset_state()
    assert len(scorer.store) == 0


# -- audit log -----------------------------------------------------------------

_PG = os.environ.get("PETOSVAHTI_TEST_POSTGRES_URL")


@pytest.fixture(params=["sqlite", "postgresql"])
def audit(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[AuditLog]:
    if request.param == "sqlite":
        log = AuditLog(f"sqlite:///{tmp_path / 'audit.sqlite3'}")
    else:
        if not _PG:
            pytest.skip("set PETOSVAHTI_TEST_POSTGRES_URL to test the PostgreSQL backend")
        log = AuditLog(_PG)
    yield log
    log.close()


def test_audit_records_queries_and_reviews(audit: AuditLog, quick_model: FraudModel) -> None:
    scorer = Scorer(quick_model)
    customer = f"C-{uuid4().hex[:8]}"  # unique: the PostgreSQL database outlives a test
    everyday = make_tx(customer_id=customer)
    scam = make_tx(
        customer_id=customer,
        amount_eur=4800.0,
        channel="siirto",
        payee_id="FI2179900000000001",
        timestamp=everyday.timestamp + timedelta(hours=1),
    )
    before = audit.counters()["written"]
    for tx in (everyday, scam):
        audit.record(tx, scorer.score(tx), "api")
    assert audit.flush()

    rows = audit.get(scam.transaction_id)
    assert len(rows) == 1
    row = rows[0]
    assert row.customer_id == customer and row.amount_eur == 4800.0
    assert row.decision in {"review", "block"}
    assert "NEW_PAYEE" in row.reasons and "amount_z" in row.features
    assert row.model_version == quick_model.version and row.challenger_risk is not None

    assert [r.transaction_id for r in audit.search(customer_id=customer)] == [
        scam.transaction_id,
        everyday.transaction_id,
    ]
    approved = audit.search(customer_id=customer, decision="approve")
    assert [r.transaction_id for r in approved] == [everyday.transaction_id]

    review = audit.review(scam.transaction_id, "fraud", "analyst-1", "customer confirmed scam")
    assert review is not None and review.outcome == "fraud"
    assert audit.get(scam.transaction_id)[0].reviews[0].reviewer == "analyst-1"
    assert scam.transaction_id not in {r.transaction_id for r in audit.review_queue(500)}
    assert audit.review("no-such-tx", "legit", "analyst-1") is None

    stats = audit.stats()
    assert stats["written"] - before == 2 and stats["dropped"] == 0
    assert stats["reviews"]["fraud"] >= 1


def test_review_queue_lists_unreviewed_review_decisions(
    audit: AuditLog, quick_model: FraudModel
) -> None:
    tx = make_tx(customer_id=f"C-{uuid4().hex[:8]}")
    held = Scorer(quick_model).score(tx).model_copy(update={"decision": Decision.REVIEW})
    audit.record(tx, held, "stream")
    audit.flush()
    assert tx.transaction_id in {r.transaction_id for r in audit.review_queue(500)}
    audit.review(tx.transaction_id, "legit", "analyst-2")
    assert tx.transaction_id not in {r.transaction_id for r in audit.review_queue(500)}


def test_audit_queue_overflow_is_counted_not_blocking(
    tmp_path: Path, quick_model: FraudModel
) -> None:
    log = AuditLog(f"sqlite:///{tmp_path / 'a.sqlite3'}", max_queue=1)
    result = Scorer(quick_model).score(make_tx())
    with log._db_lock:  # hold the writer so the queue cannot drain
        for _ in range(50):
            log.record(make_tx(), result, "api")
    log.flush()
    counters = log.counters()
    assert counters["dropped"] > 0
    assert counters["written"] + counters["dropped"] == 50
    log.close()


def test_audit_write_failures_are_counted(quick_model: FraudModel) -> None:
    log = AuditLog("sqlite:///:memory:")
    with log._db_lock:
        log._conn.execute("DROP TABLE decisions")
    log.record(make_tx(), Scorer(quick_model).score(make_tx()), "api")
    log.flush()
    assert log.counters()["failed"] == 1
    log.close()


def test_unsupported_audit_url() -> None:
    with pytest.raises(ValueError, match="unsupported audit URL"):
        AuditLog("mysql://nope")
