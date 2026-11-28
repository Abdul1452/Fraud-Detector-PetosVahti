"""Kafka consume/score/publish loop against an in-memory fake broker (no Kafka needed)."""

import threading
import time
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path
from typing import Any

import confluent_kafka
import pytest
from confluent_kafka import OFFSET_BEGINNING, KafkaError

from conftest import make_tx
from petosvahti.api.feed import Feed
from petosvahti.api.recorder import Recorder
from petosvahti.api.sources import KafkaSource
from petosvahti.config import Settings
from petosvahti.domain import FraudPattern, LabelledTransaction
from petosvahti.scoring.drift import DriftMonitor
from petosvahti.scoring.features import FEATURE_NAMES
from petosvahti.scoring.model import FraudModel
from petosvahti.scoring.scorer import Scorer
from petosvahti.scoring.snapshot import load_snapshot
from petosvahti.streaming import kafka as k

TOPIC = "petosvahti.transactions"
Headers = list[tuple[str, str | bytes | None]]


class _Err:
    def __init__(self, code: int) -> None:
        self._code = code

    def code(self) -> int:
        return self._code

    def __str__(self) -> str:
        return f"fake error {self._code}"


class _Msg:
    def __init__(
        self, partition: int, offset: int, value: bytes | None, headers: Headers | None
    ) -> None:
        self._p, self._o, self._v, self._h = partition, offset, value, headers

    def error(self) -> None:
        return None

    def value(self) -> bytes | None:
        return self._v

    def headers(self) -> Headers | None:
        return self._h

    def topic(self) -> str:
        return TOPIC

    def partition(self) -> int:
        return self._p

    def offset(self) -> int:
        return self._o


class _ErrMsg:
    def __init__(self, code: int) -> None:
        self._e = _Err(code)

    def error(self) -> _Err:
        return self._e


class Broker:
    """One topic, N partitions; consumers read in partition order, then report idle."""

    def __init__(self, partitions: int = 2) -> None:
        self.log: dict[int, list[tuple[bytes | None, Headers | None]]] = {
            p: [] for p in range(partitions)
        }
        self.decisions: list[bytes] = []
        self.errors: list[Any] = []
        self.on_idle: Callable[[], None] = lambda: None
        self.fail_connect = False

    def send(
        self, lt: LabelledTransaction, *, replay: bool, partition: int = 0, stamp: bool = True
    ) -> None:
        _, value, headers = k.encode(lt, replay=replay)
        if not stamp:
            headers = [h for h in headers if h[0] != k.PRODUCED_AT_HEADER]
        self.log[partition].append((value, headers))

    def consumer_cls(self) -> type:
        broker = self

        class FakeConsumer:
            def __init__(self, conf: dict[str, Any]) -> None:
                if broker.fail_connect:
                    raise RuntimeError("broker unreachable")
                self.pos: dict[int, int] = {}

            def get_watermark_offsets(self, tp: Any, timeout: float = 0) -> tuple[int, int]:
                return 0, len(broker.log[tp.partition])

            def subscribe(self, topics: list[str], on_assign: Any = None) -> None:
                parts = [confluent_kafka.TopicPartition(TOPIC, p) for p in broker.log]
                on_assign(self, parts)

            def assign(self, partitions: list[Any]) -> None:
                for p in partitions:
                    self.pos[p.partition] = 0 if p.offset == OFFSET_BEGINNING else p.offset

            def poll(self, timeout: float) -> Any:
                if broker.errors:
                    return broker.errors.pop(0)
                for p, at in self.pos.items():
                    if at < len(broker.log[p]):
                        self.pos[p] = at + 1
                        value, headers = broker.log[p][at]
                        return _Msg(p, at, value, headers)
                broker.on_idle()
                time.sleep(0.01)
                return None

            def close(self) -> None:
                pass

        return FakeConsumer

    def producer_cls(self) -> type:
        broker = self

        class FakeProducer:
            def __init__(self, conf: dict[str, Any]) -> None:
                pass

            def produce(self, topic: str, value: bytes, key: bytes, **_: Any) -> None:
                if topic == "petosvahti.decisions":
                    broker.decisions.append(value)

            def poll(self, timeout: float) -> int:
                return 0

            def flush(self, timeout: float = 0) -> int:
                return 0

        return FakeProducer


@pytest.fixture
def broker(monkeypatch: pytest.MonkeyPatch) -> Broker:
    b = Broker()
    monkeypatch.setattr(confluent_kafka, "Consumer", b.consumer_cls())
    monkeypatch.setattr(confluent_kafka, "Producer", b.producer_cls())
    monkeypatch.setattr(k, "ensure_topics", lambda settings, partitions=3: None)
    return b


def _history(broker: Broker, n: int = 3, partition: int = 0) -> None:
    start = make_tx().timestamp - timedelta(days=n)
    for i in range(n):
        tx = make_tx(timestamp=start + timedelta(days=i), amount_eur=20.0 + i)
        broker.send(LabelledTransaction(tx), replay=True, partition=partition)


def _live(broker: Broker, n: int, partition: int = 0, **overrides: Any) -> None:
    for i in range(n):
        tx = make_tx(timestamp=make_tx().timestamp + timedelta(minutes=i), **overrides)
        lt = LabelledTransaction(tx, FraudPattern.APP_SCAM)
        broker.send(lt, replay=False, partition=partition)


def _run(scorer: Scorer, broker: Broker, **kwargs: Any) -> k.ConsumerStatus:
    stop = threading.Event()
    broker.on_idle = stop.set
    status = k.ConsumerStatus()
    scored: list[str | None] = []
    k.consume_and_score(
        scorer, Settings(), lambda tx, r, label: scored.append(label), stop, status, **kwargs
    )
    assert len(scored) == status.scored
    return status


def test_replay_score_reject_and_track_offsets(broker: Broker, quick_model: FraudModel) -> None:
    _history(broker)
    broker.log[0].append((b"{}", None))  # poison message
    _live(broker, 2)
    broker.errors = [_ErrMsg(KafkaError._PARTITION_EOF), _ErrMsg(KafkaError._TRANSPORT)]
    offsets: dict[str, int] = {}
    saved: list[dict[str, int]] = []
    status = _run(
        Scorer(quick_model), broker, offsets=offsets, checkpoint=saved.append, checkpoint_every=0
    )
    assert (status.replayed, status.rejected, status.scored) == (3, 1, 2)
    assert status.last_error is not None
    assert offsets == {f"{TOPIC}:0": 6}
    assert saved[-1] == offsets  # final checkpoint on exit is consistent with the store
    assert len(broker.decisions) == 2
    e2e = status.as_dict()["e2e_latency_ms"]
    assert e2e is not None and e2e["p99"] >= 0


def test_resume_from_offsets_skips_what_the_store_has(
    broker: Broker, quick_model: FraudModel
) -> None:
    _history(broker)
    _live(broker, 2)
    scorer = Scorer(quick_model)
    offsets: dict[str, int] = {}
    _run(scorer, broker, offsets=offsets)
    _live(broker, 1, device_id="dev-2")  # one new message arrives after a restart/retry
    status = _run(scorer, broker, offsets=offsets)
    assert (status.replayed, status.scored) == (0, 1)
    assert offsets == {f"{TOPIC}:0": 6}


def test_offsets_beyond_log_end_reset_state_and_replay(
    broker: Broker, quick_model: FraudModel
) -> None:
    _history(broker)
    scorer = Scorer(quick_model)
    scorer.observe(make_tx(customer_id="stale"))
    offsets = {f"{TOPIC}:0": 999}  # snapshot from a topic that no longer exists
    status = _run(scorer, broker, offsets=offsets)
    assert "stale" not in scorer.store
    assert status.replayed == 3 and offsets == {f"{TOPIC}:0": 3}


def test_produced_at_header_parsing() -> None:
    assert k.produced_at_ms([(k.PRODUCED_AT_HEADER, b"1700000000000")]) == 1.7e12
    assert k.produced_at_ms({k.PRODUCED_AT_HEADER: "garbage"}) is None
    assert k.produced_at_ms(None) is None


def test_messages_without_timing_header_still_score(
    broker: Broker, quick_model: FraudModel
) -> None:
    broker.send(LabelledTransaction(make_tx()), replay=False, stamp=False)
    status = _run(Scorer(quick_model), broker)
    assert status.scored == 1 and status.e2e_quantiles() is None


def test_producer_replays_history(broker: Broker, monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[bytes] = []

    class CapturingProducer(broker.producer_cls()):  # type: ignore[misc]
        def produce(self, topic: str, value: bytes, key: bytes, **_: Any) -> None:
            sent.append(value)

    monkeypatch.setattr(confluent_kafka, "Producer", CapturingProducer)
    stop = threading.Event()
    stop.set()  # replay history only, no live loop
    messages: list[str] = []
    k.run_producer(
        Settings(sim_customers=5), history_days=2, rate=10, stop=stop, echo=messages.append
    )
    assert sent and "replayed" in messages[0]


def _wait(check: Callable[[], bool], timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(0.02)
    raise AssertionError("condition not met in time")


def _recorder(model: FraudModel) -> Recorder:
    return Recorder(Feed(), DriftMonitor(model.drift_reference, FEATURE_NAMES))


def test_kafka_source_checkpoints_and_resumes(
    broker: Broker, quick_model: FraudModel, tmp_path: Path
) -> None:
    state = tmp_path / "state.json.gz"
    settings = Settings(source="kafka", state_path=state, state_checkpoint_seconds=3600)
    _history(broker)
    _live(broker, 2)
    _history(broker, n=2, partition=1)

    source = KafkaSource(Scorer(quick_model), _recorder(quick_model), settings)
    source.start()
    _wait(lambda: source.status()["scored"] == 2 and source.status()["replayed"] == 5)
    source.stop()
    snap = load_snapshot(state)
    assert snap is not None
    assert snap.offsets == {f"{TOPIC}:0": 5, f"{TOPIC}:1": 2}
    assert source.status()["checkpoints"] >= 1

    _live(broker, 1, device_id="dev-9")
    restored = KafkaSource(Scorer(quick_model, snap.store), _recorder(quick_model), settings, snap)
    assert restored.status()["resumed_from_snapshot"] is True
    restored.start()
    _wait(lambda: restored.status()["scored"] == 1)
    restored.stop()
    status = restored.status()
    assert status["replayed"] == 0 and status["kind"] == "kafka"
    assert status["e2e_latency_ms"] is not None


def test_kafka_source_survives_broker_failure(broker: Broker, quick_model: FraudModel) -> None:
    broker.fail_connect = True
    source = KafkaSource(Scorer(quick_model), _recorder(quick_model), Settings(source="kafka"))
    source.start()
    _wait(lambda: "broker unreachable" in str(source.status()["last_error"]))
    source.stop()
    assert source.status()["ready"] is False
