"""Kafka adapter [R22]: synthetic stream producer and scoring consumer.

Wire format on `petosvahti.transactions`: key = customer id (so one customer's
payments stay ordered within a partition, which the stateful feature store
relies on), value = `Transaction` JSON, headers:

- ``replay``: ``1`` for historical traffic that only warms customer profiles,
  ``0`` for live traffic to score;
- ``synthetic-label``: generator ground truth, used **only** for the demo's
  detection counters, never passed to the model;
- ``produced-at-ms``: producer wall clock, for end-to-end latency
  (produce -> decision published), reported next to in-process latency.

Decisions are published to `petosvahti.decisions` as `ScoreResult` JSON.
`confluent-kafka` is an optional dependency (``pip install -e ".[stream]"``).

Offsets: the consumer tracks the next offset per partition in a dict owned by
the caller. A retry after a broker error resumes from there instead of
re-reading (and double-counting) what the profiles already contain, and a
feature-store snapshot saved together with those offsets lets a restarted
service resume without replaying the topic (decision D13).
"""

import logging
import threading
import time
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any
from uuid import uuid4

import numpy as np
from pydantic import ValidationError

from petosvahti.config import Settings
from petosvahti.domain import HELSINKI, LabelledTransaction, Transaction
from petosvahti.generator import Simulator
from petosvahti.scoring.scorer import Scorer, ScoreResult

log = logging.getLogger(__name__)

REPLAY_HEADER = "replay"
LABEL_HEADER = "synthetic-label"
PRODUCED_AT_HEADER = "produced-at-ms"
LEGIT = "legit"

Headers = Sequence[tuple[str, str | bytes | None]] | Mapping[str, str | bytes | None]


def encode(
    lt: LabelledTransaction, *, replay: bool
) -> tuple[bytes, bytes, list[tuple[str, str | bytes | None]]]:
    tx = lt.transaction
    label = lt.fraud_pattern.value if lt.fraud_pattern else LEGIT
    headers: list[tuple[str, str | bytes | None]] = [
        (REPLAY_HEADER, b"1" if replay else b"0"),
        (LABEL_HEADER, label.encode()),
        (PRODUCED_AT_HEADER, str(int(time.time() * 1000)).encode()),
    ]
    return tx.customer_id.encode(), tx.model_dump_json().encode(), headers


def _meta(headers: Headers | None) -> dict[str, str]:
    pairs = headers.items() if isinstance(headers, Mapping) else (headers or ())
    return {k: v.decode() if isinstance(v, bytes) else (v or "") for k, v in pairs}


def produced_at_ms(headers: Headers | None) -> float | None:
    """Producer wall-clock time from the headers, if present and numeric."""
    raw = _meta(headers).get(PRODUCED_AT_HEADER)
    try:
        return float(raw) if raw else None
    except ValueError:
        return None


def decode(value: bytes | None, headers: Headers | None) -> tuple[Transaction, str | None, bool]:
    if value is None:
        raise ValueError("message has no value")
    meta = _meta(headers)
    return (
        Transaction.model_validate_json(value),
        meta.get(LABEL_HEADER),
        meta.get(REPLAY_HEADER) == "1",
    )


def ensure_topics(settings: Settings, partitions: int = 3) -> None:
    """Create the topics if missing, so a consumer never waits on a metadata refresh."""
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient
    from confluent_kafka.cimpl import NewTopic

    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    existing = admin.list_topics(timeout=15).topics
    wanted = (settings.kafka_transactions_topic, settings.kafka_decisions_topic)
    new = [
        NewTopic(t, num_partitions=partitions, replication_factor=1)
        for t in wanted
        if t not in existing
    ]
    for future in admin.create_topics(new).values() if new else ():
        try:
            future.result()
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


def run_producer(
    settings: Settings,
    *,
    history_days: int,
    rate: float,
    stop: threading.Event | None = None,
    echo: Callable[[str], None] = print,
) -> None:
    """Replay `history_days` of history as fast as possible, then stream live at `rate` tx/s."""
    from confluent_kafka import Producer

    topic = settings.kafka_transactions_topic
    ensure_topics(settings)
    producer = Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "linger.ms": 20,
            "client.id": "petosvahti-producer",
        }
    )
    now = datetime.now(HELSINKI)
    sim = Simulator(
        settings.sim_customers,
        settings.sim_seed,
        now - timedelta(days=history_days),
        settings.sim_fraud_per_1000_per_day,
    )

    def send(lt: LabelledTransaction, replay: bool) -> None:
        key, value, headers = encode(lt, replay=replay)
        while True:
            try:
                producer.produce(topic, value=value, key=key, headers=headers)
                break
            except BufferError:  # local queue full: let it drain
                producer.poll(0.1)
        producer.poll(0)

    history = sim.take_until(now)
    for lt in history:
        send(lt, True)
    producer.flush(60)
    echo(
        f"replayed {len(history):,} historical transactions to {topic}; streaming live at {rate}/s"
    )

    stop = stop or threading.Event()
    sent = 0
    while not stop.is_set():
        send(next(sim), False)
        sent += 1
        if sent % 200 == 0:
            echo(f"sent {sent:,} live transactions (sim time {sim.clock:%Y-%m-%d %H:%M})")
        stop.wait(1.0 / rate)
    producer.flush(10)


@dataclass
class ConsumerStatus:
    connected: bool = False
    replayed: int = 0
    scored: int = 0
    rejected: int = 0
    resumed_from_snapshot: bool = False
    last_error: str | None = None
    e2e_ms: deque[float] = field(default_factory=lambda: deque(maxlen=5000), repr=False)

    def e2e_quantiles(self) -> dict[str, float] | None:
        """Produce -> decision-published latency over recent live messages."""
        if not self.e2e_ms:
            return None
        q = np.percentile(np.fromiter(self.e2e_ms, dtype=np.float64), [50, 95, 99])
        return {"p50": float(q[0]), "p95": float(q[1]), "p99": float(q[2])}

    def as_dict(self) -> dict[str, Any]:
        return {
            "connected": self.connected,
            "replayed": self.replayed,
            "scored": self.scored,
            "rejected": self.rejected,
            "resumed_from_snapshot": self.resumed_from_snapshot,
            "last_error": self.last_error,
            "e2e_latency_ms": self.e2e_quantiles(),
        }


def offset_key(topic: str, partition: int) -> str:
    return f"{topic}:{partition}"


def _offsets_valid(consumer: Any, offsets: Mapping[str, int]) -> bool:
    """False if a stored offset lies beyond the log end: the topic was recreated."""
    from confluent_kafka import TopicPartition

    for key, offset in offsets.items():
        topic, _, partition = key.rpartition(":")
        _, high = consumer.get_watermark_offsets(TopicPartition(topic, int(partition)), timeout=10)
        if offset > high:
            return False
    return True


def consume_and_score(
    scorer: Scorer,
    settings: Settings,
    on_scored: Callable[[Transaction, ScoreResult, str | None], None],
    stop: threading.Event,
    status: ConsumerStatus,
    offsets: dict[str, int] | None = None,
    checkpoint: Callable[[dict[str, int]], None] | None = None,
    checkpoint_every: float = 60.0,
) -> None:
    """Blocking consume -> score -> publish loop (run it in a thread).

    `offsets` ("topic:partition" -> next offset) is updated in place after every
    message; partitions without an entry start from the beginning. `checkpoint`
    is called from this thread with a copy of the offsets every
    `checkpoint_every` seconds and on exit, so whatever it saves alongside them
    (the feature store) is consistent with them.
    """
    from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, Producer

    offsets = {} if offsets is None else offsets
    ensure_topics(settings)
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            # Offsets are managed by the service (in memory + snapshot), not by the
            # group, so every start uses a fresh group and never commits.
            "group.id": f"petosvahti-scorer-{uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    if offsets and not _offsets_valid(consumer, offsets):
        log.warning("stored offsets are beyond the log end (topic recreated?): replaying")
        offsets.clear()
        scorer.reset_state()
        status.resumed_from_snapshot = False

    def on_assign(c: Any, partitions: list[Any]) -> None:
        for p in partitions:
            p.offset = offsets.get(offset_key(p.topic, p.partition), OFFSET_BEGINNING)
        c.assign(partitions)

    producer = Producer({"bootstrap.servers": settings.kafka_bootstrap, "linger.ms": 5})
    consumer.subscribe([settings.kafka_transactions_topic], on_assign=on_assign)
    last_checkpoint = time.monotonic()
    try:
        while not stop.is_set():
            if checkpoint and time.monotonic() - last_checkpoint >= checkpoint_every:
                checkpoint(dict(offsets))
                last_checkpoint = time.monotonic()
            msg = consumer.poll(0.5)
            if msg is None:
                continue
            error = msg.error()
            if error is not None:
                if error.code() != KafkaError._PARTITION_EOF:
                    status.last_error = str(error)
                continue
            status.connected = True
            topic, partition, offset = msg.topic(), msg.partition(), msg.offset()
            if topic is not None and partition is not None and offset is not None:
                offsets[offset_key(topic, partition)] = offset + 1
            try:
                tx, label, replay = decode(msg.value(), msg.headers())
            except (ValidationError, ValueError) as exc:  # poison message: skip, count
                status.rejected += 1
                status.last_error = f"rejected message: {exc.__class__.__name__}"
                continue
            if replay:
                scorer.observe(tx)
                status.replayed += 1
                continue
            result = scorer.score(tx)
            status.scored += 1
            on_scored(tx, result, label)
            producer.produce(
                settings.kafka_decisions_topic,
                key=tx.customer_id.encode(),
                value=result.model_dump_json().encode(),
            )
            producer.poll(0)
            sent_at = produced_at_ms(msg.headers())
            if sent_at is not None:
                status.e2e_ms.append(max(time.time() * 1000 - sent_at, 0.0))
    finally:
        if checkpoint:
            checkpoint(dict(offsets))
        consumer.close()
        producer.flush(5)
