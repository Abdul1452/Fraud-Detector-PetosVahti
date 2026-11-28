"""One sink for every scored transaction: live feed, drift monitor, audit log.

The API handler, the simulator thread and the Kafka consumer all report
decisions through `Recorder.add`, so a decision can never reach the dashboard
without also reaching the audit trail and the drift window.
"""

from petosvahti.api.feed import Feed, FeedEvent, Source
from petosvahti.audit import AuditLog
from petosvahti.domain import Transaction
from petosvahti.scoring.drift import DriftMonitor
from petosvahti.scoring.scorer import ScoreResult


class Recorder:
    def __init__(self, feed: Feed, drift: DriftMonitor, audit: AuditLog | None = None) -> None:
        self.feed = feed
        self.drift = drift
        self.audit = audit

    def add(
        self, tx: Transaction, result: ScoreResult, source: Source, label: str | None
    ) -> FeedEvent:
        event = self.feed.add(tx, result, source, label)
        self.drift.observe(result.features, result.risk_score)
        if self.audit is not None:
            self.audit.record(tx, result, source)
        return event
