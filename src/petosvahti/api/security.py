"""API-key authentication and per-client rate limiting.

Authentication is off when `PETOSVAHTI_API_KEYS` is empty — the zero-setup
local demo — and the service logs a warning saying so. With keys configured,
every endpoint that reads or changes transaction data requires an
``X-API-Key`` header; `/`, `/health`, `/metrics` and the OpenAPI docs stay
open (liveness probes and Prometheus scrapers must not need a secret, and
none of them expose customer data).

Keys are compared in constant time. Production would put an API gateway or
mTLS in front and keep keys in a secrets manager; this is the in-process
minimum that makes the service safe to expose on a shared network.
"""

import hashlib
import secrets
import threading
import time
from collections.abc import Iterable

from fastapi.security import APIKeyHeader

API_KEY_HEADER = APIKeyHeader(
    name="X-API-Key",
    auto_error=False,
    description="Required when PETOSVAHTI_API_KEYS is set.",
)


class ApiKeyAuth:
    def __init__(self, keys: Iterable[str]) -> None:
        self._keys = tuple(k.encode() for k in keys)

    @property
    def enabled(self) -> bool:
        return bool(self._keys)

    def identify(self, presented: str | None) -> str | None:
        """Client identity for a presented key, or None if it is not valid.

        With auth disabled every caller is "anonymous". The identity is a short
        hash of the key, safe to use in logs and rate-limit buckets.
        """
        if not self.enabled:
            return "anonymous"
        if not presented:
            return None
        candidate = presented.encode()
        # Check every key (no early exit) so timing does not reveal which one matched.
        matched = False
        for key in self._keys:
            matched |= secrets.compare_digest(candidate, key)
        if not matched:
            return None
        return "key-" + hashlib.sha256(candidate).hexdigest()[:10]


class RateLimiter:
    """Token bucket per client: `per_minute` sustained, bursts up to the same number."""

    def __init__(self, per_minute: int, max_clients: int = 10_000) -> None:
        self.per_minute = per_minute
        self._rate = per_minute / 60.0
        self._buckets: dict[str, tuple[float, float]] = {}  # client -> (tokens, last refill)
        self._lock = threading.Lock()
        self._max_clients = max_clients

    @property
    def enabled(self) -> bool:
        return self.per_minute > 0

    def acquire(self, client: str) -> float:
        """0.0 if the request may proceed, else seconds until a token is available."""
        if not self.enabled:
            return 0.0
        now = time.monotonic()
        with self._lock:
            tokens, last = self._buckets.get(client, (float(self.per_minute), now))
            tokens = min(float(self.per_minute), tokens + (now - last) * self._rate)
            if tokens >= 1.0:
                self._remember(client, (tokens - 1.0, now))
                return 0.0
            self._remember(client, (tokens, now))
            return (1.0 - tokens) / self._rate

    def _remember(self, client: str, state: tuple[float, float]) -> None:
        if client not in self._buckets and len(self._buckets) >= self._max_clients:
            # Bounded memory: forget the stalest client (a full bucket is the default anyway).
            stalest = min(self._buckets, key=lambda c: self._buckets[c][1])
            del self._buckets[stalest]
        self._buckets[client] = state
