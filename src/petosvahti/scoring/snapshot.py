"""Feature-store snapshots: survive a restart without replaying history.

A snapshot is gzip-compressed JSON (never pickle: the file is data, not code)
holding every customer profile plus, in streaming mode, the Kafka offsets the
profiles are consistent with. Restoring both lets the consumer resume exactly
after the last message folded into the state, instead of replaying the whole
topic (architecture decision D9 → D13).

    {"format": 1, "saved_at": "2026-11-28T10:00:00+00:00",
     "feature_names": [...], "offsets": {"petosvahti.transactions:0": 1234},
     "profiles": {"C00042": {"recent": [[epoch_s, eur, was_new]], ...}}}

Writes are atomic (temp file + rename), so a crash mid-write leaves the
previous snapshot intact.
"""

import gzip
import json
import logging
import os
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from petosvahti.scoring.features import FEATURE_NAMES, FeatureStore

log = logging.getLogger(__name__)

FORMAT = 1


@dataclass
class Snapshot:
    store: FeatureStore
    offsets: dict[str, int] = field(default_factory=dict)  # "topic:partition" -> next offset
    saved_at: str | None = None


def save_snapshot(
    path: Path, profiles: dict[str, dict[str, Any]], offsets: dict[str, int] | None = None
) -> None:
    payload = {
        "format": FORMAT,
        "saved_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "feature_names": list(FEATURE_NAMES),
        "offsets": offsets or {},
        "profiles": profiles,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with gzip.open(tmp, "wt", encoding="utf-8") as f:
        json.dump(payload, f, separators=(",", ":"))
    os.replace(tmp, path)


def load_snapshot(path: Path) -> Snapshot | None:
    """The snapshot at `path`, or None if missing, unreadable or from other features."""
    if not path.exists():
        return None
    try:
        with gzip.open(path, "rt", encoding="utf-8") as f:
            payload = json.load(f)
        if payload.get("format") != FORMAT:
            raise ValueError(f"unsupported snapshot format {payload.get('format')!r}")
        if tuple(payload.get("feature_names", ())) != FEATURE_NAMES:
            raise ValueError("snapshot was written by a different feature schema")
        return Snapshot(
            store=FeatureStore.from_state(payload["profiles"]),
            offsets={str(k): int(v) for k, v in payload.get("offsets", {}).items()},
            saved_at=payload.get("saved_at"),
        )
    except (OSError, ValueError, KeyError, TypeError) as exc:
        # A bad snapshot must not stop the service: start cold and say so loudly.
        log.warning("ignoring feature-store snapshot %s: %s", path, exc)
        return None
