"""Shared helper utilities for public API extractors."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from typing import Any


def compute_payload_hash(payload: dict[str, Any]) -> str:
    """Compute a deterministic SHA-256 hash of a JSON-serializable API payload."""
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def parse_utc_timestamp(raw_ts: str | None) -> datetime | None:
    """Parse ISO-8601 or EIA 'YYYY-MM-DDTHH' timestamps into timezone-aware UTC datetimes."""
    if not raw_ts:
        return None
    text = raw_ts.strip()
    if not text:
        return None

    # EIA hourly endpoints return 'YYYY-MM-DDTHH' without minutes or timezone suffix.
    if len(text) == 13 and text[10] == "T":
        dt = datetime.strptime(text, "%Y-%m-%dT%H")
        return dt.replace(tzinfo=timezone.utc)

    if text.endswith("Z"):
        text = text[:-1] + "+00:00"

    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)
