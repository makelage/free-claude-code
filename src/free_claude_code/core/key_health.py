"""Thread-safe per-API-key health tracking so the Admin UI can show which
provider keys are failing, rate limited, or cooling down.

Tracks each key once, independent of the model it failed on: a 429 on any
model marks the key rate-limited, a success on any model marks it healthy
again. State lives in the process like ModelCooldown.
"""

from __future__ import annotations

import threading
import time
from typing import Any

__all__ = [
    "KeyHealthTracker",
    "key_health",
    "key_health_report",
]


def _new_record() -> dict[str, Any]:
    return {
        "failures": 0,
        "rate_limit_failures": 0,
        "last_failure_kind": None,
        "last_failure_at": None,
        "last_success_at": None,
        "last_event": "idle",
    }


class KeyHealthTracker:
    """Record success/failure events per (provider, api key number)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._records: dict[tuple[str, int], dict[str, Any]] = {}

    def record_failure(
        self,
        provider_id: str,
        api_key_number: int,
        *,
        rate_limited: bool = False,
        kind: str | None = None,
    ) -> None:
        """Count one failed attempt; optionally flag it as a 429 rate limit."""
        with self._lock:
            record = self._records.setdefault(
                (provider_id, api_key_number), _new_record()
            )
            record["failures"] += 1
            if rate_limited:
                record["rate_limit_failures"] += 1
            record["last_failure_kind"] = kind if kind is not None else (
                "rate_limit" if rate_limited else "failure"
            )
            record["last_failure_at"] = time.time()
            record["last_event"] = "failure"

    def record_success(self, provider_id: str, api_key_number: int) -> None:
        """Clear the failing state: the most recent outcome for the key is ok."""
        with self._lock:
            record = self._records.setdefault(
                (provider_id, api_key_number), _new_record()
            )
            record["last_success_at"] = time.time()
            record["last_event"] = "success"

    def provider_snapshot(self, provider_id: str, key_count: int) -> list[dict[str, Any]]:
        """One entry per configured key; keys without traffic report 'idle'."""
        with self._lock:
            entries = []
            for key_number in range(1, key_count + 1):
                record = self._records.get((provider_id, key_number))
                entry: dict[str, Any] = {
                    "api_key_number": key_number,
                    "status": _key_status(record),
                    "failures": 0,
                    "rate_limit_failures": 0,
                    "last_failure_at": None,
                    "last_failure_kind": None,
                    "last_success_at": None,
                }
                if record is not None:
                    entry["failures"] = record["failures"]
                    entry["rate_limit_failures"] = record["rate_limit_failures"]
                    entry["last_failure_at"] = _format_time(record["last_failure_at"])
                    entry["last_failure_kind"] = record["last_failure_kind"]
                    entry["last_success_at"] = _format_time(record["last_success_at"])
                entries.append(entry)
            return entries


def _key_status(record: dict[str, Any] | None) -> str:
    """Derive a display status: idle, healthy, rate_limited or failed."""
    if record is None or record["last_event"] == "idle":
        return "idle"
    if record["last_event"] == "success":
        return "healthy"
    kind = record["last_failure_kind"]
    return "rate_limited" if kind == "rate_limit" else "failed"


def _format_time(timestamp: float | None) -> str | None:
    if timestamp is None:
        return None
    from datetime import UTC, datetime

    return datetime.fromtimestamp(timestamp, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def key_health_report(settings: Any, tracker: KeyHealthTracker) -> dict[str, Any]:
    """Per-provider, per-key status for every configured key.

    Covers built-in providers (``settings.providers``) and custom providers
    (``settings.custom_providers``). Keys without recorded traffic report
    status ``idle``; the UI can only assert a key is dead from recorded
    failures, not from the absence of traffic.
    """
    result: dict[str, Any] = {}
    for provider_id, provider in settings.providers.items():
        result[provider_id] = tracker.provider_snapshot(
            provider_id, len(provider.api_keys)
        )
    for definition in settings.custom_providers:
        result[definition.provider_id] = tracker.provider_snapshot(
            definition.provider_id, len(definition.api_keys)
        )
    return result


# Shared instance used by ProviderExecutor and the Admin API.
key_health = KeyHealthTracker()
