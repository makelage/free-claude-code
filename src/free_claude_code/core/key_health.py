"""Per-API-key health *history* so the Admin UI can diagnose which provider
keys have been failing.

The tracker is a read-only record of success/failure events; it does NOT
produce a live availability state. A key's live "is it usable right now?"
badge is aggregated on the fly from ``ModelCooldown`` over the provider's
*configured* models (a key is healthy as long as any configured model is
out of cooldown). Both live in the process; neither is persisted.
"""

from __future__ import annotations

import threading
import time
from typing import Any

from ..config.model_refs import configured_chat_model_refs

__all__ = [
    "KeyHealthTracker",
    "key_health",
    "key_health_report",
]

# A key that has never recorded a success this process lifetime and has
# this many failures is surfaced as a "dead suspect" (display hint only).
DEAD_SUSPECT_FAILURES = 3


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
        """One raw history record per configured key.

        Returns counts/timestamps only — no availability status; the live
        badge is aggregated in ``key_health_report`` from ModelCooldown.
        """
        with self._lock:
            entries = []
            for key_number in range(1, key_count + 1):
                record = self._records.get((provider_id, key_number))
                entry: dict[str, Any] = {
                    "api_key_number": key_number,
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


def _format_time(timestamp: float | None) -> str | None:
    if timestamp is None:
        return None
    from datetime import UTC, datetime

    return datetime.fromtimestamp(timestamp, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _configured_models_by_provider(settings: Any) -> dict[str, list[str]]:
    """Group the *configured* chat models by provider.

    Only models actually referenced by the pool/fallback config count — the
    provider's full catalog does not.
    """
    by_provider: dict[str, list[str]] = {}
    for ref in configured_chat_model_refs(settings):
        models = by_provider.setdefault(ref.provider_id, [])
        if ref.model_id not in models:
            models.append(ref.model_id)
    return by_provider


def _aggregate_key(
    entry: dict[str, Any],
    provider_id: str,
    model_cooldown: Any,
    configured_models: list[str],
) -> None:
    """Fill live availability fields into one key's history record.

    ``status`` is computed on the fly: healthy while any configured model is
    out of cooldown, rate_limited only when every configured model is in
    cooldown. It never sticks — cooldowns expire in 30 minutes.
    """
    cooled = model_cooldown.cooled_models(provider_id, entry["api_key_number"], configured_models)
    entry["cooled_models"] = len(cooled)
    entry["configured_models"] = len(configured_models)
    if not configured_models:
        entry["status"] = "idle"
    elif len(cooled) < len(configured_models):
        entry["status"] = "healthy"
    else:
        entry["status"] = "rate_limited"
    entry["dead_suspect"] = (
        entry["last_success_at"] is None and entry["failures"] >= DEAD_SUSPECT_FAILURES
    )


def key_health_report(
    settings: Any, tracker: KeyHealthTracker, model_cooldown: Any
) -> dict[str, Any]:
    """Per-provider, per-key report for the Admin UI.

    Covers built-in providers (``settings.providers``) and custom providers
    (``settings.custom_providers``). Each entry carries read-only history
    plus a live ``status`` aggregated from ``model_cooldown`` over the
    provider's *configured* models.
    """
    configured = _configured_models_by_provider(settings)
    result: dict[str, Any] = {}

    def report_for(provider_id: str, key_count: int) -> list[dict[str, Any]]:
        models = configured.get(provider_id, [])
        entries = tracker.provider_snapshot(provider_id, key_count)
        for entry in entries:
            _aggregate_key(entry, provider_id, model_cooldown, models)
        return entries

    for provider_id, provider in settings.providers.items():
        result[provider_id] = report_for(provider_id, len(provider.api_keys))
    for definition in settings.custom_providers:
        result[definition.provider_id] = report_for(
            definition.provider_id, len(definition.api_keys)
        )
    return result


# Shared instance used by ProviderExecutor and the Admin API.
key_health = KeyHealthTracker()
