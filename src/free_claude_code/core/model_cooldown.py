"""Cooldown tracking for pool model entries that repeatedly fail."""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from threading import Lock


@dataclass
class _CooldownRecord:
    fail_count: int = 0
    cooldown_until: datetime | None = None


class ModelCooldown:
    """Track consecutive failures per (provider, model, key) and enforce cooldown.

    When an entry reaches ``max_failures`` consecutive failures it is placed in
    cooldown for ``cooldown_minutes``. While cooled down, requests skip it and
    fall through to the next pool entry (or MODEL_FALLBACKS). A successful call
    clears the record.
    """

    def __init__(self, *, max_failures: int = 3, cooldown_minutes: int = 30) -> None:
        self._max_failures = max_failures
        self._cooldown = timedelta(minutes=cooldown_minutes)
        self._records: dict[tuple[str, str, int], _CooldownRecord] = {}
        self._lock = Lock()

    def is_cooled_down(self, provider_id: str, model: str, api_key_number: int) -> bool:
        """Return True if the entry is currently in cooldown (unavailable)."""
        key = (provider_id, model, api_key_number)
        with self._lock:
            record = self._records.get(key)
            if record is None:
                return False
            if record.cooldown_until is not None:
                if datetime.now(timezone.utc) < record.cooldown_until:
                    return True
                # Cooldown expired: drop the record so a fresh attempt is allowed.
                del self._records[key]
            return False

    def record_failure(
        self, provider_id: str, model: str, api_key_number: int
    ) -> None:
        """Record a failure; start cooldown when the threshold is reached."""
        key = (provider_id, model, api_key_number)
        with self._lock:
            record = self._records.get(key)
            if record is None:
                record = _CooldownRecord()
                self._records[key] = record
            record.fail_count += 1
            if record.fail_count >= self._max_failures:
                record.cooldown_until = datetime.now(timezone.utc) + self._cooldown

    def record_success(
        self, provider_id: str, model: str, api_key_number: int
    ) -> None:
        """Clear the failure record for this entry."""
        key = (provider_id, model, api_key_number)
        with self._lock:
            self._records.pop(key, None)

    def cooled_models(
        self,
        provider_id: str,
        api_key_number: int,
        models: list[str] | tuple[str, ...],
    ) -> list[str]:
        """Return the subset of ``models`` currently in cooldown for this key.

        Read-only aggregation: the caller passes the *configured* model set
        for the provider, so unconfigured provider models are never counted.
        Each result auto-expires with its 30-minute cooldown.
        """
        return [
            model for model in models if self.is_cooled_down(
                provider_id, model, api_key_number
            )
        ]


# Shared instance used by ProviderExecutor across requests.
model_cooldown = ModelCooldown()
