"""Cooldown tracking for pool model entries that repeatedly fail."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import StrEnum
from threading import Lock
from zoneinfo import ZoneInfo

_BEIJING = ZoneInfo("Asia/Shanghai")


class CooldownStrategy(StrEnum):
    """冷却策略，按供应商特性选择。"""

    FIXED = "fixed"              # 固定时长冷却（当前默认，30分钟）
    UNTIL_MIDNIGHT = "midnight"  # 等到 UTC 0:00 重置（适合每日配额重置的供应商）
    IMMEDIATE = "immediate"      # 不冷却，立即允许重试（适合测试/内部供应商）


@dataclass
class _CooldownRecord:
    fail_count: int = 0
    cooldown_until: datetime | None = None
    strategy: CooldownStrategy = CooldownStrategy.FIXED


class ModelCooldown:
    """按 (provider, model, key) 跟踪连续失败并按策略强制冷却。

    每个供应商可以配置不同的冷却策略：

    - ``FIXED``：失败 ``max_failures`` 次后，冷却 ``cooldown_minutes`` 分钟。
    - ``UNTIL_MIDNIGHT``：失败 ``max_failures`` 次后，冷却到下一个 UTC 00:00。
    - ``IMMEDIATE``：不冷却，失败后立即允许重试。

    调用方签名与旧版本保持一致，可无缝替换。
    """

    def __init__(
        self,
        *,
        max_failures: int = 3,
        cooldown_minutes: int = 30,
        strategies: dict[tuple[str, str | None, int | None], CooldownStrategy] | None = None,
    ) -> None:
        self._max_failures = max_failures
        self._cooldown = timedelta(minutes=cooldown_minutes)
        self._strategies: dict[tuple[str, str | None, int | None], CooldownStrategy] = dict(
            strategies or {}
        )
        self._records: dict[tuple[str, str, int], _CooldownRecord] = {}
        self._lock = Lock()

    def _key(self, provider_id: str, model: str, api_key_number: int) -> tuple[str, str, int]:
        return (provider_id, model, api_key_number)

    def _provider_key(self, provider_id: str) -> tuple[str, None, None]:
        return (provider_id, None, None)

    def _strategy_for(self, key: tuple[str, str, int]) -> CooldownStrategy:
        provider_id, model, api_key_number = key
        # 先按完整 (provider, model, key) 匹配
        if key in self._strategies:
            return self._strategies[key]
        # 再按 provider 级别匹配（允许按供应商整体注入策略）
        provider_key = self._provider_key(provider_id)
        if provider_key in self._strategies:
            return self._strategies[provider_key]
        return CooldownStrategy.FIXED

    def _next_midnight_utc(self) -> datetime:
        """下一个北京时间（UTC+8）凌晨 0:00，供 UNTIL_MIDNIGHT 策略使用。"""
        now = datetime.now(_BEIJING)
        return (now + timedelta(days=1)).replace(
            hour=0, minute=0, second=0, microsecond=0
        )

    def is_cooled_down(
        self, provider_id: str, model: str, api_key_number: int
    ) -> bool:
        """Return True if the entry is currently in cooldown (unavailable)."""
        key = self._key(provider_id, model, api_key_number)
        with self._lock:
            record = self._records.get(key)
            if record is None:
                return False

            strategy = self._strategy_for(key)
            now = datetime.now(_BEIJING)

            if record.cooldown_until is None:
                # IMMEDIATE 策略：记录失败但不设置冷却时间，立即可用
                return False

            if strategy == CooldownStrategy.UNTIL_MIDNIGHT:
                if now >= record.cooldown_until:
                    # 已过午夜，视为冷却结束并清理记录
                    del self._records[key]
                    return False
                return True

            # FIXED 策略
            if now < record.cooldown_until:
                return True
            # 冷却已过期，清理记录
            del self._records[key]
            return False

    def record_failure(
        self,
        provider_id: str,
        model: str,
        api_key_number: int,
        status_code: int | None = None,
    ) -> None:
        """Record a failure; start cooldown when the threshold is reached.

        429 限流错误：按该供应商配置的策略（可能是 UNTIL_MIDNIGHT 或 FIXED）。
        其它错误：强制 FIXED 30 分钟冷却。
        """
        key = self._key(provider_id, model, api_key_number)
        with self._lock:
            record = self._records.get(key)
            if record is None:
                record = _CooldownRecord(strategy=self._strategy_for(key))
                self._records[key] = record
            record.fail_count += 1
            provider_strategy = self._strategy_for(key)
            # 429 is a definitive "quota exhausted" signal: UNTIL_MIDNIGHT
            # (daily-quota) providers cool down on the FIRST 429 instead of
            # waiting for the consecutive-failure threshold, because periodic
            # quota-recovery successes pop the record and would keep wiping
            # the counter forever.
            if status_code == 429 and provider_strategy == CooldownStrategy.UNTIL_MIDNIGHT:
                threshold = 1
            else:
                threshold = self._max_failures
            if record.fail_count >= threshold:
                now = datetime.now(timezone.utc)
                # 429 限流：按 provider 配置的策略；其它错误：强制 FIXED 30 分钟
                if status_code == 429:
                    strategy = provider_strategy
                else:
                    strategy = CooldownStrategy.FIXED
                if strategy == CooldownStrategy.UNTIL_MIDNIGHT:
                    record.cooldown_until = self._next_midnight_utc()
                elif strategy == CooldownStrategy.IMMEDIATE:
                    # 不设置冷却时间，失败后立即允许重试
                    record.cooldown_until = None
                else:
                    record.cooldown_until = now + self._cooldown

    def record_success(
        self, provider_id: str, model: str, api_key_number: int
    ) -> None:
        """Clear the failure record for this entry."""
        key = self._key(provider_id, model, api_key_number)
        with self._lock:
            self._records.pop(key, None)

    def cooled_models(
        self,
        provider_id: str,
        api_key_number: int,
        models: list[str] | tuple[str, ...],
    ) -> list[str]:
        """Return the subset of ``models`` currently in cooldown for this key."""
        return [
            model for model in models if self.is_cooled_down(
                provider_id, model, api_key_number
            )
        ]

    def set_strategy(
        self,
        provider_id: str,
        model: str | None = None,
        api_key_number: int | None = None,
        strategy: CooldownStrategy = CooldownStrategy.FIXED,
    ) -> None:
        """为指定的 (provider, model, key) 或整个 provider 设置冷却策略。

        当 model 为 None 时，表示对该供应商下所有 model/key 生效。
        """
        key = (provider_id, model, api_key_number)
        with self._lock:
            self._strategies[key] = strategy
            # 同步刷新已存在的记录，避免策略注入后旧记录仍按旧策略执行
            for record_key, record in self._records.items():
                if record_key[0] != provider_id:
                    continue
                if model is not None and record_key[1] != model:
                    continue
                if api_key_number is not None and record_key[2] != api_key_number:
                    continue
                record.strategy = strategy


# 共享实例，供 ProviderExecutor 使用。策略可在启动时按需注入。
model_cooldown = ModelCooldown()
