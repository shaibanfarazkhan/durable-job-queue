"""Exponential retry delay calculation."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from math import isfinite


@dataclass(frozen=True, slots=True)
class ExponentialBackoffPolicy:
    """Compute uncapped exponential retry times from a configurable base."""

    base_delay_seconds: float

    def __post_init__(self) -> None:
        if not isfinite(self.base_delay_seconds) or self.base_delay_seconds < 0:
            raise ValueError("base_delay_seconds must be finite and non-negative")

    def delay_seconds(self, attempt_number: int) -> float:
        """Return ``base * 2 ** (attempt_number - 1)`` for one-based attempts."""
        if attempt_number < 1:
            raise ValueError("attempt_number must be at least one")
        return self.base_delay_seconds * (2.0 ** (attempt_number - 1))

    def next_run_at(
        self,
        attempt_number: int,
        now: datetime | None = None,
    ) -> datetime:
        """Return the UTC time at which the next attempt may run."""
        current_time = now or datetime.now(UTC)
        if current_time.tzinfo is None or current_time.utcoffset() is None:
            raise ValueError("now must be timezone-aware")
        return current_time.astimezone(UTC) + timedelta(
            seconds=self.delay_seconds(attempt_number)
        )
