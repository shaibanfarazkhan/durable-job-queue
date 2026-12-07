"""Registration and lookup for job handlers."""

from typing import Any, Protocol


class JobHandler(Protocol):
    """Async callable that processes a job payload."""

    async def __call__(self, payload: dict[str, Any], /) -> dict[str, Any] | None:
        """Process a payload and return a JSON object result, if any."""


class HandlerNotRegisteredError(LookupError):
    """Raised when no handler is registered for a job name."""


class HandlerRegistry:
    """Map job names to explicitly registered async handlers."""

    def __init__(self) -> None:
        self._handlers: dict[str, JobHandler] = {}

    def register(self, name: str, handler: JobHandler) -> None:
        """Register a handler for a non-empty job name."""
        normalized_name = name.strip()
        if not normalized_name:
            raise ValueError("handler name must not be empty")
        if normalized_name in self._handlers:
            raise ValueError(f"a handler is already registered for {normalized_name}")
        self._handlers[normalized_name] = handler

    def get(self, name: str) -> JobHandler:
        """Return the handler for ``name`` or raise a registration error."""
        try:
            return self._handlers[name]
        except KeyError as error:
            raise HandlerNotRegisteredError(
                f"no handler is registered for job {name!r}"
            ) from error

    def __len__(self) -> int:
        """Return the number of explicitly registered handlers."""
        return len(self._handlers)
