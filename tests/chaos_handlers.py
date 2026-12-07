"""Blocking handler used only by the process-kill chaos test."""

import asyncio
import os
from pathlib import Path
from typing import Any

from app.workers.handler_registry import HandlerRegistry


async def block_until_killed(_payload: dict[str, Any]) -> dict[str, Any]:
    """Signal that execution started, then remain active until killed."""
    await asyncio.to_thread(Path(os.environ["WORKER_CHAOS_MARKER"]).touch)
    await asyncio.Event().wait()
    return {"unreachable": True}


def register_handlers(registry: HandlerRegistry) -> None:
    """Register the single blocking handler under its test job name."""
    registry.register("chaos_block", block_until_killed)
