"""Cancellation settlement for native async query operations."""

import asyncio
from typing import Any

from .exception_translator import translate_py_core_exceptions


async def settle_cancelled_operation(awaitable: Any) -> None:
    """Wait for native protocol recovery without letting later cancellation interrupt it."""
    hook = getattr(awaitable, "_cancel_and_settle", None)
    if hook is None:
        return
    with translate_py_core_exceptions():
        settlement = asyncio.ensure_future(hook())
    while True:
        try:
            with translate_py_core_exceptions():
                await asyncio.shield(settlement)
            return
        except asyncio.CancelledError:
            if settlement.done():
                with translate_py_core_exceptions():
                    settlement.result()
                return
