"""Cancellation settlement for native async query operations."""

import asyncio
from typing import Any, Callable

from ..exceptions import NotSupportedError, OperationalError
from ..logging import logger
from .exception_translator import translate_py_core_exceptions


async def settle_cancelled_operation(
    awaitable: Any, cancellation: BaseException, *, required: bool = False
) -> Exception | None:
    """Wait for native recovery without letting later cancellation interrupt it.

    A failed or unverifiable settlement becomes the cause of ``cancellation``
    instead of replacing it, so the caller can reconcile and re-raise its
    cancellation; native code retires a session it could not settle. Returns
    that failure, or None when settlement completed or was not needed.
    """
    hook = getattr(awaitable, "_cancel_and_settle", None)
    if not callable(hook):
        if not required:
            return None
        failure: Exception = NotSupportedError(
            "Streaming TVP runtime lacks cancellation settlement", ""
        )
    else:
        try:
            with translate_py_core_exceptions():
                await _await_settlement(hook)
            return None
        except Exception as error:
            failure = error
    logger.warning("Async cancellation settlement failed: %s", failure)
    cancellation.__cause__ = failure
    cancellation.__suppress_context__ = True
    return failure


async def _await_settlement(hook: Callable[[], Any]) -> None:
    settlement = asyncio.ensure_future(hook())
    # A second caller cancellation must not release connection ownership early.
    while not settlement.done():
        try:
            await asyncio.shield(settlement)
        except asyncio.CancelledError:
            continue
    if settlement.cancelled():
        raise OperationalError("Async cancellation settlement was cancelled", "")
    settlement.result()
