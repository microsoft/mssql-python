"""Cancellation settlement for native async query operations."""

import asyncio
from typing import Any

from ..logging import logger


async def settle_cancelled_operation(awaitable: Any) -> None:
    """Wait for native protocol recovery without letting later cancellation interrupt it.

    Recovery failures are logged rather than raised so the caller's cancellation
    stays primary; native code retires a session it could not settle.
    """
    hook = getattr(awaitable, "_cancel_and_settle", None)
    if hook is None:
        return
    try:
        settlement = asyncio.ensure_future(hook())
    except Exception as error:
        _log_failed_settlement(error)
        return
    while True:
        try:
            await asyncio.shield(settlement)
            return
        except asyncio.CancelledError:
            if not settlement.done():
                continue
            if not settlement.cancelled() and settlement.exception() is not None:
                _log_failed_settlement(settlement.exception())
            return
        except Exception as error:
            _log_failed_settlement(error)
            return


def _log_failed_settlement(error: BaseException | None) -> None:
    logger.debug("Async cancellation settlement failed: %s", type(error).__name__)
