"""Asynchronous result fetching through mssql-py-core."""

import asyncio

from typing import TYPE_CHECKING, Any

from ..exceptions import DataError, OperationalError, ProgrammingError
from ..logging import logger
from ..row import Row
from ._cancellation import settle_cancelled_operation
from .exception_translator import translate_py_core_exceptions

if TYPE_CHECKING:
    from .._pycore_types import AsyncCoreCursor
    from .async_cursor import _AsyncCursor  # pyright: ignore[reportPrivateUsage]

_ResultSnapshot = tuple[
    int,
    dict[str, int],
    tuple[int, ...] | None,
    dict[str, int] | None,
    tuple[str, ...] | None,
    tuple[int, ...],
]


def _get_py_core_async_cursor(cursor: "_AsyncCursor") -> "AsyncCoreCursor":
    return cursor._py_core_async_cursor  # pyright: ignore[reportPrivateUsage]


def _snapshot_result(cursor: "_AsyncCursor") -> _ResultSnapshot:
    return (
        cursor._result_generation,  # pyright: ignore[reportPrivateUsage]
        cursor._column_map,  # pyright: ignore[reportPrivateUsage]
        cursor._uuid_str_indices,  # pyright: ignore[reportPrivateUsage]
        cursor._column_map_lower,  # pyright: ignore[reportPrivateUsage]
        cursor._column_names,  # pyright: ignore[reportPrivateUsage]
        cursor._json_decode_indices,  # pyright: ignore[reportPrivateUsage]
    )


def _reconcile_failed_fetch(
    cursor: "_AsyncCursor", generation: int, operation: str, error: BaseException
) -> None:
    if generation != cursor._result_generation:  # pyright: ignore[reportPrivateUsage]
        return
    if isinstance(error, OperationalError) and str(error.__cause__).startswith(
        "Connection is busy"
    ):
        return
    logger.debug("AsyncCursor.%s: invalidating result state after fetch failure", operation)
    cursor._reset_fetch_tracking()  # pyright: ignore[reportPrivateUsage]
    cursor._clear_result_metadata()  # pyright: ignore[reportPrivateUsage]


def _wrap_row(snapshot: _ResultSnapshot, values: tuple[Any, ...]) -> Row:
    _, column_map, uuid_str_indices, column_map_lower, column_names, json_indices = snapshot
    row_values = list(values)
    if json_indices:
        from ..json import _decode_json

        for index in json_indices:
            if row_values[index] is not None:
                try:
                    row_values[index] = _decode_json(row_values[index])
                except DataError as error:
                    name = column_names[index] if column_names is not None else None
                    raise DataError(
                        f"{error.driver_error} in column {index + 1} ({name!r})", ""
                    ) from error
    return Row(
        row_values,
        column_map,
        uuid_str_indices=uuid_str_indices,
        column_map_lower=column_map_lower,
        column_names=column_names,
    )


async def fetchone(cursor: "_AsyncCursor") -> Row | None:
    """Fetch the next row through the py-core async cursor."""
    logger.debug("AsyncCursor.fetchone: starting")
    await cursor._wait_for_result_publication()  # pyright: ignore[reportPrivateUsage]
    snapshot = _snapshot_result(cursor)
    with translate_py_core_exceptions():
        fetch_awaitable = _get_py_core_async_cursor(cursor).fetchone()
    try:
        with translate_py_core_exceptions():
            row = await fetch_awaitable
    except (Exception, asyncio.CancelledError) as error:
        if isinstance(error, asyncio.CancelledError):
            await settle_cancelled_operation(fetch_awaitable, error)
        _reconcile_failed_fetch(cursor, snapshot[0], "fetchone", error)
        raise
    cursor._record_fetch(  # pyright: ignore[reportPrivateUsage]
        snapshot[0], row is not None, row is None
    )
    logger.debug(
        "AsyncCursor.fetchone: completed; row_found=%s; rowcount=%d",
        row is not None,
        cursor.rowcount,
    )
    return None if row is None else _wrap_row(snapshot, row)


async def fetchmany(cursor: "_AsyncCursor", size: int | None = None) -> list[Row]:
    """Fetch up to size rows, using cursor arraysize when size is omitted."""
    await cursor._wait_for_result_publication()  # pyright: ignore[reportPrivateUsage]
    cursor._check_closed()  # pyright: ignore[reportPrivateUsage]
    requested_size = cursor.arraysize if size is None else size
    logger.debug("AsyncCursor.fetchmany: starting; requested_size=%s", requested_size)
    if requested_size <= 0:
        if cursor.description is None:
            raise ProgrammingError("Async operation failed", "No active result set")
        logger.debug("AsyncCursor.fetchmany: completed; row_count=0; rowcount=%d", cursor.rowcount)
        return []
    snapshot = _snapshot_result(cursor)
    with translate_py_core_exceptions():
        if size is None:
            fetch_awaitable = _get_py_core_async_cursor(cursor).fetchmany()
        else:
            fetch_awaitable = _get_py_core_async_cursor(cursor).fetchmany(size)
    try:
        with translate_py_core_exceptions():
            rows = await fetch_awaitable
    except (Exception, asyncio.CancelledError) as error:
        if isinstance(error, asyncio.CancelledError):
            await settle_cancelled_operation(fetch_awaitable, error)
        _reconcile_failed_fetch(cursor, snapshot[0], "fetchmany", error)
        raise
    cursor._record_fetch(snapshot[0], len(rows), not rows)  # pyright: ignore[reportPrivateUsage]
    logger.debug(
        "AsyncCursor.fetchmany: completed; row_count=%d; rowcount=%d",
        len(rows),
        cursor.rowcount,
    )
    return [_wrap_row(snapshot, row) for row in rows]


async def fetchall(cursor: "_AsyncCursor") -> list[Row]:
    """Fetch all remaining rows through the py-core async cursor."""
    logger.debug("AsyncCursor.fetchall: starting")
    await cursor._wait_for_result_publication()  # pyright: ignore[reportPrivateUsage]
    snapshot = _snapshot_result(cursor)
    with translate_py_core_exceptions():
        fetch_awaitable = _get_py_core_async_cursor(cursor).fetchall()
    try:
        with translate_py_core_exceptions():
            rows = await fetch_awaitable
    except (Exception, asyncio.CancelledError) as error:
        if isinstance(error, asyncio.CancelledError):
            await settle_cancelled_operation(fetch_awaitable, error)
        _reconcile_failed_fetch(cursor, snapshot[0], "fetchall", error)
        raise
    cursor._record_fetch(snapshot[0], len(rows), not rows)  # pyright: ignore[reportPrivateUsage]
    logger.debug(
        "AsyncCursor.fetchall: completed; row_count=%d; rowcount=%d",
        len(rows),
        cursor.rowcount,
    )
    return [_wrap_row(snapshot, row) for row in rows]
