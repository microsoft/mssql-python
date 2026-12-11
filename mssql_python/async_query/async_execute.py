"""Asynchronous statement execution through mssql-py-core."""

import asyncio
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from .. import _optional_types
from ..exceptions import NotSupportedError, OperationalError, ProgrammingError
from ..constants import SQL_JSON
from ..logging import logger
from ..row import Row
from ..table_valued_parameter import TableValuedParameter
from ._native import json_snapshot_factory, streaming_tvp_factory
from .exception_translator import translate_py_core_exceptions

if TYPE_CHECKING:
    from .._pycore_types import AsyncCoreCursor
    from .async_cursor import _AsyncCursor  # pyright: ignore[reportPrivateUsage]


def _get_py_core_async_cursor(cursor: "_AsyncCursor") -> "AsyncCoreCursor":
    return cursor._py_core_async_cursor  # pyright: ignore[reportPrivateUsage]


def _adapt_json_parameters(parameters: Any) -> Any:
    """Copy only parameter containers containing explicit Json snapshots."""
    if isinstance(parameters, Mapping):
        if not any(isinstance(value, _optional_types.json_type) for value in parameters.values()):
            return parameters
        snapshot = json_snapshot_factory()
        return {
            key: snapshot(value._text) if isinstance(value, _optional_types.json_type) else value
            for key, value in parameters.items()
        }
    if isinstance(parameters, (Sequence, Row)) and any(
        isinstance(value, _optional_types.json_type) for value in parameters
    ):
        snapshot = json_snapshot_factory()
        return tuple(
            snapshot(value._text) if isinstance(value, _optional_types.json_type) else value
            for value in parameters
        )
    return parameters


@dataclass
class _TVPExecutionState:
    present: bool = False
    started: bool = False
    error: BaseException | None = None


def _adapt_tvp_parameters(
    parameters: Any, state: _TVPExecutionState, *, batch: bool = False
) -> Any:
    values = parameters.values() if isinstance(parameters, Mapping) else parameters
    if not isinstance(parameters, (Mapping, Sequence, Row)) or not any(
        isinstance(value, TableValuedParameter) for value in values
    ):
        return parameters
    if batch:
        raise NotSupportedError(
            "Public async TVPs are supported only by execute, not executemany", ""
        )
    state.present = True
    factory = streaming_tvp_factory()
    seen: set[int] = set()

    def adapt(value: Any) -> Any:
        if not isinstance(value, TableValuedParameter):
            return value
        if id(value) in seen:
            raise ValueError("A public TVP cannot be bound more than once in one execution")
        seen.add(id(value))
        json_indices = tuple(
            index for index, (_, sql_type, _, _) in enumerate(value.columns) if sql_type == SQL_JSON
        )
        snapshot = json_snapshot_factory() if json_indices else None
        columns = []
        for _, sql_type, size, scale in value.columns:
            # Public size 0 means MAX; the core's size 0 means length 1.
            native_type = {-1: 12, -10: -9, -4: -3, SQL_JSON: 244}.get(sql_type, sql_type)
            if native_type in (12, -9, -3) and size == 0:
                size = 2147483647
            columns.append((native_type, size, scale))

        def rows() -> Iterator[tuple[Any, ...]]:
            state.started = True
            try:
                for index, row in enumerate(value.rows):
                    copied = list(value._validate_row(row, index))
                    if snapshot is not None:
                        for column in json_indices:
                            if copied[column] is not None:
                                copied[column] = snapshot(copied[column]._text)
                    yield tuple(copied)
            except GeneratorExit:
                raise
            except BaseException as error:
                state.error = error
                raise

        return factory(f"{value.schema}.{value.type_name}", columns, rows())

    if isinstance(parameters, Mapping):
        return {key: adapt(value) for key, value in parameters.items()}
    return tuple(adapt(value) for value in parameters)


def _is_non_mutating_rejection(error: BaseException) -> bool:
    """Return whether py-core guarantees rejection before result-state mutation."""
    if isinstance(error, OperationalError) and str(error.__cause__).startswith(
        "Connection is busy"
    ):
        return True
    return isinstance(error, (TypeError, KeyError)) or (
        isinstance(error, ProgrammingError) and isinstance(error.__cause__, TypeError)
    )


def _reconcile_failed_execution(
    cursor: "_AsyncCursor", error: BaseException, *, source_started: bool = False
) -> None:
    if not source_started and _is_non_mutating_rejection(error):
        return
    cursor._reset_fetch_tracking()  # pyright: ignore[reportPrivateUsage]
    cursor._clear_result_metadata()  # pyright: ignore[reportPrivateUsage]
    try:
        cursor._initialize_result_metadata()  # pyright: ignore[reportPrivateUsage]
    except Exception as error:
        logger.debug("Async execution metadata recovery failed: %s", error)


async def _settle_tvp_cancellation(operation: object) -> None:
    settle = getattr(operation, "_cancel_and_settle", None)
    if not callable(settle):
        raise NotSupportedError("Streaming TVP runtime lacks cancellation settlement", "")
    cleanup = asyncio.ensure_future(settle())
    # A second caller cancellation must not release connection ownership early.
    while not cleanup.done():
        try:
            await asyncio.shield(cleanup)
        except asyncio.CancelledError:
            continue
    if cleanup.cancelled():
        raise OperationalError("Async TVP cancellation settlement was cancelled", "")
    cleanup.result()


async def execute(
    cursor: "_AsyncCursor",
    operation: str,
    *parameters: Any,
    use_prepare: bool = True,
    reset_cursor: bool = True,
) -> "_AsyncCursor":
    """Execute a statement using the py-core async cursor."""
    tvp_state = _TVPExecutionState()
    if len(parameters) == 1 and isinstance(parameters[0], (tuple, list, Row)):
        parameters = tuple(parameters[0])
    if len(parameters) == 1 and isinstance(parameters[0], dict):
        parameters = (_adapt_tvp_parameters(_adapt_json_parameters(parameters[0]), tvp_state),)
    else:
        parameters = _adapt_tvp_parameters(_adapt_json_parameters(parameters), tvp_state)
    json_output = cursor._snapshot_json_output()  # pyright: ignore[reportPrivateUsage]

    logger.debug(
        "AsyncCursor.execute: starting; param_count=%d; use_prepare=%s; reset_cursor=%s",
        len(parameters),
        use_prepare,
        reset_cursor,
    )
    with translate_py_core_exceptions():
        execute_awaitable = _get_py_core_async_cursor(cursor).execute(
            operation,
            *parameters,
            use_prepare=use_prepare,
            reset_cursor=reset_cursor,
        )
    try:
        with translate_py_core_exceptions():
            await execute_awaitable
    except BaseException as error:
        settlement_error: Exception | None = None
        if (
            isinstance(error, asyncio.CancelledError)
            and tvp_state.present
            and tvp_state.error is not error
        ):
            try:
                with translate_py_core_exceptions():
                    await _settle_tvp_cancellation(execute_awaitable)
            except Exception as cleanup_error:
                settlement_error = cleanup_error
                logger.warning("Async TVP cancellation settlement failed: %s", cleanup_error)
        if tvp_state.started or not _is_non_mutating_rejection(error):
            cursor._execution_json_output = json_output  # pyright: ignore[reportPrivateUsage]
        _reconcile_failed_execution(cursor, error, source_started=tvp_state.started)
        if settlement_error is not None:
            raise error from settlement_error
        if tvp_state.error is not None:
            raise tvp_state.error from tvp_state.error.__cause__
        raise
    cursor._execution_json_output = json_output  # pyright: ignore[reportPrivateUsage]
    cursor._reset_fetch_tracking()  # pyright: ignore[reportPrivateUsage]
    cursor._clear_result_metadata()  # pyright: ignore[reportPrivateUsage]
    cursor._initialize_result_metadata()  # pyright: ignore[reportPrivateUsage]
    description = cursor.description
    logger.debug(
        "AsyncCursor.execute: completed; rowcount=%d; column_count=%d; has_result_set=%s",
        cursor.rowcount,
        len(description) if description is not None else 0,
        description is not None,
    )
    return cursor


async def executemany(
    cursor: "_AsyncCursor",
    operation: str,
    seq_of_parameters: Iterable[Sequence[Any] | Mapping[str, Any]],
    *,
    use_prepare: bool = True,
) -> None:
    """Execute parameter rows from a synchronous iterable through py-core.

    Py-core consumes and validates the iterable before dispatch; this is not
    streaming execution. Asynchronous iterables are not supported. Exceptions
    raised by the parameter iterable are propagated unchanged.
    """
    cursor._check_closed()  # pyright: ignore[reportPrivateUsage]
    json_output = cursor._snapshot_json_output()  # pyright: ignore[reportPrivateUsage]
    iteration_error: BaseException | None = None
    tvp_state = _TVPExecutionState()

    def parameter_rows() -> Iterator[Sequence[Any] | Mapping[str, Any]]:
        nonlocal iteration_error
        try:
            iterator = iter(seq_of_parameters)
        except BaseException as error:
            iteration_error = error
            raise
        while True:
            try:
                row = next(iterator)
            except StopIteration:
                return
            except BaseException as error:
                iteration_error = error
                raise
            try:
                row = _adapt_tvp_parameters(row, tvp_state, batch=True)
                row = _adapt_json_parameters(row)
            except BaseException as error:
                iteration_error = error
                raise
            yield row

    logger.debug(
        "AsyncCursor.executemany: starting; use_prepare=%s",
        use_prepare,
    )
    try:
        with translate_py_core_exceptions():
            executemany_awaitable = _get_py_core_async_cursor(cursor).executemany(
                operation,
                parameter_rows(),
                use_prepare=use_prepare,
            )
        try:
            with translate_py_core_exceptions():
                await executemany_awaitable
        except (Exception, asyncio.CancelledError) as error:
            if iteration_error is None:
                if not _is_non_mutating_rejection(error):
                    cursor._execution_json_output = (
                        json_output  # pyright: ignore[reportPrivateUsage]
                    )
                _reconcile_failed_execution(cursor, error)
            raise
    except BaseException:
        if iteration_error is not None:
            raise iteration_error from iteration_error.__cause__
        raise
    cursor._execution_json_output = json_output  # pyright: ignore[reportPrivateUsage]
    cursor._reset_fetch_tracking()  # pyright: ignore[reportPrivateUsage]
    cursor._clear_result_metadata()  # pyright: ignore[reportPrivateUsage]
    cursor._initialize_result_metadata()  # pyright: ignore[reportPrivateUsage]
    logger.debug("AsyncCursor.executemany: completed; rowcount=%d", cursor.rowcount)
