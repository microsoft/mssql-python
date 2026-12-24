"""Preview asynchronous cursor backed directly by mssql-py-core.

Warning:
    Async query execution APIs are under active development and are not intended
    for production use. Their signatures, behavior, error handling, and compatibility
    may change without notice.
"""

import asyncio
from collections.abc import Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from typing import Any, Literal, Optional, TYPE_CHECKING, AsyncIterator
import uuid

from ..exceptions import InterfaceError, NotSupportedError, OperationalError
from ..constants import SQL_SS_JSON
from ..helpers import get_settings
from ..logging import logger
from ..row import Row, _ColumnNames
from . import async_execute, async_fetch
from ._cancellation import settle_cancelled_operation
from ._native import require_json_result_support
from .exception_translator import translate_py_core_exceptions

if TYPE_CHECKING:
    from .._pycore_types import AsyncCoreCursor
    from .async_connection import AsyncConnection


class AsyncCursor:
    """Python wrapper over ``mssql_py_core.PyAsyncCursor``.

    Warning:
        This preview API is under active development and is not intended for production use.
        Its signatures, behavior, error handling, and compatibility may change without notice.
    """

    def __init__(
        self, py_core_async_cursor: "AsyncCoreCursor", connection: "AsyncConnection | None" = None
    ) -> None:
        self._py_core_async_cursor = py_core_async_cursor
        self._connection = connection
        self._closed = False
        self._result_transition_lock = asyncio.Lock()
        self._result_ready = asyncio.Event()
        self._result_ready.set()
        self._result_generation = 0
        self._fetched_row_count = 0
        self._fetch_rowcount: int | None = None
        self._description: list[tuple[Any, ...]] | None = None
        self._column_map: dict[str, int] = {}
        self._column_map_lower: dict[str, int] | None = None
        self._column_names: tuple[str, ...] | None = None
        self._uuid_str_indices: tuple[int, ...] | None = None
        self._json_output: Literal["text", "objects"] = "text"
        self._execution_json_output: Literal["text", "objects"] = "text"
        self._json_decode_indices: tuple[int, ...] = ()

    def _clear_result_metadata(self) -> None:
        self._result_generation += 1
        self._description = None
        self._column_map = {}
        self._column_map_lower = None
        self._column_names = None
        self._uuid_str_indices = None
        self._json_decode_indices = ()

    def _initialize_result_metadata(self) -> None:
        with translate_py_core_exceptions():
            description = self._py_core_async_cursor.description
        if description is None:
            self._clear_result_metadata()
            return

        json_indices: tuple[int, ...] = ()
        if self._execution_json_output == "objects":
            with translate_py_core_exceptions():
                type_ids = self._py_core_async_cursor.native_column_type_ids
            if (
                not isinstance(type_ids, tuple)
                or len(type_ids) != len(description)
                or any(type(type_id) is not int for type_id in type_ids)
            ):
                raise InterfaceError("Invalid native async column type metadata", "")
            # Native JSON uses TDS type 244, not the synchronous ODBC SQL_JSON (-157).
            json_indices = tuple(index for index, type_id in enumerate(type_ids) if type_id == 244)

        settings = get_settings()
        self._description = [
            ((column[0].lower() if settings.lowercase else column[0]), *column[1:])
            for column in description
        ]
        self._column_names = _ColumnNames(column[0] for column in self._description)
        self._column_map = {column[0]: index for index, column in enumerate(self._description)}
        self._column_map_lower = (
            {name.lower(): index for name, index in self._column_map.items()}
            if settings.lowercase
            else None
        )
        self._uuid_str_indices = (
            tuple(index for index, column in enumerate(self._description) if column[1] is uuid.UUID)
            if not settings.native_uuid
            else None
        )
        self._json_decode_indices = json_indices

    def _snapshot_json_output(self) -> Literal["text", "objects"]:
        policy = self._json_output
        if policy == "objects":
            require_json_result_support()
        return policy

    def _reset_fetch_tracking(self) -> None:
        self._fetched_row_count = 0
        self._fetch_rowcount = None

    @asynccontextmanager
    async def _result_transition(self) -> AsyncIterator[None]:
        async with self._result_transition_lock:
            self._result_ready.clear()
            try:
                yield
            finally:
                self._result_ready.set()

    async def _wait_for_result_publication(self) -> None:
        while True:
            await self._result_ready.wait()
            if self._result_ready.is_set():
                return

    def _reconcile_failed_result_operation(self, operation: str, error: BaseException) -> None:
        if isinstance(error, OperationalError) and str(error.__cause__).startswith(
            "Connection is busy"
        ):
            return
        self._reset_fetch_tracking()
        self._clear_result_metadata()
        try:
            self._initialize_result_metadata()
        except Exception as error:
            logger.debug("AsyncCursor.%s: metadata recovery failed: %s", operation, error)

    def _check_closed(self) -> None:
        if self._closed or (self._connection is not None and self._connection.closed):
            message = "Cursor is closed" if self._closed else "Connection is closed"
            with translate_py_core_exceptions():
                raise RuntimeError(message)

    def _record_fetch(self, generation: int, count: int, exhausted: bool) -> None:
        if generation != self._result_generation:
            return
        if count:
            self._fetched_row_count += count
            self._fetch_rowcount = self._fetched_row_count
        elif exhausted and self._fetched_row_count == 0:
            self._fetch_rowcount = 0

    async def execute(
        self,
        operation: str,
        *parameters: Any,
        use_prepare: bool = True,
        reset_cursor: bool = True,
    ) -> "AsyncCursor":
        async with self._result_transition():
            return await async_execute.execute(
                self,
                operation,
                *parameters,
                use_prepare=use_prepare,
                reset_cursor=reset_cursor,
            )

    async def executemany(
        self,
        operation: str,
        seq_of_parameters: Iterable[Sequence[Any] | Mapping[str, Any]],
        *,
        use_prepare: bool = True,
    ) -> None:
        async with self._result_transition():
            await async_execute.executemany(
                self,
                operation,
                seq_of_parameters,
                use_prepare=use_prepare,
            )

    async def fetchone(self) -> Row | None:
        return await async_fetch.fetchone(self)

    async def fetchmany(self, size: Optional[int] = None) -> list[Row]:
        return await async_fetch.fetchmany(self, size)

    async def fetchall(self) -> list[Row]:
        return await async_fetch.fetchall(self)

    async def nextset(self) -> bool:
        """Discard remaining rows and advance to the next statement result.

        Return True for another result, including DML results, or False at
        batch end. Fetch counts are reset rather than carried between results.
        """
        async with self._result_transition():
            with translate_py_core_exceptions():
                nextset_awaitable = self._py_core_async_cursor.nextset()
            try:
                with translate_py_core_exceptions():
                    has_next = await nextset_awaitable
            except (Exception, asyncio.CancelledError) as error:
                if isinstance(error, asyncio.CancelledError):
                    await settle_cancelled_operation(nextset_awaitable, error)
                self._reconcile_failed_result_operation("nextset", error)
                raise
            self._reset_fetch_tracking()
            self._clear_result_metadata()
            if has_next:
                self._initialize_result_metadata()
            return has_next

    async def close(self) -> None:
        """Close this cursor; repeated calls are harmless.

        Successful close clears description and resets rowcount to -1, unlike
        the synchronous cursor, which retains its last metadata and count.
        Rejected close preserves the cursor; accepted but interrupted cleanup
        retires the wrapper without guaranteeing native cleanup has completed.
        """
        logger.debug("AsyncCursor.close: starting")
        async with self._result_transition():
            with translate_py_core_exceptions():
                close_awaitable = self._py_core_async_cursor.close()
            close_accepted = True
            try:
                with translate_py_core_exceptions():
                    await close_awaitable
            except (Exception, asyncio.CancelledError) as error:
                if isinstance(error, OperationalError) and str(error.__cause__).startswith(
                    "Connection is busy"
                ):
                    close_accepted = False
                raise
            finally:
                if close_accepted:
                    self._closed = True
                    self._connection = None
                    self._reset_fetch_tracking()
                    self._clear_result_metadata()
        logger.debug("AsyncCursor.close: completed")

    def setinputsizes(self, sizes: Sequence[int | tuple[int, ...]] | None) -> None:
        if sizes and any(
            (size[0] if isinstance(size, tuple) and size else size) == SQL_SS_JSON for size in sizes
        ):
            raise NotSupportedError(
                "Native JSON input sizes are not supported by async execution", ""
            )
        with translate_py_core_exceptions():
            self._py_core_async_cursor.setinputsizes(sizes)

    @property
    def json_output(self) -> Literal["text", "objects"]:
        """Native JSON results as text (default) or decoded dict/list values.

        The policy is captured for each execute/executemany and all its result
        sets. Ordinary text columns and SQL NULL are unchanged. Object decoding
        has the same precision and duplicate-key behavior as json.loads.
        """
        return self._json_output

    @json_output.setter
    def json_output(self, value: Literal["text", "objects"]) -> None:
        if value not in ("text", "objects"):
            raise ValueError("json_output must be 'text' or 'objects'")
        self._json_output = value

    @property
    def closed(self) -> bool:
        """Whether the wrapper is retired or its parent connection is closed.

        This does not indicate completion of native cleanup or an in-flight
        close operation. A rejected close leaves this value unchanged.
        """
        return self._closed or (self._connection is not None and self._connection.closed)

    @property
    def timeout(self) -> int:
        with translate_py_core_exceptions():
            return self._py_core_async_cursor.timeout

    @property
    def description(self) -> list[tuple[Any, ...]] | None:
        """Seven-item column descriptors, or None when no row result is published."""
        return self._description

    @property
    def rowcount(self) -> int:
        """Fetched rows for the current SELECT, or the native affected-row count.

        SELECT counts start at -1 and accumulate as rows are fetched; fetching
        an empty result sets the count to zero. Unlike the synchronous cursor,
        nextset() does not retain fetched counts from the previous result.
        """
        if self._fetch_rowcount is not None:
            return self._fetch_rowcount
        with translate_py_core_exceptions():
            return self._py_core_async_cursor.rowcount

    @property
    def arraysize(self) -> int:
        with translate_py_core_exceptions():
            return self._py_core_async_cursor.arraysize

    @arraysize.setter
    def arraysize(self, value: int) -> None:
        with translate_py_core_exceptions():
            self._py_core_async_cursor.arraysize = value


# Original internal name, kept so existing imports bind the same class.
_AsyncCursor = AsyncCursor
