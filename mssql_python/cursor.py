"""
Copyright (c) Microsoft Corporation.
Licensed under the MIT license.
This module contains the Cursor class, which represents a database cursor.
Resource Management:
- Cursors are tracked by their parent connection.
- Closing the connection will automatically close all open cursors.
- Do not use a cursor after it is closed, or after its parent connection is closed.
- Use close() to release resources held by the cursor as soon as it is no longer needed.
"""

# pylint: disable=too-many-lines  # Large file due to comprehensive DB-API 2.0 implementation

from __future__ import annotations

import decimal
import logging
import uuid
import codecs
import datetime
import warnings
import threading
import weakref
from collections import deque
from collections.abc import Callable
from types import FrameType, GeneratorType
from importlib import import_module
from typing import List, Mapping, Union, Any, Optional, Tuple, Sequence, TYPE_CHECKING, Iterable
from typing import ClassVar, Generator, Iterator, Literal, Protocol, cast
from mssql_python.constants import ConstantsDDBC as ddbc_sql_const, SQLTypes
from mssql_python.helpers import check_error, connstr_to_pycore_params
from mssql_python.logging import logger
from mssql_python import ddbc_bindings
from mssql_python import retry
from mssql_python.exceptions import (
    Error,
    InterfaceError,
    NotSupportedError,
    ProgrammingError,
    OperationalError,
    DatabaseError,
    DataError,
)
from mssql_python.row import Row, OutputConverter, _ColumnNames
from mssql_python import _optional_types
from mssql_python.table_valued_parameter import TableValuedParameter
from mssql_python.perf_timer import perf_phase
from mssql_python import get_settings
from mssql_python.odbc_provider import ProviderManager, PROVIDER_MSSQL_ODBC
from mssql_python._query_operation import (
    QueryOperation,
    QuerySlot,
    _discard_connection,
    cursor_operation,
    uncancellable_cursor_operation,
)
from mssql_python.parameter_helper import (
    detect_and_convert_parameters,
    parse_pyformat_params,
    convert_pyformat_to_qmark,
)

if TYPE_CHECKING:
    import pyarrow
    from mssql_python._ddbc_types import ColumnMetadata, EncodingSettings, ProcedureResult
    from mssql_python._pycore_types import (
        BulkCopyResult,
        CoreContext,
        CoreConnection,
        CoreCursor,
        PyCoreModule,
    )
    from mssql_python.connection import Connection

    class _ArrowModule(Protocol):
        RecordBatch: type[pyarrow.RecordBatch]
        RecordBatchReader: type[pyarrow.RecordBatchReader]
        Table: type[pyarrow.Table]
        ArrowInvalid: type[Exception]

else:
    pyarrow = None

# Constants for string handling
MAX_INLINE_CHAR: int = (
    4000  # NVARCHAR/VARCHAR inline limit; this triggers NVARCHAR(MAX)/VARCHAR(MAX) + DAE
)
MAX_INLINE_BINARY: int = 8000
SMALLMONEY_MIN: decimal.Decimal = decimal.Decimal("-214748.3648")
SMALLMONEY_MAX: decimal.Decimal = decimal.Decimal("214748.3647")
MONEY_MIN: decimal.Decimal = decimal.Decimal("-922337203685477.5808")
MONEY_MAX: decimal.Decimal = decimal.Decimal("922337203685477.5807")
# Bound each native fetch allocation; Arrow initially reserves 42 bytes per variable-width row.
MAX_NATIVE_ROW_COUNT: int = 1_000_000
MAX_NATIVE_PARAMETER_SIZE: int = 256 * 1024 * 1024

# Enable only with an exact published runtime pin qualified for both BulkCopyJson
# and fail-fast source handling. The current 0.5.0 pin predates that contract.
_BULKCOPY_JSON_RUNTIME_QUALIFIED = False


def _encoded_length_exceeds(value: str, encoding: str, limit: int) -> bool:
    encoder = codecs.getincrementalencoder(encoding)(errors="strict")
    total = 0
    chunk_size = 4096
    value_length = str.__len__(value)
    for offset in range(0, value_length, chunk_size):
        end = min(offset + chunk_size, value_length)
        chunk = str.__getitem__(value, slice(offset, end))
        total += len(encoder.encode(chunk, final=end == value_length))
        if total > limit:
            return True
    if value_length == 0:
        total += len(encoder.encode("", final=True))
    return total > limit


def _utf16_length_exceeds(value: str, limit: int) -> bool:
    bounded_value = str.__getitem__(value, slice(0, limit + 1))
    return len(str.encode(bounded_value, "utf-16-le")) // 2 > limit


def _binary_length(value: bytes | bytearray) -> int:
    return bytes.__len__(value) if isinstance(value, bytes) else bytearray.__len__(value)


# SQL BIGINT is a signed 64-bit integer. Ints outside this range have no BIGINT
# encoding and must be rejected at detect time on both paths (see _map_sql_type).
BIGINT_MIN: int = -(2**63)
BIGINT_MAX: int = 2**63 - 1
ODBC3_TEMPORAL_SQL_TYPES = {
    ddbc_sql_const.SQL_DATE.value: ddbc_sql_const.SQL_TYPE_DATE.value,
    ddbc_sql_const.SQL_TIME.value: ddbc_sql_const.SQL_TYPE_TIME.value,
    ddbc_sql_const.SQL_TIMESTAMP.value: ddbc_sql_const.SQL_TYPE_TIMESTAMP.value,
}
_SQL_HANDLE_STMT = ddbc_sql_const.SQL_HANDLE_STMT.value
_SQL_NO_DATA = ddbc_sql_const.SQL_NO_DATA.value
_CONVERTER_ROW_BUILDER = ddbc_bindings._ConverterRowBuilder(Row, ddbc_bindings)


def _native_converter_row() -> bool:
    return _CONVERTER_ROW_BUILDER.matches(Row)


_Description = list[tuple[str, type, int | None, int | None, int | None, int | None, bool | None]]


def _string_only_output_converter(converter: OutputConverter) -> OutputConverter:
    """Gate fallback conversion on the fetched value, not its column metadata."""

    def convert(value: Any) -> Any:
        if isinstance(value, (str, bytes)):
            return converter(value)
        return value

    return convert


def _normalize_time_param(value: object, c_type: int) -> str | None:
    """Convert a datetime.time to its isoformat string when bound via text C-types.

    Returns the isoformat string if conversion applies, otherwise *None*.
    """
    if isinstance(value, datetime.time) and c_type in (
        ddbc_sql_const.SQL_C_CHAR.value,
        ddbc_sql_const.SQL_C_WCHAR.value,
    ):
        return value.isoformat(timespec="microseconds")
    return None


def _quote_procedure_name(procname: str) -> str:
    """Bracket-quote a 1-3 part procedure name, accepting already bracketed parts.

    Unquoted parts split on ".". A part starting with "[" runs to its closing "]"
    ("]]" escapes "]"), so it may contain ".". Malformed brackets raise ValueError.
    """
    shape = "procname must be a procedure, schema.procedure or database.schema.procedure"
    parts: list[str] = []
    index = 0
    while True:
        if procname.startswith("[", index):
            chunks = []
            start = index + 1
            while True:
                close = procname.find("]", start)
                if close < 0:
                    raise ValueError("procname has an unterminated [bracketed] part")
                if procname.startswith("]", close + 1):
                    chunks.append(procname[start : close + 1])
                    start = close + 2
                    continue
                chunks.append(procname[start:close])
                index = close + 1
                break
            part = "".join(chunks)
            if index < len(procname) and procname[index] != ".":
                raise ValueError("procname has characters after a closing ]")
        else:
            end = procname.find(".", index)
            end = len(procname) if end < 0 else end
            part = procname[index:end]
            index = end
        if not part:
            raise ValueError(shape)
        parts.append(part)
        if index == len(procname):
            break
        index += 1  # skip "."
        if index == len(procname):
            raise ValueError(shape)
    if len(parts) > 3:
        raise ValueError(shape)
    return ".".join("[" + part.replace("]", "]]") + "]" for part in parts)


def _format_numeric_batch_parameter(value: Any, row_index: int, column_index: int) -> str:
    if isinstance(value, decimal.Decimal):
        return format(value, "f")

    formatted = ""
    conversion_failed = False
    try:
        formatted = format(decimal.Decimal(str(value)), "f")
    except Exception:  # pylint: disable=broad-exception-caught
        # User-defined str() can raise value-bearing exceptions of any type.
        conversion_failed = True
    if conversion_failed:
        # Raise outside the handler so neither context nor message exposes values.
        raise ValueError(
            f"Failed to convert parameter to Decimal at row "
            f"{row_index}, column {column_index} (value type: {type(value).__name__})"
        ) from None
    return formatted


class _ArrowBatchIterator:
    """Serialize generator advancement with close, including delegated Arrow reads."""

    def __init__(
        self,
        generator: Generator[pyarrow.RecordBatch, None, None],
        state: ddbc_bindings._ArrowReaderState,
        cleanup: Callable[[], None],
    ) -> None:
        self._generator = cast("GeneratorType[pyarrow.RecordBatch, None, None]", generator)
        self._state = state
        self._cleanup = cleanup
        self._lock = threading.RLock()

    def __iter__(self) -> _ArrowBatchIterator:
        return self

    def __next__(self) -> pyarrow.RecordBatch:
        with self._lock:
            try:
                return next(self._generator)
            finally:
                if self._state.closed:
                    self.close()

    @property
    def gi_frame(self) -> FrameType | None:
        return self._generator.gi_frame

    def close(self) -> bool:
        with self._lock:
            if self._generator.gi_running:
                # A signal handler on the reading thread must let __next__ unwind.
                return False
            self._generator.close()
            # Closing a generator that has never been advanced skips its finally.
            self._cleanup()
            return True


class _ArrowReader:
    """RecordBatchReader-compatible wrapper that makes ``close()`` actually
    release server-side resources.

    ``pyarrow.RecordBatchReader.from_batches(...)`` returns a reader whose
    ``close()`` only releases the internal ArrowArrayStream — it does **not**
    propagate into the underlying Python generator and does **not** stop the
    server-side ODBC cursor.  This wrapper closes that gap.

    Interoperability: this class exposes ``__arrow_c_stream__`` (Arrow
    PyCapsule Protocol, pyarrow >= 14), so Arrow-aware consumers
    (``pyarrow.RecordBatchReader.from_stream``, ``polars.from_arrow``,
    ``duckdb.from_arrow``, etc.) can accept it directly without any
    ``isinstance(x, pyarrow.RecordBatchReader)`` check.  Subclassing
    ``pyarrow.RecordBatchReader`` (a Cython extension type) isn't a viable
    alternative because its ``from_batches`` factory returns the base class
    regardless of the subclass, ``__class__`` reassignment is rejected on
    Cython types, and instances cannot hold arbitrary Python attributes —
    so a subclass could not carry the cursor/generator refs this wrapper
    needs for cancellation semantics.

    Design (optimized):
      * The Python generator backing the reader carries its own ``try/finally``
        block — so server-side cleanup runs symmetrically whether the user
        exhausts the reader, calls ``close()`` mid-iteration, exits a ``with``
        block, or just lets the reader be garbage-collected.  ``close()``
        first requests shutdown, cancelling only an active native fetch.
        Iterator advancement and generator close share a lock, including
        when consumption bypasses this wrapper through an Arrow C stream.
      * An in-flight ``SQLCancel`` completes before fetch diagnostics or
        cleanup can run. ``SQLCancel`` is
        the single ODBC entry point (with the diag-record functions) that the
        spec marks as safe to call from a different thread than the one
        owning the statement.
      * Cancellation/error diagnostics are drained before closing the cursor.
        Natural exhaustion uses the native fetch's captured diagnostics; a
        drain after close picks up anything ``SQL_CLOSE`` itself emits.
      * Cached ``pyarrow.ArrowInvalid`` avoids per-read imports on the
        post-close error path.
      * ``__del__`` is guarded against interpreter finalization.
      * The public method surface is *delegated* to the inner pyarrow reader
        via ``__getattr__`` rather than hand-enumerated: any method pyarrow
        provides (``read_all``, ``read_pandas``, ``cast``, ``schema``,
        ``read_next_batch``, and anything added by future pyarrow
        versions) transparently forwards.  Only the methods the wrapper
        genuinely intercepts stay explicit: ``close``, ``closed``,
        ``__arrow_c_stream__``, ``__iter__``/``__next__``,
        ``__enter__``/``__exit__``, ``__del__``.

    The parent ``Cursor`` is **not** closed; it remains fully usable.
    """

    __slots__ = (
        "_cursor",
        "_inner",
        "_generator",
        "_closed",
        "_arrow_invalid",
        "_close_requested",
    )

    def __init__(
        self,
        cursor: "Cursor",
        inner: "pyarrow.RecordBatchReader",
        generator: _ArrowBatchIterator,
        arrow_invalid_exc: type[Exception],
        close_requested: ddbc_bindings._ArrowReaderState,
    ) -> None:
        self._cursor: Cursor | None = cursor
        self._inner: pyarrow.RecordBatchReader | None = inner
        self._generator: _ArrowBatchIterator | None = generator
        self._closed = False
        self._close_requested = close_requested
        # Cache the exception class so post-close reads in a hot loop don't
        # re-import pyarrow.
        self._arrow_invalid = arrow_invalid_exc

    # ── Public surface mirroring pyarrow.RecordBatchReader ────────────────

    @property
    def closed(self) -> bool:
        """True once ``close()`` has been called."""
        return self._closed

    def __getattr__(self, name: str) -> Any:
        """Delegate any attribute we don't explicitly define to the inner
        ``pyarrow.RecordBatchReader``.

        Rationale: enumerating pyarrow's surface by hand was fragile —
        methods like ``read_all()``, ``read_pandas()``, and ``cast()`` were
        silently missing, breaking existing user code on upgrade, and every
        future addition to ``RecordBatchReader`` would repeat the same
        regression.  ``__getattr__`` is only invoked when normal attribute
        lookup fails, so our explicit overrides (``close``, ``closed``,
        ``__arrow_c_stream__``, iteration and context-manager protocols)
        always win; everything else falls through to the wrapped reader.

        Private / dunder names (leading ``_``) are refused so that a
        partially-constructed instance during ``__del__`` cannot recurse
        forever trying to resolve its own slot names via ``self._inner``.

        Post-close access raises ``pyarrow.ArrowInvalid`` to match the
        behaviour of the explicit ``__next__`` / ``__arrow_c_stream__``
        methods — a reader that has been marked closed must not delegate
        even if a retry-pending state still holds ``self._inner``.
        """
        if name.startswith("_"):
            raise AttributeError(name)
        inner = self._inner
        if self._closed:
            raise self._arrow_invalid("Reader is closed")
        return getattr(inner, name)

    def __arrow_c_stream__(self, requested_schema: object = None) -> object:
        """Arrow PyCapsule Protocol — export as an Arrow C stream.

        Implements the Arrow PyCapsule Protocol for streams (pyarrow >= 14),
        so this wrapper can be consumed by any Arrow-compatible library
        (``pyarrow.RecordBatchReader.from_stream``, ``polars.from_arrow``,
        ``duckdb.from_arrow``, ``pandas.api.interchange.from_dataframe`` for
        streams, etc.) without an ``isinstance(x, pa.RecordBatchReader)``
        check.  See
        https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html

        Note: once the capsule has been consumed by the caller, the
        underlying pyarrow reader's internal C stream is transferred out;
        further calls to ``read_next_batch()`` on this wrapper will fail
        with ``ArrowInvalid``.  That mirrors pyarrow's own semantics.
        """
        inner = self._inner
        if self._closed:
            raise self._arrow_invalid("Reader is closed")
        # Delegate to the inner pyarrow reader.  pyarrow >= 14 exposes
        # ``__arrow_c_stream__`` directly on ``RecordBatchReader``; older
        # versions do not implement the protocol.  Fail explicitly rather
        # than silently returning something invalid.
        inner_export = getattr(inner, "__arrow_c_stream__", None)
        if inner_export is None:
            raise self._arrow_invalid(
                "Arrow PyCapsule Protocol requires pyarrow>=14; "
                "the installed pyarrow version does not expose "
                "RecordBatchReader.__arrow_c_stream__."
            )
        return inner_export(requested_schema)

    def __iter__(self) -> _ArrowReader:
        return self

    def __next__(self) -> pyarrow.RecordBatch:
        inner = self._inner
        if self._closed or inner is None:
            raise self._arrow_invalid("Reader is closed")
        return inner.read_next_batch()

    def __enter__(self) -> _ArrowReader:
        if self._closed:
            raise self._arrow_invalid("Reader is closed")
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> Literal[False]:
        self.close()
        return False

    def __del__(self) -> None:
        # Best-effort cleanup if the user never called close() (or a previous
        # close() attempt failed to release the generator and left cleanup
        # incomplete) and the reader is being garbage-collected.  Skip during
        # interpreter shutdown — the module globals (pyarrow, ddbc_bindings)
        # may already be torn down, and touching native code at that point is
        # unsafe.
        try:
            import sys as _sys

            if _sys.is_finalizing():
                return
            # Retry whenever the generator is still referenced — covers both
            # "user never called close()" and "earlier close() raised before
            # the generator was released".
            if getattr(self, "_generator", None) is not None:
                self.close()
        except Exception:  # pylint: disable=broad-exception-caught
            pass

    # ── Close implementation ──────────────────────────────────────────────

    def close(self) -> None:
        """Synchronously stop fetching, release the server-side cursor, and
        reset bookkeeping for the reader's original result. A reentrant close
        on the reading thread defers cleanup until advancement unwinds.
        Idempotent **and retry-safe**:
        if a previous call raised before the generator was released (for
        example because another thread was still executing it and
        ``generator.close()`` raised ``ValueError: generator already
        executing``), subsequent calls will pick up where the failed call
        left off rather than silently no-op'ing.

        Most of the actual cleanup work lives in the generator's ``finally``
        clause (see ``Cursor.arrow_reader``); this method just unblocks any
        in-flight fetch and closes the generator, which triggers that
        ``finally`` block. If a sibling cursor owns the connection, raises
        ``ProgrammingError`` and retains pending cleanup for a later retry.
        """
        # Fast path: cleanup already completed on a previous call.  We use
        # the *generator* reference — not ``_closed`` — as the completion
        # marker, because ``_closed`` is flipped early (so racing reads
        # raise) and must not by itself disable retry of failed cleanup.
        if self._generator is None and self._cursor is None:
            self._closed = True
            return

        # Mark closed first so any racing read raises immediately, even if
        # the cleanup steps below fail and we end up retried later.
        self._closed = True
        try:
            self._close_requested.request_close()
        except Exception as e:  # pylint: disable=broad-exception-caught
            logger.warning("arrow_reader.close: SQLCancel raised: %s", e)

        # Wait for any iterator advancement before closing the generator. The
        # native close request interrupts a blocked fetch without taking this lock.
        # Closing raises GeneratorExit inside the generator, which
        # runs the try/finally cleanup block (SQLFreeStmt + diag drain +
        # cursor bookkeeping reset).  If close() raises and the generator is
        # still alive (e.g. another thread is currently executing it), keep
        # the reference so a subsequent close() / __del__ can retry; only
        # drop refs once the generator is actually dead.
        gen = self._generator
        if gen is not None:
            try:
                if gen.close() is False:
                    self._cursor = None
                    self._inner = None
                    return
            except ProgrammingError:
                # Admission can fail after generator finalization. The iterator
                # still owns the cleanup callback, so retain it for a retry.
                raise
            except Exception as e:  # pylint: disable=broad-exception-caught
                logger.debug("arrow_reader.close: generator.close raised: %s", e)
                if getattr(gen, "gi_frame", None) is not None:
                    # Generator still alive — leave _generator (and _cursor,
                    # so the next retry can re-issue SQLCancel) intact.
                    return
            self._generator = None

        # Drop strong refs so the wrapper does not extend the lifetime of
        # the parent Cursor or the inner pyarrow reader.
        self._cursor = None
        self._inner = None


# pylint: disable=too-many-instance-attributes,too-many-public-methods
class Cursor:
    """
    Represents a database cursor, which is used to manage the context of a fetch operation.

    Attributes:
        connection: Database connection object.
        description: Sequence of 7-item sequences describing one result column.
        rowcount: Number of rows produced or affected by the last execute operation.
        arraysize: Number of rows to fetch at a time with fetchmany().
        rownumber: Track the current row index in the result set.

    Methods:
        __init__(connection_str) -> None.
        callproc(procname, parameters=None) ->
            Modified copy of the input sequence with output parameters.
        close() -> None.
        execute(operation, parameters=None) -> Cursor.
        executemany(operation, seq_of_parameters) -> None.
        fetchone() -> Single sequence or None if no more data is available.
        fetchmany(size=None) -> Sequence of sequences (e.g. list of tuples).
        fetchall() -> Sequence of sequences (e.g. list of tuples).
        nextset() -> True if there is another result set, None otherwise.
        next() -> Fetch the next row from the cursor.
        setinputsizes(sizes) -> None.
        setoutputsize(size, column=None) -> None.
    """

    # TODO(jathakkar): Thread safety considerations
    # The cursor class contains methods that are not thread-safe due to:
    #  1. Methods that mutate cursor state (_reset_cursor, self.description, etc.)
    #  2. Methods that call ODBC functions with shared handles (self.hstmt)
    #
    # These methods should be properly synchronized or redesigned when implementing
    # async functionality to prevent race conditions and data corruption.
    # Consider using locks, redesigning for immutability, or ensuring
    # cursor objects are never shared across threads.

    def __init__(
        self,
        connection: "Connection",
        timeout: int = 0,
        retry_policy: Optional[retry.RetryPolicy] = None,
    ) -> None:
        """
        Initialize the cursor with a database connection.

        Args:
            connection: Database connection object.
            timeout: Query timeout in seconds
            retry_policy: Policy for retrying a statement that ``execute()`` runs on this cursor
                when it fails with a transient SQLSTATE while the connection is in autocommit
                mode. None (default) makes a single attempt, exactly as before. The policy is
                never inherited from the connection; pass it here or per call to ``execute()``.
                See ``Cursor.execute`` for what a statement retry does and does not guarantee.

        Raises:
            TypeError: If ``retry_policy`` is neither None nor a ``RetryPolicy``.
        """
        # Establish the close() invariant *first*, before any statement that
        # can raise (notably ``_initialize_cursor`` below).  Setting
        # ``closed=False`` (not True) up front means that if ``__init__``
        # fails partway — even after ``hstmt`` was allocated — a subsequent
        # ``close()`` / ``__del__`` will still see a consistent view and
        # correctly release whatever was allocated.  Pairing it with
        # ``hstmt=None`` keeps ``close()`` safe when allocation fails before
        # an HSTMT exists.
        self.closed: bool = False
        self.hstmt: ddbc_bindings.SqlHandle | None = None
        self._query_slot = QuerySlot()
        self._skipped_rowcounts: list[int | None] | None = None

        self._connection: "Connection" = connection  # Store as private attribute
        self._timeout: int = timeout
        self._executing = False
        self._inputsizes: list[tuple[int, int, int, int] | None] | None = None
        self._json_output: Literal["text", "objects"] = "text"
        self._execution_json_output: Literal["text", "objects"] = "text"
        self._json_decode_indices: tuple[int, ...] = ()
        self._procedure_results: deque[ProcedureResult] | None = None
        self._procedure_rows: deque[list[Any]] | None = None
        # Check the retry policy type before the statement handle is allocated, so a wrong value
        # fails fast with nothing to release. Explicit only: a policy passed to connect() stays
        # on the connection and is never picked up here.
        if retry_policy is not None and not isinstance(retry_policy, retry.RetryPolicy):
            raise TypeError(
                "retry_policy must be a RetryPolicy instance or None, "
                f"got {type(retry_policy).__name__}"
            )
        self._retry_policy: Optional[retry.RetryPolicy] = retry_policy
        # Held by an execute() that can retry, and released by cancel() to end a statement retry
        # delay early. Each such execute() makes a fresh one, so releasing the lock of one
        # execute() never ends the delay of another.
        self._retry_wake: Optional[threading.Lock] = None
        # self.connection.autocommit = False
        self._initialize_cursor()
        self.description: _Description | None = None
        self.rowcount: int = -1
        self.arraysize = 1
        self.buffer_length: int = 1024  # Default buffer length for string data
        self._result_set_empty: bool = False  # Add this initialization
        self.last_executed_stmt: str = ""  # Stores the last statement executed by this cursor
        self.is_stmt_prepared: List[bool] = [
            False
        ]  # Indicates if last_executed_stmt was prepared by ddbc shim.
        # Is a list instead of a bool coz bools in Python are immutable.
        # Hence, we can't pass around bools by reference & modify them.
        # Therefore, it must be a list with exactly one bool element.

        self._rownumber = -1  # DB-API extension: last returned row index, -1 before first

        # Column-name -> index map for the current result set. For catalog/metadata
        # result sets this also carries lowercase and friendly aliases (see
        # _prepare_metadata_result_set).
        self._cached_column_map: dict[str, int] | None = None
        self._cached_column_map_lower: dict[str, int] | None = None
        self._cached_converter_map: Sequence[OutputConverter | None] | None = None
        self._cached_converters_generation = self._connection._converters_generation
        # Canonical, order-preserving column names snapshotted once per result set
        # and handed to each Row so mapping views never read the live cursor.description
        # (which changes when the cursor is reused for another query). _result_columns_src
        # tracks the self.description identity the snapshot was built from, so a new
        # result set rebuilds it exactly once.
        self._cached_result_columns: tuple[str, ...] | None = None
        self._result_columns_src: _Description | None = None
        # Raw ODBC SQL type codes (from SQLDescribeCol) per column, parallel to
        # self.description. Kept so output-converter dispatch can key on the integer
        # ODBC SQL type code (pyodbc-compatible), not just the mapped Python type. See #684.
        self._column_sql_types: list[int] | None = None
        self._uuid_str_indices: tuple[int, ...] | None = None
        # Cache the effective native_uuid setting for this cursor's connection.
        # Resolution order: connection._native_uuid (if not None) → module-level setting.
        self._conn_native_uuid = getattr(self.connection, "_native_uuid", None)
        self._next_row_index = 0  # internal: index of the next row the driver will return (0-based)
        self._has_result_set = False  # Track if we have an active result set
        self._refresh_decoding_cache()
        self._skip_increment_for_next_fetch = (
            False  # Track if we need to skip incrementing the row index
        )
        self.messages: List[Tuple[str, str]] = []  # Store diagnostic messages

    @property
    def skipped_rowcounts(self) -> tuple[int | None, ...]:
        """Counts consumed by the latest execute; None means an unavailable count.

        This is an ordered prefix of ODBC completions, not a per-statement
        summary. Fetching and nextset() do not change it.
        """
        counts = self._skipped_rowcounts
        return () if counts is None else tuple(counts)

    @property
    def json_output(self) -> Literal["text", "objects"]:
        """JSON result/output-parameter representation, captured for each execution.

        Registered converters (including str and SQL_WVARCHAR fallbacks) take
        precedence for result columns only. Object decoding uses json.loads and
        is not lossless for arbitrary numbers; use text mode to preserve numeric text.
        """
        return self._json_output

    @json_output.setter
    def json_output(self, value: Literal["text", "objects"]) -> None:
        if not isinstance(value, str) or value not in ("text", "objects"):
            raise ValueError("json_output must be 'text' or 'objects'")
        self._json_output = value

    @staticmethod
    def _require_json_provider() -> None:
        if ProviderManager.effective() != "msodbcsql18":
            raise NotSupportedError("Native JSON requires a JSON-capable msodbcsql18 provider", "")

    def _is_unicode_string(self, param: str) -> bool:
        """
        Check if a string contains non-ASCII characters.

        Args:
            param: The string to check.

        Returns:
            True if the string contains non-ASCII characters, False otherwise.
        """
        return not param.isascii()

    def _parse_date(self, param: str) -> Optional[datetime.date]:
        """
        Attempt to parse a string as a date.

        Args:
            param: The string to parse.

        Returns:
            A datetime.date object if parsing is successful, else None.
        """
        formats = ["%Y-%m-%d"]
        for fmt in formats:
            try:
                return datetime.datetime.strptime(param, fmt).date()
            except ValueError:
                continue
        return None

    def _parse_datetime(self, param: str) -> Optional[datetime.datetime]:
        """
        Attempt to parse a string as a datetime, smalldatetime, datetime2, timestamp.

        Args:
            param: The string to parse.

        Returns:
            A datetime.datetime object if parsing is successful, else None.
        """
        formats = [
            "%Y-%m-%dT%H:%M:%S.%f",  # ISO 8601 datetime with fractional seconds
            "%Y-%m-%dT%H:%M:%S",  # ISO 8601 datetime
            "%Y-%m-%d %H:%M:%S.%f",  # Datetime with fractional seconds
            "%Y-%m-%d %H:%M:%S",  # Datetime without fractional seconds
        ]
        for fmt in formats:
            try:
                return datetime.datetime.strptime(param, fmt)  # Valid datetime
            except ValueError:
                continue  # Try next format

        return None  # If all formats fail, return None

    def _parse_time(self, param: str) -> Optional[datetime.time]:
        """
        Attempt to parse a string as a time.

        Args:
            param: The string to parse.

        Returns:
            A datetime.time object if parsing is successful, else None.
        """
        formats = [
            "%H:%M:%S",  # Time only
            "%H:%M:%S.%f",  # Time with fractional seconds
        ]
        for fmt in formats:
            try:
                return datetime.datetime.strptime(param, fmt).time()
            except ValueError:
                continue
        return None

    def _get_numeric_data(self, param: decimal.Decimal) -> ddbc_bindings.NumericData:
        """
        Get the data for a numeric parameter.

        Args:
            param: The numeric parameter.

        Returns:
            numeric_data: A NumericData struct containing
            the numeric data.
        """
        decimal_as_tuple = param.as_tuple()
        digits_tuple = decimal_as_tuple.digits
        num_digits = len(digits_tuple)
        exponent = decimal_as_tuple.exponent

        # NaN / sNaN / Infinity report a string exponent ('n', 'N', 'F') instead of an
        # int. There is no SQL NUMERIC encoding for them, so refuse here rather than
        # falling through to precision=38 and letting the digit packing below emit a
        # silent zero. The native detection path raises ValueError for the same input.
        if isinstance(exponent, str):
            raise ValueError("Cannot bind non-finite Decimal (NaN/Infinity) as SQL NUMERIC")

        # Calculate the SQL precision & scale
        #   precision = no. of significant digits
        #   scale     = no. digits after decimal point
        if exponent >= 0:
            # digits=314, exp=2 ---> '31400' --> precision=5, scale=0
            precision = num_digits + exponent
            scale = 0
        elif (-1 * exponent) <= num_digits:
            # digits=3140, exp=-3 ---> '3.140' --> precision=4, scale=3
            precision = num_digits
            scale = exponent * -1
        else:
            # digits=3140, exp=-5 ---> '0.03140' --> precision=5, scale=5
            # TODO: double check the precision calculation here with SQL documentation
            precision = exponent * -1
            scale = exponent * -1

        if precision > 38:
            raise ValueError(
                "Precision of the numeric value is too high - "
                + str(param)
                + ". Should be less than or equal to 38"
            )
        Numeric_Data = ddbc_bindings.NumericData
        numeric_data = Numeric_Data()
        numeric_data.scale = scale
        numeric_data.precision = precision
        numeric_data.sign = 1 if decimal_as_tuple.sign == 0 else 0
        # strip decimal point from param & convert the significant digits to integer
        # Ex: 12.34 ---> 1234
        int_str = "".join(str(d) for d in digits_tuple)
        if exponent > 0:
            int_str = int_str + ("0" * exponent)
        elif exponent < 0:
            if -exponent > num_digits:
                int_str = ("0" * (-exponent - num_digits)) + int_str

        if int_str == "":
            int_str = "0"

        # Convert decimal base-10 string to python int, then to 16 little-endian bytes
        big_int = int(int_str)
        byte_array = bytearray(16)  # SQL_MAX_NUMERIC_LEN
        for i in range(16):
            byte_array[i] = big_int & 0xFF
            big_int >>= 8
            if big_int == 0:
                break

        numeric_data.val = bytes(byte_array)
        return numeric_data

    def _get_encoding_settings(self) -> EncodingSettings:
        """
        Get the encoding settings from the connection.

        Returns:
            dict: A dictionary with 'encoding' and 'ctype' keys, or default settings if not available

        Raises:
            OperationalError, DatabaseError: If there are unexpected database connection issues
            that indicate a broken connection state. These should not be silently ignored
            as they can lead to data corruption or inconsistent behavior.
        """
        if hasattr(self._connection, "getencoding"):
            try:
                return self._connection.getencoding()
            except (OperationalError, DatabaseError) as db_error:
                # Log the error for debugging but re-raise for fail-fast behavior
                # Silently returning defaults can lead to data corruption and hard-to-debug issues
                logger.error(
                    "Failed to get encoding settings from connection due to database error: %s. "
                    "This indicates a broken connection state that should not be ignored.",
                    db_error,
                )
                # Re-raise to fail fast - users should know their connection is broken
                raise
            except Exception as unexpected_error:
                # Handle other unexpected errors (connection closed, programming errors, etc.)
                logger.error("Unexpected error getting encoding settings: %s", unexpected_error)
                # Re-raise unexpected errors as well
                raise

        # Return default encoding settings if getencoding is not available
        # This is the only case where defaults are appropriate (method doesn't exist)
        return {"encoding": "utf-16le", "ctype": ddbc_sql_const.SQL_WCHAR.value}

    def _refresh_decoding_cache(self) -> None:
        """Read decoding settings only when the connection configuration changes."""
        generation = self._connection._decoding_generation
        char_decoding = self._get_decoding_settings(ddbc_sql_const.SQL_CHAR.value)
        wchar_encoding = self._get_decoding_settings(ddbc_sql_const.SQL_WCHAR.value).get(
            "encoding", "utf-16le"
        )
        self._cached_char_encoding = char_decoding.get("encoding", "utf-16le")
        self._cached_char_ctype = char_decoding.get("ctype", ddbc_sql_const.SQL_WCHAR.value)
        self._cached_wchar_encoding = wchar_encoding
        self._cached_decoding_generation = generation

    def _get_decoding_settings(self, sql_type: int) -> EncodingSettings:
        """
        Get decoding settings for a specific SQL type.

        Args:
            sql_type: SQL type constant (SQL_CHAR, SQL_WCHAR, etc.)

        Returns:
            Dictionary containing the decoding settings.

        Raises:
            OperationalError, DatabaseError: If there are unexpected database connection issues
            that indicate a broken connection state. These should not be silently ignored
            as they can lead to data corruption or inconsistent behavior.
        """
        try:
            # Get decoding settings from connection for this SQL type
            return self._connection.getdecoding(sql_type)
        except (OperationalError, DatabaseError) as db_error:
            # Log the error for debugging but re-raise for fail-fast behavior
            # Silently returning defaults can lead to data corruption and hard-to-debug issues
            logger.error(
                "Failed to get decoding settings for SQL type %s due to database error: %s. "
                "This indicates a broken connection state that should not be ignored.",
                sql_type,
                db_error,
            )
            # Re-raise to fail fast - users should know their connection is broken
            raise
        except Exception as unexpected_error:
            # Handle other unexpected errors (connection closed, programming errors, etc.)
            logger.error(
                "Unexpected error getting decoding settings for SQL type %s: %s",
                sql_type,
                unexpected_error,
            )
            # Re-raise unexpected errors as well
            raise

    def _map_sql_type(  # pylint: disable=too-many-arguments,too-many-positional-arguments,too-many-locals,too-many-return-statements,too-many-branches
        self,
        param: Any,
        parameters_list: List[Any],
        i: int,
        min_val: Optional[Any] = None,
        max_val: Optional[Any] = None,
        decimal_as_numeric: bool = False,
    ) -> Tuple[int, int, int, int, bool]:
        """
        Map a Python data type to the corresponding SQL type,
        C type, Column size, and Decimal digits.
        Takes:
            - param: The parameter to map.
            - parameters_list: The list of parameters to bind.
            - i: The index of the parameter in the list.
            - decimal_as_numeric: When True, bind a Decimal as SQL_NUMERIC regardless of
              value, skipping the MONEY/SMALLMONEY-range VARCHAR shortcut. The execute()
              and executemany() paths set this so a money-range Decimal compared
              against a numeric column does not overflow (GH-740, GH-745).
        Returns:
            - A tuple containing the SQL type, C type, column size, and decimal digits.
        """
        logger.debug("_map_sql_type: Mapping param index=%d, type=%s", i, type(param).__name__)
        if isinstance(param, _optional_types.vector_type):
            info = ddbc_bindings._detect_param_types([param])[0]
            return (
                info.paramSQLType,
                info.paramCType,
                info.columnSize,
                info.decimalDigits,
                False,
            )
        if param is None:
            logger.debug("_map_sql_type: NULL parameter - index=%d", i)
            # GH-610: Send SQL_UNKNOWN_TYPE to C++ where the describe-cache
            # in BindParameters / BindParameterArray resolves the correct
            # type via SQLDescribeParam (cached after first call).
            return (
                ddbc_sql_const.SQL_UNKNOWN_TYPE.value,
                ddbc_sql_const.SQL_C_DEFAULT.value,
                1,
                0,
                False,
            )

        if isinstance(param, bool):
            logger.debug("_map_sql_type: BOOL detected - index=%d", i)
            return (
                ddbc_sql_const.SQL_BIT.value,
                ddbc_sql_const.SQL_C_BIT.value,
                1,
                0,
                False,
            )

        if isinstance(param, int):
            # Use min_val/max_val if available
            value_to_check = max_val if max_val is not None else param
            min_to_check = min_val if min_val is not None else param
            logger.debug(
                "_map_sql_type: INT detected - index=%d, min=%s, max=%s",
                i,
                str(min_to_check)[:50],
                str(value_to_check)[:50],
            )

            if 0 <= min_to_check and value_to_check <= 255:
                logger.debug("_map_sql_type: INT -> TINYINT - index=%d", i)
                return (
                    ddbc_sql_const.SQL_TINYINT.value,
                    ddbc_sql_const.SQL_C_TINYINT.value,
                    3,
                    0,
                    False,
                )
            if -32768 <= min_to_check and value_to_check <= 32767:
                logger.debug("_map_sql_type: INT -> SMALLINT - index=%d", i)
                return (
                    ddbc_sql_const.SQL_SMALLINT.value,
                    ddbc_sql_const.SQL_C_SHORT.value,
                    5,
                    0,
                    False,
                )
            if -2147483648 <= min_to_check and value_to_check <= 2147483647:
                logger.debug("_map_sql_type: INT -> INTEGER - index=%d", i)
                return (
                    ddbc_sql_const.SQL_INTEGER.value,
                    ddbc_sql_const.SQL_C_LONG.value,
                    10,
                    0,
                    False,
                )
            # Beyond INTEGER, the only integer SQL type is BIGINT (signed 64-bit). An int
            # outside its range cannot bind, so reject here with a clear message rather than
            # labelling it BIGINT and failing later at the C++ cast. Mirrors the native path.
            if value_to_check > BIGINT_MAX or min_to_check < BIGINT_MIN:
                offending = value_to_check if value_to_check > BIGINT_MAX else min_to_check
                raise ValueError(
                    f"integer {offending} is out of range for SQL BIGINT [-2^63, 2^63-1]"
                )
            logger.debug("_map_sql_type: INT -> BIGINT - index=%d", i)
            return (
                ddbc_sql_const.SQL_BIGINT.value,
                ddbc_sql_const.SQL_C_SBIGINT.value,
                19,
                0,
                False,
            )

        if isinstance(param, float):
            logger.debug("_map_sql_type: FLOAT detected - index=%d", i)
            return (
                ddbc_sql_const.SQL_DOUBLE.value,
                ddbc_sql_const.SQL_C_DOUBLE.value,
                15,
                0,
                False,
            )

        if isinstance(param, decimal.Decimal):
            logger.debug("_map_sql_type: DECIMAL detected - index=%d", i)
            # First check precision limit for all decimal values
            decimal_as_tuple = param.as_tuple()
            digits_tuple = decimal_as_tuple.digits
            num_digits = len(digits_tuple)
            exponent = decimal_as_tuple.exponent

            # NaN / sNaN / Infinity report a string exponent ('n', 'N', 'F'). Reject them
            # before the MONEY range comparison below, which would otherwise raise
            # decimal.InvalidOperation for NaN, and before _get_numeric_data, which used to
            # fail with TypeError for Infinity. The native detection path raises ValueError
            # for the same input, so both paths now agree on type and message.
            if isinstance(exponent, str):
                logger.debug(
                    "_map_sql_type: DECIMAL non-finite value - index=%d, exponent=%s", i, exponent
                )
                raise ValueError("Cannot bind non-finite Decimal (NaN/Infinity) as SQL NUMERIC")

            # Calculate the SQL precision (same logic as _get_numeric_data)
            if exponent >= 0:
                precision = num_digits + exponent
            elif (-1 * exponent) <= num_digits:
                precision = num_digits
            else:
                precision = exponent * -1
            logger.debug(
                "_map_sql_type: DECIMAL precision calculated - index=%d, precision=%d",
                i,
                precision,
            )

            if precision > 38:
                logger.debug(
                    "_map_sql_type: DECIMAL precision too high - index=%d, precision=%d",
                    i,
                    precision,
                )
                raise ValueError(
                    f"Precision of the numeric value is too high. "
                    f"The maximum precision supported by SQL Server is 38, but got {precision}."
                )

            # Retain the legacy helper default; execution paths request NUMERIC
            # so SQL compares numeric values rather than converting VARCHAR to
            # the destination's potentially narrower precision (GH-740, GH-745).
            if not decimal_as_numeric and SMALLMONEY_MIN <= param <= SMALLMONEY_MAX:
                logger.debug("_map_sql_type: DECIMAL -> SMALLMONEY - index=%d", i)
                # smallmoney
                parameters_list[i] = format(param, "f")
                return (
                    ddbc_sql_const.SQL_VARCHAR.value,
                    ddbc_sql_const.SQL_C_CHAR.value,
                    len(parameters_list[i]),
                    0,
                    False,
                )
            if not decimal_as_numeric and MONEY_MIN <= param <= MONEY_MAX:
                logger.debug("_map_sql_type: DECIMAL -> MONEY - index=%d", i)
                # money
                parameters_list[i] = format(param, "f")
                return (
                    ddbc_sql_const.SQL_VARCHAR.value,
                    ddbc_sql_const.SQL_C_CHAR.value,
                    len(parameters_list[i]),
                    0,
                    False,
                )
            # fallback to generic numeric binding
            logger.debug("_map_sql_type: DECIMAL -> NUMERIC - index=%d", i)
            parameters_list[i] = self._get_numeric_data(param)
            logger.debug(
                "_map_sql_type: NUMERIC created - index=%d, precision=%d, scale=%d",
                i,
                parameters_list[i].precision,
                parameters_list[i].scale,
            )
            return (
                ddbc_sql_const.SQL_NUMERIC.value,
                ddbc_sql_const.SQL_C_NUMERIC.value,
                parameters_list[i].precision,
                parameters_list[i].scale,
                False,
            )

        if isinstance(param, uuid.UUID):
            logger.debug("_map_sql_type: UUID detected - index=%d", i)
            parameters_list[i] = param.bytes_le
            return (
                ddbc_sql_const.SQL_GUID.value,
                ddbc_sql_const.SQL_C_GUID.value,
                16,
                0,
                False,
            )

        if isinstance(param, str):
            logger.debug("_map_sql_type: STR detected - index=%d, length=%d", i, len(param))
            if (
                param.startswith("POINT")
                or param.startswith("LINESTRING")
                or param.startswith("POLYGON")
            ):
                logger.debug("_map_sql_type: STR is geometry type - index=%d", i)
                return (
                    ddbc_sql_const.SQL_WVARCHAR.value,
                    ddbc_sql_const.SQL_C_WCHAR.value,
                    len(param),
                    0,
                    False,
                )

            # String mapping logic here
            is_unicode = self._is_unicode_string(param)

            # Computes UTF-16 code units (handles surrogate pairs)
            utf16_len = sum(2 if ord(c) > 0xFFFF else 1 for c in param)
            logger.debug(
                "_map_sql_type: STR analysis - index=%d, is_unicode=%s, utf16_len=%d",
                i,
                str(is_unicode),
                utf16_len,
            )
            if utf16_len > MAX_INLINE_CHAR:  # Long strings -> DAE
                logger.debug("_map_sql_type: STR exceeds MAX_INLINE_CHAR, using DAE - index=%d", i)
                if is_unicode:
                    return (
                        ddbc_sql_const.SQL_WVARCHAR.value,
                        ddbc_sql_const.SQL_C_WCHAR.value,
                        0,
                        0,
                        True,
                    )
                return (
                    ddbc_sql_const.SQL_VARCHAR.value,
                    ddbc_sql_const.SQL_C_CHAR.value,
                    0,
                    0,
                    True,
                )

            # Short strings
            if is_unicode:
                return (
                    ddbc_sql_const.SQL_WVARCHAR.value,
                    ddbc_sql_const.SQL_C_WCHAR.value,
                    utf16_len,
                    0,
                    False,
                )
            return (
                ddbc_sql_const.SQL_VARCHAR.value,
                ddbc_sql_const.SQL_C_CHAR.value,
                len(param),
                0,
                False,
            )

        if isinstance(param, (bytes, bytearray)):
            length = len(param)
            if length > MAX_INLINE_BINARY:  # Use VARBINARY(MAX) for large blobs
                return (
                    ddbc_sql_const.SQL_VARBINARY.value,
                    ddbc_sql_const.SQL_C_BINARY.value,
                    0,
                    0,
                    True,
                )
            # Small blobs → direct binding
            return (
                ddbc_sql_const.SQL_VARBINARY.value,
                ddbc_sql_const.SQL_C_BINARY.value,
                max(length, 1),
                0,
                False,
            )

        if isinstance(param, datetime.datetime):
            if param.tzinfo is not None:
                # Timezone-aware datetime -> DATETIMEOFFSET
                return (
                    ddbc_sql_const.SQL_DATETIMEOFFSET.value,
                    ddbc_sql_const.SQL_C_SS_TIMESTAMPOFFSET.value,
                    34,
                    7,
                    False,
                )
            # Naive datetime -> TIMESTAMP
            return (
                ddbc_sql_const.SQL_TYPE_TIMESTAMP.value,
                ddbc_sql_const.SQL_C_TYPE_TIMESTAMP.value,
                26,
                6,
                False,
            )

        if isinstance(param, datetime.date):
            return (
                ddbc_sql_const.SQL_TYPE_DATE.value,
                ddbc_sql_const.SQL_C_TYPE_DATE.value,
                10,
                0,
                False,
            )

        if isinstance(param, datetime.time):
            return (
                ddbc_sql_const.SQL_TYPE_TIME.value,
                ddbc_sql_const.SQL_C_CHAR.value,
                16,
                6,
                False,
            )

        # For safety: unknown/unhandled Python types should not silently go to SQL
        raise TypeError(
            "Unsupported parameter type: The driver cannot safely convert it to a SQL type."
        )

    def _initialize_cursor(self) -> None:
        """
        Initialize the DDBC statement handle.
        """
        self._allocate_statement_handle()
        self._set_timeout()
        operation = self._query_slot.active
        if operation is not None and operation.native is not None:
            operation.native.bind(self.hstmt)

    def _allocate_statement_handle(self) -> None:
        """
        Allocate the DDBC statement handle.
        """
        native_connection = self._connection._conn
        if native_connection is None:
            raise InterfaceError(
                "Cannot create cursor on closed connection", "Connection is closed"
            )
        self.hstmt = native_connection.alloc_statement_handle()

    def _set_timeout(self) -> None:
        """
        Set the query timeout attribute on the statement handle.
        This is called once when the cursor is created and after any handle reallocation.
        Following pyodbc's approach for better performance.
        """
        if self._timeout > 0:
            logger.debug("_set_timeout: Setting query timeout=%d seconds", self._timeout)
            try:
                timeout_value = int(self._timeout)
                ret = ddbc_bindings.DDBCSQLSetStmtAttr(
                    self.hstmt,
                    ddbc_sql_const.SQL_ATTR_QUERY_TIMEOUT.value,
                    timeout_value,
                )
                check_error(ddbc_sql_const.SQL_HANDLE_STMT.value, self.hstmt, ret)
                logger.debug("Query timeout set to %d seconds", timeout_value)
            except Exception as e:  # pylint: disable=broad-exception-caught
                logger.warning("Failed to set query timeout: %s", str(e))

    def _reset_cursor(self, *, checked: bool = False) -> None:
        """
        Reset the DDBC statement handle.
        """
        self._procedure_results = None
        self._procedure_rows = None
        if self.hstmt:
            if checked:
                self.hstmt._free_checked()
            else:
                self.hstmt.free()
            self.hstmt = None
            logger.debug("SQLFreeHandle succeeded")

        self._clear_rownumber()

        # Reinitialize the statement handle
        self._initialize_cursor()
        self.is_stmt_prepared = [False]

    def _soft_reset_cursor(self) -> None:
        """Lightweight reset: close the cursor without freeing the HSTMT.

        Preserves the prepared statement plan on the server so repeated
        executions of the same SQL skip SQLPrepare entirely. Parameter bindings
        are left in place; the native execute path rebinds over them when the
        parameter definitions are unchanged (so the driver keeps its prepared
        handle and sends sp_execute) and resets them otherwise.
        """
        self._procedure_results = None
        self._procedure_rows = None
        if self.hstmt:
            ret = ddbc_bindings.DDBCSQLResetStmt(self.hstmt)
            try:
                check_error(ddbc_sql_const.SQL_HANDLE_STMT.value, self.hstmt, ret)
            except Exception:
                logger.warning("_soft_reset_cursor failed; falling back to full reset")
                self._reset_cursor()
                self.last_executed_stmt = ""
                return
        self._clear_rownumber()

    def close(self) -> None:
        """Close an idle cursor. An in-flight operation must finish first."""
        if getattr(self, "closed", True):
            return
        with self.connection._query_state:
            self._close()

    def cancel(self) -> None:
        """Request cancellation of this cursor's active synchronous operation.

        Safe from another thread. Idle calls preserve unread results. Wait for
        the worker to finish before reusing or closing the cursor/connection.
        Cancellation does not roll back a transaction or guarantee that work
        already completed on the server is undone. During a statement retry
        delay it ends the delay at once, and the statement does not run again.
        """
        with self.connection._query_state.lock:
            if self.closed:
                raise ProgrammingError("Operation cannot be performed: The cursor is closed.", "")
            if self.connection.closed:
                raise ProgrammingError("Connection is closed", "")
            operation = self._query_slot.active
        # Never hold the admission lock while SQLCancel or the worker waits.
        if operation is not None:
            try:
                operation.cancel()
            except NotSupportedError:
                # Nothing was latched, so there is no retry delay to end.
                raise
            except Exception:
                # Any other failure, such as a failed SQLCancel, comes after the request was
                # latched, so the delay ends anyway.
                self._end_retry_delay(operation)
                raise
            self._end_retry_delay(operation)

    def _end_retry_delay(self, operation: object) -> None:
        """Release the retry lock while ``operation`` is still this cursor's active one.

        cancel() calls this only once the request is latched, so the lock is read only then. A
        lock that execute() publishes after this read is never waited on, because the latched
        request fails the next ODBC call with HY008, which is never retried. Nothing is
        released for an operation that already ended, so a later execute() keeps its own delay.
        """
        with self.connection._query_state.lock:
            if self._query_slot.active is not operation:
                return
            wake = getattr(self, "_retry_wake", None)
        if wake is not None:
            try:
                wake.release()
            except RuntimeError:
                # An earlier cancel() already released it.
                pass

    def _query_operation(self, *, cancellable: bool = True) -> QueryOperation:
        return QueryOperation(self, cancellable)

    def _close(self) -> None:
        """
        Close the connection now (rather than whenever .__del__() is called).
        Idempotent: subsequent calls have no effect and will be no-ops.

        The cursor will be unusable from this point forward; an InterfaceError
        will be raised if any operation (other than close) is attempted with the cursor.
        This is a deviation from pyodbc, which raises an exception if the cursor is already closed.
        """
        # ``closed`` may be missing on the instance only if the object was
        # built via ``Cursor.__new__(Cursor)`` (no ``__init__``).  Normal
        # construction sets ``self.closed = False`` as the first statement
        # of ``__init__``, so any partially-initialized instance still has
        # the attribute.  Treat the no-``__init__`` case as "already closed"
        # — there's nothing to release — and let GC reap the object cleanly.
        if getattr(self, "closed", True):
            # Do nothing - not calling _check_closed() here since we want this to be idempotent
            return
        if getattr(self, "_executing", False):
            raise ProgrammingError("Cannot close a cursor while it is executing", "")

        # Clear messages per DBAPI
        self.messages = []
        self._procedure_results = None
        self._procedure_rows = None

        # Remove this cursor from the connection's tracking
        if hasattr(self, "connection") and self.connection and hasattr(self.connection, "_cursors"):
            try:
                self.connection._cursors.discard(self)
            except Exception as e:  # pylint: disable=broad-exception-caught
                logger.warning("Error removing cursor from connection tracking: %s", e)

        if self.hstmt:
            self.hstmt.free()
            self.hstmt = None
            logger.debug("SQLFreeHandle succeeded")
        self._clear_rownumber()
        self.closed = True

    def _check_closed(self) -> None:
        """
        Check if the cursor is closed and raise an exception if it is.

        Raises:
            ProgrammingError: If the cursor is closed.
        """
        if getattr(self, "_executing", False):
            raise ProgrammingError("Cannot reuse a cursor while it is executing", "")
        if self.closed:
            raise ProgrammingError(
                driver_error="Operation cannot be performed: The cursor is closed.",
                ddbc_error="",
            )

    def _capture_diagnostics(self, ret: int) -> None:
        """Append diagnostic messages to self.messages when the return code
        indicates records may be present.

        Captures on SQL_SUCCESS_WITH_INFO (info/warning messages) and
        SQL_NO_DATA (trailing diagnostics attached by SQLMoreResults,
        e.g. a PRINT after the final result set).

        Skips SQL_SUCCESS to avoid the ~10 ms overhead of scanning the
        driver's internal state when no records exist.  SQL_ERROR is
        handled separately by check_error() which extracts diagnostics
        and raises.

        Composite native fetches capture intermediate diagnostics directly
        into self.messages before subsequent ODBC calls can replace them.
        """
        if self.hstmt and ret in (
            ddbc_sql_const.SQL_SUCCESS_WITH_INFO.value,
            ddbc_sql_const.SQL_NO_DATA.value,
        ):
            self.messages.extend(ddbc_bindings.DDBCSQLGetAllDiagRecords(self.hstmt))

    def _ensure_pyarrow(self) -> _ArrowModule:
        """
        Import and return pyarrow or raise ImportError accordingly.
        """
        try:
            import pyarrow

            return cast("_ArrowModule", pyarrow)
        except ImportError as e:
            raise ImportError(
                "pyarrow is required for Arrow fetch methods. Please install pyarrow."
            ) from e

    @staticmethod
    def _validate_native_row_count(value: int, name: str, allow_zero: bool) -> int:
        minimum = 0 if allow_zero else 1
        if isinstance(value, bool) or not isinstance(value, int):
            raise TypeError(f"{name} must be an integer")
        if value < minimum or value > MAX_NATIVE_ROW_COUNT:
            raise ValueError(
                f"{name} must be between {minimum} and {MAX_NATIVE_ROW_COUNT}, got {value}"
            )
        return value

    @property
    def arraysize(self) -> int:
        """Default fetchmany row count: an integer from 1 to 1,000,000, not bool."""
        return self._arraysize

    @arraysize.setter
    def arraysize(self, value: int) -> None:
        self._arraysize = self._validate_native_row_count(value, "arraysize", allow_zero=False)

    def setinputsizes(self, sizes: Sequence[int | tuple[int, ...]] | None) -> None:
        """
        Sets the type information to be used for parameters in execute and executemany.

        This method can be used to explicitly declare the types and sizes of query parameters.
        For example:

        sql = "INSERT INTO product (item, price) VALUES (?, ?)"
        params = [('bicycle', 499.99), ('ham', 17.95)]
        # specify that parameters are for NVARCHAR(50) and DECIMAL(18,4) columns
        cursor.setinputsizes([(SQL_WVARCHAR, 50, 0), (SQL_DECIMAL, 18, 4)])
        cursor.executemany(sql, params)

        Note:
            SQL_SS_VECTOR hints use size as dimensions and decimal_digits as
            base type (0=FLOAT32, 1=FLOAT16). They accept Vector, list, or None.
            Lists use the same validation as Vector; a hint never changes an
            existing Vector's base type. Successful execution consumes hints.

            SQL_SS_UDT parameters require a statement whose parameter metadata
            SQL Server can describe. The driver discovers the UDT identity before
            binding; this may require a metadata round trip. Temporary tables and
            table variables may not be describable, and discovery errors are
            propagated. For built-in spatial types, bind serialized bytes without
            a SQL_SS_UDT override or use a SQL constructor such as
            hierarchyid::Parse(?) with a text parameter instead.

            When inserting NULL into BINARY/VARBINARY columns in temp tables (#table)
            or table variables, SQLDescribeParam cannot resolve the column type and
            falls back to SQL_VARCHAR. This causes an implicit conversion error from
            SQL Server. Use setinputsizes to explicitly specify types for ALL
            parameters::

                from mssql_python.constants import ConstantsDDBC
                cursor.setinputsizes([
                    (ConstantsDDBC.SQL_INTEGER.value, 0, 0),
                    (ConstantsDDBC.SQL_VARBINARY.value, 100, 0)
                ])
                cursor.execute("INSERT INTO #t (id, data) VALUES (?, ?)", [1, None])

        Args:
            sizes: A sequence of tuples, one for each parameter. Each tuple contains
                (sql_type, size, decimal_digits) where size and decimal_digits are optional.
                Non-numeric sizes must be integers from 0 to 268,435,456 in the SQL
                type's size units; booleans and negative sizes/scales are rejected.
                Numeric precision/scale hints retain normalization to SQL Server's
                supported precision (up to 38), rather than being byte lengths.
                Array-bound executemany buffers across all columns must fit within
                256 MiB, including NULL slots and length indicators. Reduce batch
                sizes or excessive size hints if this native allocation limit is hit.
        """

        # Get valid SQL types from centralized constants
        valid_sql_types = SQLTypes.get_valid_types()

        self._inputsizes = []

        if sizes:
            for size_info in sizes:
                if isinstance(size_info, tuple):
                    # Handle tuple format (sql_type, size, decimal_digits)
                    if len(size_info) == 1:
                        sql_type = size_info[0]
                        column_size = 0
                        decimal_digits = 0
                    elif len(size_info) == 2:
                        sql_type, column_size = size_info
                        decimal_digits = 0
                    elif len(size_info) >= 3:
                        sql_type, column_size, decimal_digits = size_info

                    # Validate SQL type
                    if (
                        isinstance(sql_type, bool)
                        or not isinstance(sql_type, int)
                        or sql_type not in valid_sql_types
                    ):
                        raise ValueError(
                            f"Invalid SQL type: {sql_type}. Must be a valid SQL type constant."
                        )

                    sql_type = ODBC3_TEMPORAL_SQL_TYPES.get(sql_type, sql_type)

                    # Validate size and precision
                    if (
                        isinstance(column_size, bool)
                        or not isinstance(column_size, int)
                        or column_size < 0
                        or (
                            sql_type
                            not in (
                                ddbc_sql_const.SQL_DECIMAL.value,
                                ddbc_sql_const.SQL_NUMERIC.value,
                            )
                            and column_size > MAX_NATIVE_PARAMETER_SIZE
                        )
                    ):
                        raise ValueError(
                            f"Invalid column size: {column_size}. Must be a non-negative integer "
                            f"no greater than {MAX_NATIVE_PARAMETER_SIZE}."
                        )

                    if (
                        isinstance(decimal_digits, bool)
                        or not isinstance(decimal_digits, int)
                        or decimal_digits < 0
                    ):
                        raise ValueError(
                            f"Invalid decimal digits: {decimal_digits}. "
                            f"Must be a non-negative integer."
                        )

                    self._inputsizes.append(
                        (
                            sql_type,
                            self._get_c_type_for_sql_type(sql_type),
                            column_size,
                            decimal_digits,
                        )
                    )
                else:
                    # Handle single value (just sql_type)
                    sql_type = size_info

                    # Validate SQL type
                    if (
                        isinstance(sql_type, bool)
                        or not isinstance(sql_type, int)
                        or sql_type not in valid_sql_types
                    ):
                        raise ValueError(
                            f"Invalid SQL type: {sql_type}. Must be a valid SQL type constant."
                        )

                    sql_type = ODBC3_TEMPORAL_SQL_TYPES.get(sql_type, sql_type)

                    self._inputsizes.append(
                        (sql_type, self._get_c_type_for_sql_type(sql_type), 0, 0)
                    )

    def _reset_inputsizes(self) -> None:
        """Reset input sizes after execution"""
        self._inputsizes = None

    # Pre-built constant lookup table — avoids rebuilding ~30 entries on every call.
    # Used by setinputsizes fallback path (PR #549 fast path doesn't need this).
    _SQL_TO_C_TYPE: ClassVar[dict[int, int] | None] = None

    @classmethod
    def _get_sql_to_c_type_map(cls) -> dict[int, int]:
        if cls._SQL_TO_C_TYPE is None:
            cls._SQL_TO_C_TYPE = {
                ddbc_sql_const.SQL_CHAR.value: ddbc_sql_const.SQL_C_CHAR.value,
                ddbc_sql_const.SQL_VARCHAR.value: ddbc_sql_const.SQL_C_CHAR.value,
                ddbc_sql_const.SQL_LONGVARCHAR.value: ddbc_sql_const.SQL_C_CHAR.value,
                ddbc_sql_const.SQL_WCHAR.value: ddbc_sql_const.SQL_C_WCHAR.value,
                ddbc_sql_const.SQL_WVARCHAR.value: ddbc_sql_const.SQL_C_WCHAR.value,
                ddbc_sql_const.SQL_WLONGVARCHAR.value: ddbc_sql_const.SQL_C_WCHAR.value,
                ddbc_sql_const.SQL_DECIMAL.value: ddbc_sql_const.SQL_C_NUMERIC.value,
                ddbc_sql_const.SQL_NUMERIC.value: ddbc_sql_const.SQL_C_NUMERIC.value,
                ddbc_sql_const.SQL_BIT.value: ddbc_sql_const.SQL_C_BIT.value,
                ddbc_sql_const.SQL_TINYINT.value: ddbc_sql_const.SQL_C_TINYINT.value,
                ddbc_sql_const.SQL_SMALLINT.value: ddbc_sql_const.SQL_C_SHORT.value,
                ddbc_sql_const.SQL_INTEGER.value: ddbc_sql_const.SQL_C_LONG.value,
                ddbc_sql_const.SQL_BIGINT.value: ddbc_sql_const.SQL_C_SBIGINT.value,
                ddbc_sql_const.SQL_REAL.value: ddbc_sql_const.SQL_C_FLOAT.value,
                ddbc_sql_const.SQL_FLOAT.value: ddbc_sql_const.SQL_C_DOUBLE.value,
                ddbc_sql_const.SQL_DOUBLE.value: ddbc_sql_const.SQL_C_DOUBLE.value,
                ddbc_sql_const.SQL_BINARY.value: ddbc_sql_const.SQL_C_BINARY.value,
                ddbc_sql_const.SQL_VARBINARY.value: ddbc_sql_const.SQL_C_BINARY.value,
                ddbc_sql_const.SQL_LONGVARBINARY.value: ddbc_sql_const.SQL_C_BINARY.value,
                ddbc_sql_const.SQL_SS_UDT.value: ddbc_sql_const.SQL_C_BINARY.value,
                ddbc_sql_const.SQL_TYPE_DATE.value: ddbc_sql_const.SQL_C_TYPE_DATE.value,
                ddbc_sql_const.SQL_TYPE_TIME.value: ddbc_sql_const.SQL_C_TYPE_TIME.value,
                ddbc_sql_const.SQL_TYPE_TIMESTAMP.value: ddbc_sql_const.SQL_C_TYPE_TIMESTAMP.value,
                ddbc_sql_const.SQL_SS_TIME2.value: ddbc_sql_const.SQL_C_TYPE_TIME.value,
                ddbc_sql_const.SQL_DATETIMEOFFSET.value: ddbc_sql_const.SQL_C_SS_TIMESTAMPOFFSET.value,
                ddbc_sql_const.SQL_DATE.value: ddbc_sql_const.SQL_C_TYPE_DATE.value,
                ddbc_sql_const.SQL_TIME.value: ddbc_sql_const.SQL_C_TYPE_TIME.value,
                ddbc_sql_const.SQL_TIMESTAMP.value: ddbc_sql_const.SQL_C_TYPE_TIMESTAMP.value,
                ddbc_sql_const.SQL_GUID.value: ddbc_sql_const.SQL_C_GUID.value,
                ddbc_sql_const.SQL_SS_XML.value: ddbc_sql_const.SQL_C_WCHAR.value,
                ddbc_sql_const.SQL_SS_JSON.value: ddbc_sql_const.SQL_C_WCHAR.value,
                ddbc_sql_const.SQL_SS_VARIANT.value: ddbc_sql_const.SQL_C_BINARY.value,
                ddbc_sql_const.SQL_SS_VECTOR.value: ddbc_sql_const.SQL_C_SS_VECTOR.value,
            }
        return cls._SQL_TO_C_TYPE

    def _get_c_type_for_sql_type(self, sql_type: int) -> int:
        """Map SQL type to appropriate C type for parameter binding."""
        return self._get_sql_to_c_type_map().get(sql_type, ddbc_sql_const.SQL_C_DEFAULT.value)

    def _create_parameter_types_list(  # pylint: disable=too-many-arguments,too-many-positional-arguments
        self,
        parameter: Any,
        param_info: type[ddbc_bindings.ParamInfo],
        parameters_list: List[Any],
        i: int,
        min_val: Optional[Any] = None,
        max_val: Optional[Any] = None,
        decimal_as_numeric: bool = False,
    ) -> ddbc_bindings.ParamInfo:
        """
        Maps parameter types for the given parameter.

        Python-side type detection for executemany(). The standard execute() path
        uses DetectParamTypes in C++ instead. This helper goes away once executemany
        has native columnwise detection.

        Args:
            parameter: parameter to bind.
        Returns:
            paraminfo.
        """
        paraminfo = param_info()

        sql_type, c_type, column_size, decimal_digits, is_dae = self._map_sql_type(
            parameter,
            parameters_list,
            i,
            min_val=min_val,
            max_val=max_val,
            decimal_as_numeric=decimal_as_numeric,
        )

        # If TIME values are being bound via text C-types, normalize them to a
        # textual representation expected by SQL_C_CHAR/SQL_C_WCHAR binding.
        time_text = _normalize_time_param(parameter, c_type)
        if time_text is not None:
            parameters_list[i] = time_text
            column_size = max(column_size, len(time_text))

        paraminfo.paramCType = c_type
        paraminfo.paramSQLType = sql_type
        paraminfo.inputOutputType = ddbc_sql_const.SQL_PARAM_INPUT.value
        paraminfo.columnSize = column_size
        paraminfo.decimalDigits = decimal_digits
        paraminfo.isDAE = is_dae

        if is_dae:
            paraminfo.dataPtr = parameter  # Will be converted to py::object* in C++

        return paraminfo

    def _initialize_description(self, column_metadata: list[ColumnMetadata] | None = None) -> None:
        """Initialize the description attribute from column metadata."""
        if not column_metadata:
            self.description = None
            self._column_sql_types = None
            return

        description: _Description = []
        # Raw ODBC SQL type codes, parallel to description, for output-converter
        # dispatch by integer SQL type (see _build_converter_map / #684).
        sql_type_codes = []
        for _, col in enumerate(column_metadata):
            # Get column name - lowercase it if the lowercase flag is set
            column_name = col["ColumnName"]

            # Use the current global setting to ensure tests pass correctly
            if get_settings().lowercase:
                column_name = column_name.lower()

            sql_type_codes.append(col["DataType"])
            # Add to description tuple (7 elements as per PEP-249)
            description.append(
                (
                    column_name,  # name
                    self._map_data_type(col["DataType"]),  # type_code
                    None,  # display_size
                    col["ColumnSize"],  # internal_size
                    col["ColumnSize"],  # precision - should match ColumnSize
                    col["DecimalDigits"],  # scale
                    col["Nullable"] == ddbc_sql_const.SQL_NULLABLE.value,  # null_ok
                )
            )
        self.description = description
        self._column_sql_types = sql_type_codes

    def _build_converter_map(self) -> Sequence[OutputConverter | None]:
        """
        Build a pre-computed converter map for output converters.
        Returns a list where each element is either a converter function or None.
        An empty tuple means no converters apply; None is reserved for uncached
        direct Row construction and its legacy connection lookup.
        String fallback converters check each value's type because variant and
        unknown SQL types can have str metadata but non-string values.
        This eliminates the need to look up converters for every row.
        """
        generation = self._connection._converters_generation
        json_objects = getattr(self, "_execution_json_output", "text") == "objects"
        self._json_decode_indices = ()
        if not self.description or (
            not json_objects and not getattr(self.connection, "_output_converters", None)
        ):
            self._cached_converters_generation = generation
            return ()

        sql_type_codes = self._column_sql_types
        converter_map: list[OutputConverter | None] = []
        json_indices = []

        for i, desc in enumerate(self.description):
            if desc is None:
                converter_map.append(None)
                continue
            converter = None
            # 1) pyodbc-compatible: dispatch on the raw ODBC integer SQL type code
            #    (e.g. SQL_DECIMAL). This is the key add_output_converter documents. #684
            if sql_type_codes is not None and i < len(sql_type_codes):
                converter = self.connection.get_output_converter(sql_type_codes[i])
            # 2) fall back to the Python type stored in description[i][1]
            #    (e.g. decimal.Decimal) - the pre-existing mssql-python key style.
            if converter is None:
                converter = self.connection.get_output_converter(desc[1])
            # 3) The WVARCHAR fallback must also check the value: SQL_VARIANT and
            #    unknown types map to str but can return non-string Python values.
            if converter is None and desc[1] in (str, bytes):
                converter = self.connection.get_output_converter(ddbc_sql_const.SQL_WVARCHAR.value)
                if converter:
                    converter = _string_only_output_converter(converter)

            if (
                converter is None
                and json_objects
                and sql_type_codes is not None
                and sql_type_codes[i] == ddbc_sql_const.SQL_SS_JSON.value
            ):
                json_indices.append(i)
            converter_map.append(converter)

        if json_indices:
            from mssql_python.json import _decode_json

            self._json_decoder = _decode_json
        self._json_decode_indices = tuple(json_indices)
        self._cached_converters_generation = generation
        return converter_map if any(converter is not None for converter in converter_map) else ()

    def _decode_json_row(self, values: list[Any]) -> None:
        for index in self._json_decode_indices:
            if values[index] is not None:
                try:
                    values[index] = self._json_decoder(values[index])
                except DataError as error:
                    name = self.description[index][0] if self.description else None
                    raise DataError(
                        f"{error.driver_error} in column {index + 1} ({name!r})", ""
                    ) from error

    def _compute_uuid_str_indices(self) -> tuple[int, ...] | None:
        """
        Compute the tuple of column indices whose uuid.UUID values should be
        stringified (as uppercase), based on the effective native_uuid setting.

        Resolution order: connection-level (if set) → module-level (fallback).

        Returns:
            tuple of int or None: Column indices to stringify, or None when
            native_uuid is True — meaning zero per-row overhead.
        """
        if not self.description:
            return None

        effective_native_uuid = (
            self._conn_native_uuid
            if self._conn_native_uuid is not None
            else get_settings().native_uuid
        )
        if not effective_native_uuid:
            indices = tuple(
                i for i, desc in enumerate(self.description) if desc and desc[1] is uuid.UUID
            )
            return indices if indices else None
        return None

    def _get_column_and_converter_maps(
        self,
    ) -> tuple[
        dict[str, int] | None, Sequence[OutputConverter | None] | None, dict[str, int] | None
    ]:
        """
        Get column map and converter map for Row construction (thread-safe).
        This centralizes the column map building logic to eliminate duplication
        and ensure thread-safe lazy initialization.

        Returns:
            tuple: (column_map, converter_map)
        """
        # Thread-safe lazy initialization of column map
        column_map = self._cached_column_map
        if column_map is None and self.description:
            # Build column map locally first, then assign to cache
            column_map = {col_desc[0]: i for i, col_desc in enumerate(self.description)}
            self._cached_column_map = column_map
            self._cached_column_map_lower = (
                {k.lower(): v for k, v in column_map.items()} if get_settings().lowercase else None
            )

        # Fallback to legacy column name map if no cached map
        column_map = column_map or getattr(self, "_column_name_map", None)

        # Refresh once per settings change, not once per row.
        if self._cached_converters_generation != self._connection._converters_generation:
            self._cached_converter_map = self._build_converter_map()
        converter_map = getattr(self, "_cached_converter_map", None)

        # Snapshot canonical column names once per result set (identity-tracked against
        # self.description) so each Row carries stable names even after the cursor is reused.
        if self.description is not None and self._result_columns_src is not self.description:
            self._cached_result_columns = _ColumnNames(col_desc[0] for col_desc in self.description)
            self._result_columns_src = self.description

        return column_map, converter_map, self._cached_column_map_lower

    def _map_data_type(self, sql_type: int) -> type:
        """
        Map SQL data type to Python data type.

        Maps the ODBC SQL type code returned by SQLDescribeCol to the
        corresponding Python type for cursor.description[i][1].

        The ODBC 18 driver for SQL Server reports these type codes:
          Standard ODBC 3.x types:
            SQL_CHAR(1), SQL_VARCHAR(12), SQL_LONGVARCHAR(-1),
            SQL_WCHAR(-8), SQL_WVARCHAR(-9), SQL_WLONGVARCHAR(-10),
            SQL_INTEGER(4), SQL_SMALLINT(5), SQL_TINYINT(-6), SQL_BIGINT(-5),
            SQL_BIT(-7), SQL_FLOAT(6), SQL_REAL(7), SQL_DOUBLE(8),
            SQL_DECIMAL(3), SQL_NUMERIC(2),
            SQL_BINARY(-2), SQL_VARBINARY(-3), SQL_LONGVARBINARY(-4),
            SQL_TYPE_DATE(91), SQL_TYPE_TIME(92), SQL_TYPE_TIMESTAMP(93), SQL_GUID(-11)
          SQL Server-specific types (from msodbcsql.h):
            SQL_SS_TIME2(-154)  for time columns
            SQL_DATETIMEOFFSET(-155)  for datetimeoffset columns
            SQL_SS_XML(-152)  for xml columns
            SQL_SS_UDT(-151)  for geography/geometry/hierarchyid columns

        ODBC 2.x aliases (9, 10, 11) are also accepted defensively.

        Args:
            sql_type: SQL data type code from SQLDescribeCol.

        Returns:
            Corresponding Python data type.
        """
        if sql_type == ddbc_sql_const.SQL_SS_VECTOR.value:
            from mssql_python.vector import Vector

            return Vector
        sql_to_python_type = {
            # String types
            ddbc_sql_const.SQL_CHAR.value: str,
            ddbc_sql_const.SQL_VARCHAR.value: str,
            ddbc_sql_const.SQL_LONGVARCHAR.value: str,
            ddbc_sql_const.SQL_WCHAR.value: str,
            ddbc_sql_const.SQL_WVARCHAR.value: str,
            ddbc_sql_const.SQL_WLONGVARCHAR.value: str,
            # Integer types
            ddbc_sql_const.SQL_INTEGER.value: int,
            ddbc_sql_const.SQL_SMALLINT.value: int,
            ddbc_sql_const.SQL_TINYINT.value: int,
            ddbc_sql_const.SQL_BIGINT.value: int,
            # Floating-point types
            ddbc_sql_const.SQL_FLOAT.value: float,
            ddbc_sql_const.SQL_DOUBLE.value: float,
            ddbc_sql_const.SQL_REAL.value: float,
            # Exact numeric types
            ddbc_sql_const.SQL_DECIMAL.value: decimal.Decimal,
            ddbc_sql_const.SQL_NUMERIC.value: decimal.Decimal,
            # Date/time types — values the ODBC 18 driver actually reports
            ddbc_sql_const.SQL_TYPE_DATE.value: datetime.date,  # 91 — date
            ddbc_sql_const.SQL_TYPE_TIME.value: datetime.time,  # 92 — time (ODBC 3.x)
            ddbc_sql_const.SQL_TYPE_TIMESTAMP.value: datetime.datetime,  # 93 — datetime/datetime2/smalldatetime
            ddbc_sql_const.SQL_SS_TIME2.value: datetime.time,  # -154 — time
            ddbc_sql_const.SQL_DATETIMEOFFSET.value: datetime.datetime,  # -155 — datetimeoffset
            # ODBC 2.x date/time aliases (defensive, in case any driver reports these)
            ddbc_sql_const.SQL_DATE.value: datetime.date,  # 9
            ddbc_sql_const.SQL_TIME.value: datetime.time,  # 10
            ddbc_sql_const.SQL_TIMESTAMP.value: datetime.datetime,  # 11
            # Boolean
            ddbc_sql_const.SQL_BIT.value: bool,
            # Binary types
            ddbc_sql_const.SQL_BINARY.value: bytes,
            ddbc_sql_const.SQL_VARBINARY.value: bytes,
            ddbc_sql_const.SQL_LONGVARBINARY.value: bytes,
            ddbc_sql_const.SQL_SS_UDT.value: bytes,
            # UUID
            ddbc_sql_const.SQL_GUID.value: uuid.UUID,
            # XML — driver reports SQL_SS_XML (-152), fetched as str
            ddbc_sql_const.SQL_SS_XML.value: str,
            ddbc_sql_const.SQL_SS_JSON.value: str,
        }
        return sql_to_python_type.get(sql_type, str)

    @property
    def rownumber(self) -> int:
        """
        DB-API extension: Current 0-based index of the cursor in the result set.

        Returns:
            int or None: The current 0-based index of the cursor in the result set,
                        or None if no row has been fetched yet or the index cannot be determined.

        Note:
            - Returns -1 before the first successful fetch
            - Returns 0 after fetching the first row
            - Returns -1 for empty result sets (since no rows can be fetched)

        Warning:
            This is a DB-API extension and may not be portable across different
            database modules.
        """
        # Use mssql_python logging system instead of standard warnings
        logger.warning("DB-API extension cursor.rownumber used")

        # Return None if cursor is closed or no result set is available
        if self.closed or not self._has_result_set:
            return -1

        return self._rownumber  # Will be None until first fetch, then 0, 1, 2, etc.

    @property
    def connection(self) -> "Connection":
        """
        DB-API 2.0 attribute: Connection object that created this cursor.

        This is a read-only reference to the Connection object that was used to create
        this cursor. This attribute is useful for polymorphic code that needs access
        to connection-level functionality.

        Returns:
            Connection: The connection object that created this cursor.

        Note:
            This attribute is read-only as specified by DB-API 2.0. Attempting to
            assign to this attribute will raise an AttributeError.
        """
        return self._connection

    def _reset_rownumber(self) -> None:
        """Reset the rownumber tracking when starting a new result set."""
        ddbc_bindings._invalidate_native_fetch(self)
        self._rownumber = -1
        self._next_row_index = 0
        self._has_result_set = True
        self._skip_increment_for_next_fetch = False

    def _increment_rownumber(self) -> None:
        """
        Called after a successful fetch from the driver. Keep both counters consistent.
        """
        if self._has_result_set:
            # driver returned one row, so the next row index increments by 1
            self._next_row_index += 1
            # rownumber is last returned row index
            self._rownumber = self._next_row_index - 1
        else:
            raise InterfaceError(
                "Cannot increment rownumber: no active result set.",
                "No active result set.",
            )

    # Will be used when we add support for scrollable cursors
    def _decrement_rownumber(self) -> None:
        """
        Decrement the rownumber by 1.

        This could be used for error recovery or cursor positioning operations.
        """
        if self._has_result_set and self._rownumber >= 0:
            if self._rownumber > 0:
                self._rownumber -= 1
            else:
                self._rownumber = -1
        else:
            raise InterfaceError(
                "Cannot decrement rownumber: no active result set.",
                "No active result set.",
            )

    def _clear_rownumber(self) -> None:
        """
        Clear the rownumber tracking.

        This should be called when the result set is cleared or when the cursor is reset.
        """
        ddbc_bindings._invalidate_native_fetch(self)
        self._json_decode_indices = ()
        self._rownumber = -1
        self._has_result_set = False
        self._skip_increment_for_next_fetch = False

    def __iter__(self) -> Cursor:
        """
        Return the cursor itself as an iterator.

        This allows direct iteration over the cursor after execute():

        for row in cursor.execute("SELECT * FROM table"):
            print(row)
        """
        self._check_closed()
        return self

    def __next__(self) -> Row:
        """
        Fetch the next row when iterating over the cursor.

        Returns:
            The next Row object.

        Raises:
            StopIteration: When no more rows are available.
        """
        self._check_closed()
        row = self.fetchone()
        if row is None:
            raise StopIteration
        return row

    def next(self) -> Row:
        """
        Fetch the next row from the cursor.

        This is an alias for __next__() to maintain compatibility with older code.

        Returns:
            The next Row object.

        Raises:
            StopIteration: When no more rows are available.
        """
        return next(self)

    def _statement_retry_refusal(
        self,
        policy: retry.RetryPolicy,
        attempt: int,
        max_attempts: int,
        sqlstate: Optional[str],
        native_error: Optional[int] = None,
    ) -> Optional[str]:
        """Return why the statement that just failed may not run again, or None if it may.

        The autocommit read is a native call, so it runs last: a dead link (class 08) is
        refused without it, and a cursor that was closed meanwhile is never used again. Any
        exception from that read counts as a refusal (fail closed), so the statement's own
        exception is what the caller sees.
        """
        if attempt >= max_attempts:
            return "the attempt limit was reached"
        if self.closed:
            return "the cursor was closed"
        # A cancelled statement never runs again, even when the policy lists HY008.
        if sqlstate is not None and sqlstate.upper() == "HY008":
            return "the statement was cancelled"
        if not policy.is_retriable_on_same_connection(sqlstate, native_error):
            return (
                "the SQLSTATE or native error is never retried on the same connection"
                if policy.is_retriable(sqlstate, native_error)
                else "the policy does not list the SQLSTATE"
            )
        try:
            autocommit = self._connection.autocommit
        except Exception:  # pylint: disable=broad-exception-caught
            return "the autocommit state could not be read"
        return None if autocommit is True else "autocommit is off"

    def _wait_to_retry_statement(
        self,
        policy: Optional[retry.RetryPolicy],
        attempt: int,
        max_attempts: int,
        error: BaseException,
        wake: Optional[threading.Lock],
        refusal: Optional[str] = None,
    ) -> bool:
        """Wait out the retry delay and return True when the failed statement should run again.

        The SQLSTATE is the ``sqlstate`` attribute of the error the attempt raised, and only of
        an error the driver raised for this statement, as it does for a failed statement on the
        direct and on the prepared path alike. Any other error is never retried: a
        ``RuntimeError`` from the native layer, a ``TypeError`` from parameter conversion, or a
        driver exception that a conversion callback, such as a ``time.isoformat`` override,
        raised itself or let escape from another statement, even with a SQLSTATE the policy
        lists. The driver marks the errors it raises, and each operation clears the mark as the
        error leaves it, so the failure of another statement arrives here unmarked.
        ``refusal`` is a reason the caller already has for not running the statement again; it
        is logged like any other refusal, with no delay and no autocommit read.

        ``wake`` is the lock ``cancel()`` releases; ``_execute`` makes and holds one whenever
        more than one attempt is allowed, the only case that waits, and without one nothing is
        retried. Once it is released the delay ends, the statement does not run again, and this
        raises the ``OperationalError`` with SQLSTATE HY008 that a cancelled statement raises,
        chained to ``error``.

        The checks run once before the delay and once more after it, since the delay is the
        widest window in which another thread could turn autocommit off. Each retry is logged
        at warning level, and so is the attempt that gives up once a retry has been logged. A
        refusal on the first attempt of a code the policy lists, for example with autocommit
        off, is logged at debug level with the reason.
        """
        if policy is None or wake is None or max_attempts == 1:
            return False
        if isinstance(error, Error) and getattr(error, "_from_diagnostics", False):
            sqlstate = error.sqlstate
            native_error = error.native_error
            if refusal is None and sqlstate is None:
                refusal = f"{type(error).__name__} carries no SQLSTATE"
        else:
            sqlstate = None
            native_error = None
            if refusal is None:
                refusal = f"{type(error).__name__} was not raised by the driver for this statement"
        reason = (
            refusal
            if refusal is not None
            else self._statement_retry_refusal(
                policy, attempt, max_attempts, sqlstate, native_error
            )
        )
        announced = attempt > 1
        message = "Statement failed on attempt %d of %d with SQLSTATE %s; not retrying because %s"
        if reason is None:
            delay = policy.compute_delay(attempt)
            logger.warning(
                "Statement attempt %d of %d failed with SQLSTATE %s; retry in %.2f seconds",
                attempt,
                max_attempts,
                sqlstate,
                delay,
            )
            if retry._wait(wake, delay):  # pylint: disable=protected-access
                reason = "the statement was cancelled during the delay"
                logger.warning(message, attempt, max_attempts, sqlstate, reason)
                # The error the native layer raises for a request latched outside an ODBC call,
                # so the operation ends as any cancelled one does.
                raise OperationalError(
                    "Operation canceled",
                    "Cancellation requested for the active operation",
                    sqlstate="HY008",
                ) from error
            reason = self._statement_retry_refusal(
                policy, attempt, max_attempts, sqlstate, native_error
            )
            if reason is None:
                return True
            reason += " (checked again after the delay)"
            announced = True
        details = (attempt, max_attempts, sqlstate or "none", reason)
        if announced:
            logger.warning(message, *details)
        elif policy.is_retriable(sqlstate, native_error) or policy.is_retriable_on_same_connection(
            sqlstate, native_error
        ):
            logger.debug(message, *details)
        return False

    @cursor_operation
    def execute(
        self,
        operation: str,
        *parameters: Any,
        use_prepare: bool = True,
        reset_cursor: bool = True,
        retry_policy: Optional[retry.RetryPolicy] = None,
        skip_non_query_results: bool = False,
    ) -> Cursor:
        """Prepare and execute a synchronous database operation.

        Note:
            Statement retry, when a ``retry_policy`` is active, works as follows. A retried
            statement runs again from its beginning, on the same connection, after
            ``RetryPolicy.compute_delay(attempt)`` seconds. Each retry is logged at warning
            level through the driver logger, without the SQL text or the parameter values,
            and so is the attempt that gives up after a retry, with the reason. The failed
            attempt itself is still logged as any failed execute is.

            It happens only when the connection is in autocommit mode at the moment of
            failure. With autocommit off the statement belongs to a transaction whose state
            the driver cannot see (a deadlock rolls back the whole transaction, a timeout may
            or may not have), so the failure is raised at once and the application retries
            the transaction itself.

            Autocommit on does not make the statement exactly once. A stored procedure or a
            multi statement batch commits each statement as it goes, so work that completed
            before the failure runs again, and a query timeout can land after the server
            committed the statement but before the client saw it. Keeping autocommit off and
            retrying the whole transaction in the application avoids replaying part of a
            transaction, but it is not exactly once either: when the acknowledgement of a
            commit is lost the transaction may have committed, so a write that must not repeat
            needs an idempotency key, or a check of what was committed, before it runs again.
            A transaction opened in SQL text (BEGIN TRANSACTION or SET IMPLICIT_TRANSACTIONS
            ON) while autocommit is on is invisible to the driver.

            Only codes accepted by ``RetryPolicy.is_retriable_on_same_connection()`` are
            retried: class 08, HYT01 and 40003 never are, even if the policy lists them. The
            code is the ``sqlstate`` of an error the driver raised for this statement.
            SQL Server lock timeout (native error 1222) is also retried when the policy lists
            HYT00, without retrying other failures that share its SQLSTATE. The SQLSTATE and
            native number must come from this statement's diagnostic record. Every
            Azure SQL transient service/resource error recognized by ``RetryPolicy`` requires
            a fresh connection and is never replayed here, even if its SQLSTATE is selected.
            The application must establish a new connection and decide whether the operation
            can safely be repeated; this method never reconnects transparently. Any other
            exception is never retried, such as a parameter conversion error raised
            before the statement was sent, or a driver exception that a conversion callback (a
            ``time.isoformat`` override, for example) raised itself or let escape from another
            statement, even with a SQLSTATE the policy lists.

            Attempts after the first run on a fresh statement handle, since the failed
            attempt's handle is released; a parameterized statement is prepared again on it,
            and a parameterless statement is executed directly, as it always is. If no fresh
            handle can be allocated, the statement is not run again and its own error is
            raised. Each attempt is bounded separately by the query timeout, so the wall clock
            time is roughly the timeouts plus the delays. A ``TableValuedParameter`` whose rows
            come from an iterator is never retried, since the first attempt consumed them; rows
            given as a list or tuple are sent again.

            Cursors are not thread safe. The delay lengthens the window in which another
            thread could turn autocommit off, so autocommit, and whether the cursor is still
            open, are checked again after it; if either changed, the statement is not run
            again and the original failure is raised. Closing the cursor or its connection
            from another thread during the delay is refused like any close during an execute.
            ``cancel()`` from another thread during the delay ends it at once: the statement is
            not run again and ``execute()`` raises the ``OperationalError`` with SQLSTATE HY008
            that a cancelled statement raises, with the failure as its ``__cause__``. A
            cancelled statement is never retried, even if the policy lists HY008.

            ``Connection.execute()`` runs on a new cursor with no policy, so it never
            retries, and bulk copy does not go through ``execute()``. ``executemany()`` and
            ``Connection.batch_execute()`` make no retry decision of their own, but any
            ``execute()`` they run on a cursor that carries a policy follows it:
            ``executemany()`` when it falls back to one row at a time for values sent as
            data at execution, and ``batch_execute()`` given a ``reuse_cursor``. To make one
            call a single attempt on a cursor that has a policy, pass
            ``retry_policy=RetryPolicy(max_attempts=1)``; ``retry_policy=None`` means the
            cursor's own policy.

            When ``skip_non_query_results`` is enabled, execution advances past leading
            zero-column results to the first tabular result, including an empty one.
            Consumed counts are available in ``skipped_rowcounts``; later results still
            require ``nextset()``. Advancement errors propagate without retrying execution.

        Args:
            operation: SQL query or command.
            parameters: Sequence of parameters to bind.
            use_prepare: Whether to use SQLPrepareW (default) or SQLExecDirectW.
            reset_cursor: Whether to reset the cursor before execution.
            retry_policy: Policy for retrying this statement when it fails with a transient
                SQLSTATE. Overrides the policy the cursor was created with for this call only.
                None (default) uses the cursor's policy, and a cursor created without one makes
                a single attempt, exactly as before. The ``retry_policy`` given to ``connect()``
                is never used here.
            skip_non_query_results: Whether to skip leading zero-column results.

        Raises:
            TypeError: If ``retry_policy`` is neither None nor a ``RetryPolicy``, or
                ``skip_non_query_results`` is not a bool.
        """
        if not isinstance(skip_non_query_results, bool):
            raise TypeError("skip_non_query_results must be a bool")
        return self._execute(
            operation,
            *parameters,
            use_prepare=use_prepare,
            reset_cursor=reset_cursor,
            retry_policy=retry_policy,
            skip_non_query_results=skip_non_query_results,
        )

    def _skip_non_query_results(self) -> None:
        """Advance within the existing execute operation, preserving diagnostics."""
        counts: list[int | None] = []
        self._skipped_rowcounts = counts
        while True:
            column_count = ddbc_bindings.DDBCSQLNumResultCols(self.hstmt, self.messages)
            if column_count:
                column_metadata: list[ColumnMetadata] = []
                ret = ddbc_bindings.DDBCSQLDescribeCol(self.hstmt, column_metadata, self.messages)
                check_error(ddbc_sql_const.SQL_HANDLE_STMT.value, self.hstmt, ret)
                self._initialize_description(column_metadata)
                return

            count = ddbc_bindings.DDBCSQLRowCount(self.hstmt, self.messages, checked=True)
            counts.append(None if count == -1 else count)
            ret = ddbc_bindings.DDBCSQLMoreResults(self.hstmt)
            check_error(ddbc_sql_const.SQL_HANDLE_STMT.value, self.hstmt, ret)
            self._capture_diagnostics(ret)
            if ret == ddbc_sql_const.SQL_NO_DATA.value:
                self._initialize_description(None)
                return

    def _execute(  # pylint: disable=too-many-locals,too-many-branches,too-many-statements
        self,
        operation: str,
        *parameters: Any,
        use_prepare: bool = True,
        reset_cursor: bool = True,
        retry_policy: Optional[retry.RetryPolicy] = None,
        skip_non_query_results: bool = False,
    ) -> "Cursor":
        """
        Prepare and execute a database operation (query or command).

        Args:
            operation: SQL query or command.
            parameters: Sequence of parameters to bind.
            use_prepare: Whether to use SQLPrepareW (default) or SQLExecDirectW.
            reset_cursor: Whether to reset the cursor before execution.
            retry_policy: See ``execute()``.
            skip_non_query_results: Whether to skip leading zero-column results.
        """
        logger.debug(
            "execute: Starting - operation_length=%d, param_count=%d, use_prepare=%s",
            len(operation),
            len(parameters),
            str(use_prepare),
        )

        # Log the actual query being executed
        logger.debug("Executing query: %s", operation)

        self._check_closed()  # Check if the cursor is closed
        if retry_policy is not None and not isinstance(retry_policy, retry.RetryPolicy):
            raise TypeError(
                "retry_policy must be a RetryPolicy instance or None, "
                f"got {type(retry_policy).__name__}"
            )
        # The policy passed to this call wins over the cursor's own. getattr keeps a Cursor
        # built with __new__ and no __init__ on the single attempt path, as close() already
        # tolerates such objects.
        policy = retry_policy if retry_policy is not None else getattr(self, "_retry_policy", None)
        self._skipped_rowcounts = None
        if reset_cursor:
            if self.hstmt:
                self._soft_reset_cursor()
            else:
                self._reset_cursor()
        else:
            # Close just the ODBC cursor (not the statement handle) so the
            # prepared plan can be reused.  SQLFreeStmt(SQL_CLOSE) releases
            # the cursor associated with hstmt without destroying the
            # prepared statement, which is the standard ODBC pattern for
            # re-executing a prepared query.
            self._procedure_results = None
            self._procedure_rows = None
            if self.hstmt:
                logger.debug("execute: Closing cursor for re-execution (reset_cursor=False)")
                self.hstmt._close_cursor()
                self._clear_rownumber()

        self._execution_json_output = self._json_output
        # Clear any previous messages
        self.messages = []

        # Auto-detect and convert parameter style if needed
        # Supports both qmark (?) and pyformat (%(name)s)
        # Note: parameters is always a tuple due to *parameters in method signature
        #
        # Parameter Passing Rules (handling ambiguity):
        #
        # 1. Single value:
        #    cursor.execute("SELECT ?", 42)
        #    → parameters = (42,)
        #    → Wrapped as single parameter
        #
        # 2. Multiple values (two equivalent ways):
        #    cursor.execute("SELECT ?, ?", 1, 2)        # Varargs
        #    cursor.execute("SELECT ?, ?", (1, 2))      # Tuple
        #    → Both result in parameters = (1, 2) or ((1, 2),)
        #    → If single tuple/list/dict arg, it's unwrapped
        #
        # 3. Dict for named parameters:
        #    cursor.execute("SELECT %(id)s", {"id": 42})
        #    → parameters = ({"id": 42},)
        #    → Unwrapped to {"id": 42}, then converted to qmark style
        #
        # Important: If you pass a tuple/list/dict as the ONLY argument,
        # it will be unwrapped for parameter binding. This means you cannot
        # pass a tuple as a single scalar parameter value. A TVP is explicitly
        # wrapped in TableValuedParameter and remains one parameter.
        with perf_phase("py::execute::param_prep"):
            if parameters:
                # Check if single parameter is a nested container that should be unwrapped
                # e.g., execute("SELECT ?", (value,)) vs execute("SELECT ?, ?", ((1, 2),))
                if isinstance(parameters, tuple) and len(parameters) == 1:
                    if isinstance(parameters[0], (tuple, list, dict)):
                        actual_params = parameters[0]
                    elif isinstance(parameters[0], Row):
                        # A Row (e.g. from fetchone()) is a sequence of column values.
                        # Normalize it to a tuple so the downstream binding logic, which
                        # only handles tuple/list/dict, can unwrap it into individual
                        # parameters instead of treating the whole Row as one value.
                        actual_params = tuple(parameters[0])
                    else:
                        actual_params = parameters
                else:
                    actual_params = parameters

                # Skip detect_and_convert_parameters when re-executing the same SQL —
                # the parameter style (qmark vs pyformat) won't change between calls.
                if operation == self.last_executed_stmt and isinstance(
                    actual_params, (tuple, list)
                ):
                    bound_parameters = list(actual_params)
                else:
                    operation, converted_params = detect_and_convert_parameters(
                        operation, actual_params
                    )
                    bound_parameters = list(converted_params)
            else:
                bound_parameters = []

        # Classic-provider JSON validation belongs to the native binder. Only the
        # alternate provider needs this pre-dispatch scan to reject JSON routing.
        if (
            (bound_parameters or self._inputsizes)
            and ProviderManager.effective() != "msodbcsql18"
            and (
                any(isinstance(value, _optional_types.json_type) for value in bound_parameters)
                or (
                    self._inputsizes
                    and any(
                        size and size[0] == ddbc_sql_const.SQL_SS_JSON.value
                        for size in self._inputsizes
                    )
                )
            )
        ):
            self._require_json_provider()

        # Getting encoding setting
        encoding_settings = self._get_encoding_settings()

        # Validate that inputsizes matches parameter count if both are present
        if bound_parameters and self._inputsizes:
            if any(isinstance(parameter, TableValuedParameter) for parameter in bound_parameters):
                raise NotSupportedError(
                    "setinputsizes does not support table-valued parameters",
                    "Remove setinputsizes for statements that pass TVP rows",
                )
            if len(self._inputsizes) != len(bound_parameters):

                warnings.warn(
                    f"Number of input sizes ({len(self._inputsizes)}) does not match "
                    f"number of parameters ({len(bound_parameters)}). "
                    f"This may lead to unexpected behavior.",
                    Warning,
                )

        # Prepare caching: skip SQLPrepare when re-executing the same SQL
        # with parameters. The HSTMT is reused via _soft_reset_cursor, so the
        # server-side plan from the previous SQLPrepare is still valid.
        same_sql = (
            bound_parameters and operation == self.last_executed_stmt and self.is_stmt_prepared[0]
        )
        if not same_sql:
            self.is_stmt_prepared = [False]
        effective_use_prepare = use_prepare and not same_sql

        # Statement retry wraps only the native call and its error check; everything above ran
        # once. Without a policy this is a single attempt through the same calls as before
        # retry_policy existed.
        max_attempts = policy.max_attempts if policy is not None else 1
        # The native type detector rewrites list slots in place, so a retried attempt binds a
        # fresh list built from the values as they were before the first attempt.
        pristine = tuple(bound_parameters) if max_attempts > 1 else ()
        # A TVP reads its rows from the row source on every execution, so rows from an iterator
        # are gone after the first attempt and a retry would send an empty table.
        rows_refusal = (
            "a table-valued parameter reads its rows from an iterator"
            if max_attempts > 1
            and any(
                isinstance(parameter, TableValuedParameter) and isinstance(parameter.rows, Iterator)
                for parameter in bound_parameters
            )
            else None
        )
        # cancel() releases this lock to end a retry delay early. It latches the request first
        # and only then reads the lock under the admission lock. If it reads before the lock is
        # published here, the latched request fails the first attempt's ODBC call with HY008,
        # which is never retried, so nothing waits on this lock.
        wake: Optional[threading.Lock] = None
        if max_attempts > 1:
            wake = threading.Lock()
            # Held across the attempts and released by cancel(), so a with block cannot hold it.
            wake.acquire()  # pylint: disable=consider-using-with
            with self.connection._query_state.lock:
                self._retry_wake = wake
        for attempt in range(1, max_attempts + 1):
            if attempt > 1:
                # _reset_cursor replaced the statement handle and the is_stmt_prepared list,
                # so the plan from the failed attempt is gone and the native layer refuses to
                # execute an unprepared statement; prepare again on the fresh handle.
                bound_parameters = list(pristine)
                effective_use_prepare = True
            self._executing = True
            statement_executed = False
            try:
                with perf_phase("py::execute::cpp_call"):
                    if bound_parameters:
                        if any(
                            isinstance(parameter, TableValuedParameter)
                            for parameter in bound_parameters
                        ):
                            if ProviderManager.effective() == PROVIDER_MSSQL_ODBC:
                                raise NotSupportedError(
                                    "Table-valued parameters are not supported by "
                                    "the mssql-odbc provider",
                                    "Use the default msodbcsql18 provider for TVP statements",
                                )
                        ret = ddbc_bindings.DDBCSQLExecute(
                            self.hstmt,
                            operation,
                            bound_parameters,
                            self._inputsizes,
                            self.is_stmt_prepared,
                            effective_use_prepare,
                            encoding_settings,
                        )
                    else:
                        ret = ddbc_bindings.DDBCSQLExecDirect(self.hstmt, operation)
                # Check for errors but don't raise exceptions for info/warning messages
                check_error(ddbc_sql_const.SQL_HANDLE_STMT.value, self.hstmt, ret)
                statement_executed = True
                if skip_non_query_results:
                    # Preserve execution diagnostics before metadata calls replace them.
                    self._capture_diagnostics(ret)
                    self._skip_non_query_results()
            except BaseException as e:  # Reset even when a TVP iterator raises KeyboardInterrupt.
                logger.warning("Execute failed, resetting cursor: %s", e)
                refusal = (
                    "the statement succeeded and result advancement failed"
                    if statement_executed
                    else rows_refusal
                )
                if skip_non_query_results:
                    self.description = None
                    self._column_sql_types = None
                    self.rowcount = -1
                    self.last_executed_stmt = ""
                    self._json_decode_indices = ()
                    self._cached_column_map = None
                    self._cached_column_map_lower = None
                    self._cached_converter_map = None
                    self._uuid_str_indices = None
                try:
                    if skip_non_query_results:
                        # Failed native parameter execution already frees its handle.
                        # Advancement still owns a live handle and requires checked cleanup.
                        self._reset_cursor(checked=statement_executed)
                    else:
                        self._reset_cursor()
                except BaseException as cleanup_error:
                    if not skip_non_query_results and not isinstance(cleanup_error, Exception):
                        raise
                    # A callback may have closed the connection. Preserve its
                    # original error instead of replacing it with an allocation error.
                    logger.warning("Cursor recovery failed: %s", cleanup_error)
                    # With no statement handle there is nothing to run again; after a retry
                    # the attempt that gives up is still logged with this reason.
                    refusal = f"the cursor could not be reset ({type(cleanup_error).__name__})"
                    if skip_non_query_results:
                        try:
                            _discard_connection(self.connection)
                        except BaseException as discard_error:
                            logger.error(
                                "Discarding failed execution connection failed: %s", discard_error
                            )
                # The SQLSTATE is read from the raised error only when the driver raised it for
                # this statement, as the native execute does for most parameterized failures and
                # check_error does for the rest.
                if not self._wait_to_retry_statement(
                    policy, attempt, max_attempts, e, wake, refusal
                ):
                    if skip_non_query_results:
                        self._reset_inputsizes()
                    raise
                continue
            finally:
                self._executing = False
            break

        # Capture any diagnostic messages (SQL_SUCCESS_WITH_INFO, etc.)
        with perf_phase("py::execute::diag_records"):
            if not skip_non_query_results:
                self._capture_diagnostics(ret)

        self.last_executed_stmt = operation

        with perf_phase("py::execute::post_execute"):
            if not skip_non_query_results:
                # Update rowcount after execution
                # TODO: rowcount return code from SQL needs to be handled
                self.rowcount = ddbc_bindings.DDBCSQLRowCount(self.hstmt)

                # Initialize description after execution
                # After successful execution, initialize description if there are results
                column_metadata: list[ColumnMetadata] = []
                try:
                    ddbc_bindings.DDBCSQLDescribeCol(self.hstmt, column_metadata)
                    self._initialize_description(column_metadata)
                except Exception as e:  # pylint: disable=broad-exception-caught
                    # If describe fails, it's likely there are no results (e.g., for INSERT)
                    self.description = None
                    self._column_sql_types = None

        # Reset rownumber for new result set (only for SELECT statements)
        if self.description:  # If we have column descriptions, it's likely a SELECT
            self.rowcount = -1
            self._reset_rownumber()
            # Pre-build column map and converter map
            self._cached_column_map = {
                col_desc[0]: i for i, col_desc in enumerate(self.description)
            }
            self._cached_column_map_lower = (
                {k.lower(): v for k, v in self._cached_column_map.items()}
                if get_settings().lowercase
                else None
            )
            self._cached_converter_map = self._build_converter_map()
            self._uuid_str_indices = self._compute_uuid_str_indices()
        else:
            self.rowcount = (
                -1 if skip_non_query_results else ddbc_bindings.DDBCSQLRowCount(self.hstmt)
            )
            self._clear_rownumber()
            self._cached_column_map = None
            self._cached_column_map_lower = None
            self._cached_converter_map = None
            self._uuid_str_indices = None

        self._reset_inputsizes()  # Reset input sizes after execution
        # Return self for method chaining
        return self

    def _prepare_metadata_result_set(  # pylint: disable=too-many-statements
        self,
        column_metadata: list[ColumnMetadata] | None = None,
        fallback_description: _Description | None = None,
        specialized_mapping: Mapping[str, int] | None = None,
    ) -> Cursor:
        """
        Prepares a metadata result set by:
        1. Retrieving column metadata if not provided
        2. Initializing the description attribute
        3. Setting up column name mappings (including any specialized aliases)
           so the standard fetch methods return rows keyed by catalog columns

        Args:
            column_metadata (list, optional): Pre-fetched column metadata.
                                             If None, it will be retrieved.
            fallback_description (list, optional): Fallback description to use if
                                                  metadata retrieval fails.
            specialized_mapping (dict, optional): Custom column mapping for special cases.

        Returns:
            Cursor: Self, for method chaining
        """
        # Retrieve column metadata if not provided
        if column_metadata is None:
            column_metadata = []
            try:
                ddbc_bindings.DDBCSQLDescribeCol(self.hstmt, column_metadata)
            except InterfaceError as e:
                logger.warning(f"Driver interface error during metadata retrieval: {e}")
            except Exception as e:  # pylint: disable=broad-exception-caught
                # Log the exception with appropriate context
                logger.warning(
                    f"Failed to retrieve column metadata: {e}. "
                    f"Using standard ODBC column definitions instead.",
                )

        # Initialize the description attribute with the column metadata
        self._initialize_description(column_metadata)

        # Use fallback description if provided and current description is empty
        if not self.description and fallback_description:
            self.description = fallback_description

        # Build the converter map so output converters (including integer SQL-type
        # keys) apply to metadata result sets consistently with normal result sets.
        # See GH #684.
        self._cached_converter_map = self._build_converter_map()

        # Build the column-name -> index map for this metadata result set.
        # Both the exact name and its lowercase alias are stored so that rows
        # support case-insensitive lookup regardless of the global ``lowercase``
        # setting (catalog column names are well-known and case-stable).
        # ``self.description`` is None when DDBCSQLDescribeCol failed above and no
        # fallback_description was supplied (e.g. getTypeInfo()); guard with ``or ()``
        # so the cursor simply yields no rows instead of raising TypeError here.
        column_map = {}
        for i, (name, *_) in enumerate(self.description or ()):
            column_map[name] = i
            column_map[name.lower()] = i

        # Some catalog helpers expose additional friendly aliases (e.g. ODBC 2.x
        # vs 3.x column names) via a specialized mapping. Merge them in so they
        # resolve to the same column indices.
        if specialized_mapping:
            column_map.update(specialized_mapping)

        # Route the map through the shared fetch path. The standard fetchone/
        # fetchmany/fetchall methods read these cached maps when constructing Row
        # objects, so metadata rows pick up the catalog column names without any
        # per-call method reassignment (the previous approach broke static type
        # checking - see GH #620).
        self._cached_column_map = column_map
        # Mirror execute(): when ``lowercase`` is enabled the description names are
        # already lowercased, so build the lowercase lookup map (including any
        # specialized aliases) to keep case-insensitive access working for catalog
        # rows (e.g. row.TABLE_NAME when lowercase=True).
        self._cached_column_map_lower = (
            {k.lower(): v for k, v in column_map.items()} if get_settings().lowercase else None
        )

        # Initialize rownumber tracking so fetchone() and iteration work
        self._reset_rownumber()

        # Metadata methods produce a new result set, so rowcount is unknown
        # until rows are fetched. Reset it to avoid exposing a stale value
        # from a previous statement.
        self.rowcount = -1

        # Return the cursor itself for method chaining
        return self

    @uncancellable_cursor_operation
    def getTypeInfo(self, sqlType: int | None = None) -> Cursor:
        """
        Executes SQLGetTypeInfo and creates a result set with information about
        the specified data type or all data types supported by the ODBC driver if not specified.
        """
        self._check_closed()
        self._reset_cursor()

        sql_all_types = 0  # SQL_ALL_TYPES = 0

        try:
            # Get information about data types
            ret = ddbc_bindings.DDBCSQLGetTypeInfo(
                self.hstmt, sqlType if sqlType is not None else sql_all_types
            )
            check_error(ddbc_sql_const.SQL_HANDLE_STMT.value, self.hstmt, ret)

            # Use the helper method to prepare the result set
            return self._prepare_metadata_result_set()
        except Exception as e:  # pylint: disable=broad-exception-caught
            self._reset_cursor()
            raise e

    @uncancellable_cursor_operation
    def procedures(
        self, procedure: str | None = None, catalog: str | None = None, schema: str | None = None
    ) -> Cursor:
        """
        Executes SQLProcedures and creates a result set of information about procedures
        in the data source.

        Args:
            procedure (str, optional): Procedure name pattern. Default is None (all procedures).
            catalog (str, optional): Catalog name pattern. Default is None (current catalog).
            schema (str, optional): Schema name pattern. Default is None (all schemas).
        """
        self._check_closed()
        self._reset_cursor()

        # Call the SQLProcedures function
        retcode = ddbc_bindings.DDBCSQLProcedures(self.hstmt, catalog, schema, procedure)
        check_error(ddbc_sql_const.SQL_HANDLE_STMT.value, self.hstmt, retcode)

        # Define fallback description for procedures
        fallback_description: _Description = [
            ("procedure_cat", str, None, 128, 128, 0, True),
            ("procedure_schem", str, None, 128, 128, 0, True),
            ("procedure_name", str, None, 128, 128, 0, False),
            ("num_input_params", int, None, 10, 10, 0, True),
            ("num_output_params", int, None, 10, 10, 0, True),
            ("num_result_sets", int, None, 10, 10, 0, True),
            ("remarks", str, None, 254, 254, 0, True),
            ("procedure_type", int, None, 10, 10, 0, False),
        ]

        # Use the helper method to prepare the result set
        return self._prepare_metadata_result_set(fallback_description=fallback_description)

    @uncancellable_cursor_operation
    def primaryKeys(
        self, table: str, catalog: str | None = None, schema: str | None = None
    ) -> Cursor:
        """
        Creates a result set of column names that make up the primary key for a table
        by executing the SQLPrimaryKeys function.

        Args:
            table (str): The name of the table
            catalog (str, optional): The catalog name (database). Defaults to None.
            schema (str, optional): The schema name. Defaults to None.
        """
        self._check_closed()
        self._reset_cursor()

        if not table:
            raise ProgrammingError("Table name must be specified", "HY000")

        # Call the SQLPrimaryKeys function
        retcode = ddbc_bindings.DDBCSQLPrimaryKeys(self.hstmt, catalog, schema, table)
        check_error(ddbc_sql_const.SQL_HANDLE_STMT.value, self.hstmt, retcode)

        # Define fallback description for primary keys
        fallback_description: _Description = [
            ("table_cat", str, None, 128, 128, 0, True),
            ("table_schem", str, None, 128, 128, 0, True),
            ("table_name", str, None, 128, 128, 0, False),
            ("column_name", str, None, 128, 128, 0, False),
            ("key_seq", int, None, 10, 10, 0, False),
            ("pk_name", str, None, 128, 128, 0, True),
        ]

        # Use the helper method to prepare the result set
        return self._prepare_metadata_result_set(fallback_description=fallback_description)

    @uncancellable_cursor_operation
    def foreignKeys(  # pylint: disable=too-many-arguments,too-many-positional-arguments
        self,
        table: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        foreignTable: str | None = None,
        foreignCatalog: str | None = None,
        foreignSchema: str | None = None,
    ) -> Cursor:
        """
        Executes the SQLForeignKeys function and creates a result set of column names
        that are foreign keys.

        This function returns:
        1. Foreign keys in the specified table that reference primary keys in other tables, OR
        2. Foreign keys in other tables that reference the primary key in the specified table
        """
        self._check_closed()
        self._reset_cursor()

        # Check if we have at least one table specified
        if table is None and foreignTable is None:
            raise ProgrammingError("Either table or foreignTable must be specified", "HY000")

        # Call the SQLForeignKeys function
        retcode = ddbc_bindings.DDBCSQLForeignKeys(
            self.hstmt,
            foreignCatalog,
            foreignSchema,
            foreignTable,
            catalog,
            schema,
            table,
        )
        check_error(ddbc_sql_const.SQL_HANDLE_STMT.value, self.hstmt, retcode)

        # Define fallback description for foreign keys
        fallback_description: _Description = [
            ("pktable_cat", str, None, 128, 128, 0, True),
            ("pktable_schem", str, None, 128, 128, 0, True),
            ("pktable_name", str, None, 128, 128, 0, False),
            ("pkcolumn_name", str, None, 128, 128, 0, False),
            ("fktable_cat", str, None, 128, 128, 0, True),
            ("fktable_schem", str, None, 128, 128, 0, True),
            ("fktable_name", str, None, 128, 128, 0, False),
            ("fkcolumn_name", str, None, 128, 128, 0, False),
            ("key_seq", int, None, 10, 10, 0, False),
            ("update_rule", int, None, 10, 10, 0, False),
            ("delete_rule", int, None, 10, 10, 0, False),
            ("fk_name", str, None, 128, 128, 0, True),
            ("pk_name", str, None, 128, 128, 0, True),
            ("deferrability", int, None, 10, 10, 0, False),
        ]

        # Use the helper method to prepare the result set
        return self._prepare_metadata_result_set(fallback_description=fallback_description)

    @uncancellable_cursor_operation
    def rowIdColumns(
        self,
        table: str,
        catalog: str | None = None,
        schema: str | None = None,
        nullable: bool = True,
    ) -> Cursor:
        """
        Executes SQLSpecialColumns with SQL_BEST_ROWID which creates a result set of
        columns that uniquely identify a row.
        """
        self._check_closed()
        self._reset_cursor()

        if not table:
            raise ProgrammingError("Table name must be specified", "HY000")

        # Set the identifier type and options
        identifier_type = ddbc_sql_const.SQL_BEST_ROWID.value
        scope = ddbc_sql_const.SQL_SCOPE_CURROW.value
        nullable_flag = (
            ddbc_sql_const.SQL_NULLABLE.value if nullable else ddbc_sql_const.SQL_NO_NULLS.value
        )

        # Call the SQLSpecialColumns function
        retcode = ddbc_bindings.DDBCSQLSpecialColumns(
            self.hstmt, identifier_type, catalog, schema, table, scope, nullable_flag
        )
        check_error(ddbc_sql_const.SQL_HANDLE_STMT.value, self.hstmt, retcode)

        # Define fallback description for special columns
        fallback_description: _Description = [
            ("scope", int, None, 10, 10, 0, False),
            ("column_name", str, None, 128, 128, 0, False),
            ("data_type", int, None, 10, 10, 0, False),
            ("type_name", str, None, 128, 128, 0, False),
            ("column_size", int, None, 10, 10, 0, False),
            ("buffer_length", int, None, 10, 10, 0, False),
            ("decimal_digits", int, None, 10, 10, 0, True),
            ("pseudo_column", int, None, 10, 10, 0, False),
        ]

        # Use the helper method to prepare the result set
        return self._prepare_metadata_result_set(fallback_description=fallback_description)

    @uncancellable_cursor_operation
    def rowVerColumns(
        self,
        table: str,
        catalog: str | None = None,
        schema: str | None = None,
        nullable: bool = True,
    ) -> Cursor:
        """
        Executes SQLSpecialColumns with SQL_ROWVER which creates a result set of
        columns that are automatically updated when any value in the row is updated.
        """
        self._check_closed()
        self._reset_cursor()

        if not table:
            raise ProgrammingError("Table name must be specified", "HY000")

        # Set the identifier type and options
        identifier_type = ddbc_sql_const.SQL_ROWVER.value
        scope = ddbc_sql_const.SQL_SCOPE_CURROW.value
        nullable_flag = (
            ddbc_sql_const.SQL_NULLABLE.value if nullable else ddbc_sql_const.SQL_NO_NULLS.value
        )

        # Call the SQLSpecialColumns function
        retcode = ddbc_bindings.DDBCSQLSpecialColumns(
            self.hstmt, identifier_type, catalog, schema, table, scope, nullable_flag
        )
        check_error(ddbc_sql_const.SQL_HANDLE_STMT.value, self.hstmt, retcode)

        # Same fallback description as rowIdColumns
        fallback_description: _Description = [
            ("scope", int, None, 10, 10, 0, False),
            ("column_name", str, None, 128, 128, 0, False),
            ("data_type", int, None, 10, 10, 0, False),
            ("type_name", str, None, 128, 128, 0, False),
            ("column_size", int, None, 10, 10, 0, False),
            ("buffer_length", int, None, 10, 10, 0, False),
            ("decimal_digits", int, None, 10, 10, 0, True),
            ("pseudo_column", int, None, 10, 10, 0, False),
        ]

        # Use the helper method to prepare the result set
        return self._prepare_metadata_result_set(fallback_description=fallback_description)

    @uncancellable_cursor_operation
    def statistics(  # pylint: disable=too-many-arguments,too-many-positional-arguments
        self,
        table: str,
        catalog: str | None = None,
        schema: str | None = None,
        unique: bool = False,
        quick: bool = True,
    ) -> "Cursor":
        """
        Creates a result set of statistics about a single table and the indexes associated
        with the table by executing SQLStatistics.
        """
        self._check_closed()
        self._reset_cursor()

        if not table:
            raise ProgrammingError("Table name is required", "HY000")

        # Set unique and quick flags
        unique_option = (
            ddbc_sql_const.SQL_INDEX_UNIQUE.value if unique else ddbc_sql_const.SQL_INDEX_ALL.value
        )
        reserved_option = (
            ddbc_sql_const.SQL_QUICK.value if quick else ddbc_sql_const.SQL_ENSURE.value
        )

        # Call the SQLStatistics function
        retcode = ddbc_bindings.DDBCSQLStatistics(
            self.hstmt, catalog, schema, table, unique_option, reserved_option
        )
        check_error(ddbc_sql_const.SQL_HANDLE_STMT.value, self.hstmt, retcode)

        # Define fallback description for statistics
        fallback_description: _Description = [
            ("table_cat", str, None, 128, 128, 0, True),
            ("table_schem", str, None, 128, 128, 0, True),
            ("table_name", str, None, 128, 128, 0, False),
            ("non_unique", bool, None, 1, 1, 0, False),
            ("index_qualifier", str, None, 128, 128, 0, True),
            ("index_name", str, None, 128, 128, 0, True),
            ("type", int, None, 10, 10, 0, False),
            ("ordinal_position", int, None, 10, 10, 0, False),
            ("column_name", str, None, 128, 128, 0, True),
            ("asc_or_desc", str, None, 1, 1, 0, True),
            ("cardinality", int, None, 20, 20, 0, True),
            ("pages", int, None, 20, 20, 0, True),
            ("filter_condition", str, None, 128, 128, 0, True),
        ]

        # Use the helper method to prepare the result set
        return self._prepare_metadata_result_set(fallback_description=fallback_description)

    @uncancellable_cursor_operation
    def columns(
        self,
        table: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        column: str | None = None,
    ) -> Cursor:
        """
        Creates a result set of column information in the specified tables
        using the SQLColumns function.
        """
        self._check_closed()
        self._reset_cursor()

        # Call the SQLColumns function
        retcode = ddbc_bindings.DDBCSQLColumns(self.hstmt, catalog, schema, table, column)
        check_error(ddbc_sql_const.SQL_HANDLE_STMT.value, self.hstmt, retcode)

        # Define fallback description for columns
        fallback_description: _Description = [
            ("table_cat", str, None, 128, 128, 0, True),
            ("table_schem", str, None, 128, 128, 0, True),
            ("table_name", str, None, 128, 128, 0, False),
            ("column_name", str, None, 128, 128, 0, False),
            ("data_type", int, None, 10, 10, 0, False),
            ("type_name", str, None, 128, 128, 0, False),
            ("column_size", int, None, 10, 10, 0, True),
            ("buffer_length", int, None, 10, 10, 0, True),
            ("decimal_digits", int, None, 10, 10, 0, True),
            ("num_prec_radix", int, None, 10, 10, 0, True),
            ("nullable", int, None, 10, 10, 0, False),
            ("remarks", str, None, 254, 254, 0, True),
            ("column_def", str, None, 254, 254, 0, True),
            ("sql_data_type", int, None, 10, 10, 0, False),
            ("sql_datetime_sub", int, None, 10, 10, 0, True),
            ("char_octet_length", int, None, 10, 10, 0, True),
            ("ordinal_position", int, None, 10, 10, 0, False),
            ("is_nullable", str, None, 254, 254, 0, True),
        ]

        # Use the helper method to prepare the result set
        return self._prepare_metadata_result_set(fallback_description=fallback_description)

    def _transpose_rowwise_to_columnwise(
        self,
        seq_of_parameters: Sequence[Sequence[Any]],
    ) -> tuple[list[list[Any]], int]:
        """
        Convert sequence of rows (row-wise) into list of columns (column-wise),
        for array binding via ODBC. Works with both iterables and generators.

        Args:
            seq_of_parameters: Sequence of sequences or mappings of parameters.

        Returns:
            tuple: (columnwise_data, row_count)
        """
        columnwise: list[list[Any]] = []
        first_row = True
        row_count = 0

        for row in seq_of_parameters:
            row_count += 1
            if first_row:
                # Initialize columnwise lists based on first row
                num_params = len(row)
                columnwise = [[] for _ in range(num_params)]
                first_row = False
            else:
                # Validate row size consistency
                if len(row) != num_params:
                    raise ValueError("Inconsistent parameter row size in executemany()")

            # Add each value to its column list
            for i, val in enumerate(row):
                columnwise[i].append(val)

        return columnwise, row_count

    def _compute_column_type(
        self, column: Sequence[Any]
    ) -> tuple[Any, int | None, int | None, int]:
        """
        Determine representative value and integer min/max for a column.

        Returns:
            sample_value: Representative value for type inference and modified_row.
                A Json value takes precedence so mixed JSON columns are validated.
            min_val: Minimum for integers (None otherwise).
            max_val: Maximum for integers (None otherwise).
            max_decimal_formatted_len: Maximum len(format(d, 'f')) across all
                Decimal values in the column (0 when no Decimals are present).
                Used by executemany to size numeric text buffers independently
                of SQL precision (e.g. positive sample vs negative row value).

        Raises:
            ValueError: If any Decimal value is NaN or infinite.
        """
        non_nulls = [v for v in column if v is not None]
        if not non_nulls:
            return None, None, None, 0
        # A vector-only column needs shape validation, not scalar inference.
        vector_type = _optional_types.vector_type
        if type(non_nulls[0]) is vector_type:
            sample = non_nulls[0]
            if any(type(v) is not vector_type for v in non_nulls):
                raise TypeError("Vector batch columns must contain only Vector or None")
            if any(
                v.dimensions != sample.dimensions or v.base_type != sample.base_type
                for v in non_nulls
            ):
                raise ValueError("Vector batch dimensions and subtype must agree")
            return sample, None, None, 0

        int_values: list[int] = []
        json_value = None
        for v in non_nulls:
            if isinstance(v, int):
                int_values.append(v)
            elif type(v) is vector_type:
                raise TypeError("Vector batch columns must contain only Vector or None")
            elif isinstance(v, decimal.Decimal):
                if not v.is_finite():
                    raise ValueError(
                        "Cannot infer precision/scale from non-finite Decimal (NaN/Infinity)"
                    )
            elif isinstance(v, _optional_types.json_type):
                json_value = v
        if json_value is not None:
            return json_value, None, None, 0
        if int_values:
            min_val, max_val = min(int_values), max(int_values)
            sample_value: Any = max(
                int_values, key=lambda value: (abs(value), not isinstance(value, bool))
            )
            return sample_value, min_val, max_val, 0

        sample_value = None
        max_decimal_formatted_len = 0
        for v in non_nulls:
            if isinstance(v, decimal.Decimal):
                max_decimal_formatted_len = max(max_decimal_formatted_len, len(format(v, "f")))
            if not sample_value:
                sample_value = v
            elif isinstance(v, (str, bytes, bytearray)) and isinstance(
                sample_value, (str, bytes, bytearray)
            ):
                # For string/binary objects, prefer the longer one
                # Use safe length comparison to avoid exceptions from custom __len__ implementations
                try:
                    if len(v) > len(sample_value):
                        sample_value = v
                except (TypeError, ValueError, AttributeError):
                    # If length comparison fails, keep the current sample_value
                    pass
            elif isinstance(v, decimal.Decimal) and isinstance(sample_value, decimal.Decimal):
                # For Decimal objects, prefer the one that requires higher precision or scale
                v_tuple = v.as_tuple()
                sample_tuple = sample_value.as_tuple()
                v_exponent = cast(int, v_tuple.exponent)
                sample_exponent = cast(int, sample_tuple.exponent)

                # Calculate precision (total significant digits) and scale (decimal places)
                # For a number like 0.000123456789, we need precision = 9, scale = 12
                # The precision is the number of significant digits (len(digits))
                # The scale is the number of decimal places needed to represent the number

                v_precision = len(v_tuple.digits)
                if v_exponent < 0:
                    v_scale = -v_exponent
                else:
                    v_scale = 0

                sample_precision = len(sample_tuple.digits)
                if sample_exponent < 0:
                    sample_scale = -sample_exponent
                else:
                    sample_scale = 0

                # For SQL DECIMAL(precision, scale), we need:
                # precision >= number of significant digits
                # scale >= number of decimal places
                # For 0.000123456789: precision needs to be at least 12 (to accommodate 12 decimal places)
                # So we need to adjust precision to be at least as large as scale
                v_required_precision = max(v_precision, v_scale)
                sample_required_precision = max(sample_precision, sample_scale)

                # Prefer the decimal that requires higher precision or scale
                # This ensures we can accommodate all values in the column
                if v_required_precision > sample_required_precision or (
                    v_required_precision == sample_required_precision and v_scale > sample_scale
                ):
                    sample_value = v
            elif isinstance(v, decimal.Decimal) and not isinstance(sample_value, decimal.Decimal):
                # If comparing Decimal to non-Decimal, prefer Decimal for better type inference
                sample_value = v

        return sample_value, None, None, max_decimal_formatted_len

    @cursor_operation
    def executemany(  # pylint: disable=too-many-locals,too-many-branches,too-many-statements
        self,
        operation: str,
        seq_of_parameters: Union[Sequence[Sequence[Any]], Sequence[Mapping[str, Any]]],
    ) -> None:
        """
        Prepare a database operation and execute it against all parameter sequences.
        This version uses column-wise parameter binding and a single batched SQLExecute().
        Args:
            operation: SQL query or command.
            seq_of_parameters: Sequence of sequences or mappings of parameters.
                Native array binding supports at most 1,000,000 parameter sets and
                256 MiB of parameter buffers per call, depending on column widths
                and length indicators (including NULL slots). Split larger inputs
                into smaller calls. These limits do not bound total process memory.
        Raises:
            Error: If the operation fails.
            ValueError: If formatted DECIMAL/NUMERIC text exceeds 4000 UTF-16 code units.
        """
        logger.debug(
            "executemany: Starting - operation_length=%d, batch_count=%d",
            len(operation),
            len(seq_of_parameters),
        )

        self._check_closed()
        self._reset_cursor()
        self._execution_json_output = self._json_output
        self.messages = []
        logger.debug("executemany: Cursor reset complete")

        if not seq_of_parameters:
            self.rowcount = 0
            return

        # Auto-detect and convert parameter style for executemany
        # Check first row to determine if we need to convert from pyformat to qmark
        first_row = (
            seq_of_parameters[0]
            if hasattr(seq_of_parameters, "__getitem__")
            else next(iter(seq_of_parameters))
        )

        if isinstance(first_row, dict):
            # pyformat style - convert all rows
            # Parse parameter names from SQL (determines order for all rows)
            param_names = parse_pyformat_params(operation)

            if param_names:
                # Convert SQL to qmark style
                operation, _ = convert_pyformat_to_qmark(operation, first_row)

                # Convert all parameter dicts to tuples in the same order
                converted_params = []
                for param_dict in seq_of_parameters:
                    if not isinstance(param_dict, dict):
                        raise TypeError(
                            f"Mixed parameter types in executemany: first row is dict, "
                            f"but row has {type(param_dict).__name__}"
                        )
                    # Build tuple in the order determined by param_names
                    row_tuple = tuple(param_dict[name] for name in param_names)
                    converted_params.append(row_tuple)

                seq_of_parameters = converted_params
                logger.debug(
                    "executemany: Converted %d rows from pyformat to qmark", len(seq_of_parameters)
                )

        # Named rows have been normalized; array binding indexes positional rows.
        seq_of_parameters = cast("Sequence[Sequence[Any]]", seq_of_parameters)

        # Apply timeout if set (non-zero)
        if self._timeout > 0:
            try:
                timeout_value = int(self._timeout)
                ret = ddbc_bindings.DDBCSQLSetStmtAttr(
                    self.hstmt,
                    ddbc_sql_const.SQL_ATTR_QUERY_TIMEOUT.value,
                    timeout_value,
                )
                check_error(ddbc_sql_const.SQL_HANDLE_STMT.value, self.hstmt, ret)
                logger.debug(f"Set query timeout to {self._timeout} seconds")
            except Exception as e:  # pylint: disable=broad-exception-caught
                logger.warning(f"Failed to set query timeout: {e}")

        # Get sample row for parameter type detection and validation
        sample_row = (
            seq_of_parameters[0]
            if hasattr(seq_of_parameters, "__getitem__")
            else next(iter(seq_of_parameters))
        )
        param_count = len(sample_row)
        param_info = ddbc_bindings.ParamInfo
        parameters_type = []
        encoding_settings = self._get_encoding_settings()
        json_columns: list[int] = []
        requires_rowwise = False

        # Check if we have explicit input sizes set
        if self._inputsizes:
            # Validate input sizes match parameter count
            if len(self._inputsizes) != param_count:
                warnings.warn(
                    f"Number of input sizes ({len(self._inputsizes)}) does not match "
                    f"number of parameters ({param_count}). This may lead to unexpected behavior.",
                    Warning,
                )

        # Prepare parameter type information
        if self._inputsizes:
            vector_hints = [
                (index, hint[2], hint[3])
                for index, hint in enumerate(self._inputsizes)
                if hint is not None
                and hint[0] == ddbc_sql_const.SQL_SS_VECTOR.value
                and index < param_count
            ]
            if vector_hints:
                from mssql_python.vector import _vector_from_hint

                normalized_rows = []
                for row in seq_of_parameters:
                    normalized_row = list(row)
                    for index, size, scale in vector_hints:
                        normalized_row[index] = _vector_from_hint(
                            normalized_row[index], size, scale
                        )
                    normalized_rows.append(normalized_row)
                seq_of_parameters = normalized_rows
                sample_row = seq_of_parameters[0]

        with perf_phase("py::executemany::param_type_detection"):
            for col_index in range(param_count):
                requires_row_fallback = False
                column = (
                    [row[col_index] for row in seq_of_parameters]
                    if hasattr(seq_of_parameters, "__getitem__")
                    else []
                )
                if any(isinstance(value, TableValuedParameter) for value in column):
                    raise NotSupportedError(
                        "executemany does not support table-valued parameters",
                        "Use execute for each TVP operation",
                    )
                size_override = (
                    self._inputsizes[col_index]
                    if self._inputsizes and col_index < len(self._inputsizes)
                    else None
                )
                sample_value, min_val, max_val, max_decimal_len = self._compute_column_type(column)
                has_json = isinstance(sample_value, _optional_types.json_type)
                if has_json or (
                    size_override and size_override[0] == ddbc_sql_const.SQL_SS_JSON.value
                ):
                    self._require_json_provider()
                    if (
                        has_json
                        and size_override
                        and size_override[0] != ddbc_sql_const.SQL_SS_JSON.value
                    ):
                        raise TypeError("Json requires SQL_JSON input sizing")
                    max_units = 1
                    for value in column:
                        if value is None:
                            continue
                        if not isinstance(value, _optional_types.json_type):
                            raise TypeError("SQL_JSON requires Json or None")
                        max_units = max(max_units, value._utf16_length)
                    paraminfo = param_info()
                    paraminfo.paramSQLType = ddbc_sql_const.SQL_SS_JSON.value
                    paraminfo.paramCType = ddbc_sql_const.SQL_C_WCHAR.value
                    paraminfo.columnSize = max_units
                    paraminfo.inputOutputType = ddbc_sql_const.SQL_PARAM_INPUT.value
                    paraminfo.isDAE = max_units > MAX_INLINE_CHAR
                    if paraminfo.isDAE:
                        requires_rowwise = True
                    parameters_type.append(paraminfo)
                    json_columns.append(col_index)
                    continue

                if size_override is not None:
                    # Use explicitly set input sizes
                    sql_type, c_type, column_size, decimal_digits = size_override

                    # Default is_dae to False
                    is_dae = False

                    # Override DECIMAL/NUMERIC to use SQL_C_CHAR string binding (GH-503)
                    if sql_type in (
                        ddbc_sql_const.SQL_DECIMAL.value,
                        ddbc_sql_const.SQL_NUMERIC.value,
                    ):
                        c_type = ddbc_sql_const.SQL_C_CHAR.value

                    # Text values stay on the driver's wide binding path. Bytes supplied
                    # for narrow SQL text types use real SQL_C_CHAR in scalar execution.
                    narrow_text_type = sql_type in (
                        ddbc_sql_const.SQL_CHAR.value,
                        ddbc_sql_const.SQL_VARCHAR.value,
                        ddbc_sql_const.SQL_LONGVARCHAR.value,
                    )
                    wide_text_type = sql_type in (
                        ddbc_sql_const.SQL_WCHAR.value,
                        ddbc_sql_const.SQL_WVARCHAR.value,
                        ddbc_sql_const.SQL_WLONGVARCHAR.value,
                        ddbc_sql_const.SQL_SS_XML.value,
                    )
                    if narrow_text_type or wide_text_type:
                        text_values = [value for value in column if isinstance(value, str)]
                        binary_values = [
                            value for value in column if isinstance(value, (bytes, bytearray))
                        ]
                        if c_type == ddbc_sql_const.SQL_CHAR.value:
                            text_is_large = any(
                                _encoded_length_exceeds(
                                    value,
                                    encoding_settings["encoding"],
                                    MAX_INLINE_CHAR,
                                )
                                for value in text_values
                            )
                        else:
                            text_is_large = any(
                                _utf16_length_exceeds(value, MAX_INLINE_CHAR)
                                for value in text_values
                            )
                        binary_is_large = narrow_text_type and any(
                            _binary_length(value) > MAX_INLINE_BINARY for value in binary_values
                        )
                        requires_row_fallback = bool(
                            narrow_text_type and text_values and binary_values
                        )
                        if narrow_text_type and binary_values and not text_values:
                            c_type = ddbc_sql_const.SQL_CHAR.value
                        is_dae = text_is_large or binary_is_large

                    # Sanitize precision/scale for numeric types
                    if sql_type in (
                        ddbc_sql_const.SQL_DECIMAL.value,
                        ddbc_sql_const.SQL_NUMERIC.value,
                    ):
                        column_size = max(1, min(int(column_size) if column_size > 0 else 18, 38))
                        decimal_digits = min(max(0, decimal_digits), column_size)

                    # For binary data columns with mixed content, we need to find max size
                    if sql_type in (
                        ddbc_sql_const.SQL_BINARY.value,
                        ddbc_sql_const.SQL_VARBINARY.value,
                        ddbc_sql_const.SQL_LONGVARBINARY.value,
                        ddbc_sql_const.SQL_SS_UDT.value,
                    ):
                        # Find the maximum size needed for any row's binary data
                        max_binary_size = 0
                        for row in seq_of_parameters:
                            value = row[col_index]
                            if value is not None and isinstance(value, (bytes, bytearray)):
                                max_binary_size = max(max_binary_size, _binary_length(value))

                        # For SQL Server VARBINARY(MAX), we need to use large object binding
                        if max_binary_size > MAX_INLINE_BINARY:
                            if sql_type != ddbc_sql_const.SQL_SS_UDT.value:
                                sql_type = ddbc_sql_const.SQL_LONGVARBINARY.value
                            is_dae = True

                        # Update column_size to actual maximum size if it's larger
                        # Always ensure at least a minimum size of 1 for empty strings
                        column_size = max(max_binary_size, 1)

                    if is_dae:
                        column_size = 0

                    paraminfo = param_info()
                    paraminfo.paramCType = c_type
                    paraminfo.paramSQLType = sql_type
                    paraminfo.inputOutputType = ddbc_sql_const.SQL_PARAM_INPUT.value
                    paraminfo.columnSize = column_size
                    paraminfo.decimalDigits = decimal_digits
                    if sql_type == ddbc_sql_const.SQL_SS_VECTOR.value:
                        from mssql_python.vector import _check_shape

                        if decimal_digits not in (0, 1):
                            raise ValueError("Vector subtype must be 0 (FLOAT32) or 1 (FLOAT16)")
                        _check_shape(column_size, "float16" if decimal_digits else "float32")
                        paraminfo.columnSize = ddbc_bindings._vector_buffer_size(column_size)
                    paraminfo.isDAE = is_dae

                    # Ensure we never have SQL_C_DEFAULT (0) for C-type
                    if paraminfo.paramCType == 0:
                        paraminfo.paramCType = ddbc_sql_const.SQL_C_DEFAULT.value

                    parameters_type.append(paraminfo)
                else:
                    # Use auto-detection for columns without explicit types
                    column_types = {type(value) for value in column if value is not None}
                    if len(column_types) > 1:
                        column_types = {
                            str if issubclass(value_type, str) else value_type
                            for value_type in column_types
                        }
                    mixed_types = (
                        len(column_types) > 1
                        and not column_types <= {int, bool}
                        and not column_types <= {bytes, bytearray}
                    )
                    mixed_timezones = (
                        isinstance(sample_value, datetime.datetime)
                        and len(
                            {
                                value.tzinfo is not None
                                for value in column
                                if isinstance(value, datetime.datetime)
                            }
                        )
                        > 1
                    )
                    if mixed_types or mixed_timezones:
                        requires_rowwise = True
                        continue

                    dummy_row = list(sample_row)
                    paraminfo = self._create_parameter_types_list(
                        sample_value,
                        param_info,
                        dummy_row,
                        col_index,
                        min_val=min_val,
                        max_val=max_val,
                        decimal_as_numeric=isinstance(sample_value, decimal.Decimal),
                    )

                    if isinstance(sample_value, str):
                        # The longest Python string need not require Unicode or
                        # have the largest UTF-16 representation (GH-906).
                        needs_unicode, max_utf16_len = ddbc_bindings._batch_text_metadata(column)
                        if needs_unicode:
                            paraminfo.paramSQLType = ddbc_sql_const.SQL_WVARCHAR.value
                        paraminfo.isDAE = max_utf16_len > MAX_INLINE_CHAR
                        paraminfo.columnSize = 0 if paraminfo.isDAE else max_utf16_len

                    # GH-610: all-NULL columns now pass SQL_UNKNOWN_TYPE to C++,
                    # where BindParameterArray resolves the correct type via the
                    # SQLDescribeParam cache.  The previous SQL_VARCHAR hardcoded
                    # fallback was removed because it broke VARBINARY columns.

                    if isinstance(sample_value, decimal.Decimal):
                        max_integer_digits = 0
                        max_scale = 0
                        for value in column:
                            if value is None:
                                continue
                            value_tuple = value.as_tuple()
                            exponent = cast(int, value_tuple.exponent)
                            integer_digits = max(0, len(value_tuple.digits) + exponent)
                            scale = max(0, -exponent)
                            if max(1, integer_digits + scale) > 38:
                                raise ValueError(
                                    "Precision of the numeric value is too high. "
                                    "The maximum precision supported by SQL Server is 38."
                                )
                            if not any(value_tuple.digits):
                                integer_digits = 0
                            max_integer_digits = max(max_integer_digits, integer_digits)
                            max_scale = max(max_scale, scale)
                        precision = max(1, max_integer_digits + max_scale)
                        if precision > 38:
                            requires_rowwise = True
                            continue
                        # SQL precision is not the text buffer capacity: signs,
                        # decimal points and leading zeros occupy extra space.
                        paraminfo.columnSize = precision
                        paraminfo.decimalDigits = max_scale
                        paraminfo.paramCType = ddbc_sql_const.SQL_C_CHAR.value
                        paraminfo.arrayBufferSize = max_decimal_len

                    # Special handling for binary data in auto-detected types
                    if paraminfo.paramSQLType in (
                        ddbc_sql_const.SQL_BINARY.value,
                        ddbc_sql_const.SQL_VARBINARY.value,
                        ddbc_sql_const.SQL_LONGVARBINARY.value,
                    ):
                        # Find the maximum size needed for any row's binary data
                        max_binary_size = 0
                        for row in seq_of_parameters:
                            value = row[col_index]
                            if value is not None and isinstance(value, (bytes, bytearray)):
                                max_binary_size = max(max_binary_size, _binary_length(value))

                        # For SQL Server VARBINARY(MAX), we need to use large object binding
                        if max_binary_size > MAX_INLINE_BINARY:
                            paraminfo.paramSQLType = ddbc_sql_const.SQL_LONGVARBINARY.value
                            paraminfo.isDAE = True

                        # Update column_size to actual maximum size
                        # Always ensure at least a minimum size of 1 for empty strings
                        paraminfo.columnSize = max(max_binary_size, 1)

                    parameters_type.append(paraminfo)
                if paraminfo.isDAE or requires_row_fallback:
                    requires_rowwise = True

        if requires_rowwise:
            logger.debug(
                "Batch parameters require row-by-row execution to preserve their types and sizes.",
            )
            input_sizes = self._inputsizes
            if json_columns:
                if any(len(row) != param_count for row in seq_of_parameters):
                    raise ValueError("Inconsistent parameter row size in executemany()")
                # Preserve inferred JSON NULLs during row-wise fallback.
                # None entries leave companion parameters on their ordinary detection path.
                input_sizes = [
                    (
                        (ddbc_sql_const.SQL_SS_JSON.value, ddbc_sql_const.SQL_C_WCHAR.value, 0, 0)
                        if i in json_columns
                        else input_sizes[i] if input_sizes and i < len(input_sizes) else None
                    )
                    for i in range(param_count)
                ]
            numeric_overrides = [
                i
                for i, size in enumerate(input_sizes or [])
                if i < param_count
                and size is not None
                and size[0] in (ddbc_sql_const.SQL_DECIMAL.value, ddbc_sql_const.SQL_NUMERIC.value)
            ]
            total_rowcount = 0
            try:
                for row_index, row in enumerate(seq_of_parameters):
                    if numeric_overrides:
                        processed_row = list(row)
                        for i in numeric_overrides:
                            if processed_row[i] is not None:
                                processed_row[i] = _format_numeric_batch_parameter(
                                    processed_row[i], row_index, i
                                )
                        row = processed_row
                    # execute() consumes overrides; every row needs them.
                    self._inputsizes = input_sizes
                    self._execute(operation, tuple(row))
                    if self.rowcount < 0:
                        total_rowcount = -1
                    elif total_rowcount >= 0:
                        total_rowcount += self.rowcount
            finally:
                self._reset_inputsizes()
            self.rowcount = total_rowcount
            return

        # Process parameters into column-wise format with possible type conversions
        # First, convert any Decimal types as needed for NUMERIC/DECIMAL columns
        with perf_phase("py::executemany::param_conversion"):
            processed_parameters = []
            for row_index, row in enumerate(seq_of_parameters):
                processed_row = list(row)
                for i, val in enumerate(processed_row):
                    if val is None:
                        continue
                    time_text = _normalize_time_param(val, parameters_type[i].paramCType)
                    if time_text is not None:
                        processed_row[i] = time_text
                        continue
                    if (
                        isinstance(val, decimal.Decimal)
                        and parameters_type[i].paramSQLType == ddbc_sql_const.SQL_VARCHAR.value
                    ):
                        processed_row[i] = format(val, "f")
                    # Convert all values to string for DECIMAL/NUMERIC columns (GH-503)
                    elif parameters_type[i].paramSQLType in (
                        ddbc_sql_const.SQL_DECIMAL.value,
                        ddbc_sql_const.SQL_NUMERIC.value,
                    ):
                        processed_row[i] = _format_numeric_batch_parameter(val, row_index, i)
                        if _utf16_length_exceeds(processed_row[i], MAX_INLINE_CHAR):
                            raise ValueError("numeric parameter text is too large")
                        parameters_type[i].arrayBufferSize = max(
                            parameters_type[i].arrayBufferSize, len(processed_row[i])
                        )
                for i in json_columns:
                    value = processed_row[i]
                    if value is not None:
                        processed_row[i] = value._text
                processed_parameters.append(processed_row)

        # Now transpose the processed parameters
        with perf_phase("py::executemany::param_processing"):
            columnwise_params, row_count = self._transpose_rowwise_to_columnwise(
                processed_parameters
            )

        # Debug logging: emit batch metadata only. Never log parameter values or
        # row representations here -- rows may contain PII (SSNs, emails,
        # balances) that would leak into log files and APM/log shippers even
        # though this is a DEBUG-level statement. Metadata (batch size, column
        # count) is sufficient for diagnostics without exposing user data.
        logger.debug(
            "Executing batch query with %d parameter sets (%d columns per row)",
            len(seq_of_parameters),
            len(parameters_type),
        )

        with perf_phase("py::executemany::cpp_call"):
            ret = ddbc_bindings.SQLExecuteMany(
                self.hstmt,
                operation,
                columnwise_params,
                parameters_type,
                row_count,
                encoding_settings,
            )

        # Capture any diagnostic messages after execution
        with perf_phase("py::executemany::diag_records"):
            if self.hstmt:
                self.messages.extend(ddbc_bindings.DDBCSQLGetAllDiagRecords(self.hstmt))

        try:
            check_error(ddbc_sql_const.SQL_HANDLE_STMT.value, self.hstmt, ret)
            self.rowcount = ddbc_bindings.DDBCSQLRowCount(self.hstmt)
            self.last_executed_stmt = operation

            # Fetch column metadata (e.g. for INSERT … OUTPUT)
            column_metadata: list[ColumnMetadata] = []
            try:
                ddbc_bindings.DDBCSQLDescribeCol(self.hstmt, column_metadata)
                self._initialize_description(column_metadata)
            except Exception:  # pylint: disable=broad-exception-caught
                self.description = None
                self._column_sql_types = None

            if self.description:
                self.rowcount = -1
                self._reset_rownumber()
                self._cached_column_map = {
                    col_desc[0]: i for i, col_desc in enumerate(self.description)
                }
                self._cached_column_map_lower = (
                    {k.lower(): v for k, v in self._cached_column_map.items()}
                    if get_settings().lowercase
                    else None
                )
                self._cached_converter_map = self._build_converter_map()
                self._uuid_str_indices = self._compute_uuid_str_indices()
            else:
                self.rowcount = ddbc_bindings.DDBCSQLRowCount(self.hstmt)
                self._clear_rownumber()
                self._cached_column_map = None
                self._cached_column_map_lower = None
                self._cached_converter_map = None
                self._uuid_str_indices = None
        finally:
            # Reset input sizes after execution
            self._reset_inputsizes()

    @cursor_operation
    def fetchone(self) -> Union[None, Row]:
        """
        Fetch the next row of a query result set.

        Returns:
            Single Row object or None if no more data is available.
        """
        self._check_closed()  # Check if the cursor is closed

        procedure_rows: deque[list[Any]] | None = getattr(self, "_procedure_rows", None)
        if procedure_rows is not None:
            rows = self._fetch_procedure_rows(procedure_rows, 1)
            return rows[0] if rows else None

        if self._cached_decoding_generation != self._connection._decoding_generation:
            self._refresh_decoding_cache()
        char_enc = self._cached_char_encoding
        wchar_enc = self._cached_wchar_encoding
        native_converters = self._cached_converter_map
        deferred_text = False
        if native_converters and _native_converter_row():
            deferred_text = True

        # Fetch raw data
        row_data: list[Any] = []
        try:
            with perf_phase("py::fetchone::cpp_call"):
                if deferred_text:
                    ret = ddbc_bindings.DDBCSQLFetchOne(
                        self.hstmt,
                        row_data,
                        char_enc,
                        wchar_enc,
                        self._cached_char_ctype,
                        self.messages,
                        native_converters,
                    )
                else:
                    ret = ddbc_bindings.DDBCSQLFetchOne(
                        self.hstmt,
                        row_data,
                        char_enc,
                        wchar_enc,
                        self._cached_char_ctype,
                        self.messages,
                    )

            check_error(_SQL_HANDLE_STMT, self.hstmt, ret)
            if ret == _SQL_NO_DATA:
                if self._next_row_index == 0 and self.description is not None:
                    self.rowcount = 0
                return None

            # Keep completion inline: calling the helpers below adds Python calls
            # per fallback row. Keep this in sync with _complete/_wrap_fetchone.
            if self._skip_increment_for_next_fetch:
                self._skip_increment_for_next_fetch = False
                self._next_row_index += 1
            else:
                self._increment_rownumber()
            self.rowcount = self._next_row_index
            column_map, converter_map, column_map_lower = self._get_column_and_converter_maps()
            if self._json_decode_indices:
                self._decode_json_row(row_data)
            if deferred_text and not converter_map:
                ddbc_bindings.restore_output_converter_text(row_data)
                deferred_text = False
            with perf_phase("py::fetchone::row_wrap"):
                if deferred_text:
                    return _CONVERTER_ROW_BUILDER.one(
                        row_data,
                        Row,
                        converter_map,
                        column_map,
                        self,
                        self._uuid_str_indices,
                        column_map_lower,
                        self._cached_result_columns,
                    )
                if not converter_map and not self._uuid_str_indices:
                    return Row._fast_create(
                        row_data, column_map, self, column_map_lower, self._cached_result_columns
                    )
                return Row(
                    row_data,
                    column_map,
                    cursor=self,
                    converter_map=converter_map,
                    uuid_str_indices=self._uuid_str_indices,
                    column_map_lower=column_map_lower,
                    column_names=self._cached_result_columns,
                )
        except Exception:
            # On error, don't increment rownumber - rethrow the error
            raise

    def _check_fetch_result(self, ret: int) -> None:
        """Raise the error for a failed fetch, as check_error does, without the retry mark.

        The native fetch path calls the two completions below without the operation wrapper
        that clears the mark, so it is cleared here. A failed fetch is never the failure of the
        statement an execute() is running, so execute() never retries it.
        """
        try:
            check_error(_SQL_HANDLE_STMT, self.hstmt, ret)
        except Error as error:
            error._from_diagnostics = False  # pylint: disable=protected-access
            raise

    def _complete_fetchone(self, row_data: list[Any], ret: int) -> Row | None:
        """Complete an already-consumed fetch, including mutation/error fallback."""
        self._check_fetch_result(ret)
        if ret == _SQL_NO_DATA:
            if self._next_row_index == 0 and self.description is not None:
                self.rowcount = 0
            return None

        if self._skip_increment_for_next_fetch:
            self._skip_increment_for_next_fetch = False
            self._next_row_index += 1
        else:
            self._increment_rownumber()
        self.rowcount = self._next_row_index
        return self._wrap_fetchone(row_data)

    def _wrap_fetchone(self, row_data: list[Any]) -> Row:
        column_map, converter_map, column_map_lower = self._get_column_and_converter_maps()
        if self._json_decode_indices:
            self._decode_json_row(row_data)
        with perf_phase("py::fetchone::row_wrap"):
            if not converter_map and not self._uuid_str_indices:
                return Row._fast_create(
                    row_data, column_map, self, column_map_lower, self._cached_result_columns
                )
            return Row(
                row_data,
                column_map,
                cursor=self,
                converter_map=converter_map,
                uuid_str_indices=self._uuid_str_indices,
                column_map_lower=column_map_lower,
                column_names=self._cached_result_columns,
            )

    @cursor_operation
    def fetchmany(self, size: Optional[int] = None) -> List[Row]:
        """
        Fetch the next set of rows of a query result.

        Args:
            size: Integer from 0 to 1,000,000, not bool. None uses arraysize.
                Zero returns an empty list without fetching. Native fetch buffers
                must also fit within 256 MiB; reduce size for wide columns.
                When recovering pending Arrow rows, a call may return fewer than
                size rows before the result is exhausted. Continue until empty.

        Raises:
            TypeError: If size is a boolean or another non-integer.
            ValueError: If size is negative or exceeds 1,000,000.

        Returns:
            List of Row objects.
        """
        self._check_closed()  # Check if the cursor is closed
        if not self._has_result_set and self.description:
            self._reset_rownumber()

        if size is None:
            size = self.arraysize
        else:
            size = self._validate_native_row_count(size, "size", allow_zero=True)

        if size == 0:
            return []

        procedure_rows: deque[list[Any]] | None = getattr(self, "_procedure_rows", None)
        if procedure_rows is not None:
            return self._fetch_procedure_rows(procedure_rows, size)

        if self._cached_decoding_generation != self._connection._decoding_generation:
            self._refresh_decoding_cache()
        char_enc = self._cached_char_encoding
        wchar_enc = self._cached_wchar_encoding
        native_converters = self._cached_converter_map
        deferred_text = False
        if native_converters and _native_converter_row():
            deferred_text = True

        # Fetch raw data
        rows_data: list[list[Any]] = []
        try:
            with perf_phase("py::fetchmany::cpp_call"):
                if deferred_text:
                    ret = ddbc_bindings.DDBCSQLFetchMany(
                        self.hstmt,
                        rows_data,
                        size,
                        char_enc,
                        wchar_enc,
                        self._cached_char_ctype,
                        self.messages,
                        native_converters,
                    )
                else:
                    ret = ddbc_bindings.DDBCSQLFetchMany(
                        self.hstmt,
                        rows_data,
                        size,
                        char_enc,
                        wchar_enc,
                        self._cached_char_ctype,
                        self.messages,
                    )

            if deferred_text:
                return self._complete_fetchmany(rows_data, ret, deferred_text=True)
            return self._complete_fetchmany(rows_data, ret)
        except Exception:
            # On error, don't increment rownumber - rethrow the error
            raise

    def _complete_fetchmany(
        self, rows_data: list[list[Any]], ret: int, deferred_text: bool = False
    ) -> list[Row]:
        """Complete a batch without issuing another fetch on deoptimization."""
        self._check_fetch_result(ret)
        if rows_data and self._has_result_set:
            self._next_row_index += len(rows_data)
            self._rownumber = self._next_row_index - 1
        self.rowcount = (
            0 if len(rows_data) == 0 and self._next_row_index == 0 else self._next_row_index
        )
        if deferred_text:
            return self._wrap_fetchmany(rows_data, deferred_text=True)
        return self._wrap_fetchmany(rows_data)

    def _fetch_procedure_rows(self, procedure_rows: deque[list[Any]], size: int) -> list[Row]:
        if not self.description:
            raise ProgrammingError("The current procedure result has no rows", "")
        if not procedure_rows:
            self.rowcount = self._next_row_index
            return []

        column_map, converter_map, lower_map = self._get_column_and_converter_maps()
        uuid_indices = self._uuid_str_indices
        column_names = self._cached_result_columns
        rows = []
        for _ in range(min(size, len(procedure_rows))):
            buffered_row = procedure_rows.popleft()
            if self._json_decode_indices:
                self._decode_json_row(buffered_row)
            self._increment_rownumber()
            self.rowcount = self._next_row_index
            rows.append(
                Row(
                    buffered_row,
                    column_map,
                    cursor=self,
                    converter_map=converter_map,
                    uuid_str_indices=uuid_indices,
                    column_map_lower=lower_map,
                    column_names=column_names,
                )
            )
        return rows

    def _wrap_fetchmany(self, rows_data: list[list[Any]], deferred_text: bool = False) -> list[Row]:
        column_map, converter_map, column_map_lower = self._get_column_and_converter_maps()
        if self._json_decode_indices:
            for row_data in rows_data:
                self._decode_json_row(row_data)
        if deferred_text and not converter_map:
            for row_data in rows_data:
                ddbc_bindings.restore_output_converter_text(row_data)
            deferred_text = False
        uuid_idx = self._uuid_str_indices
        with perf_phase("py::fetchmany::row_wrap"):
            if deferred_text:
                return _CONVERTER_ROW_BUILDER.many(
                    rows_data,
                    globals(),
                    converter_map,
                    column_map,
                    self,
                    uuid_idx,
                    column_map_lower,
                )
            if not converter_map and not uuid_idx:
                return ddbc_bindings.construct_rows(
                    rows_data,
                    Row,
                    column_map,
                    self,
                    column_map_lower,
                    self._cached_result_columns,
                )
            return [
                Row(
                    row_data,
                    column_map,
                    cursor=self,
                    converter_map=converter_map,
                    uuid_str_indices=uuid_idx,
                    column_map_lower=column_map_lower,
                    column_names=self._cached_result_columns,
                )
                for row_data in rows_data
            ]

    @cursor_operation
    def fetchall(self) -> List[Row]:
        """
        Fetch all (remaining) rows of a query result.

        Returns:
            List of Row objects.
        """
        self._check_closed()  # Check if the cursor is closed
        procedure_rows: deque[list[Any]] | None = getattr(self, "_procedure_rows", None)
        if procedure_rows is not None:
            return self._fetch_procedure_rows(procedure_rows, max(1, len(procedure_rows)))
        if not self._has_result_set and self.description:
            self._reset_rownumber()

        if self._cached_decoding_generation != self._connection._decoding_generation:
            self._refresh_decoding_cache()
        char_enc = self._cached_char_encoding
        wchar_enc = self._cached_wchar_encoding
        native_converters = self._cached_converter_map
        deferred_text = False
        if native_converters and _native_converter_row():
            deferred_text = True

        # Fetch raw data
        rows_data: list[list[Any]] = []
        try:
            with perf_phase("py::fetchall::cpp_call"):
                if deferred_text:
                    ret = ddbc_bindings.DDBCSQLFetchAll(
                        self.hstmt,
                        rows_data,
                        char_enc,
                        wchar_enc,
                        self._cached_char_ctype,
                        self.messages,
                        native_converters,
                    )
                else:
                    ret = ddbc_bindings.DDBCSQLFetchAll(
                        self.hstmt,
                        rows_data,
                        char_enc,
                        wchar_enc,
                        self._cached_char_ctype,
                        self.messages,
                    )

            # Check for errors
            check_error(_SQL_HANDLE_STMT, self.hstmt, ret)

            # Update rownumber for the number of rows actually fetched
            if rows_data and self._has_result_set:
                self._next_row_index += len(rows_data)
                self._rownumber = self._next_row_index - 1

            # Centralize rowcount assignment after fetch
            if len(rows_data) == 0 and self._next_row_index == 0:
                self.rowcount = 0
            else:
                self.rowcount = self._next_row_index

            # Get column and converter maps
            column_map, converter_map, column_map_lower = self._get_column_and_converter_maps()
            if self._json_decode_indices:
                for row_data in rows_data:
                    self._decode_json_row(row_data)
            if deferred_text and not converter_map:
                for row_data in rows_data:
                    ddbc_bindings.restore_output_converter_text(row_data)
                deferred_text = False
            # Convert raw data to Row objects
            uuid_idx = self._uuid_str_indices
            with perf_phase("py::fetchall::row_wrap"):
                if deferred_text:
                    return _CONVERTER_ROW_BUILDER.many(
                        rows_data,
                        globals(),
                        converter_map,
                        column_map,
                        self,
                        uuid_idx,
                        column_map_lower,
                    )
                if not converter_map and not uuid_idx:
                    return ddbc_bindings.construct_rows(
                        rows_data,
                        Row,
                        column_map,
                        self,
                        column_map_lower,
                        self._cached_result_columns,
                    )
                return [
                    Row(
                        row_data,
                        column_map,
                        cursor=self,
                        converter_map=converter_map,
                        uuid_str_indices=uuid_idx,
                        column_map_lower=column_map_lower,
                        column_names=self._cached_result_columns,
                    )
                    for row_data in rows_data
                ]
        except Exception:
            # On error, don't increment rownumber - rethrow the error
            raise

    def arrow_batch(self, batch_size: int = 8192) -> "pyarrow.RecordBatch":
        """
        Fetch a single pyarrow Record Batch of up to the specified size from the
        query result set.

        Args:
            batch_size: Maximum rows, an integer from 0 to 1,000,000, not bool.
                Zero returns schema only, without advancing the result set.
                Native fetch buffers must fit within 256 MiB. A batch may be
                shorter to stay within this budget; subsequent fetches resume
                without losing rows. This does not bound total process memory.
                If one row cannot fit, an error leaves it pending for recovery
                by a row-wise fetch when its source buffers fit the budget.

        Returns:
            A pyarrow RecordBatch object containing up to batch_size rows.
            Vector columns use fixed-size float32 lists with
            ``mssql.vector.base_type`` field metadata preserving SQL storage.
            Native JSON columns contain large_string text, independent of
            json_output; SQL NULL remains Arrow null.
        """
        batch = self._fetch_arrow_batch(batch_size)
        assert batch is not None
        return batch

    @uncancellable_cursor_operation
    def _fetch_arrow_batch(
        self, batch_size: int, reader_state: ddbc_bindings._ArrowReaderState | None = None
    ) -> Optional["pyarrow.RecordBatch"]:
        self._check_closed()  # Check if the cursor is closed
        batch_size = self._validate_native_row_count(batch_size, "batch_size", allow_zero=True)
        if getattr(self, "_procedure_rows", None) is not None:
            raise NotSupportedError(
                driver_error="Use row fetch methods for buffered callproc results",
                ddbc_error="Arrow conversion of buffered procedure results is not supported",
            )
        pa = self._ensure_pyarrow()

        if not self._has_result_set and self.description:
            self._reset_rownumber()

        capsules: list[object] = []
        char_decoding = self._get_decoding_settings(ddbc_sql_const.SQL_CHAR.value)
        char_c_type = char_decoding.get("ctype", ddbc_sql_const.SQL_WCHAR.value)
        ret = ddbc_bindings.DDBCSQLFetchArrowBatch(
            self.hstmt, capsules, batch_size, char_c_type, self.messages, reader_state
        )
        check_error(ddbc_sql_const.SQL_HANDLE_STMT.value, self.hstmt, ret)
        if reader_state is not None and ret == _SQL_NO_DATA:
            return None

        batch = pa.RecordBatch._import_from_c_capsule(*capsules)

        # Update rownumber for the number of rows actually fetched
        num_fetched = batch.num_rows
        if num_fetched > 0 and self._has_result_set:
            self._next_row_index += num_fetched
            self._rownumber = self._next_row_index - 1

        # Centralize rowcount assignment after fetch
        if num_fetched == 0 and self._next_row_index == 0:
            self.rowcount = 0
        else:
            self.rowcount = self._next_row_index

        return batch

    def arrow(self, batch_size: int = 8192) -> "pyarrow.Table":
        """
        Fetch the entire result as a pyarrow Table.

        Args:
            batch_size: Maximum rows per Record Batch, from 0 to 1,000,000, not bool.
                Zero returns schema only. Each batch is subject to the native
                fetch buffer budget described by arrow_batch; the complete
                Table's memory consumption is not bounded by that budget.

        Returns:
            A pyarrow Table containing all remaining rows from the result set.
        """
        self._check_closed()  # Check if the cursor is closed
        pa = self._ensure_pyarrow()

        batches: list["pyarrow.RecordBatch"] = []
        while True:
            batch = self.arrow_batch(batch_size)
            if batch.num_rows == 0 or batch_size <= 0:
                if not batches or batch.num_rows > 0:
                    batches.append(batch)
                break
            batches.append(batch)
        return pa.Table.from_batches(batches, schema=batches[0].schema)

    def arrow_reader(self, batch_size: int = 8192) -> "_ArrowReader":
        """
        Fetch the result as a pyarrow-compatible RecordBatchReader, which
        yields Record Batches of up to the specified size until the current result
        set is exhausted.

        The returned object is an ``_ArrowReader`` wrapper that behaves like
        ``pyarrow.RecordBatchReader``
        (``schema``, ``read_next_batch``, iteration, context manager) but
        its ``close()`` is fully effective. Close requests prevent further batches,
        cancel an active native fetch, and wait for iterator advancement before
        cleanup. An already-running read may finish or terminate with cancellation.
        Cleanup is shared with the underlying batch generator, so
        the same teardown — ``SQLFreeStmt(SQL_CLOSE)`` to release the server-side
        cursor and locks, draining diagnostics into ``cursor.messages``, and
        resetting the parent ``Cursor``'s rownumber / ``rowcount`` state —
        runs whether the user (a) exhausts the reader normally, (b) calls
        ``close()`` mid-iteration, (c) exits a ``with`` block, or (d) just
        lets the reader be garbage-collected.  The parent ``Cursor`` itself
        is **not** closed and can be re-executed; old readers cannot consume or
        clean up its newer result. A close called reentrantly on the reading
        thread defers cleanup until that advancement exits. ``close()`` is idempotent.
        If a sibling cursor owns the connection, ``close()`` raises
        ``ProgrammingError``; retry after that operation finishes to release
        the pending server-side resources.

        Args:
            batch_size: Maximum rows per Record Batch, from 0 to 1,000,000, not bool.
                Zero yields no data batches. Validation occurs when reading.
                Each batch uses the native fetch budget described by arrow_batch;
                retaining batches can still grow total process memory.

        Returns:
            A pyarrow-compatible RecordBatchReader for the result set.
        """
        self._check_closed()  # Check if the cursor is closed
        pa = self._ensure_pyarrow()

        # Fetch schema without advancing cursor
        schema_batch = self.arrow_batch(0)
        schema = schema_batch.schema

        # Capture the parent cursor in a closure cell that the generator
        # can null out after cleanup, so a GC'd reader does not keep the
        # cursor pinned.
        cursor_ref: list[Cursor | None] = [self]
        close_requested = ddbc_bindings._ArrowReaderState(self.hstmt)
        exhausted = False
        # Description identity already identifies result generations for Row metadata.
        description = self.description
        # A failed execute can replace the handle without replacing description.
        assert self.hstmt is not None
        statement = weakref.ref(self.hstmt)

        def cleanup() -> None:
            # Symmetric server-side teardown — runs on exhaustion,
            # GeneratorExit (from close()), or an exception inside the
            # body.  This is the single canonical cleanup site.
            cur = cursor_ref[0]
            if cur is None:
                return
            with cur.connection._query_state:
                cleanup_result(cur)

        def cleanup_result(cur: Cursor) -> None:
            cursor_ref[0] = None
            if (
                not cur.closed
                and cur.hstmt is not None
                and cur.hstmt is statement()
                and cur.description is description
            ):
                # Natural EOF was captured natively. A close/cancel request
                # (including a racing one) or an error still needs the drain.
                if not exhausted or close_requested.closed:
                    try:
                        cur.messages.extend(ddbc_bindings.DDBCSQLGetAllDiagRecords(cur.hstmt))
                    except Exception as e:  # pylint: disable=broad-exception-caught
                        logger.debug("arrow_reader cleanup: pre-close diag drain failed: %s", e)

                # 2) Release the server-side cursor & locks while keeping the
                #    HSTMT and prepared plan intact, so the parent Cursor can
                #    be re-executed.
                try:
                    cur.hstmt._close_cursor()  # pylint: disable=protected-access
                except Exception as e:  # pylint: disable=broad-exception-caught
                    # Elevated to WARNING: unlike the diag-drain failures
                    # (which only cost us some warning text), a failed
                    # SQLFreeStmt(SQL_CLOSE) leaves the server-side cursor
                    # and its locks/tempdb resources open on SQL Server
                    # until this parent Cursor is closed or re-executed.
                    # DEBUG is typically disabled in production, so that
                    # leak would be invisible; WARNING makes it visible.
                    logger.warning(
                        "arrow_reader cleanup: _close_cursor failed (%s); "
                        "server-side cursor may remain open until this "
                        "Cursor is closed or re-executed",
                        e,
                    )

                # 3) Drain diagnostics produced by SQL_CLOSE itself.  This
                #    runs unconditionally because SQL_CLOSE can return
                #    SQL_SUCCESS_WITH_INFO (a *success* code) and still leave
                #    warning records on the HSTMT diag stack; the previous
                #    "only on failure" path would silently drop those.
                try:
                    cur.messages.extend(ddbc_bindings.DDBCSQLGetAllDiagRecords(cur.hstmt))
                except Exception as e:  # pylint: disable=broad-exception-caught
                    logger.debug("arrow_reader cleanup: post-close diag drain failed: %s", e)

                # 4) Reset cursor bookkeeping to a clean "no result set"
                #    state.  rowcount becomes -1 to signal that the prior
                #    result is no longer meaningful.
                try:
                    cur._clear_rownumber()  # pylint: disable=protected-access
                    cur.rowcount = -1
                except Exception as e:  # pylint: disable=broad-exception-caught
                    logger.debug("arrow_reader cleanup: bookkeeping reset failed: %s", e)

        def batch_generator() -> Generator[pyarrow.RecordBatch, None, None]:
            nonlocal exhausted
            try:
                while not close_requested.closed:
                    cur = cursor_ref[0]
                    assert cur is not None
                    cur._check_closed()
                    if (
                        cur.hstmt is None
                        or cur.hstmt is not statement()
                        or cur.description is not description
                    ):
                        return
                    batch = cur._fetch_arrow_batch(batch_size, close_requested)
                    if batch is None or close_requested.closed:
                        return
                    if batch.num_rows == 0:
                        exhausted = True
                        return
                    yield batch
            finally:
                cleanup()

        gen = _ArrowBatchIterator(batch_generator(), close_requested, cleanup)
        inner = pa.RecordBatchReader.from_batches(schema, gen)
        return _ArrowReader(self, inner, gen, pa.ArrowInvalid, close_requested)

    @cursor_operation
    def nextset(self) -> Optional[bool]:
        """
        Skip to the next available result set.

        Returns:
            True if there is another result set, False otherwise.
            Note: PEP 249 specifies True/None; we return True/False
            for backward compatibility with existing callers and pyodbc
            parity. The signature is Optional[bool] to keep the door
            open for a future migration to True/None semantics.

        Raises:
            Error: If the previous call to execute did not produce any result set.
        """
        logger.debug("nextset: Moving to next result set")
        self._check_closed()  # Check if the cursor is closed

        if getattr(self, "_procedure_results", None) is not None:
            self.messages = []
            return self._next_procedure_result()

        # Clear messages per DBAPI
        self.messages = []

        # Clear cached column and converter maps for the new result set
        self._json_decode_indices = ()
        self._cached_column_map = None
        self._cached_column_map_lower = None
        self._cached_converter_map = None
        self._column_sql_types = None
        self._uuid_str_indices = None

        # Skip to the next result set
        ret = ddbc_bindings.DDBCSQLMoreResults(self.hstmt)
        check_error(ddbc_sql_const.SQL_HANDLE_STMT.value, self.hstmt, ret)

        # Capture diagnostic messages (e.g. PRINT output) — handles both
        # SQL_SUCCESS_WITH_INFO and SQL_NO_DATA (trailing PRINT after the
        # final result set).  Without this, messages from subsequent result
        # sets are silently lost (GH-612).
        self._capture_diagnostics(ret)

        if ret == ddbc_sql_const.SQL_NO_DATA.value:
            logger.debug("nextset: No more result sets available")
            self._clear_rownumber()
            self.description = None
            return False

        self._reset_rownumber()

        # Initialize description for the new result set
        column_metadata: list[ColumnMetadata] = []
        try:
            ddbc_bindings.DDBCSQLDescribeCol(self.hstmt, column_metadata)
            self._initialize_description(column_metadata)

            # Pre-build column map and converter map for the new result set
            if self.description:
                self._cached_column_map = {
                    col_desc[0]: i for i, col_desc in enumerate(self.description)
                }
                self._cached_column_map_lower = (
                    {k.lower(): v for k, v in self._cached_column_map.items()}
                    if get_settings().lowercase
                    else None
                )
                self._cached_converter_map = self._build_converter_map()
                self._uuid_str_indices = self._compute_uuid_str_indices()
        except Exception as e:  # pylint: disable=broad-exception-caught
            # If describe fails, there might be no results in this result set
            self.description = None

        # Update rowcount for the new result, as execute() does: -1 for a
        # result set, the affected-row count for INSERT/UPDATE/DELETE/MERGE.
        # Without this, rowcount keeps the value of the first statement of a
        # multi-statement batch (pyodbc refreshes it here too).
        if self.description:
            self.rowcount = -1
        else:
            self.rowcount = ddbc_bindings.DDBCSQLRowCount(self.hstmt)

        logger.debug(
            "nextset: Moved to next result set - column_count=%d",
            len(self.description) if self.description else 0,
        )
        return True

    # ── Mapping from ODBC connection-string keywords (lowercase, as _parse returns)
    def _build_pycore_context(self) -> CoreContext:
        """Build the connection context dict expected by mssql_py_core.

        Parses the underlying ODBC connection string, validates the SERVER
        parameter, and (when Azure AD auth is in use) either registers a
        ServicePrincipal token factory or acquires a fresh access token,
        replacing credential fields as py-core requires. Returns a dict that
        can be handed to ``PyCoreConnection``. Shared by :meth:`bulkcopy`
        and :meth:`bulkcopy_arrow` so both paths get identical auth handling.

        Raises:
            RuntimeError: connection string unavailable or token acquisition failed.
            ValueError: SERVER parameter missing.
        """
        # Get and parse connection string
        if not hasattr(self.connection, "connection_str"):
            logger.error("_build_pycore_context: Connection string not available")
            raise RuntimeError("Connection string not available for bulk copy")

        # Use the proper connection string parser that handles braced values
        from mssql_python.connection_string_parser import _ConnectionStringParser

        parser = _ConnectionStringParser(validate_keywords=False)
        params = parser._parse(self.connection.connection_str)

        # Check for server parameter (accepts synonyms: server, addr, address)
        if not (params.get("server") or params.get("addr") or params.get("address")):
            raise ValueError("SERVER parameter is required in connection string")

        # Translate parsed connection string into the dict py-core expects.
        pycore_context = cast("CoreContext", connstr_to_pycore_params(params))

        # Forward the cursor's query timeout to py-core so the bulkcopy
        # connection uses the same limit instead of py-core's compiled-in 15s
        # default. _timeout is the snapshot taken at cursor creation (same value
        # _set_timeout uses). Accept any int the public Connection.timeout setter
        # accepts (including IntEnum) but exclude bool, then normalise to a plain
        # int so py-core's u32 extract is unambiguous. 0 stays a "no override":
        # py-core's default connect path treats 0 as no deadline, but its TCP
        # attempt path turns 0 into a 0ms timeout that fails instantly, so we
        # leave 0 unset and let py-core apply its own 15s default.
        connect_timeout = self._timeout
        if isinstance(connect_timeout, int) and not isinstance(connect_timeout, bool):
            if connect_timeout > 0:
                pycore_context["connect_timeout"] = int(connect_timeout)

        # Token acquisition — only thing cursor must handle (needs azure-identity SDK)
        if self.connection._token_provider is not None:
            # User-supplied credential — use it directly for a fresh token.
            from mssql_python.auth import acquire_raw_token_from_credential

            try:
                raw_token, _ = acquire_raw_token_from_credential(self.connection._token_provider)
            except (OperationalError, InterfaceError) as e:
                # Preserve the original exception *type* so the same failure is
                # catchable the same way from connect() and bulkcopy(): an empty
                # or invalid token raises InterfaceError, while a provider or
                # transport failure raises OperationalError. Re-wrapping every
                # case as OperationalError would make an InterfaceError from
                # connect() surface as OperationalError here, splitting one
                # failure across two DB-API error categories.
                raise type(e)(
                    driver_error=(
                        "Bulk copy failed: unable to acquire token from custom credential"
                    ),
                    ddbc_error=str(e),
                ) from e
            pycore_context["access_token"] = raw_token
            logger.debug(
                "Bulk copy: acquired fresh token from custom credential (%s)",
                type(self.connection._token_provider).__name__,
            )
        elif self.connection._auth_type:
            # Fresh token acquisition for mssql-py-core connection
            from mssql_python.auth import AADAuth, ServicePrincipalAuth
            from mssql_python.constants import _AuthInternal

            if self.connection._auth_type == _AuthInternal.SERVICE_PRINCIPAL:
                # Callback-based path: tenant_id is only known from the STS URL
                # the server returns mid-handshake, so we register a factory
                # that py-core invokes during FedAuth (workflow 0x02).
                # Cert-based ServicePrincipal is not supported on this path.
                client_id = params.get("uid", "")
                client_secret = params.get("pwd", "")
                if not client_id or not client_secret:
                    raise RuntimeError(
                        "Bulk copy with Authentication=ActiveDirectoryServicePrincipal "
                        "currently supports client-secret only. "
                        "Provide UID (client_id) and PWD (client_secret) in the "
                        "connection string."
                    )
                try:
                    factory = ServicePrincipalAuth.make_token_factory(client_id, client_secret)
                except (RuntimeError, ValueError) as e:
                    raise RuntimeError(
                        f"Bulk copy failed: unable to build ServicePrincipal token factory: {e}"
                    ) from e
                pycore_context["entra_id_token_factory"] = factory
                # Keep authentication/user_name/password in pycore_context —
                # py-core's auth validator + transformer need them to resolve
                # the auth method to ActiveDirectoryServicePrincipal before
                # the factory is dispatched at handshake time.
                logger.debug("Bulk copy: registered ServicePrincipal token factory")
            else:
                # Pre-acquired token path. Used for Default, DeviceCode,
                # Interactive (non-Windows), MSI (system- or user-assigned),
                # and any other AD method whose tenant_id is discoverable
                # client-side via Azure Identity SDK. credential kwargs
                # (e.g. user-assigned MSI client_id) were captured by
                # Connection.__init__ before remove_sensitive_params stripped
                # UID from connection_str. re-parsing here would miss them.
                try:
                    raw_token = AADAuth.get_raw_token(
                        self.connection._auth_type,
                        self.connection._credential_kwargs,
                    )
                except (RuntimeError, ValueError) as e:
                    raise RuntimeError(
                        f"Bulk copy failed: unable to acquire Azure AD token "
                        f"for auth_type '{self.connection._auth_type}': {e}"
                    ) from e
                pycore_context["access_token"] = raw_token
                # Token replaces credential fields — py-core's validator rejects
                # access_token combined with authentication/user_name/password.
                for key in ("authentication", "user_name", "password"):
                    pycore_context.pop(key, None)
                logger.debug(
                    "Bulk copy: acquired fresh Azure AD token for auth_type=%s",
                    self.connection._auth_type,
                )

        return pycore_context

    def _looks_like_arrow_source(self, data: object) -> bool:
        """Return True if ``data`` should be routed to :meth:`bulkcopy_arrow`.

        Soft check: never imports pyarrow eagerly and never raises. Anything
        exposing the Arrow C-stream PyCapsule protocol counts, as do the
        concrete pyarrow container types when pyarrow is importable.
        """
        if data is None:
            return False
        if hasattr(data, "__arrow_c_stream__") or hasattr(data, "__arrow_c_array__"):
            return True
        try:
            import pyarrow as pa
        except ImportError:
            return False
        return isinstance(data, (pa.Table, pa.RecordBatch, pa.RecordBatchReader))

    @staticmethod
    def _bulkcopy_core_and_validate(table_name: str, batch_size: int, timeout: int) -> PyCoreModule:
        """Import the native core and validate the args shared by ``bulkcopy``
        and ``bulkcopy_arrow``. Returns the native ``mssql_py_core`` extension."""
        try:
            # Upgrading from a bundled core can remove the package's __init__.py.
            mssql_py_core = cast("PyCoreModule", import_module("mssql_py_core.mssql_py_core"))
        except ImportError as exc:
            logger.error("bulkcopy: Failed to import mssql_py_core module")
            raise ImportError(
                "Bulk copy requires the mssql_py_core library which is not available. "
                "This is an unexpected error. "
            ) from exc

        if not table_name or not isinstance(table_name, str):
            logger.error("bulkcopy: Invalid table_name parameter")
            raise ValueError("table_name must be a non-empty string")

        if not isinstance(batch_size, int) or isinstance(batch_size, bool):
            raise TypeError(
                f"batch_size must be a non-negative integer, got {type(batch_size).__name__}"
            )
        if batch_size < 0 or batch_size > MAX_NATIVE_ROW_COUNT:
            raise ValueError(
                f"batch_size must be between 0 and {MAX_NATIVE_ROW_COUNT}, got {batch_size}"
            )

        if not isinstance(timeout, int) or isinstance(timeout, bool):
            raise TypeError(f"timeout must be a non-negative integer, got {type(timeout).__name__}")
        if timeout < 0:
            raise ValueError(f"timeout must be non-negative, got {timeout}")

        return mssql_py_core

    @staticmethod
    def _bulkcopy_teardown(
        pycore_context: CoreContext,
        pycore_cursor: CoreCursor | None,
        pycore_connection: CoreConnection | None,
    ) -> None:
        """Scrub credential material from the context and close native
        bulk-copy resources. Safe to call with partially-initialized state."""
        if pycore_context:
            for key in ("password", "user_name", "access_token", "entra_id_token_factory"):
                pycore_context.pop(key, None)
        for resource in (pycore_cursor, pycore_connection):
            if resource and hasattr(resource, "close"):
                try:
                    resource.close()
                except Exception as cleanup_error:
                    logger.debug(
                        "Failed to close bulk copy resource %s: %s",
                        type(resource).__name__,
                        cleanup_error,
                    )

    @uncancellable_cursor_operation
    def bulkcopy(
        self,
        table_name: str,
        data: Iterable[tuple[Any, ...]] | Iterable[Row],
        batch_size: int = 0,
        timeout: int = 30,
        column_mappings: Optional[Union[List[str], List[Tuple[int, str]]]] = None,
        keep_identity: bool = False,
        check_constraints: bool = False,
        table_lock: bool = False,
        keep_nulls: bool = False,
        fire_triggers: bool = False,
        use_internal_transaction: bool = False,
    ) -> BulkCopyResult:  # pragma: no cover
        """
        Perform bulk copy operation for high-performance data loading.

        Args:
            table_name: Target table name (can include schema, e.g., 'dbo.MyTable').
                The table must exist and the user must have INSERT permissions.

            data: Iterable of tuples or Row objects containing row data to be inserted.
                Row objects from fetchone/fetchmany/fetchall are automatically
                converted to tuples. Lists and other types are not accepted.
                Rows must use the same representation throughout the iterable.
                Vector dimensions must match the destination. Pycore preserves and
                encodes the source base type; SQL Server handles supported conversions.

                Data Format Requirements:
                - Each element in the iterable represents one row
                - Each row should be a tuple or Row object
                - Column order must match the target table's column order (by ordinal
                  position), unless column_mappings is specified
                - The number of values in each row must match the number of columns
                  in the target table
                - Typed Json bulk input is release-gated pending a qualified Rust
                  runtime. Bare str/dict/list conversions are unchanged.

            batch_size: Rows per batch/commit, an integer from 0 to 1,000,000,
                not bool. Default 0 uses native core defaults. This does not
                limit the total number of input rows or total process memory.

            timeout: Operation timeout in seconds. Default is 30. 0 disables the
                bulk copy operation timeout.

            column_mappings: Maps source data columns to target table column names.
                Two formats supported:

                Simple Format - List[str]:
                    List of destination column names in order. Position in list = source index.
                    Example: ['UserID', 'FirstName', 'Email']
                    Maps: index 0 → UserID, index 1 → FirstName, index 2 → Email

                Advanced Format - List[Tuple[int, str]]:
                    Explicit index mapping. Allows skipping or reordering columns.
                    Each tuple is (source_index, target_column_name).
                    Example: [(0, 'UserID'), (1, 'FirstName'), (3, 'Email')]
                    Maps: index 0 → UserID, index 1 → FirstName, index 3 → Email (skips index 2)

                When omitted: Columns are mapped by ordinal position (first data
                column → first table column, second → second, etc.)

            keep_identity: Preserve identity values from source data.

            check_constraints: Check constraints during bulk copy.

            table_lock: Use table-level lock instead of row-level locks.

            keep_nulls: Preserve null values instead of using default values.

            fire_triggers: Fire insert triggers on the target table.

            use_internal_transaction: Use an internal transaction for each batch.
                Bulk copy uses a separate connection; the parent connection's
                rollback cannot undo its writes. Earlier committed batches may
                remain after a later source or server error.

        Returns:
            Dictionary with bulk copy results including:
                - rows_copied: Number of rows successfully copied
                - batch_count: Number of batches processed
                - elapsed_time: Time taken for the operation

        Raises:
            ImportError: If mssql_py_core library is not installed
            TypeError: If data is None, not iterable, is a string/bytes, or is an
                Arrow source (use :meth:`bulkcopy_arrow` for those)
            ValueError: If table_name is empty or parameters are invalid
            RuntimeError: If connection string is not available
        """
        # Fast check if logging is enabled to avoid overhead
        is_logging_enabled = logger.is_debug_enabled

        # Steer Arrow-shaped sources to the dedicated method instead of
        # silently re-routing or failing deep inside the tuple validator.
        if self._looks_like_arrow_source(data):
            raise TypeError(
                "bulkcopy() expects an iterable of row tuples or Row objects. "
                "For pyarrow.Table / RecordBatch / RecordBatchReader / objects "
                "implementing __arrow_c_stream__/__arrow_c_array__, call "
                "cursor.bulkcopy_arrow() instead."
            )

        mssql_py_core = self._bulkcopy_core_and_validate(table_name, batch_size, timeout)

        # Validate that data is iterable (but not a string or bytes, which are technically iterable)
        if data is None:
            raise TypeError("data must be an iterable of tuples or lists, got None")
        if isinstance(data, (str, bytes)):
            raise TypeError(
                f"data must be an iterable of tuples or lists, got {type(data).__name__}. "
                "Strings and bytes are not valid row collections."
            )
        if not hasattr(data, "__iter__"):
            raise TypeError(
                f"data must be an iterable of tuples or lists, got non-iterable {type(data).__name__}"
            )

        pycore_context = self._build_pycore_context()

        pycore_connection = None
        pycore_cursor = None
        vector_validation_error: NotSupportedError | TypeError | ValueError | None = None

        def _validated_vector_rows(
            rows: Iterable[tuple[Any, ...]],
        ) -> Iterator[tuple[Any, ...]]:
            nonlocal vector_validation_error
            try:
                if _BULKCOPY_JSON_RUNTIME_QUALIFIED:
                    from mssql_python.json import _bulkcopy_json_rows

                    rows = _bulkcopy_json_rows(rows, mssql_py_core.BulkCopyJson, column_mappings)
                yield from self._adapt_bulkcopy_vectors(rows, mssql_py_core)
            except (NotSupportedError, TypeError, ValueError) as error:
                vector_validation_error = error
                raise

        try:
            # Only pass logger to Rust if logging is enabled (performance optimization)
            pycore_connection = mssql_py_core.PyCoreConnection(
                pycore_context, python_logger=logger if is_logging_enabled else None
            )
            pycore_cursor = pycore_connection.cursor()

            # Enforce the bulkcopy type contract: only tuple and Row accepted.
            # Created to support the fetchone/fetchmany/fetchall -> bulkcopy
            # pipeline where Row objects need conversion to native tuples.
            # Rust (mssql_py_core) requires PyTuple via cast::<PyTuple>() and
            # rejects all other types including list. Row objects are converted
            # using direct _values access (4x faster than __iter__ protocol).
            # itertools.chain avoids a Python generator frame for ordinary tuple rows.
            def _prepare_row_iterator(
                iterable: Iterable[tuple[Any, ...]] | Iterable[Row],
            ) -> Iterator[tuple[Any, ...]]:
                from itertools import chain

                it = iter(iterable)
                first = next(it, None)
                if first is None:
                    return iter(())
                if isinstance(first, tuple):
                    rows = chain((first,), cast("Iterator[tuple[Any, ...]]", it))
                    return _validated_vector_rows(rows)
                if isinstance(first, Row):
                    row_values = (
                        tuple(item._values) for item in chain((first,), cast("Iterator[Row]", it))
                    )
                    return _validated_vector_rows(row_values)
                raise TypeError(
                    f"bulkcopy data rows must be tuples or Row objects, "
                    f"got {type(first).__name__}"
                )

            # Call bulkcopy with explicit keyword arguments
            # The API signature: bulkcopy(table_name, data_source, batch_size=0, timeout=30, ...)
            result = pycore_cursor.bulkcopy(
                table_name,
                _prepare_row_iterator(data),
                batch_size=batch_size,
                timeout=timeout,
                column_mappings=column_mappings,
                keep_identity=keep_identity,
                check_constraints=check_constraints,
                table_lock=table_lock,
                keep_nulls=keep_nulls,
                fire_triggers=fire_triggers,
                use_internal_transaction=use_internal_transaction,
                python_logger=logger if is_logging_enabled else None,  # Only pass logger if enabled
            )
            if vector_validation_error is not None:
                raise vector_validation_error

            logger.info(
                "_bulkcopy: Bulk copy completed successfully - rows_copied=%s, batch_count=%s, elapsed_time=%s",
                result.get("rows_copied", "N/A"),
                result.get("batch_count", "N/A"),
                result.get("elapsed_time", "N/A"),
            )

            return result

        except Exception as e:
            # Log the error for debugging (without exposing credentials)
            logger.debug(
                "Bulk copy operation failed for table '%s': %s: %s",
                table_name,
                type(e).__name__,
                str(e),
            )
            # Rust can replace Python iterator exceptions with RuntimeError.
            if vector_validation_error is not None and vector_validation_error is not e:
                raise vector_validation_error from e
            # Older cores reject mapped Json cells inside the writer.
            # Translate only its exact unsupported-Json diagnostic; do not scan rows twice.
            if (
                isinstance(e, ValueError)
                and str(e) == "Unsupported Python type for bulk copy: Json"
            ):
                raise NotSupportedError(
                    "Json parameters are not supported by bulk copy", str(e)
                ) from e
            # Re-raise the original exception, preserving its type, args, and
            # traceback. The finally block scrubs credentials, and Python
            # tracebacks don't expose local values, so no reconstruction is needed.
            raise

        finally:
            self._bulkcopy_teardown(pycore_context, pycore_cursor, pycore_connection)

    @uncancellable_cursor_operation
    def bulkcopy_arrow(
        self,
        table_name: str,
        source: object,
        batch_size: int = 0,
        timeout: int = 30,
        column_mappings: Optional[Union[List[str], List[Tuple[int, str]]]] = None,
        keep_identity: bool = False,
        check_constraints: bool = False,
        table_lock: bool = False,
        keep_nulls: bool = False,
        fire_triggers: bool = False,
        use_internal_transaction: bool = False,
    ) -> BulkCopyResult:
        """Bulk-copy from an Apache Arrow source straight into TDS.

        ``source`` may be any of:

        * ``pyarrow.Table``
        * ``pyarrow.RecordBatch``
        * ``pyarrow.RecordBatchReader``
        * any object exposing ``__arrow_c_stream__`` (Arrow PyCapsule stream
          interface — e.g. polars/pandas DataFrames ≥ 2.2, duckdb results)
        * any object exposing ``__arrow_c_array__`` (single-batch PyCapsule
          array interface)
        * an iterable of ``pyarrow.RecordBatch`` (all batches must share the
          same schema)

        Compared to :meth:`bulkcopy`, this path skips per-cell Python
        round-trips: each batch's typed Arrow buffers are read directly by
        the Rust core and streamed into the TDS bulk-load packets. Schema and
        column-mapping semantics, the options, and the returned dictionary are
        identical to :meth:`bulkcopy`.

        JSON text input (string, large_string, string_view and canonical
        ``pa.json_()`` over those storages) requires a qualified Rust runtime
        and PyArrow >= 21.0.0. The current runtime pin is not yet qualified.
        No nested Struct/List/Dictionary serialization is performed. SQL Server
        validates object/array roots; Arrow null is SQL NULL, not JSON ``null``.
        Mapped field names, storage types and logical annotations must remain
        compatible across batches, including empty batches.

        Args:
            table_name: Target table name (may include schema, e.g. 'dbo.MyTable').
            source: Arrow source (see above).
            batch_size: Rows per TDS commit, an integer from 0 to 1,000,000,
                not bool. Default 0 uses native core defaults. This does not
                limit the total source rows or total process memory.
            timeout: Operation timeout in seconds. Default 30. 0 disables the
                bulk copy operation timeout.
            column_mappings: Same two formats as :meth:`bulkcopy`. When omitted,
                Arrow fields map to destination columns by ordinal position.
            keep_identity: Preserve identity values from the source.
            check_constraints: Check constraints during bulk copy.
            table_lock: Use a table-level lock instead of row-level locks.
            keep_nulls: Preserve null values instead of using column defaults.
            fire_triggers: Fire insert triggers on the target table.
            use_internal_transaction: Use an internal transaction per batch.
                Earlier committed batches may remain after an error. This uses
                a separate connection, unaffected by the parent's rollback.

        Returns:
            Dictionary with ``rows_copied``, ``batch_count``, ``elapsed_time``
            and ``rows_per_second``.

        Raises:
            ImportError: If the mssql_py_core library is not installed.
            TypeError: If ``source`` is None, a str, or bytes.
            ValueError: If ``table_name`` is empty or parameters are invalid.
            RuntimeError: If the connection string is not available.

        Example:
            >>> import pyarrow as pa
            >>> table = pa.table({"id": [1, 2, 3], "name": ["a", "b", "c"]})
            >>> result = cursor.bulkcopy_arrow("dbo.MyTable", table)
            >>> result["rows_copied"]
            3
        """
        is_logging_enabled = logger.is_debug_enabled

        mssql_py_core = self._bulkcopy_core_and_validate(table_name, batch_size, timeout)

        if source is None or isinstance(source, (str, bytes)):
            got = "None" if source is None else type(source).__name__
            raise TypeError(
                "source must be a pyarrow Table/RecordBatch/RecordBatchReader, "
                "an iterable of RecordBatch, or an object implementing "
                f"__arrow_c_stream__/__arrow_c_array__, got {got}"
            )

        pycore_context = self._build_pycore_context()

        pycore_connection = None
        pycore_cursor = None
        try:
            pycore_connection = mssql_py_core.PyCoreConnection(
                pycore_context, python_logger=logger if is_logging_enabled else None
            )
            pycore_cursor = pycore_connection.cursor()

            result = pycore_cursor.bulkcopy_arrow(
                table_name,
                source,
                batch_size=batch_size,
                timeout=timeout,
                column_mappings=column_mappings,
                keep_identity=keep_identity,
                check_constraints=check_constraints,
                table_lock=table_lock,
                keep_nulls=keep_nulls,
                fire_triggers=fire_triggers,
                use_internal_transaction=use_internal_transaction,
                python_logger=logger if is_logging_enabled else None,
            )

            logger.info(
                "bulkcopy_arrow: completed - rows_copied=%s, batch_count=%s, elapsed_time=%s",
                result.get("rows_copied", "N/A"),
                result.get("batch_count", "N/A"),
                result.get("elapsed_time", "N/A"),
            )
            return result

        except Exception as e:
            logger.debug(
                "bulkcopy_arrow failed for table '%s': %s: %s",
                table_name,
                type(e).__name__,
                str(e),
            )
            raise

        finally:
            self._bulkcopy_teardown(pycore_context, pycore_cursor, pycore_connection)

    def __enter__(self) -> Cursor:
        """
        Enter the runtime context for the cursor.

        Returns:
            The cursor instance itself.
        """
        self._check_closed()
        return self

    def __exit__(self, *args: object) -> None:
        """Closes the cursor when exiting the context, ensuring proper resource cleanup."""
        if not self.closed:
            self.close()

    def fetchval(self) -> Any:
        """
        Fetch the first column of the first row if there are results.

        This is a convenience method for queries that return a single value,
        such as SELECT COUNT(*) FROM table, SELECT MAX(id) FROM table, etc.

        Returns:
            The value of the first column of the first row, or None if no rows
            are available or the first column value is NULL.

        Raises:
            Exception: If the cursor is closed.

        Example:
            >>> count = cursor.execute('SELECT COUNT(*) FROM users').fetchval()
            >>> max_id = cursor.execute('SELECT MAX(id) FROM users').fetchval()
            >>> name = cursor.execute('SELECT name FROM users WHERE id = ?', user_id).fetchval()

        Note:
            This is a convenience extension beyond the DB-API 2.0 specification.
            After calling fetchval(), the cursor position advances by one row,
            just like fetchone().
        """
        if logger.is_debug_enabled:
            logger.debug("fetchval: Fetching single value from first column")
        self._check_closed()  # Check if the cursor is closed

        # Check if this is a result-producing statement
        if not self.description:
            # Non-result-set statement (INSERT, UPDATE, DELETE, etc.)
            if logger.is_debug_enabled:
                logger.debug("fetchval: No result set available (non-SELECT statement)")
            return None

        # Fetch the first row
        row = self.fetchone()

        if row is None:
            if logger.is_debug_enabled:
                logger.debug("fetchval: No value available (no rows)")
            return None

        if logger.is_debug_enabled:
            logger.debug("fetchval: Value retrieved successfully")
        return row[0]

    def commit(self) -> None:
        """
        Commit all SQL statements executed on the connection that created this cursor.

        This is a convenience method that calls commit() on the underlying connection.
        It affects all cursors created by the same connection since the last commit/rollback.

        The benefit is that many uses can now just use the cursor and not have to track
        the connection object.

        Raises:
            Exception: If the cursor is closed or if the commit operation fails.

        Example:
            >>> cursor.execute("INSERT INTO users (name) VALUES (?)", "John")
            >>> cursor.commit()  # Commits the INSERT

        Note:
            This is equivalent to calling connection.commit() but provides convenience
            for code that only has access to the cursor object.
        """
        self._check_closed()  # Check if the cursor is closed

        # Clear messages per DBAPI
        self.messages = []

        # Delegate to the connection's commit method
        self._connection.commit()

    def rollback(self) -> None:
        """
        Roll back all SQL statements executed on the connection that created this cursor.

        This is a convenience method that calls rollback() on the underlying connection.
        It affects all cursors created by the same connection since the last commit/rollback.

        The benefit is that many uses can now just use the cursor and not have to track
        the connection object.

        Raises:
            Exception: If the cursor is closed or if the rollback operation fails.

        Example:
            >>> cursor.execute("INSERT INTO users (name) VALUES (?)", "John")
            >>> cursor.rollback()  # Rolls back the INSERT

        Note:
            This is equivalent to calling connection.rollback() but provides convenience
            for code that only has access to the cursor object.
        """
        self._check_closed()  # Check if the cursor is closed

        # Clear messages per DBAPI
        self.messages = []

        # Delegate to the connection's rollback method
        self._connection.rollback()

    def __del__(self) -> None:
        """
        Destructor to ensure the cursor is closed when it is no longer needed.
        This is a safety net to ensure resources are cleaned up
        even if close() was not called explicitly.
        If the cursor is already closed, it will not raise an exception during cleanup.
        """
        if "closed" not in self.__dict__ or not self.closed:
            try:
                self.close()
            except Exception as e:  # pylint: disable=broad-exception-caught
                # Don't raise an exception in __del__, just log it
                # If interpreter is shutting down, we might not have logging set up
                import sys

                if sys and sys.is_finalizing():
                    # Suppress logging during interpreter shutdown
                    return
                # ``logger`` could be torn down or have its handlers closed
                # late in interpreter shutdown; guard so the debug call
                # cannot itself raise an unraisable exception.
                if logger is not None:
                    logger.debug("Exception during cursor cleanup in __del__: %s", e)

    @uncancellable_cursor_operation
    def scroll(
        self, value: int, mode: str = "relative"
    ) -> None:  # pylint: disable=too-many-branches
        """
        Advance a forward-only cursor without materializing skipped rows:
          - relative(N>0): consume N rows; rownumber = previous + N;
            next fetch returns the following row.
          - absolute(-1): before first (rownumber = -1), no data consumed.
          - absolute(0): position so next fetch returns first row;
            rownumber stays 0 even after that fetch.
          - absolute(k>0): next fetch returns row index k (0-based);
            rownumber == k after scroll.
        """
        logger.debug(
            "scroll: Scrolling cursor - mode=%s, value=%d, current_rownumber=%d",
            mode,
            value,
            self._rownumber,
        )
        self._check_closed()

        # Clear messages per DBAPI
        self.messages = []

        if mode not in ("relative", "absolute"):
            logger.error("scroll: Invalid mode - mode=%s", mode)
            raise ProgrammingError(
                "Invalid scroll mode",
                f"mode must be 'relative' or 'absolute', got '{mode}'",
            )
        if not self._has_result_set:
            logger.error("scroll: No active result set")
            raise ProgrammingError(
                "No active result set",
                "Cannot scroll: no result set available. Execute a query first.",
            )
        if not isinstance(value, int):
            logger.error("scroll: Invalid value type - type=%s", type(value).__name__)
            raise ProgrammingError(
                "Invalid scroll value type",
                f"scroll value must be an integer, got {type(value).__name__}",
            )

        # Relative backward not supported
        if mode == "relative" and value < 0:
            logger.error("scroll: Backward scrolling not supported - value=%d", value)
            raise NotSupportedError(
                "Backward scrolling not supported",
                f"Cannot move backward by {value} rows on a forward-only cursor",
            )

        # Absolute positioning not supported with forward-only cursors
        if mode == "absolute":
            raise NotSupportedError(
                "Absolute positioning not supported",
                "Forward-only cursors do not support absolute positioning",
            )

        try:
            if mode == "relative":
                if value == 0:
                    return

                # callproc() buffered this result and already drained its native rows.
                procedure_rows: deque[list[Any]] | None = getattr(self, "_procedure_rows", None)
                if procedure_rows is not None:
                    if value > len(procedure_rows):
                        procedure_rows.clear()
                        raise IndexError(
                            "Cannot scroll to specified position: end of result set reached"
                        )
                    for _ in range(value):
                        procedure_rows.popleft()
                else:
                    # Select logical rows without materializing pending Arrow payloads.
                    for i in range(value):
                        ret = ddbc_bindings.DDBCSQLFetch(self.hstmt)
                        check_error(ddbc_sql_const.SQL_HANDLE_STMT.value, self.hstmt, ret)
                        if ret == ddbc_sql_const.SQL_NO_DATA.value:
                            raise IndexError(
                                "Cannot scroll to specified position: end of result set reached"
                            )

                # Update position tracking
                self._rownumber = self._rownumber + value
                self._next_row_index = self._rownumber + 1
                if procedure_rows is not None:
                    self.rowcount = self._next_row_index
                logger.debug(
                    "scroll: Scroll complete - new_rownumber=%d, next_row_index=%d",
                    self._rownumber,
                    self._next_row_index,
                )
                return

        except Exception as e:  # pylint: disable=broad-exception-caught
            if isinstance(e, (IndexError, NotSupportedError)):
                raise
            raise IndexError(f"Scroll operation failed: {e}") from e

    def skip(self, count: int) -> None:
        """
        Skip the next count records in the query result set.

        Args:
            count: Number of records to skip.

        Raises:
            IndexError: If attempting to skip past the end of the result set.
            ProgrammingError: If count is not an integer.
            NotSupportedError: If attempting to skip backwards.
        """
        self._check_closed()

        # Clear messages
        self.messages = []

        # Simply delegate to the scroll method with 'relative' mode
        self.scroll(count, "relative")

    def _execute_tables(  # pylint: disable=too-many-arguments,too-many-positional-arguments
        self,
        stmt_handle: ddbc_bindings.SqlHandle | None,
        catalog_name: str | None = None,
        schema_name: str | None = None,
        table_name: str | None = None,
        table_type: str | None = None,
    ) -> None:
        """
        Execute SQLTables ODBC function to retrieve table metadata.

        Args:
            stmt_handle: ODBC statement handle
            catalog_name: The catalog name pattern
            schema_name: The schema name pattern
            table_name: The table name pattern
            table_type: The table type filter
            search_escape: The escape character for pattern matching
        """
        # Convert None values to empty strings for ODBC
        catalog = "" if catalog_name is None else catalog_name
        schema = "" if schema_name is None else schema_name
        table = "" if table_name is None else table_name
        types = "" if table_type is None else table_type

        # Call the ODBC SQLTables function
        retcode = ddbc_bindings.DDBCSQLTables(stmt_handle, catalog, schema, table, types)

        # Check return code and handle errors
        check_error(ddbc_sql_const.SQL_HANDLE_STMT.value, stmt_handle, retcode)

        # Capture any diagnostic messages
        if stmt_handle and retcode in (
            ddbc_sql_const.SQL_SUCCESS_WITH_INFO.value,
            ddbc_sql_const.SQL_NO_DATA.value,
        ):
            self.messages.extend(ddbc_bindings.DDBCSQLGetAllDiagRecords(stmt_handle))

    @uncancellable_cursor_operation
    def tables(
        self,
        table: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        tableType: str | list[str] | tuple[str, ...] | None = None,
    ) -> Cursor:  # pylint: disable=too-many-arguments,too-many-positional-arguments
        """
        Returns information about tables in the database that match the given criteria using
        the SQLTables ODBC function.

        Args:
            table (str, optional): The table name pattern. Default is None (all tables).
            catalog (str, optional): The catalog name. Default is None.
            schema (str, optional): The schema name pattern. Default is None.
            tableType (str or list, optional): The table type filter. Default is None.
                                              Example: "TABLE" or ["TABLE", "VIEW"]

        Returns:
            Cursor: The cursor object itself for method chaining with fetch methods.
        """
        self._check_closed()
        self._reset_cursor()

        # Format table_type parameter - SQLTables expects comma-separated string
        table_type_str = None
        if tableType is not None:
            if isinstance(tableType, (list, tuple)):
                table_type_str = ",".join(tableType)
            else:
                table_type_str = str(tableType)

        try:
            # Call SQLTables via the helper method
            self._execute_tables(
                self.hstmt,
                catalog_name=catalog,
                schema_name=schema,
                table_name=table,
                table_type=table_type_str,
            )

            # Define fallback description for tables
            fallback_description: _Description = [
                ("table_cat", str, None, 128, 128, 0, True),
                ("table_schem", str, None, 128, 128, 0, True),
                ("table_name", str, None, 128, 128, 0, False),
                ("table_type", str, None, 128, 128, 0, False),
                ("remarks", str, None, 254, 254, 0, True),
            ]

            # Use the helper method to prepare the result set
            return self._prepare_metadata_result_set(fallback_description=fallback_description)

        except Exception as e:  # pylint: disable=broad-exception-caught
            # Log the error and re-raise
            logger.error(f"Error executing tables query: {e}")
            raise

    @staticmethod
    def _adapt_bulkcopy_vectors(
        rows: Iterable[tuple[Any, ...]], core: PyCoreModule
    ) -> Iterator[tuple[Any, ...]]:
        carrier = getattr(core, "BulkCopyVector", None)
        for row in rows:
            vector_type = _optional_types.vector_type
            if isinstance(row, tuple) and any(type(value) is vector_type for value in row):
                if carrier is None:
                    raise NotSupportedError(
                        driver_error="Vector bulk copy requires a vector-capable pycore build",
                        ddbc_error="The installed pycore does not expose BulkCopyVector",
                    )
                yield tuple(
                    (
                        carrier(value.values, value.base_type)
                        if type(value) is vector_type
                        else value
                    )
                    for value in row
                )
            else:
                yield row

    def _next_procedure_result(self) -> bool:
        self._json_decode_indices = ()
        self._cached_column_map = None
        self._cached_column_map_lower = None
        self._cached_converter_map = None
        self._cached_converters_generation = -1
        self._uuid_str_indices = None
        self._clear_rownumber()
        if not self._procedure_results:
            self.description = None
            self._column_sql_types = None
            self._procedure_rows = deque()
            self.rowcount = -1
            return False
        metadata, rows, rowcount = self._procedure_results.popleft()
        self._initialize_description(metadata)
        self._procedure_rows = deque(rows)
        self.rowcount = rowcount
        if self.description:
            self._reset_rownumber()
            self._uuid_str_indices = self._compute_uuid_str_indices()
        return True

    @uncancellable_cursor_operation
    def callproc(
        self, procname: str, parameters: Optional[Sequence[Any]] = None
    ) -> Optional[Sequence[Any]]:
        """
        Call a stored database procedure with the given name.

        Args:
            procname: Name of the stored procedure to call
            parameters: Optional sequence of parameters to pass to the procedure

        Returns:
            A sequence containing the result parameters (input parameters unchanged,
            output parameters with their new values)

        Vector outputs use OutputParameter(SQL_SS_VECTOR, dimensions, subtype) or
        InputOutputParameter(Vector(...)). JSON outputs use OutputParameter(SQL_JSON,
        size) or InputOutputParameter(Json(...) or None, size=size), with size in
        UTF-16 code units. JSON values follow json_output; registered converters
        apply only to result-set columns. Overflow raises DataError after execution,
        without retrying the procedure. Results are buffered so output values
        are available on return; fetch methods and nextset() expose those results.
        procname may be 1-3 parts; parts may already be bracket-quoted.
        Use execute() to pass table-valued parameters.
        """
        self._check_closed()
        self._execution_json_output = self._json_output
        self._executing = True
        try:
            if not isinstance(procname, str) or not procname or "\0" in procname:
                raise ValueError("procname must be a non-empty procedure name")
            name = _quote_procedure_name(procname)
            if isinstance(parameters, (str, bytes, bytearray)):
                raise TypeError("parameters must be a sequence of parameter values")
            values = list(parameters) if parameters is not None else []
            from .vector import OutputParameter

            json_outputs = [
                (index, value)
                for index, value in enumerate(values)
                if isinstance(value, OutputParameter)
                and value.sql_type == ddbc_sql_const.SQL_SS_JSON.value
            ]
            if json_outputs or any(
                isinstance(value, _optional_types.json_type) for value in values
            ):
                self._require_json_provider()
            if any(isinstance(value, TableValuedParameter) for value in values):
                raise NotSupportedError(
                    "callproc() does not support table-valued parameters",
                    "Use execute() for statements that pass table-valued parameters",
                )
            query = "{CALL " + name + "(" + ",".join("?" for _ in values) + ")}"
            self._soft_reset_cursor()
            self.messages = []
            if self._cached_decoding_generation != self._connection._decoding_generation:
                self._refresh_decoding_cache()
            self.last_executed_stmt = ""
            self.is_stmt_prepared = [False]
            outputs, results = ddbc_bindings.DDBCCallProc(
                self.hstmt,
                query,
                values,
                self._get_encoding_settings(),
                self.messages,
                self._cached_char_encoding,
                self._cached_wchar_encoding,
                self._cached_char_ctype,
            )
            self._reset_inputsizes()
            if json_outputs:
                if self._execution_json_output == "objects":
                    from .json import _decode_json

                    for index, _ in json_outputs:
                        if outputs[index] is not None:
                            try:
                                outputs[index] = _decode_json(outputs[index])
                            except DataError as error:
                                raise DataError(
                                    f"{error.driver_error} in output parameter {index + 1}", ""
                                ) from error
                for index, parameter in json_outputs:
                    parameter.value = outputs[index]
            self._procedure_results = deque(results)
            self._next_procedure_result()
            return outputs
        finally:
            self._executing = False

    def setoutputsize(self, size: int, column: Optional[int] = None) -> None:
        """
        Set a column buffer size for fetches of large columns.

        This method is optional and is not implemented in this driver.

        Args:
            size: Maximum size of the column buffer
            column: Optional column index (0-based) to set the size for

        Note:
            This method is a no-op in this implementation as buffer sizes
            are managed automatically by the underlying driver.
        """
        # This is a no-op - buffer sizes are managed automatically


# Installed only where CPython supplies public dictionary/type/function watchers.
# Python 3.10/3.11 and free-threaded builds retain the methods above.
from mssql_python._native_fetch import install as _install_native_fetch

_NATIVE_FETCH_RUNTIME = _install_native_fetch(Cursor, Row, globals())
