"""Public asynchronous connection backed directly by mssql-py-core.

Warning:
    Async query execution APIs are under active development and are not intended
    for production use. Their signatures, behavior, error handling, and compatibility
    may change without notice.
"""

import asyncio
import math
import sys
import time
from collections.abc import Awaitable, Mapping
from contextlib import suppress
from types import TracebackType
from typing import Any, Optional, Protocol, TYPE_CHECKING

if TYPE_CHECKING:
    from .._pycore_types import AsyncCoreConnection, PyCoreModule
    from .async_pool import _AsyncPool

from ..logging import logger
from ._native import load_py_core
from ._connection_context import (
    async_connection_context_from_params,
    parse_async_connection_string,
)
from .async_cursor import _AsyncCursor  # pyright: ignore[reportPrivateUsage]
from .exception_translator import (
    DataError,
    DatabaseError,
    Error,
    IntegrityError,
    InterfaceError,
    InternalError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    Warning,
    translate_py_core_exceptions,
)

_monotonic = time.monotonic


async def _release_undelivered(connect: object) -> None:
    # Native delivery can finish just before the caller is cancelled or times
    # out. The done future, still referenced from the exception traceback, would
    # otherwise keep the session checked out, so return it explicitly.
    if (
        not asyncio.isfuture(connect)
        or not connect.done()
        or connect.cancelled()
        or connect.exception() is not None
    ):
        return
    with suppress(Exception):
        await connect.result().close()


async def _await_within(future: "asyncio.Future[Any]", timeout: float) -> Any:
    # asyncio.wait never cancels on timeout, so expiry and caller cancellation
    # stay distinct on every Python version. asyncio.wait_for before 3.12 could
    # instead return a result that finished just before the caller was cancelled.
    try:
        done, _ = await asyncio.wait((future,), timeout=timeout)
    except asyncio.CancelledError:
        future.cancel()
        raise
    if not done:
        future.cancel()
        raise asyncio.TimeoutError
    return future.result()


def _acquire_timeout_error(message: str) -> OperationalError:
    error = OperationalError("Async operation failed", message)
    setattr(error, "pool_reason", "AcquireTimeout")
    return error


def _is_trusted_connection(context: Mapping[str, Any]) -> bool:
    # Matches py-core, which enables integrated authentication only for an
    # ASCII, case-insensitive "Yes".
    value = context.get("trusted_connection")
    return isinstance(value, str) and value.isascii() and value.lower() == "yes"


def _require_pooled_integrated(
    py_core: "PyCoreModule",
    context: Mapping[str, Any],
    *,
    token_provider: object,
    entra_tenant: str | None,
    managed_identity_tenant: str | None,
    managed_identity_principal_id: str | None,
) -> None:
    """Reject pooled Trusted_Connection=Yes before any native call when unusable."""
    version = getattr(py_core, "_ASYNC_POOL_INTEGRATED_VERSION", None)
    if type(version) is not int or version < 1:
        raise InterfaceError(
            "Async operation failed",
            "pooled Trusted_Connection=Yes requires an mssql-python-rs runtime "
            "supporting pooled integrated authentication",
        )
    # The native pool keys integrated logins by the OS identity alone, so it
    # rejects these inputs; UID and PWD are ignored there, as ODBC ignores them.
    conflicts = [
        name
        for name, supplied in (
            ("Authentication", bool(str(context.get("authentication") or "").strip())),
            ("token_provider", token_provider is not None),
            ("entra_tenant", entra_tenant is not None),
            ("managed_identity_tenant", managed_identity_tenant is not None),
            ("managed_identity_principal_id", managed_identity_principal_id is not None),
        )
        if supplied
    ]
    if conflicts:
        raise InterfaceError(
            "Async operation failed",
            "pooled Trusted_Connection=Yes cannot be combined with " + ", ".join(conflicts),
        )
    if sys.platform != "win32" and not sys.platform.startswith("linux"):
        raise InterfaceError(
            "Async operation failed",
            "pooled integrated authentication is supported only on Windows and Linux; "
            "use a direct connection on this platform",
        )


class _AccessToken(Protocol):
    @property
    def token(self) -> str: ...


class AsyncTokenProvider(Protocol):
    """Caller-owned async credential returning an object with a token string."""

    def get_token(self, scope: str, /) -> Awaitable[_AccessToken]:
        """Acquire a token without blocking the caller's event loop."""
        ...


class _AsyncConnection:
    """Thin Python wrapper over ``mssql_py_core.PyAsyncConnection``.

    Warning:
        This preview API is under active development and is not intended for production use.
        Its signatures, behavior, error handling, and compatibility may change without notice.

    Busy or broken connection operations raise OperationalError; closed connections raise
    InterfaceError. The original backend exception is retained as __cause__, whether the
    backend uses a built-in RuntimeError or a native DB-API exception.
    """

    Warning = Warning
    Error = Error
    InterfaceError = InterfaceError
    DatabaseError = DatabaseError
    DataError = DataError
    OperationalError = OperationalError
    IntegrityError = IntegrityError
    InternalError = InternalError
    ProgrammingError = ProgrammingError
    NotSupportedError = NotSupportedError

    def __init__(self, py_core_async_connection: "AsyncCoreConnection") -> None:
        self._py_core_async_connection = py_core_async_connection

    @classmethod
    async def connect(
        cls,
        connection_str: str = "",
        autocommit: bool = False,
        timeout: int = 0,
        python_logger: Optional[Any] = None,
        *,
        token_provider: Optional[AsyncTokenProvider] = None,
        pool: Optional["_AsyncPool"] = None,
        acquire_timeout: int | float | None = None,
        isolation_level: str | None = None,
        entra_tenant: str | None = None,
        managed_identity_tenant: str | None = None,
        managed_identity_principal_id: str | None = None,
    ) -> "_AsyncConnection":
        """Establish a direct or pooled async connection.

        ``token_provider`` supplies a caller-owned async credential. It cannot
        be combined with Authentication, UID, PWD, or Trusted_Connection=Yes.
        Py-core acquires tokens and manages built-in azure.identity.aio
        credentials; it never closes a caller-supplied provider. With ``pool``
        and a native runtime advertising ``_ASYNC_POOL_TOKEN_PROVIDER_VERSION``,
        the provider is awaited exactly once per connect on the caller's loop
        and contextvars, including when an idle session is reused. The exact
        token keys the pool: an equal token may reuse a session, a rotated token
        opens a new one, and no other identity is tried. It cannot be combined
        with ``entra_tenant`` or ``managed_identity_tenant``. Older runtimes
        reject the combination with ``InterfaceError`` before calling the
        provider.

        ``pool`` borrows a reset session from an internal ``_AsyncPool``. A
        native runtime exposing the managed identity connect arguments accepts
        managed identity when ``Authentication=ActiveDirectoryMSI`` and
        ``managed_identity_tenant`` or ``entra_tenant`` is the trusted tenant.
        Set ``UID`` to the client ID for user-assigned identity. Omit ``UID``
        for system-assigned identity and pass its trusted current ARM
        ``principalId`` in ``managed_identity_principal_id``; this requires the
        native async pool auth contract v2, which the committed ``0.6.0`` native
        pin exposes. Pooled system-assigned identity is only qualified on Linux
        so far; other platforms fail closed with ``InterfaceError`` before any
        native call until their live qualification exists. Direct
        system-assigned connections and pooled user-assigned identity are
        unaffected. A native runtime exposing ``entra_tenant`` also accepts
        client-secret service principal authentication; the committed ``0.6.0``
        native pin predates it. ``managed_identity_tenant`` remains a
        managed-identity-only compatibility alias. Tenant inputs cannot be
        combined. The tenant and principal arguments apply only to pooled
        connections; direct managed identity connections need neither. Other
        Entra modes remain unpooled and are rejected when a pool is supplied.
        A native runtime exposing ``_ASYNC_POOL_RECOVERY_VERSION`` recovers a
        borrowed session like a direct one, under ConnectRetryCount and
        ConnectRetryInterval, except with a pooled ``token_provider``, which
        still rejects a nonzero ConnectRetryCount; older pooling runtimes reject
        a nonzero ConnectRetryCount.

        ``Trusted_Connection=Yes`` is pooled only when the native runtime
        advertises pooled integrated authentication
        (``_ASYNC_POOL_INTEGRATED_VERSION``), and only on Windows and Linux. The
        login uses the calling thread's Windows identity or the default
        Kerberos principal and credential cache at connect time; each pooled
        login is bound to that identity, so switching the cache or identity
        selects a different pooled session. A Windows thread that impersonates
        another identity is rejected. It cannot be combined with any
        Authentication value, ``token_provider``, ``entra_tenant``,
        ``managed_identity_tenant`` or ``managed_identity_principal_id``; this
        ``InterfaceError`` precedes the ``NotSupportedError`` that an
        unsupported Authentication mode raises elsewhere. UID and PWD are
        ignored, as for a direct trusted connection. Without the native capability, on macOS and on
        other platforms, pooled ``Trusted_Connection=Yes`` raises
        ``InterfaceError`` before any native call. Direct trusted connections
        are unaffected.

        ``acquire_timeout`` is one absolute deadline in seconds for the whole
        connect; with a pool it defaults to the pool's value, and without one it
        adds a total budget on top of the login timeout. ``isolation_level``
        (READ UNCOMMITTED, READ COMMITTED, REPEATABLE READ, SERIALIZABLE or
        SNAPSHOT) is applied to the new or borrowed session; pooled checkouts
        default to READ COMMITTED. See ``async_pool`` for pool semantics.
        """
        started = _monotonic()
        if pool is not None:
            from .async_pool import _AsyncPool

            if not isinstance(pool, _AsyncPool):
                raise InterfaceError("Async operation failed", "pool must be an _AsyncPool or None")
        budget = acquire_timeout
        if budget is None and pool is not None:
            budget = pool._acquire_timeout
        if budget is not None:
            if isinstance(budget, bool) or not isinstance(budget, (int, float)):
                raise InterfaceError(
                    "Async operation failed",
                    "acquire_timeout must be a finite positive number of seconds",
                )
            try:
                budget = float(budget)
            except OverflowError:
                raise InterfaceError(
                    "Async operation failed",
                    "acquire_timeout must be a finite positive number of seconds",
                ) from None
            if not math.isfinite(budget) or budget <= 0:
                raise InterfaceError(
                    "Async operation failed",
                    "acquire_timeout must be a finite positive number of seconds",
                )

        logger_bridge = python_logger
        if logger_bridge is None and logger.is_debug_enabled:
            logger_bridge = logger
        logger.debug(
            "AsyncConnection.connect: starting; autocommit=%s; logger_source=%s",
            autocommit,
            (
                "custom"
                if python_logger is not None
                else "mssql_python" if logger_bridge is not None else "disabled"
            ),
        )
        with translate_py_core_exceptions():
            params = parse_async_connection_string(connection_str, timeout)
            # Pooled integrated conflicts, including Authentication modes the
            # context builder would reject as unsupported, raise InterfaceError.
            if pool is not None and _is_trusted_connection(params):
                _require_pooled_integrated(
                    load_py_core(),
                    params,
                    token_provider=token_provider,
                    entra_tenant=entra_tenant,
                    managed_identity_tenant=managed_identity_tenant,
                    managed_identity_principal_id=managed_identity_principal_id,
                )
            client_context_dict = async_connection_context_from_params(params, timeout)
            py_core = load_py_core()
            pooled_system_identity = (
                pool is not None
                and str(client_context_dict.get("authentication", "")).casefold()
                == "activedirectorymsi"
                and not client_context_dict.get("user_name")
            )
            if pooled_system_identity:
                if not managed_identity_principal_id:
                    raise InterfaceError(
                        "Async operation failed",
                        "pooled system-assigned managed identity requires "
                        "managed_identity_principal_id",
                    )
                auth_version = getattr(py_core, "_ASYNC_POOL_AUTH_VERSION", None)
                if type(auth_version) is not int or auth_version < 2:
                    raise InterfaceError(
                        "Async operation failed",
                        "pooled system-assigned managed identity requires native "
                        "async pool auth contract v2",
                    )
                if not sys.platform.startswith("linux"):
                    raise InterfaceError(
                        "Async operation failed",
                        "pooled system-assigned managed identity is only qualified on "
                        "Linux so far; use a direct connection or user-assigned identity "
                        "on this platform",
                    )
            native_options: dict[str, Any] = {"token_provider": token_provider}
            deadline: float | None = None
            if budget is not None:
                deadline = started + budget
                remaining = deadline - _monotonic()
                if remaining <= 0:
                    raise _acquire_timeout_error(
                        "Async connection acquisition timed out during Python preparation"
                    )
                native_options["acquire_timeout"] = remaining
            if pool is not None:
                native_options["pool"] = pool._native_pool
            if isolation_level is not None:
                native_options["isolation_level"] = isolation_level
            if entra_tenant is not None:
                signature = (
                    getattr(py_core.PyAsyncConnection.connect, "__text_signature__", None) or ""
                )
                if "entra_tenant" not in signature:
                    raise NotSupportedError(
                        "Pooled Entra authentication requires an mssql-python-rs runtime "
                        "supporting entra_tenant",
                        "",
                    )
                native_options["entra_tenant"] = entra_tenant
            if managed_identity_tenant is not None:
                native_options["managed_identity_tenant"] = managed_identity_tenant
            if managed_identity_principal_id is not None:
                native_options["managed_identity_principal_id"] = managed_identity_principal_id

            connect: Awaitable["AsyncCoreConnection"] = py_core.PyAsyncConnection.connect(
                client_context_dict,
                python_logger=logger_bridge,
                autocommit=autocommit,
                **native_options,
            )
            try:
                if deadline is None:
                    # Await the native awaitable as-is so the unbounded direct
                    # path keeps its exact results and exceptions.
                    py_core_async_connection = await connect
                else:
                    connect = pending = asyncio.ensure_future(connect)
                    try:
                        py_core_async_connection = await _await_within(
                            pending, max(0.0, deadline - _monotonic())
                        )
                    except asyncio.TimeoutError as native_error:
                        raise _acquire_timeout_error(
                            "Async connection acquisition timed out"
                        ) from native_error
            except BaseException:
                await _release_undelivered(connect)
                raise
            if deadline is not None and _monotonic() > deadline:
                # Dropping the only references discards the session without
                # spending cleanup time after the caller's deadline.
                del connect, pending, py_core_async_connection
                raise _acquire_timeout_error("Async connection acquisition timed out")
        logger.debug("AsyncConnection.connect: connected")
        return cls(py_core_async_connection)

    def cursor(self) -> _AsyncCursor:
        """Create a public asynchronous cursor sharing this connection."""
        with translate_py_core_exceptions():
            py_core_async_cursor = self._py_core_async_connection.cursor()
        logger.debug("AsyncConnection.cursor: cursor created")
        return _AsyncCursor(py_core_async_cursor, self)

    async def commit(self) -> None:
        """Commit the active transaction, if any."""
        logger.debug("AsyncConnection.commit: starting")
        with translate_py_core_exceptions():
            await self._py_core_async_connection.commit()
        logger.debug("AsyncConnection.commit: completed")

    async def rollback(self) -> None:
        """Roll back the active transaction, if any."""
        logger.debug("AsyncConnection.rollback: starting")
        with translate_py_core_exceptions():
            await self._py_core_async_connection.rollback()
        logger.debug("AsyncConnection.rollback: completed")

    async def close(self) -> None:
        """Close the py-core async connection."""
        logger.debug("AsyncConnection.close: starting")
        with translate_py_core_exceptions():
            await self._py_core_async_connection.close()
        logger.debug("AsyncConnection.close: completed")

    async def __aenter__(self) -> "_AsyncConnection":
        logger.debug("AsyncConnection.__aenter__: entering context")
        with translate_py_core_exceptions():
            await self._py_core_async_connection.__aenter__()
        logger.debug("AsyncConnection.__aenter__: context entered")
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool | None:
        logger.debug(
            "AsyncConnection.__aexit__: exiting context; block_error=%s",
            exc_type is not None,
        )
        with translate_py_core_exceptions():
            result = await self._py_core_async_connection.__aexit__(exc_type, exc_value, traceback)
        logger.debug("AsyncConnection.__aexit__: context exited")
        return result

    @property
    def timeout(self) -> int:
        """Default query timeout inherited by subsequently created cursors."""
        with translate_py_core_exceptions():
            return self._py_core_async_connection.timeout

    @timeout.setter
    def timeout(self, value: int) -> None:
        with translate_py_core_exceptions():
            self._py_core_async_connection.timeout = value
        logger.debug("AsyncConnection.timeout: updated")

    @property
    def autocommit(self) -> bool:
        """Whether the connection was opened in autocommit mode."""
        with translate_py_core_exceptions():
            return self._py_core_async_connection.autocommit

    @property
    def closed(self) -> bool:
        """Whether close has been initiated on the py-core async connection."""
        with translate_py_core_exceptions():
            return self._py_core_async_connection.closed

    def is_connected(self) -> bool:
        """Return whether the py-core async connection remains open."""
        with translate_py_core_exceptions():
            return self._py_core_async_connection.is_connected()

    def __repr__(self) -> str:
        state = "closed" if self.closed else "connected"
        return f"_AsyncConnection({state})"
