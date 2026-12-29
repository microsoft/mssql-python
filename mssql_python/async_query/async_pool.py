"""Internal asyncio connection pool backed by mssql-py-core.

``_AsyncPool`` is an internal, opt-in preview. It is not public API, and its
names, defaults and behavior may change. The native pool owns capacity, reset,
cleanup and the canonical pool key; this module only binds that pool to the
Python connection-string API.

Scope:
    SQL-password authentication, managed identity and client-secret service
    principal authentication are pooled. Entra modes need a trusted concrete
    tenant passed as ``entra_tenant``; ``managed_identity_tenant`` remains a
    managed-identity-only compatibility alias. Managed identity needs
    ``Authentication=ActiveDirectoryMSI``. Omit ``UID`` for system-assigned
    identity and pass its trusted current ARM ``principalId`` as
    ``managed_identity_principal_id``; set ``UID`` to the client ID for
    user-assigned identity. Pooled system-assigned identity is qualified only
    on Linux so far and fails closed with ``InterfaceError`` elsewhere. The
    server's authority must match the tenant before credential construction,
    and each physical login acquires its own token. A caller-owned async
    ``token_provider`` is pooled when the native runtime advertises
    ``_ASYNC_POOL_TOKEN_PROVIDER_VERSION``: it is awaited once per connect,
    including on reuse, and its exact token keys the pool; the driver never
    closes it. A raw token in ``attrs_before[SQL_COPT_SS_ACCESS_TOKEN]`` is
    pooled when the native runtime advertises ``_ASYNC_POOL_RAW_TOKEN_VERSION``:
    its exact token keys the pool with unknown expiry and is never refreshed.
    Exact tokens with the same options share one rotation family, so admitting
    a different token retires the idle sessions of earlier tokens.
    ``ActiveDirectoryDefault`` is pooled when the runtime advertises
    ``_ASYNC_POOL_DEFAULT_VERSION``: it needs ``entra_tenant`` and no UID, PWD,
    ``managed_identity_tenant`` or ``managed_identity_principal_id``, and each
    connect creates one driver-owned ``DefaultAzureCredential`` that requests
    that tenant before lookup, is closed once its work settles, and keys the
    pool by its exact token, because Default can resolve to a different
    identity. Certificate credentials, Trusted_Connection=Yes and other Entra
    modes are rejected with ``InterfaceError`` before any I/O.
    ConnectRetryCount follows the Recovery rules below.
    ``mssql_python.pooling(...)`` controls only the sync pool, and this pool does
    not change sync behavior.

Recovery:
    With a native runtime exposing ``_ASYNC_POOL_RECOVERY_VERSION``, a borrowed
    connection recovers transparently from a broken session, like a direct async
    connection. ConnectRetryCount (0-255, default 1; zero disables recovery) is
    the total number of reconnection attempts, ConnectRetryInterval (1-60
    seconds, default 10) the wait between them. Connection-string parsing
    rejects other values with ``ValueError`` before the native runtime or any
    I/O, as for direct connections. Recovery happens only before a request is
    sent, and never inside an open transaction or with unread results. It keeps
    the connection's pool slot, may change the server session (and SPID) and
    prepares statements again. A request that may have reached the server is
    never replayed: its error is raised instead. When recovery fails, is refused
    or is interrupted, the connection becomes unusable (``InterfaceError``) and
    ``close()`` discards it, releasing its slot. The query timeout covers
    recovery and execution together, and cancellation stops recovery and raises
    ``CancelledError``. Managed identity and service principal recovery acquire
    their token through a new credential on the caller's event loop, so a
    service principal's client secret is retained for the borrow while recovery
    is enabled; ConnectRetryCount=0 keeps it only for the connect call. A pooled
    ``token_provider`` connection is not recovered: an omitted ConnectRetryCount
    is treated as zero and a nonzero one is rejected with ``InterfaceError``
    before the provider is awaited or any I/O. A pooled raw token is not
    recovered either: a nonzero ConnectRetryCount is rejected with
    ``InterfaceError`` before any I/O. The same holds for a pooled
    ``ActiveDirectoryDefault`` connection, whose nonzero ConnectRetryCount is
    rejected before any credential or I/O. Pooling runtimes without
    ``_ASYNC_POOL_RECOVERY_VERSION`` reject a nonzero ConnectRetryCount and
    treat an omitted one as zero.

Ownership:
    Create the pool inside a running event loop. It is bound to that loop and to
    the creating process; using it from another loop raises ``InterfaceError``.
    Fork limitation: a pool used after ``os.fork()`` raises ``InterfaceError``,
    and connections inherited across a fork must not be used. Create pools and
    connections in the child process instead.

Configuration:
    ``acquire_timeout`` (default 30), ``cleanup_timeout`` (default 5) and
    ``shutdown_timeout`` (default 30) are finite positive seconds.
    ``max_size`` (default 100) limits physical connections per pool key, not
    per manager, so two keys can hold up to twice that many. ``max_waiting``
    (default None, unlimited) limits queued callers per key; a full queue raises
    ``OperationalError`` with ``pool_reason="WaitQueueFull"`` without opening a
    connection. ``idle_timeout`` (default 600, zero allowed) is pruned lazily on
    the next acquisition; there is no background cleanup task.

Keys:
    Connections are reused only between requests whose effective settings
    match: endpoint, database, SQL login and password or Entra tenant, auth
    mode, normalized client ID, system-assigned principal ID and credential
    fingerprint, or exact provider, raw or Default token, application name and
    intent, TLS and certificate settings, packet size, keep-alive, IP
    preference, login timeout and recovery settings. Rotating a client secret,
    provider token, raw token or Default token selects a different physical
    session. Autocommit and ``isolation_level`` are reapplied to each checkout
    and do not partition.

Connect:
    ``_AsyncConnection.connect(..., pool=pool)`` waits in FIFO order for
    capacity. ``acquire_timeout`` (per call, else the pool's value) is one
    absolute deadline covering Python preparation, queueing, login and reset;
    expiry raises ``OperationalError`` with ``pool_reason="AcquireTimeout"``.
    A connection delivered after the deadline is discarded. Each checkout is
    reset and gets the requested isolation, READ COMMITTED when omitted.
    A pool disabled when the request is admitted opens an unpooled connection
    that the caller owns; once admitted, timeouts, closure and errors never fall
    back to an unpooled connection. Cancellation propagates as
    ``CancelledError`` and discards any partially acquired connection.

Return:
    ``close()`` rolls back an active transaction. A clean ``async with`` exit
    commits when autocommit is off; an exceptional exit rolls back and preserves
    the block's exception. A raw BEGIN under autocommit is rolled back, not
    committed. Unread results are drained first, and a server error found while
    draining prevents the commit. Only a clean, quiescent session returns to the
    pool, within ``cleanup_timeout``; interrupted, cancelled or failed work is
    discarded. Dropping the last reference to a connection discards it rather
    than returning it, so ``close()`` is the reuse path.

Cursors:
    An open cursor keeps its connection alive after the application drops its
    own reference. After ``connection.close()`` the old cursors fail with
    "Connection is closed" and cannot reach the next borrower. A closed cursor
    releases its connection reference, unlike the sync cursor, so it cannot keep
    a pooled session checked out. Closing one cursor leaves siblings usable.

Lifecycle:
    ``disable()`` stops admission and discards idle connections; checked-out
    connections stay usable. ``enable()`` resumes with the same configuration.
    ``aclose()`` and ``async with`` exit permanently stop admission and wait up
    to ``shutdown_timeout`` for borrowed connections; a timeout raises
    ``OperationalError`` with ``pool_reason="ShutdownTimeout"`` and a later
    ``aclose()`` can finish the shutdown. Connecting through a closed pool raises
    ``InterfaceError`` with ``pool_reason="Closed"``.
"""

from types import TracebackType
from typing import cast

from ._native import load_py_core
from .exception_translator import translate_py_core_exceptions


class _AsyncPool:
    """Thin wrapper over the loop-bound native async pool manager."""

    def __init__(
        self,
        *,
        acquire_timeout: int | float = 30,
        cleanup_timeout: int | float = 5,
        shutdown_timeout: int | float = 30,
        max_size: int = 100,
        max_waiting: int | None = None,
        idle_timeout: int | float = 600,
    ) -> None:
        with translate_py_core_exceptions():
            py_core = load_py_core()
            native_type = getattr(py_core, "_AsyncPool", None)
            if native_type is None:
                raise ImportError(
                    "The installed mssql-python-rs dependency does not provide _AsyncPool; "
                    "install a version with async pooling support."
                )
            self._native_pool = native_type(
                acquire_timeout=acquire_timeout,
                cleanup_timeout=cleanup_timeout,
                shutdown_timeout=shutdown_timeout,
                max_size=max_size,
                max_waiting=max_waiting,
                idle_timeout=idle_timeout,
            )
        self._acquire_timeout = float(acquire_timeout)

    def enable(self) -> None:
        """Enable admission using the pool's existing configuration."""
        with translate_py_core_exceptions():
            self._native_pool.enable()

    def disable(self) -> None:
        """Stop pooled admission without revoking checked-out connections."""
        with translate_py_core_exceptions():
            self._native_pool.disable()

    async def aclose(self) -> None:
        """Permanently stop admission and wait for owned work to settle."""
        with translate_py_core_exceptions():
            await self._native_pool.aclose()

    async def __aenter__(self) -> "_AsyncPool":
        with translate_py_core_exceptions():
            await self._native_pool.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool | None:
        with translate_py_core_exceptions():
            return cast(
                bool | None,
                await self._native_pool.__aexit__(exc_type, exc_value, traceback),
            )
