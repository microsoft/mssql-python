# Async connection pooling: public API proposal (draft)

Status: draft for API-owner review, ADO work item 50635 ("[Async pooling] Public API
and release rollout"). Nothing here is approved. The async API stays a preview that is
under active development and not intended for production use, and this document makes
no support claim.

Source design: "Integrating Async Connection Pooling with mssql-python" (mssql-rs
`docs/async-connection-pooling-mssql-python-integration.md`), sections 1, 2, 4, 6.6,
7 and 8.2.

## 1. Proposed public surface

All names live in `mssql_python.async_query`. Nothing is added to the top-level
`mssql_python` package.

```python
class AsyncPool:
    def __init__(
        self,
        *,
        acquire_timeout: int | float,  # required, finite, > 0
        cleanup_timeout: int | float,  # required, finite, > 0
        shutdown_timeout: int | float,  # required, finite, > 0
        max_size: int = 100,  # per pool key, > 0
        max_waiting: int | None = None,  # per pool key, None or > 0
        idle_timeout: int | float = 600,  # >= 0
    ) -> None: ...
    def enable(self) -> None: ...
    def disable(self) -> None: ...
    async def aclose(self) -> None: ...
    async def __aenter__(self) -> "AsyncPool": ...
    async def __aexit__(self, exc_type, exc_value, traceback) -> bool | None: ...


class AsyncConnection:
    @classmethod
    async def connect(
        cls,
        connection_str: str = "",
        autocommit: bool = False,
        timeout: int = 0,
        python_logger: Any | None = None,
        *,
        token_provider: AsyncTokenProvider | None = None,
        pool: AsyncPool | None = None,
        acquire_timeout: int | float | None = None,
        isolation_level: str | None = None,
        entra_tenant: str | None = None,
        managed_identity_tenant: str | None = None,
    ) -> "AsyncConnection": ...
    def cursor(self) -> "AsyncCursor": ...
    # commit, rollback, close, async context manager, timeout, autocommit,
    # closed and is_connected are unchanged from _AsyncConnection.


class AsyncCursor:
    # Unchanged from _AsyncCursor.
    ...
```

Implementation: `AsyncConnection`, `AsyncCursor` and `AsyncPool` are bound to the
existing `_AsyncConnection`, `_AsyncCursor` and `_AsyncPool` classes (identity, not
subclasses). One class per role means `cursor()` results, `isinstance` checks and the
`pool` type check all agree, with no duplicated logic. `AsyncPool` wraps the native
`mssql_py_core._AsyncPool` manager, which is the only pool and the only key authority;
Python builds no pool key.

Semantics carried over from the current preview (see the README section "Async
connection pooling (preview)" and `mssql_python/async_query/async_pool.py`):

- `AsyncPool` is created in a running event loop and bound to that loop and process.
- `max_size` and `max_waiting` apply per pool key, not per manager. A full wait queue
  raises `OperationalError` with `pool_reason="WaitQueueFull"` without a direct
  fallback.
- Invalid configuration raises `InterfaceError` naming the setting; zero is valid only
  for `idle_timeout`; booleans are rejected.
- Unsupported pooled options and authentication modes are rejected before network I/O.

## 2. What is unchanged

- `_AsyncConnection`, `_AsyncCursor` and `_AsyncPool` remain importable, with the same
  `__name__`, `repr` and behavior.
- `AsyncConnection.connect` keeps its positional parameters (`connection_str`,
  `autocommit`, `timeout`, `python_logger`) in the same order; all newer parameters are
  keyword-only. This draft adds no parameter.
- `pool=None` (the default) keeps the existing direct, unpooled path.
- The three pool timeouts stay required keyword arguments with no default.
- Sync `mssql_python.connect` and `mssql_python.pooling(max_size=100, idle_timeout=600,
  enabled=True)` are unchanged; `pooling()` controls only the sync ODBC pool.
- The module and class preview warnings are kept.

## 3. Current support boundary (pinned `mssql-python-rs` 0.6.0)

| Authentication | Pooled today |
|---|---|
| SQL password | Accepted; live tests against SQL Server in this repository |
| User-assigned managed identity with tenant | Accepted; mocked and loopback tests only |
| Client-secret service principal with `entra_tenant` | Needs a newer native runtime; 0.6.0 raises `NotSupportedError` |
| System-assigned managed identity, `ActiveDirectoryDefault`, `token_provider`, `Trusted_Connection=Yes` | Rejected before I/O |
| Other Entra modes | Rejected for async (direct and pooled) |

"Accepted" means the code admits the request. Per ADO 50635, every advertised
authentication and platform combination needs real evidence; unverified modes stay
disabled and documented.

## 4. Open decisions

Each item lists the current draft choice and the main alternative.

1. **Public names.** Draft: `AsyncConnection`, `AsyncCursor`, `AsyncPool` in
   `mssql_python.async_query`, bound to the existing private classes, so `__name__`,
   `repr` and a few messages (for example "pool must be an _AsyncPool or None" and the
   `TypeError` for a missing timeout) still show private names. Alternative: rename the
   classes to the public names and keep private aliases, which changes `__name__` and
   `repr`; or also export them from the top-level `mssql_python` package.
2. **Timeout defaults.** Draft: `acquire_timeout`, `cleanup_timeout` and
   `shutdown_timeout` are required and have no default, because the design marks them
   TBD pending team agreement and workload validation. Alternative: approve a numeric
   default for each after workload validation and make them optional.
3. **Positional arguments for `AsyncPool`.** Draft: keyword-only. Alternative: accept
   positional arguments, which fixes the parameter order as public API.
4. **`max_waiting` default.** Draft: `None` (no queue limit per key). Alternative: a
   finite default so saturation fails fast with `WaitQueueFull`.
5. **`token_refresh_margin` exposure.** Draft: not exposed; the design inherits 300
   seconds and the 0.6.0 native pool has no such parameter. Alternative: add
   keyword-only `token_refresh_margin=300` (zero allowed) once the native pool accepts
   it.
6. **`disable()` and `enable()` semantics.** Draft: `disable()` is synchronous, stops
   admission and discards idle connections while checked-out connections stay usable;
   `enable()` resumes with the stored configuration; repeated calls are accepted;
   `enable()` after `aclose()` raises `InterfaceError` (`pool_reason="Closed"`);
   re-enable retains old reservations. Alternative: drop `enable()` and `disable()`
   from the public surface and keep only `aclose()`, or make `disable()` awaitable so
   it can wait for idle cleanup.
7. **`isolation_level` default.** Draft: omitted means `READ COMMITTED` for pooled
   checkouts; a direct connect without it keeps its existing initialization.
   Alternative: apply `READ COMMITTED` to direct connects too for consistency, or leave
   pooled sessions at the reset server default.
8. **Pool disabled at admission.** Draft: the request opens a direct connection owned
   by the caller, using the same prepared options and deadline; after admission there
   is never a direct fallback. Alternative: raise `InterfaceError` so the caller
   chooses whether to connect directly.
9. **Versioning and preview label.** Draft: ship the names as a preview in
   `mssql_python.async_query`, with the existing "under active development, not for
   production" warnings and no compatibility guarantee. Alternative: keep the names
   private until the release gates pass, or publish them under an explicitly
   experimental module or opt-in flag.
10. **Platform and authentication matrix for the first release.** Draft: no support
    claim yet. Candidate first scope is pooled SQL password authentication on the
    platforms with recorded live evidence; managed identity and service principal
    pooling stay unclaimed until live Azure SQL evidence exists per platform (Windows,
    Linux, macOS). Alternative: include user-assigned managed identity and client-secret
    service principal in the first release once that evidence is recorded.
