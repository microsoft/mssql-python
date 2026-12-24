# Async pool public API decisions

ADO work item 50635 ("[Async pooling] Public API and release rollout"). The
mssql-python maintainers own this API; this document records the decisions they made
for the first preview release of the async pooling surface. The async API remains a
preview that is under active development and not intended for production use.

Source design: "Integrating Async Connection Pooling with mssql-python" (mssql-rs
`docs/async-connection-pooling-mssql-python-integration.md`), sections 1, 2, 4, 6.6,
7 and 8.2. User-facing documentation is the README section "Async connection pooling
(preview)".

## Public surface

All names live in `mssql_python.async_query`. Nothing is added to the top-level
`mssql_python` package.

```python
class AsyncPool:
    def __init__(
        self,
        *,
        acquire_timeout: int | float = 30,  # finite, > 0
        cleanup_timeout: int | float = 5,  # finite, > 0
        shutdown_timeout: int | float = 30,  # finite, > 0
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
    # closed and is_connected are unchanged.


class AsyncCursor:
    # Unchanged apart from the class name.
    ...
```

`AsyncPool` wraps the native `mssql_py_core._AsyncPool` manager, which is the only pool
and the only key authority; Python builds no pool key. The positional parameters of
`AsyncConnection.connect` keep their order and meaning, `pool=None` keeps the direct,
unpooled path, and sync `mssql_python.connect` and `mssql_python.pooling(...)` are
unchanged.

## Decisions

### 1. Public names

- **Chosen:** the classes themselves are named `AsyncConnection`, `AsyncCursor` and
  `AsyncPool`. `_AsyncConnection`, `_AsyncCursor` and `_AsyncPool` stay as module-level
  aliases bound to the same class objects.
- **Rationale:** `__name__`, `repr`, type checks and error messages (for example
  "pool must be an AsyncPool or None") show the names users import, while existing
  private imports keep working.
- **Revisit if:** the API moves out of preview and the private aliases can be removed,
  or the names are also exported from the top-level `mssql_python` package.

### 2. Timeout defaults

- **Chosen:** `acquire_timeout=30`, `cleanup_timeout=5` and `shutdown_timeout=30`
  seconds, optional keyword arguments that are still validated (finite positive
  numbers; booleans, zero and negatives are rejected). A per-call `acquire_timeout` on
  `connect` overrides the pool's value. The defaults are passed to the native pool
  explicitly.
- **Rationale:** the pool becomes usable without tuning, and `cleanup_timeout=5`
  matches the existing five-second budget of a direct close.
- **Revisit if:** workload benchmarks, which must re-validate these values before
  general availability, show that a default is too short or too long.

### 3. Positional arguments for `AsyncPool`

- **Chosen:** keyword-only.
- **Rationale:** parameter order does not become public API, so settings can be added
  or reordered without breaking callers.
- **Revisit if:** user feedback shows a strong need for positional construction.

### 4. `max_waiting` default

- **Chosen:** `None`, meaning no queue limit per pool key.
- **Rationale:** callers are bounded by `acquire_timeout` already, and a finite default
  would turn ordinary bursts into `WaitQueueFull` errors.
- **Revisit if:** benchmarks or field reports show unbounded queues causing memory or
  latency problems under saturation.

### 5. `token_refresh_margin`

- **Chosen:** not exposed.
- **Rationale:** the native pool uses its built-in margin and the pinned native runtime
  has no such parameter, so exposing it would promise a knob that does nothing.
- **Revisit if:** the native pool accepts a configurable margin and a pooled Entra or
  token-provider mode becomes supported.

### 6. `enable()` and `disable()`

- **Chosen:** keep both. `disable()` is synchronous: it stops admission and discards
  idle connections while checked-out connections stay usable. `enable()` resumes with
  the stored configuration.
- **Rationale:** applications can pause pooling during maintenance without tearing the
  pool down, and a synchronous `disable()` is callable from any code on the pool's loop.
- **Revisit if:** callers need to await idle cleanup, which would call for an awaitable
  variant.

### 7. `isolation_level` default

- **Chosen:** an omitted `isolation_level` means `READ COMMITTED` for pooled checkouts;
  direct connects without it keep their existing initialization.
- **Rationale:** every pooled checkout starts from a known isolation level regardless of
  what the previous borrower set, and direct connects do not change behavior.
- **Revisit if:** users need pooled sessions to keep the server default, or direct and
  pooled connects need identical defaults.

### 8. Pool disabled at admission

- **Chosen:** the request opens a direct connection owned by the caller, using the same
  prepared options and deadline. After admission there is never a direct fallback.
- **Rationale:** this is the existing behavior, and it keeps applications working while
  a pool is temporarily disabled.
- **Revisit if:** users report that the silent fallback hides capacity problems and ask
  for an error instead.

### 9. Versioning and preview label

- **Chosen:** ship the names as a documented preview in `mssql_python.async_query`,
  keeping the existing "under active development, not for production" warnings and
  giving no compatibility guarantee.
- **Rationale:** users can try the API and give feedback while the team keeps the
  freedom to change names, defaults and behavior.
- **Revisit if:** the release gates for general availability pass.

### 10. Supported authentication for the first release

- **Chosen:** the first release supports pooled SQL password authentication only. Other
  pooled modes that the code accepts are documented as accepted but not yet supported:
  user-assigned managed identity (with `managed_identity_tenant`, or `entra_tenant`
  where the native runtime accepts it), client-secret service principal (with
  `entra_tenant` where the native runtime accepts it) and a caller-owned
  `token_provider` (where the native runtime advertises
  `_ASYNC_POOL_TOKEN_PROVIDER_VERSION`).
- **Rationale:** pooled SQL password authentication has live tests against SQL Server;
  the other pooled modes have only mocked or loopback tests.
- **Revisit if:** a pooled mode gains live evidence on each platform (Windows, Linux and
  macOS) and passes the release gates; that mode can then be claimed as supported.
