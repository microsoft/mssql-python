# Async pool API decisions

ADO work item 50635 ("[Async pooling] Public API and release rollout"). The
mssql-python maintainers own the async pool; this document records the decisions they
made for it. The pool stays internal (`_AsyncPool`), like the async query entry points
`_AsyncConnection` and `_AsyncCursor`, and remains a preview that is under active
development and not intended for production use.

Source design: "Integrating Async Connection Pooling with mssql-python" (mssql-rs
`docs/async-connection-pooling-mssql-python-integration.md`), sections 1, 2, 4, 6.6,
7 and 8.2. User-facing documentation is the README section "Async connection pooling
(preview)".

## Surface

All names live in `mssql_python.async_query` and stay internal. Nothing is added to
the top-level `mssql_python` package, and `AsyncConnection`, `AsyncCursor` and
`AsyncPool` are not exported.

```python
class _AsyncPool:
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
    async def __aenter__(self) -> "_AsyncPool": ...
    async def __aexit__(self, exc_type, exc_value, traceback) -> bool | None: ...


class _AsyncConnection:
    @classmethod
    async def connect(
        cls,
        connection_str: str = "",
        autocommit: bool = False,
        timeout: int = 0,
        python_logger: Any | None = None,
        *,
        token_provider: AsyncTokenProvider | None = None,
        pool: _AsyncPool | None = None,
        acquire_timeout: int | float | None = None,
        isolation_level: str | None = None,
        entra_tenant: str | None = None,
        managed_identity_tenant: str | None = None,
        managed_identity_principal_id: str | None = None,
    ) -> "_AsyncConnection": ...
```

`_AsyncPool` wraps the native `mssql_py_core._AsyncPool` manager, which is the only pool
and the only key authority; Python builds no pool key. The positional parameters of
`_AsyncConnection.connect` keep their order and meaning, `pool=None` keeps the direct,
unpooled path, and sync `mssql_python.connect` and `mssql_python.pooling(...)` are
unchanged.

Transparent session recovery for pooled connections comes from separate work (ADO
50757) and is not one of these decisions: on a native runtime exposing
`_ASYNC_POOL_RECOVERY_VERSION` it is on by default, as on direct async connections. The
README documents the rules.

## Decisions

### 1. Naming and ownership

- **Chosen:** the pool stays internal as `_AsyncPool`, alongside `_AsyncConnection` and
  `_AsyncCursor`. No public `AsyncConnection`, `AsyncCursor` or `AsyncPool` names are
  exported.
- **Rationale:** public naming of the async entry points belongs to the async query API
  work (ADO 47079), which deliberately keeps them private while that API is unstable,
  and a public pool is not useful while `connect` is private.
- **Revisit if:** the async query API owner makes the entry points public; the pool then
  goes public together with them, coordinated with that owner.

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

### 3. Positional arguments for `_AsyncPool`

- **Chosen:** keyword-only.
- **Rationale:** parameter order does not become part of the contract, so settings can
  be added or reordered without breaking callers, including when the pool goes public.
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

- **Chosen:** keep the pool an internal preview in `mssql_python.async_query`, with the
  existing "under active development, not for production" warnings and no
  compatibility guarantee.
- **Rationale:** the pool follows the async query API, whose entry points are internal
  preview today.
- **Revisit if:** the async query API is published, at which point the pool's public
  name and stability promise are decided together with it.

### 10. Supported authentication

- **Chosen:** pooled SQL password authentication is the first supported mode. Other
  pooled modes that the code accepts are documented as accepted but not yet supported:
  user-assigned managed identity (with `managed_identity_tenant`, or `entra_tenant`
  where the native runtime accepts it), system-assigned managed identity on Linux only
  (no `UID`, a tenant keyword and `managed_identity_principal_id`, where the native
  runtime implements async pool auth contract v2; other platforms reject it with
  `InterfaceError` before any native call), client-secret service principal (with
  `entra_tenant` where the native runtime accepts it) and a caller-owned
  `token_provider` (where the native runtime advertises
  `_ASYNC_POOL_TOKEN_PROVIDER_VERSION`).
- **Rationale:** pooled SQL password authentication has live tests against SQL Server;
  the other pooled modes have only mocked or loopback tests.
- **Revisit if:** a pooled mode gains live evidence on each platform (Windows, Linux and
  macOS) and passes the release gates; that mode can then be claimed as supported.
