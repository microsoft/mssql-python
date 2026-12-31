# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed
- Internal async pooled connections (`_AsyncPool`) that use SQL password
  authentication recover a broken borrowed session when the installed
  `mssql-python-rs` runtime exposes `_ASYNC_POOL_RECOVERY_VERSION`. For these
  pools an omitted `ConnectRetryCount` now means 1 rather than 0, matching
  direct async connections, so existing SQL password pools pick this up when
  the runtime is upgraded; `ConnectRetryCount=0` disables recovery. The same
  settings also retry a transient failure while the pool opens a new physical
  connection, as on a direct connect. A request that may have reached the
  server is never replayed, and open transactions are not recovered. Pooled
  Entra connections (managed identity, service principal and
  `ActiveDirectoryDefault`), pooled `token_provider` connections and pooled
  raw tokens are not recovered: an omitted `ConnectRetryCount` means 0 and a
  nonzero one is
  rejected with `InterfaceError` before any I/O. Pooling runtimes without
  `_ASYNC_POOL_RECOVERY_VERSION` still treat an omitted value as 0 and reject
  a nonzero one.
- `fetchall()` starts bounded-column fetching with at most 100 rows, growing
  once after a full batch to at most 1,000 rows. Batch sizing targets 8 MiB
  of native column data and length/null indicators, accounting for character
  conversion and terminators; a single wider row is still allowed. This is
  not a limit on retained Python results or total process memory. Smaller
  rowsets can increase driver fetch calls, which need not be network round trips.
- Wide bounded string columns in `fetchall()` use demand-zero memory for large
  buffers. Short strings can use fewer resident pages without changing the rowset
  size, issuing extra fetches, or truncating later full-width values (#455).
  Full declared-width address space is still required, as is the corresponding
  Windows commit charge. LOB streaming is unchanged.
- Ordinary connections no longer import file logging, token hashing, or retry
  jitter dependencies until those features are used. On Windows the driver
  also selects its binary from the interpreter's architecture without probing
  the host OS for its name. Synchronous scalar queries also avoid loading the
  JSON and vector value classes until those features are requested.
- Batch fetch cleanup failures retire the statement and retain native column,
  indicator, and rows-fetched storage until successful statement release or
  connection disconnect, including partially rebound batches.

### Added
- The extension builds and loads on free-threaded CPython 3.14 (`cp314t`). It does not
  declare itself GIL-free yet, so importing it enables the GIL. Such a wheel does not
  require `mssql-python-rs`, which has no free-threaded build: bulk copy, async and
  the Rust ODBC provider are unavailable there.
- Preview JSON OUTPUT and INPUT/OUTPUT parameters for synchronous `callproc()`,
  using explicit UTF-16 output capacities and the execution's `json_output`
  setting. SQL NULL and wrapper reuse are supported; oversized initial values
  fail before execution, and output overflow raises `DataError` without retrying
  or publishing partial JSON values. Requires a qualified JSON-capable
  `msodbcsql18` preview; vector behavior is unchanged.
- Preview synchronous native JSON support with immutable `Json(dict | list | str)`
  inputs, `SQL_JSON` / `SQL_SS_JSON` binding, typed NULLs and large-value streaming.
  Text results remain the default; execution-scoped `cursor.json_output="objects"`
  decodes native JSON result metadata, including buffered procedure results.
  Custom converters retain precedence. Requires a qualified JSON-capable classic
  ODBC provider; shipped binaries are unchanged. Synchronous table-valued parameters
  now accept `Json` or `None` in `SQL_JSON` columns. This preview requires a
  JSON-TVP-capable `msodbcsql18` provider and a server with native JSON support;
  the bundled provider does not support this binding. Async execution does not accept `Json`.
- **AB#50711:** DB-API exceptions now expose optional `native_error` metadata
  alongside `sqlstate` for synchronous ODBC errors. Native numbers come from the
  same diagnostic record as SQLSTATE; zero is retained and unavailable metadata
  is `None`. Async Rust/TDS errors still use `None`.
- Opt-in synchronous native vector support with immutable `Vector` values,
  FLOAT32/FLOAT16 subtype metadata, scalar/array parameter binding, and row
  fetches. `base_type` selects SQL storage; values are normalized to float32 at
  construction, with early finite/float32 and conservative FLOAT16 range checks.
  Explicit vector hints accept numeric lists with the same
  validation; unhinted lists keep their existing meanings. Added buffered
  `callproc()` (1-3 part names, optionally bracket-quoted) with
  `OutputParameter(sql_type, size, scale)` / `InputOutputParameter` wrappers;
  output parameters support `SQL_SS_VECTOR` and `SQL_JSON`. Buffered `fetchmany()` and
  `fetchall()` calls use one output-converter snapshot per batch. Procedure calls invalidate
  the previous prepared-query cache even when the procedure fails; overwritten
  non-vector INPUT_OUTPUT values are rejected before binding. FLOAT16 requires
  Microsoft ODBC Driver 18.7.1.1+ (not supplied by the current bundled driver); ODBC
  encodes/decodes FLOAT16 elements and SQL Server converts between base types.

- FLOAT32/FLOAT16 Arrow fetch using fixed-size float32 lists with SQL base-type
  metadata. Vector row and Arrow bulk copy require a vector-capable pycore
  runtime; SQL Server performs any supported conversion to the destination type.

- **AB#48177:** Added explicit `TableValuedParameter(type_name, columns, rows,
  schema=...)` input values. Sync `execute()` streams lists, tuples and iterators
  through native ODBC data-at-execution using one row of additional storage and
  one procedure invocation, without discovering table metadata.
- New feature: Support for macOS and Linux.
- Documentation: Added API documentation in the Wiki.
- New `token_provider=` parameter on `connect()` / `Connection` for Microsoft
  Entra ID authentication with a custom credential object. Accepts any object
  exposing a `.get_token(scope)` method (e.g. any `azure-identity` credential
  such as `DefaultAzureCredential`, `AzureCliCredential`,
  `ManagedIdentityCredential`). Mutually exclusive with `Authentication=` in
  the connection string and with `attrs_before[SQL_COPT_SS_ACCESS_TOKEN]`.
  Bulk copy re-acquires a fresh token from the provider on each operation. The
  token scope is fixed to the Azure commercial cloud; sovereign clouds are out
  of scope (supply a pre-acquired token via `attrs_before` instead).
- **GH-570:** New `Cursor.bulkcopy_arrow(table_name, source)` method for
  high-performance bulk loading directly from Apache Arrow data. Accepts a
  `pyarrow.Table`, `RecordBatch`, or `RecordBatchReader`, any object exposing
  the Arrow C Data Interface (`__arrow_c_stream__` / `__arrow_c_array__` — e.g.
  polars, pandas 2.2+, DuckDB, ADBC results), or an iterable of record batches.
  Data is streamed to the server through the Arrow C Data Interface without
  materializing intermediate Python row objects, and the GIL is released for
  the duration of the network transfer. When the source data already originates
  as Arrow, this avoids the Arrow→tuple conversion the classic `bulkcopy()`
  path requires (measured ~1.4x–2.7x faster end-to-end for such sources).
  `bulkcopy()` now raises `TypeError` steering Arrow inputs to this method.
  Requires `mssql-py-core` 0.1.5+.
- Bulk copy now supports `Authentication=ActiveDirectoryServicePrincipal`
  via an `entra_id_token_factory` callback registered on the mssql-py-core
  connection. The callback is invoked by mssql-tds mid-handshake (FedAuth
  workflow 0x02) so the tenant id can be resolved from the server-supplied
  STS URL. Requires `mssql-py-core` 0.1.5+. Partial fix for #534.
- **Standalone `mssql-python-odbc` package (PRs #663, #664):** the Microsoft
  ODBC Driver 18 for SQL Server binaries are now also published as a separate,
  platform-specific `mssql-python-odbc` package. When it is installed, the
  native driver loader resolves the driver from it; when it is absent or
  incomplete, mssql-python transparently falls back to its own bundled `libs/`.
  This is a non-breaking step toward decoupling driver-binary updates from
  mssql-python releases; a future major version will make the dependency
  explicit and drop the bundled binaries.
- **Opt-in/opt-out native provider selection:** a new `mssql_python.native_provider`
  module property (and `MSSQL_PYTHON_NATIVE_PROVIDER` environment variable, which
  takes precedence) lets a caller select which native ODBC provider is loaded:
  the default `"msodbcsql18"` (Microsoft ODBC Driver 18, unchanged behavior) or
  the opt-in `"mssql-odbc"` (a Rust-based driver, shipped inside the
  `mssql-python-rs` package alongside the Rust TDS core). The selection must be made before the first
  connection; it resolves and freezes then, and a later change is ignored with
  a `RuntimeWarning`; a conflicting property assignment also warns when the
  environment variable takes precedence. Call `mssql_python.get_native_provider_info()`
  for diagnostics (selected id, package, version, driver path, source, and
  whether it's frozen). This PR
  does not change the default provider or ship any Rust driver binaries.
- **GH-682:** New optional `RetryPolicy` class and `retry_policy=` parameter on
  `connect()` / `Connection(...)` that retries a connection attempt failing with
  a transient SQLSTATE (login and connection timeouts, a lost link, `40001`,
  `40003`) using exponential or fixed backoff with a delay cap and full jitter
  (on by default; `jitter=False` gives exact delays). `max_attempts` counts
  total tries including the first; without a policy
  `connect()` behaves exactly as before.
- **GH-682:** The default connect retry policy also recognizes Azure SQL native
  errors `10928`, `10929`, `40197`, `40501`, `40613`, `49918`, `49919`, and
  `49920` from structured diagnostics. A custom `retriable_sqlstates` set
  replaces the defaults and disables this native-error fallback. These Azure
  errors are never replayed on the same connection, even with a custom
  SQLSTATE set; applications must establish a fresh connection and determine
  whether the operation is safe to repeat. No transparent reconnect is added.
- **GH-682:** `Cursor.execute()` can now retry a statement on the same
  connection: pass a `RetryPolicy` as `retry_policy=` to `Connection.cursor()`
  or to a single `execute()` call. A cursor never inherits the policy given to
  `connect()`. A statement runs again, from its beginning, only while the
  connection is in autocommit mode, and only for codes that can succeed on the
  same connection: class `08`, `HYT01` and `40003` never are (see the new
  `RetryPolicy.is_retriable_on_same_connection()`), so of the default set only
  `HYT00` and `40001` are retried. Selecting `HYT00` also enables SQL Server
  lock timeout (native error `1222`), without enabling other `42000` or `HY000`
  errors. Custom policies that omit `HYT00` do not enable this classification.
  Autocommit on is still not exactly once: a
  procedure or batch replays the statements it already committed, and a query
  timeout can land after the server committed; see `Cursor.execute`.
  `cancel()` during a retry delay ends the delay at once: the statement does
  not run again and `execute()` raises the usual `Operation canceled` error
  (`HY008`), which is never retried.
  `Connection.execute()` never retries; the row by row fallback of
  `executemany()` and `batch_execute()` with `reuse_cursor` follow the cursor's
  policy. Without a policy every path behaves exactly as before.

### Changed
- Bound DECIMAL/NUMERIC row and Arrow fetches reject zero, unknown, and oversized
  data lengths before reading numeric buffers; SQL NULL values remain unchanged.
- Empty streamed text/binary parameters, including TVP cells, remain distinct
  from SQL NULL.
- Failed DAE-row cleanup resets parameter bindings even when the provider omits
  optional `SQLCancel` support.
- Idempotent autocommit assignments preserve unread Arrow rows across native
  quota boundaries in both the dedicated and generic connection setters.
  Actual autocommit mode changes still invalidate pending rows.
  Driver-mode reads are limited to setters with pending Arrow rows, preserving
  the native pool-checkout and empty-setter call sequences.
- Binary subclass length overrides no longer bypass `executemany()` payload
  sizing or streaming selection for automatic or explicit input types.
- Automatically detected time parameters measure their normalized UTF-16
  payload and select streaming consistently with explicit text input sizing.
- Variable-length empty text probes retry with payload space before enforcing
  no-progress checks. Exactly filled converted text chunks also leave room to
  confirm completion, avoiding false truncation failures with narrow UTF-8 TEXT
  fetches. Fetch continuation checks reuse diagnostics captured for the same
  ODBC call instead of enumerating mixed warning records twice.
- DAE parameter-column lengths are validated once before the row-execution
  loop instead of repeatedly for every row.
- Cursor fetch/Arrow batch sizes and bulk-copy batch/commit sizes are now capped
  at 1,000,000 rows; `arraysize` must be positive. Negative row counts raise
  `ValueError` and boolean row counts raise `TypeError`. Zero-size fetches remain
  empty, zero-size Arrow requests are schema-only, and bulk-copy zero retains
  native default batching. Native array-bound `executemany()` calls are also
  capped at 1,000,000 parameter sets.
- Native fetch buffers and parameter-array buffers each have a cumulative
  256 MiB allocation budget, including probed UTF-16 LOB conversion buffers.
  Array limits depend on batch size and column widths,
  including slots for NULLs; reduce batch sizes or oversized `setinputsizes()`
  hints when a budget is exceeded. Non-numeric hints are capped at 268,435,456
  size units, while numeric precision/scale normalization is preserved.
  Negative/boolean size hints are rejected. These are native buffer limits, not
  process-memory or total-result limits; see the README's cursor-size guidance.
- Oversized formatted DECIMAL/NUMERIC text is rejected with `ValueError` before
  native binding on both scalar and array-bound execution paths.
- Arrow buffer growth is budget-aware. When a batch reaches the native budget,
  completed rows are returned and overflow/unread fetched rows are retained for
  subsequent Arrow or row-wise fetches. Short batches no longer imply exhaustion;
  continue until empty. `arrow()` and `arrow_reader()` handle this automatically.
  A single over-budget row raises without being skipped and may be recovered
  row-wise if its source buffers fit. Pending rows are discarded on re-execution,
  result-set changes, cancellation, close, connection reset, or transaction/
  autocommit changes, but not metadata-only connection-attribute changes.
  Total retained-result memory is still not limited by the per-fetch budget.
- Pooled check-in skips transaction sanitation only after a prior successful
  native rollback/autocommit restore and no subsequent statement allocation or
  uncertain operation. Used connections still roll back explicit transactions
  before parking; sanitation uses one native attribute probe and one GIL release.
  Raw-handle exposure and arbitrary connection attributes disable the fast path;
  successfully applied scalar login timeouts (including `connect(timeout=30)`)
  do not permanently disable it.
- Fetches reuse owned native metadata for stable columns within a result set;
  `fetchmany()` avoids the Python metadata-dictionary roundtrip. Re-execution,
  result transitions and statement/connection cleanup invalidate this metadata.
  Public descriptions stay fresh, name-validation timing is preserved, and
  `sql_variant` columns retain per-row descriptions and per-value probes.
  Apart from pending rows retained by budget-limited Arrow fetches, fetch buffers,
  decoding settings and converted values are not cached.
- DATE, TIME, and TIMESTAMP fetch conversion uses checked CPython constructors
  for the standard datetime types, while preserving cached substitute constructors,
  their positional arguments and exceptions, and fractional-second truncation.
  DATETIMEOFFSET, UUID, and Decimal conversion are unchanged.
- `mssql-python` now depends on `mssql-python-rs==0.1.0` for `mssql_py_core`
  instead of embedding files owned by that separately published distribution.
- **GH-769 deprecation policy:** The misplaced `GetInfoConstants` members
  `SQL_TXN_ISOLATION_LEVEL`, `SQL_CONCURRENCY`, `SQL_ROWSET_SIZE`, `SQL_ROW_NUMBER`,
  `SQL_IC_UPPER`, `SQL_IC_LOWER`, `SQL_IC_SENSITIVE`, `SQL_IC_MIXED`, and
  `SQL_SQL92_ENTRY_SQL`, `SQL_SQL92_INTERMEDIATE_SQL`, `SQL_SQL92_FULL_SQL`
  remain available with their original values throughout **1.x**. Existing enum
  attribute access, module-level imports, and `get_info_constants()` dictionary
  lookups remain available. Removal is deferred to **2.0 or later**, only after
  maintainer approval and an explicit migration notice; this is not a scheduled removal.
  Deprecation is documented rather than emitting runtime warnings.
  These names are not information-type names, and passing their integers to
  `getinfo()` still requests unrelated information. They cannot be rejected by
  value without also rejecting legitimate information types with the same IDs.
  For migration, use `SQL_ATTR_TXN_ISOLATION` for the connection attribute;
  use `ConstantsDDBC` or module-level names for legacy statement options and
  `SQL_IC_*` response values, not as `getinfo()` requests. To interpret
  `SQL_SQL_CONFORMANCE`, use `SQL_SC_SQL92_ENTRY` (1),
  `SQL_SC_FIPS127_2_TRANSITIONAL` (2), `SQL_SC_SQL92_INTERMEDIATE` (4), and
  `SQL_SC_SQL92_FULL` (8). The deprecated `SQL_SQL92_*_SQL` names retain
  **127/128/129** solely for compatibility; they are not conformance flags.
  For information types whose IDs are corrected, previously persisted value-based
  enum pickles and raw IDs cannot identify their original meaning; rebuild them
  from the intended information-type names. Name-based enum pickles resolve
  retained names to their corrected values.
- Connection strings and string connection parameters that contain a NUL
  (`\x00`) character are now rejected up front with `InterfaceError` instead of
  being silently truncated at the NUL by the underlying driver.
- Improved error handling in the connection module.
- **GH-627 behavioral change:** `NULL` parameters for `VARBINARY`/`BINARY`
  columns on physical tables now succeed silently (previously raised
  `ProgrammingError` when a non-NULL parameter was bound first). For temp
  tables where `SQLDescribeParam` cannot determine column metadata, the
  fallback to `SQL_VARCHAR` still produces the same `ProgrammingError` as
  before; users should call `cursor.setinputsizes()` to work around this.

### Fixed
- Buffered `fetchmany()` and `fetchall()` reject successful fetches reporting zero
  rows or more rows than the active rowset or allocated buffers before converting
  results. Native UUID array binding also validates subclass-provided `bytes_le`
  lengths before copying. Partially bound parameter arrays remain owned until
  parameter reset succeeds; a failed exception-cleanup reset retires the statement
  and retains its buffers until successful statement release or disconnect.
  Retention storage is allocated before binding, so allocation failure while
  registering failed-reset cleanup preserves native storage and the original error.
  Array bindings also survive a failed native statement free after an error
  return, including wrapper destruction, until disconnect succeeds.
  Reentrant execution or statement cleanup during array conversion raises
  `ProgrammingError` without releasing in-progress parameter buffers.
- JSON decoding errors identify the failing column without its payload.
- Async busy-connection errors retain the public `OperationalError` classification
  with both stable and nightly Rust-core exception representations.
- **GH-863:** `Cursor.nextset()` now refreshes `Cursor.rowcount` for
  the result it moves to, as `execute()` does: the affected-row count for an
  INSERT/UPDATE/DELETE/MERGE result and -1 for a result set. Previously
  `rowcount` kept the value of the first statement of a multi-statement batch,
  so the rows affected by later statements (for example each INSERT of a
  T-SQL `WHILE` loop) could not be read. This matches pyodbc.
- **GH-855:** Bulk copy and internal async queries load the Rust extension directly
  when upgrading from 1.15.0 removes `mssql_py_core/__init__.py`. Existing affected
  installations can restore the initializer with
  `python -m pip install --force-reinstall --no-deps mssql-python-rs==0.3.0`,
  followed by restarting Python.
- **GH-754:** Pooled connections are now rolled back and restored to autocommit
  mode before being parked. This prevents an empty transaction from remaining
  visible on an idle SQL Server session after `Connection.close()`. Abandoned
  native connections also roll back pending work before disconnecting during
  normal object destruction. Statement-handle allocation and cleanup are
  synchronized with disconnect, including cleanup invoked by cursor finalizers.
- Bounded text fetched as UTF-16 now preserves leading U+FEFF and U+FFFE as
  payload rather than treating them as byte-order markers. This corrects
  row-wise `fetchone()`, `fetchmany()`, and `fetchall()` results, including
  bounded columns fetched alongside a MAX column, as well as bounded batch
  decoding on Linux/macOS. Existing platform-specific decode-error fallbacks
  remain unchanged. Actual MAX/LOB text decoding
  is unchanged; its existing BOM and trailing-NUL loss is not fixed here.
- **GH-745:** `executemany` auto-detect binds money-range `Decimal`
  values as `SQL_NUMERIC` with a batch-wide precision/scale (still via
  `SQL_C_CHAR` string values), so a comparison against a smaller numeric
  column no longer overflows. SQL precision/scale stay on `columnSize` /
  `decimalDigits`; the CHAR array stride uses a separate `arrayBufferSize`
  sized from the longest fixed-point encoding (e.g. `Decimal("1E-38")`),
  so near-max precision values are not rejected by the array buffer.
  Zero contributes no integer digits to the batch precision, so
  `Decimal("0")` plus `Decimal("1E-38")` stays `NUMERIC(38,38)`.
  The `setinputsizes` DECIMAL/NUMERIC string path uses the same buffer-width
  split; buffer width is derived from text produced by the protected
  conversion path so failed conversions still raise a sanitized `ValueError`
  with row/column details (no raw MemoryError/RuntimeError leakage).
- **GH-769:** Corrected 11 `GetInfoConstants` IDs for scalar functions, outer
  joins, driver handles, cursor attributes, catalog support, and parameter
  descriptions. Added the ODBC name `SQL_TIMEDATE_FUNCTIONS` as an alias of
  `SQL_DATETIME_FUNCTIONS` at 52, preserving the existing canonical `.name`.
  For registered information types,
  `getinfo()` now uses ODBC return types instead of guessing from the bytes: numeric
  information is decoded as unsigned integers (including
  `SQL_SQL_CONFORMANCE`, `SQL_CURSOR_SENSITIVITY`, and
  `SQL_MAX_IDENTIFIER_LEN`), and character results use the Unicode path.
  An immutable return-type registry enforces the exact ODBC numeric width,
  including pointer-sized handles. Wrong-width or truncated numeric payloads
  raise `DatabaseError` rather than returning a guessed value. Legacy non-byte
  numeric payloads are not truncated or coerced from bool to int; convertible
  decimal strings still return integers.
  Also corrects decoding for the unlisted standard IDs `SQL_DBMS_NAME` (17),
  `SQL_DBMS_VER` (18), `SQL_XOPEN_CLI_YEAR` (10000), `SQL_ASYNC_MODE` (10021), and
  `SQL_CREATE_ASSERTION` (127). Other unlisted raw IDs retain their existing behavior.
  Driver Manager-only handle queries can still be unsupported by the native
  provider; correcting their IDs does not add Driver Manager support. Native
  retrieval errors, including timeout and connection-loss errors, continue to be
  logged and return `None`. Providers may return cached metadata after connection
  loss: `getinfo()` is not a connection-health check.
- **GH-740:** A Python `Decimal` whose value falls in the SQL Server MONEY /
  SMALLMONEY range is now bound as `SQL_NUMERIC` with its own precision and scale
  on both `execute()` paths (native detection, and the legacy path reached when
  `setinputsizes()` covers fewer positions than parameters). Previously it was
  bound as a formatted `VARCHAR` based on the value alone, so comparing it against
  a smaller `numeric`/`decimal` column (`WHERE v = ?`) made SQL Server convert
  `varchar`→`numeric` and raise an arithmetic overflow instead of simply not
  matching. Also fixes a latent binder bug the shortcut was masking: the numeric
  APD descriptor record number was hardcoded to `1`, so a numeric parameter in any
  position other than the first corrupted the parameter bound at position 1.
  **Behavioral change on the wire:** money-range Decimals now arrive as `numeric`
  rather than `varchar` — a bare `SELECT ?` returns `Decimal` instead of `str`,
  `sql_variant` stores them as `numeric`, and because `numeric` outranks
  `money`/`varchar` in data-type precedence, `WHERE money_or_varchar_col = ?` can
  add a `CONVERT_IMPLICIT` on the column side that turns an index seek into a scan.
  The `executemany` auto-detect path is covered separately by GH-745.
- **GH-725:** The `timeout` parameter of `connect()` / `Connection(...)` now
  correctly sets the **login (connection-attempt) timeout**
  (`SQL_ATTR_LOGIN_TIMEOUT`), matching pyodbc and its own docstring. Previously
  it was silently applied as the per-statement **query** timeout, so
  `connect(timeout=N)` did not bound the connection attempt and instead aborted
  long-running queries. **Behavioral change:** the constructor `timeout` no
  longer affects `Connection.timeout` (the query timeout, still settable via the
  property, default `0`); an explicit `attrs_before[SQL_ATTR_LOGIN_TIMEOUT]`
  takes precedence over the `timeout` kwarg. Timeout values are now validated
  consistently at both entry points: the constructor `timeout` and the
  `Connection.timeout` setter reject negative, non-integer, and `bool` values
  (previously `Connection.timeout = True`/`False` was accepted as `1`/`0`).
- **GH-627:** Fixed `SQLDescribeParam` ordinal remapping bug that caused
  `VARBINARY`/`BINARY` `NULL` bindings to fail when a non-NULL parameter was
  bound first. The driver now pre-resolves unknown NULL parameter types before
  any `SQLBindParameter` calls, avoiding ODBC ordinal confusion.
- **GH-726:** The extension loader now derives the Windows architecture from
  `sysconfig.get_platform()` (the interpreter build) instead of
  `platform.machine()` (the host CPU). An x64 interpreter on a Windows ARM64
  machine previously looked for `ddbc_bindings.cpXY-arm64.pyd`, missed, and
  took the fallback path on every import; it now resolves the `amd64` binary
  the `win_amd64` wheel ships. The fallback notice is now emitted as a
  `RuntimeWarning` instead of being printed to stdout.

## [1.0.0-alpha] - 2025-02-24

### Added
- Initial release of the mssql-python driver for SQL Server.

### Changed
- N/A

### Fixed
- N/A