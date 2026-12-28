# Microsoft Python Driver for SQL Server
 
**mssql-python** is a Python driver for Microsoft SQL Server and the Azure SQL family of databases. It leverages Direct Database Connectivity (DDBC) that enables direct connections to SQL Server without requiring an external driver manager. Designed to comply with the [DB API 2.0](https://peps.python.org/pep-0249/) specification, this driver also introduces Pythonic enhancements for improved usability and functionality. It supports a full range of database operations, including connection management, query execution, and transaction handling.
 
The driver is compatible with all the Python versions >= 3.10
 
[Documentation](https://github.com/microsoft/mssql-python/wiki) | [Release Notes](https://github.com/microsoft/mssql-python/releases) | [Roadmap](https://github.com/microsoft/mssql-python/blob/main/ROADMAP.md)
 
> **Note:**
> This project is now Generally Available (GA) and ready for production use. We’ve completed core functionality and incorporated feedback from the preview phase.
> 
> **Important Note:**
>
> ### ODBC Driver Distribution
> For **pip/PyPI installations**, the ODBC driver binaries used by `mssql-python` are distributed through a dedicated companion distribution:
>
> - Package: `mssql-python-odbc`
> - Import name: `mssql_python_odbc`
> - Source dependency version (release preparation): **18.7.2.1**
>
> Builds from this source pin `mssql-python-odbc==18.7.2.1`, which bundles Windows ODBC **18.7.1.1** and Linux/macOS ODBC **18.7.2.1**. glibc (manylinux) and Alpine/musl (musllinux) wheel contents remain separate. This release preparation does not publish the package; the matching provider wheels must be made available before distributing a dependent `mssql-python` release. Already-published releases retain their existing dependency pins. The ODBC driver is loaded lazily when the first connection is created. `pip install mssql-python` transparently pulls the companion version required by the selected release — no separate install step is required.
>
> Starting with v1.13.0, the bundled `libs/` fallback that shipped in v1.12.0 has been removed. For pip installations, creating a connection will fail if `mssql-python-odbc` is not installed. If you install `mssql-python` from a private index or with `--no-deps`, make sure the exact `mssql-python-odbc` version specified in that release's dependency metadata is installed alongside it.
>
> The **temporary Conda candidate** instead combines the code and ODBC payload in one `mssql-python` Conda package. It does not require a separately installed Conda ODBC package. This is not an announcement of public channel availability or release qualification; see the [Conda installation, migration, and readiness guide](conda/README.md).
>
> ### Rust Runtime Distribution
> Bulk copy and the alternate Rust ODBC provider are supplied by `mssql-python-rs`,
> which imports as `mssql_py_core`. `mssql-python` depends on the exact compatible
> runtime version and does not duplicate its native files. Private indexes and
> `--no-deps` installations must provide that companion distribution separately.
>
> ### ODBC Provider Selection (opt-in)
> `mssql-python` also supports selecting an alternate native ODBC provider before the first connection, via the `mssql_python.native_provider` module property or the `MSSQL_PYTHON_NATIVE_PROVIDER` environment variable (which takes precedence). A conflicting property assignment emits a `RuntimeWarning`. The default, `"msodbcsql18"`, is unchanged; opting into `"mssql-odbc"` uses the Rust driver installed by `mssql-python-rs`. Call `mssql_python.get_native_provider_info()` to check the selected provider, source, package version, and resolved driver path.

## Installation

The pip commands below describe the public release. The temporary combined Conda
candidate has a separate platform matrix and Linux compatibility floor; it is not
covered by the public release's production-readiness statement above.
 
**Windows:** mssql-python can be installed with [pip](http://pypi.python.org/pypi/pip)
```bash
pip install mssql-python
```
**MacOS:** mssql-python can be installed with [pip](http://pypi.python.org/pypi/pip)
```bash
# For Mac, OpenSSL is a pre-requisite - skip if already present
brew install openssl
pip install mssql-python
```
**Linux:** mssql-python can be installed with [pip](http://pypi.python.org/pypi/pip)
```bash
# For Alpine
apk add libtool krb5-libs krb5-dev

# For Debian/Ubuntu  
apt-get install -y libltdl7 libkrb5-3 libgssapi-krb5-2

# For RHEL
dnf install -y libtool-ltdl krb5-libs

# For SUSE
zypper install -y libltdl7 libkrb5-3 libgssapi-krb5-2

# For SUSE/openSUSE
zypper install -y libltdl7

# For Azure Linux
tdnf distro-sync && tdnf install -y libtool-ltdl krb5-libs glibc-iconv

pip install mssql-python
```

**Conda candidate:** Obtain the exact candidate channel and version from its owner;
these changes do not publish packages to the public `microsoft` channel. The candidate
combines the binding, ODBC Driver 18 and required RS bulk-copy core into one package,
while preserving each native provider's private libraries. Historical embedded-core
inputs are distinguished by their metadata and ownership, not version strings. Linux requires
**glibc >=2.34** for that complete payload; `krb5`, OpenSSL, and `libltdl` resolve from
`conda-forge`, so the system package steps above are not required. Windows uses SChannel.
On macOS, encrypted connections still require system OpenSSL from Homebrew
(`brew install openssl`) or MacPorts, not Conda OpenSSL. Windows ARM64 dependencies
resolve from `defaults`; handle channel terms separately, without automatic acceptance.
Use a fresh environment and replace the placeholders with the owner-provided values:
```bash
# Windows x64, macOS, and Linux
conda install -c "<candidate-channel>" -c microsoft -c conda-forge --strict-channel-priority --override-channels "mssql-python=<candidate-version>"

# Windows ARM64
conda install -c "<candidate-channel>" -c microsoft -c defaults --override-channels "mssql-python=<candidate-version>"
```

**Conda release status:** Validate-only release and staged publication tooling are included
in this repository; neither publishes packages automatically. Production publication
requires separately configured credentials, permissions and shared publishing-resource
checks, explicit authorization, and release qualification.
Static audits and import checks do not certify SQL, certificate-verified TLS, authentication,
bulk copy, or optional features across the full matrix. Validate-only success does not
authorize production publication.

## Key Features

### Registered application identity

**User Agent V2 is release-gated.** The currently pinned 18.6 ODBC runtime rejects
`SQL_COPT_SS_REGISTERED_APPLICATION`, so automatic reporting is disabled by a private
release gate. Ordinary connections retain their existing attributes and pool keys.
Explicit registered application IDs raise `NotSupportedError` before authentication
or native connection work. Enable the gate only together with an exact published
ODBC package pin qualified for this attribute; installing a preview alone does not
enable it.

Once release-enabled, the Microsoft ODBC path automatically identifies connections
as Python without customer code changes. Django and SQLAlchemy integrations can pass
`SQL_REGISTERED_APPLICATION_PYTHON_DJANGO` or
`SQL_REGISTERED_APPLICATION_PYTHON_SQLALCHEMY` in `attrs_before`, respectively.
Explicit unsigned 16-bit integer IDs, including `SQL_REGISTERED_APPLICATION_UNKNOWN`
(`0`), override the Python default. Different IDs use separate pools while preserving
authentication isolation. IDs cannot be changed after login. A rejected setting
raises an error rather than reconnecting without it.

Customer connection code and `APP` / `Application Name` behavior are unchanged.
Framework-specific identification requires an updated backend/dialect. Rust-backed
async, bulk copy, and the alternate `mssql-odbc` provider are not covered; explicit
registered identity on that provider raises `NotSupportedError`.

Shipped-driver native tests run with `MSSQL_ARROW_TEST_INTERPOSITION=1` at build time.
They simulate acceptance or rejection of attribute 1406 in isolated subprocesses,
while login, pooling and queries use the real driver. They assert native attribute
values/call ordering, physical pool isolation, clean-pool reset counts and failure
recovery without a preview runtime or profiler. This is native-logic coverage, not
qualification of actual User Agent reporting.

Separate real-runtime qualification runs automatically whenever the active
`mssql_python_odbc.__version__` differs from the known-unsupported `18.6.2.2` and
`18.7.2.1` packages (the latter bundles Windows 18.7.1.1 and Unix 18.7.2.1).
Other versions, including packaging-only version changes, are candidates, not
proof of support: rejected attributes fail the tests rather than causing a skip.
This explicit list is independent of the dependency pin. To test a supporting
runtime overlay that retains a known-unsupported package version, set
`MSSQL_TEST_USER_AGENT_V2=1`. Run
`python -m pytest tests/test_009_pooling.py -k registered_application -v`.
These tests enable the private gate only in their subprocesses; this environment
variable and package version changes do not enable production reporting.
Real-runtime clean-pool call-count
checks additionally require a profiling-enabled native build.
Mocked identity unit tests exercise the enabled path independently of driver support;
normal connection/authentication tests continue to exercise the disabled default.

### Supported Platforms
 
Windows, MacOS and Linux (manylinux - Debian, Ubuntu, RHEL, SUSE (x64 only) & musllinux - Alpine)

> **Note:**
> SUSE Linux ARM64 is not supported. Please use x64 architecture for SUSE deployments.

### Support for Microsoft Entra ID Authentication
 
The Microsoft mssql-python driver enables Python applications to connect to Microsoft SQL Server, Azure SQL Database, or Azure SQL Managed Instance using Microsoft Entra ID identities. It supports a variety of authentication methods, including username and password, Microsoft Entra managed identity (system-assigned and user-assigned), Integrated Windows Authentication in a federated, domain-joined environment, interactive authentication via browser, device code flow for environments without browser access, and the default authentication method based on environment and configuration. This flexibility allows developers to choose the most suitable authentication approach for their deployment scenario.

EntraID authentication is now fully supported on MacOS and Linux but with certain limitations as mentioned in the table:

| Authentication Method | Windows Support | macOS/Linux Support | Notes |
|----------------------|----------------|---------------------|-------|
| ActiveDirectoryPassword | ✅ Yes | ✅ Yes | Username/password-based authentication |
| ActiveDirectoryInteractive | ✅ Yes | ✅ Yes | Interactive login via browser; requires user interaction |
| ActiveDirectoryMSI (Managed Identity) | ✅ Yes | ✅ Yes | For Azure VMs/containers with managed identity |
| ActiveDirectoryServicePrincipal | ✅ Yes | ✅ Yes | Use client ID and secret or certificate |
| ActiveDirectoryIntegrated | ✅ Yes | ✅ Yes | Now supported on Windows, macOS, and Linux (requires Kerberos/SSPI or equivalent configuration) |
| ActiveDirectoryDeviceCode | ✅ Yes | ✅ Yes | Device code flow for authentication; suitable for environments without browser access |
| ActiveDirectoryDefault | ✅ Yes | ✅ Yes | Uses default authentication method based on environment and configuration |

> For more information on Entra ID please refer this [document](https://github.com/microsoft/mssql-python/wiki/Microsoft-Entra-ID-support)

### Asynchronous Entra ID authentication (preview)

The internal `_AsyncConnection` API supports Entra authentication through
`mssql_py_core.PyAsyncConnection.connect`. Most modes use direct, **unpooled**
connections. The pooling exceptions are managed identity, user-assigned or
system-assigned, client-secret service principal authentication and a caller-owned
`token_provider`, described below. This does not change synchronous authentication, synchronous query
execution, or synchronous connection pooling. The async API remains under development
and is not intended for production use.

Install the optional async Azure Identity dependencies:

```bash
python -m pip install "mssql-python[azure-async]"
```

Built-in async modes use `azure.identity.aio`:

| Authentication | Credential | Connection options |
|---|---|---|
| `ActiveDirectoryDefault` | `DefaultAzureCredential` | Ambient identity configuration |
| `ActiveDirectoryMSI` / `ActiveDirectoryManagedIdentity` | `ManagedIdentityCredential` | Optional `UID` selects a user-assigned client ID |
| `ActiveDirectoryServicePrincipal` | `ClientSecretCredential` | `UID` is the client ID; `PWD` is the client secret |

The async adapter normalizes `ActiveDirectoryManagedIdentity` to py-core's
`ActiveDirectoryMSI` keyword, case-insensitively.

Managed identity and client-secret service principal authentication can opt
into the internal `_AsyncPool` only when the installed native `mssql-python-rs`
runtime exposes that support. Managed identity pooling needs the native
`managed_identity_tenant` keyword or `entra_tenant`; service principal pooling
needs a native `connect` that accepts `entra_tenant`, and release validation
skips the service principal path on a pinned runtime without it. These pooled
Entra paths, and the pooled `token_provider` path below, are accepted but not yet
supported: pooled SQL password authentication is the first supported mode (see
[Async connection pooling (preview)](#async-connection-pooling-preview)).

For user-assigned identity, supply `Authentication=ActiveDirectoryMSI`, the
non-nil client UUID in `UID`, the trusted concrete tenant in
`managed_identity_tenant` or `entra_tenant`, and an explicit `_AsyncPool`.

For system-assigned identity, omit `UID` and supply:

- `Authentication=ActiveDirectoryMSI`
- the trusted concrete tenant in `managed_identity_tenant` or `entra_tenant`
- the identity's trusted, current ARM `principalId` in `managed_identity_principal_id`.
  The pool keys sessions on it, so update it when the identity is replaced.
- an explicit `_AsyncPool` in `pool`

Pooled system-assigned identity also needs a native runtime that implements async
pool auth contract v2. With an earlier runtime, or without
`managed_identity_principal_id`, the connect fails before network I/O.

Pooled system-assigned identity is currently scoped to Linux, the only platform
with live qualification so far. On other platforms a pooled system-assigned
connect fails closed with `InterfaceError` before any native call until their
live qualification exists. Direct, unpooled system-assigned connections and
pooled user-assigned identity are unaffected on every platform.

For service principal authentication, supply
`Authentication=ActiveDirectoryServicePrincipal`, the client UUID in `UID`,
the client secret in `PWD`, the trusted tenant in `entra_tenant`, and the pool.

The tenant and principal arguments apply only to pooled connections. Direct,
unpooled managed identity and service principal connections need neither.

The native key separates the Entra mode, tenant, normalized client ID or
system-assigned principal ID, and a process-keyed client-secret fingerprint.
Rotating a secret cannot reuse the previous physical session, and healthy hits
acquire no token.

A caller-owned async `token_provider` can also opt into the internal `_AsyncPool`
when the installed native runtime advertises pooled token-provider support
(`_ASYNC_POOL_TOKEN_PROVIDER_VERSION`). The committed native pin
(`eng/versions/mssql-python-rs.version`) does not advertise it yet; on a runtime
without it the combination is rejected with `InterfaceError` before the provider
is called. With support:

- the provider is awaited exactly once per pooled connect, on the caller's event
  loop and contextvars, for `https://database.windows.net/.default`, before pool
  lookup and including when an idle session is reused
- the returned token is the pool key: the same token reuses an idle session,
  while a rotated token opens a new session and never reuses one logged in with
  another token
- an integer POSIX `expires_on` is honored with the pool's refresh margin, and a
  token already inside that margin fails; a missing or `None` `expires_on` means
  the expiry is unknown and the driver makes no refresh promise, while any other
  type fails the connect
- the driver never closes the provider and idle pooled sessions keep no reference
  to it, its event loop or its contextvars
- provider failures raise `OperationalError` with a sanitized cause, cancellation
  raises `asyncio.CancelledError`, and an acquisition timeout raises
  `OperationalError` with `pool_reason="AcquireTimeout"`; a token returned after
  cancellation or timeout is discarded, and no other identity or unpooled
  connection is tried

The pooled provider connection string follows the custom-provider rules below
and must not be combined with `entra_tenant` or `managed_identity_tenant`.

Certificate credentials, other Entra modes, raw access tokens and
`Trusted_Connection=Yes` remain unsupported with the async pool and fail before
network I/O. Pooled user-assigned managed identity also rejects a password.
Direct, unpooled Entra connections keep the behavior described above.

A native runtime exposing `_ASYNC_POOL_RECOVERY_VERSION` also recovers borrowed
pooled connections, SQL password, managed identity and service principal alike,
after a broken session. Recovery is on by default: an omitted
`ConnectRetryCount` means 1, as on direct async connections, so existing pools
start recovering when the runtime is upgraded. `ConnectRetryCount` (0-255,
default 1; `0` disables recovery) and `ConnectRetryInterval` (1-60 seconds,
default 10) behave as on direct async connections and partition pooled reuse.
Recovery runs only before a request is sent and never inside an open transaction
or with unread results; a request that may have reached the server is not
replayed. Failed, refused or cancelled recovery makes the connection unusable,
and `close()` discards it. Entra recovery acquires a new token on the caller's
event loop, so by default a pooled service principal's client secret is retained
for the whole borrow, not just the connect call. Set `ConnectRetryCount=0` to
opt out of recovery and keep the secret only for the connect call. A pooled
`token_provider` connection is not recovered: an omitted `ConnectRetryCount`
means 0 and a nonzero value is rejected with `InterfaceError` before the
provider is called. Pooling runtimes without `_ASYNC_POOL_RECOVERY_VERSION`
reject a nonzero `ConnectRetryCount`.

Built-in modes currently support Azure Public Cloud only. Password, integrated,
interactive/browser, device-code, workload-identity, and certificate-based
Service Principal authentication are not supported as built-in async modes.
These restrictions do not change the synchronous authentication modes above.

For a built-in mode, supply the corresponding `Authentication` option in the
connection string passed to `await _AsyncConnection.connect(...)`. Obtain remote
connection strings and credentials from environment variables or a secret
store; do not disable certificate validation.

Alternatively, supply a caller-owned async credential:

```python
import asyncio
import os

from azure.identity.aio import DefaultAzureCredential
from mssql_python.async_query import _AsyncConnection


async def main():
    async with DefaultAzureCredential() as credential:
        async with await _AsyncConnection.connect(
            os.environ["DB_ASYNC_ENTRA_TOKEN_CONNECTION_STRING"],
            token_provider=credential,
            timeout=30,
        ) as connection:
            cursor = connection.cursor()
            try:
                await cursor.execute("SELECT SUSER_SNAME()")
                print(await cursor.fetchone())
            finally:
                await cursor.close()


asyncio.run(main())
```

The custom-provider connection string must omit `Authentication`, `UID`, and
`PWD`, and must not enable `Trusted_Connection`. `AsyncTokenProvider`, exported
from `mssql_python.async_query`, accepts any credential whose `get_token(scope)`
returns an awaitable resolving to an object with a non-empty string `token`.
Synchronous credentials are not offloaded to a worker thread. Applications own
supplied credentials and must close them; the driver never closes them.

Py-core owns token acquisition, validation, cancellation, and built-in credential
cleanup on the caller's event loop. Driver-created credentials are closed after
each acquisition attempt. Acquisition shares the login timeout; built-in cleanup
has a separate five-second settlement limit. Keep the originating loop running
until credential tasks settle. Async cancellation propagates as
`asyncio.CancelledError`; native DB-API errors use the driver's exception hierarchy.

Regular pytest jobs run mocked authentication contract tests and local SQL Server
query integration tests using `DB_CONNECTION_STRING`, like synchronous testing.
A dedicated Python 3.12 set of `AsyncEntraNative_*` jobs runs authentication regressions
on Linux, Windows, and macOS. Linux/macOS exercise the real mssql-python → py-core
FedAuth connection path against a mock TDS server, mocking
only the Azure credentials. It verifies built-in modes, custom providers, scope
and tenant forwarding, ownership, acquisition/cleanup failures, cancellation,
login timeout, and concurrent identity isolation. Neither approach needs Azure
credentials or changes to synchronous execution or pooling, but neither proves
that a real Azure identity can log in.

Windows runs the authentication contract tests instead. Native FedAuth coverage
is explicitly deferred there because the pinned mock server's TDS 7.4 TLS
handshake fails before token acquisition; upstream documents the
[Windows mock-server TLS limitation](https://github.com/microsoft/mssql-rs/commit/74973a86e70840fcf9bb87f8a46e6df4777fa8f9).
This defers mock-server test coverage, not the Windows async authentication API.

The test-only mock server is built from an immutable mssql-rs revision listed in
`eng/requirements-async-entra.txt`; no py-core source changes are needed. With a
native extension build and a working Rust 1.95 toolchain (plus OpenSSL development
libraries on Linux/macOS):

```bash
RUSTUP_TOOLCHAIN=1.95 python -m pip install -r eng/requirements-async-entra.txt
python -m pytest tests/AsyncTest/test_008_async_entra_fedauth.py -v
```

On Windows, Rust and the mock server are not required for the contract tests:

```powershell
python -m pip install -r eng/requirements-async-entra.txt
python -m pytest tests/AsyncTest/test_002_async_connection.py -k "(entra or provider or authentication or managed_identity_alias) and not async_entra_live_connection" -v
```

Native tests generate short-lived TLS certificates in pytest's temporary directories.
Other jobs skip this module when its optional mock-server/Azure dependencies are
absent; Windows explicitly skips it for the known TLS limitation. Each dedicated
matrix leg installs and checks the dependencies for its chosen test suite before
pytest, so missing dependencies fail that leg rather than silently skipping coverage.

To run the opt-in live authentication tests, set
`DB_ASYNC_ENTRA_CONNECTION_STRING` for a built-in mode and/or
`DB_ASYNC_ENTRA_TOKEN_CONNECTION_STRING` for a custom `DefaultAzureCredential`
(plus the Azure Identity environment configuration), then run:

```bash
python -m pytest tests/AsyncTest/test_002_async_connection.py -k async_entra_live_connection -v
```

The two live cases skip when their respective connection strings are absent.
Once configured, missing async Azure dependencies or authentication failures
fail the test rather than silently skipping it.

### Connection Pooling
 
The Microsoft mssql_python driver provides built-in support for connection pooling, which helps improve performance and scalability by reusing active database connections instead of creating a new connection for every request. This feature is enabled by default. For more information, refer [Connection Pooling Wiki](https://github.com/microsoft/mssql-python/wiki/Connection#connection-pooling).

Pooled checkout validates and resets a reused connection with a temporary native connection timeout. It uses the positive login timeout from `connect(timeout=N)` or, with higher precedence, `attrs_before[SQL_ATTR_LOGIN_TIMEOUT]`; if neither specifies a positive value, validation uses 15 seconds. If the pooled connection already has a positive `SQL_ATTR_CONNECTION_TIMEOUT` (set through `attrs_before` or `conn.set_attr()`), validation uses the smaller of that value and the login-derived timeout. A zero connection timeout does not disable the finite validation timeout. A failed validation discards that candidate and attempts a new physical connection instead of probing every idle socket sequentially. The previous connection timeout is restored after successful checkout, and query timeouts remain controlled separately by `conn.timeout`. These are driver operation timeouts, not a strict end-to-end `connect()` deadline: driver retries can make stalled-socket validation take several times the configured timeout, and cancellation/cleanup and a replacement login can add time. Pool return still requires network I/O and is not bounded by the checkout validation timeout.

This favors bounded validation latency over trying every idle connection during a single checkout. If the replacement login fails, that checkout raises a connection exception even if a healthy idle connection remains; the healthy connection stays pooled and can be reused by a subsequent checkout.

> **Interactive / Device-code authentication in multi-user processes:** For `ActiveDirectoryInteractive` and `ActiveDirectoryDeviceCode`, the driver caches one credential instance per authentication type for the lifetime of the process so that pooled reconnects refresh silently instead of re-prompting. As a result, every interactive connection opened in the same process shares that one signed-in account — the first user to authenticate. If your application serves multiple end users from a single process, do **not** rely on interactive/device-code auth to isolate them; instead supply your own per-user token via a token provider so each user's connection is keyed to their own identity.

> **Bring-your-own token (`token_provider` / raw access token):** When you supply your own access token (via a token provider or a raw token in `attrs_before`), managing its lifetime is **your application's responsibility**. The driver stores a pooled connection under the identity that opened it, but it cannot refresh a token it did not mint. If a pooled connection is reused after its token has expired, the reconnect (ODBC's implicit connection resiliency) will fail. Ensure your token provider returns a currently-valid token on every call, and account for token expiry in your own logic. The driver's built-in expiry-aware checkout (refreshing a pooled connection whose token is near expiry) only applies to Managed Identity and interactive/device-code pools, whose tokens the driver can silently re-mint — not to bring-your-own tokens.

> **`DefaultAzureCredential` is not recommended for multi-user pooling:** `ActiveDirectoryDefault` resolves to whatever ambient identity `DefaultAzureCredential` discovers (environment, managed identity, developer sign-in, etc.), which is a single process-wide identity. It is well suited to single-identity services but does **not** distinguish between end users, so pooled connections opened with it are not isolated per user. The driver emits a one-time warning in this case. For genuinely multi-user workloads, use a per-user token provider instead. (You will also see this noted in the emitted log warning.) Because a `DefaultAzureCredential` pool is keyed on the token hash rather than a stable identity, it is also **not** expiry-aware: the driver-acquired token is reused until the connection dies, so it is best suited to short-lived or single-identity use.

Raw tokens in `attrs_before[1256]` must be `bytes` or `bytearray` containing a four-byte little-endian payload length followed by the expanded token bytes (normally UTF-16LE, without a terminator). The length must exactly match a non-empty, even-length payload, and the entire buffer must fit ODBC's signed 32-bit length argument. Malformed structures, including empty buffers, raise `OperationalError` before pool checkout or passing the token to ODBC. The shared native validation also covers both deferred token factory return formats when invoked, including near-expiry refreshes before same-token pooled reuse; dictionaries without a token remain valid. It does not parse JWTs or validate credential expiry, signatures, or audiences.

### Async connection pooling (preview)

> **Internal preview.** The async API is under active development and is not intended
> for production use. `_AsyncConnection`, `_AsyncCursor`, and `_AsyncPool` are
> internal names, not stable public API; names, defaults, behavior, and error handling
> may change without notice. The pool decisions are recorded in
> [docs/async-pool-api-decisions.md](docs/async-pool-api-decisions.md).

`mssql_python.async_query._AsyncPool` is an opt-in pool for the internal
`_AsyncConnection` entry point. It wraps the native pool manager in the
`mssql-python-rs` runtime; the Python layer adds no second pool and no pool key of its
own. The pool becomes public together with the async query API, not on its own.

```python
import asyncio
import os

from mssql_python.async_query import _AsyncConnection, _AsyncPool


async def main():
    # Uses the default timeouts: acquire 30 s, cleanup 5 s, shutdown 30 s.
    async with _AsyncPool() as pool:
        async with await _AsyncConnection.connect(
            os.environ["DB_CONNECTION_STRING"], pool=pool
        ) as connection:
            cursor = connection.cursor()
            try:
                await cursor.execute("SELECT 1")
                print(await cursor.fetchone())
            finally:
                await cursor.close()


asyncio.run(main())
```

Any setting can be overridden by keyword, for example
`_AsyncPool(acquire_timeout=10, max_size=20)`, and a single connect can pass its own
`acquire_timeout`, which takes precedence over the pool's value.

`_AsyncConnection.connect(...)` without `pool` (or with `pool=None`) keeps the existing
direct, unpooled path. The positional parameters `connection_str`, `autocommit`,
`timeout`, and `python_logger` keep their order and meaning; `pool`, `acquire_timeout`,
`isolation_level`, `token_provider`, `entra_tenant`, `managed_identity_tenant`, and
`managed_identity_principal_id` are keyword-only.

| Setting | Where | Default | Notes |
|---|---|---|---|
| `acquire_timeout` | `_AsyncPool`; optional per-call override on `connect` | `30` seconds | Finite positive seconds. One deadline for the whole connect: Python preparation, queueing, login, and reset. Expiry raises `OperationalError` with `pool_reason="AcquireTimeout"`. |
| `cleanup_timeout` | `_AsyncPool` | `5` seconds | Finite positive seconds for returning a connection on `close()` or context exit. Matches the five-second budget of a direct close. |
| `shutdown_timeout` | `_AsyncPool` | `30` seconds | Finite positive seconds for `aclose()` or pool context exit. Expiry raises `OperationalError` with `pool_reason="ShutdownTimeout"`; a later `aclose()` can finish shutdown. |
| `max_size` | `_AsyncPool` | `100` | Positive integer, per pool key. |
| `max_waiting` | `_AsyncPool` | `None` (no limit) | Positive integer, per pool key. |
| `idle_timeout` | `_AsyncPool` | `600` | Seconds; zero allowed. Pruned on the next acquisition, not by a background task. |
| `isolation_level` | `connect` | `READ COMMITTED` for pooled checkouts | `READ UNCOMMITTED`, `READ COMMITTED`, `REPEATABLE READ`, `SERIALIZABLE`, or `SNAPSHOT`. Direct connects without it keep their existing initialization. |

All `_AsyncPool` arguments are keyword-only and optional. Zero, negative, boolean,
non-finite and, for `max_size` and `max_waiting`, non-integer values are rejected with
`InterfaceError` naming the setting (zero is allowed only for `idle_timeout`). The
default values are always passed to the native pool explicitly. The timeout defaults
are preview values that will be re-validated with workload benchmarks before general
availability. Settings cannot be changed on a live pool; close it and create a new one.

- **Event loop binding:** create the pool inside a running event loop. It is bound to
  that loop and to the creating process. Use from another loop, or after `os.fork()`,
  raises `InterfaceError`. Create pools and connections per loop and per process.
- **Per-key `max_size`:** connections are reused only between requests with the same
  effective settings and identity (server, database, login and password or Entra
  identity, authentication mode, application name and intent, TLS settings, packet
  size, and similar options). Each key has its own limit, so two keys can hold up to
  `2 * max_size` connections. Separate `_AsyncPool` objects have separate limits; this is
  not a server-wide connection cap.
- **`max_waiting` and `WaitQueueFull`:** callers wait in FIFO order per key. When a key
  already has `max_waiting` queued callers, connect raises `OperationalError` with
  `pool_reason="WaitQueueFull"` immediately. It does not open a direct connection or use
  capacity; a retry joins the back of the queue.
- **Lifecycle:** `disable()` is synchronous; it stops admission and discards idle
  connections, and checked-out connections stay usable. `enable()` resumes with the
  same settings. A request admitted while the pool is disabled opens a direct
  connection owned by the caller; once admitted, timeouts, closure, and errors never
  fall back to a direct connection. `aclose()` and pool context exit are permanent;
  later connects raise `InterfaceError` with `pool_reason="Closed"`.
- **Return:** `close()` rolls back an active transaction and returns a clean session.
  A clean `async with` exit commits when autocommit is off; an exceptional exit rolls
  back. Interrupted, cancelled, or failed sessions are discarded, not reused.
- **Recovery:** on a native runtime exposing `_ASYNC_POOL_RECOVERY_VERSION`, transparent
  session recovery is on by default for pooled connections (an omitted
  `ConnectRetryCount` means 1; `0` disables it), except with a pooled `token_provider`.
  The rules, including the effect on a pooled service principal's secret, are in
  [Asynchronous Entra ID authentication (preview)](#asynchronous-entra-id-authentication-preview).
  `ConnectRetryCount` and `ConnectRetryInterval` partition pooled reuse.
- **Sync pooling is separate:** `mssql_python.pooling(...)` continues to control only
  the synchronous ODBC pool. `_AsyncPool` does not read or change it.

**Support boundary.** Pooled SQL password authentication is the first supported
mode. The table also lists what the code accepts, which depends on the
capabilities of the installed `mssql-python-rs` runtime (the committed pin is in
`eng/versions/mssql-python-rs.version`). "Accepted" means the code admits the request;
it is not a support claim. Pooled checks run before any network I/O.

| Authentication | Direct (`pool=None`) | Pooled (`pool=_AsyncPool()`) | Pooled support |
|---|---|---|---|
| SQL password (`UID`/`PWD`, `Authentication=SqlPassword`) | Accepted | Accepted | Supported (preview) |
| `Trusted_Connection=Yes` | Accepted | Rejected (`InterfaceError`) | Not supported |
| `ActiveDirectoryMSI` / `ActiveDirectoryManagedIdentity`, user-assigned (client ID in `UID`) | Accepted | Accepted with `managed_identity_tenant` on runtimes exposing pooled managed identity (the committed pin does), or with `entra_tenant` on runtimes whose native `connect` accepts it; otherwise `entra_tenant` raises `NotSupportedError` | Accepted, not yet supported |
| `ActiveDirectoryMSI` / `ActiveDirectoryManagedIdentity`, system-assigned (no `UID`) | Accepted | Accepted on Linux only, with a tenant keyword and `managed_identity_principal_id`, on runtimes implementing async pool auth contract v2 (`_ASYNC_POOL_AUTH_VERSION` 2 or later); otherwise rejected with `InterfaceError` before any native call | Accepted on Linux only, not yet supported |
| `ActiveDirectoryServicePrincipal` with client secret | Accepted | Accepted with `entra_tenant` on runtimes whose native `connect` accepts it; the committed pin does not and raises `NotSupportedError` | Accepted, not yet supported |
| `ActiveDirectoryDefault` | Accepted | Rejected (`InterfaceError`) | Not supported |
| `token_provider` (caller-owned async credential) | Accepted | Accepted on runtimes advertising `_ASYNC_POOL_TOKEN_PROVIDER_VERSION`; the committed pin does not and raises `InterfaceError` before calling the provider | Accepted, not yet supported |
| Other `Authentication` values (for example `ActiveDirectoryPassword`, `ActiveDirectoryIntegrated`, `ActiveDirectoryInteractive`) | Rejected (`NotSupportedError`) | Rejected (`NotSupportedError`) | Not supported |

The tenant keywords (`managed_identity_tenant`, `entra_tenant`) and
`managed_identity_principal_id` apply only to pooled connects; a direct connect that
passes one is rejected rather than ignored. Pooling
runtimes without `_ASYNC_POOL_RECOVERY_VERSION` reject a nonzero `ConnectRetryCount`
and treat an omitted one as zero. In this repository, pooled SQL password authentication has live tests against SQL Server;
the pooled managed identity, service principal, and token provider paths have only
mocked or loopback tests. Each of those modes stays "not yet supported" until it has
live evidence and the release gates pass.

### DBAPI v2.0 Compliance
 
The Microsoft **mssql-python** module is designed to be fully compliant with the DB API 2.0 specification. This ensures that the driver adheres to a standardized interface for database access in Python, providing consistency and reliability across different database systems. Key aspects of DBAPI v2.0 compliance include:
 
- **Connection Objects**: Establishing and managing connections to the database.
- **Cursor Objects**: Executing SQL commands and retrieving results.
- **Transaction Management**: Supporting commit and rollback operations to ensure data integrity.
- **Error Handling**: Providing a consistent set of exceptions for handling database errors.
- **Parameter Substitution**: Allowing the use of placeholders in SQL queries to prevent SQL injection attacks.
 
By adhering to the DB API 2.0 specification, the mssql-python module ensures compatibility with a wide range of Python applications and frameworks, making it a versatile choice for developers working with Microsoft SQL Server, Azure SQL Database, and Azure SQL Managed Instance.
 
### Temporary tables and multi-statement batches

A local temporary table (`#name`) created directly in a session can be used by
later `execute()` calls on the **same open connection**. Create it separately
from parameterized statements; temporary tables created inside a stored procedure
or a nested execution scope do not necessarily survive that scope. Do not close
and reopen the connection between calls, even when connection pooling is enabled.

```python
import os
from mssql_python import connect

with connect(os.environ["DB_CONNECTION_STRING"]) as connection:
    with connection.cursor() as cursor:
        cursor.execute("CREATE TABLE #people (id INT, name NVARCHAR(100))")
        try:
            cursor.execute("INSERT INTO #people VALUES (?, ?)", (1, "Alice"))
            cursor.execute("SELECT id, name FROM #people")
            print(cursor.fetchall())
        finally:
            cursor.execute("DROP TABLE #people")
    connection.commit()
```

In a single batch, SQL Server can return affected-row results before or between
tabular results. By default, `execute()` preserves the first result; it does not automatically
skip affected-row results, split the SQL, or inject `SET NOCOUNT ON`. Use
`description` to distinguish a tabular result from a completion result, and
`nextset()` to advance explicitly:

```python
cursor.execute("""
    SELECT 1 AS id, N'Alice' AS name INTO #batch_people;
    SELECT id, name FROM #batch_people;
    DROP TABLE #batch_people;
""")
while True:
    if cursor.description is not None:
        print(cursor.fetchall())
    else:
        print("Rows affected:", cursor.rowcount)
    if not cursor.nextset():
        break
```

An empty `SELECT` still has a non-`None` `description` and must not be confused
with a completion result. Each successful `nextset()` refreshes the current
metadata and row count. Read `cursor.messages` after each operation if needed:
`nextset()` clears messages from the preceding result. Errors in later statements
can surface during `nextset()` or fetching, so consume the batch and handle
exceptions there as well as at `execute()`.

To opt into advancing past **leading zero-column results**, pass the keyword-only
`skip_non_query_results=True` to `cursor.execute()` or `connection.execute()`:

```python
cursor.execute("""
    DECLARE @people TABLE (id INT, name NVARCHAR(100));
    INSERT INTO @people VALUES (1, N'Alice');
    UPDATE @people SET name = N'Bob' WHERE id = 99;
    SELECT id, name FROM @people;
""", skip_non_query_results=True)
print(cursor.skipped_rowcounts)  # (1, 0)
print(cursor.fetchall())         # The SELECT rows; no initial nextset() needed
```

The option applies only to that call and defaults to `False`. It must be a `bool`;
invalid values raise `TypeError` before resetting the cursor or submitting SQL.
It stops at the first result with columns, **even an empty `SELECT` or DML
`OUTPUT` result**. Later results still require explicit `nextset()`, which does
not skip intervening affected-row results. SQL is not split, rewritten, or retried.

`skipped_rowcounts` is a read-only tuple containing the counts actually consumed
before that first tabular result. It retains zero counts; `None` means ODBC
reported an unavailable count. It is an ordered prefix of ODBC completions, **not
one count per SQL statement**, a total, or evidence that a transaction committed.
Procedures, triggers, and `NOCOUNT` affect which completions are exposed.
Informational completions such as `PRINT` can contribute `None` entries.
Storage grows with the number of skipped completions. A new valid `execute()`
clears the collection, including when the option is omitted; fetching and
`nextset()` leave it unchanged.

If there is no tabular result, `execute()` succeeds with `description is None`,
`rowcount == -1`, and the consumed counts available in `skipped_rowcounts`.
Warnings and `PRINT` messages encountered while advancing accumulate in
`cursor.messages`. Execution, metadata, row-count, timeout, and cancellation
errors propagate; counts observed before an error remain available. Errors after
the first tabular result can still surface during fetching or `nextset()`.
The option never commits or rolls back on your behalf. Failures and cancellation
can leave partial work; SQL Server's transaction semantics still apply. If cursor
recovery fails, the connection is discarded rather than reused.
The existing query timeout still applies; this option does not
introduce a batch-wide deadline. Use your normal transaction/error handling and
consume all required results. This option is not added to `executemany()`,
`callproc()`, or the async API.

If affected-row results are unnecessary, explicitly use `SET NOCOUNT ON` before
the batch. This suppresses affected-row-count messages, not additional `SELECT`
results; multiple tabular results still require `nextset()`. `NOCOUNT` is a
session setting and affects later commands on the connection until changed back
with `SET NOCOUNT OFF`.

### Error classification with SQLSTATE and native error numbers

DB-API exceptions expose `sqlstate: str | None` and `native_error: int | None`.
Synchronous ODBC errors retain the SQLSTATE and native number from the same
selected diagnostic record, including SQLSTATE codes not recognized by the
driver's exception mapping. `native_error` is returned directly by ODBC, not
parsed from message text: SQL Server errors commonly provide engine numbers
(for example, 208 for a missing table), while driver errors can provide 0 or
provider-specific numbers. A genuine 0 is retained; unavailable metadata is
`None`. Python-created errors default to `None`. Async Rust/TDS errors do not
currently provide this metadata and also default to `None`.

```python
from mssql_python import Error

try:
    cursor.execute("SELECT * FROM missing_table")
except Error as exc:
    # getattr also supports driver versions without the sqlstate attribute.
    if getattr(exc, "sqlstate", None) == "42S02":
        print("The requested table was not found.")
    raise
```

Existing exception types, two-argument constructors, messages, and `args` are
unchanged. Constructors also accept optional keyword-only `sqlstate` and
`native_error` arguments, and both survive pickling and copying. Neither
attribute alone guarantees that retrying an operation is safe.

### Azure SQL transient retries

Retries are opt-in. Passing `RetryPolicy()` to `connect()` retries the existing
transient SQLSTATEs and these Azure SQL native error numbers from structured
ODBC diagnostics: `10928`, `10929` (resource limits), `40197` (service/failover),
`40501` (service busy), `40613` (database unavailable), and `49918`, `49919`,
`49920` (resource/operation limits). Other errors sharing `42000` or `HY000`
are not enabled by these native numbers. Error messages are never parsed to
find a native number. Ambiguous errors such as `4060` (database/login failure)
are not classified by native number.

```python
import os
from mssql_python import RetryPolicy, connect

policy = RetryPolicy(max_attempts=4, base_delay=10, max_delay=60, jitter=False)
with connect(os.environ["DB_CONNECTION_STRING"], retry_policy=policy) as conn:
    with conn.cursor() as cursor:
        cursor.execute("SELECT 1")
```

The example waits 10, 20, then 40 seconds between failed connection attempts.
The existing delay defaults are unchanged. Azure SQL recommends exponential
backoff with an initial wait of at least 5 seconds; error `40501` specifically
requests a 10-second wait. Full jitter can shorten a configured delay, so the
example disables it to respect that minimum.

A custom `retriable_sqlstates` set replaces the default classification,
including disabling the native-number fallback. An empty set disables all
connect retries. `RetryPolicy.is_retriable(sqlstate, native_error)` exposes
the connect classification; its original one-argument form still tests only
the SQLSTATE.

These Azure native errors are **never retried by `Cursor.execute()` on the
same connection**, even if a custom policy includes their SQLSTATE. The
driver neither reconnects a live cursor nor transparently replays its work.
The application must establish a fresh connection, determine transaction
outcome, and ensure the whole operation is safe to repeat (for example with
an idempotency key). A connect policy is not inherited by cursors; existing
explicit statement policies, autocommit checks, lock-timeout retries and
cancellation behavior are unchanged.

See Microsoft's [Azure SQL transient error list](https://learn.microsoft.com/azure/azure-sql/database/troubleshoot-common-errors-issues#transient-fault-error-messages-40197-40613-and-others)
and [connection-versus-command recovery guidance](https://learn.microsoft.com/azure/azure-sql/database/troubleshoot-common-connectivity-issues#connection-vs-command).

### Enhanced Pythonic Features
 
The driver offers a suite of Pythonic enhancements that streamline database interactions, making it easier for developers to execute queries, manage connections, and handle data more efficiently.
 
### Text encoding

SQL statements and Python `str` parameters always use UTF-16LE. Text parameters are
bound as ODBC `SQL_C_WCHAR` on every supported platform, for both `execute()` and
`executemany()`, including calls that use `setinputsizes()`. Declaring a `VARCHAR`
SQL type does not switch to narrow C buffers; SQL Server performs the conversion
to the destination column's character set.

`Connection.setencoding()` retains requested settings for compatibility, but does
not change statement encoding or parameter binding. Requests that pass validation
but differ from `encoding="utf-16le", ctype=SQL_WCHAR` emit `UserWarning`, including
an explicitly requested or automatically selected `SQL_CHAR`. Invalid codec names,
invalid ctypes, and incompatible combinations (such as UTF-8 with `SQL_WCHAR`)
raise `ProgrammingError` before any warning is emitted or settings are stored.
`getencoding()` returns the requested settings, not the effective binding. For
example, requesting ASCII with `SQL_CHAR` does not cause non-ASCII parameters to
raise encoding errors. Use `setencoding()` with no arguments to restore the
supported defaults. `setdecoding()` independently controls how result data is read.

### Cursor size and native buffer limits

Row counts must be integers, not booleans. The following limits are inclusive:

| API setting | Accepted row count | Meaning of zero |
| --- | --- | --- |
| `Cursor.arraysize` | 1 to 1,000,000 | Not accepted |
| `Cursor.fetchmany(size)` | 0 to 1,000,000; `None` uses `arraysize` | Returns an empty list without fetching |
| `Cursor.arrow_batch(batch_size)`, `arrow(batch_size)`, `arrow_reader(batch_size)` | 0 to 1,000,000 | Schema only; no data rows |
| `Cursor.bulkcopy(batch_size)`, `bulkcopy_arrow(batch_size)` | 0 to 1,000,000 | Uses the native core's default batch/commit behavior |

Native array-bound `executemany()` calls also accept at most 1,000,000 parameter
sets per call; an empty input remains a no-op. These are per-batch limits, not
limits on the total number of rows in a result or table. Bulk-copy `batch_size`
controls rows per batch/commit, not the total source size.

Negative row counts now raise `ValueError`, rather than acting like empty or
unbounded requests. Boolean and other non-integer row counts raise `TypeError`.
In particular, negative Arrow sizes no longer produce an empty result.

Native fetch buffers have a cumulative **256 MiB** allocation budget, including
Arrow data buffers and native rowset storage. Native parameter-array buffers have
a separate cumulative **256 MiB** budget across all columns in one array-bound
`executemany()` call. A row count within the allowed range can still exceed its
byte budget when columns are wide. Parameter-array storage grows with the number
of parameter sets times the sum of each column's native element width and length
indicator; text buffers also include terminators, and wide text uses two-byte
UTF-16 code units. NULL rows still reserve array slots.

For Arrow fetches, `batch_size` is an upper bound, not a guaranteed batch length.
When the next row would exceed the native budget, the driver returns completed
rows and retains the overflow row and any unread fetched rows for the next fetch.
A short batch does **not** indicate end of results: continue until an empty batch.
`arrow()` and `arrow_reader()` do this automatically. Row-wise fetch methods can
also consume these pending rows; `fetchmany()` may return a short batch while
draining them, so continue until an empty list.

If a single row cannot coexist with its Arrow output within the budget, the
driver raises an allocation-limit error and retains the row. It can be recovered
with a row-wise fetch if its source buffers fit. If the source buffers themselves
exceed the budget, retries continue to fail rather than skipping the row.
Executing another statement, moving to the next result set, cancelling, or closing
abandons pending rows. Connection resets, transaction completion, and autocommit
changes invalidate them with the result state. Non-resetting connection attributes
preserve pending rows, and schema-only Arrow requests do not consume them.

For allocation-limit errors, reduce `fetchmany()`/Arrow batch sizes or split
`executemany()` inputs into smaller calls, and avoid unnecessarily large
`setinputsizes()` hints. Non-numeric size hints must be non-negative integers no
greater than 268,435,456 in the SQL type's size units; this does not guarantee that
the corresponding byte allocation fits. Numeric hints describe precision/scale
instead of buffer length and retain their normalization to supported SQL Server
precision (up to 38). Boolean or negative size/scale hints raise `ValueError`.
Formatted DECIMAL/NUMERIC parameter text exceeding 4000 UTF-16 code units is
rejected before native binding.

These budgets bound the native buffers checked by the driver, **not total process
memory or total result memory**. Python objects, driver/core allocations, input
collections, and retained result batches consume additional memory. `fetchall()`
and `arrow()` still materialize all remaining rows; process bounded
`fetchmany()` batches or iterate `arrow_reader()` without retaining every batch
when the complete result may not fit in memory.

### Native JSON (preview)

Synchronous `execute()` and `executemany()` support native SQL Server JSON with a
JSON-capable **msodbcsql18 preview provider** and a JSON-capable server (SQL Server
2025 or a supported Azure SQL database). This feature does not replace the shipped
provider. Development preview binaries are not for production or redistribution.
The `mssql-odbc` provider is not supported for these JSON inputs; there is no
automatic provider change, text fallback, or statement retry.

```python
from mssql_python import Json, SQL_JSON, connect

with connect(connection_string) as connection:
    with connection.cursor() as cursor:
        cursor.json_output = "objects"  # Default is "text"
        cursor.execute("SELECT CAST(? AS JSON) AS document", Json({"items": [1, None]}))
        document = cursor.fetchone()[0]  # {"items": [1, None]}
        cursor.setinputsizes([SQL_JSON])
        cursor.execute("SELECT CAST(? AS JSON)", None)  # SQL NULL
```

`Json(value)` accepts exact built-in `dict`, `list`, or `str`. Dict/list values
are strictly validated and serialized once into an immutable snapshot; later
mutations of the original value do not affect it. Nested `None` becomes JSON null.
Non-string object keys, nonfinite numbers, cycles, unsupported nested values
(including tuples and subclasses), and invalid Unicode are rejected.
`Json(None)`, numeric/bool roots, bytes and root subclasses are rejected at
construction. Unwrapped parameter sequences and named mappings retain their
existing meanings.

`Json(str)` means **already-serialized JSON text**, not a Python string to
serialize. Python retains it without parsing, stripping or rewriting it, while
still checking Unicode encodability. For example, `Json(' {"items":[1,null]} ')`
is valid. `Json('text')` is malformed JSON and `Json('"text"')` is a scalar;
both construct successfully but fail at execution, as do empty text and
`Json('null')`. Native JSON requires an object/array root. Provider/server
diagnostics propagate. This intentionally differs from psycopg's default
`Json(str)`, which serializes a Python string as a JSON string scalar.

`cursor.json_output` accepts `"text"` or `"objects"` and is captured for each
execution, including buffered `callproc()` result sets and `nextset()`. Changing
it while fetching affects the next execution only. There is no connection-level
default. Only native `SQL_SS_JSON` (`-157`) metadata triggers decoding; ordinary
VARCHAR/NVARCHAR is never inspected for JSON. `description[i][1]` remains `str`
in both modes. `Row` remains the outer container, decoded dict/list values are
independent, and SQL NULL remains `None`.

Registered output converters take precedence over `"objects"`, including
Python `str` and `SQL_WVARCHAR` fallback converters. An exact `SQL_JSON` /
`SQL_SS_JSON` converter wins over those fallbacks. A fallback written for text
can therefore also transform native JSON. Converter selection is captured once
per `fetchmany()`/`fetchall()` call, including buffered procedure results.
Decode failures raise `DataError` identifying the column, without including its
payload or silently returning text.

#### JSON procedure output parameters

Synchronous `callproc()` supports native JSON OUTPUT and INPUT/OUTPUT parameters
with the same qualified preview provider/server requirements. Supply an explicit
output capacity in **UTF-16 code units**, excluding the terminator; astral
characters occupy two units. `size` bounds the complete serialized JSON document,
not the number of array elements. `scale` must be zero.

```python
from mssql_python import Json, SQL_JSON, OutputParameter, InputOutputParameter

# dbo.UpdateDocument: @result JSON OUTPUT, @document JSON OUTPUT
output = OutputParameter(SQL_JSON, 10000)
inout = InputOutputParameter(Json({"items": []}), size=10000)
cursor.json_output = "objects"
parameters = cursor.callproc("dbo.UpdateDocument", [output, inout])
document = output.value
```

Use `InputOutputParameter(None, size=10000)` for an initial typed SQL NULL.
Both `.value` and the returned parameter sequence contain text by default,
dict/list values in objects mode, or `None` for SQL NULL. The execution's
`json_output` setting applies to parameters as well as result columns. Registered
output converters still apply **only to result-set columns**, as for vector
parameters. An input/output wrapper can be reused with its returned value,
including SQL NULL, or assigned a new `Json` snapshot.

Results are buffered and fully drained before outputs are published. If any JSON
output exceeds its capacity, `callproc()` raises `DataError` without publishing
partial JSON outputs or retrying the procedure. **The procedure has already run:**
its writes are subject to the connection's transaction settings. Increasing
`size` and calling again executes it again. Initial JSON input/output text must
also fit its capacity; oversized inputs are rejected before execution. Combined
JSON output buffers, including their terminators, are limited to 256 MiB per call.
Bound JSON input/output buffers may exceed 4000 units; ordinary input-only
`callproc()` text/JSON parameters retain their inline limit.

This does not add `execute()` output bindings, procedure return-status bindings,
or an async `callproc()` API. `DECLARE ...; EXEC ... OUTPUT; SELECT ...` remains a
result-set workaround, not a bound-output API.

Object decoding uses Python's `json.loads` and **is not a lossless round trip for
arbitrary numbers**: fractional numbers become floats, and Python's integer
digit and nesting limits apply. Re-inserting decoded objects can preserve a
rounded value rather than the original number. Text mode preserves the server's
returned text, not necessarily the original input representation. SQL Server may
normalize input numbers or reject them. For duplicate keys, SQL Server's
`JSON_VALUE` selects the first occurrence; Python object decoding keeps the last
occurrence if duplicates are returned.

For re-insertion in either output mode, use
`None if row.payload is None else Json(row.payload)`. This preserves SQL NULL;
it does not make object-mode numeric conversion lossless.

Native JSON uses UTF-16 buffers and complete LOB retrieval. Oversized documents
in `executemany()` use row-wise streaming rather than padded array allocation.
One oversized document moves the whole batch to that path, so heterogeneous
batch sizes can affect throughput. Dict/list construction pays strict validation
and serialization once per wrapper; reusing the immutable wrapper avoids that
work. JSON fetches use the per-row LOB path, and object decoding adds parsing
cost; no general throughput advantage over text storage is promised.

JSON-bound columns accept mixtures of `Json(dict)`, `Json(list)`, `Json(str)` and
`None`. Bare strings explicitly hinted as JSON, or mixed Json/bare-value columns,
are rejected. Ordinary unhinted strings retain character binding and SQL Server
conversion. Use `setinputsizes([SQL_JSON])` for all-NULL parameters when the
server cannot infer their types, such as with temporary tables. Late invalid
text does not promise rollback of earlier batch rows; use explicit transactions
and rollback for atomicity.

**Provider and qualification limits:** `VectorTypeSupport` is not required for
native JSON binding/fetch. Earlier previews omit JSON from `columns()` and
`getTypeInfo()` with vector negotiation off. ODBC's updated SQL Server 2025+
catalog policy uses the `sp_*170` procedures regardless of vector negotiation,
with JSON always negotiated; this may expose vector catalog metadata even when
vector negotiation is off. Catalog behavior must be qualified against the
specific provider build, not used alone to decide whether JSON binding works.

The shipped classic driver can report server JSON as VARCHAR; both output modes
then return text. This retrieval path has been exercised with Unicode and
multi-chunk values on Windows and Linux; macOS remains unqualified. Native JSON
binding rejected with `HY004` raises `NotSupportedError` with the original
diagnostic. Other errors retain their normal DB-API classification; the qualified
preview on SQL Server 2022 rejects native JSON input with `ProgrammingError`
(`42000`). LOB read failures retain main's existing error handling and never
return a partial JSON document; some failures raise `RuntimeError` without
SQLSTATE or native diagnostic metadata.

Run preview success tests with `MSSQL_TEST_NATIVE_JSON=1` only on an explicitly
provisioned JSON-capable provider/server. Keep preview and shipped-driver CI legs
on separate servers: cross-client cached result-metadata interference has been
reported on SQL Server 2025. The capability probe uses `OPTION (RECOMPILE)`;
ordinary application SQL is not rewritten or retried.

The synchronous `SQL_JSON` constant maps to `SQL_SS_JSON` (`-157`). The existing
`mssql_python.async_query.SQL_JSON` is a separate Rust-backed symbol; do not pass
type codes between backends.
Synchronous TVPs accept `Json` under the
[native JSON TVP provider requirements](#native-json-columns-in-synchronous-tvps)
below, which currently require a qualified preview provider.

The internal async cursor can adapt `Json` inputs in `execute()` and `executemany()`
only with a compatible Rust runtime implementing **JSON snapshot bridge version 1**
and a native-JSON-capable server. The currently pinned `mssql-python-rs==0.5.0`
does not implement that bridge: it raises `NotSupportedError` before dispatch.
An unpublished source-built wheel can be qualified locally; this does not change
the release pin or make the async API production-ready. Carrier presence alone is
insufficient: the runtime must declare the scalar/batch dispatch contract.

```python
from mssql_python import Json

# Existing internal async cursor, compatible core, and JSON-capable server:
document = Json(' {"items":[1,null]} ')
await async_cursor.execute("SELECT %(doc)s AS document", {"doc": document})
row = await async_cursor.fetchone()  # document is text, not a decoded object
```

Positional values and existing tuple/list/Row normalization are also supported.
Snapshots are passed as owned native JSON text without another `dumps` or `loads`.
Bare `None` remains SQL NULL; nested `None` remains JSON null. Results default to text.
Batch input is still consumed and validated
eagerly before dispatch, not streamed; source errors stop consumption without replay.
The existing internal async hint `244` retains its dict/list serialization contract
and can type SQL NULL. A snapshot accepts only no hint or hint `244` with zero or
omitted size/scale; conflicting hints fail before dispatch. The synchronous `-157`
hint remains rejected.

#### Async JSON objects and public TVPs (source-runtime preview)

The internal async cursor also supports `json_output="objects"` with a source-built
runtime declaring **JSON result metadata version 1**. The setting is captured at
each `execute()`/`executemany()` and retained across `nextset()`. Changing it during
execution or fetching affects only a later execution. Only columns identified by
the native runtime as TDS JSON are decoded; VARCHAR/NVARCHAR remain text even when
their contents look like JSON. `description[i][1]` stays `str`, SQL NULL stays
`None`, and dict/list decoding uses the same precision, duplicate-key and
object/array-root rules as synchronous JSON objects. Invalid results raise
`DataError` with column context. The async connection has no output-converter
registration API; synchronous connection converters are not applied to it.

```python
async_cursor.json_output = "objects"
await async_cursor.execute("SELECT ? AS document", Json({"items": [1, None]}))
assert (await async_cursor.fetchone()).document == {"items": [1, None]}
```

Public `TableValuedParameter` inputs require **streaming TVP bridge version 1**,
plus snapshot bridge version 1 for JSON cells. The pinned runtime does not provide
these contracts; unsupported runtimes raise `NotSupportedError` before dispatch.
This does not change the release pin or the JSON bulk-copy release gate.

```python
from mssql_python import Json, SQL_INTEGER, SQL_JSON, TableValuedParameter

# An application-owned dbo.Documents table type with (id INT, doc JSON).
documents = TableValuedParameter(
    "dbo.Documents",
    [("id", SQL_INTEGER), ("doc", SQL_JSON)],
    ((index, Json({"index": index})) for index in range(1000)),
)
await async_cursor.execute("SELECT id, doc FROM ? ORDER BY id", documents)
rows = await async_cursor.fetchall()
```

Declarations remain positional. JSON cells require `Json` or `None`, never bare
dict/list/str inference. Public size zero retains its MAX meaning for variable
columns.

**JSON TVP transport differs from scalar JSON.** In this new public async path,
the core encodes declared JSON cells as NVARCHAR(MAX) metadata with UTF-16 text.
The application-owned server table type must declare the corresponding column
as JSON; SQL Server performs JSON conversion and validation. This is a fixed
transport choice before sending, not native `0xF4` JSON TVP wire binding, a
retry, or a fallback after an error. Declarations must match the server type;
the adapter does not look up or rewrite the server schema. Scalar async JSON
retains native JSON/UTF-8 transport. Existing eager/internal TVPs, synchronous
ODBC TVPs, and bulk-copy encoding are unchanged.

The adapter retains the source without pulling rows during preflight,
then validates and copies one current row at a time after the native operation
owns the connection. Synchronous producers run on the initiating event-loop
thread; keep them short-running, because producing a row can block that loop.
Driver-owned source and iterator references are released on that loop in the
original context. Keep the loop running through operation and cancellation
settlement so cleanup can execute. Cleanup does not explicitly close generators
still owned by the application.
Network waits do not hold the GIL. Sources are not replayed after errors or
cancellation; a partially sent operation may have effects, and recovery may
retire the connection rather than make it reusable. Public TVP cancellation
waits for native settlement before releasing the cursor's result transition;
repeated task cancellation does not bypass cleanup.

Public TVPs work only with `execute()`, including positional/named parameters and
scalar parameters alongside the table. `rows=[]` is an empty TVP; `rows=None` and
asynchronous iterators are not accepted. Repeating the same public TVP object
within one execution is rejected before consumption. Public TVPs in
`executemany()` are rejected; the separate, eager internal `_TableValuedParameter`
API is unchanged.

Run the opt-in async JSON integration cases with `MSSQL_TEST_ASYNC_JSON=1` only
against an explicitly provisioned JSON-capable server and compatible core. These
tests do not require the synchronous ODBC JSON preview provider.

Arrow fetching returns native JSON as `large_string()` text, including with
`json_output="objects"`; it does not parse documents or produce an extension
array. SQL NULL remains Arrow null. JSON is streamed through the wide-character
LOB path, including when a provider reports a small column size.

**Typed JSON bulk input is release-gated.** The pinned `mssql-python-rs==0.5.0`
predates the merged JSON carrier and fail-fast source handling. The Python bridge
is disabled until an exact published runtime containing **both** is qualified and
pinned; finding a `BulkCopyJson` symbol is not enough. On the current pin, public
`Json` cells remain untouched and only the core's exact mapped unsupported-`Json`
diagnostic becomes `NotSupportedError`. Other errors propagate unchanged.

Integration tests admit installed runtimes with `BulkCopyJson` and enable the
bridge only within each test. The same selection runs the producer-failure and
partial-commit tests; carrier presence alone does not qualify a runtime for
production. CI records the exact selected Rust nightly and wheel hashes.

With a qualified runtime, the bridge passes each mapped `Json` value's immutable
serialized snapshot to the core without parsing or serializing it again.
Unmapped cells are untouched, and bare string/dict/list conversions keep their
existing behavior. Rows are consumed lazily, without look-ahead or replay;
mutable legacy cells may be reused between yields.

JSON Arrow bulk input requires that qualified runtime and **PyArrow >= 21.0.0**.
The general `[pyarrow]` extra retains its **14.0.0** minimum: ordinary Arrow
fetching, including JSON output as `large_string()`, does not require 21.
The JSON-input qualification minimum is 21 because PyArrow 19/20 JSON
`string_view()` input failed in the Rust Arrow 55 importer; a Python-only Arrow
round trip did not expose that failure. JSON Arrow tests therefore require 21.
Unlike the typed-row bridge, `bulkcopy_arrow()` delegates directly to the
installed Rust runtime; it does not enforce the JSON runtime or PyArrow minimum.
Do not use JSON Arrow input with an unqualified runtime/PyArrow combination.
It accepts serialized `string()`, `large_string()` and `string_view()` values,
plain or wrapped in canonical `pa.json_()`. Struct, List and Dictionary JSON
serialization is not supported. Mapped field names, storage types and logical
annotations are checked on every batch, including empty ones; unrelated metadata
and unmapped fields are ignored. SQL Server validates object/array roots, so
malformed text and scalar JSON such as `123`, `true` and textual `null` fail.
Arrow null cells remain SQL NULL.

Bulk copy uses a separate connection: the parent connection's rollback cannot
undo it. On a qualified runtime, producer/import failures abort rather than
returning a truncated success. Internal transactions roll back the active failing
batch when the connection remains usable, but earlier committed batches may
remain. Without internal transactions, do not assume rollback of accepted rows.
There is no whole-load atomicity or zero-write guarantee.

### Native vector values

The synchronous ODBC API accepts and returns immutable `Vector` values. SQL NULL
is represented by `None`. FLOAT32 supports 1–1998 dimensions; FLOAT16 supports
1–3996. A vector's dimensions must match its SQL column or parameter. Where
supported, SQL Server converts between FLOAT32 and FLOAT16 base types.

Enable native vector negotiation **when connecting**: `VectorTypeSupport=v1`
for FLOAT32, or `VectorTypeSupport=v2` for both subtypes. The default remains
`off` (the ODBC driver's existing JSON/text behavior). FLOAT32 requires Microsoft
ODBC Driver 18.6.1.1+; FLOAT16 requires **18.7.1.1+** and a server that
supports FLOAT16 vectors. FLOAT16 is generally available in Azure SQL Database,
Azure SQL Managed Instance and SQL database in Fabric; in SQL Server 2025 it is a
preview feature that requires `ALTER DATABASE SCOPED CONFIGURATION SET
PREVIEW_FEATURES = ON`. FLOAT32 works on all of these. The source provider
upgrade to `mssql-python-odbc` 18.7.2.1 meets the driver's FLOAT16 version minimum;
the older 18.6.2.2 package does not. This does not add support to the alternate
Rust ODBC provider or remove the server-side requirements.

| Connection setting | Native FLOAT32 | Native FLOAT16 |
|---|---|---|
| `VectorTypeSupport=off` (default) | No; reads return JSON text | No; reads return JSON text |
| `VectorTypeSupport=v1` | Yes | No; FLOAT16 inputs are rejected by ODBC and FLOAT16 columns are read as JSON text |
| `VectorTypeSupport=v2` | Yes | Yes |

`Vector(values, base_type="float16")` selects the value's SQL base type; it does not upgrade a
connection from v1 to v2, and on a v1 connection it is not sent as FLOAT32
instead: ODBC rejects it with an error. The connection setting is passed through to ODBC for
negotiation rather than emulated in Python.

The driver never converts between FLOAT32 and FLOAT16. A `Vector` is sent with
its own base type and SQL Server converts it to the column's base type,
rounding to nearest; FLOAT32 values outside the FLOAT16 range fail with a server
error. This matches Microsoft.Data.SqlClient.

```python
from mssql_python import connect, Vector, SQL_SS_VECTOR

connection = connect(connection_string, VectorTypeSupport="v1")
cursor = connection.cursor()
cursor.execute("CREATE TABLE #embeddings (embedding VECTOR(3) NULL)")
vector = Vector([1.25, -2.5, 0])  # FLOAT16 values require a v2 connection
cursor.execute("INSERT INTO #embeddings VALUES (?)", vector)
cursor.executemany("INSERT INTO #embeddings VALUES (?)", [(None,), (vector,)])
cursor.setinputsizes([(SQL_SS_VECTOR, 3, 0)])  # dimensions, subtype: 0=FLOAT32, 1=FLOAT16
cursor.execute("INSERT INTO #embeddings VALUES (?)", None)
cursor.execute("SELECT embedding FROM #embeddings")
rows = cursor.fetchall()  # fetchone(), fetchmany(), and iteration work too
values = list(vector)  # Independent list; the Vector remains immutable
```

`Vector(values, base_type="float32")` snapshots a numeric iterable and normalizes
each element to float32 immediately. Its `.base_type` and `.dimensions`
properties describe the SQL value; iteration and indexing return Python floats.
Ordinary float32 rounding is allowed, including subnormal values and underflow
to zero. Exact float32 representability is not required.

Non-numeric elements (including bool and None) raise `TypeError`. NaN, infinity,
and magnitudes above the finite float32 maximum (approximately 3.402823466e38)
raise `ValueError` in the constructor, before binding or network I/O. FLOAT16
values additionally reject magnitudes above 65504 conservatively, before
float32 rounding. Errors identify the element index without including its value.
Values are never clamped, promoted to float64, or silently changed to JSON.

An explicit vector input hint also accepts a numeric **list**, applying the
same checks during binding. Without a hint, ordinary lists retain their existing
parameter meanings and are not automatically vectors. Hints are consumed by a
successful execution; reapply them for subsequent calls.

```python
cursor.setinputsizes([(SQL_SS_VECTOR, 3, 0)])
cursor.execute("INSERT INTO #embeddings VALUES (?)", [[0.1, 0.2, 0.3]])
cursor.setinputsizes([(SQL_SS_VECTOR, 3, 0)])
cursor.executemany(
    "INSERT INTO #embeddings VALUES (?)",
    [([0.1, 0.2, 0.3],), (None,), (vector,)],
)
```

Non-NULL values must match the hinted dimensions and base type. A conflicting
`Vector` is rejected, not reinterpreted. Batch vector columns must agree in
dimensions/base type; hinted columns may mix lists, matching Vectors, and None.

Both subtypes are marshaled to ODBC as `SQL_C_SS_VECTOR` structures containing
C float32 arrays and bound with SQL type `SQL_SS_VECTOR`. ODBC encodes and
decodes FLOAT16 elements (half-precision rounding) and reports backend
diagnostics; Python performs only the early finite/range checks above. Python does not
pack TDS headers, encode half floats, or serialize vectors as binary/JSON.

**Stored procedures:** `callproc()` accepts ordinary input parameters and
`OutputParameter(sql_type, size, scale)` / `InputOutputParameter(vector)`
wrappers. Use `execute()` to pass table-valued parameters. `OutputParameter`
takes the same triple as `setinputsizes()`; today
`SQL_SS_VECTOR` uses dimensions for size and 0 for FLOAT32 or 1 for FLOAT16 as
scale. Native `SQL_JSON` outputs are also supported with explicit text capacity;
see [JSON procedure output parameters](#json-procedure-output-parameters).
Other SQL types raise `NotSupportedError`.
`InputOutputParameter` infers its type from the initial `Vector`; if its
`.value` is later `None` (for example after a NULL output), it is sent as a NULL
of that type. `callproc()`
returns a modified parameter sequence and also fills each wrapper's
`.value`. Result sets are buffered in memory so output values are final when the
call returns; use normal row fetches and `nextset()` to read them.
Input parameters may be `None`; parameter-description metadata is not exposed as
a procedure result set, including when reusing the cursor. Procedure names have
1-3 parts; parts may already be bracket-quoted, e.g. `[dbo].[my.proc]`.

```python
from mssql_python import OutputParameter, InputOutputParameter

# dbo.EchoEmbedding: @input VECTOR(3), @output VECTOR(3) OUTPUT,
#                    @inout VECTOR(3) OUTPUT
output = OutputParameter(SQL_SS_VECTOR, 3, 0)
inout = InputOutputParameter(vector)
parameters = cursor.callproc("dbo.EchoEmbedding", [vector, output, inout])
print(output.value)
```

Procedure text/binary inputs
must fit the inline binding limits. Table-valued parameters are not part of this
vector support; vector TVP columns will build on the shared TVP definition.
Arrow access to buffered procedure results is not supported; use row fetch
methods for those results.

**Bulk copy and Arrow:** `bulkcopy()` accepts `Vector` cells in tuple or `Row`
sources, including generators and SQL NULLs. A typed bridge preserves each
vector's dimensions and `base_type`; dimensions must match the mapped
destination column. Pycore owns TDS serialization, not the Python wrapper. This
path requires the companion vector-capable pycore build exposing
`BulkCopyVector`; an older backend raises `NotSupportedError` for `Vector` cells.
The released runtime pin is not changed until that companion build is published.
As with other bulk-copy types, this uses a separate connection: commit table
creation before loading, do not use connection-local temporary tables, and do
not assume rollback on the ODBC connection undoes a bulk load. Its native
TDS connection negotiates vector support independently of the ODBC connection's
`VectorTypeSupport` setting.

Base types follow Microsoft.Data.SqlClient's SqlBulkCopy: the client never
converts a typed `Vector` between FLOAT32 and FLOAT16. Pycore looks ahead up to
1,000 rows and fixes each vector column's representation from its first
non-NULL cell. A `Vector` selects its own base type. A numeric list, JSON text
for a FLOAT32 destination, or no non-NULL cell in the look-ahead window keeps the
destination base type. JSON text that first declares a FLOAT16 destination
column selects a text representation and is parsed by SQL Server.

Later `Vector` cells must match the declared base type, and later lists are
encoded using that type. A leading list can therefore make a later cross-base
`Vector` invalid, while lists following a cross-base `Vector` use that vector's
base type, not the destination type. Later JSON text is parsed by pycore for a
FLOAT32 declaration; a text declaration accepts only text and NULLs. SQL Server
performs any supported conversion from the declared type to the destination.

`arrow_batch()`, `arrow()`, and `arrow_reader()` represent a native SQL vector as
an Arrow **fixed-size list of float32** for both SQL base types. The list size is
the number of dimensions, and field metadata
`b"mssql.vector.base_type": b"float32"` (or `b"float16"`) preserves SQL storage.
NULLs belong to the parent list; individual vector elements cannot be NULL.
The native fetch path copies float32 buffers directly without creating Python
floats per element. Vector-containing results use rowwise ODBC retrieval;
ordinary Arrow results retain the existing column-binding path.

`bulkcopy_arrow()` accepts the same representation with tables, record batches,
readers, iterables of batches, and Arrow C stream/array producers. It requires
the companion pycore Arrow vector adapter. The destination schema validates
dimensions. A column tagged with `mssql.vector.base_type` metadata is sent with
that base type and SQL Server converts it to the destination, as for row bulk
copy; untagged columns are converted to the destination base type, like lists.
Variable-size lists and non-float32 child arrays are not
implicitly converted. For raw Arrow input, finite/range and non-NULL-element
checks occur during native bulk serialization. Earlier batches may already have
been written when a later batch fails.

```python
import pyarrow as pa

# dbo.Embeddings already exists: (id INT, embedding VECTOR(3, FLOAT16)).
cursor.bulkcopy(
    "dbo.Embeddings",
    [(1, Vector([0.1, 0.2, 0.3], base_type="float16")), (2, None)],
)
cursor.execute("SELECT id, embedding FROM dbo.Embeddings")
table = cursor.arrow()
assert table.schema.field("embedding").type == pa.list_(
    pa.field("item", pa.float32(), nullable=False), 3
)
# Use a separate source connection and an existing destination table.
with connect(connection_string, VectorTypeSupport="v2") as source_connection:
    with source_connection.cursor() as source_cursor:
        source_cursor.execute("SELECT id, embedding FROM dbo.Embeddings")
        with source_cursor.arrow_reader() as reader:
            cursor.bulkcopy_arrow("dbo.EmbeddingsCopy", reader)
```

Vector unit tests run without SQL Server. End-to-end tests in
`tests/test_025_vector.py` exercise v1/FLOAT32, v2/FLOAT32, and v2/FLOAT16:
scalar and batch binding (including explicitly hinted lists, pyformat,
typed/all-NULL arrays and streamed text), numeric boundaries and error recovery,
every row fetch method including `fetchval()`, metadata/row access, output converters,
commit/rollback, stored procedure outputs/result sets, and error recovery.
Negotiation tests assert that v1 rejects native FLOAT16, `off` rejects native
vector inputs, and `off` retains JSON/NULL reads. Vector-capable pycore builds
add positive row/Arrow bulk-copy round trips, column mappings, streaming sources,
NULLs, dimensional/range errors, and Arrow ownership/schema checks.
Bulk-copy integration cases skip explicitly when the companion pycore vector
bridge is absent; native Arrow fetch coverage does not require that bridge.

Set `DB_CONNECTION_STRING` outside source control to enable the live tests.
The database principal needs permission to create tables, procedures, and table
types in `dbo`; named test objects use unique names and are dropped in cleanup.
The v2 cases additionally require `MSSQL_TEST_VECTOR_FLOAT16=1`, ODBC 18.7.1.1+,
and a FLOAT16-capable server. For example, from PowerShell:

```powershell
python -m pytest tests\test_025_vector.py -k live -v
# Enable the full v2 matrix only after provisioning a compatible driver/server:
$env:MSSQL_TEST_VECTOR_FLOAT16 = "1"
python -m pytest tests\test_025_vector.py -v
```

Servers without the built-in vector type and the unqualified alternate provider
are explicitly skipped, so existing SQL Server 2022 validation legs remain
usable. The server check reads `sys.types`, not a version banner, and does not
suppress connection or query errors.

Missing database/capability configuration causes explicit skips. Once enabled,
connection failures and unsupported backend behavior fail the tests rather than
being converted to skips.

### Batch parameter inference

For automatically inferred `executemany()` text columns, any non-ASCII value
makes the entire parameter column `NVARCHAR`; ASCII-only columns retain `VARCHAR`
inference. Buffer sizes and the streaming threshold use the maximum UTF-16
code-unit length across all rows, not just the longest Python string. Embedded
NUL characters are preserved using explicit text lengths. Batch text metadata
is computed natively without allocating encoded copies of each string; BMP-only
strings do not require a character-by-character scan.
Wide-character retrieval of `VARCHAR(MAX)` values uses a non-consuming binary
length probe to size the conversion buffer, avoiding character loss at truncated
UTF-16 conversion boundaries while preserving embedded and trailing NULs.
Explicit `setinputsizes()` SQL types and sizes still take precedence. An explicit
`VARCHAR` parameter can lose characters outside the database collation's code
page even when inserting into an `NVARCHAR` destination; use `SQL_WVARCHAR` when
Unicode preservation is required.

Automatically inferred Decimal columns use a `NUMERIC` precision and scale
covering every row. Their formatted text buffer capacity is separate from SQL
precision, so signs and decimal points do not change the declared numeric type.
If individually valid Decimals cannot share a lossless precision/scale within SQL
Server's 38-digit limit, the batch uses individual `execute()` calls. Columns
mixing incompatible Python types (for example, integers and Decimals, or dates
and datetimes) or naive and timezone-aware datetimes also use individual calls
rather than coercing every value through one sample's type. Boolean/integer and
bytes/bytearray mixtures, and mixtures of strings with `str` subclasses remain
eligible for array binding. Explicit `setinputsizes()` overrides retain their
specified SQL types, precision and scale, including numeric normalization during
individual execution.
Individual execution is slower than array binding; known affected-row counts are
summed across the batch, or `rowcount` is `-1` if any execution's count is unknown.

## Getting Started Examples
Connect to SQL Server and execute a simple query:
 
```python
import mssql_python

# Establish a connection
# Specify connection string (semicolon-delimited key=value format preserved)
# Uses Azure Entra ID Interactive authentication — no password in the string.
connection_string = "SERVER=tcp:mssql-python-driver-eastus01.database.windows.net,1433;DATABASE=AdventureWorksLT;Authentication=ActiveDirectoryInteractive;Encrypt=yes;"
connection = mssql_python.connect(connection_string)

# Execute a realistic query against AdventureWorksLT:
# Top 10 customers by number of orders, with their total spend
cursor = connection.cursor()
cursor.execute("""
    SELECT TOP 10
        c.CustomerID,
        c.FirstName,
        c.LastName,
        COUNT(h.SalesOrderID) AS OrderCount,
        SUM(h.TotalDue) AS TotalSpend
    FROM SalesLT.Customer AS c
    INNER JOIN SalesLT.SalesOrderHeader AS h
        ON c.CustomerID = h.CustomerID
    GROUP BY c.CustomerID, c.FirstName, c.LastName
    ORDER BY OrderCount DESC, TotalSpend DESC
""")
rows = cursor.fetchall()

for row in rows:
    print(row)

# Close the connection
connection.close()
 
```
 
### Table-valued parameters

Declare a table type and an input `READONLY` parameter on SQL Server:

```sql
CREATE TYPE dbo.ItemBatch AS TABLE (id int, label nvarchar(100));
GO
CREATE PROCEDURE dbo.ProcessItems @items dbo.ItemBatch READONLY
AS SELECT id, label FROM @items;
```

Pass one explicit value to synchronous `execute()`; ordinary nested lists/tuples are **not**
implicitly treated as TVPs:

```python
from mssql_python import TableValuedParameter, SQL_INTEGER, SQL_WVARCHAR

items = TableValuedParameter(
    type_name="dbo.ItemBatch",
    columns=[("id", SQL_INTEGER), ("label", SQL_WVARCHAR, 100)],
    rows=[(1, "Keyboard"), (2, None)],
)
cursor.execute("EXEC dbo.ProcessItems ?", items)
```

Column tuples are `(name, sql_type[, size_or_precision[, scale]])`. Use the
driver's integer `SQL_*` constants. Columns bind **positionally**; names are
diagnostic labels, not a schema lookup. Character and binary columns require a
size; `0` means MAX for variable-length types. Decimal columns require both
precision and scale, e.g. `("amount", SQL_DECIMAL, 20, 6)`. Precision is 1–38;
scale is 0–precision. Temporal scale defaults to 7 (0–7 supported).
Sizes for Unicode columns are UTF-16 code units; binary sizes are bytes.
Rows must contain one cell per column. Supported cells include integers, floats,
bools, `Decimal`, strings, bytes/bytearray, date/time/datetime, UUID and `None`.

Use an unquoted `schema.Type` or `type_name="ItemBatch", schema="dbo"` (default
schema: `dbo`); SQL quoting/bracket syntax and database-qualified names are not
parsed. The constructor does not consume rows. `rows=None` is invalid: use `[]`
for an empty table; individual cells may be `None`.

With the default **msodbcsql18** sync provider, `rows` can also be a synchronous
iterator/generator. It is pulled during `execute()`, with one row of additional
driver-side binding storage regardless of total input length. A large cell still
occupies memory for that cell. This is one SQL execution, **not** `executemany()`;
multiple TVPs, scalar parameters and named parameters can be combined. The
native row-count descriptor permits up to 2,147,483,647 rows. Materialized sources
can be reused; iterators are one-shot and may be partially consumed on failure.
Iterator exceptions, including `KeyboardInterrupt`, cancel/reset the statement
before releasing its buffers. `executemany()` and `setinputsizes()` overrides
for statements containing TVPs are not supported. The `mssql-odbc` provider does
not currently support this ODBC TVP path.

### Native JSON columns in synchronous TVPs

Declare a JSON column with `SQL_JSON` and pass `Json(...)` snapshots or `None`
for its cells. The server table type must already exist, for example
`CREATE TYPE dbo.DocumentBatch AS TABLE (id int, doc json)`:

```python
from mssql_python import Json, TableValuedParameter, SQL_INTEGER, SQL_JSON

documents = TableValuedParameter(
    "dbo.DocumentBatch",
    [("id", SQL_INTEGER), ("doc", SQL_JSON)],
    [(1, Json({"tags": ["new"], "optional": None})), (2, Json('{"ready":true}')), (3, None)],
)
cursor.execute("SELECT id, doc FROM ?", documents)
```

This uses **native JSON ODBC child-column binding**, not an NVARCHAR fallback.
It requires a JSON-TVP-capable `msodbcsql18` provider and a server with native JSON
support. The bundled released provider does not currently support this binding;
unsupported-driver errors retain their ODBC diagnostics. Successful scalar JSON
binding alone does not establish a provider's JSON TVP capability.

JSON size and scale must be omitted or zero. Bare dictionaries, lists and strings
are rejected for JSON cells: use `Json(...)` explicitly. `Json(dict/list)` is
serialized once at construction; `Json(str)` is already serialized and is not
parsed or serialized again. Only bare `None` represents SQL NULL. The server
validates serialized JSON, including the object/array root requirement.

The existing lazy-row and large-cell streaming rules apply. Caller rows and
snapshots are not modified. Native JSON results use the existing execution-scoped
`cursor.json_output` policy (text by default, objects opt-in) and converter
precedence. For the separate async path and its runtime requirements, see
[Async JSON objects and public TVPs](#async-json-objects-and-public-tvps-source-runtime-preview).
`callproc()` TVP parameters are not supported; invoke procedures with
`execute("EXEC ...", documents)` instead.

## Cancelling a synchronous query

`cursor.cancel()` requests cancellation of that cursor's active synchronous
`execute`, `executemany`, `fetchone`, `fetchmany`, `fetchall`, or `nextset` operation.
It also covers row iteration and `fetchval`. Call it from a different Python
thread while the worker is blocked in the driver. On cancellation the worker
raises `OperationalError` with `driver_error == "Operation canceled"`, unless
a more specific driver or application error has already occurred.

An idle or already-completed call is a no-op and preserves unread results.
Calling it on a closed cursor or connection raises `ProgrammingError`.
Cancellation is best effort: the driver/server may finish work before processing
the request, and there is no fixed time bound. Once a request is accepted, the
current result is abandoned even if server work completed. The request returns
before the worker necessarily finishes; **wait for the worker before reusing or
closing the cursor or connection**. A stale request never targets a later
operation. Repeated requests for the same operation are harmless.

Cancellation does not roll back a transaction or undo completed statements.
After the worker finishes, a new execute is supported; resolve any outstanding
transaction explicitly with `commit()` or `rollback()`. Failed cancellation or
recovery retires the connection rather than returning uncertain state to the pool.
Competing operations, cursor/connection close, commit, rollback, and cursor
creation on the same connection raise `ProgrammingError` while work is active.
This is a narrow cross-thread cancellation exception, not general thread safety;
other connection settings must not be changed concurrently.

`cancel()` does not cancel Rust/TDS async queries or bulk copy. An active bulk
copy, catalog, scroll, or Arrow batch operation raises `NotSupportedError`;
use the existing Arrow reader's `close()` for reader shutdown. A provider without
`SQLCancel` also raises `NotSupportedError`. Set a query timeout **before** starting
work as a separate fallback; changing a timeout or killing a Python thread is not
a supported way to cancel an already-running query.

## Still have questions?
 
Check out our [FAQ](https://github.com/microsoft/mssql-python/wiki/Frequently-Asked-Questions). Still not answered? Create an [issue](https://github.com/microsoft/mssql-python/issues/new/choose) to ask a question.
 
## Contributing
 
This project welcomes contributions and suggestions.  Most contributions require you to agree to a
Contributor License Agreement (CLA) declaring that you have the right to, and actually do, grant us
the rights to use your contribution. For details, visit https://cla.opensource.microsoft.com.
 
When you submit a pull request, a CLA bot will automatically determine whether you need to provide
a CLA and decorate the PR appropriately (e.g., status check, comment). Simply follow the instructions
provided by the bot. You will only need to do this once across all repos using our CLA.
 
This project has adopted the [Microsoft Open Source Code of Conduct](https://opensource.microsoft.com/codeofconduct/).
For more information see the [Code of Conduct FAQ](https://opensource.microsoft.com/codeofconduct/faq/) or
contact [opencode@microsoft.com](mailto:opencode@microsoft.com) with any additional questions or comments.

### Performance profiling (internal)

The driver ships with an optional, compile-time-gated profiler that times both the
Python and native (C++) layers of a query. The **native (C++) instrumentation is off
by default and compiled out of released wheels**; the thin Python-layer markers
(`perf_timer.py` and the `perf_phase(...)` calls) do ship, but are a no-op unless
profiling is explicitly enabled. It is intended for contributors diagnosing where time
goes on the execute/fetch paths. See [`profiler/README.md`](profiler/README.md) for how
to build with profiling enabled and run it.

## License
The mssql-python driver for SQL Server is licensed under the MIT license, except the dynamic-link libraries (DLLs) in the [libs](https://github.com/microsoft/mssql-python/tree/main/mssql_python_odbc/libs) folder 
that are licensed under MICROSOFT SOFTWARE LICENSE TERMS.
 
Please review the [LICENSE](LICENSE) file for more details.
 
## Trademarks
 
This project may contain trademarks or logos for projects, products, or services. Authorized use of Microsoft 
trademarks or logos is subject to and must follow 
[Microsoft's Trademark & Brand Guidelines](https://www.microsoft.com/en-us/legal/intellectualproperty/trademarks/usage/general).
Use of Microsoft trademarks or logos in modified versions of this project must not cause confusion or imply Microsoft sponsorship.
Any use of third-party trademarks or logos are subject to those third-party's policies.
