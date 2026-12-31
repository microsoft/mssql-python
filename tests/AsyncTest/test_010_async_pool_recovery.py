"""Transparent session recovery for SQL password connections borrowed from ``_AsyncPool``.

Pooled Entra and ``token_provider`` connections are not recovered; their
ConnectRetryCount handling is covered in test_008_async_entra_fedauth.py.

Live cases break a borrowed session with ``KILL`` from a separate admin session,
the standard way to exercise ODBC connection resiliency. They check the login's
server permissions before borrowing anything and skip when it cannot KILL
sessions or read ``sys.dm_exec_connections``; the cases that block or slow later
logins also need CONTROL SERVER for a temporary login and logon trigger, which
they always remove. Everything skips unless the native runtime exposes pooled
recovery.
"""

import asyncio
import time
from contextlib import asynccontextmanager, contextmanager, suppress
from uuid import uuid4

import pytest
from conftest import _MaskedConnectionString, is_azure_sql_connection

from mssql_python import DatabaseError, Error, InterfaceError, OperationalError, connect
from mssql_python.async_query import _AsyncConnection  # pyright: ignore[reportPrivateUsage]
from mssql_python.async_query import _AsyncPool  # pyright: ignore[reportPrivateUsage]
from mssql_python.async_query._connection_context import build_async_connection_context
from mssql_python.async_query._native import load_py_core
from mssql_python.connection_string_builder import _ConnectionStringBuilder
from mssql_python.connection_string_parser import _ConnectionStringParser


def _native_pool_recovers():
    try:
        py_core = load_py_core()
    except ImportError:
        return False
    version = getattr(py_core, "_ASYNC_POOL_RECOVERY_VERSION", None)
    return hasattr(py_core, "_AsyncPool") and type(version) is int and version >= 1


# PR validation runs the latest native nightly; the committed runtime pin predates
# pooled recovery, so these skip until the dependency pin moves forward.
pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.skipif(
        not _native_pool_recovers(),
        reason="installed mssql-python-rs predates pooled session recovery",
    ),
]

SESSION_IDENTITY = (
    "SELECT CONCAT(@@SPID, ':', CONVERT(nvarchar(36), connection_id)) "
    "FROM sys.dm_exec_connections WHERE session_id = @@SPID AND parent_connection_id IS NULL"
)


def _with_options(connection_string, **options):
    # build() sorts keys, so collapse aliases first-wins (as connect() does) before
    # serializing; otherwise a later Address or TLS alias could become the first.
    params = _ConnectionStringParser._normalize_params(
        _ConnectionStringParser()._parse(connection_string), warn_rejected=False
    )
    for key, value in options.items():
        canonical = _ConnectionStringParser.normalize_key(key)
        assert canonical, f"unknown connection option {key!r}"
        params[canonical] = str(value)
    # Keep conftest's masking: pytest prints fixture values such as recovery_string
    # with repr() in failure headers.
    return _MaskedConnectionString(_ConnectionStringBuilder(params).build())


@asynccontextmanager
async def _borrowing(**overrides):
    """A pool whose borrowed connections are closed before shutdown.

    Closing first keeps a skip or failure inside the test from turning into a
    shutdown timeout while the pool waits for a lease nobody will return.
    """
    settings = dict(acquire_timeout=15, cleanup_timeout=10, shutdown_timeout=10, max_size=1)
    settings.update(overrides)
    pool = _AsyncPool(**settings)
    borrowed = []

    async def borrow(connection_string, **options):
        connection = await _AsyncConnection.connect(connection_string, pool=pool, **options)
        borrowed.append(connection)
        return connection

    try:
        yield borrow
    finally:
        for connection in borrowed:
            if not connection.closed:
                with suppress(Exception):
                    await asyncio.wait_for(connection.close(), 10)
        await pool.aclose()


async def _scalar(connection, operation, use_prepare=False):
    cursor = connection.cursor()
    try:
        await cursor.execute(operation, use_prepare=use_prepare)
        return (await cursor.fetchone())[0]
    finally:
        await cursor.close()


async def _identity(connection):
    return await _scalar(connection, SESSION_IDENTITY)


def _spid(identity):
    return int(identity.split(":")[0])


@pytest.fixture
def recovery_string(async_connection_string):
    return _with_options(async_connection_string, ConnectRetryCount="3", ConnectRetryInterval="1")


def _admin_execute(admin, operation):
    cursor = admin.cursor()
    try:
        cursor.execute(operation)
    finally:
        cursor.close()


def _admin_scalar(admin, operation, *parameters):
    cursor = admin.cursor()
    try:
        cursor.execute(operation, *parameters)
        return cursor.fetchone()[0]
    finally:
        cursor.close()


def _has_server_permission(admin, permission):
    return _admin_scalar(admin, f"SELECT HAS_PERMS_BY_NAME(NULL, NULL, '{permission}')") == 1


@pytest.fixture
def admin(async_connection_string):
    """A second session for KILL, checked before any pooled connection exists.

    Server-level statements run from master; a test database may not grant
    them, and a temporary login has no user there.
    """
    if is_azure_sql_connection(async_connection_string):
        # master is a separate logical database there: its sessions cannot KILL
        # user-database sessions, and CREATE LOGIN rejects CHECK_POLICY.
        pytest.skip("Azure SQL Database: master cannot KILL user-database sessions")
    connection = connect(_with_options(async_connection_string, Database="master"), autocommit=True)
    try:
        if not _has_server_permission(connection, "ALTER ANY CONNECTION"):
            pytest.skip("requires ALTER ANY CONNECTION to KILL sessions")
        try:
            _admin_scalar(connection, SESSION_IDENTITY)
        except Error as error:
            pytest.skip(f"requires permission to read sys.dm_exec_connections: {error}")
        yield connection
    finally:
        connection.close()


@pytest.fixture
def login_admin(admin):
    """An admin session that may also manage a temporary login and logon trigger."""
    if not _has_server_permission(admin, "CONTROL SERVER"):
        pytest.skip("requires CONTROL SERVER to manage a temporary login and logon trigger")
    return admin


def _kill(admin, identity):
    _admin_execute(admin, f"KILL {_spid(identity)}")


SERVER_DROP_TIMEOUT = 10
# py-core exposes no client-side liveness signal. Its pre-send check polls the
# socket, so once the server has dropped the connection, allow the FIN/RST a
# moment to reach the client before the next statement.
CLIENT_CLOSE_SETTLE = 0.5


async def _let_client_observe_close(admin, identity):
    """Wait until the server no longer lists the killed connection, then settle.

    KILL can return before the server has torn the connection down. Matching the
    connection_id as well as the SPID keeps a reused SPID from looking alive.
    """
    spid, connection_id = identity.split(":")
    deadline = time.monotonic() + SERVER_DROP_TIMEOUT
    while _admin_scalar(
        admin,
        "SELECT COUNT(*) FROM sys.dm_exec_connections WHERE session_id = ? AND connection_id = ?",
        int(spid),
        connection_id,
    ):
        if time.monotonic() >= deadline:
            pytest.fail(
                f"the server still lists killed session {spid} after {SERVER_DROP_TIMEOUT}s"
            )
        await asyncio.sleep(0.05)
    await asyncio.sleep(CLIENT_CLOSE_SETTLE)


@contextmanager
def _close_timing_note():
    """Point a failure of the first statement after a KILL at close observation timing."""
    try:
        yield
    except BaseException as error:
        # add_note is Python 3.11+; on 3.10 the original failure is re-raised as is.
        if hasattr(error, "add_note"):
            error.add_note(
                "The server had dropped the killed session; if the client had not yet seen "
                "the close, this statement went out on the dead socket, counted as possibly "
                f"sent and was not recovered. CLIENT_CLOSE_SETTLE ({CLIENT_CLOSE_SETTLE}s) "
                "may be too short for this environment."
            )
        raise


@contextmanager
def _temporary_login(admin, connection_string):
    """A dedicated SQL login whose later logins the test can block or slow down."""
    name = "pool_recovery_" + uuid4().hex[:12]
    password = "Pr!" + uuid4().hex
    try:
        _admin_execute(
            admin, f"CREATE LOGIN [{name}] WITH PASSWORD = '{password}', CHECK_POLICY = OFF"
        )
    except Error as error:
        pytest.skip(f"requires permission to create logins: {error}")
    try:
        try:
            # Implies VIEW SERVER PERFORMANCE STATE on SQL Server 2022 and later.
            _admin_execute(admin, f"GRANT VIEW SERVER STATE TO [{name}]")
        except Error as error:
            pytest.skip(f"requires permission to grant VIEW SERVER STATE: {error}")
        # The login has a user only in master, whatever database the suite targets.
        yield name, _with_options(connection_string, Database="master", UID=name, PWD=password)
    finally:
        _admin_execute(
            admin,
            f"IF EXISTS (SELECT 1 FROM sys.server_triggers WHERE name = '{name}') "
            f"DROP TRIGGER [{name}] ON ALL SERVER",
        )
        # A slowed login can still be completing; end its sessions until the drop succeeds.
        for attempt in range(40):
            cursor = admin.cursor()
            cursor.execute("SELECT session_id FROM sys.dm_exec_sessions WHERE login_name = ?", name)
            sessions = [row[0] for row in cursor.fetchall()]
            cursor.close()
            for session in sessions:
                with suppress(Error):
                    _admin_execute(admin, f"KILL {int(session)}")
            try:
                _admin_execute(admin, f"DROP LOGIN [{name}]")
                break
            except Error:
                if attempt == 39:
                    raise
                time.sleep(0.5)


def _slow_later_logins(admin, name, seconds):
    _admin_execute(
        admin,
        f"CREATE TRIGGER [{name}] ON ALL SERVER FOR LOGON AS "
        f"IF ORIGINAL_LOGIN() = N'{name}' WAITFOR DELAY '00:00:{seconds:02d}'",
    )


@contextmanager
def _global_table(admin):
    table = "##pool_recovery_" + uuid4().hex
    _admin_execute(admin, f"CREATE TABLE {table}(n int)")
    try:
        yield table
    finally:
        _admin_execute(admin, f"DROP TABLE {table}")


class _RefuseGrants:
    """An admin session whose GRANT statements fail, as for a database-scoped admin."""

    def __init__(self, admin):
        self._admin = admin

    def cursor(self):
        cursor = self._admin.cursor()
        admin_execute = cursor.execute

        def execute(operation, *parameters):
            if operation.startswith("GRANT "):
                raise Error("Injected GRANT refusal", "Injected GRANT refusal")
            return admin_execute(operation, *parameters)

        cursor.execute = execute
        return cursor


def _temporary_logins(admin):
    cursor = admin.cursor()
    try:
        cursor.execute(
            "SELECT name FROM sys.server_principals WHERE name LIKE 'pool[_]recovery[_]%'"
        )
        return {row[0] for row in cursor.fetchall()}
    finally:
        cursor.close()


async def test_refused_login_setup_skips_without_leaving_the_login(recovery_string, login_admin):
    before = _temporary_logins(login_admin)
    with pytest.raises(pytest.skip.Exception, match="VIEW SERVER STATE"):
        with _temporary_login(_RefuseGrants(login_admin), recovery_string):
            pytest.fail("setup continued after its GRANT was refused")
    assert _temporary_logins(login_admin) == before


async def test_added_options_keep_first_alias_precedence():
    original = (
        "Server=primary.example.invalid;Address=other.invalid;UID=user;PWD=secret;"
        "TrustServerCertificate=yes;"  # DevSkim: ignore DS114352 - parse-only fixture
        "Trust_Server_Certificate=no"
    )
    combined = _with_options(original, ConnectRetryCount="3", ConnectRetryInterval="1")
    # The borrower resolves the string for py-core; the admin session through connect().
    borrower = build_async_connection_context(combined, 0)
    admin = _ConnectionStringParser._normalize_params(
        _ConnectionStringParser()._parse(combined), warn_rejected=False
    )
    assert (borrower["server"], borrower["trust_server_certificate"]) == (
        "primary.example.invalid",
        "yes",
    )
    assert (admin["Server"], admin["TrustServerCertificate"]) == ("primary.example.invalid", "yes")
    assert (admin["ConnectRetryCount"], admin["ConnectRetryInterval"]) == ("3", "1")


async def test_rebuilt_connection_strings_keep_the_password_masked(request):
    token = uuid4().hex
    # A braced value with a semicolon, so a sanitizer splitting at ';' would leak the token.
    secret = "masked;" + token
    escaped = "{" + secret + "}"
    original = _MaskedConnectionString(f"Server=db.example.invalid;UID=user;PWD={escaped}")
    rebuilt = _with_options(original, ConnectRetryCount="3", ConnectRetryInterval="1")
    hidden = token not in repr(rebuilt)
    assert hidden, "_with_options exposed the password through repr()"
    assert f"PWD={escaped}" in str(rebuilt)
    assert _ConnectionStringParser()._parse(rebuilt)["pwd"] == secret
    assert build_async_connection_context(rebuilt, 0)["password"] == secret

    # Fetched here rather than as an argument, so a failure cannot print the real string.
    fixture = request.getfixturevalue("recovery_string")
    masked = isinstance(fixture, _MaskedConnectionString)
    assert masked, "recovery_string lost the conftest masking wrapper"


@pytest.mark.parametrize(
    "option",
    (
        "ConnectRetryCount=256",
        "ConnectRetryCount=-1",
        "ConnectRetryCount=one",
        "ConnectRetryInterval=0",
        "ConnectRetryInterval=61",
    ),
)
async def test_pool_rejects_invalid_recovery_settings_before_io(option):
    async with _borrowing(acquire_timeout=1, cleanup_timeout=1, shutdown_timeout=1) as borrow:
        # Parsed and rejected in Python, like a direct connection's options.
        with pytest.raises(ValueError, match="(?i)connectretry"):
            await borrow("Server=pool-validation.invalid;UID=user;PWD=secret;" + option)


async def test_killed_borrowed_session_recovers_on_the_same_lease(recovery_string, admin):
    async with _borrowing() as borrow:
        connection = await borrow(recovery_string, autocommit=True)
        old = await _identity(connection)
        cursor = connection.cursor()
        await cursor.execute("SELECT 41 + ?", 1, use_prepare=True)
        assert (await cursor.fetchone())[0] == 42
        _kill(admin, old)
        await _let_client_observe_close(admin, old)
        # The prepared handle died with the killed session and is prepared again.
        with _close_timing_note():
            await cursor.execute("SELECT 41 + ?", 1, use_prepare=True)
        assert (await cursor.fetchone())[0] == 42
        await cursor.close()
        new = await _identity(connection)
        # SQL Server may reuse a freed SPID; the physical connection is always new.
        assert new != old
        await connection.close()

        # max_size=1: the recovered session returned to the pool and is reused.
        reused = await borrow(recovery_string, autocommit=True)
        assert await _identity(reused) == new
        await reused.close()


async def test_default_retry_settings_recover_a_killed_session(async_connection_string, admin):
    # Neither option: the default count (1) and interval (10 s) apply.
    params = _ConnectionStringParser()._parse(async_connection_string)
    if any(
        (_ConnectionStringParser.normalize_key(key) or "").startswith("ConnectRetry")
        for key in params
    ):
        pytest.skip("the configured connection string sets its own retry options")
    async with _borrowing() as borrow:
        connection = await borrow(async_connection_string, autocommit=True)
        old = await _identity(connection)
        _kill(admin, old)
        await _let_client_observe_close(admin, old)
        with _close_timing_note():
            assert await _scalar(connection, "SELECT 42") == 42
        new = await _identity(connection)
        assert new != old
        await connection.close()

        # max_size=1: the same lease recovered and returned to the pool.
        reused = await borrow(async_connection_string, autocommit=True)
        assert await _identity(reused) == new
        await reused.close()


async def test_cursor_timeout_is_fixed_when_the_cursor_is_created(async_connection_string):
    async with _borrowing() as borrow:
        connection = await borrow(async_connection_string, autocommit=True)
        cursor = connection.cursor()
        connection.timeout = 2
        assert cursor.timeout == 0
        with pytest.raises(AttributeError):
            cursor.timeout = 2
        assert connection.cursor().timeout == 2
        await connection.close()


async def test_return_after_recovery_still_rolls_back(recovery_string, admin):
    with _global_table(admin) as table:
        async with _borrowing() as borrow:
            connection = await borrow(recovery_string, autocommit=False)
            identity = await _identity(connection)
            await connection.commit()
            _kill(admin, identity)
            await _let_client_observe_close(admin, identity)
            cursor = connection.cursor()
            with _close_timing_note():
                await cursor.execute(f"INSERT INTO {table} VALUES (1)", use_prepare=False)
            await cursor.close()
            recovered = await _identity(connection)
            assert recovered != identity
            await connection.close()

            reused = await borrow(recovery_string, autocommit=True)
            assert await _identity(reused) == recovered
            assert await _scalar(reused, "SELECT @@TRANCOUNT") == 0
            await reused.close()
        assert _admin_scalar(admin, f"SELECT COUNT(*) FROM {table}") == 0


async def _wait_for_committed_row(admin, table, timeout=10):
    deadline = time.monotonic() + timeout
    # READPAST skips the uncommitted row instead of waiting on its lock.
    while _admin_scalar(admin, f"SELECT COUNT(*) FROM {table} WITH (READPAST)") != 1:
        assert time.monotonic() < deadline, "the INSERT did not commit before the deadline"
        await asyncio.sleep(0.05)


async def test_session_lost_mid_execute_is_not_replayed(recovery_string, admin):
    with _global_table(admin) as table:
        async with _borrowing() as borrow:
            connection = await borrow(recovery_string, autocommit=True)
            identity = await _identity(connection)
            cursor = connection.cursor()
            pending = asyncio.ensure_future(
                cursor.execute(
                    f"INSERT INTO {table} VALUES (1); WAITFOR DELAY '00:00:10'", use_prepare=False
                )
            )
            # KILL only once the INSERT has committed, so the final count tells
            # replay apart from a statement that never ran.
            try:
                await _wait_for_committed_row(admin, table)
            except BaseException:
                pending.cancel()
                with suppress(BaseException):
                    await pending
                raise
            _kill(admin, identity)
            with pytest.raises(Error):
                await asyncio.wait_for(pending, 10)
            with pytest.raises(InterfaceError):
                connection.cursor()
            await connection.close()

            replacement = await asyncio.wait_for(borrow(recovery_string, autocommit=True), 10)
            assert await _identity(replacement) != identity
            await replacement.close()
        assert _admin_scalar(admin, f"SELECT COUNT(*) FROM {table}") == 1


async def test_open_transaction_is_not_recovered(recovery_string, admin):
    async with _borrowing() as borrow:
        connection = await borrow(recovery_string, autocommit=False)
        identity = await _identity(connection)
        _kill(admin, identity)
        await _let_client_observe_close(admin, identity)
        cursor = connection.cursor()
        # Recovery is configured, so the refusal comes from the open transaction.
        with (
            _close_timing_note(),
            pytest.raises(
                OperationalError,
                match="Connection is dead and session state does not allow recovery",
            ),
        ):
            await cursor.execute("SELECT 1", use_prepare=False)
        with pytest.raises(InterfaceError):
            connection.cursor()
        await connection.close()
        replacement = await asyncio.wait_for(borrow(recovery_string, autocommit=True), 10)
        assert await _identity(replacement) != identity
        await replacement.close()


async def test_zero_retry_count_disables_recovery(async_connection_string, admin):
    disabled = _with_options(async_connection_string, ConnectRetryCount="0")
    async with _borrowing() as borrow:
        connection = await borrow(disabled, autocommit=True)
        identity = await _identity(connection)
        _kill(admin, identity)
        await _let_client_observe_close(admin, identity)
        cursor = connection.cursor()
        # No reconnect is attempted: the statement reports the lost transport (EOF, or
        # a reset on platforms that surface one) instead of a recovery diagnostic.
        with pytest.raises(
            OperationalError,
            match="Connection closed by server while reading TDS packet|IO error: ",
        ):
            await cursor.execute("SELECT 1", use_prepare=False)
        with pytest.raises(InterfaceError):
            connection.cursor()
        await connection.close()


async def test_failed_recovery_discards_and_releases_capacity(recovery_string, login_admin):
    with _temporary_login(login_admin, recovery_string) as (name, login_string):
        async with _borrowing() as borrow:
            connection = await borrow(login_string, autocommit=True)
            identity = await _identity(connection)
            _admin_execute(login_admin, f"ALTER LOGIN [{name}] DISABLE")
            _kill(login_admin, identity)
            await _let_client_observe_close(login_admin, identity)
            cursor = connection.cursor()
            # The recovery login is rejected; a non-transient login error is not retried.
            with (
                _close_timing_note(),
                pytest.raises(DatabaseError, match="Login failed for user") as failure,
            ):
                await cursor.execute("SELECT 1", use_prepare=False)
            assert {error["number"] for error in failure.value.sql_errors} == {18470}
            with pytest.raises(InterfaceError):
                connection.cursor()
            await connection.close()
            _admin_execute(login_admin, f"ALTER LOGIN [{name}] ENABLE")

            # max_size=1: the failed lease was discarded and its slot released.
            replacement = await asyncio.wait_for(borrow(login_string, autocommit=True), 10)
            assert await _identity(replacement) != identity
            await replacement.close()


async def test_cancelled_recovery_preserves_cancelled_error(recovery_string, login_admin):
    with _temporary_login(login_admin, recovery_string) as (name, login_string):
        async with _borrowing() as borrow:
            connection = await borrow(login_string, autocommit=True)
            identity = await _identity(connection)
            _slow_later_logins(login_admin, name, 8)
            _kill(login_admin, identity)
            await _let_client_observe_close(login_admin, identity)
            cursor = connection.cursor()
            pending = asyncio.ensure_future(cursor.execute("SELECT 1", use_prepare=False))
            await asyncio.sleep(1)
            with _close_timing_note():
                assert not pending.done(), "the statement finished instead of waiting on recovery"
            started = time.monotonic()
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
            await asyncio.wait_for(connection.close(), 10)
            assert time.monotonic() - started < 5
            _admin_execute(login_admin, f"DROP TRIGGER [{name}] ON ALL SERVER")

            replacement = await asyncio.wait_for(borrow(login_string, autocommit=True), 10)
            assert await _scalar(replacement, "SELECT 1") == 1
            await replacement.close()


@pytest.mark.parametrize("autocommit", (True, False))
async def test_recovery_counts_against_the_request_timeout(
    recovery_string, login_admin, autocommit
):
    with _temporary_login(login_admin, recovery_string) as (name, login_string):
        async with _borrowing() as borrow:
            connection = await borrow(login_string, autocommit=autocommit)
            identity = await _identity(connection)
            if not autocommit:
                await connection.commit()
            _slow_later_logins(login_admin, name, 8)
            _kill(login_admin, identity)
            await _let_client_observe_close(login_admin, identity)
            connection.timeout = 2
            cursor = connection.cursor()
            started = time.monotonic()
            # The first request after the KILL recovers: the statement itself, or the
            # implicit BEGIN without autocommit. Its timeout expires during the slowed
            # recovery login, so the diagnostic is a timeout rather than a login, I/O
            # or exhausted-retry failure.
            with (
                _close_timing_note(),
                pytest.raises(OperationalError, match="Timeout Error"),
            ):
                await cursor.execute("SELECT 1", use_prepare=False)
            assert time.monotonic() - started < 4
            with pytest.raises(InterfaceError):
                connection.cursor()
            await asyncio.wait_for(connection.close(), 10)


async def test_recovery_consumes_the_statement_timeout(recovery_string, login_admin):
    with _temporary_login(login_admin, recovery_string) as (name, login_string):
        async with _borrowing() as borrow:
            connection = await borrow(login_string, autocommit=True)
            identity = await _identity(connection)
            _slow_later_logins(login_admin, name, 2)
            _kill(login_admin, identity)
            await _let_client_observe_close(login_admin, identity)
            connection.timeout = 4
            cursor = connection.cursor()
            started = time.monotonic()
            # Recovery before the statement leaves under two seconds of its four second
            # timeout for the three second statement.
            with (
                _close_timing_note(),
                pytest.raises(OperationalError, match="Timeout Error"),
            ):
                await cursor.execute("WAITFOR DELAY '00:00:03'", use_prepare=False)
            assert time.monotonic() - started < 5.5
            await cursor.close()
            await asyncio.wait_for(connection.close(), 10)


async def test_recovery_during_implicit_begin_leaves_the_statement_its_own_timeout(
    recovery_string, login_admin
):
    with _temporary_login(login_admin, recovery_string) as (name, login_string):
        async with _borrowing() as borrow:
            connection = await borrow(login_string, autocommit=False)
            identity = await _identity(connection)
            await connection.commit()
            _slow_later_logins(login_admin, name, 2)
            _kill(login_admin, identity)
            await _let_client_observe_close(login_admin, identity)
            connection.timeout = 4
            cursor = connection.cursor()
            started = time.monotonic()
            # As on a direct connection, recovery is charged to the implicit BEGIN that
            # triggers it, not to the statement, so the three second statement still
            # has its full four seconds.
            with _close_timing_note():
                await cursor.execute("WAITFOR DELAY '00:00:03'; SELECT 1", use_prepare=False)
            assert (await cursor.fetchone())[0] == 1
            assert time.monotonic() - started >= 4.5
            await cursor.close()
            await connection.commit()
            await asyncio.wait_for(connection.close(), 10)


async def test_retry_settings_partition_physical_reuse(async_connection_string):
    async with _borrowing() as borrow:
        identities = []
        for count in ("1", "2", "1"):
            connection = await borrow(
                _with_options(async_connection_string, ConnectRetryCount=count), autocommit=True
            )
            try:
                identities.append(await _identity(connection))
            except Error as error:
                if "permission" in str(error).lower():
                    pytest.skip(f"requires permission to read sys.dm_exec_connections: {error}")
                raise
            await connection.close()
        assert identities[0] != identities[1]
        assert identities[0] == identities[2]
