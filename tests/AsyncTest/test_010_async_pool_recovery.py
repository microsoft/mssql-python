"""Transparent session recovery for connections borrowed from ``_AsyncPool``.

Live cases break a borrowed session with ``KILL`` from a separate admin session,
the standard way to exercise ODBC connection resiliency, and need a login that
may KILL sessions, read ``sys.dm_exec_connections`` and manage a temporary login
and logon trigger. They skip unless the native runtime exposes pooled recovery.
"""

import asyncio
import time
from contextlib import contextmanager, suppress
from uuid import uuid4

import pytest

from mssql_python import Error, InterfaceError, connect
from mssql_python.async_query import _AsyncConnection  # pyright: ignore[reportPrivateUsage]
from mssql_python.async_query import _AsyncPool  # pyright: ignore[reportPrivateUsage]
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
    params = _ConnectionStringParser()._parse(connection_string)
    for key, value in options.items():
        canonical = _ConnectionStringParser.normalize_key(key) or key.lower()
        params = {
            name: kept
            for name, kept in params.items()
            if (_ConnectionStringParser.normalize_key(name) or name.lower()) != canonical
        }
        params[key.lower()] = str(value)
    return _ConnectionStringBuilder(params).build()


def _pool(**overrides):
    settings = dict(acquire_timeout=15, cleanup_timeout=10, shutdown_timeout=10, max_size=1)
    settings.update(overrides)
    return _AsyncPool(**settings)


async def _scalar(connection, operation, use_prepare=False):
    cursor = connection.cursor()
    try:
        await cursor.execute(operation, use_prepare=use_prepare)
        return (await cursor.fetchone())[0]
    finally:
        await cursor.close()


async def _identity(connection):
    try:
        return await _scalar(connection, SESSION_IDENTITY)
    except Error as error:
        if "permission" in str(error).lower():
            await connection.close()
            pytest.skip("requires VIEW SERVER STATE to read sys.dm_exec_connections")
        raise


def _spid(identity):
    return int(identity.split(":")[0])


@pytest.fixture
def recovery_string(async_connection_string):
    return _with_options(async_connection_string, ConnectRetryCount="3", ConnectRetryInterval="1")


@pytest.fixture
def admin(async_connection_string):
    connection = connect(async_connection_string, autocommit=True)
    try:
        yield connection
    finally:
        connection.close()


def _admin_execute(admin, operation):
    cursor = admin.cursor()
    try:
        cursor.execute(operation)
    finally:
        cursor.close()


def _kill(admin, identity):
    try:
        _admin_execute(admin, f"KILL {_spid(identity)}")
    except Error as error:
        if "permission" in str(error).lower():
            pytest.skip("requires permission to KILL sessions")
        raise


async def _let_client_observe_close():
    await asyncio.sleep(1.5)


@contextmanager
def _temporary_login(admin, connection_string):
    """A dedicated SQL login whose later logins the test can block or slow down."""
    name = "pool_recovery_" + uuid4().hex[:12]
    password = "Pr!" + uuid4().hex
    try:
        _admin_execute(
            admin, f"CREATE LOGIN [{name}] WITH PASSWORD = '{password}', CHECK_POLICY = OFF"
        )
        _admin_execute(admin, f"GRANT VIEW SERVER STATE TO [{name}]")
    except Error as error:
        pytest.skip(f"requires permission to create logins: {error}")
    try:
        yield name, _with_options(connection_string, UID=name, PWD=password)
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
    pool = _pool(acquire_timeout=1, cleanup_timeout=1, shutdown_timeout=1)
    try:
        with pytest.raises((InterfaceError, ValueError)):
            await _AsyncConnection.connect(
                "Server=pool-validation.invalid;UID=user;PWD=secret;" + option, pool=pool
            )
    finally:
        await pool.aclose()


async def test_killed_borrowed_session_recovers_on_the_same_lease(recovery_string, admin):
    pool = _pool()
    try:
        connection = await _AsyncConnection.connect(recovery_string, autocommit=True, pool=pool)
        old = await _identity(connection)
        cursor = connection.cursor()
        await cursor.execute("SELECT 41 + ?", 1, use_prepare=True)
        assert (await cursor.fetchone())[0] == 42
        _kill(admin, old)
        await _let_client_observe_close()
        # The prepared handle died with the killed session and is prepared again.
        await cursor.execute("SELECT 41 + ?", 1, use_prepare=True)
        assert (await cursor.fetchone())[0] == 42
        await cursor.close()
        new = await _identity(connection)
        # SQL Server may reuse a freed SPID; the physical connection is always new.
        assert new != old
        await connection.close()

        # max_size=1: the recovered session returned to the pool and is reused.
        reused = await _AsyncConnection.connect(recovery_string, autocommit=True, pool=pool)
        assert await _identity(reused) == new
        await reused.close()
    finally:
        await pool.aclose()


async def test_return_after_recovery_still_rolls_back(recovery_string, admin):
    pool = _pool()
    table = "##pool_recovery_" + uuid4().hex
    _admin_execute(admin, f"CREATE TABLE {table}(n int)")
    try:
        connection = await _AsyncConnection.connect(recovery_string, autocommit=False, pool=pool)
        identity = await _identity(connection)
        await connection.commit()
        _kill(admin, identity)
        await _let_client_observe_close()
        cursor = connection.cursor()
        await cursor.execute(f"INSERT INTO {table} VALUES (1)", use_prepare=False)
        await cursor.close()
        recovered = await _identity(connection)
        assert recovered != identity
        await connection.close()

        reused = await _AsyncConnection.connect(recovery_string, autocommit=True, pool=pool)
        assert await _identity(reused) == recovered
        assert await _scalar(reused, "SELECT @@TRANCOUNT") == 0
        await reused.close()
        cursor = admin.cursor()
        cursor.execute(f"SELECT COUNT(*) FROM {table}")
        assert cursor.fetchone()[0] == 0
        cursor.close()
    finally:
        await pool.aclose()
        _admin_execute(admin, f"DROP TABLE {table}")


async def test_session_lost_mid_execute_is_not_replayed(recovery_string, admin):
    pool = _pool()
    table = "##pool_recovery_" + uuid4().hex
    _admin_execute(admin, f"CREATE TABLE {table}(n int)")
    try:
        connection = await _AsyncConnection.connect(recovery_string, autocommit=True, pool=pool)
        identity = await _identity(connection)
        cursor = connection.cursor()
        pending = asyncio.ensure_future(
            cursor.execute(
                f"INSERT INTO {table} VALUES (1); WAITFOR DELAY '00:00:10'", use_prepare=False
            )
        )
        await asyncio.sleep(1)
        _kill(admin, identity)
        with pytest.raises(Error):
            await asyncio.wait_for(pending, 10)
        with pytest.raises(InterfaceError):
            connection.cursor()
        await connection.close()

        replacement = await asyncio.wait_for(
            _AsyncConnection.connect(recovery_string, autocommit=True, pool=pool), 10
        )
        assert await _identity(replacement) != identity
        await replacement.close()
        cursor = admin.cursor()
        cursor.execute(f"SELECT COUNT(*) FROM {table}")
        assert cursor.fetchone()[0] == 1
        cursor.close()
    finally:
        await pool.aclose()
        _admin_execute(admin, f"DROP TABLE {table}")


async def test_open_transaction_is_not_recovered(recovery_string, admin):
    pool = _pool()
    try:
        connection = await _AsyncConnection.connect(recovery_string, autocommit=False, pool=pool)
        identity = await _identity(connection)
        _kill(admin, identity)
        await _let_client_observe_close()
        with pytest.raises(Error):
            await _scalar(connection, "SELECT 1")
        with pytest.raises(InterfaceError):
            connection.cursor()
        await connection.close()
        replacement = await asyncio.wait_for(
            _AsyncConnection.connect(recovery_string, autocommit=True, pool=pool), 10
        )
        assert await _identity(replacement) != identity
        await replacement.close()
    finally:
        await pool.aclose()


async def test_zero_retry_count_disables_recovery(async_connection_string, admin):
    pool = _pool()
    disabled = _with_options(async_connection_string, ConnectRetryCount="0")
    try:
        connection = await _AsyncConnection.connect(disabled, autocommit=True, pool=pool)
        identity = await _identity(connection)
        _kill(admin, identity)
        await _let_client_observe_close()
        with pytest.raises(Error):
            await _scalar(connection, "SELECT 1")
        with pytest.raises(InterfaceError):
            connection.cursor()
        await connection.close()
    finally:
        await pool.aclose()


async def test_failed_recovery_discards_and_releases_capacity(recovery_string, admin):
    with _temporary_login(admin, recovery_string) as (name, login_string):
        pool = _pool()
        try:
            connection = await _AsyncConnection.connect(login_string, autocommit=True, pool=pool)
            identity = await _identity(connection)
            _admin_execute(admin, f"ALTER LOGIN [{name}] DISABLE")
            _kill(admin, identity)
            await _let_client_observe_close()
            with pytest.raises(Error):
                await _scalar(connection, "SELECT 1")
            with pytest.raises(InterfaceError):
                connection.cursor()
            await connection.close()
            _admin_execute(admin, f"ALTER LOGIN [{name}] ENABLE")

            # max_size=1: the failed lease was discarded and its slot released.
            replacement = await asyncio.wait_for(
                _AsyncConnection.connect(login_string, autocommit=True, pool=pool), 10
            )
            assert await _identity(replacement) != identity
            await replacement.close()
        finally:
            await pool.aclose()


async def test_cancelled_recovery_preserves_cancelled_error(recovery_string, admin):
    with _temporary_login(admin, recovery_string) as (name, login_string):
        pool = _pool()
        try:
            connection = await _AsyncConnection.connect(login_string, autocommit=True, pool=pool)
            identity = await _identity(connection)
            _slow_later_logins(admin, name, 8)
            _kill(admin, identity)
            await _let_client_observe_close()
            cursor = connection.cursor()
            pending = asyncio.ensure_future(cursor.execute("SELECT 1", use_prepare=False))
            await asyncio.sleep(1)
            assert not pending.done()
            started = time.monotonic()
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
            await asyncio.wait_for(connection.close(), 10)
            assert time.monotonic() - started < 5
            _admin_execute(admin, f"DROP TRIGGER [{name}] ON ALL SERVER")

            replacement = await asyncio.wait_for(
                _AsyncConnection.connect(login_string, autocommit=True, pool=pool), 10
            )
            assert await _scalar(replacement, "SELECT 1") == 1
            await replacement.close()
        finally:
            await pool.aclose()


@pytest.mark.parametrize("autocommit", (True, False))
async def test_recovery_and_execution_share_the_query_timeout(recovery_string, admin, autocommit):
    with _temporary_login(admin, recovery_string) as (name, login_string):
        pool = _pool()
        try:
            connection = await _AsyncConnection.connect(
                login_string, autocommit=autocommit, pool=pool
            )
            identity = await _identity(connection)
            if not autocommit:
                await connection.commit()
            _slow_later_logins(admin, name, 8)
            _kill(admin, identity)
            await _let_client_observe_close()
            connection.timeout = 2
            started = time.monotonic()
            with pytest.raises(Error):
                await _scalar(connection, "SELECT 1")
            assert time.monotonic() - started < 4
            with pytest.raises(InterfaceError):
                connection.cursor()
            await asyncio.wait_for(connection.close(), 10)
        finally:
            await pool.aclose()


async def test_implicit_begin_recovery_consumes_the_statement_timeout(recovery_string, admin):
    with _temporary_login(admin, recovery_string) as (name, login_string):
        pool = _pool()
        try:
            connection = await _AsyncConnection.connect(login_string, autocommit=False, pool=pool)
            identity = await _identity(connection)
            await connection.commit()
            _slow_later_logins(admin, name, 2)
            _kill(admin, identity)
            await _let_client_observe_close()
            connection.timeout = 4
            cursor = connection.cursor()
            started = time.monotonic()
            # Recovery during the implicit BEGIN leaves under two seconds for the statement.
            with pytest.raises(Error, match="(?i)timeout"):
                await cursor.execute("WAITFOR DELAY '00:00:03'", use_prepare=False)
            assert time.monotonic() - started < 5.5
            await cursor.close()
            await asyncio.wait_for(connection.close(), 10)
        finally:
            await pool.aclose()


async def test_retry_settings_partition_physical_reuse(async_connection_string):
    pool = _pool()
    try:
        identities = []
        for count in ("1", "2", "1"):
            connection = await _AsyncConnection.connect(
                _with_options(async_connection_string, ConnectRetryCount=count),
                autocommit=True,
                pool=pool,
            )
            identities.append(await _identity(connection))
            await connection.close()
        assert identities[0] != identities[1]
        assert identities[0] == identities[2]
    finally:
        await pool.aclose()
