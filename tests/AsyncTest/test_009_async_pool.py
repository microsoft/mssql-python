import asyncio
from contextlib import suppress
import gc
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from uuid import uuid4

import pytest

from mssql_python import InterfaceError, OperationalError
from mssql_python.async_query import _AsyncConnection  # pyright: ignore[reportPrivateUsage]
from mssql_python.async_query import _AsyncCursor  # pyright: ignore[reportPrivateUsage]
from mssql_python.async_query import _AsyncPool  # pyright: ignore[reportPrivateUsage]


class FakeNativePool:
    def __init__(self, **config):
        self.config = config
        self.enable = Mock()
        self.disable = Mock()
        self.aclose = AsyncMock()
        self.__aenter__ = AsyncMock(return_value=self)
        self.__aexit__ = AsyncMock(return_value=None)


@pytest.mark.asyncio
async def test_async_pool_wraps_native_configuration_and_lifecycle():
    backend = SimpleNamespace(_AsyncPool=FakeNativePool)
    with patch("mssql_python.async_query.async_pool.load_py_core", return_value=backend):
        pool = _AsyncPool(
            acquire_timeout=30,
            cleanup_timeout=5,
            shutdown_timeout=10,
            max_size=8,
            max_waiting=16,
            idle_timeout=60,
        )
        assert pool._native_pool.config == {
            "acquire_timeout": 30,
            "cleanup_timeout": 5,
            "shutdown_timeout": 10,
            "max_size": 8,
            "max_waiting": 16,
            "idle_timeout": 60,
        }

        pool.disable()
        pool.enable()
        async with pool as entered:
            assert entered is pool
        await pool.aclose()

        pool._native_pool.disable.assert_called_once_with()
        pool._native_pool.enable.assert_called_once_with()
        pool._native_pool.__aenter__.assert_awaited_once_with()
        pool._native_pool.__aexit__.assert_awaited_once()
        pool._native_pool.aclose.assert_awaited_once_with()


@pytest.mark.asyncio
async def test_async_pool_reports_native_feature_missing():
    with patch(
        "mssql_python.async_query.async_pool.load_py_core",
        return_value=SimpleNamespace(),
    ):
        with pytest.raises(ImportError, match="does not provide _AsyncPool"):
            _AsyncPool(acquire_timeout=30, cleanup_timeout=5, shutdown_timeout=10)


@pytest.mark.asyncio
async def test_pooled_connect_forwards_native_pool_and_remaining_deadline():
    native_connection = Mock()
    native_connect = AsyncMock(return_value=native_connection)
    backend = SimpleNamespace(PyAsyncConnection=SimpleNamespace(connect=native_connect))
    native_pool = FakeNativePool()
    pool = object.__new__(_AsyncPool)
    pool._native_pool = native_pool
    pool._acquire_timeout = 10.0

    with (
        patch(
            "mssql_python.async_query.async_connection.load_py_core",
            return_value=backend,
        ),
        patch(
            "mssql_python.async_query.async_connection._monotonic",
            side_effect=(100.0, 103.0, 104.0, 105.0),
        ),
    ):
        connection = await _AsyncConnection.connect(
            "Server=test-server.example.invalid;Database=example",
            pool=pool,
            isolation_level="SNAPSHOT",
        )

    assert connection._py_core_async_connection is native_connection
    native_connect.assert_awaited_once_with(
        {
            "server": "test-server.example.invalid",
            "database": "example",
            "application_name": "MSSQL-Python",
        },
        python_logger=None,
        autocommit=False,
        token_provider=None,
        pool=native_pool,
        acquire_timeout=7.0,
        isolation_level="SNAPSHOT",
    )


@pytest.mark.asyncio
async def test_python_preparation_consumes_the_acquisition_deadline():
    backend = SimpleNamespace(PyAsyncConnection=SimpleNamespace(connect=AsyncMock()))
    pool = object.__new__(_AsyncPool)
    pool._native_pool = FakeNativePool()
    pool._acquire_timeout = 10.0

    with (
        patch(
            "mssql_python.async_query.async_connection.load_py_core",
            return_value=backend,
        ),
        patch(
            "mssql_python.async_query.async_connection._monotonic",
            side_effect=(100.0, 111.0),
        ),
    ):
        with pytest.raises(OperationalError) as caught:
            await _AsyncConnection.connect("Server=test-server.example.invalid", pool=pool)

    assert caught.value.pool_reason == "AcquireTimeout"
    backend.PyAsyncConnection.connect.assert_not_called()


@pytest.mark.asyncio
async def test_outer_deadline_covers_native_connect_delivery():
    async def slow_connect(*args, **kwargs):
        await asyncio.sleep(60)

    backend = SimpleNamespace(
        PyAsyncConnection=SimpleNamespace(connect=Mock(side_effect=slow_connect))
    )
    with patch(
        "mssql_python.async_query.async_connection.load_py_core",
        return_value=backend,
    ):
        with pytest.raises(OperationalError) as caught:
            await _AsyncConnection.connect(
                "Server=test-server.example.invalid",
                acquire_timeout=0.01,
            )

    assert caught.value.pool_reason == "AcquireTimeout"


@pytest.mark.asyncio
async def test_synchronous_native_setup_consumes_the_acquisition_deadline():
    pending = asyncio.get_running_loop().create_future()
    backend = SimpleNamespace(PyAsyncConnection=SimpleNamespace(connect=Mock(return_value=pending)))
    with (
        patch(
            "mssql_python.async_query.async_connection.load_py_core",
            return_value=backend,
        ),
        patch(
            "mssql_python.async_query.async_connection._monotonic",
            side_effect=(100.0, 101.0, 111.0),
        ),
    ):
        with pytest.raises(OperationalError) as caught:
            await asyncio.wait_for(
                _AsyncConnection.connect(
                    "Server=test-server.example.invalid",
                    acquire_timeout=10,
                ),
                timeout=1,
            )

    assert caught.value.pool_reason == "AcquireTimeout"
    assert pending.cancelled()


@pytest.mark.asyncio
async def test_late_delivered_connection_is_released_before_timeout():
    native_connection = Mock(close=AsyncMock())
    backend = SimpleNamespace(
        PyAsyncConnection=SimpleNamespace(connect=AsyncMock(return_value=native_connection))
    )
    with (
        patch(
            "mssql_python.async_query.async_connection.load_py_core",
            return_value=backend,
        ),
        patch(
            "mssql_python.async_query.async_connection._monotonic",
            side_effect=(100.0, 101.0, 102.0, 111.0),
        ),
    ):
        with pytest.raises(OperationalError) as caught:
            await _AsyncConnection.connect(
                "Server=test-server.example.invalid",
                acquire_timeout=10,
            )

    assert caught.value.pool_reason == "AcquireTimeout"
    native_connection.close.assert_awaited_once_with()


@pytest.mark.asyncio
async def test_connect_rejects_non_pool_object():
    with pytest.raises(TypeError, match="pool must be an _AsyncPool or None"):
        await _AsyncConnection.connect("Server=test-server.example.invalid", pool=object())


@pytest.mark.asyncio
@pytest.mark.parametrize("value", (True, 0, -1, float("inf"), float("nan")))
async def test_connect_rejects_invalid_acquire_timeout(value):
    with pytest.raises(InterfaceError, match="finite positive"):
        await _AsyncConnection.connect(
            "Server=test-server.example.invalid",
            acquire_timeout=value,
        )


@pytest.mark.asyncio
async def test_native_pool_reuses_and_resets_sql_session(async_connection_string):
    pool = _AsyncPool(acquire_timeout=10, cleanup_timeout=10, shutdown_timeout=10, max_size=1)
    try:
        first = await _AsyncConnection.connect(
            async_connection_string,
            autocommit=True,
            pool=pool,
        )
        first_connection_id = await _physical_connection_id(first)
        cursor = first.cursor()
        await cursor.execute(
            "CREATE TABLE #pool_probe (id int); INSERT INTO #pool_probe VALUES (1)",
            use_prepare=False,
        )
        await cursor.close()
        await first.close()

        second = await _AsyncConnection.connect(
            async_connection_string,
            autocommit=True,
            pool=pool,
        )
        second_connection_id = await _physical_connection_id(second)
        probe = await _scalar(second, "SELECT OBJECT_ID('tempdb..#pool_probe')")
        await second.close()

        assert second_connection_id == first_connection_id
        assert probe is None
    finally:
        await pool.aclose()


@pytest.mark.asyncio
async def test_native_pool_fifo_queue_limit_and_cancellation(async_connection_string):
    pool = _AsyncPool(
        acquire_timeout=5,
        cleanup_timeout=5,
        shutdown_timeout=5,
        max_size=1,
        max_waiting=2,
    )
    held = await _AsyncConnection.connect(async_connection_string, pool=pool)
    completion_order = []

    async def borrow(name):
        connection = await _AsyncConnection.connect(async_connection_string, pool=pool)
        completion_order.append(name)
        await asyncio.sleep(0.01)
        await connection.close()

    first_waiter = asyncio.create_task(borrow("first"))
    await asyncio.sleep(0.02)
    second_waiter = asyncio.create_task(borrow("second"))
    await asyncio.sleep(0.02)

    with pytest.raises(OperationalError) as caught:
        await _AsyncConnection.connect(async_connection_string, pool=pool)
    assert caught.value.pool_reason == "WaitQueueFull"

    second_waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await second_waiter

    replacement_waiter = asyncio.create_task(borrow("replacement"))
    await asyncio.sleep(0.02)
    await held.close()
    await asyncio.gather(first_waiter, replacement_waiter)
    await pool.aclose()

    assert completion_order == ["first", "replacement"]


@pytest.mark.asyncio
async def test_native_pool_shutdown_timeout_can_be_awaited_again(async_connection_string):
    pool = _AsyncPool(
        acquire_timeout=5,
        cleanup_timeout=5,
        shutdown_timeout=0.05,
        max_size=1,
    )
    connection = await _AsyncConnection.connect(async_connection_string, pool=pool)

    with pytest.raises(OperationalError) as caught:
        await pool.aclose()
    assert caught.value.pool_reason == "ShutdownTimeout"

    await connection.close()
    await pool.aclose()
    with pytest.raises(InterfaceError) as closed:
        await _AsyncConnection.connect(async_connection_string, pool=pool)
    assert closed.value.pool_reason == "Closed"


@pytest.mark.asyncio
async def test_disabled_pool_connects_directly_and_does_not_block_shutdown(
    async_connection_string,
):
    pool = _AsyncPool(acquire_timeout=5, cleanup_timeout=5, shutdown_timeout=5)
    pool.disable()
    connection = await _AsyncConnection.connect(async_connection_string, pool=pool)
    await pool.aclose()
    try:
        assert await _scalar(connection, "SELECT 1") == 1
    finally:
        await connection.close()


@pytest.mark.asyncio
async def test_zero_idle_timeout_discards_returned_connection(async_connection_string):
    pool = _AsyncPool(
        acquire_timeout=5,
        cleanup_timeout=5,
        shutdown_timeout=5,
        max_size=1,
        idle_timeout=0,
    )
    first = await _AsyncConnection.connect(async_connection_string, autocommit=True, pool=pool)
    first_connection_id = await _physical_connection_id(first)
    await first.close()

    second = await _AsyncConnection.connect(async_connection_string, autocommit=True, pool=pool)
    try:
        second_connection_id = await _physical_connection_id(second)
        assert second_connection_id != first_connection_id
    finally:
        await second.close()
        await pool.aclose()


def test_native_pool_rejects_another_event_loop():
    owner_loop = asyncio.new_event_loop()
    other_loop = asyncio.new_event_loop()
    try:
        pool = owner_loop.run_until_complete(
            _create_pool(acquire_timeout=5, cleanup_timeout=5, shutdown_timeout=5)
        )

        async def disable():
            pool.disable()

        with pytest.raises(InterfaceError, match="owning event loop"):
            other_loop.run_until_complete(disable())
        owner_loop.run_until_complete(pool.aclose())
    finally:
        other_loop.close()
        owner_loop.close()


async def _create_pool(**config):
    return _AsyncPool(**config)


@pytest.mark.asyncio
async def test_pool_context_preserves_block_exception():
    class BlockError(Exception):
        pass

    with pytest.raises(BlockError):
        async with _AsyncPool(
            acquire_timeout=5,
            cleanup_timeout=5,
            shutdown_timeout=5,
        ):
            raise BlockError("application failure")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "suffix",
    (
        ";Trusted_Connection=Yes",
        ";Authentication=ActiveDirectoryDefault",
        ";ConnectRetryCount=1",
    ),
)
async def test_pool_rejects_unsupported_options_before_io(suffix):
    pool = _AsyncPool(acquire_timeout=1, cleanup_timeout=1, shutdown_timeout=1)
    try:
        with pytest.raises(InterfaceError):
            await _AsyncConnection.connect(
                "Server=pool-validation.invalid" + suffix,
                pool=pool,
            )
    finally:
        await pool.aclose()


@pytest.mark.asyncio
async def test_pooled_context_and_close_preserve_transaction_intent(async_connection_string):
    table = f"pool_tx_{uuid4().hex}"
    pool = _AsyncPool(acquire_timeout=5, cleanup_timeout=5, shutdown_timeout=5, max_size=1)

    async def execute(connection, operation):
        cursor = connection.cursor()
        try:
            await cursor.execute(operation, use_prepare=False)
        finally:
            await cursor.close()

    async def values():
        connection = await _AsyncConnection.connect(
            async_connection_string,
            autocommit=True,
            pool=pool,
        )
        cursor = connection.cursor()
        try:
            await cursor.execute(f"SELECT id FROM {table} ORDER BY id", use_prepare=False)
            return [row[0] for row in await cursor.fetchall()]
        finally:
            await cursor.close()
            await connection.close()

    setup = await _AsyncConnection.connect(
        async_connection_string,
        autocommit=True,
        pool=pool,
    )
    await execute(setup, f"CREATE TABLE {table} (id int NOT NULL)")
    await setup.close()

    try:
        async with await _AsyncConnection.connect(async_connection_string, pool=pool) as clean:
            await execute(clean, f"INSERT INTO {table} VALUES (1)")

        class BlockError(Exception):
            pass

        with pytest.raises(BlockError):
            async with await _AsyncConnection.connect(
                async_connection_string,
                pool=pool,
            ) as failed:
                await execute(failed, f"INSERT INTO {table} VALUES (2)")
                raise BlockError("rollback this block")

        explicit = await _AsyncConnection.connect(async_connection_string, pool=pool)
        await execute(explicit, f"INSERT INTO {table} VALUES (3)")
        await explicit.close()

        assert await values() == [1]
    finally:
        cleanup = await _AsyncConnection.connect(
            async_connection_string,
            autocommit=True,
            pool=pool,
        )
        with suppress(Exception):
            await execute(cleanup, f"DROP TABLE {table}")
        await cleanup.close()
        await pool.aclose()


@pytest.mark.asyncio
async def test_retained_cursor_cannot_reach_the_next_pool_borrower(async_connection_string):
    pool = _AsyncPool(acquire_timeout=5, cleanup_timeout=5, shutdown_timeout=5, max_size=1)
    first = await _AsyncConnection.connect(async_connection_string, pool=pool)
    stale_cursor = first.cursor()
    await first.close()

    second = await _AsyncConnection.connect(async_connection_string, pool=pool)
    try:
        with pytest.raises(InterfaceError, match="Connection is closed"):
            await stale_cursor.execute("SELECT 1", use_prepare=False)
        cursor = second.cursor()
        await cursor.execute("SELECT 1", use_prepare=False)
        assert (await cursor.fetchone())[0] == 1
        await cursor.close()
    finally:
        await stale_cursor.close()
        await second.close()
        await pool.aclose()


@pytest.mark.asyncio
async def test_closed_cursor_does_not_retain_last_pooled_lease(async_connection_string):
    pool = _AsyncPool(acquire_timeout=1, cleanup_timeout=5, shutdown_timeout=5, max_size=1)
    first = await _AsyncConnection.connect(async_connection_string, pool=pool)
    retained_cursor = first.cursor()
    await retained_cursor.close()
    del first
    gc.collect()

    second = await _AsyncConnection.connect(async_connection_string, pool=pool)
    try:
        cursor = second.cursor()
        await cursor.execute("SELECT 1", use_prepare=False)
        assert (await cursor.fetchone())[0] == 1
        await cursor.close()
    finally:
        await second.close()
        await pool.aclose()


@pytest.mark.asyncio
async def test_cancelled_execute_discards_pooled_session(async_connection_string):
    pool = _AsyncPool(acquire_timeout=5, cleanup_timeout=5, shutdown_timeout=5, max_size=1)
    first = await _AsyncConnection.connect(async_connection_string, autocommit=True, pool=pool)
    first_connection_id = await _physical_connection_id(first)
    cursor = first.cursor()
    execute = asyncio.create_task(
        cursor.execute("WAITFOR DELAY '00:00:02'; SELECT 1", use_prepare=False)
    )
    await asyncio.sleep(0.05)
    execute.cancel()
    with pytest.raises(asyncio.CancelledError):
        await execute
    with suppress(Exception):
        await cursor.close()
    with suppress(Exception):
        await first.close()

    second = await _AsyncConnection.connect(async_connection_string, autocommit=True, pool=pool)
    try:
        second_connection_id = await _physical_connection_id(second)
        assert second_connection_id != first_connection_id
    finally:
        await second.close()
        await pool.aclose()


@pytest.mark.asyncio
async def test_concurrent_close_returns_one_reusable_lease(async_connection_string):
    pool = _AsyncPool(acquire_timeout=5, cleanup_timeout=5, shutdown_timeout=5, max_size=1)
    connection = await _AsyncConnection.connect(async_connection_string, pool=pool)
    await asyncio.gather(connection.close(), connection.close())

    replacement = await _AsyncConnection.connect(async_connection_string, pool=pool)
    try:
        assert await _scalar(replacement, "SELECT 1") == 1
    finally:
        await replacement.close()
        await pool.aclose()


class GatedNativeOperation:
    """Native awaitable whose cancellation settlement blocks until released."""

    def __init__(self, cursor):
        self.cursor = cursor
        self.started = asyncio.Event()
        self.settling = asyncio.Event()
        self.release = asyncio.Event()
        self.settled = False

    def __await__(self):
        return self._run().__await__()

    async def _run(self):
        self.cursor.description = [("new_value", int, None, None, None, None, True)]
        self.started.set()
        await asyncio.Event().wait()

    async def _cancel_and_settle(self):
        self.settling.set()
        await self.release.wait()
        self.settled = True


class SettlingNativeCursor:
    description = [("old_value", int, None, None, None, None, True)]
    rowcount = -1

    def __init__(self):
        self.operation = GatedNativeOperation(self)

    def execute(self, *_args, **_kwargs):
        return self.operation

    def executemany(self, *_args, **_kwargs):
        return self.operation

    def fetchone(self):
        return self.operation

    def fetchmany(self, *_args):
        return self.operation

    def fetchall(self):
        return self.operation

    def nextset(self):
        return self.operation


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("operation", "expected_description"),
    (
        ("execute", "new_value"),
        ("executemany", "new_value"),
        ("fetchone", None),
        ("fetchmany", None),
        ("fetchall", None),
        ("nextset", "new_value"),
    ),
)
async def test_repeated_cancellation_waits_for_native_settlement(operation, expected_description):
    native = SettlingNativeCursor()
    cursor = _AsyncCursor(native)
    cursor._initialize_result_metadata()
    cursor._record_fetch(cursor._result_generation, 3, False)
    calls = {
        "execute": lambda: cursor.execute("SELECT 1"),
        "executemany": lambda: cursor.executemany("SELECT ?", [(1,)]),
        "fetchone": cursor.fetchone,
        "fetchmany": lambda: cursor.fetchmany(2),
        "fetchall": cursor.fetchall,
        "nextset": cursor.nextset,
    }
    task = asyncio.create_task(calls[operation]())
    await asyncio.wait_for(native.operation.started.wait(), 1)

    task.cancel()
    await asyncio.wait_for(native.operation.settling.wait(), 1)
    task.cancel()
    for _ in range(5):
        await asyncio.sleep(0)
    assert not task.done()

    native.operation.release.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert native.operation.settled
    assert cursor.rowcount == -1
    description = cursor.description
    assert (description[0][0] if description else None) == expected_description
    assert cursor._result_ready.is_set()


async def _scalar(connection, operation):
    cursor = connection.cursor()
    try:
        await cursor.execute(operation, use_prepare=False)
        row = await cursor.fetchone()
        return row[0]
    finally:
        await cursor.close()


async def _physical_connection_id(connection):
    try:
        return await _scalar(
            connection,
            "SELECT CONVERT(nvarchar(36), connection_id) "
            "FROM sys.dm_exec_connections "
            "WHERE session_id = @@SPID AND parent_connection_id IS NULL",
        )
    except Exception as error:
        if "permission" in str(error).lower():
            # Return the lease so the caller's pool shutdown does not mask the skip.
            with suppress(Exception):
                await connection.close()
            pytest.skip("requires VIEW SERVER STATE to read sys.dm_exec_connections")
        raise
