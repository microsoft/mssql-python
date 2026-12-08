import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest

from mssql_python import InterfaceError, OperationalError
from mssql_python.async_query import _AsyncConnection  # pyright: ignore[reportPrivateUsage]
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
        assert pool._native.config == {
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

        pool._native.disable.assert_called_once_with()
        pool._native.enable.assert_called_once_with()
        pool._native.__aenter__.assert_awaited_once_with()
        pool._native.__aexit__.assert_awaited_once()
        pool._native.aclose.assert_awaited_once_with()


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
            side_effect=(100.0, 103.0),
        ),
    ):
        connection = await _AsyncConnection.connect(
            "Server=localhost;Database=example",
            pool=pool,
            isolation_level="SNAPSHOT",
        )

    assert connection._py_core_async_connection is native_connection
    native_connect.assert_awaited_once_with(
        {
            "server": "localhost",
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
            await _AsyncConnection.connect("Server=localhost", pool=pool)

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
                "Server=localhost",
                acquire_timeout=0.01,
            )

    assert caught.value.pool_reason == "AcquireTimeout"


@pytest.mark.asyncio
async def test_connect_rejects_non_pool_object():
    with pytest.raises(TypeError, match="pool must be an _AsyncPool or None"):
        await _AsyncConnection.connect("Server=localhost", pool=object())


@pytest.mark.asyncio
@pytest.mark.parametrize("value", (True, 0, -1, float("inf"), float("nan")))
async def test_connect_rejects_invalid_acquire_timeout(value):
    with pytest.raises(InterfaceError, match="finite positive"):
        await _AsyncConnection.connect(
            "Server=localhost",
            acquire_timeout=value,
        )


@pytest.mark.asyncio
async def test_native_pool_reuses_and_resets_sql_session(async_connection_string):
    async def scalar(connection, operation):
        cursor = connection.cursor()
        try:
            await cursor.execute(operation, use_prepare=False)
            row = await cursor.fetchone()
            return row[0]
        finally:
            await cursor.close()

    pool = _AsyncPool(acquire_timeout=10, cleanup_timeout=10, shutdown_timeout=10, max_size=1)
    try:
        first = await _AsyncConnection.connect(
            async_connection_string,
            autocommit=True,
            pool=pool,
        )
        first_spid = await scalar(first, "SELECT @@SPID")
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
        second_spid = await scalar(second, "SELECT @@SPID")
        temp_table_count = await scalar(
            second,
            "SELECT COUNT(*) FROM tempdb.sys.tables WHERE name LIKE '#pool_probe%'",
        )
        await second.close()

        assert second_spid == first_spid
        assert temp_table_count == 0
    finally:
        await pool.aclose()
