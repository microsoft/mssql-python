import pytest
import pytest_asyncio
import os

from mssql_python.async_query import _AsyncConnection  # pyright: ignore[reportPrivateUsage]
from mssql_python import NotSupportedError
from mssql_python.async_query._native import json_snapshot_factory, streaming_tvp_factory


@pytest.fixture(scope="module")
def async_streaming_tvp_runtime():
    try:
        streaming_tvp_factory()
    except NotSupportedError as error:
        pytest.skip(str(error))


@pytest.fixture
def async_json_runtime():
    if os.environ.get("MSSQL_TEST_ASYNC_JSON") != "1":
        pytest.skip("Set MSSQL_TEST_ASYNC_JSON=1 with a qualified snapshot core and JSON server")
    json_snapshot_factory()


@pytest_asyncio.fixture
async def async_json_cursor(async_json_runtime, async_cursor):
    await async_cursor.execute("SELECT CAST(N'{}' AS JSON)")
    assert await async_cursor.fetchone() == ["{}"]
    return async_cursor


@pytest.fixture
def async_connection_string(conn_str):
    if not conn_str:
        pytest.fail("DB_CONNECTION_STRING is required for async integration tests")
    return conn_str


@pytest_asyncio.fixture
async def async_connection(async_connection_string):
    connection = await _AsyncConnection.connect(async_connection_string)
    try:
        yield connection
    finally:
        if not connection.closed:
            await connection.close()


@pytest_asyncio.fixture
async def async_cursor(async_connection):
    cursor = async_connection.cursor()
    try:
        yield cursor
    finally:
        await cursor.close()
