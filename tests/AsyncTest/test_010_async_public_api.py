"""Preview public async API (ADO 50635); decisions in docs/async-pool-public-api-decisions.md.

``AsyncConnection``, ``AsyncCursor`` and ``AsyncPool`` are the real class names;
``_AsyncConnection``, ``_AsyncCursor`` and ``_AsyncPool`` are aliases of the same
classes. These tests pin the names, the unchanged connect signature, the direct
default, the pool timeout defaults and the separation from synchronous
``mssql_python.pooling``.
"""

import importlib
import inspect
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest

import mssql_python
import mssql_python.async_query as async_query
from mssql_python import InterfaceError
from mssql_python.async_query import AsyncConnection, AsyncCursor, AsyncPool
from mssql_python.async_query import _AsyncConnection  # pyright: ignore[reportPrivateUsage]
from mssql_python.async_query import _AsyncCursor  # pyright: ignore[reportPrivateUsage]
from mssql_python.async_query import _AsyncPool  # pyright: ignore[reportPrivateUsage]
from mssql_python.async_query import async_connection, async_cursor, async_pool
from mssql_python.async_query._native import load_py_core
from mssql_python.pooling import PoolingManager

_SERVER = "Server=test-server.example.invalid;Database=example"
_CONTEXT = {
    "server": "test-server.example.invalid",
    "database": "example",
    "application_name": "MSSQL-Python",
}
_DEFAULT_TIMEOUTS = {"acquire_timeout": 30, "cleanup_timeout": 5, "shutdown_timeout": 30}
_EXPLICIT_TIMEOUTS = {"acquire_timeout": 12, "cleanup_timeout": 3, "shutdown_timeout": 9}


def _native_pool_available():
    try:
        return hasattr(load_py_core(), "_AsyncPool")
    except ImportError:
        return False


requires_native_pool = pytest.mark.skipif(
    not _native_pool_available(),
    reason="installed mssql-python-rs predates the native async pool",
)


class FakeNativePool:
    def __init__(self, **config):
        self.config = config
        self.enable = Mock()
        self.disable = Mock()
        self.aclose = AsyncMock()
        self.__aenter__ = AsyncMock(return_value=self)
        self.__aexit__ = AsyncMock(return_value=None)


def _connection_backend():
    native_connection = Mock()
    native_connection.closed = False
    native_connection.cursor.return_value = Mock()
    native_connect = AsyncMock(return_value=native_connection)
    backend = SimpleNamespace(PyAsyncConnection=SimpleNamespace(connect=native_connect))
    return backend, native_connect, native_connection


@pytest.mark.parametrize(
    ("public", "private", "module"),
    (
        (AsyncConnection, _AsyncConnection, async_connection),
        (AsyncCursor, _AsyncCursor, async_cursor),
        (AsyncPool, _AsyncPool, async_pool),
    ),
)
def test_public_names_are_the_real_classes_with_private_aliases(public, private, module):
    name = public.__name__
    assert name in ("AsyncConnection", "AsyncCursor", "AsyncPool")
    assert public.__qualname__ == name
    assert public.__module__ == module.__name__
    assert private is public
    assert getattr(module, name) is public
    assert getattr(module, f"_{name}") is public
    assert name in async_query.__all__
    assert f"_{name}" not in async_query.__all__


def test_async_token_provider_stays_exported():
    assert "AsyncTokenProvider" in async_query.__all__


def test_sync_package_does_not_export_async_names():
    for name in ("AsyncConnection", "AsyncCursor", "AsyncPool"):
        assert name not in mssql_python.__all__


@pytest.mark.asyncio
async def test_public_connection_cursor_and_pool_share_one_type():
    backend, _, native_connection = _connection_backend()
    with patch("mssql_python.async_query.async_connection.load_py_core", return_value=backend):
        connection = await AsyncConnection.connect(_SERVER)
    cursor = connection.cursor()

    assert isinstance(connection, AsyncConnection)
    assert isinstance(connection, _AsyncConnection)
    assert isinstance(cursor, AsyncCursor)
    assert isinstance(cursor, _AsyncCursor)
    assert cursor._py_core_async_cursor is native_connection.cursor.return_value

    with patch(
        "mssql_python.async_query.async_pool.load_py_core",
        return_value=SimpleNamespace(_AsyncPool=FakeNativePool),
    ):
        pool = AsyncPool()
    assert isinstance(pool, _AsyncPool)


@pytest.mark.asyncio
async def test_repr_and_pool_type_error_use_public_names():
    backend, _, native_connection = _connection_backend()
    with patch("mssql_python.async_query.async_connection.load_py_core", return_value=backend):
        connection = await AsyncConnection.connect(_SERVER)
    assert repr(connection) == "AsyncConnection(connected)"
    native_connection.closed = True
    assert repr(connection) == "AsyncConnection(closed)"

    with pytest.raises(InterfaceError, match="pool must be an AsyncPool or None"):
        await AsyncConnection.connect(_SERVER, pool=object())


def test_connect_signature_keeps_positions_and_keyword_only_additions():
    parameters = inspect.signature(AsyncConnection.connect).parameters
    positional = [
        (name, parameter.default)
        for name, parameter in parameters.items()
        if parameter.kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
    ]
    keyword_only = [
        name
        for name, parameter in parameters.items()
        if parameter.kind is inspect.Parameter.KEYWORD_ONLY
    ]

    assert positional == [
        ("connection_str", ""),
        ("autocommit", False),
        ("timeout", 0),
        ("python_logger", None),
    ]
    assert keyword_only == [
        "token_provider",
        "pool",
        "acquire_timeout",
        "isolation_level",
        "entra_tenant",
        "managed_identity_tenant",
    ]
    assert all(parameters[name].default is None for name in keyword_only)


@pytest.mark.asyncio
async def test_positional_connect_arguments_keep_their_meaning():
    backend, native_connect, _ = _connection_backend()
    custom_logger = Mock()
    with patch("mssql_python.async_query.async_connection.load_py_core", return_value=backend):
        await AsyncConnection.connect(_SERVER, True, 7, custom_logger)

    native_connect.assert_awaited_once_with(
        {**_CONTEXT, "connect_timeout": 7},
        python_logger=custom_logger,
        autocommit=True,
        token_provider=None,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("pool_argument", ({}, {"pool": None}), ids=("omitted", "none"))
async def test_pool_none_keeps_the_direct_path(pool_argument):
    backend, native_connect, native_connection = _connection_backend()
    with patch("mssql_python.async_query.async_connection.load_py_core", return_value=backend):
        connection = await AsyncConnection.connect(_SERVER, **pool_argument)

    assert connection._py_core_async_connection is native_connection
    native_connect.assert_awaited_once_with(
        _CONTEXT,
        python_logger=None,
        autocommit=False,
        token_provider=None,
    )


def _fake_pool(**config):
    with patch(
        "mssql_python.async_query.async_pool.load_py_core",
        return_value=SimpleNamespace(_AsyncPool=FakeNativePool),
    ):
        return AsyncPool(**config)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("pool_config", "per_call", "budget"),
    (
        ({}, {}, 30),
        (_EXPLICIT_TIMEOUTS, {}, 12),
        ({}, {"acquire_timeout": 4}, 4),
        (_EXPLICIT_TIMEOUTS, {"acquire_timeout": 2.5}, 2.5),
    ),
    ids=("pool-default", "pool-explicit", "per-call-over-default", "per-call-over-explicit"),
)
async def test_pooled_connect_uses_pool_or_per_call_acquire_timeout(pool_config, per_call, budget):
    backend, native_connect, _ = _connection_backend()
    pool = _fake_pool(**pool_config)
    with patch("mssql_python.async_query.async_connection.load_py_core", return_value=backend):
        await AsyncConnection.connect(_SERVER, pool=pool, **per_call)

    forwarded = native_connect.await_args.kwargs
    assert forwarded["pool"] is pool._native_pool
    assert budget - 1 < forwarded["acquire_timeout"] <= budget


def test_async_pool_signature_is_keyword_only_with_defaults():
    parameters = inspect.signature(AsyncPool).parameters
    assert all(p.kind is inspect.Parameter.KEYWORD_ONLY for p in parameters.values())
    assert {name: p.default for name, p in parameters.items()} == {
        **_DEFAULT_TIMEOUTS,
        "max_size": 100,
        "max_waiting": None,
        "idle_timeout": 600,
    }


def test_async_pool_passes_defaults_to_native_explicitly():
    pool = _fake_pool()
    assert pool._native_pool.config == {
        **_DEFAULT_TIMEOUTS,
        "max_size": 100,
        "max_waiting": None,
        "idle_timeout": 600,
    }
    assert pool._acquire_timeout == 30.0


@pytest.mark.parametrize(
    ("field", "value"),
    (
        *_EXPLICIT_TIMEOUTS.items(),
        ("acquire_timeout", 0.5),
        ("max_size", 4),
        ("max_waiting", 8),
        ("idle_timeout", 0),
    ),
)
def test_async_pool_explicit_values_override_defaults(field, value):
    pool = _fake_pool(**{field: value})
    expected = {
        **_DEFAULT_TIMEOUTS,
        "max_size": 100,
        "max_waiting": None,
        "idle_timeout": 600,
        field: value,
    }
    assert pool._native_pool.config == expected
    assert pool._acquire_timeout == float(expected["acquire_timeout"])


def test_async_pool_rejects_positional_arguments_before_loading_native():
    load = Mock(side_effect=AssertionError("native pool loaded"))
    with patch("mssql_python.async_query.async_pool.load_py_core", load):
        with pytest.raises(TypeError):
            AsyncPool(30, 5, 30)
    load.assert_not_called()


@pytest.mark.asyncio
@requires_native_pool
@pytest.mark.parametrize("field", (*_DEFAULT_TIMEOUTS, "max_waiting"))
@pytest.mark.parametrize(
    "value",
    (0, -1, True, float("inf"), float("nan"), "5"),
    ids=("zero", "negative", "boolean", "infinite", "nan", "string"),
)
async def test_async_pool_rejects_invalid_values(field, value):
    with pytest.raises(InterfaceError, match=field):
        AsyncPool(**{field: value})


@pytest.mark.asyncio
@requires_native_pool
async def test_native_pool_accepts_the_defaults():
    pool = AsyncPool()
    await pool.aclose()


def test_sync_pooling_signature_is_unchanged():
    parameters = inspect.signature(mssql_python.pooling).parameters
    assert [(name, p.default) for name, p in parameters.items()] == [
        ("max_size", 100),
        ("idle_timeout", 600),
        ("enabled", True),
    ]


@pytest.mark.asyncio
async def test_async_pool_and_sync_pooling_do_not_affect_each_other(monkeypatch):
    monkeypatch.setattr(PoolingManager, "_enabled", True)
    monkeypatch.setattr(PoolingManager, "_initialized", True)
    monkeypatch.setattr(PoolingManager, "_pools_closed", False)
    monkeypatch.setattr(PoolingManager, "_config", {"max_size": 100, "idle_timeout": 600})
    ddbc = Mock()
    # mssql_python.pooling is the function; patch the module it shadows.
    monkeypatch.setattr(importlib.import_module("mssql_python.pooling"), "ddbc_bindings", ddbc)
    backend, _, _ = _connection_backend()

    with patch(
        "mssql_python.async_query.async_pool.load_py_core",
        return_value=SimpleNamespace(_AsyncPool=FakeNativePool),
    ):
        pool = AsyncPool(max_size=3, idle_timeout=0)
    with patch("mssql_python.async_query.async_connection.load_py_core", return_value=backend):
        await AsyncConnection.connect(_SERVER, pool=pool)
    pool.disable()
    pool.enable()
    await pool.aclose()

    assert ddbc.mock_calls == []
    assert PoolingManager.is_enabled()
    assert PoolingManager._config == {"max_size": 100, "idle_timeout": 600}

    mssql_python.pooling(enabled=False)

    ddbc.disable_pooling.assert_called_once_with()
    assert pool._native_pool.disable.call_count == 1
    assert pool._native_pool.enable.call_count == 1
    assert pool._native_pool.config["max_size"] == 3


@pytest.mark.asyncio
@requires_native_pool
async def test_public_names_reuse_a_pooled_connection(conn_str):
    if not conn_str:
        pytest.skip("DB_CONNECTION_STRING is not set")
    async with AsyncPool(max_size=1) as pool:
        connection_ids = []
        for _ in range(2):
            async with await AsyncConnection.connect(conn_str, pool=pool) as connection:
                cursor = connection.cursor()
                try:
                    await cursor.execute(
                        "SELECT CONVERT(nvarchar(36), connection_id) "
                        "FROM sys.dm_exec_connections "
                        "WHERE session_id = @@SPID AND parent_connection_id IS NULL"
                    )
                    connection_ids.append((await cursor.fetchone())[0])
                except Exception as error:
                    if "permission" not in str(error).lower():
                        raise
                    permission_denied = True
                else:
                    permission_denied = False
                finally:
                    await cursor.close()
            if permission_denied:
                pytest.skip("requires VIEW SERVER STATE to read sys.dm_exec_connections")

    assert connection_ids[0] == connection_ids[1]
