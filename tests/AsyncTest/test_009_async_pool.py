import asyncio
from contextlib import asynccontextmanager, suppress
import gc
import itertools
import logging
import os
import re
import socket
import subprocess
import sys
import textwrap
import traceback
import weakref
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from uuid import uuid4

import pytest

import mssql_python.logging as driver_logging
from mssql_python import (
    DatabaseError,
    Error,
    InterfaceError,
    NotSupportedError,
    OperationalError,
    connect,
)
from mssql_python.helpers import _PYCORE_CONNECTION_KEY_MAP
from mssql_python.connection_string_builder import _ConnectionStringBuilder
from mssql_python.connection_string_parser import _ConnectionStringParser
from mssql_python.async_query import _AsyncConnection  # pyright: ignore[reportPrivateUsage]
from mssql_python.async_query import _AsyncCursor  # pyright: ignore[reportPrivateUsage]
from mssql_python.async_query import _AsyncPool  # pyright: ignore[reportPrivateUsage]
from mssql_python.async_query._native import load_py_core


def _native_pool_available():
    try:
        return hasattr(load_py_core(), "_AsyncPool")
    except ImportError:
        return False


def _native_pools_managed_identity():
    try:
        connect = load_py_core().PyAsyncConnection.connect
    except ImportError:
        return False
    return "managed_identity_tenant" in (getattr(connect, "__text_signature__", None) or "")


def _native_pools_entra_tenant():
    try:
        connect = load_py_core().PyAsyncConnection.connect
    except ImportError:
        return False
    return "entra_tenant" in (getattr(connect, "__text_signature__", None) or "")


def _native_pools_token_provider():
    try:
        version = getattr(load_py_core(), "_ASYNC_POOL_TOKEN_PROVIDER_VERSION", None)
    except ImportError:
        return False
    return type(version) is int and version >= 1


def _native_pools_default():
    try:
        version = getattr(load_py_core(), "_ASYNC_POOL_DEFAULT_VERSION", None)
    except ImportError:
        return False
    return type(version) is int and version >= 1


def _native_pool_recovers():
    try:
        version = getattr(load_py_core(), "_ASYNC_POOL_RECOVERY_VERSION", None)
    except ImportError:
        return False
    return type(version) is int and version >= 1


# PR validation runs the latest native nightly; released runtimes before the
# native pool skip these until the dependency pin moves forward.
requires_native_pool = pytest.mark.skipif(
    not _native_pool_available(),
    reason="installed mssql-python-rs predates the native async pool",
)
requires_pooled_identity = pytest.mark.skipif(
    not _native_pools_managed_identity(),
    reason="installed mssql-python-rs predates pooled managed identity",
)
# token_provider was already a native connect argument, so pooled support is
# advertised by a module attribute rather than a signature change.
requires_pooled_token_provider = pytest.mark.skipif(
    not _native_pools_token_provider(),
    reason="installed mssql-python-rs predates pooled token providers",
)
# The entra_tenant signature predates pooled ActiveDirectoryDefault, so its support
# is advertised by a module attribute.
requires_pooled_default = pytest.mark.skipif(
    not _native_pools_default(),
    reason="installed mssql-python-rs predates pooled ActiveDirectoryDefault",
)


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
@pytest.mark.parametrize(
    ("entra_tenant", "managed_identity_tenant"),
    (
        (None, "legacy-tenant"),
        ("preferred-tenant", None),
        ("shared-tenant", "shared-tenant"),
        ("preferred-tenant", "legacy-tenant"),
        ("", None),
    ),
    ids=("managed-only", "entra-only", "both-equal", "both-different", "empty-entra"),
)
async def test_connect_forwards_tenant_inputs_unchanged(entra_tenant, managed_identity_tenant):
    native_connect = AsyncMock(return_value=Mock())
    native_connect.__text_signature__ = (
        "($type, client_context_dict, python_logger=None, autocommit=False, "
        "*, entra_tenant=None, managed_identity_tenant=None)"
    )
    backend = SimpleNamespace(PyAsyncConnection=SimpleNamespace(connect=native_connect))
    pool = object.__new__(_AsyncPool)
    native_pool = FakeNativePool()
    pool._native_pool = native_pool
    pool._acquire_timeout = 10.0

    tenant_options = {}
    if entra_tenant is not None:
        tenant_options["entra_tenant"] = entra_tenant
    if managed_identity_tenant is not None:
        tenant_options["managed_identity_tenant"] = managed_identity_tenant

    with (
        patch(
            "mssql_python.async_query.async_connection.load_py_core",
            return_value=backend,
        ),
        patch(
            "mssql_python.async_query.async_connection._monotonic",
            side_effect=(100.0, 101.0, 102.0, 103.0),
        ),
    ):
        await _AsyncConnection.connect(
            "Server=test-server.example.invalid",
            pool=pool,
            **tenant_options,
        )

    native_connect.assert_awaited_once_with(
        {
            "server": "test-server.example.invalid",
            "application_name": "MSSQL-Python",
        },
        python_logger=None,
        autocommit=False,
        token_provider=None,
        pool=native_pool,
        acquire_timeout=9.0,
        **tenant_options,
    )


@pytest.mark.asyncio
async def test_poolless_entra_tenant_reaches_native_interface_validation():
    native_error = load_py_core().InterfaceError("Invalid or unsupported pooled connection options")
    native_connect = AsyncMock(side_effect=native_error)
    native_connect.__text_signature__ = (
        "($type, client_context_dict, python_logger=None, autocommit=False, *, entra_tenant=None)"
    )
    backend = SimpleNamespace(PyAsyncConnection=SimpleNamespace(connect=native_connect))

    with patch(
        "mssql_python.async_query.async_connection.load_py_core",
        return_value=backend,
    ):
        with pytest.raises(InterfaceError) as caught:
            await _AsyncConnection.connect(
                "Server=test-server.example.invalid",
                entra_tenant="preferred-tenant",
            )

    assert caught.value.__cause__ is native_error
    assert caught.value.ddbc_error == str(native_error)
    native_connect.assert_awaited_once_with(
        {
            "server": "test-server.example.invalid",
            "application_name": "MSSQL-Python",
        },
        python_logger=None,
        autocommit=False,
        token_provider=None,
        entra_tenant="preferred-tenant",
    )


@pytest.mark.asyncio
async def test_entra_tenant_rejects_older_native_before_raw_type_error():
    native_connect = AsyncMock(side_effect=TypeError("unexpected keyword argument 'entra_tenant'"))
    native_connect.__text_signature__ = (
        "($type, client_context_dict, python_logger=None, autocommit=False, "
        "*, managed_identity_tenant=None)"
    )
    backend = SimpleNamespace(PyAsyncConnection=SimpleNamespace(connect=native_connect))

    with patch(
        "mssql_python.async_query.async_connection.load_py_core",
        return_value=backend,
    ):
        with pytest.raises(NotSupportedError, match="runtime supporting entra_tenant") as caught:
            await _AsyncConnection.connect(
                "Server=test-server.example.invalid",
                entra_tenant="preferred-tenant",
            )

    assert caught.value.__cause__ is None
    native_connect.assert_not_awaited()


_PLATFORM = "mssql_python.async_query.async_connection.sys.platform"


@pytest.mark.asyncio
async def test_pooled_connect_forwards_system_identity_binding(monkeypatch):
    monkeypatch.setattr(_PLATFORM, "linux")
    native_connect = AsyncMock(return_value=Mock())
    backend = SimpleNamespace(
        _ASYNC_POOL_AUTH_VERSION=2,
        PyAsyncConnection=SimpleNamespace(connect=native_connect),
    )
    pool = object.__new__(_AsyncPool)
    pool._native_pool = FakeNativePool()
    pool._acquire_timeout = 10.0

    with patch(
        "mssql_python.async_query.async_connection.load_py_core",
        return_value=backend,
    ):
        await _AsyncConnection.connect(
            "Server=test-server.example.invalid;Authentication=ActiveDirectoryMSI",
            pool=pool,
            managed_identity_tenant="trusted-tenant",
            managed_identity_principal_id="31111111-2222-3333-4444-555555555555",
        )

    assert native_connect.await_args.kwargs["managed_identity_tenant"] == "trusted-tenant"
    assert (
        native_connect.await_args.kwargs["managed_identity_principal_id"]
        == "31111111-2222-3333-4444-555555555555"
    )


_MISSING = object()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("auth_version", "principal_id", "error"),
    (
        (1, "31111111-2222-3333-4444-555555555555", "auth contract v2"),
        (_MISSING, "31111111-2222-3333-4444-555555555555", "auth contract v2"),
        (None, "31111111-2222-3333-4444-555555555555", "auth contract v2"),
        (2.0, "31111111-2222-3333-4444-555555555555", "auth contract v2"),
        ("2", "31111111-2222-3333-4444-555555555555", "auth contract v2"),
        (True, "31111111-2222-3333-4444-555555555555", "auth contract v2"),
        (2, None, "managed_identity_principal_id"),
    ),
    ids=(
        "v1-contract",
        "missing-marker",
        "none-marker",
        "float-marker",
        "string-marker",
        "bool-marker",
        "missing-principal",
    ),
)
async def test_pooled_system_identity_rejects_incomplete_native_binding(
    auth_version, principal_id, error
):
    native_connect = AsyncMock()
    backend = SimpleNamespace(PyAsyncConnection=SimpleNamespace(connect=native_connect))
    if auth_version is not _MISSING:
        backend._ASYNC_POOL_AUTH_VERSION = auth_version
    pool = object.__new__(_AsyncPool)
    pool._native_pool = FakeNativePool()
    pool._acquire_timeout = 10.0

    with patch(
        "mssql_python.async_query.async_connection.load_py_core",
        return_value=backend,
    ):
        with pytest.raises(InterfaceError, match=error):
            await _AsyncConnection.connect(
                "Server=test-server.example.invalid;Authentication=ActiveDirectoryMSI",
                pool=pool,
                managed_identity_tenant="trusted-tenant",
                managed_identity_principal_id=principal_id,
            )

    native_connect.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("platform", ("darwin", "win32"))
async def test_pooled_system_identity_fails_closed_off_linux(monkeypatch, platform):
    monkeypatch.setattr(_PLATFORM, platform)
    native_connect = AsyncMock()
    backend = SimpleNamespace(
        _ASYNC_POOL_AUTH_VERSION=2,
        PyAsyncConnection=SimpleNamespace(connect=native_connect),
    )
    pool = object.__new__(_AsyncPool)
    pool._native_pool = FakeNativePool()
    pool._acquire_timeout = 10.0

    with patch(
        "mssql_python.async_query.async_connection.load_py_core",
        return_value=backend,
    ):
        with pytest.raises(InterfaceError, match="only qualified on Linux"):
            await _AsyncConnection.connect(
                "Server=test-server.example.invalid;Authentication=ActiveDirectoryMSI",
                pool=pool,
                managed_identity_tenant="trusted-tenant",
                managed_identity_principal_id="31111111-2222-3333-4444-555555555555",
            )

    native_connect.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("platform", ("linux", "linux2"))
async def test_pooled_system_identity_reaches_native_on_linux(monkeypatch, platform):
    monkeypatch.setattr(_PLATFORM, platform)
    native_connect = AsyncMock(return_value=Mock())
    backend = SimpleNamespace(
        _ASYNC_POOL_AUTH_VERSION=2,
        PyAsyncConnection=SimpleNamespace(connect=native_connect),
    )
    pool = object.__new__(_AsyncPool)
    native_pool = FakeNativePool()
    pool._native_pool = native_pool
    pool._acquire_timeout = 10.0

    with patch(
        "mssql_python.async_query.async_connection.load_py_core",
        return_value=backend,
    ):
        await _AsyncConnection.connect(
            "Server=test-server.example.invalid;Authentication=ActiveDirectoryMSI",
            pool=pool,
            managed_identity_tenant="trusted-tenant",
            managed_identity_principal_id="31111111-2222-3333-4444-555555555555",
        )

    native_connect.assert_awaited_once()
    kwargs = native_connect.await_args.kwargs
    assert kwargs["pool"] is native_pool
    assert kwargs["managed_identity_principal_id"] == "31111111-2222-3333-4444-555555555555"


@pytest.mark.asyncio
@pytest.mark.parametrize("platform", ("darwin", "win32"))
async def test_direct_system_identity_is_not_platform_gated(monkeypatch, platform):
    monkeypatch.setattr(_PLATFORM, platform)
    native_connect = AsyncMock(return_value=Mock())
    backend = SimpleNamespace(
        _ASYNC_POOL_AUTH_VERSION=2,
        PyAsyncConnection=SimpleNamespace(connect=native_connect),
    )

    with patch(
        "mssql_python.async_query.async_connection.load_py_core",
        return_value=backend,
    ):
        await _AsyncConnection.connect(
            "Server=test-server.example.invalid;Authentication=ActiveDirectoryMSI",
        )

    native_connect.assert_awaited_once()
    assert "pool" not in native_connect.await_args.kwargs
    assert "managed_identity_principal_id" not in native_connect.await_args.kwargs


@pytest.mark.asyncio
@pytest.mark.parametrize("platform", ("darwin", "win32"))
async def test_pooled_user_assigned_identity_is_not_platform_gated(monkeypatch, platform):
    monkeypatch.setattr(_PLATFORM, platform)
    native_connect = AsyncMock(return_value=Mock())
    backend = SimpleNamespace(
        _ASYNC_POOL_AUTH_VERSION=2,
        PyAsyncConnection=SimpleNamespace(connect=native_connect),
    )
    pool = object.__new__(_AsyncPool)
    pool._native_pool = FakeNativePool()
    pool._acquire_timeout = 10.0

    with patch(
        "mssql_python.async_query.async_connection.load_py_core",
        return_value=backend,
    ):
        await _AsyncConnection.connect(
            "Server=test-server.example.invalid;Authentication=ActiveDirectoryMSI;"
            "UID=11111111-2222-3333-4444-555555555555",
            pool=pool,
            managed_identity_tenant="trusted-tenant",
        )

    native_connect.assert_awaited_once()
    assert native_connect.await_args.kwargs["managed_identity_tenant"] == "trusted-tenant"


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
async def test_late_delivered_connection_is_discarded_before_timeout():
    class NativeConnection:
        close = AsyncMock()

    native_connection = NativeConnection()
    delivered = weakref.ref(native_connection)

    async def connect(*_args, **_kwargs):
        return native_connection

    backend = SimpleNamespace(PyAsyncConnection=SimpleNamespace(connect=connect))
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
    NativeConnection.close.assert_not_awaited()
    del native_connection
    # The loop's wakeup handle holds the finished future until this task yields.
    await asyncio.sleep(0)
    assert delivered() is None


@pytest.mark.asyncio
@pytest.mark.parametrize("acquire_timeout", (None, 10))
@pytest.mark.parametrize("close_fails", (False, True), ids=("close-succeeds", "close-fails"))
async def test_cancellation_racing_delivery_returns_the_connection(acquire_timeout, close_fails):
    close_error = (
        OperationalError("Async operation failed", "return cleanup failed") if close_fails else None
    )
    native_connection = Mock(close=AsyncMock(side_effect=close_error))
    delivered = asyncio.get_running_loop().create_future()
    backend = SimpleNamespace(
        PyAsyncConnection=SimpleNamespace(connect=Mock(return_value=delivered))
    )
    with patch(
        "mssql_python.async_query.async_connection.load_py_core",
        return_value=backend,
    ):
        task = asyncio.create_task(
            _AsyncConnection.connect(
                "Server=test-server.example.invalid",
                acquire_timeout=acquire_timeout,
            )
        )
        await asyncio.sleep(0)
        delivered.set_result(native_connection)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    native_connection.close.assert_awaited_once_with()


@pytest.mark.asyncio
async def test_handled_earlier_cancellation_keeps_deadline_a_timeout():
    pending = asyncio.get_running_loop().create_future()
    backend = SimpleNamespace(PyAsyncConnection=SimpleNamespace(connect=Mock(return_value=pending)))

    async def cancelled_once_then_connect():
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            pass
        return await _AsyncConnection.connect(
            "Server=test-server.example.invalid", acquire_timeout=10
        )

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
        task = asyncio.create_task(cancelled_once_then_connect())
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(OperationalError) as caught:
            await task

    assert caught.value.pool_reason == "AcquireTimeout"
    assert pending.cancelled()


@pytest.mark.asyncio
async def test_accepted_caller_cancellation_is_never_reported_as_timeout():
    loop = asyncio.get_running_loop()
    outcomes = set()
    with patch(
        "mssql_python.async_query.async_connection._monotonic",
        side_effect=itertools.cycle((100.0, 101.0, 111.0)),
    ):
        # Cancel the caller at each loop step around an already-expired budget.
        for steps in range(8):
            pending = loop.create_future()
            backend = SimpleNamespace(
                PyAsyncConnection=SimpleNamespace(connect=Mock(return_value=pending))
            )
            with patch(
                "mssql_python.async_query.async_connection.load_py_core",
                return_value=backend,
            ):
                task = asyncio.create_task(
                    _AsyncConnection.connect(
                        "Server=test-server.example.invalid", acquire_timeout=10
                    )
                )
                for _ in range(steps):
                    await asyncio.sleep(0)
                accepted = task.cancel()
                try:
                    await task
                    outcome = "connected"
                except asyncio.CancelledError:
                    outcome = "cancelled"
                except OperationalError as error:
                    outcome = error.pool_reason
            assert outcome == ("cancelled" if accepted else "AcquireTimeout"), steps
            assert pending.cancelled() or not backend.PyAsyncConnection.connect.called
            outcomes.add(outcome)

    assert outcomes == {"cancelled", "AcquireTimeout"}


@pytest.mark.asyncio
async def test_connect_rejects_non_pool_object():
    with pytest.raises(InterfaceError, match="pool must be an _AsyncPool or None"):
        await _AsyncConnection.connect("Server=test-server.example.invalid", pool=object())


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "value",
    (True, 0, -1, float("inf"), float("nan"), 10**1000, -(10**1000)),
)
async def test_connect_rejects_invalid_acquire_timeout(value):
    with patch("mssql_python.async_query.async_connection.load_py_core") as load_backend:
        with pytest.raises(InterfaceError, match="finite positive"):
            await _AsyncConnection.connect(
                "Server=test-server.example.invalid",
                acquire_timeout=value,
            )

    load_backend.assert_not_called()


@pytest.mark.asyncio
@requires_native_pool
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
@requires_native_pool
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
@requires_native_pool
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
@requires_native_pool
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
@requires_native_pool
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


@requires_native_pool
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
@requires_native_pool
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
        pytest.param(
            ";ConnectRetryCount=1",
            marks=pytest.mark.skipif(
                _native_pool_recovers(),
                reason="pooled session recovery accepts a nonzero ConnectRetryCount",
            ),
        ),
    ),
)
@requires_native_pool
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
@requires_pooled_identity
@pytest.mark.parametrize(
    ("authentication", "tenant", "provider"),
    (
        ("Authentication=ActiveDirectoryMSI;UID=11111111-2222-3333-4444-555555555555", None, False),
        ("Authentication=ActiveDirectoryMSI;UID=11111111-2222-3333-4444-555555555555", "", False),
        (
            "Authentication=ActiveDirectoryMSI;UID=11111111-2222-3333-4444-555555555555",
            "common",
            False,
        ),
        ("Authentication=ActiveDirectoryMSI;UID=not-a-uuid", "test-tenant", False),
        (
            "Authentication=ActiveDirectoryMSI;UID=00000000-0000-0000-0000-000000000000",
            "test-tenant",
            False,
        ),
        (
            "Authentication=ActiveDirectoryMSI;UID=11111111-2222-3333-4444-555555555555;"
            "PWD=pass",
            "test-tenant",
            False,
        ),
        ("Authentication=ActiveDirectoryDefault", "test-tenant", False),
        ("UID=user;PWD=pass", "test-tenant", False),
        (
            "Authentication=ActiveDirectoryMSI;UID=11111111-2222-3333-4444-555555555555",
            "test-tenant",
            True,
        ),
        ("Authentication=ActiveDirectoryMSI", "test-tenant", False),
        (
            "Authentication=ActiveDirectoryMSI;UID=11111111-2222-3333-4444-555555555555",
            "test-tenant",
            "without-pool",
        ),
    ),
    ids=(
        "missing-tenant",
        "empty-tenant",
        "reserved-tenant",
        "malformed-client",
        "nil-client",
        "password",
        "other-entra-mode",
        "sql-password-with-tenant",
        "custom-provider",
        "system-assigned",
        "without-pool",
    ),
)
async def test_pooled_managed_identity_rejects_invalid_arguments_before_io(
    monkeypatch, authentication, tenant, provider
):
    constructed = Mock(side_effect=AssertionError("credential construction reached"))
    aio = ModuleType("azure.identity.aio")
    for name in (
        "DefaultAzureCredential",
        "ManagedIdentityCredential",
        "ClientSecretCredential",
    ):
        setattr(aio, name, constructed)
    monkeypatch.setitem(sys.modules, "azure.identity.aio", aio)

    loopback = "127.0.0.1"  # DevSkim: ignore DS162092 - loopback-only preflight probe
    listener = socket.socket()
    listener.setblocking(False)
    listener.bind((loopback, 0))
    listener.listen()
    port = listener.getsockname()[1]
    pool = _AsyncPool(acquire_timeout=1, cleanup_timeout=1, shutdown_timeout=1)

    class ForbiddenProvider:
        async def get_token(self, _scope):
            pytest.fail("token provider reached")

    try:
        with pytest.raises(InterfaceError):
            await _AsyncConnection.connect(
                f"Server={loopback},{port};Database=master;{authentication}",
                pool=None if provider == "without-pool" else pool,
                managed_identity_tenant=tenant,
                token_provider=ForbiddenProvider() if provider is True else None,
            )
        try:
            connected, _ = await asyncio.wait_for(
                asyncio.get_running_loop().sock_accept(listener),
                timeout=0.25,
            )
        except asyncio.TimeoutError:
            pass
        else:
            connected.close()
            pytest.fail("invalid pooled identity configuration opened a socket")
        constructed.assert_not_called()
    finally:
        listener.close()
        await pool.aclose()


@pytest.mark.asyncio
@requires_native_pool
async def test_pooled_context_and_close_preserve_transaction_intent(async_connection_string):
    async with _pool_table(async_connection_string) as (pool, table):
        async with await _AsyncConnection.connect(async_connection_string, pool=pool) as clean:
            await _execute(clean, f"INSERT INTO {table} VALUES (1)")

        class BlockError(Exception):
            pass

        with pytest.raises(BlockError):
            async with await _AsyncConnection.connect(
                async_connection_string,
                pool=pool,
            ) as failed:
                await _execute(failed, f"INSERT INTO {table} VALUES (2)")
                raise BlockError("rollback this block")

        explicit = await _AsyncConnection.connect(async_connection_string, pool=pool)
        await _execute(explicit, f"INSERT INTO {table} VALUES (3)")
        await explicit.close()

        assert await _table_values(async_connection_string, pool, table) == [1]


@pytest.mark.asyncio
@requires_native_pool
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
@requires_native_pool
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
@requires_native_pool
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
@requires_native_pool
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

    def __init__(self, cursor, failure=None):
        self.cursor = cursor
        self.failure = failure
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

    def _cancel_and_settle(self):
        if self.failure == "hook":
            raise RuntimeError("native recovery could not start")
        return self._settle()

    async def _settle(self):
        self.settling.set()
        await self.release.wait()
        if self.failure is not None:
            raise RuntimeError("native recovery failed")
        self.settled = True


class SettlingNativeCursor:
    description = [("old_value", int, None, None, None, None, True)]
    rowcount = -1

    def __init__(self, failure=None):
        self.operation = GatedNativeOperation(self, failure)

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
    cursor, task, outcome = await _start_settling_operation(native, operation)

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
    assert outcome["cause"] is None
    _assert_reconciled(cursor, expected_description)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ("hook", "awaited", "after-second-cancel"))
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
async def test_failed_settlement_preserves_cancellation_and_reconciles(
    operation, expected_description, failure
):
    native = SettlingNativeCursor("hook" if failure == "hook" else "settle")
    cursor, task, outcome = await _start_settling_operation(native, operation)

    task.cancel()
    if failure != "hook":
        await asyncio.wait_for(native.operation.settling.wait(), 1)
        native.operation.release.set()
        if failure == "after-second-cancel":
            # Settlement fails first, then the caller is cancelled again before resuming.
            task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert not native.operation.settled
    # Unrecognized native errors pass through translation unchanged.
    assert isinstance(outcome["cause"], RuntimeError)
    assert "native recovery" in str(outcome["cause"])
    _assert_reconciled(cursor, expected_description)


async def _start_settling_operation(native, operation):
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
    outcome = {}

    async def run():
        try:
            return await calls[operation]()
        except asyncio.CancelledError as error:
            # Inspect the driver's exception before asyncio can replace it at the task boundary.
            outcome["cause"] = error.__cause__
            raise

    task = asyncio.create_task(run())
    await asyncio.wait_for(native.operation.started.wait(), 1)
    return cursor, task, outcome


def _assert_reconciled(cursor, expected_description):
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


# Doc 2 section 8.2 scenario matrix (SQL-password scope).


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("field", "value"),
    (
        ("max_size", 0),
        ("max_size", -1),
        ("max_size", True),
        ("max_size", 1.5),
        ("max_waiting", 0),
        ("max_waiting", -1),
        ("max_waiting", True),
        ("max_waiting", 1.5),
        ("acquire_timeout", 0),
        ("acquire_timeout", -1),
        ("acquire_timeout", True),
        ("acquire_timeout", float("inf")),
        ("cleanup_timeout", 0),
        ("cleanup_timeout", float("nan")),
        ("shutdown_timeout", 0),
        ("shutdown_timeout", "5"),
        ("idle_timeout", -1),
        ("idle_timeout", True),
        ("idle_timeout", float("nan")),
    ),
)
@requires_native_pool
async def test_pool_configuration_rejects_invalid_values(field, value):
    config = {"acquire_timeout": 1, "cleanup_timeout": 1, "shutdown_timeout": 1, field: value}
    with pytest.raises(InterfaceError, match=field):
        _AsyncPool(**config)


def test_pool_timeouts_default_to_30_5_30():
    with patch(
        "mssql_python.async_query.async_pool.load_py_core",
        return_value=SimpleNamespace(_AsyncPool=FakeNativePool),
    ):
        pool = _AsyncPool()
    config = pool._native_pool.config
    assert (config["acquire_timeout"], config["cleanup_timeout"], config["shutdown_timeout"]) == (
        30,
        5,
        30,
    )
    assert pool._acquire_timeout == 30.0


@pytest.mark.asyncio
@requires_native_pool
async def test_native_pool_accepts_default_timeouts():
    await _AsyncPool().aclose()


@pytest.mark.asyncio
@requires_native_pool
async def test_gather_above_max_size_respects_capacity_and_keeps_loop_responsive(
    async_connection_string,
):
    pool = _AsyncPool(acquire_timeout=30, cleanup_timeout=10, shutdown_timeout=10, max_size=2)
    loop = asyncio.get_running_loop()
    active = peak = 0
    sessions = set()
    ticks = []
    stop = asyncio.Event()

    async def ticker():
        while not stop.is_set():
            ticks.append(loop.time())
            await asyncio.sleep(0.01)

    async def borrow():
        nonlocal active, peak
        connection = await _AsyncConnection.connect(
            async_connection_string, autocommit=True, pool=pool
        )
        active += 1
        peak = max(peak, active)
        try:
            sessions.add(await _scalar(connection, "WAITFOR DELAY '00:00:00.050'; SELECT @@SPID"))
        finally:
            active -= 1
            await connection.close()

    ticking = asyncio.create_task(ticker())
    try:
        await asyncio.gather(*(borrow() for _ in range(12)))
    finally:
        stop.set()
        await ticking
        await pool.aclose()

    assert peak <= 2
    assert len(sessions) <= 2
    assert max(later - earlier for earlier, later in zip(ticks, ticks[1:])) < 0.25


@pytest.mark.asyncio
@requires_native_pool
async def test_acquire_timeout_removes_waiter_and_retry_reenters_at_queue_tail(
    async_connection_string,
):
    pool = _AsyncPool(
        acquire_timeout=5,
        cleanup_timeout=5,
        shutdown_timeout=5,
        max_size=1,
        max_waiting=1,
    )
    held = await _AsyncConnection.connect(async_connection_string, pool=pool)
    second = None
    try:
        first = asyncio.create_task(
            _AsyncConnection.connect(async_connection_string, pool=pool, acquire_timeout=0.3)
        )
        await asyncio.sleep(0.05)
        with pytest.raises(OperationalError) as full:
            await _AsyncConnection.connect(async_connection_string, pool=pool)
        assert full.value.pool_reason == "WaitQueueFull"

        with pytest.raises(OperationalError) as timed_out:
            await first
        assert timed_out.value.pool_reason == "AcquireTimeout"

        second = asyncio.create_task(_AsyncConnection.connect(async_connection_string, pool=pool))
        await asyncio.sleep(0.05)
        assert not second.done()
        with pytest.raises(OperationalError) as retry:
            await _AsyncConnection.connect(async_connection_string, pool=pool, acquire_timeout=0.3)
        assert retry.value.pool_reason == "WaitQueueFull"

        await held.close()
        held = None
        replacement = await asyncio.wait_for(second, 5)
        await replacement.close()
    finally:
        if held is not None:
            await held.close()
        if second is not None and not second.done():
            second.cancel()
            with suppress(BaseException):
                await second
        await pool.aclose()


@pytest.mark.asyncio
@requires_native_pool
async def test_capacity_and_queue_limit_are_scoped_per_key(async_connection_string):
    _skip_on_azure_sql_database(async_connection_string, "cannot connect to tempdb")
    pool = _AsyncPool(
        acquire_timeout=5,
        cleanup_timeout=5,
        shutdown_timeout=5,
        max_size=1,
        max_waiting=1,
    )
    master = _with_options(async_connection_string, database="master")
    tempdb = _with_options(async_connection_string, database="tempdb")
    held_master = await _AsyncConnection.connect(master, pool=pool)
    held_tempdb = None
    waiters = []
    try:
        waiters.append(asyncio.create_task(_AsyncConnection.connect(master, pool=pool)))
        await asyncio.sleep(0.05)
        with pytest.raises(OperationalError) as full:
            await _AsyncConnection.connect(master, pool=pool)
        assert full.value.pool_reason == "WaitQueueFull"

        held_tempdb = await asyncio.wait_for(_AsyncConnection.connect(tempdb, pool=pool), 2)
        waiters.append(asyncio.create_task(_AsyncConnection.connect(tempdb, pool=pool)))
        await asyncio.sleep(0.05)
        assert not waiters[1].done()

        await held_master.close()
        held_master = None
        await held_tempdb.close()
        held_tempdb = None
        for connection in await asyncio.wait_for(asyncio.gather(*waiters), 5):
            await connection.close()
    finally:
        for connection in (held_master, held_tempdb):
            if connection is not None:
                await connection.close()
        for waiter in waiters:
            if not waiter.done():
                waiter.cancel()
            with suppress(BaseException):
                connection = await waiter
                await connection.close()
        await pool.aclose()


@pytest.mark.asyncio
@requires_native_pool
async def test_raw_begin_under_autocommit_is_rolled_back_on_return(async_connection_string):
    async with _pool_table(async_connection_string) as (pool, table):
        async with await _AsyncConnection.connect(
            async_connection_string, autocommit=True, pool=pool
        ) as connection:
            await _execute(connection, f"BEGIN TRANSACTION; INSERT INTO {table} VALUES (1)")

        next_borrower = await _AsyncConnection.connect(
            async_connection_string, autocommit=True, pool=pool
        )
        try:
            assert await _scalar(next_borrower, "SELECT @@TRANCOUNT") == 0
            assert await _scalar(next_borrower, f"SELECT COUNT(*) FROM {table}") == 0
        finally:
            await next_borrower.close()


@pytest.mark.asyncio
@requires_native_pool
async def test_unread_results_are_drained_before_clean_exit_commit(async_connection_string):
    async with _pool_table(async_connection_string) as (pool, table):
        async with await _AsyncConnection.connect(async_connection_string, pool=pool) as connection:
            cursor = connection.cursor()
            await cursor.execute(
                f"INSERT INTO {table} VALUES (1); SELECT 1; SELECT 2", use_prepare=False
            )

        assert await _table_values(async_connection_string, pool, table) == [1]


@pytest.mark.asyncio
@requires_native_pool
async def test_delayed_error_while_draining_prevents_clean_exit_commit(async_connection_string):
    async with _pool_table(async_connection_string) as (pool, table):
        executed = False
        with pytest.raises(DatabaseError):
            async with await _AsyncConnection.connect(
                async_connection_string, pool=pool
            ) as connection:
                cursor = connection.cursor()
                await cursor.execute(
                    f"INSERT INTO {table} VALUES (1); SELECT 1; SELECT 1/0", use_prepare=False
                )
                executed = True

        assert executed
        assert await _table_values(async_connection_string, pool, table) == []


@pytest.mark.asyncio
@requires_native_pool
async def test_cancelled_close_stays_closed_and_restores_capacity(async_connection_string):
    pool = _AsyncPool(acquire_timeout=5, cleanup_timeout=5, shutdown_timeout=5, max_size=1)
    connection = await _AsyncConnection.connect(async_connection_string, pool=pool)
    # An unread result gives close real drain work in flight when it is cancelled.
    cursor = connection.cursor()
    await cursor.execute(
        "SELECT TOP 100000 a.object_id FROM sys.all_objects a CROSS JOIN sys.all_objects b",
        use_prepare=False,
    )
    closing = asyncio.create_task(connection.close())
    await asyncio.sleep(0)
    assert not closing.done()
    assert closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing

    assert connection.closed
    replacement = await asyncio.wait_for(
        _AsyncConnection.connect(async_connection_string, pool=pool), 5
    )
    try:
        assert await _scalar(replacement, "SELECT 1") == 1
    finally:
        await replacement.close()
        await pool.aclose()


@pytest.mark.asyncio
@requires_native_pool
async def test_retained_cursor_outlives_connection_reference_and_last_owner_discards(
    async_connection_string,
):
    pool = _AsyncPool(acquire_timeout=5, cleanup_timeout=5, shutdown_timeout=5, max_size=1)
    connection = await _AsyncConnection.connect(async_connection_string, autocommit=True, pool=pool)
    first_connection_id = await _physical_connection_id(connection)
    cursor = connection.cursor()
    del connection
    gc.collect()

    await cursor.execute("SELECT 1", use_prepare=False)
    assert (await cursor.fetchone())[0] == 1
    await cursor.close()
    del cursor
    gc.collect()

    replacement = await asyncio.wait_for(
        _AsyncConnection.connect(async_connection_string, autocommit=True, pool=pool), 5
    )
    try:
        assert await _physical_connection_id(replacement) != first_connection_id
    finally:
        await replacement.close()
        await pool.aclose()


@pytest.mark.asyncio
@requires_native_pool
async def test_closing_one_cursor_keeps_sibling_usable(async_connection_string):
    pool = _AsyncPool(acquire_timeout=5, cleanup_timeout=5, shutdown_timeout=5)
    connection = await _AsyncConnection.connect(async_connection_string, pool=pool)
    try:
        closed = connection.cursor()
        sibling = connection.cursor()
        await closed.execute("SELECT 1", use_prepare=False)
        await closed.close()
        await sibling.execute("SELECT 2", use_prepare=False)
        assert (await sibling.fetchone())[0] == 2
        await sibling.close()
    finally:
        await connection.close()
        await pool.aclose()


@requires_native_pool
def test_repeated_asyncio_run_uses_independent_pools(async_connection_string):
    async def scenario():
        pool = _AsyncPool(acquire_timeout=5, cleanup_timeout=5, shutdown_timeout=5)
        try:
            connection = await _AsyncConnection.connect(async_connection_string, pool=pool)
            try:
                return await _scalar(connection, "SELECT 1")
            finally:
                await connection.close()
        finally:
            await pool.aclose()

    assert asyncio.run(scenario()) == 1
    assert asyncio.run(scenario()) == 1


@pytest.mark.asyncio
@requires_native_pool
async def test_disable_discards_idle_and_reenable_resumes_reuse(async_connection_string):
    pool = _AsyncPool(acquire_timeout=5, cleanup_timeout=5, shutdown_timeout=5, max_size=1)

    async def borrow():
        connection = await _AsyncConnection.connect(
            async_connection_string, autocommit=True, pool=pool
        )
        try:
            return await _physical_connection_id(connection)
        finally:
            await connection.close()

    try:
        idle = await borrow()
        pool.disable()
        direct = await borrow()
        pool.enable()
        pooled = await borrow()
        reused = await borrow()
    finally:
        await pool.aclose()

    assert direct != idle
    assert pooled not in (idle, direct)
    assert reused == pooled


@pytest.mark.asyncio
@requires_native_pool
@pytest.mark.skipif(
    _native_pools_token_provider(),
    reason="installed mssql-python-rs pools token providers",
)
async def test_pool_rejects_token_provider_before_io():
    class Provider:
        async def get_token(self, scope):
            raise AssertionError("pooled connect must not request a token")

    pool = _AsyncPool(acquire_timeout=1, cleanup_timeout=1, shutdown_timeout=1)
    try:
        with pytest.raises(InterfaceError, match="SQL password"):
            await _AsyncConnection.connect(
                "Server=test-server.example.invalid",
                pool=pool,
                token_provider=Provider(),
            )
    finally:
        await pool.aclose()


@pytest.mark.asyncio
@requires_pooled_token_provider
@pytest.mark.parametrize("disabled", (False, True), ids=("enabled", "disabled"))
@pytest.mark.parametrize(
    ("options", "arguments"),
    (
        (";Authentication=ActiveDirectoryMSI;UID=11111111-2222-3333-4444-555555555555", {}),
        (";Authentication=ActiveDirectoryDefault", {}),
        (";Authentication=ActiveDirectoryServicePrincipal;UID=client;PWD=pass", {}),
        (";Authentication=SqlPassword", {}),
        (";UID=user;PWD=pass", {}),
        (";UID=user", {}),
        (";PWD=pass", {}),
        (";Trusted_Connection=Yes", {}),
        (";ConnectRetryCount=1", {}),
        ("", {"managed_identity_tenant": "test-tenant"}),
        pytest.param(
            "",
            {"entra_tenant": "test-tenant"},
            marks=pytest.mark.skipif(
                not _native_pools_entra_tenant(),
                reason="installed mssql-python-rs predates entra_tenant",
            ),
        ),
    ),
    ids=(
        "managed-identity",
        "default",
        "service-principal",
        "sql-password-mode",
        "sql-login",
        "uid",
        "pwd",
        "trusted",
        "retry-count",
        "managed-identity-tenant",
        "entra-tenant",
    ),
)
async def test_pooled_token_provider_rejects_invalid_combinations_before_io(
    monkeypatch, options, arguments, disabled
):
    constructed = Mock(side_effect=AssertionError("credential construction reached"))
    aio = ModuleType("azure.identity.aio")
    for name in (
        "DefaultAzureCredential",
        "ManagedIdentityCredential",
        "ClientSecretCredential",
    ):
        setattr(aio, name, constructed)
    monkeypatch.setitem(sys.modules, "azure.identity.aio", aio)

    loopback = "127.0.0.1"  # DevSkim: ignore DS162092 - loopback-only preflight probe
    listener = socket.socket()
    listener.setblocking(False)
    listener.bind((loopback, 0))
    listener.listen()
    port = listener.getsockname()[1]
    pool = _AsyncPool(acquire_timeout=1, cleanup_timeout=1, shutdown_timeout=1)
    if disabled:
        pool.disable()

    class ForbiddenProvider:
        def get_token(self, _scope):
            pytest.fail("token provider reached")

        async def close(self):
            pytest.fail("caller-owned token provider closed")

    try:
        with pytest.raises(InterfaceError):
            await _AsyncConnection.connect(
                f"Server={loopback},{port};Database=master{options}",
                pool=pool,
                token_provider=ForbiddenProvider(),
                **arguments,
            )
        try:
            connected, _ = await asyncio.wait_for(
                asyncio.get_running_loop().sock_accept(listener),
                timeout=0.25,
            )
        except asyncio.TimeoutError:
            pass
        else:
            connected.close()
            pytest.fail("invalid pooled token provider configuration opened a socket")
        constructed.assert_not_called()
    finally:
        listener.close()
        await pool.aclose()


@pytest.mark.asyncio
@requires_pooled_default
@pytest.mark.parametrize("disabled", (False, True), ids=("enabled", "disabled"))
@pytest.mark.parametrize(
    ("options", "arguments"),
    (
        ("", {}),
        ("", {"entra_tenant": ""}),
        ("", {"entra_tenant": "common"}),
        ("", {"entra_tenant": "Organizations"}),
        ("", {"entra_tenant": "consumers"}),
        ("", {"entra_tenant": "tenant/other"}),
        ("", {"managed_identity_tenant": "test-tenant"}),
        ("", {"entra_tenant": "test-tenant", "managed_identity_tenant": "test-tenant"}),
        (
            "",
            {
                "entra_tenant": "test-tenant",
                "managed_identity_principal_id": "31111111-2222-3333-4444-555555555555",
            },
        ),
        (";UID=11111111-2222-3333-4444-555555555555", {"entra_tenant": "test-tenant"}),
        (";PWD=default-password", {"entra_tenant": "test-tenant"}),
        (";ConnectRetryCount=1", {"entra_tenant": "test-tenant"}),
        ("", {"entra_tenant": "test-tenant", "token_provider": True}),
        ("", {"token_provider": True}),
        ("", {"entra_tenant": "test-tenant", "pool": None}),
    ),
    ids=(
        "missing-tenant",
        "empty-tenant",
        "common",
        "organizations",
        "consumers",
        "path-tenant",
        "managed-identity-alias",
        "both-tenants",
        "principal-id",
        "uid",
        "pwd",
        "retry-count",
        "provider-and-tenant",
        "provider",
        "without-pool",
    ),
)
async def test_pooled_default_rejects_invalid_combinations_before_io(
    monkeypatch, options, arguments, disabled
):
    constructed = Mock(side_effect=AssertionError("credential construction reached"))
    aio = ModuleType("azure.identity.aio")
    for name in (
        "DefaultAzureCredential",
        "ManagedIdentityCredential",
        "ClientSecretCredential",
    ):
        setattr(aio, name, constructed)
    monkeypatch.setitem(sys.modules, "azure.identity.aio", aio)

    loopback = "127.0.0.1"  # DevSkim: ignore DS162092 - loopback-only preflight probe
    listener = socket.socket()
    listener.setblocking(False)
    listener.bind((loopback, 0))
    listener.listen()
    port = listener.getsockname()[1]
    pool = _AsyncPool(acquire_timeout=1, cleanup_timeout=1, shutdown_timeout=1)
    if disabled:
        pool.disable()

    class ForbiddenProvider:
        def get_token(self, _scope):
            pytest.fail("token provider reached")

    arguments = dict(arguments)
    if arguments.pop("token_provider", False):
        arguments["token_provider"] = ForbiddenProvider()
    arguments.setdefault("pool", pool)
    try:
        with pytest.raises(InterfaceError):
            await _AsyncConnection.connect(
                f"Server={loopback},{port};Database=master;"
                f"Authentication=ActiveDirectoryDefault{options}",
                **arguments,
            )
        try:
            connected, _ = await asyncio.wait_for(
                asyncio.get_running_loop().sock_accept(listener),
                timeout=0.25,
            )
        except asyncio.TimeoutError:
            pass
        else:
            connected.close()
            pytest.fail("invalid pooled Default configuration opened a socket")
        constructed.assert_not_called()
    finally:
        listener.close()
        await pool.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("pooled", (True, False), ids=("pooled", "direct"))
@pytest.mark.parametrize(
    "authentication",
    ("ActiveDirectoryDefault", "activedirectorydefault"),
    ids=("exact", "casefold"),
)
async def test_default_rejects_managed_identity_principal_id_before_native(
    monkeypatch, pooled, authentication
):
    constructed = Mock(side_effect=AssertionError("credential construction reached"))
    aio = ModuleType("azure.identity.aio")
    setattr(aio, "DefaultAzureCredential", constructed)
    monkeypatch.setitem(sys.modules, "azure.identity.aio", aio)
    load = Mock(side_effect=AssertionError("native runtime loaded"))
    arguments = {"managed_identity_principal_id": "31111111-2222-3333-4444-555555555555"}
    if pooled:
        pool = object.__new__(_AsyncPool)
        pool._native_pool = FakeNativePool()
        pool._acquire_timeout = 10.0
        arguments.update(pool=pool, entra_tenant="test-tenant")

    with patch("mssql_python.async_query.async_connection.load_py_core", load):
        with pytest.raises(InterfaceError, match="managed_identity_principal_id"):
            await _AsyncConnection.connect(
                f"Server=test-server.example.invalid;Authentication={authentication}",
                **arguments,
            )

    load.assert_not_called()
    constructed.assert_not_called()


@pytest.mark.asyncio
@requires_native_pool
async def test_disable_keeps_checked_out_connections_usable(async_connection_string):
    pool = _AsyncPool(acquire_timeout=5, cleanup_timeout=5, shutdown_timeout=5)
    borrowed = await _AsyncConnection.connect(async_connection_string, pool=pool)
    try:
        pool.disable()
        assert await _scalar(borrowed, "SELECT 1") == 1
    finally:
        await borrowed.close()
        await pool.aclose()


@pytest.mark.asyncio
@requires_native_pool
async def test_isolation_level_applies_per_checkout_and_resets(async_connection_string):
    level_query = (
        "SELECT transaction_isolation_level FROM sys.dm_exec_sessions WHERE session_id = @@SPID"
    )
    pool = _AsyncPool(acquire_timeout=5, cleanup_timeout=5, shutdown_timeout=5, max_size=1)
    try:
        serializable = await _AsyncConnection.connect(
            async_connection_string,
            autocommit=True,
            pool=pool,
            isolation_level="SERIALIZABLE",
        )
        first_connection_id = await _physical_connection_id(serializable)
        assert await _scalar(serializable, level_query) == 4
        await serializable.close()

        default = await _AsyncConnection.connect(
            async_connection_string, autocommit=True, pool=pool
        )
        try:
            assert await _physical_connection_id(default) == first_connection_id
            assert await _scalar(default, level_query) == 2
        finally:
            await default.close()

        with pytest.raises(InterfaceError, match="isolation_level"):
            await _AsyncConnection.connect(
                async_connection_string, pool=pool, isolation_level="CHAOS"
            )
    finally:
        await pool.aclose()

    direct = await _AsyncConnection.connect(
        async_connection_string, autocommit=True, isolation_level="REPEATABLE READ"
    )
    try:
        assert await _scalar(direct, level_query) == 3
    finally:
        await direct.close()


# Pool-key partitioning. Rust owns the canonical key; these tests prove the
# Python adaptation forwards every field that key covers and that live
# connections partition and reuse accordingly.

# Mirrors STRING_OPTIONS and INTEGER_OPTIONS in mssql-py-core's connection_key,
# whose every_accepted_option_has_a_partition_or_equivalence_case test covers each.
NATIVE_POOL_KEY_FIELDS = {
    "application_intent",
    "application_name",
    "authentication",
    "connect_retry_count",
    "connect_retry_interval",
    "connect_timeout",
    "database",
    "encryption",
    "host_name_in_certificate",
    "ip_address_preference",
    "keep_alive",
    "keep_alive_interval",
    "multi_subnet_failover",
    "packet_size",
    "password",
    "server",
    "server_certificate",
    "server_spn",
    "trust_server_certificate",
    "trusted_connection",
    "user_name",
}


def test_async_adaptation_forwards_exactly_the_native_pool_key_fields():
    forwarded = set(_PYCORE_CONNECTION_KEY_MAP.values()) | {"connect_timeout"}
    assert forwarded == NATIVE_POOL_KEY_FIELDS


def _toggled_encryption(params):
    current = params.get("encrypt", "").lower()
    return {
        "encrypt": "yes" if current in ("no", "false", "optional") else "no",
        "trustservercertificate": "yes",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("variant", "timeout"),
    (
        ({"database": "tempdb"}, 0),
        ({"app": "mssql-python-pool-key"}, 0),
        ({"applicationintent": "ReadOnly"}, 0),
        (_toggled_encryption, 0),
        ({"packetsize": "8192"}, 0),
        ({"keepalive": "45"}, 0),
        ({"keepaliveinterval": "2"}, 0),
        ({"connectretryinterval": "11"}, 0),
        ({}, 17),
    ),
    ids=(
        "database",
        "app",
        "intent",
        "encrypt",
        "packet",
        "keepalive",
        "keepinterval",
        "retryinterval",
        "login-timeout",
    ),
)
@requires_native_pool
async def test_connection_option_changes_partition_physical_reuse(
    async_connection_string, variant, timeout
):
    params = _ConnectionStringParser()._parse(async_connection_string)
    options = variant(params) if callable(variant) else variant
    if "database" in options:
        _skip_on_azure_sql_database(async_connection_string, "cannot connect to tempdb")
    current = {_canonical_key(key): value for key, value in params.items()}
    if options and all(current.get(_canonical_key(key)) == value for key, value in options.items()):
        pytest.skip("connection string already uses the variant value")
    variant_string = _with_options(async_connection_string, **options)
    pool = _AsyncPool(acquire_timeout=10, cleanup_timeout=5, shutdown_timeout=5)
    try:
        base_id = await _borrow_physical_id(async_connection_string, pool)
        variant_id = await _borrow_physical_id(variant_string, pool, timeout=timeout)
        assert variant_id != base_id
        assert await _borrow_physical_id(async_connection_string, pool) == base_id
        assert await _borrow_physical_id(variant_string, pool, timeout=timeout) == variant_id
    finally:
        await pool.aclose()


@pytest.mark.asyncio
@requires_native_pool
async def test_server_endpoint_partitions_physical_reuse(async_connection_string):
    _skip_on_azure_sql_database(async_connection_string, "gateway routing needs the server name")
    params = _ConnectionStringParser()._parse(async_connection_string)
    server = params.get("server") or params.get("addr") or params.get("address")
    host = server.removeprefix("tcp:").split(",")[0].split("\\")[0]
    try:
        address = socket.gethostbyname(host)
    except OSError:
        pytest.skip("server host does not resolve locally")
    if address == host:
        pytest.skip("server is already addressed by IP")
    variant = _with_options(async_connection_string, server=server.replace(host, address, 1))
    pool = _AsyncPool(acquire_timeout=10, cleanup_timeout=5, shutdown_timeout=5)
    try:
        base_id = await _borrow_physical_id(async_connection_string, pool)
        assert await _borrow_physical_id(variant, pool) != base_id
        assert await _borrow_physical_id(async_connection_string, pool) == base_id
    finally:
        await pool.aclose()


@pytest.mark.asyncio
@requires_native_pool
async def test_per_lease_settings_share_one_physical_connection(async_connection_string):
    pool = _AsyncPool(acquire_timeout=10, cleanup_timeout=5, shutdown_timeout=5, max_size=1)
    try:
        base_id = await _borrow_physical_id(async_connection_string, pool)
        assert await _borrow_physical_id(async_connection_string, pool, autocommit=False) == base_id
        assert (
            await _borrow_physical_id(async_connection_string, pool, isolation_level="SERIALIZABLE")
            == base_id
        )
    finally:
        await pool.aclose()


@pytest.mark.asyncio
@requires_native_pool
async def test_wrong_password_never_reuses_pooled_session(async_connection_string):
    params = _ConnectionStringParser()._parse(async_connection_string)
    if not params.get("pwd"):
        pytest.skip("requires SQL password authentication")
    wrong = _with_options(async_connection_string, pwd=params["pwd"] + "-wrong")
    pool = _AsyncPool(acquire_timeout=10, cleanup_timeout=5, shutdown_timeout=5)
    try:
        base_id = await _borrow_physical_id(async_connection_string, pool)
        with pytest.raises(Error):
            await _AsyncConnection.connect(wrong, pool=pool)
        assert await _borrow_physical_id(async_connection_string, pool) == base_id
    finally:
        await pool.aclose()


@pytest.mark.asyncio
@requires_native_pool
async def test_different_sql_login_gets_its_own_session(async_connection_string):
    _skip_on_azure_sql_database(async_connection_string, "server logins are managed differently")
    login = f"pool_key_{uuid4().hex[:12]}"
    password = f"Pk1!{uuid4().hex}"
    master = _with_options(async_connection_string, database="master")
    admin = await _AsyncConnection.connect(master, autocommit=True)
    try:
        try:
            await _execute(
                admin,
                f"CREATE LOGIN [{login}] WITH PASSWORD = N'{password}', CHECK_POLICY = OFF",
            )
        except Error as error:
            if "permission" in str(error).lower():
                pytest.skip("requires permission to create a SQL login")
            raise
        other = _with_options(master, uid=login, pwd=password)
        pool = _AsyncPool(acquire_timeout=10, cleanup_timeout=5, shutdown_timeout=5)
        try:
            base_id = await _borrow_physical_id(master, pool)
            base_login = await _borrow_scalar(master, pool, "SELECT SUSER_SNAME()")
            assert await _borrow_scalar(other, pool, "SELECT SUSER_SNAME()") == login
            assert await _borrow_scalar(master, pool, "SELECT SUSER_SNAME()") == base_login
            assert await _borrow_physical_id(master, pool) == base_id
        finally:
            await pool.aclose()
    finally:
        for _ in range(10):
            try:
                await _execute(admin, f"IF SUSER_ID(N'{login}') IS NOT NULL DROP LOGIN [{login}]")
                break
            except Error:
                await asyncio.sleep(0.2)
        await admin.close()


# Sync/async parity through pooled connections.

PARITY_QUERY = (
    "SELECT CAST(42 AS int) AS i, CAST(9007199254740993 AS bigint) AS b, "
    "CAST(12.345 AS decimal(10,3)) AS d, N'h\u00e9llo' AS s, CAST(NULL AS int) AS n, "
    "CAST(1 AS bit) AS f, CAST('2024-01-02T03:04:05.1234567' AS datetime2) AS dt, "
    "CAST(0x0102 AS varbinary(4)) AS vb, "
    "CAST('6F9619FF-8B86-D011-B42D-00C04FC964FF' AS uniqueidentifier) AS u, "
    "CAST(1.5 AS float) AS fl"
)


@pytest.mark.asyncio
@requires_native_pool
async def test_pooled_results_match_direct_async_and_sync(async_connection_string):
    sync_connection = connect(async_connection_string)
    try:
        sync_cursor = sync_connection.cursor()
        sync_cursor.execute(PARITY_QUERY)
        expected = (tuple(sync_cursor.fetchone()), [col[:2] for col in sync_cursor.description])
    finally:
        sync_connection.close()

    async def observe(**options):
        connection = await _AsyncConnection.connect(async_connection_string, **options)
        cursor = connection.cursor()
        try:
            await cursor.execute(PARITY_QUERY, use_prepare=False)
            return (tuple(await cursor.fetchone()), [col[:2] for col in cursor.description])
        finally:
            await cursor.close()
            await connection.close()

    pool = _AsyncPool(acquire_timeout=10, cleanup_timeout=5, shutdown_timeout=5, max_size=1)
    try:
        assert await observe() == expected
        assert await observe(pool=pool) == expected
        assert await observe(pool=pool) == expected
    finally:
        await pool.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("operation", "sync_matches"),
    (
        ("SELECT 1/0", True),
        ("SELECT * FROM pool_parity_missing_table", True),
        # Direct async already maps severity-16 RAISERROR to DatabaseError while
        # sync maps it to ProgrammingError; pooling must match direct async.
        ("RAISERROR('pool parity', 16, 1)", False),
    ),
)
@requires_native_pool
async def test_pooled_sql_errors_match_direct_async_and_sync(
    async_connection_string, operation, sync_matches
):
    def sync_error():
        connection = connect(async_connection_string)
        try:
            with pytest.raises(Error) as caught:
                cursor = connection.cursor()
                cursor.execute(operation)
                cursor.fetchall()
            return type(caught.value)
        finally:
            connection.close()

    async def async_error(**options):
        connection = await _AsyncConnection.connect(async_connection_string, **options)
        cursor = connection.cursor()
        try:
            with pytest.raises(Error) as caught:
                await cursor.execute(operation, use_prepare=False)
                await cursor.fetchall()
            return type(caught.value)
        finally:
            await cursor.close()
            await connection.close()

    pool = _AsyncPool(acquire_timeout=10, cleanup_timeout=5, shutdown_timeout=5, max_size=1)
    try:
        direct = await async_error()
        assert await async_error(pool=pool) is direct
        assert await _borrow_scalar(async_connection_string, pool, "SELECT 1") == 1
    finally:
        await pool.aclose()
    if sync_matches:
        assert sync_error() is direct


@pytest.mark.asyncio
@requires_native_pool
async def test_pooled_transaction_outcomes_and_rowcount_match_sync(async_connection_string):
    table = f"pool_parity_{uuid4().hex}"

    def sync_sequence():
        setup = connect(async_connection_string, autocommit=True)
        setup.cursor().execute(f"CREATE TABLE {table} (id int NOT NULL)")
        setup.close()
        connection = connect(async_connection_string)
        cursor = connection.cursor()
        cursor.execute(f"INSERT INTO {table} VALUES (1), (2), (3)")
        rowcount = cursor.rowcount
        connection.commit()
        cursor.execute(f"INSERT INTO {table} VALUES (4)")
        connection.rollback()
        cursor.execute(f"INSERT INTO {table} VALUES (5)")
        connection.close()
        with connect(async_connection_string) as connection:
            connection.cursor().execute(f"INSERT INTO {table} VALUES (6)")
        with suppress(RuntimeError):
            with connect(async_connection_string) as connection:
                connection.cursor().execute(f"INSERT INTO {table} VALUES (7)")
                raise RuntimeError("rollback")
        check = connect(async_connection_string, autocommit=True)
        try:
            cursor = check.cursor()
            cursor.execute(f"SELECT id FROM {table} ORDER BY id")
            values = [row[0] for row in cursor.fetchall()]
            cursor.execute(f"DROP TABLE {table}")
        finally:
            check.close()
        return rowcount, values

    async def async_sequence(pool):
        async with _pool_table(async_connection_string) as (_, async_table):
            connection = await _AsyncConnection.connect(async_connection_string, pool=pool)
            cursor = connection.cursor()
            await cursor.execute(
                f"INSERT INTO {async_table} VALUES (1), (2), (3)", use_prepare=False
            )
            rowcount = cursor.rowcount
            await connection.commit()
            await cursor.execute(f"INSERT INTO {async_table} VALUES (4)", use_prepare=False)
            await connection.rollback()
            await cursor.execute(f"INSERT INTO {async_table} VALUES (5)", use_prepare=False)
            await connection.close()
            async with await _AsyncConnection.connect(
                async_connection_string, pool=pool
            ) as connection:
                await _execute(connection, f"INSERT INTO {async_table} VALUES (6)")
            with suppress(RuntimeError):
                async with await _AsyncConnection.connect(
                    async_connection_string, pool=pool
                ) as connection:
                    await _execute(connection, f"INSERT INTO {async_table} VALUES (7)")
                    raise RuntimeError("rollback")
            return rowcount, await _table_values(async_connection_string, pool, async_table)

    pool = _AsyncPool(acquire_timeout=10, cleanup_timeout=5, shutdown_timeout=5, max_size=1)
    try:
        assert await async_sequence(pool) == sync_sequence() == (3, [1, 2, 3, 6])
    finally:
        await pool.aclose()


@requires_native_pool
def test_sync_and_async_pool_settings_are_independent(async_connection_string):
    body = """
        import asyncio, os, sys, warnings
        warnings.simplefilter("ignore")
        import mssql_python
        from mssql_python.async_query import _AsyncConnection, _AsyncPool

        conn_str = os.environ["DB_CONNECTION_STRING"]
        id_query = (
            "SELECT CONVERT(nvarchar(36), connection_id) FROM sys.dm_exec_connections "
            "WHERE session_id = @@SPID AND parent_connection_id IS NULL"
        )

        def sync_id():
            connection = mssql_python.connect(conn_str)
            try:
                cursor = connection.cursor()
                try:
                    cursor.execute(id_query)
                except Exception as error:
                    if "permission" in str(error).lower():
                        sys.stderr.write("requires VIEW SERVER STATE")
                        sys.exit(77)
                    raise
                return cursor.fetchone()[0]
            finally:
                connection.close()

        async def async_id(connection):
            cursor = connection.cursor()
            try:
                await cursor.execute(id_query, use_prepare=False)
                return (await cursor.fetchone())[0]
            finally:
                await cursor.close()

        async def main():
            pool = _AsyncPool(acquire_timeout=5, cleanup_timeout=5, shutdown_timeout=5, max_size=2)
            try:
                # Sync max_size=1 does not cap the async pool.
                first = await _AsyncConnection.connect(conn_str, autocommit=True, pool=pool)
                second = await asyncio.wait_for(
                    _AsyncConnection.connect(conn_str, autocommit=True, pool=pool), 5
                )
                ids = {await async_id(first), await async_id(second)}
                await first.close()
                await second.close()
                assert len(ids) == 2

                # Disabling the async pool leaves sync reuse intact.
                pool.disable()
                assert sync_id() == sync_id()
            finally:
                await pool.aclose()

            # Disabling sync pooling leaves async reuse intact.
            mssql_python.pooling(enabled=False)
            single = _AsyncPool(acquire_timeout=5, cleanup_timeout=5, shutdown_timeout=5, max_size=1)
            try:
                reused = []
                for _ in range(2):
                    connection = await _AsyncConnection.connect(
                        conn_str, autocommit=True, pool=single
                    )
                    reused.append(await async_id(connection))
                    await connection.close()
                assert reused[0] == reused[1]
            finally:
                await single.aclose()

        mssql_python.pooling(max_size=1, idle_timeout=600)
        asyncio.run(main())
    """
    env = os.environ.copy()
    env["DB_CONNECTION_STRING"] = async_connection_string
    process = subprocess.run(
        [sys.executable, "-c", textwrap.dedent(body)],
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    if process.returncode == 77:
        pytest.skip(process.stderr.strip())
    assert process.returncode == 0, process.stdout + process.stderr


async def _borrow_physical_id(connection_string, pool, *, timeout=0, autocommit=True, **options):
    connection = await _AsyncConnection.connect(
        connection_string, autocommit=autocommit, timeout=timeout, pool=pool, **options
    )
    try:
        return await _physical_connection_id(connection)
    finally:
        await connection.close()


async def _borrow_scalar(connection_string, pool, operation):
    connection = await _AsyncConnection.connect(connection_string, autocommit=True, pool=pool)
    try:
        return await _scalar(connection, operation)
    finally:
        await connection.close()


async def _execute(connection, operation):
    cursor = connection.cursor()
    try:
        await cursor.execute(operation, use_prepare=False)
    finally:
        await cursor.close()


async def _table_values(connection_string, pool, table):
    connection = await _AsyncConnection.connect(connection_string, autocommit=True, pool=pool)
    cursor = connection.cursor()
    try:
        await cursor.execute(f"SELECT id FROM {table} ORDER BY id", use_prepare=False)
        return [row[0] for row in await cursor.fetchall()]
    finally:
        await cursor.close()
        await connection.close()


@asynccontextmanager
async def _pool_table(connection_string):
    table = f"pool_scenario_{uuid4().hex}"
    pool = _AsyncPool(acquire_timeout=5, cleanup_timeout=5, shutdown_timeout=5, max_size=1)
    setup = await _AsyncConnection.connect(connection_string, autocommit=True, pool=pool)
    await _execute(setup, f"CREATE TABLE {table} (id int NOT NULL)")
    await setup.close()
    try:
        yield pool, table
    finally:
        cleanup = await _AsyncConnection.connect(connection_string, autocommit=True, pool=pool)
        with suppress(Exception):
            await _execute(cleanup, f"DROP TABLE {table}")
        await cleanup.close()
        await pool.aclose()


def _with_options(connection_string, **options):
    params = _ConnectionStringParser()._parse(connection_string)
    for key, value in options.items():
        canonical = _canonical_key(key)
        params = {name: kept for name, kept in params.items() if _canonical_key(name) != canonical}
        params[key.lower()] = str(value)
    return _ConnectionStringBuilder(params).build()


def _canonical_key(key):
    return _ConnectionStringParser.normalize_key(key) or key.lower()


def test_with_options_replaces_existing_synonyms():
    rebuilt = _with_options(
        "Addr=old-host;Packet Size=4096;APP=old;UID=user",
        server="new-host",
        packetsize="8192",
        app="new",
    )
    params = _ConnectionStringParser()._parse(rebuilt)
    assert {_canonical_key(key): value for key, value in params.items()} == {
        "Server": "new-host",
        "PacketSize": "8192",
        "APP": "new",
        "UID": "user",
    }


_AZURE_SQL_DATABASE = {}


def _skip_on_azure_sql_database(connection_string, reason):
    # Same detection as tests/conftest.py::is_azure_sql_connection.
    if connection_string not in _AZURE_SQL_DATABASE:
        azure = bool(
            re.search(r"server\s*=\s*[^;]*database\.windows\.net", connection_string.lower())
        )
        if not azure:
            try:
                with connect(connection_string) as conn:
                    cursor = conn.cursor()
                    cursor.execute("SELECT CAST(SERVERPROPERTY('EngineEdition') AS INT)")
                    azure = cursor.fetchone()[0] == 5
            except Exception:  # pylint: disable=broad-exception-caught
                azure = False
        _AZURE_SQL_DATABASE[connection_string] = azure
    if _AZURE_SQL_DATABASE[connection_string]:
        pytest.skip(f"Azure SQL Database: {reason}")


# attrs_before[SQL_COPT_SS_ACCESS_TOKEN]: the sync raw-token structure is decoded
# once in the async wrapper. These rows need no native runtime or socket.

_RAW_TOKEN = "raw-access-token-0123456789abcdef"


def _token_struct(token):
    payload = token.encode("utf-16-le")
    return len(payload).to_bytes(4, "little") + payload


# Mirrors test_008's helper; importing that module would apply its module-level skips here.
def _rendered_chain(error):
    """Renders every exception reachable from `error`, including suppressed contexts."""
    rendered, pending, seen = [], [error], set()
    while pending:
        current = pending.pop()
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        rendered.extend(traceback.format_exception(current))
        rendered.append(repr(current))
        rendered.extend(map(repr, current.args))
        rendered.extend(getattr(current, "__notes__", ()))
        pending.extend((current.__cause__, current.__context__))
    return "".join(rendered)


def _supplied_token_forms(structure):
    """Every rendering of the supplied token or its encoded structure a leak could carry."""
    forms = {_RAW_TOKEN, repr(_RAW_TOKEN)}
    data = bytes(structure)
    if data:
        forms.update((repr(data), repr(bytearray(data)), data.decode("latin-1")))
    # Short hex strings ("0200") could match unrelated text such as line numbers.
    if len(data) >= 8:
        forms.add(data.hex())
    return forms


@pytest.fixture
def driver_log(caplog, monkeypatch):
    monkeypatch.setattr(driver_logging.logger, "_cached_level", logging.DEBUG)
    with caplog.at_level(logging.DEBUG, logger="mssql_python"):
        driver_logging.logger.addHandler(caplog.handler)
        try:
            yield caplog
        finally:
            driver_logging.logger.removeHandler(caplog.handler)


def _native_pools_raw_token():
    try:
        version = getattr(load_py_core(), "_ASYNC_POOL_RAW_TOKEN_VERSION", None)
    except ImportError:
        return False
    return type(version) is int and version >= 1


requires_pooled_raw_token = pytest.mark.skipif(
    not _native_pools_raw_token(),
    reason="installed mssql-python-rs predates pooled raw access tokens",
)


def _capturing_backend():
    native_connect = AsyncMock(return_value=Mock())
    return native_connect, SimpleNamespace(
        PyAsyncConnection=SimpleNamespace(connect=native_connect)
    )


@pytest.mark.parametrize(
    "token",
    (_RAW_TOKEN, "jwt-\u00e9-\U0001f511-utf16", "x"),
    ids=("ascii", "non-bmp", "single-unit"),
)
@pytest.mark.parametrize("container", (bytes, bytearray))
def test_access_token_structure_decodes_once_to_the_plain_token(token, container):
    from mssql_python.async_query._connection_context import decode_access_token_attrs

    structure = container(_token_struct(token))
    assert decode_access_token_attrs({1256: structure}) == token
    assert decode_access_token_attrs(None) is None
    assert decode_access_token_attrs({}) is None


@pytest.mark.asyncio
async def test_connect_forwards_only_the_decoded_token():
    native_connect, backend = _capturing_backend()
    structure = bytearray(_token_struct(_RAW_TOKEN))
    attrs_before = {1256: structure}
    with patch("mssql_python.async_query.async_connection.load_py_core", return_value=backend):
        await _AsyncConnection.connect(
            "Server=test-server.example.invalid;Database=example", attrs_before=attrs_before
        )
    context = native_connect.await_args.args[0]
    assert context["access_token"] == _RAW_TOKEN
    assert "attrs_before" not in native_connect.await_args.kwargs
    assert native_connect.await_args.kwargs["token_provider"] is None
    assert attrs_before == {1256: bytearray(_token_struct(_RAW_TOKEN))}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "marker",
    (None, 0, True, "1", 1.0),
    ids=("missing", "zero", "bool", "string", "float"),
)
async def test_pooled_raw_token_needs_the_native_capability_before_connect(marker):
    native_connect, backend = _capturing_backend()
    if marker is not None:
        backend._ASYNC_POOL_RAW_TOKEN_VERSION = marker
    pool = object.__new__(_AsyncPool)
    pool._native_pool = FakeNativePool()
    pool._acquire_timeout = 10.0
    with patch("mssql_python.async_query.async_connection.load_py_core", return_value=backend):
        with pytest.raises(InterfaceError, match="_ASYNC_POOL_RAW_TOKEN_VERSION") as raised:
            await _AsyncConnection.connect(
                "Server=test-server.example.invalid;Database=example",
                attrs_before={1256: _token_struct(_RAW_TOKEN)},
                pool=pool,
            )
    native_connect.assert_not_called()
    assert _RAW_TOKEN not in str(raised.value)


@pytest.mark.asyncio
async def test_pooled_raw_token_with_the_native_capability_reaches_connect():
    native_connect, backend = _capturing_backend()
    backend._ASYNC_POOL_RAW_TOKEN_VERSION = 1
    pool = object.__new__(_AsyncPool)
    pool._native_pool = FakeNativePool()
    pool._acquire_timeout = 10.0
    with patch("mssql_python.async_query.async_connection.load_py_core", return_value=backend):
        await _AsyncConnection.connect(
            "Server=test-server.example.invalid;Database=example",
            attrs_before={1256: _token_struct(_RAW_TOKEN)},
            pool=pool,
        )
    assert native_connect.await_args.args[0]["access_token"] == _RAW_TOKEN
    assert native_connect.await_args.kwargs["pool"] is pool._native_pool


@pytest.mark.parametrize(
    "structure",
    (
        b"",
        b"\x02\x00",
        b"\x00\x00\x00\x00",
        b"\x03\x00\x00\x00abc",
        b"\x08\x00\x00\x00" + "ab".encode("utf-16-le"),
        b"\x02\x00\x00\x00" + "ab".encode("utf-16-le"),
        _RAW_TOKEN.encode("ascii"),
        _RAW_TOKEN.encode("utf-16-le"),
        b"\x02\x00\x00\x00\x00\xd8",
        b"\x04\x00\x00\x00\x3d\xd8\x41\x00",
    ),
    ids=(
        "empty",
        "short-header",
        "zero-length",
        "odd-length",
        "length-exceeds-payload",
        "trailing-bytes",
        "unprefixed-raw-string",
        "unprefixed-tds-utf16",
        "lone-surrogate",
        "unpaired-high-surrogate",
    ),
)
@pytest.mark.asyncio
async def test_malformed_access_token_structure_is_operational_error_before_io(
    structure, driver_log
):
    native_connect, backend = _capturing_backend()
    with patch("mssql_python.async_query.async_connection.load_py_core", return_value=backend):
        with pytest.raises(OperationalError) as caught:
            await _AsyncConnection.connect(
                "Server=test-server.example.invalid", attrs_before={1256: structure}
            )
    native_connect.assert_not_called()
    assert "SQL_COPT_SS_ACCESS_TOKEN" in str(caught.value)
    assert caught.value.__context__ is None and caught.value.__cause__ is None
    rendered = _rendered_chain(caught.value)
    assert "AsyncConnection.connect: starting" in driver_log.text
    for form in _supplied_token_forms(structure):
        assert form not in rendered
        assert form not in driver_log.text


@pytest.mark.parametrize(
    "attrs_before",
    (
        {1256: _RAW_TOKEN},
        {1256: None},
        {1256: memoryview(_token_struct(_RAW_TOKEN))},
        {113: 30},
        {"1256": _token_struct(_RAW_TOKEN)},
        {True: _token_struct(_RAW_TOKEN)},
        {1256.0: _token_struct(_RAW_TOKEN)},
        {1256: _token_struct(_RAW_TOKEN), 113: 30},
        [(1256, _token_struct(_RAW_TOKEN))],
    ),
    ids=(
        "raw-string",
        "none",
        "memoryview",
        "login-timeout",
        "string-key",
        "bool-key",
        "float-key",
        "extra-key",
        "not-a-mapping",
    ),
)
@pytest.mark.asyncio
async def test_unsupported_attrs_before_is_interface_error_before_io(attrs_before):
    native_connect, backend = _capturing_backend()
    with patch("mssql_python.async_query.async_connection.load_py_core", return_value=backend):
        with pytest.raises(InterfaceError) as caught:
            await _AsyncConnection.connect(
                "Server=test-server.example.invalid", attrs_before=attrs_before
            )
    native_connect.assert_not_called()
    assert _RAW_TOKEN not in "".join(traceback.format_exception(caught.value))


@pytest.mark.parametrize(
    ("suffix", "arguments"),
    (
        (";Authentication=ActiveDirectoryMSI", {}),
        (";Authentication=ActiveDirectoryPassword", {}),
        (";Authentication=ActiveDirectoryInteractive", {}),
        (";Authentication=SqlPassword;UID=user;PWD=pass", {}),
        (";UID=user", {}),
        (";PWD=pass", {}),
        (";Trusted_Connection=Yes", {}),
        ("", {"managed_identity_tenant": "test-tenant"}),
        ("", {"entra_tenant": "test-tenant"}),
        ("", {"managed_identity_principal_id": "31111111-2222-3333-4444-555555555555"}),
        ("", {"token_provider": object()}),
    ),
    ids=(
        "authentication",
        "unsupported-ad-password",
        "unsupported-interactive",
        "sql-password",
        "uid",
        "pwd",
        "trusted",
        "tenant",
        "entra-tenant",
        "principal-id",
        "provider",
    ),
)
@pytest.mark.asyncio
async def test_access_token_conflicts_are_interface_errors_before_io(suffix, arguments):
    native_connect, backend = _capturing_backend()
    with patch("mssql_python.async_query.async_connection.load_py_core", return_value=backend):
        with pytest.raises(InterfaceError) as caught:
            await _AsyncConnection.connect(
                "Server=test-server.example.invalid" + suffix,
                attrs_before={1256: _token_struct(_RAW_TOKEN)},
                **arguments,
            )
    native_connect.assert_not_called()
    assert _RAW_TOKEN not in "".join(traceback.format_exception(caught.value))


@pytest.mark.asyncio
@requires_pooled_raw_token
@pytest.mark.parametrize("disabled", (False, True), ids=("enabled", "disabled"))
@pytest.mark.parametrize(
    "suffix",
    (";ConnectRetryCount=1", ";PacketSize=100", ";Trusted_Connection=Yes", ";UID=user"),
    ids=("retry-count", "packet-size", "trusted", "uid"),
)
async def test_pooled_raw_token_rejects_invalid_options_before_io(suffix, disabled):
    loopback = "127.0.0.1"  # DevSkim: ignore DS162092 - loopback-only preflight probe
    listener = socket.socket()
    listener.setblocking(False)
    listener.bind((loopback, 0))
    listener.listen()
    port = listener.getsockname()[1]
    pool = _AsyncPool(acquire_timeout=1, cleanup_timeout=1, shutdown_timeout=1)
    if disabled:
        pool.disable()
    try:
        with pytest.raises(InterfaceError) as caught:
            await _AsyncConnection.connect(
                f"Server={loopback},{port};Database=master{suffix}",
                pool=pool,
                attrs_before={1256: _token_struct(_RAW_TOKEN)},
            )
        assert _RAW_TOKEN not in "".join(traceback.format_exception(caught.value))
        try:
            connected, _ = await asyncio.wait_for(
                asyncio.get_running_loop().sock_accept(listener),
                timeout=0.25,
            )
        except asyncio.TimeoutError:
            pass
        else:
            connected.close()
            pytest.fail("invalid pooled raw-token configuration opened a socket")
    finally:
        listener.close()
        await pool.aclose()
