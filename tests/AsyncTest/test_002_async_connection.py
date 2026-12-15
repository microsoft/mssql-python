import asyncio
import os
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest

mssql_py_core = pytest.importorskip("mssql_py_core", exc_type=ImportError)

from mssql_python import (
    ConnectionStringParseError,
    InterfaceError,
    NotSupportedError,
    OperationalError,
)
from mssql_python.async_query import _AsyncConnection  # pyright: ignore[reportPrivateUsage]
from mssql_python.async_query import _AsyncCursor  # pyright: ignore[reportPrivateUsage]
from mssql_python.async_query._connection_context import build_async_connection_context
from mssql_python.helpers import connstr_to_pycore_params


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "suffix",
    [";APP=", ";APP=\ud800", ";APP=" + "a" * 116, ";APP=" + "\U0001f600" * 58],
)
async def test_invalid_async_app_fails_before_loading_backend(suffix):
    from unittest.mock import patch

    with patch("mssql_python.async_query.async_connection.load_py_core") as load:
        with pytest.raises((ValueError, ConnectionStringParseError)):
            await _AsyncConnection.connect("Server=test-server.example.invalid" + suffix)
        load.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("suffix", "name"),
    [
        ("", None),
        (";APP=Orders", "Orders"),
        (";Application Name=Orders", "Orders"),
        (";APP=First;Application Name=Second", "First"),
        (";Application Name=First;APP=Second", "First"),
        (";APP={ Orders;West}} }", " Orders;West} "),
        (";APP=" + "a" * 115, "a" * 115),
        (";APP=" + "\U0001f600" * 57 + "x", "\U0001f600" * 57 + "x"),
    ],
)
async def test_async_application_name_received_by_server(async_connection_string, suffix, name):
    async with await _AsyncConnection.connect(async_connection_string + suffix) as connection:
        cursor = connection.cursor()
        try:
            await cursor.execute(
                "SELECT APP_NAME(), program_name FROM sys.dm_exec_sessions "
                "WHERE session_id = @@SPID"
            )
            row = await cursor.fetchone()
            expected = "MSSQL-Python" if name is None else f"MSSQL-Python|{name}"
            assert tuple(row) == (expected, expected)
        finally:
            await cursor.close()


@pytest.mark.asyncio
async def test_connect_accepts_login_options_with_real_py_core(async_connection_string):
    connection = await _AsyncConnection.connect(
        async_connection_string,
        autocommit=True,
        timeout=12,
    )
    try:
        assert connection.timeout == 0
        assert connection.autocommit is True
        assert connection.closed is False
        assert connection.is_connected() is True
        assert repr(connection) == "_AsyncConnection(connected)"
    finally:
        await connection.close()


@pytest.mark.asyncio
async def test_connect_defaults_autocommit_to_false(async_connection_string):
    connection = await _AsyncConnection.connect(async_connection_string)
    try:
        assert connection.autocommit is False
    finally:
        await connection.close()


def test_sql_password_authentication_is_forwarded_to_py_core():
    context = build_async_connection_context(
        "Server=localhost;Authentication=SqlPassword;UID=user;PWD=password",
        0,
    )

    assert context == {
        "server": "localhost",
        "authentication": "SqlPassword",
        "user_name": "user",
        "password": "password",
        "application_name": "MSSQL-Python",
    }


def test_trusted_connection_is_forwarded_to_py_core():
    context = build_async_connection_context(
        "Server=test-server.example.invalid;Trusted_Connection=Yes",
        0,
    )

    assert context == {
        "server": "test-server.example.invalid",
        "trusted_connection": "Yes",
        "application_name": "MSSQL-Python",
    }


@pytest.mark.parametrize(
    "connection_str",
    (
        "Server=test-server.example.invalid;Unknown=value",
        "Server=test-server.example.invalid;Driver=custom",
        "Server=test-server.example.invalid;Server=duplicate",
    ),
)
def test_connection_string_parser_rejects_invalid_keywords(connection_str):
    with pytest.raises(ConnectionStringParseError):
        build_async_connection_context(connection_str, 0)


def test_async_connection_rejects_invalid_numeric_option():
    with pytest.raises(ValueError, match="packetsize.*integer"):
        build_async_connection_context(
            "Server=test-server.example.invalid;PacketSize=invalid",
            0,
        )


@pytest.mark.parametrize(
    ("option", "value", "expected_range"),
    (
        ("ConnectRetryCount", -1, "0 and 255"),
        ("ConnectRetryCount", 256, "0 and 255"),
        ("ConnectRetryInterval", -1, "1 and 60"),
        ("ConnectRetryInterval", 0, "1 and 60"),
        ("ConnectRetryInterval", 61, "1 and 60"),
    ),
)
def test_async_connection_rejects_retry_options_outside_sync_ranges(
    option,
    value,
    expected_range,
):
    with pytest.raises(ValueError, match=expected_range):
        build_async_connection_context(
            f"Server=test-server.example.invalid;{option}={value}",
            0,
        )


@pytest.mark.parametrize(
    ("option", "value", "context_key"),
    (
        ("ConnectRetryCount", 0, "connect_retry_count"),
        ("ConnectRetryCount", 255, "connect_retry_count"),
        ("ConnectRetryInterval", 1, "connect_retry_interval"),
        ("ConnectRetryInterval", 60, "connect_retry_interval"),
    ),
)
def test_async_connection_accepts_retry_option_boundaries(option, value, context_key):
    context = build_async_connection_context(
        f"Server=test-server.example.invalid;{option}={value}",
        0,
    )

    assert context[context_key] == value


def test_async_connection_converts_keep_alive_seconds_to_milliseconds():
    context = build_async_connection_context(
        "Server=test-server.example.invalid;KeepAlive=30;KeepAliveInterval=1",
        0,
    )

    assert context["keep_alive"] == 30_000
    assert context["keep_alive_interval"] == 1_000


@pytest.mark.parametrize(
    ("option", "context_key"),
    (
        ("KeepAlive", "keep_alive"),
        ("KeepAliveInterval", "keep_alive_interval"),
    ),
)
def test_async_connection_saturates_keep_alive_milliseconds(option, context_key):
    context = build_async_connection_context(
        f"Server=test-server.example.invalid;{option}={2**32 - 1}",
        0,
    )

    assert context[context_key] == 2**32 - 1


@pytest.mark.parametrize("option", ("KeepAlive", "KeepAliveInterval"))
@pytest.mark.parametrize("value", (-1, 2**32))
def test_async_connection_rejects_keep_alive_outside_unsigned_integer_range(option, value):
    with pytest.raises(ValueError, match="0 and 4294967295"):
        build_async_connection_context(
            f"Server=test-server.example.invalid;{option}={value}",
            0,
        )


def test_async_connection_rejects_embedded_nul_with_interface_error():
    with pytest.raises(InterfaceError) as exc_info:
        build_async_connection_context(
            "Server=test-server.example.invalid\x00;Database=test",
            0,
        )

    assert (
        exc_info.value.driver_error == "Connection string must not contain a NUL (\\x00) character."
    )
    assert exc_info.value.ddbc_error == "Embedded NUL in connection string."


@pytest.mark.parametrize(
    ("connection_str", "key", "expected"),
    (
        ("Addr=first;Server=second", "server", "first"),
        ("Server=first;Addr=second", "server", "first"),
        (
            "Server=test;Trust_Server_Certificate=No;TrustServerCertificate=Yes",
            "trust_server_certificate",
            "No",
        ),
        (
            "Server=test;TrustServerCertificate=No;Trust_Server_Certificate=Yes",
            "trust_server_certificate",
            "No",
        ),
        ("Server=test;Packet Size=4096;PacketSize=8192", "packet_size", 4096),
        ("Server=test;PacketSize=4096;Packet Size=8192", "packet_size", 4096),
    ),
)
def test_async_connection_preserves_first_synonym(connection_str, key, expected):
    context = build_async_connection_context(connection_str, 0)

    assert context[key] == expected


def test_existing_pycore_conversion_remains_permissive_for_bcp():
    context = connstr_to_pycore_params(
        {
            "server": "test-server.example.invalid",
            "packetsize": "invalid",
            "connectretrycount": "256",
            "connectretryinterval": "0",
            "keepalive": "30",
            "keepaliveinterval": "1",
            "unsupported": "ignored",
        }
    )

    assert context == {
        "server": "test-server.example.invalid",
        "connect_retry_count": 256,
        "connect_retry_interval": 0,
        "keep_alive": 30_000,
        "keep_alive_interval": 1_000,
    }


def test_bcp_conversion_does_not_fall_through_invalid_first_synonym():
    context = connstr_to_pycore_params(
        {
            "packet size": "invalid",
            "packetsize": "8192",
        }
    )

    assert context == {}


@pytest.mark.parametrize(
    ("authentication", "expected_authentication"),
    (
        ("ActiveDirectoryDefault", "ActiveDirectoryDefault"),
        ("ActiveDirectoryMSI", "ActiveDirectoryMSI"),
        ("ActiveDirectoryManagedIdentity", "ActiveDirectoryMSI"),
        ("activedirectorymanagedidentity", "ActiveDirectoryMSI"),
        ("aCtIvEdIrEcToRyMaNaGeDiDeNtItY", "ActiveDirectoryMSI"),
        ("ActiveDirectoryServicePrincipal", "ActiveDirectoryServicePrincipal"),
        ("activedirectorydefault", "activedirectorydefault"),
    ),
)
def test_async_connection_forwards_entra_authentication(authentication, expected_authentication):
    context = build_async_connection_context(
        f"Server=localhost;Authentication={authentication};UID=client-id;PWD=dummy-secret",
        0,
    )

    assert context == {
        "server": "localhost",
        "authentication": expected_authentication,
        "user_name": "client-id",
        "password": "dummy-secret",
        "application_name": "MSSQL-Python",
    }


@pytest.mark.parametrize(
    "authentication",
    (
        "ActiveDirectoryPassword",
        "ActiveDirectoryIntegrated",
        "ActiveDirectoryInteractive",
        "ActiveDirectoryDeviceCode",
        "ActiveDirectoryWorkloadIdentity",
    ),
)
def test_async_connection_rejects_unsupported_entra_modes(authentication):
    with pytest.raises(NotSupportedError, match="is not supported for async queries"):
        build_async_connection_context(
            f"Server=localhost;Authentication={authentication}",
            0,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("auth_options", "auth_context", "custom_provider"),
    (
        pytest.param("", {}, False, id="default-sql"),
        pytest.param("", {}, True, id="custom-provider"),
        pytest.param(
            ";Authentication=ActiveDirectoryDefault",
            {"authentication": "ActiveDirectoryDefault"},
            False,
            id="entra-default",
        ),
        pytest.param(
            ";Authentication=ActiveDirectoryMSI",
            {"authentication": "ActiveDirectoryMSI"},
            False,
            id="system-assigned-msi",
        ),
        pytest.param(
            ";Authentication=ActiveDirectoryMSI;UID=client-id",
            {"authentication": "ActiveDirectoryMSI", "user_name": "client-id"},
            False,
            id="user-assigned-msi",
        ),
        pytest.param(
            ";Authentication=ActiveDirectoryManagedIdentity;UID=client-id",
            {"authentication": "ActiveDirectoryMSI", "user_name": "client-id"},
            False,
            id="managed-identity-alias",
        ),
        pytest.param(
            ";Authentication=ActiveDirectoryServicePrincipal;UID=client-id;PWD=dummy-secret",
            {
                "authentication": "ActiveDirectoryServicePrincipal",
                "user_name": "client-id",
                "password": "dummy-secret",
            },
            False,
            id="service-principal",
        ),
    ),
)
async def test_async_connect_forwards_authentication_to_direct_native_connection(
    auth_options, auth_context, custom_provider
):
    provider = Mock(get_token=AsyncMock(), close=AsyncMock()) if custom_provider else None
    native_connection = Mock(close=AsyncMock())
    native_connect = AsyncMock(return_value=native_connection)
    backend = SimpleNamespace(PyAsyncConnection=SimpleNamespace(connect=native_connect))
    custom_logger = Mock()

    with patch("mssql_python.async_query.async_connection.load_py_core", return_value=backend):
        connection = await _AsyncConnection.connect(
            "Server=localhost;Database=example" + auth_options,
            autocommit=True,
            timeout=12,
            python_logger=custom_logger,
            token_provider=provider,
        )
        await connection.close()

    native_connect.assert_awaited_once_with(
        {
            "server": "localhost",
            "database": "example",
            "application_name": "MSSQL-Python",
            "connect_timeout": 12,
            **auth_context,
        },
        python_logger=custom_logger,
        autocommit=True,
        token_provider=provider,
    )
    native_connection.close.assert_awaited_once()
    if provider is not None:
        provider.get_token.assert_not_called()
        provider.close.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("authentication", "suffix"),
    (
        ("ActiveDirectoryManagedIdentity", ""),
        ("activedirectorymanagedidentity", ";UID=client-id"),
        ("aCtIvEdIrEcToRyMaNaGeDiDeNtItY", ""),
    ),
)
async def test_managed_identity_alias_reaches_native_credential_validation(
    monkeypatch, authentication, suffix
):
    monkeypatch.setitem(sys.modules, "aiohttp", None)

    with pytest.raises(OperationalError, match="azure-async") as caught:
        await _AsyncConnection.connect(
            f"Server=localhost;Authentication={authentication}" + suffix,
            timeout=1,
        )

    assert isinstance(caught.value.__cause__, mssql_py_core.OperationalError)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "suffix",
    (
        ";Authentication=SqlPassword",
        ";Authentication=ActiveDirectoryDefault",
        ";UID=client-id",
        ";PWD=dummy-secret",
        ";Trusted_Connection=Yes",
    ),
)
async def test_async_provider_authentication_conflicts_use_native_validation(suffix):
    provider = Mock(get_token=AsyncMock())

    with pytest.raises(InterfaceError, match="token_provider cannot be combined") as caught:
        await _AsyncConnection.connect("Server=localhost" + suffix, token_provider=provider)

    assert isinstance(caught.value.__cause__, mssql_py_core.InterfaceError)
    provider.get_token.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("during_await", (False, True))
@pytest.mark.parametrize("custom_provider", (False, True), ids=("built-in", "custom-provider"))
async def test_async_entra_failure_is_translated(during_await, custom_provider):
    native_error = mssql_py_core.OperationalError("Token acquisition failed")
    native_connect = (
        AsyncMock(side_effect=native_error) if during_await else Mock(side_effect=native_error)
    )
    backend = SimpleNamespace(PyAsyncConnection=SimpleNamespace(connect=native_connect))
    provider = Mock(get_token=AsyncMock(), close=AsyncMock()) if custom_provider else None
    connection_string = (
        "Server=localhost"
        if custom_provider
        else "Server=localhost;Authentication=ActiveDirectoryDefault"
    )

    with patch("mssql_python.async_query.async_connection.load_py_core", return_value=backend):
        with pytest.raises(OperationalError, match="Token acquisition failed") as caught:
            await _AsyncConnection.connect(connection_string, token_provider=provider)

    assert caught.value.__cause__ is native_error
    if provider is not None:
        provider.close.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("custom_provider", (False, True), ids=("built-in", "custom-provider"))
async def test_async_entra_connect_cancellation_propagates(custom_provider):
    cancelled = asyncio.CancelledError()
    backend = SimpleNamespace(
        PyAsyncConnection=SimpleNamespace(connect=AsyncMock(side_effect=cancelled))
    )
    provider = Mock(get_token=AsyncMock(), close=AsyncMock()) if custom_provider else None
    connection_string = (
        "Server=localhost"
        if custom_provider
        else "Server=localhost;Authentication=ActiveDirectoryDefault"
    )

    with patch("mssql_python.async_query.async_connection.load_py_core", return_value=backend):
        with pytest.raises(asyncio.CancelledError) as caught:
            await _AsyncConnection.connect(connection_string, token_provider=provider)

    assert caught.value is cancelled
    if provider is not None:
        provider.close.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("custom_provider", (False, True), ids=("built-in", "custom-provider"))
async def test_async_entra_live_connection(custom_provider):
    variable = (
        "DB_ASYNC_ENTRA_TOKEN_CONNECTION_STRING"
        if custom_provider
        else "DB_ASYNC_ENTRA_CONNECTION_STRING"
    )
    connection_string = os.environ.get(variable)
    if not connection_string:
        pytest.skip(f"{variable} is required for live async Entra authentication")
    if not custom_provider:
        context = build_async_connection_context(connection_string, 30)
        assert context.get("authentication", "").lower() in {
            "activedirectorydefault",
            "activedirectorymsi",
            "activedirectorymanagedidentity",
            "activedirectoryserviceprincipal",
        }, "The live built-in connection string must select an async Entra authentication mode"

    async def query(provider=None):
        async with await _AsyncConnection.connect(
            connection_string, token_provider=provider, timeout=30
        ) as connection:
            cursor = connection.cursor()
            try:
                await cursor.execute("SELECT 1, SUSER_SNAME()")
                row = await cursor.fetchone()
                assert row[0] == 1
                assert row[1]
            finally:
                await cursor.close()

    if custom_provider:
        from azure.identity.aio import DefaultAzureCredential

        async with DefaultAzureCredential() as credential:
            await query(credential)
    else:
        await query()


def test_async_connection_reports_invalid_authentication_mode():
    with pytest.raises(
        NotSupportedError,
        match="Authentication mode 'TypoMode' is not supported",
    ):
        build_async_connection_context(
            "Server=test-server.example.invalid;Authentication=TypoMode",
            0,
        )


@pytest.mark.parametrize("timeout", (True, 1.5, "10"))
def test_async_connection_rejects_non_integer_login_timeout(timeout):
    with pytest.raises(TypeError, match="Login timeout must be an integer"):
        build_async_connection_context("Server=test-server.example.invalid", timeout)


def test_async_connection_rejects_missing_server():
    with pytest.raises(ValueError, match="SERVER parameter is required"):
        build_async_connection_context("Database=test", 0)


@pytest.mark.asyncio
async def test_connection_exposes_complete_native_surface(async_connection):
    cursor = async_connection.cursor()
    assert isinstance(cursor, _AsyncCursor)
    assert async_connection.timeout == 0
    async_connection.timeout = 12
    assert async_connection.timeout == 12
    assert async_connection.autocommit is False
    assert async_connection.closed is False
    with pytest.raises(AttributeError):
        setattr(async_connection, "autocommit", True)
    with pytest.raises(AttributeError):
        setattr(async_connection, "closed", True)
    assert async_connection.is_connected() is True
    assert repr(async_connection) == "_AsyncConnection(connected)"

    await cursor.close()
    assert await async_connection.commit() is None
    assert await async_connection.rollback() is None


@pytest.mark.asyncio
async def test_async_context_manager_returns_wrapper_and_closes_connection(
    async_connection_string,
):
    connection = await _AsyncConnection.connect(async_connection_string)

    async with connection as entered:
        assert entered is connection
        assert connection.closed is False

    assert connection.closed is True
    assert connection.is_connected() is False


@pytest.mark.asyncio
async def test_close_can_be_called_repeatedly(async_connection_string):
    connection = await _AsyncConnection.connect(async_connection_string)

    await connection.close()
    await connection.close()

    assert connection.closed is True
    assert connection.is_connected() is False
    assert repr(connection) == "_AsyncConnection(closed)"


@pytest.mark.asyncio
async def test_operations_after_close_translate_native_errors(async_connection_string):
    connection = await _AsyncConnection.connect(async_connection_string)
    await connection.close()

    with pytest.raises(InterfaceError, match="Connection is closed") as cursor_error:
        connection.cursor()
    assert isinstance(cursor_error.value.__cause__, (RuntimeError, mssql_py_core.InterfaceError))

    with pytest.raises(InterfaceError, match="Connection is closed") as commit_error:
        await connection.commit()
    assert isinstance(commit_error.value.__cause__, (RuntimeError, mssql_py_core.InterfaceError))

    with pytest.raises(InterfaceError, match="Connection is closed") as rollback_error:
        await connection.rollback()
    assert isinstance(rollback_error.value.__cause__, (RuntimeError, mssql_py_core.InterfaceError))

    with pytest.raises(InterfaceError, match="Connection is closed") as enter_error:
        await connection.__aenter__()
    assert isinstance(enter_error.value.__cause__, (RuntimeError, mssql_py_core.InterfaceError))


@pytest.mark.asyncio
async def test_context_manager_preserves_block_exception_and_closes_connection(
    async_connection_string,
):
    connection = await _AsyncConnection.connect(async_connection_string)

    with pytest.raises(ValueError, match="user_error_42"):
        async with connection:
            raise ValueError("user_error_42")

    assert connection.closed is True
    assert connection.is_connected() is False
