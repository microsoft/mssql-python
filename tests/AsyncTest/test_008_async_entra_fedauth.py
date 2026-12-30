"""Exercise the async wrapper and native FedAuth handshake without Azure access."""

import asyncio
import contextvars
import gc
import logging
import sys
import time
import traceback
import weakref
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

if sys.platform == "win32":
    pytest.skip(
        "Native FedAuth coverage is deferred on Windows: the pinned mock server's TDS 7.4 "
        "TLS fails before token acquisition. Windows runs test_002_async_connection.py "
        "authentication contract tests instead.",
        allow_module_level=True,
    )

mock_tds = pytest.importorskip("mssql_mock_tds", exc_type=ImportError)
aio = pytest.importorskip("azure.identity.aio", exc_type=ImportError)
pytest.importorskip("aiohttp", exc_type=ImportError)

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives.serialization import pkcs12
from cryptography.x509.oid import NameOID

import mssql_python.logging as driver_logging
from mssql_python import InterfaceError, OperationalError
from mssql_python.async_query import _AsyncConnection  # pyright: ignore[reportPrivateUsage]
from mssql_python.async_query import _AsyncPool  # pyright: ignore[reportPrivateUsage]
from mssql_python.async_query._native import load_py_core

pytestmark = pytest.mark.asyncio


@pytest.fixture(scope="module")
def tls_directory(tmp_path_factory):
    root = tmp_path_factory.mktemp("async-fedauth")
    certificates = root / "tests" / "test_certificates"
    certificates.mkdir(parents=True)
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
    now = datetime.now(timezone.utc)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .sign(key, hashes.SHA256())
    )
    if sys.platform == "win32":
        # The mock server rejects PEM on Windows and discovers identity.pfx instead.
        (certificates / "identity.pfx").write_bytes(
            pkcs12.serialize_key_and_certificates(
                b"localhost", key, certificate, None, serialization.NoEncryption()
            )
        )
    else:
        (certificates / "valid_cert.pem").write_bytes(
            certificate.public_bytes(serialization.Encoding.PEM)
        )
        (certificates / "key.pem").write_bytes(
            key.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption(),
            )
        )
    return root


@pytest.fixture
def fedauth_server(tls_directory, monkeypatch):
    # The existing mock server discovers TLS files relative to the working directory.
    monkeypatch.chdir(tls_directory)
    with mock_tds.PyMockTdsServer(port=0, tls=True) as server:
        yield server


@pytest.fixture
def connection_string(fedauth_server):
    return (
        f"Server=localhost,{fedauth_server.port};Database=master;"
        "Encrypt=yes;TrustServerCertificate=yes;ConnectRetryCount=0"
    )


@pytest.fixture
def credentials(monkeypatch):
    state = SimpleNamespace(
        instances=[],
        get_hook=None,
        close_hook=None,
        started=asyncio.Event(),
        identity=contextvars.ContextVar("fedauth_identity", default=None),
    )

    class Credential:
        def __init__(self, name, options):
            self.name = name
            self.options = options
            self.loop = asyncio.get_running_loop()
            self.scopes = []
            self.token_options = []
            self.identities = []
            self.close_calls = 0
            self.settled = asyncio.Event()
            self.closed = asyncio.Event()
            self.token = f"mock-{name}-{len(state.instances)}"
            state.instances.append(self)

        async def get_token(self, scope, **kwargs):
            assert asyncio.get_running_loop() is self.loop
            self.scopes.append(scope)
            self.token_options.append(kwargs)
            self.identities.append(state.identity.get())
            state.started.set()
            try:
                if state.get_hook is not None:
                    return await state.get_hook(self)
                await asyncio.sleep(0)
                return SimpleNamespace(token=self.token)
            finally:
                self.settled.set()

        async def close(self):
            assert asyncio.get_running_loop() is self.loop
            self.close_calls += 1
            try:
                if state.close_hook is not None:
                    await state.close_hook(self)
            finally:
                self.closed.set()

    def constructor(name):
        def create(**options):
            return Credential(name, options)

        return create

    for name in (
        "DefaultAzureCredential",
        "ManagedIdentityCredential",
        "ClientSecretCredential",
    ):
        monkeypatch.setattr(aio, name, constructor(name))
    state.create = constructor("custom-provider")
    return state


async def assert_query(connection):
    cursor = connection.cursor()
    try:
        await cursor.execute("SELECT 1", use_prepare=False)
        assert tuple(await cursor.fetchone()) == (1,)
    finally:
        await cursor.close()


@pytest.fixture
def driver_log(caplog, monkeypatch):
    gc.collect()
    monkeypatch.setattr(driver_logging.logger, "_cached_level", logging.DEBUG)
    with caplog.at_level(logging.DEBUG, logger="mssql_python"):
        driver_logging.logger.addHandler(caplog.handler)
        try:
            yield caplog
        finally:
            driver_logging.logger.removeHandler(caplog.handler)


@pytest.mark.parametrize(
    ("mode", "suffix", "credential_name", "options"),
    (
        (
            "ActiveDirectoryDefault",
            "",
            "DefaultAzureCredential",
            {"authority": "login.microsoftonline.com"},
        ),
        ("ActiveDirectoryMSI", "", "ManagedIdentityCredential", {}),
        (
            "ActiveDirectoryMSI",
            ";UID=client-id",
            "ManagedIdentityCredential",
            {"client_id": "client-id"},
        ),
        (
            "ActiveDirectoryManagedIdentity",
            ";UID=client-id",
            "ManagedIdentityCredential",
            {"client_id": "client-id"},
        ),
        (
            "ActiveDirectoryServicePrincipal",
            ";UID=client-id;PWD=dummy-secret",
            "ClientSecretCredential",
            {
                "tenant_id": "test-tenant",
                "client_id": "client-id",
                "client_secret": "dummy-secret",
                "authority": "login.microsoftonline.com",
            },
        ),
    ),
)
async def test_builtin_credential_native_login(
    connection_string, fedauth_server, credentials, mode, suffix, credential_name, options
):
    credentials.identity.set("caller")
    connection = await asyncio.wait_for(
        _AsyncConnection.connect(
            connection_string + ";Authentication=" + mode + suffix,
            autocommit=True,
            timeout=5,
        ),
        10,
    )
    async with connection:
        assert len(credentials.instances) == 1
        credential = credentials.instances[0]
        assert credential.name == credential_name
        assert credential.options == options
        assert credential.scopes == ["https://database.windows.net/.default"]
        assert credential.identities == ["caller"]
        assert credential.token_options == [
            {"tenant_id": "test-tenant"} if mode == "ActiveDirectoryDefault" else {}
        ]
        assert credential.closed.is_set()
        assert credential.close_calls == 1
        assert fedauth_server.get_last_access_token() == credential.token
        await asyncio.wait_for(assert_query(connection), 5)

    assert connection.closed
    assert credential.close_calls == 1


async def test_custom_credential_native_login(connection_string, fedauth_server, credentials):
    provider = credentials.create()
    credentials.identity.set("custom-caller")
    connection = await asyncio.wait_for(
        _AsyncConnection.connect(
            connection_string, token_provider=provider, autocommit=True, timeout=5
        ),
        10,
    )
    async with connection:
        assert provider.scopes == ["https://database.windows.net/.default"]
        assert provider.token_options == [{}]
        assert provider.identities == ["custom-caller"]
        assert fedauth_server.get_last_access_token() == provider.token
        await asyncio.wait_for(assert_query(connection), 5)

    assert connection.closed
    assert provider.close_calls == 0
    await provider.close()


@pytest.mark.parametrize("custom_provider", (False, True), ids=("built-in", "custom"))
@pytest.mark.parametrize("failure", ("provider-error", "invalid-token"))
async def test_native_acquisition_failure(
    connection_string, fedauth_server, credentials, custom_provider, failure
):
    async def acquire(credential):
        if failure == "provider-error":
            raise RuntimeError("private-sdk-diagnostic")
        return SimpleNamespace(token=None)

    credentials.get_hook = acquire
    provider = credentials.create() if custom_provider else None
    if not custom_provider:
        connection_string += ";Authentication=ActiveDirectoryDefault"

    with pytest.raises(OperationalError) as caught:
        await asyncio.wait_for(
            _AsyncConnection.connect(connection_string, token_provider=provider, timeout=5), 10
        )

    assert type(caught.value.__cause__).__module__ == "mssql_py_core"
    assert "private-sdk-diagnostic" not in str(caught.value)
    assert len(credentials.instances) == 1
    credential = credentials.instances[0]
    assert credential.scopes == ["https://database.windows.net/.default"]
    assert credential.close_calls == (0 if custom_provider else 1)
    assert not fedauth_server.has_received_token(credential.token)
    if provider is not None:
        await provider.close()


async def test_owned_cleanup_failure_prevents_token_delivery(
    connection_string, fedauth_server, credentials
):
    async def close(credential):
        raise RuntimeError("private-close-diagnostic")

    credentials.close_hook = close
    with pytest.raises(OperationalError) as caught:
        await asyncio.wait_for(
            _AsyncConnection.connect(
                connection_string + ";Authentication=ActiveDirectoryDefault", timeout=5
            ),
            10,
        )

    assert "private-close-diagnostic" not in str(caught.value)
    credential = credentials.instances[0]
    assert credential.closed.is_set()
    assert credential.close_calls == 1
    assert not fedauth_server.has_received_token(credential.token)


@pytest.mark.parametrize("custom_provider", (False, True), ids=("built-in", "custom"))
async def test_native_acquisition_cancellation(
    connection_string, fedauth_server, credentials, custom_provider
):
    async def acquire(credential):
        await asyncio.Future()

    credentials.get_hook = acquire
    provider = credentials.create() if custom_provider else None
    if not custom_provider:
        connection_string += ";Authentication=ActiveDirectoryDefault"
    task = asyncio.create_task(
        _AsyncConnection.connect(connection_string, token_provider=provider, timeout=5)
    )
    try:
        await asyncio.wait_for(credentials.started.wait(), 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)
        credential = credentials.instances[0]
        await asyncio.wait_for(credential.settled.wait(), 5)
        if not custom_provider:
            await asyncio.wait_for(credential.closed.wait(), 5)
        assert credential.close_calls == (0 if custom_provider else 1)
        assert not fedauth_server.has_received_token(credential.token)
    finally:
        task.cancel()
        await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), 5)
        if provider is not None:
            await provider.close()


@pytest.mark.parametrize("custom_provider", (False, True), ids=("built-in", "custom"))
async def test_native_acquisition_login_timeout(
    connection_string, fedauth_server, credentials, custom_provider
):
    async def acquire(credential):
        await asyncio.Future()

    credentials.get_hook = acquire
    provider = credentials.create() if custom_provider else None
    if not custom_provider:
        connection_string += ";Authentication=ActiveDirectoryDefault"

    with pytest.raises(OperationalError, match="(?i)timeout"):
        await asyncio.wait_for(
            _AsyncConnection.connect(connection_string, token_provider=provider, timeout=1), 5
        )

    assert credentials.started.is_set()
    credential = credentials.instances[0]
    await asyncio.wait_for(credential.settled.wait(), 5)
    if not custom_provider:
        await asyncio.wait_for(credential.closed.wait(), 5)
    assert credential.close_calls == (0 if custom_provider else 1)
    assert not fedauth_server.has_received_token(credential.token)
    if provider is not None:
        await provider.close()


async def test_concurrent_native_logins_keep_providers_separate(
    connection_string, fedauth_server, credentials
):
    providers = [credentials.create(), credentials.create()]
    connections = []

    async def connect(provider):
        connection = await _AsyncConnection.connect(
            connection_string, token_provider=provider, autocommit=True, timeout=5
        )
        connections.append(connection)
        await assert_query(connection)

    tasks = [asyncio.create_task(connect(provider)) for provider in providers]
    try:
        await asyncio.wait_for(asyncio.gather(*tasks), 10)
        for provider in providers:
            assert provider.scopes == ["https://database.windows.net/.default"]
            assert fedauth_server.has_received_token(provider.token)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), 5)
        await asyncio.wait_for(
            asyncio.gather(*(connection.close() for connection in connections)), 5
        )
        for provider in providers:
            assert provider.close_calls == 0
            await provider.close()


# Pooled user-assigned managed identity through the internal async pool. Tokens are
# synthetic; the mock server's FEDAUTHINFO authority uses the "test-tenant" tenant.


def _native_pools_managed_identity():
    try:
        connect = load_py_core().PyAsyncConnection.connect
    except ImportError:
        return False
    return "managed_identity_tenant" in (getattr(connect, "__text_signature__", None) or "")


def _native_pools_service_principal():
    try:
        connect = load_py_core().PyAsyncConnection.connect
    except ImportError:
        return False
    return "entra_tenant" in (getattr(connect, "__text_signature__", None) or "")


# Release validation also exercises the committed native pin, which can predate branch modes.
requires_pooled_identity = pytest.mark.skipif(
    not _native_pools_managed_identity(),
    reason="installed mssql-python-rs predates pooled managed identity",
)
requires_pooled_service_principal = pytest.mark.skipif(
    not _native_pools_service_principal(),
    reason="installed mssql-python-rs predates pooled service principal",
)


def _native_pools_system_identity():
    try:
        version = getattr(load_py_core(), "_ASYNC_POOL_AUTH_VERSION", None)
    except ImportError:
        return False
    return type(version) is int and version >= 2


requires_pooled_system_identity = pytest.mark.skipif(
    not _native_pools_system_identity(),
    reason="installed mssql-python-rs predates pooled system-assigned managed identity",
)


@pytest.fixture
def linux_platform(monkeypatch):
    # Pooled system identity is gated to Linux; the mock server is platform-neutral.
    monkeypatch.setattr("mssql_python.async_query.async_connection.sys.platform", "linux")


MI_CLIENT_ID = "11111111-2222-3333-4444-555555555555"
OTHER_MI_CLIENT_ID = "21111111-2222-3333-4444-555555555555"
MI_PRINCIPAL_ID = "31111111-2222-3333-4444-555555555555"
OTHER_MI_PRINCIPAL_ID = "41111111-2222-3333-4444-555555555555"
ENTRA_TENANT = "test-tenant"
MI_TENANT = ENTRA_TENANT
SERVICE_PRINCIPAL_ID = "31111111-2222-4333-8444-555555555555"
OTHER_SERVICE_PRINCIPAL_ID = "41111111-2222-4333-8444-555555555555"


@pytest.fixture
def pooled_identity(fedauth_server, credentials):
    if not hasattr(fedauth_server, "set_reset_connection_ack"):
        pytest.skip("mock server predates pooled session reset")
    fedauth_server.set_reset_connection_ack(True)

    async def token(instance):
        return SimpleNamespace(token=instance.token, expires_on=int(time.time()) + 3600)

    credentials.get_hook = token
    return fedauth_server


def _identity(connection_string, client_id=MI_CLIENT_ID):
    return connection_string + ";Authentication=ActiveDirectoryMSI;UID=" + client_id


def _system_identity(connection_string):
    return connection_string + ";Authentication=ActiveDirectoryMSI"


def _identity_pool(**overrides):
    options = dict(acquire_timeout=10, cleanup_timeout=10, shutdown_timeout=10, max_size=1)
    options.update(overrides)
    return _AsyncPool(**options)


def _service_principal(
    connection_string,
    client_id=SERVICE_PRINCIPAL_ID,
    credential="dummy-secret",
):
    return (
        connection_string
        + ";Authentication=ActiveDirectoryServicePrincipal;UID="
        + client_id
        + ";PWD="
        + credential
    )


@requires_pooled_service_principal
async def test_pooled_service_principal_hit_reuses_session_without_a_token(
    connection_string, pooled_identity, credentials
):
    async with _identity_pool() as pool:
        for _ in range(2):
            connection = await asyncio.wait_for(
                _AsyncConnection.connect(
                    _service_principal(connection_string),
                    autocommit=True,
                    pool=pool,
                    entra_tenant=ENTRA_TENANT,
                ),
                10,
            )
            await asyncio.wait_for(assert_query(connection), 5)
            await connection.close()

    assert pooled_identity.connection_count() == 1
    assert len(credentials.instances) == 1
    credential = credentials.instances[0]
    assert credential.name == "ClientSecretCredential"
    assert credential.options == {
        "tenant_id": ENTRA_TENANT,
        "client_id": SERVICE_PRINCIPAL_ID,
        "client_secret": "dummy-secret",
        "authority": "login.microsoftonline.com",
    }
    assert credential.scopes == ["https://database.windows.net/.default"]
    assert credential.close_calls == 1


@requires_pooled_service_principal
async def test_pooled_service_principal_partitions_client_and_credential(
    connection_string, pooled_identity, credentials
):
    variants = [
        _service_principal(connection_string),
        _service_principal(connection_string, credential="secret123"),
        _service_principal(connection_string, client_id=OTHER_SERVICE_PRINCIPAL_ID),
    ]
    async with _identity_pool() as pool:
        for value in variants:
            connection = await asyncio.wait_for(
                _AsyncConnection.connect(
                    value,
                    pool=pool,
                    entra_tenant=ENTRA_TENANT,
                ),
                10,
            )
            await connection.close()

    assert pooled_identity.connection_count() == 3
    assert len(credentials.instances) == 3
    assert all(credential.close_calls == 1 for credential in credentials.instances)


@requires_pooled_service_principal
async def test_pooled_service_principal_rejects_untrusted_server_tenant(
    connection_string, pooled_identity, credentials
):
    async with _identity_pool() as pool:
        with pytest.raises(OperationalError):
            await asyncio.wait_for(
                _AsyncConnection.connect(
                    _service_principal(connection_string),
                    pool=pool,
                    entra_tenant="other-tenant",
                ),
                10,
            )

    assert not credentials.instances
    assert pooled_identity.get_last_access_token() is None


@requires_pooled_service_principal
async def test_pooled_service_principal_warm_pool_isolates_tenants(
    connection_string, pooled_identity, credentials
):
    async with _identity_pool() as pool:
        first = await _AsyncConnection.connect(
            _service_principal(connection_string),
            autocommit=True,
            pool=pool,
            entra_tenant=ENTRA_TENANT,
        )
        await first.close()
        credential = credentials.instances[0]
        assert pooled_identity.connection_count() == 1
        assert pooled_identity.get_last_access_token() == credential.token

        with pytest.raises(OperationalError) as rejected:
            await _AsyncConnection.connect(
                _service_principal(connection_string),
                autocommit=True,
                pool=pool,
                entra_tenant="other-tenant",
            )
        assert "Entra authority tenant changed" in "".join(
            traceback.format_exception(rejected.value)
        )
        assert pooled_identity.connection_count() == 2
        assert len(credentials.instances) == 1
        assert credential.scopes == ["https://database.windows.net/.default"]
        assert credential.close_calls == 1
        assert pooled_identity.get_last_access_token() is None

        same_tenant = await _AsyncConnection.connect(
            _service_principal(connection_string),
            autocommit=True,
            pool=pool,
            entra_tenant=ENTRA_TENANT,
        )
        await assert_query(same_tenant)
        await same_tenant.close()
        assert pooled_identity.connection_count() == 2
        assert len(credentials.instances) == 1
        assert credential.scopes == ["https://database.windows.net/.default"]
        assert credential.close_calls == 1
        assert pooled_identity.has_received_token(credential.token)


@requires_pooled_identity
async def test_pooled_managed_identity_hit_reuses_session_without_a_token(
    connection_string, pooled_identity, credentials
):
    async with _identity_pool() as pool:
        for _ in range(2):
            connection = await asyncio.wait_for(
                _AsyncConnection.connect(
                    _identity(connection_string),
                    autocommit=True,
                    pool=pool,
                    managed_identity_tenant=MI_TENANT,
                ),
                10,
            )
            await asyncio.wait_for(assert_query(connection), 5)
            await connection.close()

    assert pooled_identity.connection_count() == 1
    assert len(credentials.instances) == 1
    credential = credentials.instances[0]
    assert credential.name == "ManagedIdentityCredential"
    assert credential.options == {"client_id": MI_CLIENT_ID}
    assert credential.scopes == ["https://database.windows.net/.default"]
    assert credential.close_calls == 1


@requires_pooled_system_identity
async def test_pooled_system_assigned_identity_hit_reuses_session_without_client_id(
    connection_string, pooled_identity, credentials, linux_platform
):
    async with _identity_pool() as pool:
        for _ in range(2):
            connection = await asyncio.wait_for(
                _AsyncConnection.connect(
                    _system_identity(connection_string),
                    autocommit=True,
                    pool=pool,
                    managed_identity_tenant=MI_TENANT,
                    managed_identity_principal_id=MI_PRINCIPAL_ID,
                ),
                10,
            )
            await asyncio.wait_for(assert_query(connection), 5)
            await connection.close()

    assert pooled_identity.connection_count() == 1
    assert len(credentials.instances) == 1
    credential = credentials.instances[0]
    assert credential.name == "ManagedIdentityCredential"
    assert credential.options == {"_exclude_workload_identity_credential": True}
    assert credential.scopes == ["https://database.windows.net/.default"]
    assert credential.close_calls == 1


@requires_pooled_system_identity
async def test_pooled_system_assigned_identity_partitions_by_principal(
    connection_string, pooled_identity, credentials, linux_platform
):
    async with _identity_pool() as pool:
        for principal_id in (MI_PRINCIPAL_ID, OTHER_MI_PRINCIPAL_ID):
            connection = await asyncio.wait_for(
                _AsyncConnection.connect(
                    _system_identity(connection_string),
                    pool=pool,
                    managed_identity_tenant=MI_TENANT,
                    managed_identity_principal_id=principal_id,
                ),
                10,
            )
            await connection.close()

    assert pooled_identity.connection_count() == 2
    assert len(credentials.instances) == 2


@requires_pooled_identity
async def test_pooled_managed_identity_partitions_by_client_id(
    connection_string, pooled_identity, credentials
):
    async with _identity_pool() as pool:
        for client_id in (MI_CLIENT_ID, OTHER_MI_CLIENT_ID):
            connection = await asyncio.wait_for(
                _AsyncConnection.connect(
                    _identity(connection_string, client_id),
                    autocommit=True,
                    pool=pool,
                    managed_identity_tenant=MI_TENANT,
                ),
                10,
            )
            await connection.close()

    assert pooled_identity.connection_count() == 2
    assert [credential.options for credential in credentials.instances] == [
        {"client_id": MI_CLIENT_ID},
        {"client_id": OTHER_MI_CLIENT_ID},
    ]


@requires_pooled_identity
async def test_pooled_managed_identity_rejects_untrusted_server_tenant(
    connection_string, pooled_identity, credentials
):
    async with _identity_pool() as pool:
        with pytest.raises(OperationalError):
            await asyncio.wait_for(
                _AsyncConnection.connect(
                    _identity(connection_string),
                    pool=pool,
                    managed_identity_tenant="other-tenant",
                ),
                10,
            )

    assert not credentials.instances
    assert pooled_identity.get_last_access_token() is None


@requires_pooled_identity
async def test_pooled_managed_identity_warm_pool_isolates_tenants(
    connection_string, pooled_identity, credentials
):
    async with _identity_pool() as pool:
        first = await _AsyncConnection.connect(
            _identity(connection_string),
            autocommit=True,
            pool=pool,
            managed_identity_tenant=MI_TENANT,
        )
        await first.close()
        credential = credentials.instances[0]
        assert pooled_identity.get_last_access_token() == credential.token

        with pytest.raises(OperationalError) as rejected:
            await _AsyncConnection.connect(
                _identity(connection_string),
                autocommit=True,
                pool=pool,
                managed_identity_tenant="other-tenant",
            )
        assert "Entra authority tenant changed" in "".join(
            traceback.format_exception(rejected.value)
        )
        assert len(credentials.instances) == 1
        assert credential.scopes == ["https://database.windows.net/.default"]
        assert credential.close_calls == 1
        assert pooled_identity.get_last_access_token() is None
        connections_after_rejection = pooled_identity.connection_count()

        same_tenant = await _AsyncConnection.connect(
            _identity(connection_string),
            autocommit=True,
            pool=pool,
            managed_identity_tenant=MI_TENANT,
        )
        await assert_query(same_tenant)
        await same_tenant.close()
        assert pooled_identity.connection_count() == connections_after_rejection
        assert len(credentials.instances) == 1


@requires_pooled_identity
@pytest.mark.parametrize("interrupt", ("cancel", "timeout"))
async def test_pooled_managed_identity_wrapper_interrupt_releases_capacity(
    connection_string, pooled_identity, credentials, monkeypatch, interrupt
):
    async def token(credential):
        if len(credentials.instances) > 1:
            return SimpleNamespace(
                token=credential.token,
                expires_on=int(time.time()) + 3600,
            )
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            return SimpleNamespace(
                token=credential.token,
                expires_on=int(time.time()) + 3600,
            )

    credentials.get_hook = token
    pool = _identity_pool()
    native_connect = load_py_core().PyAsyncConnection.connect
    forwarded_budgets = []

    def connect_with_later_native_budget(*args, **kwargs):
        forwarded_budgets.append(kwargs["acquire_timeout"])
        kwargs["acquire_timeout"] = 30
        return native_connect(*args, **kwargs)

    backend = SimpleNamespace(
        PyAsyncConnection=SimpleNamespace(connect=connect_with_later_native_budget)
    )
    monkeypatch.setattr(
        "mssql_python.async_query.async_connection.load_py_core",
        lambda: backend,
    )
    async with pool:
        connect = asyncio.create_task(
            _AsyncConnection.connect(
                _identity(connection_string),
                autocommit=True,
                pool=pool,
                acquire_timeout=1 if interrupt == "timeout" else None,
                managed_identity_tenant=MI_TENANT,
            )
        )
        await asyncio.wait_for(credentials.started.wait(), 5)
        if interrupt == "cancel":
            connect.cancel()
            with pytest.raises(asyncio.CancelledError):
                await connect
        else:
            with pytest.raises(OperationalError) as caught:
                await asyncio.wait_for(connect, 5)
            assert caught.value.pool_reason == "AcquireTimeout"
            assert 0 < forwarded_budgets[0] <= 1

        interrupted = credentials.instances[0]
        await asyncio.wait_for(interrupted.settled.wait(), 5)
        await asyncio.wait_for(interrupted.closed.wait(), 5)
        assert interrupted.close_calls == 1
        assert not pooled_identity.has_received_token(interrupted.token)

        replacement = await asyncio.wait_for(
            _AsyncConnection.connect(
                _identity(connection_string),
                autocommit=True,
                pool=pool,
                managed_identity_tenant=MI_TENANT,
            ),
            5,
        )
        await assert_query(replacement)
        await replacement.close()
        assert len(credentials.instances) == 2
        assert credentials.instances[1].close_calls == 1
        assert pooled_identity.get_last_access_token() == credentials.instances[1].token


def _raise_private_failure(name, secret=None):
    suffix = f": {secret}" if secret is not None else ""
    try:
        raise RuntimeError(f"private-{name}-inner-diagnostic{suffix}")
    except RuntimeError as cause:
        error = RuntimeError(f"private-{name}-outer-diagnostic{suffix}")
        if hasattr(error, "add_note"):
            error.add_note(f"private-{name}-note{suffix}")
        raise error from cause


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


def test_rendered_chain_reaches_a_suppressed_context():
    try:
        try:
            _raise_private_failure("chain")
        except RuntimeError:
            raise OperationalError("sanitized", "sanitized") from None
    except OperationalError as error:
        assert "private-chain-outer-diagnostic" not in "".join(traceback.format_exception(error))
        rendered = _rendered_chain(error)
    for sentinel in ("inner-diagnostic", "outer-diagnostic", "note"):
        if sentinel == "note" and sys.version_info < (3, 11):
            continue
        assert f"private-chain-{sentinel}" in rendered


async def test_private_failure_fixture_preserves_explicit_chain():
    with pytest.raises(RuntimeError, match="private-fixture-outer-diagnostic") as caught:
        _raise_private_failure("fixture")

    assert isinstance(caught.value.__cause__, RuntimeError)
    assert str(caught.value.__cause__) == "private-fixture-inner-diagnostic"
    if hasattr(caught.value, "add_note"):
        assert caught.value.__notes__ == ["private-fixture-note"]


@pytest.mark.parametrize(
    "provider",
    (
        pytest.param("managed-identity", marks=requires_pooled_identity),
        pytest.param("service-principal", marks=requires_pooled_service_principal),
    ),
)
@pytest.mark.parametrize("failure", ("token", "close"))
async def test_pooled_wrapper_redacts_provider_failures(
    connection_string, pooled_identity, credentials, driver_log, provider, failure
):
    service_principal = provider == "service-principal"
    client_secret = "connection-client-secret-sentinel" if service_principal else None
    connection_value = (
        _service_principal(connection_string, credential=client_secret)
        if client_secret is not None
        else _identity(connection_string)
    )
    tenant_options = (
        {"entra_tenant": ENTRA_TENANT}
        if service_principal
        else {"managed_identity_tenant": MI_TENANT}
    )

    async def token(credential):
        if failure == "token":
            _raise_private_failure("token", client_secret)
        return SimpleNamespace(
            token=credential.token,
            expires_on=int(time.time()) + 3600,
        )

    async def close(_credential):
        if failure == "close":
            _raise_private_failure("close", client_secret)

    credentials.get_hook = token
    credentials.close_hook = close
    async with _identity_pool() as pool:
        with pytest.raises(OperationalError) as caught:
            await _AsyncConnection.connect(
                connection_value,
                autocommit=True,
                pool=pool,
                python_logger=driver_logging.logger,
                **tenant_options,
            )

        failed = credentials.instances[0]
        await asyncio.wait_for(failed.closed.wait(), 5)
        rendered = _rendered_chain(caught.value)
        sentinels = [
            f"private-{failure}-inner-diagnostic",
            f"private-{failure}-outer-diagnostic",
            f"private-{failure}-note",
        ]
        if client_secret is not None:
            sentinels.append(client_secret)
        for sentinel in sentinels:
            assert sentinel not in rendered
            assert sentinel not in driver_log.text
        assert "Async exception translation" in driver_log.text
        assert failed.close_calls == 1
        assert not pooled_identity.has_received_token(failed.token)

        async def successful_token(credential):
            return SimpleNamespace(
                token=credential.token,
                expires_on=int(time.time()) + 3600,
            )

        credentials.get_hook = successful_token
        credentials.close_hook = None
        replacement = await _AsyncConnection.connect(
            connection_value,
            autocommit=True,
            pool=pool,
            **tenant_options,
        )
        await assert_query(replacement)
        await replacement.close()
        assert len(credentials.instances) == 2
        assert failed.close_calls == 1
        assert credentials.instances[1].close_calls == 1
        assert pooled_identity.get_last_access_token() == credentials.instances[1].token


# Pooled caller-owned token providers through the internal async pool. The exact
# token keys the pool; tokens are synthetic and only the provider is mocked.


def _native_pools_token_provider():
    try:
        version = getattr(load_py_core(), "_ASYNC_POOL_TOKEN_PROVIDER_VERSION", None)
    except ImportError:
        return False
    return type(version) is int and version >= 1


# token_provider was already a native connect argument, so the runtime advertises
# pooled support with a module attribute instead of a signature change.
requires_pooled_token_provider = pytest.mark.skipif(
    not _native_pools_token_provider(),
    reason="installed mssql-python-rs predates pooled token providers",
)

SQL_SCOPE = "https://database.windows.net/.default"


@pytest.fixture
def pooled_provider_server(fedauth_server):
    if not hasattr(fedauth_server, "set_reset_connection_ack"):
        pytest.skip("mock server predates pooled session reset")
    fedauth_server.set_reset_connection_ack(True)
    return fedauth_server


async def _pooled_provider_connect(connection_string, pool, provider, **kwargs):
    return await asyncio.wait_for(
        _AsyncConnection.connect(
            connection_string, autocommit=True, pool=pool, token_provider=provider, **kwargs
        ),
        10,
    )


@requires_pooled_token_provider
@pytest.mark.parametrize("expires", (False, True), ids=("unknown-expiry", "known-expiry"))
async def test_pooled_token_provider_reuses_session_and_runs_once_per_connect(
    connection_string, pooled_provider_server, credentials, expires
):
    if expires:

        async def token(credential):
            return SimpleNamespace(token=credential.token, expires_on=int(time.time()) + 3600)

        credentials.get_hook = token
    provider = credentials.create()
    try:
        async with _identity_pool() as pool:
            for caller in ("first", "hit", "second-hit"):
                credentials.identity.set(caller)
                connection = await _pooled_provider_connect(connection_string, pool, provider)
                await asyncio.wait_for(assert_query(connection), 5)
                await connection.close()

        assert pooled_provider_server.connection_count() == 1
        assert pooled_provider_server.get_last_access_token() == provider.token
        assert provider.scopes == [SQL_SCOPE] * 3
        assert provider.token_options == [{}] * 3
        assert provider.identities == ["first", "hit", "second-hit"]
        assert provider.close_calls == 0
    finally:
        await provider.close()


@requires_pooled_token_provider
async def test_pooled_token_provider_rotation_opens_a_new_session(
    connection_string, pooled_provider_server, credentials
):
    async def rotate(credential):
        return SimpleNamespace(token=f"{credential.token}-{min(len(credential.scopes), 2)}")

    credentials.get_hook = rotate
    provider = credentials.create()
    try:
        async with _identity_pool() as pool:
            for _ in range(3):
                connection = await _pooled_provider_connect(connection_string, pool, provider)
                await asyncio.wait_for(assert_query(connection), 5)
                await connection.close()

        assert provider.scopes == [SQL_SCOPE] * 3
        assert pooled_provider_server.connection_count() == 2
        assert pooled_provider_server.has_received_token(f"{provider.token}-1")
        assert pooled_provider_server.get_last_access_token() == f"{provider.token}-2"
        assert provider.close_calls == 0
    finally:
        await provider.close()


@requires_pooled_token_provider
async def test_pooled_token_provider_inside_refresh_margin_fails_closed(
    connection_string, pooled_provider_server, credentials
):
    async def near_expiry(credential):
        return SimpleNamespace(token=credential.token, expires_on=int(time.time()) + 60)

    credentials.get_hook = near_expiry
    provider = credentials.create()
    try:
        async with _identity_pool() as pool:
            with pytest.raises(OperationalError) as caught:
                await _pooled_provider_connect(connection_string, pool, provider)
        assert caught.value.pool_reason == "TokenExpired"
        assert provider.token not in _rendered_chain(caught.value)
        assert pooled_provider_server.connection_count() == 0
    finally:
        await provider.close()


@requires_pooled_token_provider
async def test_pooled_token_provider_redacts_failures_without_fallback(
    connection_string, pooled_provider_server, credentials, driver_log
):
    async def fail(_credential):
        _raise_private_failure("pooled-provider")

    credentials.get_hook = fail
    provider = credentials.create()
    try:
        async with _identity_pool() as pool:
            with pytest.raises(OperationalError) as caught:
                await _pooled_provider_connect(
                    connection_string, pool, provider, python_logger=driver_logging.logger
                )
            rendered = _rendered_chain(caught.value)
            for sentinel in (
                "private-pooled-provider-inner-diagnostic",
                "private-pooled-provider-outer-diagnostic",
                "private-pooled-provider-note",
            ):
                assert sentinel not in rendered
                assert sentinel not in driver_log.text
            assert "Async exception translation" in driver_log.text
            assert pooled_provider_server.connection_count() == 0
            assert len(credentials.instances) == 1

            # max_size=1: the failed connect released its capacity.
            credentials.get_hook = None
            replacement = await _pooled_provider_connect(connection_string, pool, provider)
            await assert_query(replacement)
            await replacement.close()
        assert provider.scopes == [SQL_SCOPE] * 2
        assert provider.close_calls == 0
        assert pooled_provider_server.get_last_access_token() == provider.token
    finally:
        await provider.close()


@requires_pooled_token_provider
@pytest.mark.parametrize("interrupt", ("cancel", "native-timeout", "wrapper-timeout"))
async def test_pooled_token_provider_interrupt_discards_late_token_and_restores_capacity(
    connection_string, pooled_provider_server, credentials, monkeypatch, interrupt
):
    async def late(credential):
        if len(credential.scopes) > 1:
            return SimpleNamespace(token=credential.token)
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            # A suppressed cancellation still cannot publish this token.
            return SimpleNamespace(token=credential.token + "-late")

    credentials.get_hook = late
    provider = credentials.create()
    if interrupt != "cancel":
        native_connect = load_py_core().PyAsyncConnection.connect

        def connect_with_native_budget(*args, **kwargs):
            # Make exactly one layer's deadline fire first.
            kwargs["acquire_timeout"] = 30 if interrupt == "wrapper-timeout" else 0.5
            return native_connect(*args, **kwargs)

        backend = SimpleNamespace(
            PyAsyncConnection=SimpleNamespace(connect=connect_with_native_budget)
        )
        monkeypatch.setattr(
            "mssql_python.async_query.async_connection.load_py_core", lambda: backend
        )
    try:
        async with _identity_pool() as pool:
            connect = asyncio.create_task(
                _AsyncConnection.connect(
                    connection_string,
                    autocommit=True,
                    pool=pool,
                    token_provider=provider,
                    acquire_timeout=None if interrupt == "cancel" else 1,
                )
            )
            await asyncio.wait_for(credentials.started.wait(), 5)
            if interrupt == "cancel":
                connect.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await connect
            else:
                with pytest.raises(OperationalError) as caught:
                    await asyncio.wait_for(connect, 5)
                assert caught.value.pool_reason == "AcquireTimeout"
                native_stage = "ResolveToken" in str(caught.value)
                assert native_stage == (interrupt == "native-timeout")
            await asyncio.wait_for(provider.settled.wait(), 5)
            await asyncio.sleep(0.1)

            replacement = await _pooled_provider_connect(connection_string, pool, provider)
            await assert_query(replacement)
            await replacement.close()
        assert not pooled_provider_server.has_received_token(provider.token + "-late")
        assert pooled_provider_server.get_last_access_token() == provider.token
        assert pooled_provider_server.connection_count() == 1
        assert provider.scopes == [SQL_SCOPE] * 2
        assert provider.close_calls == 0
    finally:
        await provider.close()


@requires_pooled_token_provider
async def test_pooled_token_provider_idle_session_keeps_no_provider_reference(
    connection_string, pooled_provider_server, credentials
):
    async with _identity_pool() as pool:
        provider = credentials.create()
        token = provider.token
        reference = weakref.ref(provider)
        connection = await _pooled_provider_connect(connection_string, pool, provider)
        await connection.close()
        credentials.instances.clear()
        del provider, connection
        for _ in range(20):
            gc.collect()
            if reference() is None:
                break
            await asyncio.sleep(0)
        assert reference() is None

        async def same_token(_credential):
            return SimpleNamespace(token=token)

        credentials.get_hook = same_token
        replacement_provider = credentials.create()
        replacement = await _pooled_provider_connect(connection_string, pool, replacement_provider)
        await replacement.close()
    assert pooled_provider_server.connection_count() == 1


# Raw access tokens supplied as attrs_before[SQL_COPT_SS_ACCESS_TOKEN]. The wrapper
# decodes the sync length-prefixed structure once; the mock server reports the
# token it received over TDS, so these cover the full encoding round trip.

RAW_TOKEN = "raw-access-token-0123456789abcdef"
OTHER_RAW_TOKEN = "raw-access-token-fedcba9876543210"


def _token_struct(token):
    payload = token.encode("utf-16-le")
    return len(payload).to_bytes(4, "little") + payload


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


async def _raw_token_connect(connection_string, token, **kwargs):
    return await asyncio.wait_for(
        _AsyncConnection.connect(
            connection_string,
            autocommit=True,
            attrs_before={1256: _token_struct(token)},
            **kwargs,
        ),
        10,
    )


@pytest.mark.parametrize(
    "token",
    (RAW_TOKEN, "jwt-\u00e9-\U0001f511-utf16"),
    ids=("ascii", "non-bmp"),
)
async def test_direct_raw_token_sends_the_decoded_token(
    connection_string, fedauth_server, credentials, token
):
    connection = await _raw_token_connect(connection_string, token, timeout=5)
    async with connection:
        await asyncio.wait_for(assert_query(connection), 5)
    assert fedauth_server.get_last_access_token() == token
    assert not credentials.instances


@requires_pooled_raw_token
async def test_pooled_raw_token_reuses_by_exact_token_without_refresh(
    connection_string, pooled_provider_server, credentials, driver_log
):
    async with _identity_pool() as pool:
        for token in (RAW_TOKEN, RAW_TOKEN, OTHER_RAW_TOKEN, OTHER_RAW_TOKEN):
            connection = await _raw_token_connect(
                connection_string, token, pool=pool, python_logger=driver_logging.logger
            )
            await asyncio.wait_for(assert_query(connection), 5)
            await connection.close()

    # Same token reuses; a different token never reuses the first token's session.
    assert pooled_provider_server.connection_count() == 2
    assert pooled_provider_server.has_received_token(RAW_TOKEN)
    assert pooled_provider_server.get_last_access_token() == OTHER_RAW_TOKEN
    assert not credentials.instances
    assert driver_log.text
    for token in (RAW_TOKEN, OTHER_RAW_TOKEN):
        assert token not in driver_log.text


@requires_pooled_raw_token
async def test_pooled_raw_token_disabled_admission_opens_directly(
    connection_string, pooled_provider_server
):
    async with _identity_pool() as pool:
        pool.disable()
        for _ in range(2):
            connection = await _raw_token_connect(connection_string, RAW_TOKEN, pool=pool)
            await connection.close()
    assert pooled_provider_server.connection_count() == 2
    assert pooled_provider_server.get_last_access_token() == RAW_TOKEN


def _native_pool_available():
    try:
        return hasattr(load_py_core(), "_AsyncPool")
    except ImportError:
        return False


@pytest.mark.parametrize(
    "pooled",
    (
        False,
        pytest.param(
            True,
            marks=pytest.mark.skipif(
                not _native_pool_available(),
                reason="installed mssql-python-rs predates the native async pool",
            ),
        ),
    ),
    ids=("direct", "pooled"),
)
@pytest.mark.parametrize(
    ("suffix", "arguments"),
    (
        (";Authentication=ActiveDirectoryMSI;UID=" + MI_CLIENT_ID, {}),
        (";UID=user;PWD=pass", {}),
        (";Trusted_Connection=Yes", {}),
        ("", {"managed_identity_tenant": MI_TENANT}),
        ("", {"entra_tenant": ENTRA_TENANT}),
        ("", {"managed_identity_principal_id": MI_PRINCIPAL_ID}),
        ("", {"token_provider": "provider"}),
    ),
    ids=(
        "managed-identity",
        "sql-login",
        "trusted",
        "tenant",
        "entra-tenant",
        "principal-id",
        "provider",
    ),
)
async def test_raw_token_conflicts_fail_before_io_without_the_token(
    connection_string, fedauth_server, credentials, driver_log, suffix, arguments, pooled
):
    if arguments.get("token_provider") == "provider":
        arguments = {"token_provider": credentials.create()}
    pool = _identity_pool() if pooled else None
    try:
        with pytest.raises(InterfaceError) as caught:
            await _raw_token_connect(connection_string + suffix, RAW_TOKEN, pool=pool, **arguments)
    finally:
        if pool is not None:
            await pool.aclose()
    assert RAW_TOKEN not in "".join(traceback.format_exception(caught.value))
    assert RAW_TOKEN not in driver_log.text
    assert fedauth_server.connection_count() == 0
    assert all(not instance.scopes for instance in credentials.instances)


# Pooled ActiveDirectoryDefault through the internal async pool. The driver owns one
# DefaultAzureCredential per connect; the exact token it resolves keys the pool.


def _native_pools_default():
    try:
        version = getattr(load_py_core(), "_ASYNC_POOL_DEFAULT_VERSION", None)
    except ImportError:
        return False
    return type(version) is int and version >= 1


# The entra_tenant signature predates pooled Default, so support is advertised by a
# module attribute.
requires_pooled_default = pytest.mark.skipif(
    not _native_pools_default(),
    reason="installed mssql-python-rs predates pooled ActiveDirectoryDefault",
)

DEFAULT_TOKEN = "pooled-default-wrapper-token"


@pytest.fixture
def pooled_default(fedauth_server, credentials):
    if not hasattr(fedauth_server, "set_reset_connection_ack"):
        pytest.skip("mock server predates pooled session reset")
    fedauth_server.set_reset_connection_ack(True)

    async def token(_credential):
        return SimpleNamespace(token=DEFAULT_TOKEN, expires_on=int(time.time()) + 3600)

    credentials.get_hook = token
    return fedauth_server


def _default(connection_string):
    return connection_string + ";Authentication=ActiveDirectoryDefault"


async def _pooled_default_connect(connection_string, pool, **kwargs):
    kwargs.setdefault("entra_tenant", ENTRA_TENANT)
    return await asyncio.wait_for(
        _AsyncConnection.connect(_default(connection_string), autocommit=True, pool=pool, **kwargs),
        10,
    )


def _assert_each_default_credential_closed_once(credentials):
    assert credentials.instances
    for credential in credentials.instances:
        assert credential.name == "DefaultAzureCredential"
        assert credential.options == {"authority": "login.microsoftonline.com"}
        assert credential.close_calls == 1
        assert credential.closed.is_set()


@requires_pooled_default
async def test_pooled_default_reuses_session_for_the_same_token(
    connection_string, pooled_default, credentials
):
    async with _identity_pool() as pool:
        for caller in ("first", "hit", "second-hit"):
            credentials.identity.set(caller)
            connection = await _pooled_default_connect(connection_string, pool)
            await asyncio.wait_for(assert_query(connection), 5)
            await connection.close()

    assert pooled_default.connection_count() == 1
    assert pooled_default.get_last_access_token() == DEFAULT_TOKEN
    assert len(credentials.instances) == 3
    for credential, caller in zip(credentials.instances, ("first", "hit", "second-hit")):
        assert credential.scopes == [SQL_SCOPE]
        # The trusted tenant is requested before lookup instead of FEDAUTHINFO.
        assert credential.token_options == [{"tenant_id": ENTRA_TENANT}]
        assert credential.identities == [caller]
    _assert_each_default_credential_closed_once(credentials)


@requires_pooled_default
async def test_pooled_default_rotation_never_reuses_another_tokens_session(
    connection_string, pooled_default, credentials
):
    async def rotate(credential):
        index = credentials.instances.index(credential)
        token = ("first", "second", "second")[index]
        return SimpleNamespace(token=f"{DEFAULT_TOKEN}-{token}", expires_on=int(time.time()) + 3600)

    credentials.get_hook = rotate
    async with _identity_pool() as pool:
        for _ in range(3):
            connection = await _pooled_default_connect(connection_string, pool)
            await asyncio.wait_for(assert_query(connection), 5)
            await connection.close()

    assert pooled_default.connection_count() == 2
    assert pooled_default.has_received_token(f"{DEFAULT_TOKEN}-first")
    assert pooled_default.get_last_access_token() == f"{DEFAULT_TOKEN}-second"
    _assert_each_default_credential_closed_once(credentials)


@requires_pooled_default
async def test_pooled_default_inside_refresh_margin_fails_closed(
    connection_string, pooled_default, credentials
):
    async def near_expiry(_credential):
        return SimpleNamespace(token=DEFAULT_TOKEN, expires_on=int(time.time()) + 60)

    credentials.get_hook = near_expiry
    async with _identity_pool() as pool:
        with pytest.raises(OperationalError) as caught:
            await _pooled_default_connect(connection_string, pool)
    assert caught.value.pool_reason == "TokenExpired"
    assert DEFAULT_TOKEN not in _rendered_chain(caught.value)
    assert pooled_default.connection_count() == 0
    _assert_each_default_credential_closed_once(credentials)


@requires_pooled_default
@pytest.mark.parametrize("failure", ("token", "close"))
async def test_pooled_default_redacts_credential_failures_without_fallback(
    connection_string, pooled_default, credentials, driver_log, failure
):
    async def fail_token(_credential):
        _raise_private_failure("pooled-default")

    async def fail_close(_credential):
        _raise_private_failure("pooled-default")

    if failure == "token":
        credentials.get_hook = fail_token
    else:
        credentials.close_hook = fail_close
    async with _identity_pool() as pool:
        with pytest.raises(OperationalError) as caught:
            await _pooled_default_connect(
                connection_string, pool, python_logger=driver_logging.logger
            )
        rendered = _rendered_chain(caught.value)
        for sentinel in (
            "private-pooled-default-inner-diagnostic",
            "private-pooled-default-outer-diagnostic",
            "private-pooled-default-note",
            DEFAULT_TOKEN,
        ):
            assert sentinel not in rendered
            assert sentinel not in driver_log.text
        assert "Async exception translation" in driver_log.text
        assert pooled_default.connection_count() == 0

        # max_size=1: the failed connect released its capacity.
        async def token(_credential):
            return SimpleNamespace(token=DEFAULT_TOKEN, expires_on=int(time.time()) + 3600)

        credentials.get_hook = token
        credentials.close_hook = None
        replacement = await _pooled_default_connect(connection_string, pool)
        await assert_query(replacement)
        await replacement.close()
    assert len(credentials.instances) == 2
    _assert_each_default_credential_closed_once(credentials)
    assert pooled_default.get_last_access_token() == DEFAULT_TOKEN


@requires_pooled_default
@pytest.mark.parametrize("interrupt", ("cancel", "native-timeout", "wrapper-timeout"))
async def test_pooled_default_interrupt_discards_late_token_and_restores_capacity(
    connection_string, pooled_default, credentials, monkeypatch, interrupt
):
    async def late(credential):
        if credentials.instances.index(credential) > 0:
            return SimpleNamespace(token=DEFAULT_TOKEN, expires_on=int(time.time()) + 3600)
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            # A suppressed cancellation still cannot publish this token.
            return SimpleNamespace(
                token=DEFAULT_TOKEN + "-late", expires_on=int(time.time()) + 3600
            )

    credentials.get_hook = late
    if interrupt != "cancel":
        native_connect = load_py_core().PyAsyncConnection.connect

        def connect_with_native_budget(*args, **kwargs):
            # Make exactly one layer's deadline fire first.
            kwargs["acquire_timeout"] = 30 if interrupt == "wrapper-timeout" else 0.5
            return native_connect(*args, **kwargs)

        # The wrapper reads the signature to detect entra_tenant support.
        connect_with_native_budget.__text_signature__ = native_connect.__text_signature__
        backend = SimpleNamespace(
            PyAsyncConnection=SimpleNamespace(connect=connect_with_native_budget)
        )
        monkeypatch.setattr(
            "mssql_python.async_query.async_connection.load_py_core", lambda: backend
        )
    async with _identity_pool() as pool:
        connect = asyncio.create_task(
            _AsyncConnection.connect(
                _default(connection_string),
                autocommit=True,
                pool=pool,
                entra_tenant=ENTRA_TENANT,
                acquire_timeout=None if interrupt == "cancel" else 1,
            )
        )
        await asyncio.wait_for(credentials.started.wait(), 5)
        if interrupt == "cancel":
            connect.cancel()
            with pytest.raises(asyncio.CancelledError):
                await connect
        else:
            with pytest.raises(OperationalError) as caught:
                await asyncio.wait_for(connect, 5)
            assert caught.value.pool_reason == "AcquireTimeout"
            native_stage = "ResolveToken" in str(caught.value)
            assert native_stage == (interrupt == "native-timeout")
        await asyncio.wait_for(credentials.instances[0].closed.wait(), 5)

        replacement = await _pooled_default_connect(connection_string, pool)
        await assert_query(replacement)
        await replacement.close()
    assert not pooled_default.has_received_token(DEFAULT_TOKEN + "-late")
    assert pooled_default.get_last_access_token() == DEFAULT_TOKEN
    assert pooled_default.connection_count() == 1
    assert len(credentials.instances) == 2
    _assert_each_default_credential_closed_once(credentials)


@requires_pooled_default
async def test_pooled_default_idle_session_keeps_no_credential_reference(
    connection_string, pooled_default, credentials
):
    async with _identity_pool() as pool:
        connection = await _pooled_default_connect(connection_string, pool)
        await connection.close()
        reference = weakref.ref(credentials.instances[0])
        credentials.instances.clear()
        del connection
        for _ in range(20):
            gc.collect()
            if reference() is None:
                break
            await asyncio.sleep(0)
        assert reference() is None

        replacement = await _pooled_default_connect(connection_string, pool)
        await replacement.close()
    assert pooled_default.connection_count() == 1
    _assert_each_default_credential_closed_once(credentials)


@requires_pooled_default
async def test_pooled_default_close_waits_for_credential_cleanup(
    connection_string, pooled_default, credentials
):
    closing = asyncio.Event()
    release_close = asyncio.Event()

    async def stalled(_credential):
        await asyncio.Future()

    async def close(_credential):
        closing.set()
        await release_close.wait()

    credentials.get_hook = stalled
    credentials.close_hook = close
    pool = _identity_pool(shutdown_timeout=2)
    connect = asyncio.create_task(_pooled_default_connect(connection_string, pool))
    await asyncio.wait_for(credentials.started.wait(), 5)
    connect.cancel()
    with pytest.raises(asyncio.CancelledError):
        await connect
    await asyncio.wait_for(closing.wait(), 5)
    shutdown = asyncio.create_task(pool.aclose())
    await asyncio.sleep(0.3)
    assert not shutdown.done()
    release_close.set()
    await asyncio.wait_for(shutdown, 5)
    _assert_each_default_credential_closed_once(credentials)
    assert pooled_default.connection_count() == 0


def _native_pool_recovers():
    try:
        version = getattr(load_py_core(), "_ASYNC_POOL_RECOVERY_VERSION", None)
    except ImportError:
        return False
    return type(version) is int and version >= 1


# Only pooled SQL password sessions recover. Recovering an Entra or provider session
# would need a fresh credential, so these modes keep ConnectRetryCount at 0: an
# omitted count must still connect, and a nonzero one fails before any I/O.
UNRECOVERED_POOLED_MODES = (
    pytest.param("managed-identity", marks=requires_pooled_identity, id="managed-identity"),
    pytest.param(
        "service-principal", marks=requires_pooled_service_principal, id="service-principal"
    ),
    pytest.param("default", marks=requires_pooled_default, id="default"),
    pytest.param("token-provider", marks=requires_pooled_token_provider, id="token-provider"),
)


def _without_retry_count(connection_string):
    assert connection_string.endswith(";ConnectRetryCount=0")
    return connection_string[: -len(";ConnectRetryCount=0")]


async def _connect_unrecovered_mode(mode, connection_string, pool, provider):
    if mode == "managed-identity":
        return await _AsyncConnection.connect(
            _identity(connection_string),
            autocommit=True,
            pool=pool,
            managed_identity_tenant=MI_TENANT,
        )
    if mode == "service-principal":
        return await _AsyncConnection.connect(
            _service_principal(connection_string),
            autocommit=True,
            pool=pool,
            entra_tenant=ENTRA_TENANT,
        )
    if mode == "default":
        return await _AsyncConnection.connect(
            _default(connection_string), autocommit=True, pool=pool, entra_tenant=ENTRA_TENANT
        )
    return await _AsyncConnection.connect(
        connection_string, autocommit=True, pool=pool, token_provider=provider
    )


@pytest.mark.parametrize("mode", UNRECOVERED_POOLED_MODES)
async def test_unrecovered_pooled_modes_connect_with_an_omitted_retry_count(
    connection_string, pooled_identity, credentials, mode
):
    connection_string = _without_retry_count(connection_string)
    provider = credentials.create()
    try:
        async with _identity_pool() as pool:
            connection = await asyncio.wait_for(
                _connect_unrecovered_mode(mode, connection_string, pool, provider), 10
            )
            await asyncio.wait_for(assert_query(connection), 5)
            await connection.close()
        assert pooled_identity.connection_count() == 1
    finally:
        await provider.close()


@pytest.mark.parametrize("count", (1, 255))
@pytest.mark.parametrize("mode", UNRECOVERED_POOLED_MODES)
async def test_unrecovered_pooled_modes_reject_a_nonzero_retry_count_before_io(
    connection_string, pooled_identity, credentials, mode, count
):
    connection_string = f"{_without_retry_count(connection_string)};ConnectRetryCount={count}"
    provider = credentials.create()
    # Runtimes before pooled recovery reject any nonzero count with their own message.
    match = "connect_retry_count=0" if _native_pool_recovers() else None
    try:
        async with _identity_pool() as pool:
            with pytest.raises(InterfaceError, match=match):
                await asyncio.wait_for(
                    _connect_unrecovered_mode(mode, connection_string, pool, provider), 10
                )
        assert credentials.instances == [provider]
        assert provider.scopes == []
        assert pooled_identity.connection_count() == 0
    finally:
        await provider.close()
