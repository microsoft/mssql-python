"""Exercise the async wrapper and native FedAuth handshake without Azure access."""

import asyncio
import contextvars
import sys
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

from mssql_python import OperationalError
from mssql_python.async_query import _AsyncConnection  # pyright: ignore[reportPrivateUsage]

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
