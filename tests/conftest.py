"""
This file contains fixtures for the tests in the mssql_python package.
Functions:
- pytest_configure: Add any necessary configuration.
- conn_str: Fixture to get the connection string from environment variables,
  wrapped so its password is not printed in pytest failure output.
- db_connection: Fixture to create and yield a database connection.
- cursor: Fixture to create and yield a cursor from the database connection.
- is_azure_sql_connection: Helper function to detect Azure SQL Database connections.
"""

import pytest
import os
import re
from mssql_python import SQL_DRIVER_NAME, SQL_DRIVER_VER, connect
from mssql_python.connection_string_parser import sanitize_connection_string
import time


class _MaskedConnectionString(str):
    """A str that behaves like the connection string but never reveals its
    password when repr()'d.

    pytest prints every test argument in the failure header (``conn_str =
    '...'``) and uses repr() to do it, so a plain str fixture puts the live
    credential into CI logs on any failure in any test that takes conn_str,
    not just the ones asserting on connection strings. Masking repr() keeps
    the value fully usable while keeping the password out of that output.

    This has to be a subclass rather than a call to
    sanitize_connection_string() at the point of use: pytest reads repr() off
    the object it holds, str.__repr__ cannot be reassigned on the builtin, and
    sanitizing the fixture value itself would leave the tests unable to
    connect.
    """

    __slots__ = ()

    def __repr__(self):
        return repr(sanitize_connection_string(str(self)))


_ENGINE_EDITIONS = {}


def engine_edition(conn_str):
    """Return SERVERPROPERTY('EngineEdition') for conn_str, cached; None if unavailable."""
    if conn_str not in _ENGINE_EDITIONS:
        edition = None
        try:
            with connect(conn_str) as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT CAST(SERVERPROPERTY('EngineEdition') AS INT)")
                edition = cursor.fetchone()[0]
        except Exception:  # pylint: disable=broad-exception-caught
            edition = None
        _ENGINE_EDITIONS[conn_str] = edition
    return _ENGINE_EDITIONS[conn_str]


def is_azure_sql_connection(conn_str):
    """Detect Azure SQL Database by host name or EngineEdition 5 (includes the local container)."""
    if not conn_str:
        return False
    # Look for Server= or server= followed by database.windows.net
    if re.search(r"server\s*=\s*[^;]*database\.windows\.net", conn_str.lower()):
        return True
    return engine_edition(conn_str) == 5


def pytest_addoption(parser):
    parser.addoption(
        "--json-release-qualification",
        action="store_true",
        help="Fail on every skip/xfail in the explicitly selected JSON release test set.",
    )


class _JsonReleaseQualification:
    @staticmethod
    def require_execution(report):
        if report.skipped or hasattr(report, "wasxfail"):
            reason = str(report.longrepr)
            report.outcome = "failed"
            report.longrepr = f"Required JSON qualification case did not pass: {reason}"
            if hasattr(report, "wasxfail"):
                del report.wasxfail

    @pytest.hookimpl(hookwrapper=True)
    def pytest_runtest_makereport(self, item, call):
        outcome = yield
        self.require_execution(outcome.get_result())

    def pytest_collectreport(self, report):
        self.require_execution(report)


def pytest_configure(config):
    if config.getoption("--json-release-qualification"):
        config.pluginmanager.register(_JsonReleaseQualification())


def _json_driver_capabilities(driver_name, driver_version, environ):
    """Select expectations, never infer one JSON capability from another's probe."""
    native = frozenset({"scalar", "tvp", "metadata"})
    declared = environ.get("MSSQL_TEST_JSON_CAPABILITIES")
    if declared is not None:
        capabilities = frozenset(declared.split(","))
        if capabilities == {"none"}:
            capabilities = frozenset()
        elif not capabilities or not capabilities <= native:
            raise ValueError("MSSQL_TEST_JSON_CAPABILITIES must be none or scalar,tvp,metadata")
        if environ.get("MSSQL_TEST_NATIVE_JSON") == "1" and capabilities != native:
            raise ValueError("MSSQL_TEST_NATIVE_JSON=1 requires all JSON capabilities")
        return capabilities
    if environ.get("MSSQL_TEST_NATIVE_JSON") == "1":
        return native

    name = driver_name.casefold()
    if re.fullmatch(r"\d+\.\d+\.\d+(?:\.\d+)?", driver_version):
        version = tuple(int(part) for part in driver_version.split("."))
        # SQLGetInfo omits the final Windows file-version component.
        if len(version) == 3:
            version += (1,)
        if name in {"mssqlodbc.dll", "mssqlodbc.so", "mssqlodbc.dylib"}:
            if version == (18, 6, 2, 1):
                return native
        elif name in {"msodbcsql18.dll", "libmsodbcsql.18.dylib"} or name.startswith(
            "libmsodbcsql-18."
        ):
            if version in {(18, 7, 1, 1), (18, 7, 2, 1)}:
                return frozenset()
            if version == (18, 8, 1, 1):
                return native
    raise ValueError(
        f"Unqualified JSON test driver: {driver_name!r} {driver_version!r}. "
        "Declare its expected scalar,tvp,metadata capabilities (or none) with "
        "MSSQL_TEST_JSON_CAPABILITIES; do not infer them from the Python provider."
    )


@pytest.fixture
def json_driver_capabilities(db_connection, record_property):
    name = db_connection.getinfo(SQL_DRIVER_NAME)
    version = db_connection.getinfo(SQL_DRIVER_VER)
    record_property("json_driver_name", name)
    record_property("json_driver_version", version)
    capabilities = _json_driver_capabilities(name, version, os.environ)
    record_property("json_driver_capabilities", ",".join(sorted(capabilities)) or "none")
    return capabilities


@pytest.fixture(scope="session")
def conn_str():
    conn_str = os.getenv("DB_CONNECTION_STRING")
    return _MaskedConnectionString(conn_str) if conn_str else conn_str


@pytest.fixture(scope="module")
def db_connection(conn_str):
    try:
        conn = connect(conn_str)
    except Exception as e:
        if "Timeout error" in str(e):
            print(f"Database connection failed due to Timeout: {e}. Retrying in 60 seconds.")
            time.sleep(60)
            conn = connect(conn_str)
        else:
            pytest.fail(f"Database connection failed: {e}")
    yield conn
    conn.close()


@pytest.fixture(scope="module")
def cursor(db_connection):
    cursor = db_connection.cursor()
    yield cursor
    cursor.close()


@pytest.fixture
def registered_application_enabled(monkeypatch):
    """Exercise identity logic without enabling it for the published ODBC runtime."""
    from mssql_python import connection as connection_module

    monkeypatch.setattr(connection_module, "_REGISTERED_APPLICATION_RUNTIME_QUALIFIED", True)


@pytest.fixture
def json_bulk_runtime(monkeypatch):
    """Exercise candidate runtimes without enabling the bridge in production."""
    from mssql_python import cursor as cursor_module

    core = pytest.importorskip("mssql_py_core.mssql_py_core", exc_type=ImportError)
    if not hasattr(core, "BulkCopyJson"):
        pytest.skip("Installed Rust runtime has no JSON bulk carrier")
    # Carrier presence admits the runtime to the tests, not to production.
    # The source-failure cases must still verify its fail-fast behavior.
    monkeypatch.setattr(cursor_module, "_BULKCOPY_JSON_RUNTIME_QUALIFIED", True)


@pytest.fixture
def json_bulk_connection(json_bulk_runtime, conn_str):
    from mssql_python import ProgrammingError

    if not conn_str:
        pytest.skip("DB_CONNECTION_STRING not set")
    with connect(conn_str, autocommit=True) as connection:
        with connection.cursor() as cursor:
            try:
                cursor.execute("SELECT CAST(N'{}' AS JSON) OPTION (RECOMPILE)")
            except ProgrammingError as error:
                if "type json is not a defined system type" not in str(error).casefold():
                    raise
                pytest.skip("The test server does not support native JSON")
        yield connection
