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
from pathlib import Path
from mssql_python import connect
from mssql_python.connection_string_parser import sanitize_connection_string
import time

_SOURCE_CONTRACT_MODULES = frozenset(
    {
        "test_027_conda_release_metadata.py",
        "test_028_stub_signature_parity.py",
        "test_029_bundled_binary_audit.py",
        "test_030_pe_machine_assert.py",
        "test_034_conda_verify_cwd.py",
        "test_035_conda_macho_assert.py",
        "test_036_conda_provenance.py",
        "test_036_profiler_ci.py",
        "test_037_rs_wheel_download.py",
        "test_038_conda_archive_limits.py",
        "test_038_mssql_odbc_daily_validation.py",
        "test_039_rs_runtime_pipelines.py",
        "test_040_rs_runtime_selection.py",
        "test_041_rs_nightly_selection.py",
        "test_fork_coverage_security.py",
        "test_pr_code_coverage_workflow.py",
        "test_test_definitions.py",
    }
)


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


def is_azure_sql_connection(conn_str):
    """Helper function to detect if connection string is for Azure SQL Database"""
    if not conn_str:
        return False
    # Check if database.windows.net appears in the Server parameter
    conn_str_lower = conn_str.lower()
    # Look for Server= or server= followed by database.windows.net
    server_match = re.search(r"server\s*=\s*[^;]*database\.windows\.net", conn_str_lower)
    return server_match is not None


def pytest_addoption(parser):
    parser.addoption(
        "--validation-groups",
        action="store_true",
        help="Run source contracts and serial database/native tests in two mandatory workers",
    )


def pytest_configure(config):
    if config.getoption("--validation-groups") and not hasattr(config, "workerinput"):
        if (
            config.getoption("numprocesses", default=None) != 2
            or config.getoption("dist", default=None) != "loadgroup"
        ):
            raise pytest.UsageError("--validation-groups requires -n 2 --dist loadgroup")


@pytest.hookimpl(optionalhook=True)
def pytest_xdist_make_scheduler(config, log):
    if not config.getoption("--validation-groups"):
        return None
    from xdist.scheduler.loadscope import LoadScopeScheduling

    class ValidationGroupScheduling(LoadScopeScheduling):
        def _split_scope(self, nodeid):
            path = config.rootpath / nodeid.split("::", maxsplit=1)[0]
            # New/unreviewed modules stay serial with every database/native test.
            if path.parent == Path(__file__).parent and path.name in _SOURCE_CONTRACT_MODULES:
                return "contracts"
            return "runtime"

    return ValidationGroupScheduling(config, log)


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
