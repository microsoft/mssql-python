# tests/test_009_pooling.py
"""
Connection Pooling Tests

This module contains all tests related to connection pooling functionality.
Tests cover basic pooling operations, pool management, cleanup, performance,
and edge cases including the pooling disable bug fix.

Test Categories:
- Basic pooling functionality and configuration
- Pool resource management (size limits, timeouts)
- Connection reuse and lifecycle
- Performance benefits verification
- Cleanup and disable operations (bug fix tests)
- Error handling and recovery scenarios
"""

import pytest
import os
import re
import subprocess
import sys
import textwrap
import time
import threading


def _run_in_subprocess(body: str, conn_str: str) -> None:
    """Run a test body in a fresh Python process.

    Some tests need to be the *first* to call ``pooling(...)`` in the
    process (the C++ ``enable_pooling`` is wrapped in ``std::call_once``
    so only the first call's max_size/idle_timeout take effect). Running
    them in a subprocess gives each a clean process state.

    The subprocess inherits the current ``DB_CONNECTION_STRING`` env var
    so the worker uses the same database. ``body`` must be a self-contained
    Python snippet that exits non-zero on failure (any uncaught assertion
    is fine).
    """
    env = os.environ.copy()
    if conn_str:
        env["DB_CONNECTION_STRING"] = conn_str
    else:
        env.pop("DB_CONNECTION_STRING", None)
    proc = subprocess.run(
        [sys.executable, "-c", textwrap.dedent(body)],
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    # Sentinel exit code 77 means the subprocess decided to skip
    # (e.g. the test prerequisite is unmet on this server, like missing
    # KILL permission). The reason is printed to stderr.
    if proc.returncode == 77:
        pytest.skip(proc.stderr.strip() or "Subprocess requested skip")
    if proc.returncode != 0:
        pytest.fail(
            "Subprocess test body failed\n"
            f"--- stdout ---\n{proc.stdout}\n"
            f"--- stderr ---\n{proc.stderr}"
        )


def _run_registered_application_interposition(body, conn_str):
    """Simulate identity acceptance only; all login and pool operations remain real."""
    from mssql_python import ddbc_bindings

    addresses = getattr(ddbc_bindings.module, "_arrow_test_pointer_addresses", {})
    if not {"SQLSetConnectAttr_ptr", "SQLDriverConnect_ptr"} <= addresses.keys():
        if os.getenv("MSSQL_ARROW_TEST_INTERPOSITION", "").upper() in ("1", "ON"):
            pytest.fail("Requested registered application interposition is unavailable")
        pytest.skip("Requires a test-interposition build")
    if not conn_str:
        pytest.skip("DB_CONNECTION_STRING is required for native identity tests")
    if mssql_python.get_native_provider_info()["id"] != "msodbcsql18":
        pytest.skip("Identity interposition tests the Microsoft ODBC provider")
    setup = textwrap.dedent("""
        import ctypes as ct
        import os
        import pytest
        import mssql_python as ms
        from mssql_python import connection as connection_module
        from mssql_python import ddbc_bindings as ddbc
        from mssql_python.constants import ConstantsDDBC

        bootstrap = ddbc.Connection(os.environ["DB_CONNECTION_STRING"], False)
        bootstrap.close()
        addresses = ddbc.module._arrow_test_pointer_addresses
        attribute_pointer = ct.c_void_p.from_address(addresses["SQLSetConnectAttr_ptr"])
        login_pointer = ct.c_void_p.from_address(addresses["SQLDriverConnect_ptr"])
        original_attribute, original_login = attribute_pointer.value, login_pointer.value
        callback = ct.WINFUNCTYPE if os.name == "nt" else ct.CFUNCTYPE
        attribute_type = callback(
            ct.c_short, ct.c_void_p, ct.c_int, ct.c_void_p, ct.c_int
        )
        login_type = callback(
            ct.c_short, ct.c_void_p, ct.c_void_p, ct.c_void_p, ct.c_short,
            ct.c_void_p, ct.c_short, ct.c_void_p, ct.c_ushort,
        )
        set_attribute = attribute_type(original_attribute)
        driver_connect = login_type(original_login)
        identities, logins, resets, events = [], [], [], []
        fail_identity = False

        @attribute_type
        def intercept_attribute(handle, attribute, value, length):
            if attribute == ms.SQL_COPT_SS_REGISTERED_APPLICATION:
                identities.append((value or 0, length))
                events.append("identity")
                return -1 if fail_identity else 0
            if attribute == ConstantsDDBC.SQL_ATTR_RESET_CONNECTION.value:
                resets.append(handle)
            return set_attribute(handle, attribute, value, length)

        @login_type
        def intercept_login(handle, window, text, count, output, capacity, actual, completion):
            logins.append(handle)
            events.append("login")
            return driver_connect(
                handle, window, text, count, output, capacity, actual, completion
            )

        original_gate = connection_module._REGISTERED_APPLICATION_RUNTIME_QUALIFIED
        try:
            attribute_pointer.value = ct.cast(intercept_attribute, ct.c_void_p).value
            login_pointer.value = ct.cast(intercept_login, ct.c_void_p).value
            connection_module._REGISTERED_APPLICATION_RUNTIME_QUALIFIED = True
        """)
    cleanup = textwrap.dedent("""
        finally:
            connection_module._REGISTERED_APPLICATION_RUNTIME_QUALIFIED = original_gate
            attribute_pointer.value, login_pointer.value = original_attribute, original_login
            ms.pooling(enabled=False)
        """)
    _run_in_subprocess(setup + textwrap.indent(textwrap.dedent(body), "    ") + cleanup, conn_str)


def _require_registered_application_candidate():
    import mssql_python_odbc

    if mssql_python_odbc.__version__ == "18.6.2.2" and os.getenv("MSSQL_TEST_USER_AGENT_V2") != "1":
        pytest.skip(
            "ODBC 18.6.2.2 rejects attribute 1406; any other package version runs "
            "qualification automatically. Set MSSQL_TEST_USER_AGENT_V2=1 for a runtime overlay."
        )


@pytest.mark.parametrize(
    "odbc_version,preview,should_skip",
    [
        ("18.6.2.2", None, True),
        ("18.6.2.2", "0", True),
        ("18.6.2.2", "1", False),
        ("18.6.2.3", None, False),
        ("18.7.2.1", None, False),
        ("18.6.2.1", None, False),
    ],
)
def test_registered_application_candidate_selection(
    monkeypatch, odbc_version, preview, should_skip
):
    import mssql_python_odbc

    monkeypatch.setattr(mssql_python_odbc, "__version__", odbc_version)
    if preview is None:
        monkeypatch.delenv("MSSQL_TEST_USER_AGENT_V2", raising=False)
    else:
        monkeypatch.setenv("MSSQL_TEST_USER_AGENT_V2", preview)
    if should_skip:
        with pytest.raises(pytest.skip.Exception, match="ODBC 18.6.2.2 rejects attribute 1406"):
            _require_registered_application_candidate()
    else:
        _require_registered_application_candidate()


@pytest.mark.parametrize(
    "interpose", [True, False], ids=["shipped-interposed", "candidate-runtime"]
)
def test_registered_application_physical_pool_isolation(conn_str, interpose):
    if not interpose:
        _require_registered_application_candidate()
    if not conn_str:
        pytest.skip("Requires SQL Server and a User Agent V2 ODBC runtime")
    run = _run_registered_application_interposition if interpose else _run_in_subprocess
    run(
        """
        import os
        import sys
        import mssql_python as ms
        from mssql_python import connection as connection_module

        connection_module._REGISTERED_APPLICATION_RUNTIME_QUALIFIED = True
        ms.pooling(max_size=5)
        attribute = ms.SQL_COPT_SS_REGISTERED_APPLICATION

        def acquire(application_id):
            options = {} if application_id is None else {
                "attrs_before": {attribute: application_id}
            }
            conn = ms.connect(os.environ["DB_CONNECTION_STRING"], **options)
            with conn.cursor() as cursor:
                try:
                    row = cursor.execute(
                        "SELECT CONVERT(nvarchar(36), connection_id) "
                        "FROM sys.dm_exec_connections "
                        "WHERE session_id = @@SPID AND parent_connection_id IS NULL"
                    ).fetchone()
                except ms.ProgrammingError as exc:
                    if "permission" in str(exc).lower():
                        sys.stderr.write("Requires permission to read sys.dm_exec_connections")
                        sys.exit(77)
                    raise
                assert row is not None
                session = row[0]
            return conn, session

        first, python_session = acquire(None)
        first.close()
        explicit, same_session = acquire(1)
        assert python_session == same_session
        explicit.close()
        sessions = {same_session}
        for application_id in (0, 3, 6):
            conn, session = acquire(application_id)
            assert session not in sessions
            sessions.add(session)
            conn.close()
            again, again_session = acquire(application_id)
            assert again_session == session
            again.close()
        """,
        str(conn_str),
    )


@pytest.mark.parametrize("application_id", [None, 0, 1, 3, 6, 65535])
@pytest.mark.parametrize("packet_size", [False, True])
def test_registered_application_interposed_pool_reuse(conn_str, application_id, packet_size):
    _run_registered_application_interposition(
        f"application_id = {application_id!r}\npacket_size = {packet_size!r}\n"
        + textwrap.dedent(
            """
            ms.pooling(max_size=2)
            attrs = {ms.SQL_ATTR_PACKET_SIZE: 4096} if packet_size else {}
            if application_id is not None:
                attrs[ms.SQL_COPT_SS_REGISTERED_APPLICATION] = application_id
            close_resets = []
            for _ in range(4):
                conn = ms.connect(
                    os.environ["DB_CONNECTION_STRING"], attrs_before=attrs, autocommit=True
                )
                before_close = len(resets)
                conn.close()
                close_resets.append(len(resets) - before_close)
            expected = 1 if application_id is None else application_id
            assert identities == [(expected, ConstantsDDBC.SQL_IS_INTEGER.value)], identities
            assert len(logins) == 1, logins
            assert events == ["identity", "login"], events
            assert close_resets == ([1, 1, 1, 1] if packet_size else [1, 0, 0, 0]), close_resets
            """
        ),
        str(conn_str),
    )


@pytest.mark.parametrize("use_pool", [False, True])
def test_registered_application_interposed_failure_before_login(conn_str, use_pool):
    _run_registered_application_interposition(
        f"use_pool = {use_pool!r}\n" + textwrap.dedent("""
            ms.pooling(enabled=use_pool, max_size=2)
            attrs = {ms.SQL_COPT_SS_REGISTERED_APPLICATION: 6}
            fail_identity = True
            with pytest.raises(ms.DatabaseError, match="Failed to set attribute 1406 before connect"):
                ms.connect(os.environ["DB_CONNECTION_STRING"], attrs_before=attrs)
            assert identities == [(6, ConstantsDDBC.SQL_IS_INTEGER.value)], identities
            assert logins == [], logins
            assert events == ["identity"], events
            fail_identity = False
            with ms.connect(os.environ["DB_CONNECTION_STRING"], attrs_before=attrs) as conn:
                with conn.cursor() as cursor:
                    assert cursor.execute("SELECT 1").fetchval() == 1
            assert len(identities) == 2, identities
            assert len(logins) == 1, logins
            assert events == ["identity", "identity", "login"], events
            """),
        str(conn_str),
    )


@pytest.mark.parametrize("requested", [None, "1"])
def test_registered_application_interposition_requires_compiled_controls(monkeypatch, requested):
    from mssql_python import ddbc_bindings

    monkeypatch.delattr(ddbc_bindings.module, "_arrow_test_pointer_addresses", raising=False)
    if requested is None:
        monkeypatch.delenv("MSSQL_ARROW_TEST_INTERPOSITION", raising=False)
    else:
        monkeypatch.setenv("MSSQL_ARROW_TEST_INTERPOSITION", requested)

    def unexpected_subprocess(*args):
        pytest.fail("Native identity interposition requires compiled test controls")

    monkeypatch.setitem(globals(), "_run_in_subprocess", unexpected_subprocess)
    expected = pytest.skip.Exception if requested is None else pytest.fail.Exception
    with pytest.raises(expected, match="test-interposition build|interposition is unavailable"):
        _run_registered_application_interposition("", "")


def test_registered_application_preserves_clean_pool_fast_path(conn_str):
    from mssql_python import ddbc_bindings

    _require_registered_application_candidate()
    if not hasattr(ddbc_bindings, "profiling"):
        pytest.skip("Requires a profiling-enabled native build")
    _run_in_subprocess(
        """
        import os
        import mssql_python as ms
        from mssql_python import connection as connection_module
        from mssql_python import ddbc_bindings

        connection_module._REGISTERED_APPLICATION_RUNTIME_QUALIFIED = True
        ms.pooling(max_size=2)
        profiling = ddbc_bindings.profiling
        for application_id, extra_attrs, sanitizations in (
            (None, {}, 1), (0, {}, 1), (3, {}, 1), (6, {}, 1),
            (65535, {ms.SQL_ATTR_PACKET_SIZE: 4096}, 4),
        ):
            attrs = dict(extra_attrs)
            if application_id is not None:
                attrs[ms.SQL_COPT_SS_REGISTERED_APPLICATION] = application_id
            profiling.reset()
            profiling.enable()
            try:
                for _ in range(4):
                    conn = ms.connect(
                        os.environ["DB_CONNECTION_STRING"],
                        attrs_before=attrs, autocommit=True
                    )
                    conn.close()
            finally:
                profiling.disable()
            stats = profiling.get_stats()
            assert stats["ddbc::Connection::connect"]["calls"] == 1
            assert stats["ddbc::Connection::prepareForPool::sanitize"]["calls"] == sanitizations
            assert stats.get("ddbc::Connection::prepareForPool::clean", {}).get(
                "calls", 0
            ) == 4 - sanitizations
        """,
        str(conn_str),
    )


def test_registered_application_native_failure_stops_before_login(conn_str):
    from mssql_python import ddbc_bindings

    if not hasattr(ddbc_bindings, "profiling"):
        pytest.skip("Requires a profiling-enabled native build")
    _run_in_subprocess(
        """
        import os
        import pytest
        from mssql_python import ddbc_bindings, SQL_COPT_SS_REGISTERED_APPLICATION

        profiling = ddbc_bindings.profiling
        for invalid_value in (-1, 65536, "invalid"):
            profiling.reset()
            profiling.enable()
            try:
                with pytest.raises(RuntimeError, match="Failed to set attribute 1406 before connect"):
                    ddbc_bindings.Connection(
                        os.environ["DB_CONNECTION_STRING"], False,
                        {SQL_COPT_SS_REGISTERED_APPLICATION: invalid_value}, "", None
                    )
            finally:
                profiling.disable()
            stats = profiling.get_stats()
            assert stats["ddbc::Connection::connect"]["calls"] == 1
            assert stats.get("ddbc::Connection::connect::SQLDriverConnect_call", {}).get(
                "calls", 0
            ) == 0
        """,
        str(conn_str),
    )


import statistics
from mssql_python import connect, pooling
from mssql_python.pooling import PoolingManager
import mssql_python


@pytest.fixture(scope="module")
def require_pool_test_hooks():
    from mssql_python import ddbc_bindings

    if not hasattr(ddbc_bindings, "_TestConnectionPool"):
        if os.environ.get("MSSQL_POOL_TEST_HOOKS", "").upper() in {"1", "ON"}:
            pytest.fail("The opt-in build is missing its pool test bindings")
        pytest.skip("Requires a native build with MSSQL_POOL_TEST_HOOKS=ON")


@pytest.fixture(autouse=True)
def reset_pooling_state():
    """Reset pooling state before each test to ensure clean test isolation."""
    yield
    # Cleanup after each test
    try:
        pooling(enabled=False)
        PoolingManager._reset_for_testing()
    except Exception:
        pass  # Ignore cleanup errors


# =============================================================================
# Basic Pooling Functionality Tests
# =============================================================================


def test_pooled_positive_login_timeout_reaches_native_attrs():
    """Exercise the Python boundary paired with native timeout call-count tests."""
    from unittest.mock import MagicMock, patch
    from mssql_python.constants import ConstantsDDBC

    pooling(enabled=True, max_size=2, idle_timeout=30)
    native = MagicMock()
    native.get_autocommit.return_value = True
    with patch("mssql_python.connection.ddbc_bindings.Connection", return_value=native) as create:
        for _ in range(3):
            connection = connect(
                "Server=testserver;Database=mydb;Trusted_Connection=yes;",
                timeout=30,
                autocommit=True,
            )
            assert create.call_args.args[1] is True
            assert create.call_args.args[2] == {
                ConstantsDDBC.SQL_ATTR_LOGIN_TIMEOUT.value: 30,
                ConstantsDDBC.SQL_ATTR_AUTOCOMMIT.value: ConstantsDDBC.SQL_AUTOCOMMIT_ON.value,
            }
            assert connection.timeout == 0  # Query timeout is independent.
            connection.close()
    assert create.call_count == 3
    assert native.get_autocommit.call_count == 3
    native.set_autocommit.assert_not_called()
    assert native.close.call_count == 3
    native.close.assert_called_with(rollback_before_disconnect=True)
    native.rollback.assert_not_called()


def test_connection_pooling_basic(conn_str):
    """Test basic connection pooling functionality with multiple connections."""
    # Enable pooling with small pool size
    pooling(max_size=2, idle_timeout=5)
    conn1 = connect(conn_str)
    conn2 = connect(conn_str)
    assert conn1 is not None
    assert conn2 is not None
    try:
        conn3 = connect(conn_str)
        assert (
            conn3 is not None
        ), "Third connection failed — pooling is not working or limit is too strict"
        conn3.close()
    except Exception as e:
        print(f"Expected: Could not open third connection due to max_size=2: {e}")

    conn1.close()
    conn2.close()


def test_connection_pooling_reuse_spid(conn_str):
    """Test that connections are actually reused from the pool using SQL Server SPID."""
    # Enable pooling
    pooling(max_size=1, idle_timeout=30)

    # Create and close a connection
    conn1 = connect(conn_str)
    cursor1 = conn1.cursor()
    cursor1.execute("SELECT @@SPID")  # Get SQL Server process ID
    spid1 = cursor1.fetchone()[0]
    conn1.close()

    # Get another connection - should be the same one from pool
    conn2 = connect(conn_str)
    cursor2 = conn2.cursor()
    cursor2.execute("SELECT @@SPID")
    spid2 = cursor2.fetchone()[0]
    conn2.close()

    # The SPID should be the same, indicating connection reuse
    assert spid1 == spid2, "Connections not reused - different SPIDs"


def test_application_names_isolate_pools_and_aliases_reuse_sessions(conn_str):
    _run_in_subprocess(
        """
        import os
        from mssql_python import connect, pooling

        pooling(max_size=1, idle_timeout=60)
        base = os.environ["DB_CONNECTION_STRING"]

        def identity(conn):
            with conn.cursor() as cursor:
                cursor.execute("SELECT @@SPID, APP_NAME()")
                return tuple(cursor.fetchone())

        with connect(base, APP="Pool-A") as conn:
            first = identity(conn)
        with connect(base + ";Application Name=Pool-A") as conn:
            equivalent = identity(conn)
            with connect(base, APP="Pool-B") as other:
                different = identity(other)
        assert first == equivalent
        assert first[1] == "MSSQL-Python|Pool-A"
        assert different[1] == "MSSQL-Python|Pool-B"
        assert different[0] != first[0]
        """,
        conn_str,
    )


def test_pooled_close_paths_leave_no_open_transaction(conn_str):
    """Every close path must leave the physical connection transaction-clean."""
    _run_in_subprocess(
        """
        import os
        import sys

        import mssql_python

        conn_str = os.environ["DB_CONNECTION_STRING"]
        mssql_python.pooling(enabled=True, max_size=2, idle_timeout=30)
        observer = mssql_python.connect(conn_str, autocommit=True)
        try:
            observer_cursor = observer.cursor()

            def open_transaction_count(session_id):
                try:
                    observer_cursor.execute(
                        "SELECT open_transaction_count "
                        "FROM sys.dm_exec_sessions WHERE session_id = ?",
                        [session_id],
                    )
                except Exception as exc:
                    if "permission" in str(exc).lower():
                        print(
                            "Test login cannot inspect another SQL Server session",
                            file=sys.stderr,
                        )
                        sys.exit(77)
                    raise
                return observer_cursor.fetchone()

            scenarios = (
                ("direct commit", False, "SELECT 1", None, "commit"),
                ("prepared commit", False, "SELECT CAST(? AS INT)", [1], "commit"),
                ("explicit rollback", False, "SELECT 1", None, "rollback"),
                ("implicit close rollback", False, "SELECT 1", None, None),
                ("autocommit close", True, "SELECT 1", None, None),
                (
                    "explicit transaction in autocommit",
                    True,
                    "BEGIN TRANSACTION; SELECT 1",
                    None,
                    None,
                ),
                (
                    "explicit transaction with noexec",
                    True,
                    "BEGIN TRANSACTION; SELECT 1; SET NOEXEC ON",
                    None,
                    None,
                ),
            )
            expected_spid = None
            for name, autocommit, sql, params, action in scenarios:
                subject = mssql_python.connect(conn_str, autocommit=autocommit)
                try:
                    assert subject.autocommit is autocommit
                    cursor = subject.cursor()
                    cursor.execute("SELECT @@SPID")
                    subject_spid = cursor.fetchone()[0]
                    if expected_spid is None:
                        expected_spid = subject_spid
                    else:
                        assert subject_spid == expected_spid, (
                            f"{name}: expected pooled SPID {expected_spid}, got {subject_spid}"
                        )

                    if open_transaction_count(subject_spid) is None:
                        print(
                            "Test login cannot inspect another SQL Server session",
                            file=sys.stderr,
                        )
                        sys.exit(77)

                    if params is None:
                        cursor.execute(sql)
                    else:
                        cursor.execute(sql, params)
                    cursor.fetchone()
                    if action == "commit":
                        subject.commit()
                    elif action == "rollback":
                        subject.rollback()
                    cursor.close()
                finally:
                    subject.close()

                row = open_transaction_count(subject_spid)
                assert row is not None, f"{name}: parked SQL Server session was not visible"
                assert row[0] == 0, (
                    f"{name}: pooled SPID {subject_spid} retained "
                    f"open_transaction_count={row[0]}"
                )

            observer_cursor.close()
        finally:
            observer.close()
            mssql_python.pooling(enabled=False)
        """,
        conn_str,
    )


@pytest.mark.parametrize("execution", ["execute", "executemany", "failed_execute"])
def test_autocommit_explicit_transaction_is_rolled_back_on_pool_checkin(conn_str, execution):
    """Autocommit normalization must not commit an explicit SQL transaction."""
    _run_in_subprocess(
        """
        import os

        import mssql_python

        conn_str = os.environ["DB_CONNECTION_STRING"]
        execution = EXECUTION_MODE
        table = f"pytest_pool_explicit_autocommit_transaction_{execution}"
        mssql_python.pooling(enabled=True, max_size=2, idle_timeout=30)
        observer = mssql_python.connect(conn_str, autocommit=True)
        try:
            observer_cursor = observer.cursor()
            observer_cursor.execute(f"DROP TABLE IF EXISTS {table}")
            observer_cursor.execute(f"CREATE TABLE {table} (id INT PRIMARY KEY)")

            subject = mssql_python.connect(conn_str, autocommit=True)
            subject_cursor = subject.cursor()
            subject_cursor.execute("SELECT @@SPID")
            subject_spid = subject_cursor.fetchone()[0]
            try:
                observer_cursor.execute(
                    "SELECT open_transaction_count "
                    "FROM sys.dm_exec_sessions WHERE session_id = ?",
                    [subject_spid],
                )
            except Exception as exc:
                if "permission" in str(exc).lower():
                    import sys

                    print(
                        "Test login cannot inspect another SQL Server session",
                        file=sys.stderr,
                    )
                    sys.exit(77)
                raise
            row = observer_cursor.fetchone()
            if row is None:
                import sys

                print(
                    "Test login cannot inspect another SQL Server session",
                    file=sys.stderr,
                )
                sys.exit(77)

            subject_cursor.close()
            subject.close()
            # Exercise proven-clean, no-statement leases before reintroducing
            # explicit work. Inspect the parked session without borrowing it.
            for _ in range(3):
                empty = mssql_python.connect(conn_str, autocommit=True)
                empty.close()
                observer_cursor.execute(
                    "SELECT open_transaction_count "
                    "FROM sys.dm_exec_sessions WHERE session_id = ?",
                    [subject_spid],
                )
                row = observer_cursor.fetchone()
                assert row is not None and row[0] == 0

            subject = mssql_python.connect(conn_str, autocommit=True)
            subject_cursor = subject.cursor()
            subject_cursor.execute("BEGIN TRANSACTION")
            if execution == "executemany":
                subject_cursor.executemany(
                    f"INSERT INTO {table} VALUES (?)", [(1,), (2,)]
                )
            elif execution == "failed_execute":
                subject_cursor.execute(f"INSERT INTO {table} VALUES (1)")
                try:
                    subject_cursor.execute(f"INSERT INTO {table} VALUES (1)")
                except mssql_python.IntegrityError:
                    pass
                else:
                    raise AssertionError("Expected duplicate-key execution failure")
            else:
                subject_cursor.execute(f"INSERT INTO {table} VALUES (1)")
            subject_cursor.close()
            subject.close()

            observer_cursor.execute(
                "SELECT open_transaction_count "
                "FROM sys.dm_exec_sessions WHERE session_id = ?",
                [subject_spid],
            )
            row = observer_cursor.fetchone()
            assert row is not None, "Previously visible pooled session disappeared on close"
            assert row[0] == 0

            observer_cursor.execute(f"SELECT COUNT(*) FROM {table}")
            assert observer_cursor.fetchone()[0] == 0

            reused = mssql_python.connect(conn_str, autocommit=True)
            try:
                reused_cursor = reused.cursor()
                reused_cursor.execute("SELECT @@SPID, @@TRANCOUNT")
                reused_spid, transaction_count = reused_cursor.fetchone()
                assert reused_spid == subject_spid
                assert transaction_count == 0
                reused_cursor.close()
            finally:
                reused.close()

            observer_cursor.execute(f"DROP TABLE {table}")
            observer_cursor.close()
        finally:
            observer.close()
            mssql_python.pooling(enabled=False)
        """.replace("EXECUTION_MODE", repr(execution)),
        conn_str,
    )


@pytest.mark.parametrize("use_sql", [False, True], ids=["attribute", "sql"])
def test_connection_pooling_isolation_level_reset(conn_str, use_sql):
    """Test that pooling correctly resets session state for isolation level.

    This test verifies that when a connection is returned to the pool and then
    reused, the isolation level setting is reset to the default (READ COMMITTED)
    to prevent session state from leaking between connection usages.

    Bug Fix: Previously, SQL_ATTR_RESET_CONNECTION was used which does NOT reset
    the isolation level. Now we explicitly reset it to prevent state leakage.
    """
    # Enable pooling with small pool to ensure connection reuse
    pooling(enabled=True, max_size=1, idle_timeout=30)

    # Create first connection and set isolation level to SERIALIZABLE
    conn1 = connect(conn_str)

    # Set isolation level to SERIALIZABLE (non-default)
    if use_sql:
        with conn1.cursor() as cur:
            cur.execute("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
    else:
        conn1.set_attr(mssql_python.SQL_ATTR_TXN_ISOLATION, mssql_python.SQL_TXN_SERIALIZABLE)

    # Verify the isolation level was set
    cursor1 = conn1.cursor()
    cursor1.execute(
        "SELECT CASE transaction_isolation_level "
        "WHEN 0 THEN 'Unspecified' "
        "WHEN 1 THEN 'ReadUncommitted' "
        "WHEN 2 THEN 'ReadCommitted' "
        "WHEN 3 THEN 'RepeatableRead' "
        "WHEN 4 THEN 'Serializable' "
        "WHEN 5 THEN 'Snapshot' END AS isolation_level "
        "FROM sys.dm_exec_sessions WHERE session_id = @@SPID"
    )
    isolation_level_1 = cursor1.fetchone()[0]
    assert isolation_level_1 == "Serializable", f"Expected Serializable, got {isolation_level_1}"

    # Get SPID for verification of connection reuse
    cursor1.execute("SELECT @@SPID")
    spid1 = cursor1.fetchone()[0]

    # Close connection (return to pool)
    cursor1.close()
    conn1.close()

    # Get second connection from pool (should reuse the same connection)
    conn2 = connect(conn_str)

    # Check if it's the same connection (same SPID)
    cursor2 = conn2.cursor()
    cursor2.execute("SELECT @@SPID")
    spid2 = cursor2.fetchone()[0]

    # Verify connection was reused
    assert spid1 == spid2, "Connection was not reused from pool"

    # Check if isolation level is reset to default
    cursor2.execute(
        "SELECT CASE transaction_isolation_level "
        "WHEN 0 THEN 'Unspecified' "
        "WHEN 1 THEN 'ReadUncommitted' "
        "WHEN 2 THEN 'ReadCommitted' "
        "WHEN 3 THEN 'RepeatableRead' "
        "WHEN 4 THEN 'Serializable' "
        "WHEN 5 THEN 'Snapshot' END AS isolation_level "
        "FROM sys.dm_exec_sessions WHERE session_id = @@SPID"
    )
    isolation_level_2 = cursor2.fetchone()[0]

    # Verify isolation level is reset to default (READ COMMITTED)
    # This is the CORRECT behavior for connection pooling - we should reset
    # session state to prevent settings from one usage affecting the next
    assert isolation_level_2 == "ReadCommitted", (
        f"Isolation level was not reset! Expected 'ReadCommitted', got '{isolation_level_2}'. "
        f"This indicates session state leaked from the previous connection usage."
    )

    # Clean up
    cursor2.close()
    conn2.close()


def test_pooled_autocommit_close_after_query(conn_str):
    """Closing a used pooled connection must also work on dedicated SQL pools."""
    _run_in_subprocess(
        """
        import os
        import mssql_python

        mssql_python.pooling(enabled=True, max_size=1, idle_timeout=30)
        try:
            for _ in range(2):
                conn = mssql_python.connect(
                    os.environ["DB_CONNECTION_STRING"], autocommit=True
                )
                try:
                    cursor = conn.cursor()
                    cursor.execute("SELECT 1")
                    assert cursor.fetchone()[0] == 1
                    cursor.close()
                finally:
                    conn.close()
                assert conn.closed
        finally:
            mssql_python.pooling(enabled=False)
        """,
        conn_str,
    )


def test_connection_pooling_speed(conn_str):
    """Test that connection pooling provides performance benefits over multiple iterations."""
    # Warm up to eliminate cold start effects
    for _ in range(3):
        conn = connect(conn_str)
        conn.close()

    # Disable pooling first
    pooling(enabled=False)

    # Test without pooling (multiple times)
    no_pool_times = []
    for _ in range(10):
        start = time.perf_counter()
        conn = connect(conn_str)
        conn.close()
        end = time.perf_counter()
        no_pool_times.append(end - start)

    # Enable pooling
    pooling(max_size=5, idle_timeout=30)

    # Test with pooling (multiple times)
    pool_times = []
    for _ in range(10):
        start = time.perf_counter()
        conn = connect(conn_str)
        conn.close()
        end = time.perf_counter()
        pool_times.append(end - start)

    # Use median times to reduce impact of outliers
    median_no_pool = statistics.median(no_pool_times)
    median_pool = statistics.median(pool_times)

    # Allow for some variance - pooling should be at least 30% faster on average
    improvement_threshold = 0.7  # Pool should be <= 70% of no-pool time

    print(f"No pool median: {median_no_pool:.6f}s")
    print(f"Pool median: {median_pool:.6f}s")
    print(f"Improvement ratio: {median_pool/median_no_pool:.2f}")

    assert (
        median_pool <= median_no_pool * improvement_threshold
    ), f"Expected pooling to be at least 30% faster. No-pool: {median_no_pool:.6f}s, Pool: {median_pool:.6f}s"


# =============================================================================
# Pool Resource Management Tests
# =============================================================================


def test_pool_exhaustion_max_size_1(conn_str):
    """Test pool exhaustion when max_size=1 and multiple concurrent connections are requested."""
    pooling(max_size=1, idle_timeout=30)
    conn1 = connect(conn_str)
    results = []

    def try_connect():
        try:
            conn2 = connect(conn_str)
            results.append("success")
            conn2.close()
        except Exception as e:
            results.append(str(e))

    # Start a thread that will attempt to get a second connection while the first is open
    t = threading.Thread(target=try_connect)
    t.start()
    t.join(timeout=2)
    conn1.close()

    # Depending on implementation, either blocks, raises, or times out
    assert results, "Second connection attempt did not complete"
    # If pool blocks, the thread may not finish until conn1 is closed, so allow both outcomes
    assert (
        results[0] == "success" or "pool" in results[0].lower() or "timeout" in results[0].lower()
    ), f"Unexpected pool exhaustion result: {results[0]}"


def test_pool_capacity_limit_and_overflow(conn_str):
    """Test that pool does not grow beyond max_size and handles overflow gracefully."""
    pooling(max_size=2, idle_timeout=30)
    conns = []
    try:
        # Open up to max_size connections
        conns.append(connect(conn_str))
        conns.append(connect(conn_str))
        # Try to open a third connection, which should fail or block
        overflow_result = []

        def try_overflow():
            try:
                c = connect(conn_str)
                overflow_result.append("success")
                c.close()
            except Exception as e:
                overflow_result.append(str(e))

        t = threading.Thread(target=try_overflow)
        t.start()
        t.join(timeout=2)
        assert overflow_result, "Overflow connection attempt did not complete"
        # Accept either block, error, or success if pool implementation allows overflow
        assert (
            overflow_result[0] == "success"
            or "pool" in overflow_result[0].lower()
            or "timeout" in overflow_result[0].lower()
        ), f"Unexpected pool overflow result: {overflow_result[0]}"
    finally:
        for c in conns:
            c.close()


def test_pool_release_overflow_disconnects_outside_mutex(conn_str):
    """Test that releasing a connection when pool is full disconnects it correctly.

    When a connection is returned to a pool that is already at max_size,
    the connection must be disconnected. This exercises the overflow path in
    ConnectionPool::release() (connection_pool.cpp) where should_disconnect
    is set and disconnect happens outside the mutex.

    With the current pool semantics, max_size limits total concurrent
    connections, so we acquire two connections with max_size=2, then shrink
    the pool to max_size=1 before returning them. The second close hits
    the overflow path.
    """
    pooling(max_size=2, idle_timeout=30)

    conn1 = connect(conn_str)
    conn2 = connect(conn_str)

    # Shrink idle capacity so first close fills the pool and second overflows
    pooling(max_size=1, idle_timeout=30)

    # Close conn1 — returned to the pool (pool now has 1 idle entry)
    conn1.close()

    # Close conn2 — pool is full (1 idle already), so this connection
    # must be disconnected rather than pooled (overflow path).
    conn2.close()

    # Verify the pool is still functional
    conn3 = connect(conn_str)
    cursor = conn3.cursor()
    cursor.execute("SELECT 1")
    assert cursor.fetchone()[0] == 1
    conn3.close()


def test_pool_idle_timeout_removes_connections(conn_str):
    """Test that idle_timeout removes connections from the pool after the timeout.

    Run in a subprocess so this test's pooling(idle_timeout=1) is the
    first call in the process — the C++ ``enable_pooling`` is wrapped in
    ``std::call_once``, so only the first call's settings take effect for
    the lifetime of the process.

    A bare SPID-inequality assertion is unreliable: SQL Server is free to
    reassign a recently-freed SPID to the next session. So we identify a
    session by the (SPID, login_time) tuple from sys.dm_exec_sessions —
    login_time has millisecond resolution and is unique per physical
    connection.
    """
    _run_in_subprocess(
        """
        import os, time
        from mssql_python import connect, pooling

        conn_str = os.environ["DB_CONNECTION_STRING"]
        pooling(max_size=2, idle_timeout=1)

        def session_identity(conn):
            cur = conn.cursor()
            cur.execute(
                "SELECT @@SPID, "
                "       (SELECT login_time FROM sys.dm_exec_sessions "
                "        WHERE session_id = @@SPID)"
            )
            spid, login_time = cur.fetchone()
            return (spid, login_time)

        c1 = connect(conn_str)
        id1 = session_identity(c1)
        c1.close()

        time.sleep(3)

        c2 = connect(conn_str)
        id2 = session_identity(c2)
        c2.close()

        assert id1 != id2, (
            f"Idle timeout did not remove connection from pool: "
            f"got the same session both times {id1}"
        )
        """,
        conn_str,
    )


def test_idle_identity_pool_is_evicted_by_later_acquire(conn_str):
    """Regression test for lazy eviction of idle identity pools.

    David's ask verbatim: "connect as A, wait past idle timeout, connect as B,
    assert A's pool is gone (today it won't be)."

    Distinct connection strings (differing APP name) key to distinct pools —
    the same mechanism identity-aware pooling uses (connStr + identity). The old
    ``canEvict()`` required ``_current_size == 0 && _pool.empty()``, so a pool
    holding a single *idle* connection (``_current_size == 1``) was never
    reclaimed: connecting as B would leave A's pool alive forever. The fix makes
    ``canEvict()`` evaluate the idle timeout, so acquiring B sweeps the
    aged-out pool A away.

    Rather than reading an internal pool count, this asserts the observable
    outcome: pool A's physical connection is disconnected on the server once it
    is evicted. A persistent observer connection watches for A's connection_id
    in sys.dm_exec_connections; the observer needs VIEW SERVER STATE to see a
    session other than its own, so the test skips gracefully where that is not
    granted.

    Run in a subprocess so this test's ``pooling(idle_timeout=1)`` is the first
    (and therefore effective) call in a clean process.
    """
    _run_in_subprocess(
        """
        import os, re, sys, time
        from mssql_python import connect, pooling

        base = os.environ["DB_CONNECTION_STRING"]
        # Two distinct pool keys against the same server. The pool key is derived
        # from the processed connection string, so switching the target database
        # (master vs tempdb -- both always present) yields two separate pools,
        # the same way two different identities would.
        if re.search(r"(?i)database=", base):
            conn_a = re.sub(r"(?i)database=[^;]*", "Database=master", base)
            conn_b = re.sub(r"(?i)database=[^;]*", "Database=tempdb", base)
        else:
            trimmed = base.rstrip(";")
            conn_a = trimmed + ";Database=master"
            conn_b = trimmed + ";Database=tempdb"

        def phys_id(conn):
            # This connection's own physical connection_id. Reading
            # sys.dm_exec_connections requires VIEW SERVER STATE -- and on SQL
            # Server 2022+ the more granular VIEW SERVER PERFORMANCE STATE --
            # even for one's own session on some server configs. Where the login
            # lacks it, skip (exit 77) rather than fail with a permission error.
            cur = conn.cursor()
            try:
                cur.execute(
                    "SELECT CONVERT(nvarchar(36), connection_id) "
                    "FROM sys.dm_exec_connections "
                    "WHERE session_id = @@SPID AND parent_connection_id IS NULL"
                )
            except Exception as exc:
                if "permission" in str(exc).lower():
                    sys.stderr.write(
                        "requires VIEW SERVER STATE / VIEW SERVER PERFORMANCE "
                        "STATE to read sys.dm_exec_connections"
                    )
                    sys.exit(77)
                raise
            row = cur.fetchone()
            return row[0] if row else None

        def alive(observer, pid):
            # pid is a server-generated GUID; validate before inlining it so the
            # string interpolation cannot be an injection vector.
            assert re.fullmatch(r"[0-9A-Fa-f-]{36}", pid), pid
            cur = observer.cursor()
            cur.execute(
                "SELECT COUNT(*) FROM sys.dm_exec_connections "
                "WHERE CONVERT(nvarchar(36), connection_id) = '" + pid + "'"
            )
            return cur.fetchone()[0]

        pooling(max_size=2, idle_timeout=1)

        # Identity A: open, note its physical connection, then return it -> pool A
        # now holds one idle connection (_current_size == 1). Under the old
        # canEvict() this pool -- and this server session -- could never be
        # reclaimed.
        a = connect(conn_a)
        a_id = phys_id(a)

        # Persistent observer on a different pool key. It stays checked out for
        # the whole test so it can watch A's session on the server.
        obs = connect(conn_b)

        if alive(obs, a_id) != 1:
            # The observer cannot see A's session -> this login lacks VIEW SERVER
            # STATE. Skip rather than report a false negative (exit 77).
            sys.stderr.write(
                "requires VIEW SERVER STATE to observe pool eviction on the server"
            )
            sys.exit(77)

        a.close()
        assert alive(obs, a_id) == 1, "pool A's idle connection should still be open"

        # Let pool A's idle connection age past the 1s idle timeout.
        time.sleep(3)

        # Acquiring on a different key triggers the manager's lazy eviction
        # sweep, which must now reclaim the aged-out pool A and disconnect it.
        trigger = connect(conn_b)
        trigger.cursor().execute("SELECT 1")
        trigger.close()

        # The sweep disconnects synchronously, but give the server a moment to
        # tear the session down before asserting it is gone.
        deadline = time.time() + 5
        while alive(obs, a_id) != 0 and time.time() < deadline:
            time.sleep(0.2)
        assert alive(obs, a_id) == 0, (
            "pool A was not evicted: its physical connection is still open on "
            "the server. Under the old canEvict() the idle pool would linger "
            "forever."
        )

        obs.close()
        """,
        conn_str,
    )


def test_pool_full_raises_when_max_size_reached(conn_str):
    """Acquiring past ``max_size`` on a busy pool raises rather than blocking.

    Covers the "pool size limit reached" throw in ``ConnectionPool::acquire``:
    with ``max_size == 1`` and the single slot already checked out, a second
    acquire on the same key finds the pool empty and no free capacity, so it
    raises immediately (the pool never blocks waiting for a return).

    Run in a subprocess so ``pooling(max_size=1, ...)`` is the first (and thus
    effective) call in a clean process — the C++ pool config is locked in via
    ``std::call_once`` for the lifetime of a process.
    """
    _run_in_subprocess(
        """
        import os, sys
        from mssql_python import connect, pooling

        conn_str = os.environ["DB_CONNECTION_STRING"]
        pooling(max_size=1, idle_timeout=30)

        # Fill the single slot and keep it checked out.
        held = connect(conn_str)
        held.cursor().execute("SELECT 1")

        # A second acquire on the same pool key has no free capacity and no
        # idle connection to hand back -> it must raise, not hang.
        try:
            second = connect(conn_str)
        except Exception as exc:
            assert "pool size limit reached" in str(exc).lower() or "pool" in str(exc).lower(), (
                f"unexpected error for a full pool: {exc!r}"
            )
        else:
            second.close()
            held.close()
            raise AssertionError("expected a full-pool error, but the acquire succeeded")

        held.close()
        """,
        conn_str,
    )


def test_checked_out_pool_is_not_evicted(conn_str):
    """A pool with a checked-out connection is never swept, even when aged out.

    Covers the "checked out" guard in ``ConnectionPool::canEvict``: reserved
    capacity beyond what is sitting idle in the pool means a caller still holds a
    connection, so the eviction sweep must leave that pool alone regardless of
    the idle timeout.

    Asserts the observable consequence rather than an internal pool count: if the
    checked-out pool survives the sweep, the connection returned to it is reused
    on the next same-key acquire (same physical connection_id). Had the pool been
    wrongly evicted, returning the connection would orphan-close it and the next
    acquire would open a brand-new one (a different connection_id).

    Run in a subprocess so ``pooling(idle_timeout=1)`` is the effective config.
    """
    _run_in_subprocess(
        """
        import os, re, sys, time
        from mssql_python import connect, pooling

        base = os.environ["DB_CONNECTION_STRING"]
        # Two distinct pool keys against the same server (see the idle-eviction
        # test): switching the target database yields two separate pools.
        if re.search(r"(?i)database=", base):
            conn_a = re.sub(r"(?i)database=[^;]*", "Database=master", base)
            conn_b = re.sub(r"(?i)database=[^;]*", "Database=tempdb", base)
        else:
            trimmed = base.rstrip(";")
            conn_a = trimmed + ";Database=master"
            conn_b = trimmed + ";Database=tempdb"

        def phys_id(conn):
            # Reading sys.dm_exec_connections requires VIEW SERVER STATE -- and
            # on SQL Server 2022+ the more granular VIEW SERVER PERFORMANCE
            # STATE -- even for one's own session on some server configs. Where
            # the login lacks it, skip (exit 77) rather than fail.
            cur = conn.cursor()
            try:
                cur.execute(
                    "SELECT CONVERT(nvarchar(36), connection_id) "
                    "FROM sys.dm_exec_connections "
                    "WHERE session_id = @@SPID AND parent_connection_id IS NULL"
                )
            except Exception as exc:
                if "permission" in str(exc).lower():
                    sys.stderr.write(
                        "requires VIEW SERVER STATE / VIEW SERVER PERFORMANCE "
                        "STATE to read sys.dm_exec_connections"
                    )
                    sys.exit(77)
                raise
            row = cur.fetchone()
            return row[0] if row else None

        pooling(max_size=2, idle_timeout=1)

        # Identity A: open and KEEP OPEN. The connection is checked out, so pool
        # A's reserved capacity exceeds its idle contents (_current_size == 1,
        # _pool empty), so canEvict() must refuse to reclaim it.
        a = connect(conn_a)
        a_id = phys_id(a)

        # Age past the 1s idle timeout, then acquire on a different key to run
        # the manager's eviction sweep while A is still checked out.
        time.sleep(3)
        trigger = connect(conn_b)
        trigger.cursor().execute("SELECT 1")
        trigger.close()

        # Return A to pool A (which must have survived the sweep) and reacquire
        # on the same key: a surviving pool hands the very same physical
        # connection back.
        a.close()
        a2 = connect(conn_a)
        a2_id = phys_id(a2)
        assert a2_id == a_id, (
            "checked-out pool A was wrongly evicted: the reacquire opened a new "
            "physical connection (" + str(a2_id) + ") instead of reusing the "
            "pooled one (" + str(a_id) + ")."
        )

        a2.close()
        """,
        conn_str,
    )


# =============================================================================
# Error Handling and Recovery Tests
# =============================================================================


@pytest.mark.parametrize(
    "pool_size,autocommit,options,replacement_fails,mixed_pool",
    [
        pytest.param(
            pool_size,
            autocommit,
            options,
            False,
            False,
            id=f"{name}-{pool_size}-{autocommit}",
        )
        for name, options in (
            ("constructor", {"timeout": 1}),
            (
                "attrs_before",
                {"timeout": 30, "attrs_before": {mssql_python.SQL_ATTR_LOGIN_TIMEOUT: 1}},
            ),
        )
        for pool_size in (1, 3)
        for autocommit in (False, True)
    ]
    + [pytest.param(3, False, {"timeout": 0}, False, False, id="finite-default")]
    + [
        pytest.param(
            1,
            autocommit,
            {
                "timeout": login_timeout,
                "attrs_before": {mssql_python.SQL_ATTR_CONNECTION_TIMEOUT: 1},
            },
            False,
            False,
            id=f"connection-timeout-{login_timeout}-{autocommit}",
        )
        for login_timeout in (15, 0)
        for autocommit in (False, True)
    ]
    + [
        pytest.param(
            size,
            autocommit,
            {"timeout": 1},
            fails,
            mixed,
            id=f"recovery-{size}-{autocommit}-{fails}-{mixed}",
        )
        for size, fails, mixed in ((1, True, False), (3, False, True), (3, True, True))
        for autocommit in (False, True)
    ],
)
def test_pool_checkout_validation_timeout(
    conn_str, autocommit, pool_size, options, replacement_fails, mixed_pool
):
    """GH #854/#893: bound stalled checkout, respecting a shorter connection timeout."""
    _run_in_subprocess(
        """
        import os
        import socket
        import sys
        import threading
        import time
        from mssql_python import connect, pooling, SQL_ATTR_CONNECTION_TIMEOUT
        from mssql_python.connection_string_parser import _ConnectionStringParser
        from mssql_python.connection_string_builder import _ConnectionStringBuilder

        params = _ConnectionStringParser._normalize_params(
            _ConnectionStringParser()._parse(os.environ["DB_CONNECTION_STRING"])
        )
        server = params["Server"]
        if server.lower().startswith("tcp:"):
            server = server[4:]
        host, _, port = server.partition(",")
        if "\\\\" in host:
            print("Socket proxy requires an explicit TCP endpoint", file=sys.stderr)
            sys.exit(77)
        port = int(port) if port else 1433
        pool_size = POOL_SIZE
        autocommit = AUTOCOMMIT
        options = TIMEOUT_OPTIONS
        mixed_pool = MIXED_POOL
        reject_login = threading.Event()
        if REPLACEMENT_FAILS:
            reject_login.set()
        rejected = []
        use_default = (
            options.get("timeout") == 0
            and not options.get("attrs_before", {}).get(SQL_ATTR_CONNECTION_TIMEOUT)
        )
        gate = threading.Event()
        gate.set()
        probed = set()
        stopping = threading.Event()
        sockets = []
        threads = []
        errors = []
        listener = socket.socket()
        loopback = "127.0.0.1"  # DevSkim: ignore DS162092
        listener.bind((loopback, 0))
        listener.listen()
        listener.settimeout(0.2)

        def relay(source, destination, allowed, index):
            try:
                while not stopping.is_set():
                    data = source.recv(65536)
                    if not data:
                        return
                    if not allowed.is_set():
                        probed.add(index)
                    allowed.wait()
                    if not stopping.is_set():
                        destination.sendall(data)
            except (ConnectionResetError, BrokenPipeError):
                return
            except OSError as exc:
                if not stopping.is_set():
                    errors.append(str(exc))

        def accept():
            try:
                while not stopping.is_set():
                    try:
                        client, _ = listener.accept()
                    except socket.timeout:
                        continue
                    if len(sockets) // 2 >= pool_size and reject_login.is_set():
                        rejected.append(True)
                        client.close()
                        continue
                    sockets.append(client)
                    upstream = socket.create_connection((host, port), timeout=10)
                    upstream.settimeout(None)
                    sockets.append(upstream)
                    index = len(sockets) // 2
                    stalled = index == 1 if mixed_pool else index <= pool_size
                    allowed = gate if stalled else threading.Event()
                    if allowed is not gate:
                        allowed.set()
                    for source, destination in ((client, upstream), (upstream, client)):
                        thread = threading.Thread(
                            target=relay, args=(source, destination, allowed, index), daemon=True
                        )
                        threads.append(thread)
                        thread.start()
            except OSError as exc:
                if not stopping.is_set():
                    errors.append(str(exc))

        accept_thread = threading.Thread(target=accept, daemon=True)
        accept_thread.start()
        params["Server"] = f"{loopback},{listener.getsockname()[1]}"
        params.setdefault("HostNameInCertificate", host)
        params["ConnectRetryCount"] = "0"
        proxied = _ConnectionStringBuilder(params).build()
        leases = []
        resume = None
        try:
            pooling(max_size=pool_size, idle_timeout=600)
            identities = set()
            ordered_identities = []
            for _ in range(pool_size):
                conn = connect(proxied, autocommit=autocommit, **options)
                leases.append(conn)
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT connection_id FROM sys.dm_exec_connections "
                        "WHERE session_id = @@SPID"
                    )
                    identity = cur.fetchone()[0]
                    identities.add(identity)
                    ordered_identities.append(identity)
            assert len(identities) == pool_size
            for conn in leases:
                conn.close()
            leases.clear()

            # Keep both TCP peers open but withhold all TDS responses. The
            # timer bounds the old implementation's hang without killing it.
            gate.clear()
            resume = threading.Timer(60 if use_default else 20, gate.set)
            resume.start()
            start = time.monotonic()
            if reject_login.is_set():
                from mssql_python import Error
                try:
                    connect(proxied, autocommit=autocommit, **options)
                except Error:
                    pass
                else:
                    raise AssertionError("Replacement login failure did not reach caller")
                assert rejected, "Replacement login was not attempted"
                reject_login.clear()
            else:
                leases.append(connect(proxied, autocommit=autocommit, **options))
            elapsed = time.monotonic() - start
            assert len(probed) == 1, f"Checkout probed {len(probed)} unresponsive sockets"
            lower, upper = (10, 55) if use_default else (0.5, 12)
            assert lower <= elapsed < upper, f"Validation timeout not honored: {elapsed:.2f}s"
            assert not gate.is_set(), "Safety timer fired before checkout finished"
            if mixed_pool or REPLACEMENT_FAILS:
                while len(leases) < pool_size:
                    leases.append(connect(proxied, autocommit=autocommit, **options))
            recovered = set()
            for conn in leases:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT connection_id, @@TRANCOUNT FROM sys.dm_exec_connections "
                        "WHERE session_id = @@SPID"
                    )
                    spid, transaction_count = cur.fetchone()
                    recovered.add(spid)
                    stale = {ordered_identities[0]} if mixed_pool else identities
                    assert spid not in stale, "Unresponsive session was reused"
                    assert transaction_count == (0 if autocommit else 1)
            assert len(recovered) == len(leases), "Pool capacity was not recovered"
            if mixed_pool:
                assert set(ordered_identities[1:]) <= recovered, "Healthy idle session was lost"
            assert len(sockets) // 2 == pool_size + 1
            assert not errors, errors
        finally:
            gate.set()
            if resume is not None:
                resume.cancel()
                resume.join()
            try:
                for conn in leases:
                    conn.close()
                pooling(enabled=False)
            finally:
                stopping.set()
                for sock in sockets:
                    try:
                        sock.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    sock.close()
                accept_thread.join(timeout=12)
                listener.close()
                for thread in threads:
                    thread.join(timeout=2)
                assert not accept_thread.is_alive()
                assert all(not thread.is_alive() for thread in threads)
        """.replace("POOL_SIZE", str(pool_size))
        .replace("AUTOCOMMIT", repr(autocommit))
        .replace("TIMEOUT_OPTIONS", repr(options))
        .replace("REPLACEMENT_FAILS", repr(replacement_fails))
        .replace("MIXED_POOL", repr(mixed_pool)),
        conn_str,
    )


@pytest.mark.parametrize("original_timeout", [0, 7])
def test_pool_checkout_restores_connection_timeout(conn_str, original_timeout):
    """Checkout must restore the native timeout, not just the Python query field."""
    _run_in_subprocess(
        """
        import os
        import mssql_python as ms

        ms.pooling(max_size=1)
        conn_str = os.environ["DB_CONNECTION_STRING"]
        first = ms.connect(conn_str, autocommit=True, timeout=1)
        original_timeout = ORIGINAL_TIMEOUT
        first.set_attr(ms.SQL_ATTR_CONNECTION_TIMEOUT, original_timeout)
        assert first._conn._get_connection_timeout() == original_timeout
        with first.cursor() as cur:
            cur.execute("SELECT @@SPID")
            identity = cur.fetchone()[0]
        first.close()
        with ms.connect(conn_str, autocommit=True, timeout=1) as reused:
            assert reused._conn._get_connection_timeout() == original_timeout
            assert reused.timeout == 0
            with reused.cursor() as cur:
                cur.execute("WAITFOR DELAY '00:00:02'; SELECT @@SPID")
                assert cur.fetchone()[0] == identity
        ms.pooling(enabled=False)
        """.replace("ORIGINAL_TIMEOUT", str(original_timeout)),
        conn_str,
    )


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="Windows does not export the native ODBC function-pointer globals",
)
@pytest.mark.parametrize("failure", ["read", "set", "restore", "autocommit"])
@pytest.mark.parametrize("replacement_fails", [False, True])
def test_pool_checkout_attribute_failure_recovery(conn_str, failure, replacement_fails):
    """Inject failures at the native boundary without adding production test hooks."""
    _run_in_subprocess(
        """
        import ctypes as ct
        import os
        from pathlib import Path
        import mssql_python as ms
        from mssql_python.constants import ConstantsDDBC

        failure = FAILURE
        replacement_fails = REPLACEMENT_FAILS
        ms.pooling(max_size=2)
        conn_str = os.environ["DB_CONNECTION_STRING"]

        def identity(conn):
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT connection_id FROM sys.dm_exec_connections "
                    "WHERE session_id = @@SPID"
                )
                return cur.fetchone()[0]

        first = ms.connect(conn_str, autocommit=True, timeout=1)
        sibling = ms.connect(conn_str, autocommit=True, timeout=1)
        discarded_identity, healthy_identity = identity(first), identity(sibling)
        first.set_attr(ms.SQL_ATTR_CONNECTION_TIMEOUT, 7)
        first.close()
        sibling.close()

        native = Path(ms.ddbc_bindings.module.__file__).resolve()
        library = ct.CDLL(str(native))
        signatures = {
            "SQLGetConnectAttr_ptr": (ct.c_void_p, ct.c_int, ct.c_void_p,
                                      ct.c_int, ct.c_void_p),
            "SQLSetConnectAttr_ptr": (ct.c_void_p, ct.c_int, ct.c_void_p, ct.c_int),
            "SQLDisconnect_ptr": (ct.c_void_p,),
            "SQLFreeHandle_ptr": (ct.c_short, ct.c_void_p),
        }
        pointers = {name: ct.c_void_p.in_dll(library, name) for name in signatures}
        addresses = {name: pointer.value for name, pointer in pointers.items()}
        types = {name: ct.CFUNCTYPE(ct.c_short, *args) for name, args in signatures.items()}
        originals = {name: types[name](address) for name, address in addresses.items()}
        target = None
        injected = []
        timeouts = []
        disconnected = []
        target_freed = False

        @types["SQLGetConnectAttr_ptr"]
        def get_attr(handle, attr, output, length, actual):
            global target
            if target is None and attr == ms.SQL_ATTR_CONNECTION_TIMEOUT:
                target = handle
                if failure == "read":
                    injected.append(failure)
                    return -1
            return originals["SQLGetConnectAttr_ptr"](handle, attr, output, length, actual)

        @types["SQLSetConnectAttr_ptr"]
        def set_attr(handle, attr, value, length):
            if handle == target:
                if attr == ms.SQL_ATTR_CONNECTION_TIMEOUT:
                    timeouts.append(value)
                should_fail = (
                    (failure == "set" and attr == ms.SQL_ATTR_CONNECTION_TIMEOUT and value == 1)
                    or (failure == "restore"
                        and attr == ms.SQL_ATTR_CONNECTION_TIMEOUT and value == 7)
                    or (failure == "autocommit"
                        and attr == ConstantsDDBC.SQL_ATTR_AUTOCOMMIT.value)
                )
                if should_fail and not injected:
                    injected.append(failure)
                    return -1
            return originals["SQLSetConnectAttr_ptr"](handle, attr, value, length)

        @types["SQLDisconnect_ptr"]
        def disconnect(handle):
            # A failed replacement login may reuse the freed candidate's address.
            if not target_freed:
                disconnected.append(handle)
            return originals["SQLDisconnect_ptr"](handle)

        @types["SQLFreeHandle_ptr"]
        def free_handle(kind, handle):
            global target_freed
            result = originals["SQLFreeHandle_ptr"](kind, handle)
            if kind == 2 and handle == target and result in (0, 1):
                target_freed = True
            return result

        callbacks = {
            "SQLGetConnectAttr_ptr": get_attr,
            "SQLSetConnectAttr_ptr": set_attr,
            "SQLDisconnect_ptr": disconnect,
            "SQLFreeHandle_ptr": free_handle,
        }
        leases = []
        try:
            for name, callback in callbacks.items():
                pointers[name].value = ct.cast(callback, ct.c_void_p).value
            if replacement_fails:
                # Only the replacement's ODBC login receives the invalid credential;
                # changing connect() arguments would select a different pool.
                from mssql_python.connection_string_parser import _ConnectionStringParser
                from mssql_python.connection_string_builder import _ConnectionStringBuilder
                params = _ConnectionStringParser._normalize_params(
                    _ConnectionStringParser()._parse(conn_str)
                )
                params["UID"] = "issue854_nonexistent_login"
                invalid_text = _ConnectionStringBuilder(params).build()
                invalid = ct.create_string_buffer(invalid_text.encode("utf-16le") + b"\\0\\0")
                login_pointer = ct.c_void_p.in_dll(library, "SQLDriverConnect_ptr")
                login_address = login_pointer.value
                login_type = ct.CFUNCTYPE(
                    ct.c_short, ct.c_void_p, ct.c_void_p, ct.c_void_p, ct.c_short,
                    ct.c_void_p, ct.c_short, ct.c_void_p, ct.c_ushort,
                )
                original_login = login_type(login_address)
                login_calls = []
                @login_type
                def login(handle, window, text, count, output, capacity, actual, completion):
                    login_calls.append(handle)
                    return original_login(
                        handle, window, ct.cast(invalid, ct.c_void_p), -3,
                        output, capacity, actual, completion,
                    )
                try:
                    login_pointer.value = ct.cast(login, ct.c_void_p).value
                    try:
                        ms.connect(conn_str, autocommit=True, timeout=1)
                    except ms.Error:
                        pass
                    else:
                        raise AssertionError("Replacement login failure did not reach caller")
                    assert len(login_calls) == 1
                finally:
                    login_pointer.value = login_address
            else:
                leases.append(ms.connect(conn_str, autocommit=True, timeout=1))
            assert injected == [failure], injected
            assert disconnected.count(target) == 1, "Failed candidate was not cleaned up once"
            assert target_freed, "Failed candidate's handle was not freed"
            expected_timeouts = {
                "read": [], "set": [1], "restore": [1, 7], "autocommit": [1],
            }
            assert timeouts == expected_timeouts[failure], timeouts
        finally:
            for name, address in addresses.items():
                pointers[name].value = address

        while len(leases) < 2:
            leases.append(ms.connect(conn_str, autocommit=True, timeout=1))
        identities = {identity(conn) for conn in leases}
        assert len(identities) == 2, "Pool did not recover its full configured capacity"
        assert discarded_identity not in identities, "Failed candidate was returned"
        assert healthy_identity in identities, "Healthy idle sibling was lost"
        try:
            ms.connect(conn_str, autocommit=True, timeout=1)
        except ms.Error:
            pass
        else:
            raise AssertionError("Pool exceeded configured capacity")
        for conn in leases:
            conn.close()
        ms.pooling(enabled=False)
        """.replace("FAILURE", repr(failure)).replace("REPLACEMENT_FAILS", repr(replacement_fails)),
        conn_str,
    )


def test_pool_removes_invalid_connections(conn_str):
    """Pool must replace a pooled connection whose server-side session has died.

    Run in a subprocess so this test does not pollute the in-process pool
    state for sibling tests (KILL leaves dead pool entries that survive
    Python-side teardown because the C++ pool config is locked in for the
    lifetime of the process via ``std::call_once``).

    Simulates the realistic failure mode (DBA KILL, failover, server-side
    idle timeout) by:
      1. Opening two connections concurrently (distinct physical sessions)
         in autocommit mode.
      2. Using one to KILL the other's server-side session out-of-band.
      3. Returning both to the pool.
      4. Re-acquiring repeatedly: every connection must work and the
         killed SPID must never reappear.

    Only public APIs are used.
    """
    _run_in_subprocess(
        """
        import os
        import time
        from mssql_python import connect, pooling

        conn_str = os.environ["DB_CONNECTION_STRING"]
        pooling(max_size=2, idle_timeout=30)

        def session_identity(conn):
            cur = conn.cursor()
            cur.execute(
                "SELECT @@SPID, "
                "       (SELECT login_time FROM sys.dm_exec_sessions "
                "        WHERE session_id = @@SPID)"
            )
            spid, login_time = cur.fetchone()
            return (spid, login_time)

        # Step 1: two distinct, autocommit connections. Autocommit keeps this
        # test focused on detecting dead connections during checkout; failed
        # manual-commit sanitation is covered separately below.
        victim = connect(conn_str)
        admin = connect(conn_str)
        victim.autocommit = True
        admin.autocommit = True

        victim_id = session_identity(victim)
        admin_id = session_identity(admin)
        assert victim_id != admin_id, (
            "Pool handed out the same physical session to two concurrent "
            "acquires"
        )
        victim_spid = victim_id[0]

        # Step 2: admin KILLs the victim's session. Requires server
        # permission (ALTER ANY CONNECTION or sysadmin); on hosted/CI
        # databases the test login often lacks it, so skip gracefully.
        try:
            admin.cursor().execute(f"KILL {victim_spid}")
        except Exception as e:
            msg = str(e)
            if "does not have permission to use the kill statement" in msg.lower():
                import sys as _sys
                print(
                    f"Skipping: KILL not permitted for this login: {msg}",
                    file=_sys.stderr,
                )
                victim.close()
                admin.close()
                _sys.exit(77)
            raise

        # KILL is processed asynchronously on the server, but we don't
        # need to wait for it here. The test's correctness contract is
        # "the killed (SPID, login_time) must never reappear in
        # subsequent acquires." Any session that gets handed back
        # later — whether the same SPID reused by the server or a
        # transparently-reconnected one — necessarily has a different
        # login_time, so the identity check below catches the only
        # failure mode that matters.

        # Step 3: close both. Sanitation of the killed connection should fail,
        # discard it, and may surface that connection error to the caller.
        try:
            victim.close()
        except Exception:
            pass
        admin.close()

        # Step 4: re-acquire from the pool. Each must be working; the
        # killed *physical session* (SPID, login_time) must never come
        # back. SQL Server is free to reassign the SPID number to a new
        # session, so SPID alone is not a reliable identity.
        seen_ids = set()
        for _ in range(4):
            c = connect(conn_str)
            try:
                seen_ids.add(session_identity(c))
                assert c.cursor().execute("SELECT 1").fetchone()[0] == 1, (
                    "Pool handed out an unusable connection"
                )
            finally:
                c.close()
        assert victim_id not in seen_ids, (
            f"Pool returned the killed session {victim_id}; "
            f"saw sessions {seen_ids}"
        )
        """,
        conn_str,
    )


def test_failed_pool_sanitation_releases_capacity(conn_str):
    """A connection discarded after failed sanitation must not consume a pool slot."""
    _run_in_subprocess(
        """
        import os
        import sys
        import time

        from mssql_python import connect, pooling
        from mssql_python.connection_string_builder import _ConnectionStringBuilder
        from mssql_python.connection_string_parser import _ConnectionStringParser

        conn_str = os.environ["DB_CONNECTION_STRING"]
        parsed = _ConnectionStringParser(validate_keywords=True)._parse(conn_str)
        normalized = {}
        for key, value in parsed.items():
            canonical = _ConnectionStringParser.normalize_key(key)
            if canonical not in normalized:
                normalized[canonical] = value
        normalized["ConnectRetryCount"] = "0"
        conn_str = _ConnectionStringBuilder(normalized).build()
        pooling(max_size=2, idle_timeout=30)
        victim = connect(conn_str)
        admin = connect(conn_str, autocommit=True)

        victim_cursor = victim.cursor()
        victim_cursor.execute("SELECT @@SPID")
        victim_spid = victim_cursor.fetchone()[0]
        victim_cursor.close()

        try:
            admin.cursor().execute(f"KILL {victim_spid}")
        except Exception as exc:
            message = str(exc)
            if "does not have permission to use the kill statement" in message.lower():
                print(
                    f"Skipping: KILL not permitted for this login: {message}",
                    file=sys.stderr,
                )
                victim.close()
                admin.close()
                sys.exit(77)
            raise

        deadline = time.monotonic() + 10
        while True:
            try:
                victim.cursor().execute("SELECT 1").fetchone()
            except Exception:
                break
            if time.monotonic() >= deadline:
                raise AssertionError("KILL did not terminate the victim connection")
            time.sleep(0.05)

        try:
            victim.close()
        except Exception:
            pass
        else:
            raise AssertionError("Expected pooled sanitation to fail after KILL")

        admin.close()

        first = connect(conn_str)
        second = connect(conn_str)
        try:
            assert first.cursor().execute("SELECT 1").fetchone()[0] == 1
            assert second.cursor().execute("SELECT 1").fetchone()[0] == 1
        finally:
            first.close()
            second.close()
            pooling(enabled=False)
        """,
        conn_str,
    )


def test_old_pool_generation_cannot_enter_replacement_pool(conn_str):
    """A stale checked-out connection must not alter its replacement pool."""
    _run_in_subprocess(
        """
        import os

        from mssql_python import connect, pooling

        conn_str = os.environ["DB_CONNECTION_STRING"]
        identity_query = (
            "SELECT connection_id FROM sys.dm_exec_connections WHERE session_id = @@SPID"
        )
        pooling(max_size=2, idle_timeout=30)
        old = connect(conn_str, autocommit=True)
        old_cursor = old.cursor()
        old_cursor.execute(identity_query)
        old_identity = old_cursor.fetchone()[0]
        old_cursor.close()

        pooling(enabled=False)
        pooling(enabled=True, max_size=2, idle_timeout=30)
        first = connect(conn_str, autocommit=True)
        second = None
        try:
            try:
                unexpected = connect(conn_str, autocommit=True)
            except Exception as exc:
                assert "pool size limit reached" in str(exc).lower()
            else:
                unexpected.close()
                raise AssertionError("Old checked-out connection lost its reservation")
            old.close()
            second = connect(conn_str, autocommit=True)
            first_identity = first.cursor().execute(identity_query).fetchone()[0]
            second_identity = second.cursor().execute(identity_query).fetchone()[0]
            assert first_identity != second_identity
            assert old_identity not in (first_identity, second_identity)

            # Repeated close must not release a current-generation slot.
            old.close()

            try:
                third = connect(conn_str, autocommit=True)
            except Exception as exc:
                assert "pool" in str(exc).lower()
            else:
                third.close()
                raise AssertionError(
                    "Stale connection entered or decremented the replacement pool"
                )
        finally:
            old.close()
            first.close()
            if second is not None:
                second.close()
            pooling(enabled=False)
        """,
        conn_str,
    )


def test_unclosed_native_handle_destructor_releases_pool_capacity(conn_str):
    """Native destructor fallback must discard its checked-out pool slot."""
    _run_in_subprocess(
        """
        import gc
        import os

        import mssql_python
        from mssql_python import connect, pooling

        conn_str = os.environ["DB_CONNECTION_STRING"]
        pooling(max_size=1, idle_timeout=30)
        wrapper = connect(conn_str, autocommit=True)
        native = wrapper._conn
        wrapper._conn = None
        wrapper._closed = True
        mssql_python._active_connections.discard(wrapper)
        del wrapper
        del native
        gc.collect()

        replacement = connect(conn_str, autocommit=True)
        try:
            assert replacement.cursor().execute("SELECT 1").fetchone()[0] == 1
        finally:
            replacement.close()
            pooling(enabled=False)
        """,
        conn_str,
    )


@pytest.mark.parametrize("use_pool", [False, True])
def test_native_checked_cleanup_and_discard(conn_str, use_pool):
    """Checked release reports invalid handles; discard retires rather than parks a DBC."""
    _run_in_subprocess(
        f"use_pool = {use_pool!r}\n" + textwrap.dedent("""
            import os
            import uuid
            from mssql_python import ddbc_bindings as ddbc, pooling, OperationalError

            pooling(max_size=1, idle_timeout=30)
            key = "checked_cleanup_" + uuid.uuid4().hex
            conn_str = os.environ["DB_CONNECTION_STRING"]
            native = ddbc.Connection(conn_str, use_pool, {}, key, None)

            def connection_id(connection):
                statement = connection.alloc_statement_handle()
                try:
                    result = ddbc.DDBCSQLExecDirect(
                        statement,
                        "SELECT connection_id FROM sys.dm_exec_connections "
                        "WHERE session_id = @@SPID",
                    )
                    assert result in (0, 1), ddbc.DDBCSQLGetAllDiagRecords(statement)
                    row = []
                    assert ddbc.DDBCSQLFetchOne(statement, row) in (0, 1)
                    assert len(row) == 1
                    return row[0]
                finally:
                    statement._free_checked()

            try:
                original_id = connection_id(native)
                statement = native.alloc_statement_handle()
                statement._free_checked()
                try:
                    statement._free_checked()
                except OperationalError as error:
                    assert "Invalid handle!" in str(error)
                else:
                    raise AssertionError("Checked release suppressed SQL_INVALID_HANDLE")

                native.set_autocommit(False)
                pending = native.alloc_statement_handle()
                assert ddbc.DDBCSQLExecDirect(
                    pending, "CREATE TABLE #discard_pending (id INT); "
                    "INSERT INTO #discard_pending VALUES (1)"
                ) in (0, 1)
                native.discard()
                native.discard()
                pending._free_checked()
                del pending
                replacement = ddbc.Connection(conn_str, use_pool, {}, key, None)
                try:
                    assert connection_id(replacement) != original_id, "Discard parked the DBC"
                    # The size-one pool must remain usable after explicit retirement.
                    replacement.close()
                finally:
                    replacement.discard()
            finally:
                native.discard()
                pooling(enabled=False)
            """),
        conn_str,
    )


@pytest.mark.parametrize("use_pool", [False, True])
def test_native_checked_cleanup_failure_diagnostics(conn_str, use_pool):
    """Failure injection stays isolated and never frees a live handle prematurely."""
    from mssql_python import ddbc_bindings

    addresses = getattr(ddbc_bindings.module, "_arrow_test_pointer_addresses", {})
    if "SQLFreeHandle_ptr" not in addresses:
        if os.getenv("MSSQL_ARROW_TEST_INTERPOSITION", "").upper() in ("1", "ON"):
            pytest.fail("Requested native cleanup pointer interposition is unavailable")
        pytest.skip("Requires a test-interposition build")
    _run_in_subprocess(
        f"use_pool = {use_pool!r}\n" + textwrap.dedent("""
            import ctypes as ct
            import os
            from mssql_python import ddbc_bindings as ddbc, pooling, OperationalError

            pooling(max_size=1, idle_timeout=30)
            native = ddbc.Connection(os.environ["DB_CONNECTION_STRING"], use_pool)
            addresses = getattr(ddbc.module, "_arrow_test_pointer_addresses", {})
            library = ct.CDLL(ddbc.module.__file__)
            def pointer(name):
                if name in addresses:
                    return ct.c_void_p.from_address(addresses[name])
                return ct.c_void_p.in_dll(library, name)
            free_pointer = pointer("SQLFreeHandle_ptr")
            diag_pointer = pointer("SQLGetDiagRec_ptr")
            original_free, original_diag = free_pointer.value, diag_pointer.value
            callback = ct.WINFUNCTYPE if os.name == "nt" else ct.CFUNCTYPE
            free_type = callback(ct.c_short, ct.c_short, ct.c_void_p)
            diag_type = callback(
                ct.c_short, ct.c_short, ct.c_void_p, ct.c_short,
                ct.POINTER(ct.c_uint16), ct.POINTER(ct.c_int),
                ct.POINTER(ct.c_uint16), ct.c_short, ct.POINTER(ct.c_short),
            )
            try:
                for result, has_record in [(-1, True), (-1, False), (-2, False)]:
                    statement = native.alloc_statement_handle()
                    diag_calls = []
                    @free_type
                    def fail_free(handle_type, handle):
                        return result
                    @diag_type
                    def diagnostic(handle_type, handle, record, state, number, message,
                                   capacity, length):
                        diag_calls.append((handle_type, record))
                        if not has_record:
                            return 100
                        for index, value in enumerate("HY008\\0"):
                            state[index] = ord(value)
                        text = "injected cleanup failure"
                        for index, value in enumerate(text + "\\0"):
                            message[index] = ord(value)
                        number[0] = 0
                        length[0] = len(text)
                        return 0
                    free_pointer.value = ct.cast(fail_free, ct.c_void_p).value
                    diag_pointer.value = ct.cast(diagnostic, ct.c_void_p).value
                    try:
                        try:
                            statement._free_checked()
                        except OperationalError as error:
                            if has_record:
                                assert error.driver_error == "Operation canceled"
                                assert error.ddbc_error == "injected cleanup failure"
                            else:
                                assert error.driver_error == "General error"
                                assert error.ddbc_error == (
                                    "Invalid handle!" if result == -2 else ""
                                )
                        else:
                            raise AssertionError("Checked release suppressed a native failure")
                        assert diag_calls == ([] if result == -2 else [(3, 1)])
                    finally:
                        free_pointer.value, diag_pointer.value = original_free, original_diag
                        statement._free_checked()
                native.discard()
                replacement = ddbc.Connection(os.environ["DB_CONNECTION_STRING"], use_pool)
                replacement.close()
            finally:
                free_pointer.value, diag_pointer.value = original_free, original_diag
                native.discard()
                pooling(enabled=False)
            """),
        conn_str,
    )


@pytest.mark.parametrize("platform", ["win32", "linux", "darwin"])
@pytest.mark.parametrize("requested", [None, "1", "ON"])
def test_native_checked_cleanup_requires_compiled_controls(monkeypatch, platform, requested):
    from mssql_python import ddbc_bindings

    monkeypatch.delattr(ddbc_bindings.module, "_arrow_test_pointer_addresses", raising=False)
    monkeypatch.setattr(sys, "platform", platform)
    if requested is None:
        monkeypatch.delenv("MSSQL_ARROW_TEST_INTERPOSITION", raising=False)
    else:
        monkeypatch.setenv("MSSQL_ARROW_TEST_INTERPOSITION", requested)

    def unexpected_subprocess(*args):
        pytest.fail("Exported ODBC globals must not bypass compiled test controls")

    monkeypatch.setitem(globals(), "_run_in_subprocess", unexpected_subprocess)
    expected = pytest.skip.Exception if requested is None else pytest.fail.Exception
    with pytest.raises(expected, match="test-interposition build|interposition is unavailable"):
        test_native_checked_cleanup_failure_diagnostics("", False)


@pytest.mark.parametrize("use_pool", [False, True])
@pytest.mark.parametrize("autocommit", [False, True])
def test_native_destructor_rolls_back_pending_dml(conn_str, use_pool, autocommit):
    """Native destruction must release transactions, locks, and the server session."""
    _run_in_subprocess(
        f"use_pool = {use_pool!r}\nautocommit = {autocommit!r}\n" + textwrap.dedent("""
            import gc
            import os
            import sys
            import time
            import uuid

            from mssql_python import connect, ddbc_bindings as ddbc, pooling
            from mssql_python.constants import ConstantsDDBC

            conn_str = os.environ["DB_CONNECTION_STRING"]
            pool_key = "pytest_native_cleanup_" + uuid.uuid4().hex
            table = pool_key
            pooling(max_size=1, idle_timeout=30)
            observer = connect(conn_str, autocommit=True)
            native = ddbc.Connection(conn_str, use_pool, {}, pool_key, None)
            statement = native.alloc_statement_handle()
            try:
                ret = ddbc.DDBCSQLExecDirect(
                    statement,
                    "SELECT CONVERT(nvarchar(36), connection_id) "
                    "FROM sys.dm_exec_connections "
                    "WHERE session_id = @@SPID AND parent_connection_id IS NULL",
                )
                if ret not in (0, 1):
                    error = ddbc.DDBCSQLCheckError(
                        ConstantsDDBC.SQL_HANDLE_STMT.value, statement, ret
                    )
                    if error.sqlState == "42000" and "permission" in error.ddbcErrorMsg.lower():
                        print(
                            "Native identity query requires VIEW SERVER STATE / "
                            "VIEW SERVER PERFORMANCE STATE",
                            file=sys.stderr,
                        )
                        sys.exit(77)
                    raise AssertionError(
                        f"Native identity query failed ({error.sqlState}): {error.ddbcErrorMsg}"
                    )
                row = []
                assert ddbc.DDBCSQLFetchOne(statement, row) in (0, 1)
                connection_id = row[0]
                statement.free()

                cursor = observer.cursor()
                try:
                    cursor.execute(
                        "SELECT connection_id FROM sys.dm_exec_connections "
                        "WHERE connection_id = CONVERT(uniqueidentifier, ?)",
                        [connection_id],
                    )
                except Exception as exc:
                    if "permission" in str(exc).lower():
                        print("Observer cannot inspect the native session", file=sys.stderr)
                        sys.exit(77)
                    raise
                if cursor.fetchone() is None:
                    print("Observer cannot inspect the native session", file=sys.stderr)
                    sys.exit(77)

                cursor.execute("SET LOCK_TIMEOUT 1000")
                cursor.execute(f"CREATE TABLE {table} (id INT)")
                try:
                    native.set_autocommit(autocommit)
                    statement = native.alloc_statement_handle()
                    sql = f"INSERT INTO {table} VALUES (1)"
                    if autocommit:
                        sql = "BEGIN TRANSACTION; " + sql
                    assert ddbc.DDBCSQLExecDirect(statement, sql) in (0, 1)
                    statement.free()
                    statement = None
                    native = None
                    gc.collect()

                    cursor.execute(f"SELECT COUNT(*) FROM {table} WITH (READCOMMITTEDLOCK)")
                    assert cursor.fetchone()[0] == 0, "Destructor committed abandoned work"

                    # A new login can immediately reuse the old SPID, but must
                    # never reuse the destroyed physical connection.
                    replacement = ddbc.Connection(conn_str, use_pool, {}, pool_key, None)
                    replacement_statement = replacement.alloc_statement_handle()
                    try:
                        deadline = time.monotonic() + 5
                        while True:
                            cursor.execute(
                                "SELECT connection_id FROM sys.dm_exec_connections "
                                "WHERE connection_id = CONVERT(uniqueidentifier, ?)",
                                [connection_id],
                            )
                            if cursor.fetchone() is None:
                                break
                            assert time.monotonic() < deadline, (
                                "Native physical connection survived destruction"
                            )
                            time.sleep(0.05)
                        assert ddbc.DDBCSQLExecDirect(replacement_statement, "SELECT 1") in (0, 1)
                        row = []
                        assert ddbc.DDBCSQLFetchOne(replacement_statement, row) in (0, 1)
                        assert row == [1]
                    finally:
                        replacement_statement.free()
                        replacement.close()
                finally:
                    cursor.execute(f"DROP TABLE {table}")
                cursor.close()
            finally:
                if statement is not None:
                    statement.free()
                if native is not None:
                    native.rollback()
                    native.close()
                observer.close()
                pooling(enabled=False)
            """),
        conn_str,
    )


@pytest.mark.parametrize("explicit_close", [False, True])
def test_native_disconnect_with_concurrent_child_gc(conn_str, explicit_close):
    """Child wrappers collected during disconnect must not double-free statements."""
    _run_in_subprocess(
        f"explicit_close = {explicit_close!r}\n" + textwrap.dedent("""
            import gc
            import os
            import threading

            from mssql_python import ddbc_bindings as ddbc

            class StatementCycle:
                def __init__(self, statement):
                    self.statement = statement
                    self.cycle = self

            barrier = threading.Barrier(2, timeout=10)
            errors = []
            iterations = 50

            def collect_children():
                try:
                    for _ in range(iterations):
                        barrier.wait()
                        gc.collect()
                        barrier.wait()
                except Exception as exc:
                    errors.append(exc)
                    barrier.abort()

            gc.disable()
            collector = threading.Thread(target=collect_children, daemon=True)
            collector.start()
            try:
                for _ in range(iterations):
                    native = ddbc.Connection(os.environ["DB_CONNECTION_STRING"], False)
                    native.set_autocommit(True)
                    statement = native.alloc_statement_handle()
                    assert ddbc.DDBCSQLExecDirect(statement, "SELECT 1") in (0, 1)
                    cycle = StatementCycle(statement)
                    del statement, cycle
                    barrier.wait()
                    if explicit_close:
                        native.close()
                    native = None
                    barrier.wait()
            finally:
                collector.join(timeout=10)
                if collector.is_alive():
                    barrier.abort()
                    collector.join(timeout=10)
                gc.enable()
            assert not collector.is_alive(), "GC worker did not exit"
            assert not errors, errors
            gc.collect()
            """),
        conn_str,
    )


@pytest.mark.parametrize("explicit_close", [False, True])
def test_cursor_cyclic_finalizer_with_concurrent_native_disconnect(conn_str, explicit_close):
    """Exercise real Cursor.close/free after cyclic GC removes its WeakSet entry.

    The Python finalizer/WeakSet ordering is coordinated; overlap inside the
    native cleanup calls is stress coverage, not a deterministic race trigger.
    """
    _run_in_subprocess(
        f"explicit_close = {explicit_close!r}\n" + textwrap.dedent("""
            import gc
            import os
            import threading
            import weakref

            import mssql_python
            from mssql_python import connect, ddbc_bindings as ddbc, pooling

            iterations = 50
            collect_barrier = threading.Barrier(2, timeout=10)
            cleanup_barrier = threading.Barrier(2, timeout=10)
            free_entered = threading.Event()
            errors = []

            class FinalizerStatement:
                # Only coordinate entry: Cursor.__del__/close and native free
                # still run their real implementations, with a real SQL handle.
                def __init__(self, statement):
                    self.statement = statement
                    self.calls = 0
                    self.completed = False

                def free(self):
                    self.calls += 1
                    free_entered.set()
                    try:
                        cleanup_barrier.wait()
                        assert self.statement.free() is None
                        self.completed = True
                    except Exception as exc:
                        errors.append(f"Cursor finalizer: {exc!r}")
                        raise

            def collect_children():
                try:
                    for _ in range(iterations):
                        collect_barrier.wait()
                        gc.collect()
                        collect_barrier.wait()
                except Exception as exc:
                    errors.append(f"GC worker: {exc!r}")
                    collect_barrier.abort()
                    cleanup_barrier.abort()
                    free_entered.set()

            pooling(enabled=False)
            gc.disable()
            collector = threading.Thread(target=collect_children, daemon=True)
            collector.start()
            connection = None
            native = None
            try:
                for _ in range(iterations):
                    free_entered.clear()
                    connection = connect(os.environ["DB_CONNECTION_STRING"], autocommit=True)
                    cursor = connection.cursor()
                    assert cursor.execute("SELECT 1").fetchall()[0][0] == 1
                    finalizer_statement = FinalizerStatement(cursor.hstmt)
                    cursor.hstmt = finalizer_statement
                    cursor.cycle = cursor
                    cursor_ref = weakref.ref(cursor)
                    del cursor

                    collect_barrier.wait()
                    assert free_entered.wait(10), "Cursor finalizer did not enter free"
                    assert not errors, errors
                    assert not connection._cursors, "Connection.close would still see the cursor"

                    if not explicit_close:
                        # The cursor retains its Python connection. Detach only
                        # the native owner to exercise its destructor fallback.
                        native = connection._conn
                        connection._conn = None
                        connection._closed = True
                        mssql_python._active_connections.discard(connection)

                    cleanup_barrier.wait()
                    if explicit_close:
                        try:
                            connection.close()
                        except mssql_python.ProgrammingError as exc:
                            assert "operation in progress" in str(exc)
                            assert not connection.closed
                            assert connection._conn is not None
                    else:
                        native = None
                    collect_barrier.wait()
                    if explicit_close:
                        connection.close()

                    remaining_cursor = cursor_ref()
                    if remaining_cursor is not None:
                        # Python 3.15 may finalize a cyclic object before reclaiming
                        # its self-cycle. Break only the synthetic test cycle, then
                        # verify that no production reference keeps the cursor alive.
                        remaining_cursor.cycle = None
                        del remaining_cursor
                        gc.collect()
                    assert cursor_ref() is None, "GC did not clear the cursor weakref"
                    assert finalizer_statement.calls == 1
                    assert finalizer_statement.completed, errors
                    assert not errors, errors
                    assert finalizer_statement.statement.free() is None
                    assert ddbc.DDBCSQLFreeHandle(3, finalizer_statement.statement) == -2
                    assert connection.closed
                    connection = None
                collector.join(timeout=10)
                assert not collector.is_alive(), "GC worker did not exit"
            finally:
                collect_barrier.abort()
                cleanup_barrier.abort()
                collector.join(timeout=10)
                if connection is not None:
                    connection.close()
                native = None
                gc.enable()
            assert not collector.is_alive(), "GC worker did not exit"
            assert not errors, errors
            gc.collect()
            """),
        conn_str,
    )


def test_failed_native_disconnect_preserves_child_statement(conn_str):
    """SQLSTATE 25000 must not irreversibly invalidate a live child handle."""
    _run_in_subprocess(
        """
        import os
        import uuid

        from mssql_python import connect, ddbc_bindings as ddbc, pooling

        pooling(enabled=False)
        conn_str = os.environ["DB_CONNECTION_STRING"]
        table = "pytest_disconnect_failure_" + uuid.uuid4().hex
        observer = connect(conn_str, autocommit=True)
        observer_cursor = observer.cursor()
        native = None
        statement = None
        created = False
        try:
            observer_cursor.execute("SET LOCK_TIMEOUT 1000")
            observer_cursor.execute(f"CREATE TABLE {table} (id INT)")
            created = True
            native = ddbc.Connection(conn_str, False)
            native.set_autocommit(False)
            statement = native.alloc_statement_handle()
            assert ddbc.DDBCSQLExecDirect(statement, f"INSERT INTO {table} VALUES (1)") in (0, 1)

            try:
                native.close()
            except RuntimeError as exc:
                assert "25000" in str(exc), f"Unexpected disconnect failure: {exc}"
            else:
                raise AssertionError("Native disconnect accepted an uncommitted INSERT")

            extra_statement = native.alloc_statement_handle()
            try:
                assert ddbc.DDBCSQLExecDirect(extra_statement, "SELECT 42") in (0, 1)
                extra_row = []
                assert ddbc.DDBCSQLFetchOne(extra_statement, extra_row) in (0, 1)
                assert extra_row == [42]
            finally:
                extra_statement.free()

            assert ddbc.DDBCSQLExecDirect(
                statement, f"SELECT COUNT(*), @@TRANCOUNT FROM {table}"
            ) in (0, 1)
            row = []
            assert ddbc.DDBCSQLFetchOne(statement, row) in (0, 1)
            assert row[0] == 1 and row[1] > 0, row
            statement._close_cursor()
            native.rollback()

            assert ddbc.DDBCSQLExecDirect(statement, f"SELECT COUNT(*) FROM {table}") in (0, 1)
            row = []
            assert ddbc.DDBCSQLFetchOne(statement, row) in (0, 1)
            assert row == [0], "Failed disconnect committed the pending INSERT"
            statement._close_cursor()
            native.rollback()
            native.close()
            native = None

            # Disconnect already freed the ODBC statement. The raw entry point
            # must consume the wrapper's implicit-free state, not the stale pointer.
            assert ddbc.DDBCSQLFreeHandle(3, statement) in (0, 1)
            assert ddbc.DDBCSQLFreeHandle(3, statement) == -2
            assert statement.free() is None
            assert statement.free() is None
            observer_cursor.execute(f"SELECT COUNT(*) FROM {table} WITH (READCOMMITTEDLOCK)")
            assert observer_cursor.fetchone()[0] == 0
        finally:
            try:
                if native is not None:
                    try:
                        native.rollback()
                    finally:
                        native.close()
                if statement is not None:
                    statement.free()
            finally:
                try:
                    if created:
                        observer_cursor.execute(f"DROP TABLE {table}")
                finally:
                    observer_cursor.close()
                    observer.close()
        """,
        conn_str,
    )


@pytest.mark.parametrize("free_api", ["method", "raw"])
def test_native_statement_free_entrypoints_are_idempotent(conn_str, free_api):
    """Raw SQLRETURN and public None-returning free share one ownership state."""
    _run_in_subprocess(
        f"free_api = {free_api!r}\n" + textwrap.dedent("""
            import os

            from mssql_python import ddbc_bindings as ddbc

            native = ddbc.Connection(os.environ["DB_CONNECTION_STRING"], False)
            native.set_autocommit(True)
            statement = native.alloc_statement_handle()
            sibling = native.alloc_statement_handle()
            try:
                assert ddbc.DDBCSQLExecDirect(statement, "SELECT 1") in (0, 1)
                if free_api == "raw":
                    assert ddbc.DDBCSQLFreeHandle(3, statement) in (0, 1)
                else:
                    assert statement.free() is None
                assert ddbc.DDBCSQLFreeHandle(3, statement) == -2
                assert statement.free() is None
                assert statement.free() is None

                assert ddbc.DDBCSQLExecDirect(sibling, "SELECT 42") in (0, 1)
                row = []
                assert ddbc.DDBCSQLFetchOne(sibling, row) in (0, 1)
                assert row == [42]
                native.close()
                native = None
                assert ddbc.DDBCSQLFreeHandle(3, sibling) in (0, 1)
                assert ddbc.DDBCSQLFreeHandle(3, sibling) == -2
                assert sibling.free() is None
            finally:
                statement.free()
                sibling.free()
                if native is not None:
                    native.close()
            """),
        conn_str,
    )


def test_native_statement_allocation_racing_disconnect(conn_str):
    """Allocation either registers before disconnect or rejects its closed state."""
    _run_in_subprocess(
        """
        import os
        import threading

        from mssql_python import ddbc_bindings as ddbc

        barrier = threading.Barrier(2, timeout=10)
        errors = []
        statements = []
        iterations = 100
        native = None

        def allocate():
            try:
                for _ in range(iterations):
                    barrier.wait()
                    try:
                        statements.append(native.alloc_statement_handle())
                    except RuntimeError as exc:
                        assert str(exc) in (
                            "Connection object is not initialized",
                            "Connection handle not allocated",
                        ), str(exc)
                    barrier.wait()
            except Exception as exc:
                errors.append(repr(exc))
                barrier.abort()

        worker = threading.Thread(target=allocate, daemon=True)
        worker.start()
        try:
            for _ in range(iterations):
                native = ddbc.Connection(os.environ["DB_CONNECTION_STRING"], False)
                native.set_autocommit(True)
                barrier.wait()
                native.close()
                barrier.wait()
                assert not errors, errors
                for statement in statements:
                    assert ddbc.DDBCSQLFreeHandle(3, statement) in (0, 1)
                    assert statement.free() is None
                statements.clear()
                try:
                    native.alloc_statement_handle()
                except RuntimeError as exc:
                    assert "Connection object is not initialized" in str(exc)
                else:
                    raise AssertionError("Allocation succeeded after native close")
        finally:
            worker.join(timeout=10)
            if worker.is_alive():
                barrier.abort()
                worker.join(timeout=10)
            for statement in statements:
                statement.free()
        assert not worker.is_alive(), "Allocation worker did not exit"
        assert not errors, errors
        """,
        conn_str,
    )


def test_pool_recovery_after_failed_connection(conn_str):
    """Test that the pool recovers after a failed connection attempt."""
    pooling(max_size=1, idle_timeout=30)
    # First, try to connect with a bad password (should fail).
    # Match the password keyword case-insensitively since ODBC accepts any case.
    bad_conn_str = re.sub(
        r"(?i)(\b(?:pwd|password)\s*=)([^;]*)",
        r"\1wrongpassword",
        conn_str,
        count=1,
    )
    if bad_conn_str == conn_str:
        pytest.skip("No password found in connection string to modify")
    with pytest.raises(Exception):
        connect(bad_conn_str)
    # Now, connect with the correct string and ensure it works
    conn = connect(conn_str)
    cursor = conn.cursor()
    cursor.execute("SELECT 1")
    result = cursor.fetchone()
    assert result is not None and result[0] == 1, "Pool did not recover after failed connection"
    conn.close()


# =============================================================================
# Pooling Disable Bug Fix Tests
# =============================================================================


def test_pooling_disable_without_hang(conn_str):
    """Test that pooling(enabled=False) does not hang after connections are created (Bug Fix Test)."""
    print("Testing pooling disable without hang...")

    # Enable pooling
    pooling(enabled=True)

    # Create and use a connection
    conn = connect(conn_str)
    cursor = conn.cursor()
    cursor.execute("SELECT 1")
    result = cursor.fetchone()
    assert result[0] == 1, "Basic query failed"
    conn.close()

    # This should not hang (was the original bug)
    start_time = time.time()
    pooling(enabled=False)
    elapsed = time.time() - start_time

    # Should complete quickly (within 2 seconds)
    assert elapsed < 2.0, f"pooling(enabled=False) took too long: {elapsed:.2f}s"
    print(f"pooling(enabled=False) completed in {elapsed:.3f}s")


def test_pooling_disable_without_closing_connection(conn_str):
    """Test that pooling(enabled=False) works even when connections are not explicitly closed."""
    print("Testing pooling disable with unclosed connection...")

    # Enable pooling
    pooling(enabled=True)

    # Create connection but don't close it
    conn = connect(conn_str)
    cursor = conn.cursor()
    cursor.execute("SELECT 1")
    result = cursor.fetchone()
    assert result[0] == 1, "Basic query failed"
    # Note: Not calling conn.close() here intentionally

    # This should still not hang
    start_time = time.time()
    pooling(enabled=False)
    elapsed = time.time() - start_time

    # Should complete quickly (within 2 seconds)
    assert elapsed < 2.0, f"pooling(enabled=False) took too long: {elapsed:.2f}s"
    print(f"pooling(enabled=False) with unclosed connection completed in {elapsed:.3f}s")


def test_multiple_pooling_disable_calls(conn_str):
    """Test that multiple calls to pooling(enabled=False) are safe (double-cleanup prevention)."""
    print("Testing multiple pooling disable calls...")

    # Enable pooling and create connection
    pooling(enabled=True)
    conn = connect(conn_str)
    conn.close()

    # Multiple disable calls should be safe
    start_time = time.time()
    pooling(enabled=False)  # First disable
    pooling(enabled=False)  # Second disable - should be safe
    pooling(enabled=False)  # Third disable - should be safe
    elapsed = time.time() - start_time

    # Should complete quickly
    assert elapsed < 2.0, f"Multiple pooling disable calls took too long: {elapsed:.2f}s"
    print(f"Multiple disable calls completed in {elapsed:.3f}s")


def test_pooling_disable_without_enable(conn_str):
    """Test that calling pooling(enabled=False) without enabling first is safe (edge case)."""
    print("Testing pooling disable without enable...")

    # Reset to clean state
    PoolingManager._reset_for_testing()

    # Disable without enabling should be safe
    start_time = time.time()
    pooling(enabled=False)
    pooling(enabled=False)  # Multiple calls should also be safe
    elapsed = time.time() - start_time

    # Should complete quickly
    assert elapsed < 1.0, f"Disable without enable took too long: {elapsed:.2f}s"
    print(f"Disable without enable completed in {elapsed:.3f}s")


def test_pooling_enable_disable_cycle(conn_str):
    """Test multiple enable/disable cycles work correctly."""
    print("Testing enable/disable cycles...")

    for cycle in range(3):
        print(f"  Cycle {cycle + 1}...")

        # Enable pooling
        pooling(enabled=True)
        assert PoolingManager.is_enabled(), f"Pooling not enabled in cycle {cycle + 1}"

        # Use pooling
        conn = connect(conn_str)
        cursor = conn.cursor()
        cursor.execute("SELECT 1")
        result = cursor.fetchone()
        assert result[0] == 1, f"Query failed in cycle {cycle + 1}"
        conn.close()

        # Disable pooling
        start_time = time.time()
        pooling(enabled=False)
        elapsed = time.time() - start_time

        assert not PoolingManager.is_enabled(), f"Pooling not disabled in cycle {cycle + 1}"
        assert elapsed < 2.0, f"Disable took too long in cycle {cycle + 1}: {elapsed:.2f}s"

    print("All enable/disable cycles completed successfully")


def test_reenable_rearms_disable_guard(conn_str):
    """After enable -> disable -> enable, a second disable() must actually
    disarm the native manager (call disable_pooling) rather than being skipped.

    Regression for the state-sync bug where enable() did not reset
    _pools_closed, so the second disable() saw _pools_closed=True and skipped
    ddbc_bindings.disable_pooling(), leaving the native manager accepting while
    the Python side believed pooling was off.
    """
    from unittest.mock import patch

    PoolingManager._reset_for_testing()
    try:
        PoolingManager.enable()
        PoolingManager.disable()
        # Re-enable: this must re-arm the guard (reset _pools_closed to False).
        PoolingManager.enable()
        assert PoolingManager._pools_closed is False

        with patch("mssql_python.ddbc_bindings.disable_pooling") as mock_disable:
            PoolingManager.disable()
            mock_disable.assert_called_once()
        assert PoolingManager.is_enabled() is False
        assert PoolingManager._pools_closed is True
    finally:
        PoolingManager._reset_for_testing()


def test_pooling_state_consistency(conn_str):
    """Test that pooling state remains consistent across operations."""
    print("Testing pooling state consistency...")

    # Initial state
    PoolingManager._reset_for_testing()
    assert not PoolingManager.is_enabled(), "Initial state should be disabled"
    assert not PoolingManager.is_initialized(), "Initial state should be uninitialized"

    # Enable pooling
    pooling(enabled=True)
    assert PoolingManager.is_enabled(), "Should be enabled after enable call"
    assert PoolingManager.is_initialized(), "Should be initialized after enable call"

    # Use pooling
    conn = connect(conn_str)
    conn.close()
    assert PoolingManager.is_enabled(), "Should remain enabled after connection usage"

    # Disable pooling
    pooling(enabled=False)
    assert not PoolingManager.is_enabled(), "Should be disabled after disable call"
    assert PoolingManager.is_initialized(), "Should remain initialized after disable call"

    print("Pooling state consistency verified")


@pytest.mark.usefixtures("require_pool_test_hooks")
def test_pool_size_accounting_race_on_close_interleave(conn_str):
    """Regression test for GH-746: connection pool size accounting drift on close race.

    When a connection-open failure races pool close(), in-flight reservations
    and checked-out connections are retained in _current_size across close().
    Coupled with pool generation tracking, Thread A's cleanup on failure only
    decrements capacity if its generation still matches, preventing drift and
    ensuring max_size is never exceeded across close() interleavings.

    Uses _TestConnectionPool to ensure Thread A, Thread B, and Thread C all
    operate deterministically against the exact same pool instance.
    """
    _run_in_subprocess(
        """
        import threading
        from mssql_python import ddbc_bindings

        pool = ddbc_bindings._TestConnectionPool(2, 600)
        assert pool.current_size == 0
        assert pool.generation == 0

        in_factory_a = threading.Event()
        release_factory_a = threading.Event()

        def factory_a():
            in_factory_a.set()
            assert release_factory_a.wait(timeout=5.0), "Timed out waiting to release factory A"
            raise RuntimeError("simulated open failure A")

        t_a_error = []

        def run_a():
            try:
                pool.acquire("SERVER=dummy_test_746;", factory_a)
            except Exception as exc:
                t_a_error.append(exc)

        t_a = threading.Thread(target=run_a)
        t_a.start()
        assert in_factory_a.wait(timeout=5.0), "Timed out waiting for Thread A to enter factory"
        assert pool.current_size == 1
        assert pool.in_flight == 1

        # Thread A has reserved slot 1. Pool is closed while Thread A is in-flight.
        # Reserved capacity is retained for in-flight opens so max_size is never exceeded (#746).
        pool.close()
        assert pool.current_size == 1
        assert pool.in_flight == 1
        assert pool.generation == 1

        # Thread B initiates acquire and reserves the 2nd slot under the new generation.
        in_factory_b = threading.Event()
        release_factory_b = threading.Event()

        def factory_b():
            in_factory_b.set()
            assert release_factory_b.wait(timeout=5.0), "Timed out waiting to release factory B"
            raise RuntimeError("simulated open failure B")

        t_b_error = []

        def run_b():
            try:
                pool.acquire("SERVER=dummy_test_746;", factory_b)
            except Exception as exc:
                t_b_error.append(exc)

        t_b = threading.Thread(target=run_b)
        t_b.start()
        assert in_factory_b.wait(timeout=5.0), "Timed out waiting for Thread B to enter factory"
        assert pool.current_size == 2
        assert pool.in_flight == 2

        # Thread A now raises its error. Its cleanup decrements in_flight and current_size
        # for Thread A (2 -> 1). Thread B's reservation under generation 1 is preserved.
        release_factory_a.set()
        t_a.join(timeout=5.0)
        assert len(t_a_error) == 1 and "simulated open failure A" in str(t_a_error[0])

        # Under the generation fix, current_size MUST still be 1 (Thread B's reservation is preserved).
        assert pool.current_size == 1, (
            f"Expected pool.current_size to be 1, but got {pool.current_size} (drift occurred!)"
        )
        assert pool.in_flight == 1

        # Clean up Thread B
        release_factory_b.set()
        t_b.join(timeout=5.0)
        assert len(t_b_error) == 1 and "simulated open failure B" in str(t_b_error[0])
        assert pool.current_size == 0
        assert pool.in_flight == 0
        pool.close()
        """,
        conn_str,
    )


@pytest.mark.usefixtures("require_pool_test_hooks")
def test_pool_size_accounting_race_on_candidate_validation_close_interleave(conn_str):
    """Regression test for GH-746: candidate validation failure racing pool close().

    When a candidate popped from the pool fails validation (e.g. dead socket or
    token rotation failure) while racing a pool close(), the pool retains
    capacity for the in-flight validation across close(). Coupled with generation
    guarding, Thread A's cleanup on validation failure decrements only its own
    reservation without corrupting any newer generation's reservation.
    """
    _run_in_subprocess(
        """
        import threading
        from mssql_python import ddbc_bindings

        pool = ddbc_bindings._TestConnectionPool(2, 600)
        # Inject an expired candidate into the idle pool
        pool.inject_candidate("SERVER=dummy_test_746;", 1)
        assert pool.current_size == 1
        assert pool.generation == 0

        in_factory_a = threading.Event()
        release_factory_a = threading.Event()

        def factory_a():
            in_factory_a.set()
            assert release_factory_a.wait(timeout=5.0), "Timed out waiting to release factory A"
            raise RuntimeError("simulated token rotation validation failure")

        t_a_error = []

        def run_a():
            try:
                pool.acquire("SERVER=dummy_test_746;", factory_a)
            except Exception as exc:
                t_a_error.append(exc)

        t_a = threading.Thread(target=run_a)
        t_a.start()
        assert in_factory_a.wait(timeout=5.0), "Timed out waiting for Thread A to enter factory"
        assert pool.in_flight == 1

        # Thread A popped the candidate (generation 0) and is validating it in factory_a.
        # Pool close retains capacity for in-flight validation: current_size stays 1.
        pool.close()
        assert pool.current_size == 1
        assert pool.in_flight == 1
        assert pool.generation == 1

        # Thread B reserves the 2nd slot under generation 1.
        in_factory_b = threading.Event()
        release_factory_b = threading.Event()

        def factory_b():
            in_factory_b.set()
            assert release_factory_b.wait(timeout=5.0), "Timed out waiting to release factory B"
            raise RuntimeError("simulated open failure B")

        t_b_error = []

        def run_b():
            try:
                pool.acquire("SERVER=dummy_test_746;", factory_b)
            except Exception as exc:
                t_b_error.append(exc)

        t_b = threading.Thread(target=run_b)
        t_b.start()
        assert in_factory_b.wait(timeout=5.0), "Timed out waiting for Thread B to enter factory"
        assert pool.current_size == 2
        assert pool.in_flight == 2

        # Thread A finishes factory_a (validation fails).
        # Thread A releases its in-flight reservation (2 -> 1).
        # Thread B's reservation under generation 1 is preserved.
        release_factory_a.set()
        t_a.join(timeout=5.0)

        # Verify Thread B's reservation was not cancelled
        assert pool.current_size == 1, (
            f"Expected pool.current_size to be 1, but got {pool.current_size} (drift occurred!)"
        )
        assert pool.in_flight == 1

        release_factory_b.set()
        t_b.join(timeout=5.0)
        assert pool.current_size == 0
        assert pool.in_flight == 0
        pool.close()
        """,
        conn_str,
    )


@pytest.mark.usefixtures("require_pool_test_hooks")
def test_pool_size_accounting_race_on_successful_candidate_reuse_close_interleave(conn_str):
    """Regression test for GH-746: candidate reuse success racing pool close().

    When a candidate popped under generation 0 succeeds validation while racing
    a pool close(), the candidate must NOT be returned as a valid connection
    under the new generation. Returning it without an active reservation in the
    new generation would allow another thread to reserve up to max_size, causing
    the pool to exceed max_size. Instead, the stale candidate is discarded and
    acquire retries under the new generation (or fails if the pool is full).
    """
    _run_in_subprocess(
        """
        import threading
        from mssql_python import ddbc_bindings

        pool = ddbc_bindings._TestConnectionPool(2, 600)
        pool.set_mock_mode(True)
        # Inject candidate with near-expiry so factory_a runs to check it
        pool.inject_candidate("SERVER=dummy_test_746;", 1, True)
        assert pool.current_size == 1
        assert pool.generation == 0

        in_factory_a = threading.Event()
        release_factory_a = threading.Event()
        factory_a_calls = [0]

        def factory_a():
            factory_a_calls[0] += 1
            if factory_a_calls[0] == 1:
                in_factory_a.set()
                assert release_factory_a.wait(timeout=5.0), "Timed out waiting to release factory A"
            return {}, 9999999999

        t_a_conn = []
        t_a_error = []

        def run_a():
            try:
                conn = pool.acquire("SERVER=dummy_test_746;", factory_a)
                t_a_conn.append(conn)
            except Exception as exc:
                t_a_error.append(exc)

        t_a = threading.Thread(target=run_a)
        t_a.start()
        assert in_factory_a.wait(timeout=5.0), "Timed out waiting for Thread A to enter factory"
        assert pool.in_flight == 1

        # Thread A popped candidate (generation 0). Pool close retains in-flight validation.
        pool.close()
        assert pool.current_size == 1
        assert pool.in_flight == 1
        assert pool.generation == 1

        # Thread B reserves slot 2 under generation 1
        in_factory_b = threading.Event()
        release_factory_b = threading.Event()

        def factory_b():
            in_factory_b.set()
            assert release_factory_b.wait(timeout=5.0), "Timed out waiting to release factory B"
            return {}

        t_b_conn = []
        t_b_error = []

        def run_b():
            try:
                conn = pool.acquire("SERVER=dummy_test_746;", factory_b)
                t_b_conn.append(conn)
            except Exception as exc:
                t_b_error.append(exc)

        t_b = threading.Thread(target=run_b)
        t_b.start()
        assert in_factory_b.wait(timeout=5.0), "Timed out waiting for Thread B to enter factory"
        assert pool.current_size == 2
        assert pool.in_flight == 2

        # 1. Thread B finishes connecting first and publishes under generation 1
        release_factory_b.set()
        t_b.join(timeout=5.0)
        assert len(t_b_error) == 0
        assert len(t_b_conn) == 1
        assert pool.checked_out == 1
        assert pool.in_flight == 1
        assert pool.current_size == 2

        # 2. Thread A finishes validation second. Under the generation fix, Thread A detects
        # generation mismatch (0 != 1), discards stale candidate, decrements in_flight and current_size (2 -> 1).
        # Thread A retries acquire under generation 1 and successfully acquires slot 2.
        release_factory_a.set()
        t_a.join(timeout=5.0)
        assert len(t_a_error) == 0
        assert len(t_a_conn) == 1
        # Verify candidate was discarded and A performed a fresh open under generation 1 (#746)
        assert factory_a_calls[0] == 2, f"Expected 2 factory invocations (validation + retry open), got {factory_a_calls[0]}"
        assert t_a_conn[0].origin_generation == 1, f"Expected generation 1, got {t_a_conn[0].origin_generation}"
        assert pool.checked_out == 2
        assert pool.in_flight == 0
        assert pool.current_size == 2

        # Return both connections and clean up
        pool.release(t_a_conn[0])
        pool.release(t_b_conn[0])
        assert pool.checked_out == 0
        pool.close()
        assert pool.current_size == 0
        """,
        conn_str,
    )


@pytest.mark.usefixtures("require_pool_test_hooks")
def test_pool_size_accounting_race_on_successful_open_close_interleave(conn_str):
    """Regression test for GH-746: connection open success racing pool close().

    When a connection open succeeds after racing a pool close(), the newly opened
    connection must NOT be returned into the pool under the new generation without
    validating the generation counter. If Thread A connected under generation 0,
    close() reset the pool, and Thread B reserved generation 1, returning Thread A's
    connection would result in 2 live connections when max_size=1. The generation
    check ensures Thread A discards the orphaned connection and retries under the
    new generation (failing if Thread B has claimed the capacity).
    """
    _run_in_subprocess(
        """
        import threading
        from mssql_python import ddbc_bindings

        pool = ddbc_bindings._TestConnectionPool(2, 600)
        pool.set_mock_mode(True)
        assert pool.current_size == 0
        assert pool.generation == 0

        in_factory_a = threading.Event()
        release_factory_a = threading.Event()
        factory_a_calls = [0]

        def factory_a():
            factory_a_calls[0] += 1
            if factory_a_calls[0] == 1:
                in_factory_a.set()
                assert release_factory_a.wait(timeout=5.0), "Timed out waiting to release factory A"
            return {}

        t_a_conn = []
        t_a_error = []

        def run_a():
            try:
                conn = pool.acquire("SERVER=dummy_test_746;", factory_a)
                t_a_conn.append(conn)
            except Exception as exc:
                t_a_error.append(exc)

        t_a = threading.Thread(target=run_a)
        t_a.start()
        assert in_factory_a.wait(timeout=5.0), "Timed out waiting for Thread A to enter factory"
        assert pool.current_size == 1
        assert pool.in_flight == 1

        # Thread A reserved slot under generation 0. Pool is closed while Thread A is in-flight.
        # In-flight capacity is retained so max_size is not exceeded (#746).
        pool.close()
        assert pool.current_size == 1
        assert pool.in_flight == 1
        assert pool.generation == 1

        # Thread B begins acquiring under generation 1 (reserves slot 2 of max_size=2)
        in_factory_b = threading.Event()
        release_factory_b = threading.Event()

        def factory_b():
            in_factory_b.set()
            assert release_factory_b.wait(timeout=5.0), "Timed out waiting to release factory B"
            return {}

        t_b_conn = []
        t_b_error = []

        def run_b():
            try:
                conn = pool.acquire("SERVER=dummy_test_746;", factory_b)
                t_b_conn.append(conn)
            except Exception as exc:
                t_b_error.append(exc)

        t_b = threading.Thread(target=run_b)
        t_b.start()
        assert in_factory_b.wait(timeout=5.0), "Timed out waiting for Thread B to enter factory"
        assert pool.current_size == 2
        assert pool.in_flight == 2

        # 1. NEW-GENERATION OPEN COMPLETES FIRST:
        # Thread B finishes connecting and publishes valid_conn under generation 1
        release_factory_b.set()
        t_b.join(timeout=5.0)
        assert len(t_b_error) == 0
        assert len(t_b_conn) == 1
        assert t_b_conn[0].origin_generation == 1
        assert pool.checked_out == 1
        assert pool.in_flight == 1
        assert pool.current_size == 2

        # 2. OLD-GENERATION OPEN COMPLETES SECOND:
        # Thread A finishes connecting outside the lock.
        # Under generation fix, Thread A detects reservation generation mismatch (0 != 1),
        # disconnects its stale connection, decrements in_flight (1 -> 0) and current_size (2 -> 1).
        # Thread B's connection is intact and valid!
        # Thread A retries acquire under generation 1 and successfully acquires the freed slot.
        release_factory_a.set()
        t_a.join(timeout=5.0)
        assert len(t_a_error) == 0
        assert len(t_a_conn) == 1
        # Verify stale open was discarded and A performed a fresh open under generation 1 (#746)
        assert factory_a_calls[0] == 2, f"Expected 2 factory invocations (initial open + retry open), got {factory_a_calls[0]}"
        assert t_a_conn[0].origin_generation == 1, f"Expected generation 1, got {t_a_conn[0].origin_generation}"
        assert pool.checked_out == 2
        assert pool.in_flight == 0
        assert pool.current_size == 2

        # Clean up both connections
        pool.release(t_a_conn[0])
        pool.release(t_b_conn[0])
        assert pool.checked_out == 0
        pool.close()
        assert pool.current_size == 0
        """,
        conn_str,
    )


@pytest.mark.usefixtures("require_pool_test_hooks")
def test_pool_in_flight_open_blocks_acquire_exceeding_max_size_1(conn_str):
    """When max_size=1 and an open is in flight across close(), new acquire is blocked.

    Ensures that an in-flight open retains reserved capacity across close(),
    preventing a new-generation thread from opening another physical connection
    while the stale open is still establishing its socket (#746).
    """
    _run_in_subprocess(
        """
        import threading
        from mssql_python import ddbc_bindings

        pool = ddbc_bindings._TestConnectionPool(1, 600)
        pool.set_mock_mode(True)

        in_factory_a = threading.Event()
        release_factory_a = threading.Event()

        def factory_a():
            in_factory_a.set()
            assert release_factory_a.wait(timeout=5.0)
            return {}

        t_a_conn = []

        def run_a():
            conn = pool.acquire("SERVER=dummy_test_746;", factory_a)
            t_a_conn.append(conn)

        t_a = threading.Thread(target=run_a)
        t_a.start()
        assert in_factory_a.wait(timeout=5.0)
        assert pool.current_size == 1
        assert pool.in_flight == 1

        # Close pool while Thread A is in-flight
        pool.close()
        # In-flight capacity is retained: current_size stays 1!
        assert pool.current_size == 1
        assert pool.in_flight == 1
        assert pool.generation == 1

        # Thread B tries to acquire under generation 1: REJECTED because capacity is held!
        rejected = False
        try:
            pool.acquire("SERVER=dummy_test_746;", lambda: {})
        except RuntimeError as exc:
            if "pool size limit reached" in str(exc):
                rejected = True
        assert rejected, "Thread B must be rejected while Thread A's open is still in-flight"

        # Thread A completes and disconnects stale connection, freeing the slot
        release_factory_a.set()
        t_a.join(timeout=5.0)

        # Thread A's retry acquired the freed slot under generation 1
        assert len(t_a_conn) == 1
        assert pool.current_size == 1
        assert pool.checked_out == 1

        pool.release(t_a_conn[0])
        assert pool.checked_out == 0
        pool.close()
        assert pool.current_size == 0
        """,
        conn_str,
    )


@pytest.mark.usefixtures("require_pool_test_hooks")
def test_pool_release_from_stale_generation_does_not_pollute_pool(conn_str):
    """Regression test for GH-746: releasing a connection from an invalidated pool/generation.

    When a connection checked out from an earlier pool generation is released after
    pool.close() has advanced the generation, release() must NOT push that stale connection
    back into the active pool nor decrement current_size of the new generation. Instead, it
    must cleanly disconnect the stale connection, ensuring the new pool generation remains
    uncorrupted and never exceeds max_size.
    """
    _run_in_subprocess(
        """
        from mssql_python import ddbc_bindings

        pool = ddbc_bindings._TestConnectionPool(1, 600)
        pool.set_mock_mode(True)

        # 1. Acquire conn_1 under generation 0
        conn_1 = pool.acquire("SERVER=dummy_test_746;", lambda: {})
        assert conn_1 is not None
        assert pool.current_size == 1
        assert pool.checked_out == 1
        assert pool.generation == 0

        # 2. Pool is closed while conn_1 is still checked out.
        # Reserved capacity is retained for checked-out connections so the
        # max_size cap is not exceeded while conn_1 is live (#746).
        pool.close()
        assert pool.current_size == 1
        assert pool.checked_out == 1
        assert pool.generation == 1

        # 3. An acquire under generation 1 must be rejected while conn_1 is still checked out,
        # preserving the max_size=1 invariant across pool.close() (#746).
        rejected = False
        try:
            pool.acquire("SERVER=dummy_test_746;", lambda: {})
        except RuntimeError as exc:
            if "pool size limit reached" in str(exc):
                rejected = True
        assert rejected, "A new acquire must be rejected while conn_1 is still checked out"

        # 4. Release conn_1 (from generation 0).
        # It belongs to this pool but its generation is stale. It is disconnected,
        # and the retained checked-out capacity is released: current_size drops to 0.
        pool.release(conn_1)
        assert pool.current_size == 0
        assert pool.checked_out == 0

        # 5. Now that capacity has freed up, acquire conn_2 under generation 1 succeeds
        conn_2 = pool.acquire("SERVER=dummy_test_746;", lambda: {})
        assert conn_2 is not None
        assert pool.current_size == 1
        assert pool.checked_out == 1
        assert pool.generation == 1

        # 6. Release conn_2 (matches generation 1). It returns to the pool idle deque.
        pool.release(conn_2)
        assert pool.current_size == 1
        assert pool.checked_out == 0

        # 7. Next acquire reuses conn_2 from the pool
        conn_3 = pool.acquire("SERVER=dummy_test_746;", lambda: {})
        assert conn_3 is not None
        assert pool.current_size == 1
        assert pool.checked_out == 1

        pool.release(conn_3)
        assert pool.checked_out == 0
        pool.close()
        assert pool.current_size == 0
        """,
        conn_str,
    )


@pytest.mark.usefixtures("require_pool_test_hooks")
def test_pool_release_after_pool_recreation(conn_str):
    """Releasing a connection to a newly recreated pool must not corrupt the new pool's size.

    Verifies that monotonic pool IDs prevent address-reuse (ABA) corruption:
    even if pool_2 were to be allocated at the same memory address as pool_1,
    releasing conn_1 (from pool_1) to pool_2 will not match pool_2's monotonic pool ID.
    Therefore, pool_2's current_size is not erroneously decremented or corrupted (#746).
    """
    _run_in_subprocess(
        """
        from mssql_python import ddbc_bindings

        pool_1 = ddbc_bindings._TestConnectionPool(1, 600)
        pool_1.set_mock_mode(True)
        assert pool_1.pool_id > 0

        # Acquire conn_1 from pool_1
        conn_1 = pool_1.acquire("SERVER=dummy_test_746;", lambda: {})
        assert conn_1 is not None
        assert pool_1.current_size == 1
        assert pool_1.checked_out == 1

        # Create pool_2 with its own distinct monotonic pool_id
        pool_2 = ddbc_bindings._TestConnectionPool(1, 600)
        pool_2.set_mock_mode(True)
        assert pool_2.pool_id > pool_1.pool_id
        assert pool_2.current_size == 0
        assert pool_2.checked_out == 0

        # Release conn_1 into pool_2 (wrong pool ID)
        pool_2.release(conn_1)
        # pool_2 must not adopt conn_1 or decrement its size: stays 0
        assert pool_2.current_size == 0
        assert pool_2.checked_out == 0

        # pool_2 can acquire normally
        conn_2 = pool_2.acquire("SERVER=dummy_test_746;", lambda: {})
        assert conn_2 is not None
        assert pool_2.current_size == 1
        assert pool_2.checked_out == 1

        # Releasing conn_1 again to pool_2 does not corrupt pool_2's active connection
        pool_2.release(conn_1)
        assert pool_2.current_size == 1
        assert pool_2.checked_out == 1

        # Cleanly release conn_2
        pool_2.release(conn_2)
        assert pool_2.checked_out == 0
        pool_2.close()
        assert pool_2.current_size == 0
        """,
        conn_str,
    )


@pytest.mark.usefixtures("require_pool_test_hooks")
def test_pool_manager_defers_replacement_while_connection_checked_out(conn_str):
    """Across a disable/enable cycle, acquires respect capacity of checked-out connections.

    When ConnectionPoolManager::closePools() runs while a connection is checked out,
    the pool is retained in _pools, deferring replacement pool creation until the old pool
    has no live work. Subsequent acquires under the re-enabled pool manager must not
    allow exceeding max_size while the old connection remains checked out (#746).
    """
    _run_in_subprocess(
        """
        from mssql_python import ddbc_bindings

        ddbc_bindings._set_pool_manager_mock_mode(True)

        pool_key = "SERVER=dummy_test_746;test_replace"
        conn_str = "SERVER=dummy_test_746;"

        # 1. Enable pooling with max_size=2
        ddbc_bindings.enable_pooling(2, 600)

        # 2. Acquire conn_1 from pool (generation 0)
        conn_1 = ddbc_bindings.Connection(conn_str, True, {}, pool_key, lambda: {})
        assert conn_1.origin_generation == 0

        # 3. Disable pooling (invokes closePools())
        # The pool has checked_out=1, so it is retained in _pools with generation bumped to 1.
        ddbc_bindings.disable_pooling()

        # 4. Re-enable pooling with max_size=2
        ddbc_bindings.enable_pooling(2, 600)

        # 5. Acquire conn_2 from the manager while conn_1 is still checked out.
        # Replacement pool creation is deferred because conn_1 is still live.
        # conn_2 is acquired under generation 1 (1 + 1 = 2 connections active).
        conn_2 = ddbc_bindings.Connection(conn_str, True, {}, pool_key, lambda: {})
        assert conn_2.origin_generation == 1
        assert conn_2.origin_pool_id == conn_1.origin_pool_id

        # 6. Attempting to acquire a 3rd connection must fail because max_size=2 is reached!
        rejected = False
        try:
            ddbc_bindings.Connection(conn_str, True, {}, pool_key, lambda: {})
        except RuntimeError as exc:
            if "pool size limit reached" in str(exc):
                rejected = True
        assert rejected, "Must reject acquire when max_size=2 is reached across recreation!"

        # 7. Close conn_1: releases the old-generation connection and frees capacity.
        conn_1.close()

        # 8. Now acquire conn_3: capacity is freed, so acquire succeeds!
        conn_3 = ddbc_bindings.Connection(conn_str, True, {}, pool_key, lambda: {})
        assert conn_3.origin_generation == 1

        # Clean up remaining connections
        conn_2.close()
        conn_3.close()
        ddbc_bindings.close_pooling()
        """,
        conn_str,
    )


@pytest.mark.usefixtures("require_pool_test_hooks")
def test_pool_release_disconnect_keeps_in_flight_until_disconnected(conn_str):
    """Regression test for GH-746: stale/overflow release disconnect retains in-flight accounting.

    When an expired, generation-mismatched, or overflow connection is released,
    it must be transitioned from _checked_out to _in_flight during the
    unlocked conn->disconnect() call, and only decremented after disconnect finishes.
    This guarantees that concurrent callers cannot reserve a slot or open a new
    physical connection before the old physical connection has finished closing.
    """
    _run_in_subprocess(
        """
        import threading
        from mssql_python import ddbc_bindings

        pool = ddbc_bindings._TestConnectionPool(1, 600)
        pool.set_mock_mode(True)

        # 1. Acquire connection (generation 0, checked_out=1, current_size=1)
        conn = pool.acquire("SERVER=dummy_test_746;", None)
        assert conn is not None
        assert pool.current_size == 1
        assert pool.checked_out == 1
        assert pool.in_flight == 0

        # 2. Close the pool to bump the generation so releasing conn triggers a disconnect.
        # Since conn was checked out, close() keeps current_size=1, checked_out=1, in_flight=0.
        pool.close()
        assert pool.current_size == 1
        assert pool.checked_out == 1
        assert pool.in_flight == 0
        assert pool.generation == 1

        in_disconnect = threading.Event()
        release_disconnect = threading.Event()
        hook_observed = {}

        def on_disconnect():
            # At this point, release() has moved conn from _checked_out to _in_flight,
            # but has NOT yet decremented current_size.
            hook_observed["current_size"] = pool.current_size
            hook_observed["in_flight"] = pool.in_flight
            hook_observed["checked_out"] = pool.checked_out
            in_disconnect.set()
            assert release_disconnect.wait(timeout=5.0), "Timed out waiting to release disconnect"

        pool.set_on_disconnect_hook(on_disconnect)

        t_err = []
        def run_release():
            try:
                pool.release(conn)
            except Exception as exc:
                t_err.append(exc)

        t = threading.Thread(target=run_release)
        t.start()
        assert in_disconnect.wait(timeout=5.0), "Timed out waiting for disconnect hook"

        # Verify hook observed state:
        assert hook_observed["current_size"] == 1
        assert hook_observed["in_flight"] == 1
        assert hook_observed["checked_out"] == 0

        # While disconnect is in progress, any concurrent acquire is blocked from
        # allocating because max_size=1 is still fully occupied by in_flight teardown!
        rejected = False
        try:
            pool.acquire("SERVER=dummy_test_746;", None)
        except RuntimeError as exc:
            if "pool size limit reached" in str(exc):
                rejected = True
        assert rejected, "Concurrent acquire must be rejected while teardown disconnect is in-flight!"

        # Let the disconnect complete
        release_disconnect.set()
        t.join(timeout=5.0)
        assert not t_err, f"Release thread error: {t_err}"

        # Now that disconnect is finished, counters are decremented to 0
        assert pool.current_size == 0
        assert pool.in_flight == 0
        assert pool.checked_out == 0

        # Now acquire succeeds
        pool.set_on_disconnect_hook(None)
        conn_new = pool.acquire("SERVER=dummy_test_746;", None)
        assert conn_new is not None
        assert pool.current_size == 1
        assert pool.checked_out == 1
        pool.release(conn_new)
        pool.close()
        """,
        conn_str,
    )


@pytest.mark.usefixtures("require_pool_test_hooks")
def test_pool_close_disconnect_keeps_in_flight_until_disconnected(conn_str):
    """Regression test for GH-746: idle connection disconnect in close() retains in-flight accounting.

    When close() drains idle connections from the pool, they must be added to
    _in_flight and only decremented from _in_flight and _current_size after each
    physical disconnect finishes, preventing concurrent acquires from observing freed
    slots while physical sockets are still closing.
    """
    _run_in_subprocess(
        """
        import threading
        from mssql_python import ddbc_bindings

        pool = ddbc_bindings._TestConnectionPool(1, 600)
        pool.set_mock_mode(True)

        # Inject an idle candidate into the pool
        pool.inject_candidate("SERVER=dummy_test_746;", 0, True)
        assert pool.current_size == 1
        assert pool.checked_out == 0
        assert pool.in_flight == 0

        in_disconnect = threading.Event()
        release_disconnect = threading.Event()
        hook_observed = {}

        def on_disconnect():
            hook_observed["current_size"] = pool.current_size
            hook_observed["in_flight"] = pool.in_flight
            hook_observed["checked_out"] = pool.checked_out
            in_disconnect.set()
            assert release_disconnect.wait(timeout=5.0), "Timed out waiting to release disconnect"

        pool.set_on_disconnect_hook(on_disconnect)

        t_err = []
        def run_close():
            try:
                pool.close()
            except Exception as exc:
                t_err.append(exc)

        t = threading.Thread(target=run_close)
        t.start()
        assert in_disconnect.wait(timeout=5.0), "Timed out waiting for disconnect hook in close"

        # Verify hook observed state:
        assert hook_observed["current_size"] == 1
        assert hook_observed["in_flight"] == 1
        assert hook_observed["checked_out"] == 0

        # Concurrent acquire cannot exceed max_size while idle connection is disconnecting
        rejected = False
        try:
            pool.acquire("SERVER=dummy_test_746;", None)
        except RuntimeError as exc:
            if "pool size limit reached" in str(exc):
                rejected = True
        assert rejected, "Concurrent acquire must be rejected while close disconnect is in-flight!"

        # Let close complete
        release_disconnect.set()
        t.join(timeout=5.0)
        assert not t_err, f"Close thread error: {t_err}"

        # Verify clean post-close state
        assert pool.current_size == 0
        assert pool.in_flight == 0
        assert pool.checked_out == 0
        """,
        conn_str,
    )


@pytest.mark.usefixtures("require_pool_test_hooks")
def test_pool_prune_stale_disconnect_keeps_in_flight_until_disconnected(conn_str):
    """Regression test for GH-746: Phase 1 stale idle pruning retains in-flight capacity.

    When Phase 1 prunes stale idle connections past idle_timeout, they are moved to
    _in_flight and only decremented after physical disconnect in Phase 4 finishes,
    preventing concurrent callers from allocating into slots of disconnecting handles.
    """
    _run_in_subprocess(
        """
        import time
        import threading
        from mssql_python import ddbc_bindings

        # Pool with idle timeout of 0 seconds and max_size=1
        pool = ddbc_bindings._TestConnectionPool(1, 0)
        pool.set_mock_mode(True)

        pool.inject_candidate("SERVER=dummy_test_746;", 0, True)
        assert pool.current_size == 1
        assert pool.checked_out == 0
        assert pool.in_flight == 0

        # Wait for candidate to exceed idle timeout
        time.sleep(1.1)

        in_disconnect = threading.Event()
        release_disconnect = threading.Event()
        hook_observed = {}

        def on_disconnect():
            hook_observed["current_size"] = pool.current_size
            hook_observed["in_flight"] = pool.in_flight
            hook_observed["checked_out"] = pool.checked_out
            in_disconnect.set()
            assert release_disconnect.wait(timeout=5.0), "Timed out waiting to release disconnect"

        pool.set_on_disconnect_hook(on_disconnect)

        t_err = []
        t_conn = []

        def run_acquire():
            try:
                conn = pool.acquire("SERVER=dummy_test_746;", None)
                t_conn.append(conn)
            except Exception as exc:
                t_err.append(exc)

        t = threading.Thread(target=run_acquire)
        t.start()
        assert in_disconnect.wait(timeout=5.0), "Timed out waiting for disconnect hook in Phase 4"

        # Verify hook observed state:
        assert hook_observed["current_size"] == 1
        assert hook_observed["in_flight"] == 1
        assert hook_observed["checked_out"] == 0

        # Concurrent acquire cannot exceed max_size while pruned connection is disconnecting
        rejected = False
        try:
            pool.acquire("SERVER=dummy_test_746;", None)
        except RuntimeError as exc:
            if "pool size limit reached" in str(exc):
                rejected = True
        assert rejected, "Concurrent acquire must be rejected while pruned disconnect is in-flight!"

        # Let disconnect finish
        release_disconnect.set()
        t.join(timeout=5.0)
        assert not t_err, f"Acquire thread error: {t_err}"
        assert len(t_conn) == 1

        # Now newly acquired connection is checked out
        assert pool.current_size == 1
        assert pool.checked_out == 1
        assert pool.in_flight == 0

        pool.set_on_disconnect_hook(None)
        pool.release(t_conn[0])
        pool.close()
        """,
        conn_str,
    )


@pytest.mark.usefixtures("require_pool_test_hooks")
def test_pool_manager_discard_keeps_capacity_until_disconnected(conn_str):
    """Dropping a manager connection retains its slot until native teardown ends."""
    _run_in_subprocess(
        """
        import threading
        from mssql_python import ddbc_bindings

        ddbc_bindings._set_pool_manager_mock_mode(True)
        ddbc_bindings.enable_pooling(1, 600)
        key = "SERVER=dummy_test_746;discard_hook"
        holder = [ddbc_bindings.Connection(key, True, {}, key, lambda: {})]
        pool = ddbc_bindings._get_pool_for_key(key)
        entered = threading.Event()
        proceed = threading.Event()

        def on_disconnect():
            entered.set()
            assert proceed.wait(timeout=5.0)

        pool.set_on_disconnect_hook(on_disconnect)
        worker = threading.Thread(target=lambda: holder.clear())
        worker.start()
        try:
            assert entered.wait(timeout=5.0)
            assert pool.current_size == 1
            assert pool.checked_out == 0
            assert pool.in_flight == 1
            try:
                ddbc_bindings.Connection(key, True, {}, key, lambda: {})
                raise AssertionError("Discard must retain the only pool slot")
            except RuntimeError as exc:
                assert "pool size limit reached" in str(exc)
        finally:
            proceed.set()
            worker.join(timeout=5.0)
            pool.set_on_disconnect_hook(None)
        assert not worker.is_alive()
        assert pool.current_size == 0
        assert pool.checked_out == 0
        assert pool.in_flight == 0
        ddbc_bindings.close_pooling()
        """,
        conn_str,
    )


@pytest.mark.usefixtures("require_pool_test_hooks")
def test_pool_manager_retained_disconnect_hook_survives_python_shutdown(conn_str):
    """Manager-owned callbacks may outlive the Python interpreter."""
    _run_in_subprocess(
        """
        from mssql_python import ddbc_bindings

        ddbc_bindings._set_pool_manager_mock_mode(True)
        ddbc_bindings.enable_pooling(1, 600)
        key = "SERVER=dummy_test_746;shutdown_hook"
        conn = ddbc_bindings.Connection(key, True, {}, key, lambda: {})
        conn.close()
        pool = ddbc_bindings._get_pool_for_key(key)
        pool.set_on_disconnect_hook(lambda: None)
        del pool
        """,
        conn_str,
    )


@pytest.mark.usefixtures("require_pool_test_hooks")
@pytest.mark.parametrize("force_b_win", [False, True])
def test_pool_manager_serializes_same_key_replacement_while_old_pool_closing(conn_str, force_b_win):
    """Regression test for GH-746: serialize replacement-pool creation while old pool is closing.

    When ConnectionPoolManager evicts an evictable pool and begins closing it, concurrent
    acquires for the same key must wait for teardown to finish rather than creating and
    publishing a competing pool before old idle handles are disconnected.
    """
    _run_in_subprocess(
        """
        import threading
        import time
        from mssql_python import ddbc_bindings

        ddbc_bindings._set_pool_manager_mock_mode(True)

        pool_key = "SERVER=dummy_test_746;test_replace_closing"
        conn_str = "SERVER=dummy_test_746;"

        # 1. Enable pooling with max_size=1, idle_timeout=0 so idle pools become evictable
        ddbc_bindings.enable_pooling(1, 0)

        # 2. Acquire a connection from the manager and return it to make the pool idle
        conn_init = ddbc_bindings.Connection(conn_str, True, {}, pool_key, lambda: {})
        conn_init.close()

        # Sleep briefly so idle_time > 0 (idle_timeout=0) makes canEvict() return True
        time.sleep(1.05)

        # 3. Retrieve the internal pool instance for pool_key and attach a disconnect hook
        old_pool = ddbc_bindings._get_pool_for_key(pool_key)
        assert old_pool is not None

        hook_entered = threading.Event()
        proceed_disconnect = threading.Event()
        thread_b_started = threading.Event()
        thread_b_finished = threading.Event()
        thread_b_result = []

        def on_disconnect():
            hook_entered.set()
            # Wait until Thread B has launched its acquire attempt
            thread_b_started.wait(timeout=5.0)
            # Sleep a moment to ensure Thread B enters acquireConnection and waits on _manager_cv
            time.sleep(0.15)
            assert not thread_b_finished.is_set(), "Thread B must be blocked waiting on _closing_keys!"
            proceed_disconnect.wait(timeout=5.0)

        old_pool.set_on_disconnect_hook(on_disconnect)
        # Drop Python reference so it->second.use_count() == 1 allows eviction
        del old_pool

        # 4. Thread A triggers acquireConnection, detecting the evictable pool and calling close()
        thread_a_result = []
        def thread_a_worker():
            try:
                c = ddbc_bindings.Connection(conn_str, True, {}, pool_key, lambda: {})
                thread_a_result.append(c)
            except Exception as e:
                thread_a_result.append(e)

        def thread_b_worker():
            thread_b_started.set()
            try:
                c = ddbc_bindings.Connection(conn_str, True, {}, pool_key, lambda: {})
                thread_b_result.append(c)
            except Exception as e:
                thread_b_result.append(e)
            finally:
                thread_b_finished.set()

        if FORCE_B_WIN:
            import logging
            from mssql_python.logging import driver_logger, setup_logging

            class LetThreadBWin(logging.Filter):
                def filter(self, record):
                    if (threading.current_thread().name == "replacement-a"
                            and "Creating new connection pool" in record.getMessage()):
                        assert thread_b_finished.wait(timeout=5.0)
                    return True

            setup_logging(output="stdout")
            driver_logger.addFilter(LetThreadBWin())

        t_a = threading.Thread(target=thread_a_worker, name="replacement-a")
        t_a.start()

        assert hook_entered.wait(timeout=5.0), "Disconnect hook was not reached"

        # 5. Launch Thread B: tries to acquire for the same key while Thread A is closing old pool
        t_b = threading.Thread(target=thread_b_worker)
        t_b.start()

        # Let Thread A complete the disconnect and pool replacement
        proceed_disconnect.set()

        t_a.join(timeout=5.0)
        t_b.join(timeout=5.0)

        assert not t_a.is_alive() and not t_b.is_alive()
        assert len(thread_a_result) == 1 and len(thread_b_result) == 1
        results = thread_a_result + thread_b_result
        successful = [result for result in results if not isinstance(result, Exception)]
        errors = [result for result in results if isinstance(result, Exception)]
        assert len(successful) == 1 and len(errors) == 1, results
        assert isinstance(errors[0], RuntimeError) and "pool size limit reached" in str(errors[0])
        if FORCE_B_WIN:
            assert successful[0] is thread_b_result[0]

        # Either thread may take the only slot. Both must select the replacement pool.
        expected_pool_id = successful[0].origin_pool_id
        successful[0].close()
        conn_after = ddbc_bindings.Connection(conn_str, True, {}, pool_key, lambda: {})
        assert conn_after.origin_pool_id == expected_pool_id
        conn_after.close()

        ddbc_bindings.close_pooling()
        """.replace("FORCE_B_WIN", repr(force_b_win)),
        conn_str,
    )


# =============================================================================
# Native token-factory (lazy token acquisition) integration tests
# =============================================================================
#
# These white-box tests drive the native ``ddbc_bindings.Connection``
# constructor directly with a ``token_factory`` callable. The regular Python
# unit tests mock the native module, so they never execute the C++ lazy-token
# branches. Exercising them requires a live server, so these tests are guarded
# on ``conn_str`` and only run in the integration environment (where they also
# provide C++ line coverage for the token-factory paths).
#
# For a normal SQL-auth connection the credentials live in the connection
# string, so a factory that returns an empty attrs dict is sufficient to open
# a real connection while still forcing the C++ code down the ``token_factory``
# branch.


class TestNativeTokenFactory:
    """Integration tests for the native lazy token-factory path."""

    @pytest.fixture(autouse=True)
    def _drain_native_pool(self):
        """Drain the native connection pool after each test.

        These tests exercise ``ddbc_bindings.Connection`` directly with
        ``use_pool=True``, bypassing the high-level ``mssql_python.connect()``
        path that auto-enables :class:`PoolingManager`. Because pooling is never
        enabled here, the module's ``atexit`` drain (``shutdown_pooling`` in
        ``pooling.py``, guarded by ``PoolingManager._enabled``) does not run, so
        pooled connections would otherwise linger in the process-lifetime native
        pool singleton. Its C++ static destructor runs after the interpreter is
        finalized, where touching the GIL/ODBC blocks and the process hangs on
        exit. Draining here (the same call the product makes at exit) keeps the
        native pool empty so the interpreter can shut down cleanly.
        """
        from mssql_python import ddbc_bindings

        # These tests drive ``ddbc_bindings.Connection`` with ``use_pool=True``
        # directly, so the native manager must be armed to accept new pools. An
        # earlier test may have called ``pooling(enabled=False)``, which now
        # disarms the native manager (the disable-vs-connect race fix); re-arm
        # here so pooled reuse works. ``enable_pooling`` re-arms accepting
        # without re-running the one-time size/idle-timeout configuration.
        ddbc_bindings.enable_pooling(100, 600)
        yield
        ddbc_bindings.close_pooling()

    def test_pooled_factory_invoked_on_miss_and_skipped_on_reuse(self, conn_str):
        """The factory runs on a pool miss but not on a same-key pool reuse.

        Covers connection_pool.cpp (token_factory() invocation on the pool-miss
        connect path) and the pooled acquireConnection branch in connection.cpp.
        """
        if not conn_str:
            pytest.skip("Live database connection required")

        from mssql_python import ddbc_bindings

        calls = {"n": 0}

        def factory():
            calls["n"] += 1
            return {}  # SQL-auth creds are in conn_str; no attrs needed

        # Unique pool key so this test never collides with other pools.
        pool_key = conn_str + "\x00mssql_test_659_pooled"

        # First open -> pool miss -> factory materializes the (empty) attrs.
        conn1 = ddbc_bindings.Connection(conn_str, True, {}, pool_key, factory)
        assert calls["n"] == 1, "Factory should be invoked once on a pool miss"
        conn1.close()  # returns the connection to the pool under pool_key

        # Second open with the same key -> pool hit -> factory is NOT called.
        conn2 = ddbc_bindings.Connection(conn_str, True, {}, pool_key, factory)
        assert calls["n"] == 1, "Factory must be skipped on a same-key pool reuse"
        conn2.close()

    def test_non_pooled_factory_invoked(self, conn_str):
        """A non-pooled connection still honors the factory.

        Covers the non-pool token_factory branch in connection.cpp.
        """
        if not conn_str:
            pytest.skip("Live database connection required")

        from mssql_python import ddbc_bindings

        calls = {"n": 0}

        def factory():
            calls["n"] += 1
            return {}

        conn = ddbc_bindings.Connection(conn_str, False, {}, "", factory)
        assert calls["n"] == 1, "Factory should be invoked for a non-pooled connect"
        conn.close()

    def test_non_pooled_without_factory_uses_attrs_before(self, conn_str):
        """A non-pooled connection with no factory connects via attrs_before.

        Covers the non-pool ``else`` (no factory) branch in connection.cpp.
        """
        if not conn_str:
            pytest.skip("Live database connection required")

        from mssql_python import ddbc_bindings

        conn = ddbc_bindings.Connection(conn_str, False, {}, "", None)
        assert conn is not None
        conn.close()

    def test_distinct_pool_keys_do_not_share_connections(self, conn_str):
        """Different identity keys must never reuse each other's pooled connection.

        This is the cross-identity isolation guarantee: the native
        pool is keyed on the (identity-aware) pool key, so a connection opened
        under identity A's key must not be handed out to identity B. We prove it
        without real Entra tokens by counting factory invocations: a reuse skips
        the factory, a miss calls it. If B were wrongly served A's pooled
        connection, B's factory would never run.

        It also exercises the embedded-NUL separator (``\\x00``) that joins the
        connection string and the identity discriminator: both keys contain a
        NUL yet remain distinct, confirming the separator survives the
        Python ``str`` -> pybind11 ``std::u16string`` conversion and that the
        full key (not a NUL-truncated prefix) is used for pool lookup.
        """
        if not conn_str:
            pytest.skip("Live database connection required")

        from mssql_python import ddbc_bindings

        calls = {"a": 0, "b": 0}

        def factory_a():
            calls["a"] += 1
            return {}

        def factory_b():
            calls["b"] += 1
            return {}

        key_a = conn_str + "\x00identityA"
        key_b = conn_str + "\x00identityB"

        # Open + close under identity A: pool miss -> factory A runs once, then
        # the connection is returned to pool A.
        conn_a1 = ddbc_bindings.Connection(conn_str, True, {}, key_a, factory_a)
        assert calls["a"] == 1
        conn_a1.close()

        # Open under identity B (different key): must be a miss, not a reuse of
        # A's pooled connection -> factory B runs.
        conn_b1 = ddbc_bindings.Connection(conn_str, True, {}, key_b, factory_b)
        assert (
            calls["b"] == 1
        ), "distinct identity key must not reuse another identity's pooled connection"
        conn_b1.close()

        # Re-open under identity A: its own pooled connection is still there ->
        # pool hit -> factory A is NOT called again.
        conn_a2 = ddbc_bindings.Connection(conn_str, True, {}, key_a, factory_a)
        assert calls["a"] == 1, "same identity key should reuse its own pooled connection"
        conn_a2.close()

    def test_pooled_factory_accepts_tuple_return(self, conn_str):
        """The factory may return ``(attrs, expires_on)``.

        Covers the tuple-unpacking path in Connection::invokeTokenFactory and
        confirms a token whose expiry is far in the future is still reused on a
        same-key pool hit (i.e. expiry-aware checkout does not discard it).
        """
        if not conn_str:
            pytest.skip("Live database connection required")

        import time

        from mssql_python import ddbc_bindings

        calls = {"n": 0}
        far_future = int(time.time()) + 3600  # well beyond the 300s threshold

        def factory():
            calls["n"] += 1
            return {}, far_future  # (attrs, expires_on)

        pool_key = conn_str + "\x00mssql_test_tuple_return"

        conn1 = ddbc_bindings.Connection(conn_str, True, {}, pool_key, factory)
        assert calls["n"] == 1, "Factory (tuple return) should run once on a pool miss"
        conn1.close()

        conn2 = ddbc_bindings.Connection(conn_str, True, {}, pool_key, factory)
        assert calls["n"] == 1, "Non-expiring token must be reused on a same-key pool hit"
        conn2.close()

    def test_near_expiry_token_refreshed_on_checkout(self, conn_str):
        """A pooled connection with a near-expiry token is refreshed on checkout.

        Covers the expiry-aware checkout branch: when the
        factory reports an expiry within the refresh threshold, the pooled
        candidate is discarded and a fresh connection is opened, so the factory
        runs again on reuse instead of being skipped.
        """
        if not conn_str:
            pytest.skip("Live database connection required")

        import time

        from mssql_python import ddbc_bindings

        calls = {"n": 0}
        # Expiry inside the 300s refresh threshold => treated as near-expiry.
        near_expiry = int(time.time()) + 60

        def factory():
            calls["n"] += 1
            return {}, near_expiry

        pool_key = conn_str + "\x00mssql_test_651_nearexpiry"

        conn1 = ddbc_bindings.Connection(conn_str, True, {}, pool_key, factory)
        assert calls["n"] == 1, "Factory should run once on the initial pool miss"
        conn1.close()  # returned to the pool, but its token is near expiry

        # Same key, but the pooled connection's token is near expiry, so it must
        # be discarded and reopened -> factory runs a second time.
        conn2 = ddbc_bindings.Connection(conn_str, True, {}, pool_key, factory)
        assert calls["n"] == 2, "Near-expiry pooled connection must be refreshed on checkout"
        conn2.close()

    def test_near_expiry_factory_token_bytes_are_extracted(self, conn_str):
        """A refreshed factory that returns token bytes drives token extraction.

        Covers the ``extractAccessToken`` loop body in connection_pool.cpp: the
        earlier near-expiry tests hand back an empty attrs dict, so the loop that
        scans the dict for the ``SQL_COPT_SS_ACCESS_TOKEN`` (1256) entry never
        iterates. Here the refresh call returns a dict *with* that token key, so
        the C++ extracts the bytes and takes the token-rotation branch (fresh
        token != the pooled connection's empty token). The reopen with a bogus
        token against a SQL-auth server is expected to fail; we only need the
        extraction + rotation branch to execute, which it does before the reopen.
        """
        if not conn_str:
            pytest.skip("Live database connection required")

        import time

        from mssql_python import ddbc_bindings
        from mssql_python.auth import AADAuth

        # ConstantsDDBC.SQL_COPT_SS_ACCESS_TOKEN — the attr id the C++ scans for.
        SQL_COPT_SS_ACCESS_TOKEN = 1256
        calls = {"n": 0}
        near_expiry = int(time.time()) + 60  # inside the 300s refresh threshold

        def factory():
            calls["n"] += 1
            if calls["n"] == 1:
                # Initial pool miss: SQL-auth creds are in conn_str, so an empty
                # attrs dict opens a real connection (its token stays empty).
                return {}, near_expiry
            # Refresh on checkout: hand back a token so extractAccessToken()
            # iterates its loop body and pulls the bytes out.
            return {
                SQL_COPT_SS_ACCESS_TOKEN: AADAuth.get_token_struct("rotated-token")
            }, near_expiry

        pool_key = conn_str + "\x00mssql_test_token_bytes"

        conn1 = ddbc_bindings.Connection(conn_str, True, {}, pool_key, factory)
        assert calls["n"] == 1, "Factory should run once on the initial pool miss"
        conn1.close()  # returned to the pool with an empty token, near expiry

        # Same key: the pooled token is near expiry, so the factory is invoked
        # again and now returns real token bytes. The C++ extracts them, sees a
        # rotated (different) token, and reopens with it — which the SQL-auth
        # server rejects. The extraction + rotation branch has already run.
        with pytest.raises(Exception):
            ddbc_bindings.Connection(conn_str, True, {}, pool_key, factory)
        assert calls["n"] == 2, "Near-expiry checkout must re-invoke the factory"

    def test_factory_token_unknown_expiry_is_reused(self, conn_str):
        """A factory that reports no expiry (``None``/0) *and* supplies no token
        leaves the pooled connection with nothing that can expire, so the native
        checkout reuses it.

        ``isTokenNearExpiry`` fails closed on an unknown expiry only when the
        pooled connection actually holds an access token (connection.cpp). Here
        the SQL-auth creds live in the connection string and the factory returns
        empty attrs, so the pooled token is empty and there is nothing to
        refresh: the factory runs once on the miss and is skipped on the
        same-key hit. A pooled connection that *does* carry a token with an
        unknown expiry is instead refreshed on checkout (fail closed); that path
        needs a real Entra token to exercise end-to-end.
        """
        if not conn_str:
            pytest.skip("Live database connection required")

        from mssql_python import ddbc_bindings

        for expiry in (None, 0):
            calls = {"n": 0}

            def factory(_expiry=expiry):
                calls["n"] += 1
                return {}, _expiry

            pool_key = conn_str + f"\x00mssql_test_unknown_expiry_{expiry}"

            conn1 = ddbc_bindings.Connection(conn_str, True, {}, pool_key, factory)
            assert calls["n"] == 1, "Factory should run once on the initial pool miss"
            conn1.close()

            conn2 = ddbc_bindings.Connection(conn_str, True, {}, pool_key, factory)
            assert calls["n"] == 1, "No token held: unknown expiry is reused (nothing to refresh)"
            conn2.close()

    def test_factory_raises_on_near_expiry_checkout_recovers_pool(self, conn_str):
        """A factory that raises while refreshing a near-expiry pooled connection
        must not leak the reserved pool slot.

        Covers the exception path of the expiry-aware checkout: prime the pool
        with a near-expiry connection, then make the refresh factory raise on
        the next checkout. The connect fails (exception propagates), but the
        reserved slot is released under the pool mutex, so a subsequent connect
        under the same key still succeeds instead of finding the pool wedged or
        exhausted.
        """
        if not conn_str:
            pytest.skip("Live database connection required")

        import time

        from mssql_python import ddbc_bindings

        near_expiry = int(time.time()) + 60  # inside the 300s refresh threshold
        state = {"raise_on_checkout": False, "n": 0}

        def factory():
            state["n"] += 1
            if state["raise_on_checkout"]:
                raise RuntimeError("token refresh failed mid-checkout")
            return {}, near_expiry

        pool_key = conn_str + "\x00mssql_test_factory_raise_recover"

        # Prime the pool with a near-expiry pooled connection.
        conn1 = ddbc_bindings.Connection(conn_str, True, {}, pool_key, factory)
        assert state["n"] == 1
        conn1.close()

        # Next checkout is near-expiry -> factory runs to refresh, but raises.
        state["raise_on_checkout"] = True
        with pytest.raises(Exception):
            ddbc_bindings.Connection(conn_str, True, {}, pool_key, factory)

        # The reserved slot must have been released: a healthy factory can still
        # open a connection under the same key (pool is neither wedged nor full).
        state["raise_on_checkout"] = False
        conn3 = ddbc_bindings.Connection(conn_str, True, {}, pool_key, factory)
        assert conn3 is not None, "pool slot must be recovered after a factory failure"
        conn3.close()

    def test_orphaned_connection_is_disconnected_on_return(self, conn_str):
        """Returning a connection whose pool was evicted disconnects it cleanly.

        Covers the orphan branch of ``ConnectionPoolManager::returnConnection``:
        when a checked-out connection is returned but no pool is registered under
        its key (here because ``close_pooling()`` cleared the pool map while the
        connection was still out), the manager must disconnect the orphan rather
        than leak the ODBC handle.
        """
        if not conn_str:
            pytest.skip("Live database connection required")

        from mssql_python import ddbc_bindings

        def factory():
            return {}

        pool_key = conn_str + "\x00mssql_test_orphan_return"

        # Check a connection out of the pool, then drop the whole pool map while
        # it is still held. The pool under pool_key no longer exists.
        conn = ddbc_bindings.Connection(conn_str, True, {}, pool_key, factory)
        ddbc_bindings.close_pooling()

        # Returning it now finds no pool -> the orphan-disconnect path runs.
        conn.close()

    def test_disabled_manager_creates_no_pool(self, conn_str):
        """A pooled-style connect after disable_pooling() creates no pool.

        Regression test for the disable()-vs-connect() race: ``disable_pooling()``
        disarms the native manager under ``_manager_mutex`` before clearing the
        pool map, so any ``acquireConnection`` serialized after it declines
        (returns nullptr) and the connection transparently falls back to a
        non-pooled one. A connect can therefore never resurrect a pool after a
        disable. The non-pooled fallback still honors the token factory.

        Asserts the observable contract instead of an internal pool count: the
        token factory is invoked on every connect. With a live pool, a same-key
        connect after a close would reuse the idle connection and skip the
        factory; because a disabled manager creates no pool, each connect is a
        fresh non-pooled connection and the factory fires again.
        """
        if not conn_str:
            pytest.skip("Live database connection required")

        from mssql_python import ddbc_bindings

        try:
            # Arm, then disable: disarm new-pool creation and close everything.
            ddbc_bindings.enable_pooling(10, 600)
            ddbc_bindings.disable_pooling()

            calls = {"n": 0}

            def factory():
                calls["n"] += 1
                return {}

            pool_key = conn_str + "\x00mssql_test_disabled_nopool"

            # use_pool=True, but the manager is disarmed -> non-pooled fallback,
            # which still opens a real connection (the factory fires).
            conn = ddbc_bindings.Connection(conn_str, True, {}, pool_key, factory)
            assert calls["n"] == 1, "non-pooled fallback must still invoke the factory"
            conn.close()

            # If the disabled manager had wrongly created a pool, this same-key
            # connect would reuse the returned connection and skip the factory.
            # No pool exists, so it must open another fresh connection instead.
            conn2 = ddbc_bindings.Connection(conn_str, True, {}, pool_key, factory)
            assert calls["n"] == 2, (
                "a disabled manager must not pool the connection: the second "
                "same-key connect had to open a fresh non-pooled connection "
                "(the factory fired again) instead of reusing a pooled one"
            )
            conn2.close()
        finally:
            # Re-arm so sibling tests pool normally again.
            ddbc_bindings.enable_pooling(10, 600)
