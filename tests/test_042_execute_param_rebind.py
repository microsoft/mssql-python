"""
Re-executing a prepared statement keeps its parameter bindings when nothing changed.

Drivers keep their prepared handle (sp_execute) only while the parameter definitions in
the IPD are unchanged; SQL_RESET_PARAMS makes them re-prepare (sp_prepexec) on every
execute. The native execute path therefore rebinds over the previous execute's records
when every parameter definition matches and resets them otherwise. These tests cover the
cases where a stale binding could leak into the next execution: changed types and sizes,
NULLs resolved through SQLDescribeParam, changed SQL, parameter-free executes,
executemany, data-at-execution values, and failures part-way through binding. Uses the
project's fixtures from conftest.py. Isolated interposition probes also check NULL
bind elision while changing lengths and native JSON keep their original binding
paths and actual payload lengths.
"""

import datetime
import decimal
import gc
import os
from pathlib import Path
import subprocess
import sys
import textwrap
import threading
import time
import uuid
import weakref
import xml.etree.ElementTree as ET
from contextlib import contextmanager

import pytest

from conftest import is_azure_sql_connection
from mssql_python import DatabaseError, connect, ddbc_bindings
from mssql_python.constants import ConstantsDDBC as SQL


@pytest.fixture
def binding_measurement():
    if not hasattr(ddbc_bindings, "profiling"):
        pytest.skip("Binding operation counts require ENABLE_PROFILING=1")
    native = ddbc_bindings.profiling

    @contextmanager
    def measure():
        native.disable()
        native.reset()
        stats = {}
        native.enable()
        try:
            yield stats
        finally:
            native.disable()
            stats.update(native.get_stats())
            native.reset()

    yield measure
    native.disable()
    native.reset()


def _bind_calls(stats):
    assert stats["ddbc::BindParameters"]["calls"] == 1
    return stats.get("ddbc::BindParameters::SQLBindParameter_call", {}).get("calls", 0)


@pytest.mark.parametrize(
    "first,second",
    [
        ([12], [34]),
        ([32768], [32769]),
        ([2**40], [2**40 + 1]),
        ([True], [False]),
        ([1.25], [-2.5]),
        (["abc"], ["def"]),
        (["a" * 1000], ["b" * 1000]),
        (["\U0001f600x"], ["\U0001f680y"]),
        (["a\0b"], ["c\0d"]),
        ([b""], [b""]),
        ([bytearray(b"ab")], [bytearray(b"cd")]),
        ([12, "abc", 1.25, True], [34, "def", -2.5, False]),
        ([None], [None]),
        ([12, None, "abc", b"\x00a"], [34, None, "def", b"b\x00"]),
    ],
    ids=[
        "small-int",
        "int",
        "bigint",
        "bool",
        "float",
        "text",
        "long-inline-text",
        "astral",
        "embedded-null",
        "empty-binary",
        "bytearray",
        "mixed",
        "null",
        "mixed-null",
    ],
)
def test_native_binding_reuse_counts(db_connection, binding_measurement, first, second):
    with db_connection.cursor() as current:
        sql = "SELECT " + ",".join("?" for _ in first)
        with binding_measurement() as initial:
            assert tuple(current.execute(sql, first).fetchone()) == tuple(first)
        assert _bind_calls(initial) == len(first)
        for values in (second, first, second):
            with binding_measurement() as repeated:
                assert tuple(current.execute(sql, values).fetchone()) == tuple(values)
            assert _bind_calls(repeated) == 0


@pytest.mark.parametrize(
    "excluded",
    [datetime.date(2024, 1, 2), decimal.Decimal("12.34"), b"x" * 9000],
    ids=["date", "decimal", "dae"],
)
def test_native_binding_reuse_fallback_recovery(db_connection, binding_measurement, excluded):
    with db_connection.cursor() as current:
        sql = "SELECT ?,?"
        current.execute(sql, [12, "abc"]).fetchone()
        for _ in range(2):
            with binding_measurement() as fallback:
                assert tuple(current.execute(sql, [34, excluded]).fetchone()) == (34, excluded)
            assert _bind_calls(fallback) == 2
        current.execute(sql, [56, "def"]).fetchone()
        with binding_measurement() as recovered:
            assert tuple(current.execute(sql, [78, "ghi"]).fetchone()) == (78, "ghi")
        assert _bind_calls(recovered) == 0


def test_native_binding_reuse_checks_actual_utf16_length(db_connection, binding_measurement):
    with db_connection.cursor() as current:
        for value, calls in [
            ("\U0001f600", 1),
            ("\U0001f680", 0),
            ("ab", 0),
            ("\u4e2d", 1),
            ("\u6587", 0),
        ]:
            current.setinputsizes([(SQL.SQL_WVARCHAR.value, 100, 0)])
            with binding_measurement() as measured:
                assert current.execute("SELECT ?", [value]).fetchone()[0] == value
            assert _bind_calls(measured) == calls
        current.setinputsizes([(SQL.SQL_WVARCHAR.value, 200, 0)])
        with binding_measurement() as resized:
            assert current.execute("SELECT ?", ["x"]).fetchone()[0] == "x"
        assert _bind_calls(resized) == 1


def test_native_binding_reuse_invalidates_on_codec_change(db_connection, binding_measurement):
    try:
        with db_connection.cursor() as current:
            for encoding, text, calls in [
                ("utf-8", "abc", 1),
                ("utf-8", "def", 0),
                ("ascii", "ghi", 1),
                ("ascii", "jkl", 0),
            ]:
                with pytest.warns(UserWarning, match="UTF-16LE.*SQL_C_WCHAR"):
                    db_connection.setencoding(encoding, ctype=1)
                # The normalized C type is the actual SQL_C_CHAR value, not
                # the historical Python SQL_C_CHAR alias for SQL_C_WCHAR.
                current._inputsizes = [(SQL.SQL_VARCHAR.value, 1, 100, 0)]
                with binding_measurement() as measured:
                    assert current.execute("SELECT ?", [text]).fetchone()[0] == text
                assert _bind_calls(measured) == calls
    finally:
        db_connection.setencoding()


def test_native_binding_reuse_conversion_failure(db_connection, binding_measurement):
    with db_connection.cursor() as current:
        sql = "SELECT ?,?,?"
        sizes = [
            (SQL.SQL_VARCHAR.value, 20, 0),
            (SQL.SQL_INTEGER.value, 10, 0),
            (SQL.SQL_SMALLINT.value, 5, 0),
        ]
        current.setinputsizes(sizes)
        assert tuple(current.execute(sql, [None, 12, 13]).fetchone()) == (None, 12, 13)
        current.setinputsizes(sizes)
        with binding_measurement() as cached:
            assert tuple(current.execute(sql, [None, 14, 15]).fetchone()) == (None, 14, 15)
        assert _bind_calls(cached) == 0
        current.setinputsizes(sizes)
        with pytest.raises((RuntimeError, OverflowError, DatabaseError)):
            current.execute(sql, [None, 16, 2**40])
        current.setinputsizes(sizes)
        with binding_measurement() as recovered:
            assert tuple(current.execute(sql, [None, 17, 18]).fetchone()) == (None, 17, 18)
        assert _bind_calls(recovered) == 3
        current.setinputsizes(sizes)
        with binding_measurement() as reused:
            assert tuple(current.execute(sql, [None, 19, 20]).fetchone()) == (None, 19, 20)
        assert _bind_calls(reused) == 0


def test_native_binding_reuse_owns_no_python_values(db_connection, binding_measurement):
    class Text(str):
        pass

    with db_connection.cursor() as current:
        for index, value in enumerate(("abc", "def")):
            text = Text(value)
            reference = weakref.ref(text)
            with binding_measurement() as measured:
                current.execute("SELECT ?", [text])
            del text
            gc.collect()
            assert reference() is None
            assert current.fetchone()[0] == value
            assert _bind_calls(measured) == (1 if index == 0 else 0)


@pytest.mark.parametrize("count", [100, 1000, 2000])
def test_native_binding_reuse_high_parameter_counts(db_connection, binding_measurement, count):
    sql = "SELECT SUM(v) FROM (VALUES " + ",".join("(?)" for _ in range(count)) + ") AS p(v)"
    with db_connection.cursor() as current:
        assert current.execute(sql, [100000] * count).fetchone()[0] == 100000 * count
        with binding_measurement() as measured:
            assert current.execute(sql, [100001] * count).fetchone()[0] == 100001 * count
        assert _bind_calls(measured) == 0


@pytest.mark.parametrize("count", [100, 2000])
def test_native_binding_reuse_null_heavy_counts(db_connection, binding_measurement, count):
    sql = "SELECT SUM(v) FROM (VALUES " + ",".join("(?)" for _ in range(count)) + ") AS p(v)"
    with db_connection.cursor() as current:
        for value in (100000, 100001, 100002):
            params = [value if index % 5 == 0 else None for index in range(count)]
            current.setinputsizes([(SQL.SQL_INTEGER.value, 10, 0)] * count)
            with binding_measurement() as measured:
                assert current.execute(sql, params).fetchone()[0] == value * (count // 5)
            assert _bind_calls(measured) == (count if value == 100000 else 0)


def test_native_binding_reuse_is_statement_local(db_connection, binding_measurement):
    with db_connection.cursor() as first, db_connection.cursor() as second:
        first.execute("SELECT ?", [12]).fetchone()
        second.execute("SELECT ?", [34]).fetchone()
        for current, value in [(first, 56), (second, 78)]:
            with binding_measurement() as measured:
                assert current.execute("SELECT ?", [value]).fetchone()[0] == value
            assert _bind_calls(measured) == 0
        first.execute("SELECT 1").fetchone()
        with binding_measurement() as invalidated:
            assert first.execute("SELECT ?", [90]).fetchone()[0] == 90
        assert _bind_calls(invalidated) == 1
        with binding_measurement() as unaffected:
            assert second.execute("SELECT ?", [91]).fetchone()[0] == 91
        assert _bind_calls(unaffected) == 0


def test_native_binding_reuse_rebinds_only_changed_address(db_connection, binding_measurement):
    sizes = [(SQL.SQL_INTEGER.value, 10, 0), (SQL.SQL_WVARCHAR.value, 100, 0)]
    with db_connection.cursor() as current:
        for values, calls in [([12, "abc"], 2), ([34, "longer"], 1), ([56, "latest"], 0)]:
            current.setinputsizes(sizes)
            with binding_measurement() as measured:
                assert tuple(current.execute("SELECT ?,?", values).fetchone()) == tuple(values)
            assert _bind_calls(measured) == calls


def test_native_binding_reuse_after_public_catalog(db_connection, binding_measurement):
    with db_connection.cursor() as current:
        current.execute("SELECT ?", [12]).fetchone()
        current.execute("SELECT ?", [34]).fetchone()
        current.tables(table="__mssql_python_no_matching_binding_probe__").fetchall()
        with binding_measurement() as invalidated:
            assert current.execute("SELECT ?", [56]).fetchone()[0] == 56
        assert _bind_calls(invalidated) == 1


@pytest.mark.parametrize("declared_size", [8000, 8001])
def test_native_binding_reuse_declared_binary_limit(
    db_connection, binding_measurement, declared_size
):
    with db_connection.cursor() as current:
        for index, value in enumerate((b"ab", b"cd", b"ef")):
            current.setinputsizes([(SQL.SQL_LONGVARBINARY.value, declared_size, 0)])
            with binding_measurement() as measured:
                assert current.execute("SELECT ?", [value]).fetchone()[0] == value
            assert _bind_calls(measured) == (1 if index == 0 or declared_size > 8000 else 0)


@pytest.mark.parametrize(
    "sql_type,cast_type",
    [(SQL.SQL_VARBINARY.value, "VARBINARY(MAX)"), (SQL.SQL_VARCHAR.value, "VARCHAR(MAX)")],
    ids=["binary", "narrow-text"],
)
def test_native_binding_reuse_fixed_binary_lengths(
    db_connection, binding_measurement, sql_type, cast_type
):
    with db_connection.cursor() as current:
        sql = f"SELECT ?, CAST(? AS {cast_type})"
        for index, (value, calls) in enumerate([(b"", 2), (b"longer", 1), (b"x", 1), (b"y", 0)]):
            current.setinputsizes([(SQL.SQL_INTEGER.value, 10, 0), (sql_type, 100, 0)])
            with binding_measurement() as measured:
                row = current.execute(sql, [12 + index, value]).fetchone()
                expected = value if sql_type == SQL.SQL_VARBINARY.value else value.decode("ascii")
                assert tuple(row) == (12 + index, expected)
            assert _bind_calls(measured) == calls


@pytest.mark.parametrize("kind", ["binary", "astral-text"])
def test_native_binding_reuse_exact_dae_boundary(db_connection, binding_measurement, kind):
    if kind == "binary":
        values = [b"a" * 8000, b"b" * 8000, b"c" * 8001, b"d" * 8000, b"e" * 8000]
    else:
        values = [
            "\U0001f600" * 2000,
            "\U0001f680" * 2000,
            "\U0001f600" * 2000 + "x",
            "\U0001f600" * 2000,
            "\U0001f680" * 2000,
        ]
    with db_connection.cursor() as current:
        for value, calls in zip(values, [1, 0, 1, 1, 0]):
            with binding_measurement() as measured:
                assert current.execute("SELECT ?", [value]).fetchone()[0] == value
            assert _bind_calls(measured) == calls


def test_native_binding_reuse_formats_decimal_each_time(db_connection, binding_measurement):
    formatted = []

    class TrackedDecimal(decimal.Decimal):
        def __format__(self, spec):
            formatted.append((str(self), spec))
            return super().__format__(spec)

    with db_connection.cursor() as current:
        for text, precision, scale, calls in [
            ("12.34", 10, 2, 1),
            ("56.78", 10, 2, 0),
            ("90.12", 12, 2, 1),
            ("34.56", 12, 3, 1),
            ("78.90", 12, 3, 0),
        ]:
            current.setinputsizes([(SQL.SQL_DECIMAL.value, precision, scale)])
            before = len(formatted)
            with binding_measurement() as measured:
                result = current.execute("SELECT ?", [TrackedDecimal(text)]).fetchone()[0]
                assert result == decimal.Decimal(text)
            assert len(formatted) == before + 1
            assert formatted[-1] == (text, "f")
            assert _bind_calls(measured) == calls


def test_native_binding_reuse_normalizes_time_each_time(db_connection, binding_measurement):
    normalized = []

    class TrackedTime(datetime.time):
        def isoformat(self, *args, **kwargs):
            result = super().isoformat(*args, **kwargs)
            normalized.append(result)
            return result

    with db_connection.cursor() as current:
        for value, calls in [
            (TrackedTime(1, 2, 3, 123456), 1),
            (TrackedTime(4, 5, 6, 654321), 0),
            (TrackedTime(7, 8, 9), 0),
            (TrackedTime(10, 11, 12), 0),
        ]:
            current.setinputsizes([(SQL.SQL_VARCHAR.value, 32, 0)])
            before = len(normalized)
            with binding_measurement() as measured:
                result = current.execute("SELECT ?", [value]).fetchone()[0]
                assert result == datetime.time.isoformat(value, timespec="microseconds")
            assert normalized[before:] == [result]
            assert _bind_calls(measured) == calls


def _run_binding_subprocess(conn_str, script, *args):
    if not hasattr(ddbc_bindings.module, "_arrow_test_pointer_addresses"):
        if os.getenv("MSSQL_ARROW_TEST_INTERPOSITION", "").upper() in ("1", "ON"):
            pytest.fail("Requested native binding interposition is unavailable")
        pytest.skip("Requires a test-interposition build")
    env = os.environ.copy()
    env["DB_CONNECTION_STRING"] = str(conn_str)
    result = subprocess.run(
        [sys.executable, "-c", textwrap.dedent(script), *args],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    if result.returncode == 77:  # The script lacks a server permission it needs.
        pytest.skip(result.stderr.strip() or "Subprocess requested skip")
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize("cleanup", ["reset", "failed-reset", "failed-reset-allocation"])
@pytest.mark.parametrize("uuid_object", [False, True], ids=["raw-bytes", "uuid-subclass"])
def test_native_guid_array_partial_binding_lifetime(conn_str, cleanup, uuid_object):
    if not hasattr(ddbc_bindings.module, "_test_binding_retention_allocation_failure"):
        if os.getenv("MSSQL_ARROW_TEST_INTERPOSITION", "").upper() in ("1", "ON"):
            pytest.fail("Requested native retention allocation control is unavailable")
        pytest.skip("Requires the retention allocation test control")
    _run_binding_subprocess(
        conn_str,
        """
        import ctypes as ct
        import gc
        import os
        import sys
        import uuid
        import pytest
        from mssql_python import connect, ddbc_bindings as ddbc, ProgrammingError, pooling

        cleanup, uuid_object = sys.argv[1], sys.argv[2] == "True"
        fail_reset = cleanup != "reset"
        fail_allocation = cleanup == "failed-reset-allocation"
        class MalformedUUID(uuid.UUID):
            @property
            def bytes_le(self):
                return b"x" * 15

        pooling(enabled=False)
        callback = ct.WINFUNCTYPE if os.name == "nt" else ct.CFUNCTYPE
        bind_type = callback(
            ct.c_short, ct.c_void_p, ct.c_ushort, ct.c_short, ct.c_short,
            ct.c_short, ct.c_size_t, ct.c_short, ct.c_void_p, ct.c_ssize_t,
            ct.POINTER(ct.c_ssize_t),
        )
        reset_type = callback(ct.c_short, ct.c_void_p, ct.c_ushort)
        execute_type = callback(ct.c_short, ct.c_void_p)
        with connect(os.environ["DB_CONNECTION_STRING"]) as connection:
            pointers = {
                name: ct.c_void_p.from_address(ddbc.module._arrow_test_pointer_addresses[name])
                for name in ("SQLBindParameter_ptr", "SQLFreeStmt_ptr", "SQLExecute_ptr")
            }
            originals = {name: pointer.value for name, pointer in pointers.items()}
            real_bind = bind_type(originals["SQLBindParameter_ptr"])
            real_reset = reset_type(originals["SQLFreeStmt_ptr"])
            real_execute = execute_type(originals["SQLExecute_ptr"])
            owners, snapshots, resets, executions = [], [], [], []
            inject = False
            data_address = indicator_address = None

            def snapshot():
                if owners and all(owner() for owner in owners):
                    snapshots.append((
                        tuple((ct.c_int * 2).from_address(data_address)),
                        tuple((ct.c_ssize_t * 2).from_address(indicator_address)),
                    ))

            @bind_type
            def bind(stmt, ordinal, direction, ctype, sqltype, size, scale, data, length, indicator):
                global data_address, indicator_address
                rc = real_bind(
                    stmt, ordinal, direction, ctype, sqltype, size, scale, data, length, indicator
                )
                if inject and ordinal == 1 and rc in (0, 1):
                    data_address = data
                    indicator_address = ct.addressof(indicator.contents)
                    owners.extend(ddbc.module._test_bound_binding_storage(statement))
                return rc

            @reset_type
            def reset(stmt, option):
                if inject and option == 3 and owners:  # SQL_RESET_PARAMS
                    resets.append(stmt)
                    snapshot()
                    if fail_reset:
                        if fail_allocation:
                            ddbc.module._test_binding_retention_allocation_failure(True)
                        return -1
                return real_reset(stmt, option)

            @execute_type
            def execute(stmt):
                executions.append(stmt)
                return real_execute(stmt)

            int_info = ddbc.ParamInfo()
            int_info.paramCType = int_info.paramSQLType = 4
            int_info.inputOutputType = 1
            int_info.columnSize = 10
            guid_info = ddbc.ParamInfo()
            guid_info.paramCType = guid_info.paramSQLType = -11
            guid_info.inputOutputType = 1
            guid_info.columnSize = 36
            identifier = uuid.UUID("12345678-9abc-def0-1234-56789abcdef0")
            query = "INSERT INTO #guid_binding_lifetime VALUES (?, ?)"
            try:
                for name, function in (
                    ("SQLBindParameter_ptr", bind), ("SQLFreeStmt_ptr", reset),
                    ("SQLExecute_ptr", execute),
                ):
                    pointers[name].value = ct.cast(function, ct.c_void_p).value
                with connection.cursor() as current:
                    current.execute(
                        "CREATE TABLE #guid_binding_lifetime (id INT, value UNIQUEIDENTIFIER)"
                    )
                    statement = current.hstmt
                    bad = MalformedUUID(int=0) if uuid_object else b"x" * 15
                    executions.clear()
                    inject = True
                    with pytest.raises(RuntimeError, match="exactly 16 bytes"):
                        ddbc.SQLExecuteMany(
                            statement, query, [[12, 34], [identifier, bad]],
                            [int_info, guid_info], 2, {},
                        )
                    inject = False
                    failures = ddbc.module._test_binding_retention_allocation_failure(False)
                    assert failures == int(fail_allocation)
                    gc.collect()
                    assert len(owners) == 2, "Earlier array must be owned before SQLBindParameter"
                    assert len(resets) == 1, "The failed bind must attempt parameter reset"
                    assert snapshots == [((12, 34), (0, 0))]
                    assert executions == [], "Binding failure must not execute a partial batch"
                    if fail_reset:
                        assert all(owner() for owner in owners)
                        snapshot()
                        assert snapshots[-1] == ((12, 34), (0, 0))
                        retained = ddbc.module._test_retained_binding_storage(statement)
                        assert retained(), "Failed reset must retain native storage"
                        with pytest.raises(ProgrammingError, match="failed binding cleanup"):
                            ddbc.SQLExecuteMany(
                                statement, query, [[56], [identifier]],
                                [int_info, guid_info], 1, {},
                            )
                        statement._free_checked()
                        assert not retained()
                        assert all(not owner() for owner in owners)
                    else:
                        assert all(not owner() for owner in owners)
                        assert ddbc.SQLExecuteMany(
                            statement, query, [[56], [identifier]],
                            [int_info, guid_info], 1, {},
                        ) in (0, 1)
                        previous = ddbc.module._test_bound_binding_storage(statement)
                        assert len(previous) == 4 and all(owner() for owner in previous)
                        assert ddbc.SQLExecuteMany(
                            statement, query, [[78], [identifier]],
                            [int_info, guid_info], 1, {},
                        ) in (0, 1)
                        assert all(not owner() for owner in previous)
                        assert len(ddbc.module._test_bound_binding_storage(statement)) == 4
                    with connection.cursor() as check:
                        check.execute("SELECT id, value FROM #guid_binding_lifetime ORDER BY id")
                        expected = [] if fail_reset else [(56, identifier), (78, identifier)]
                        assert [tuple(row) for row in check.fetchall()] == expected
                        check.execute("SELECT 42")
                        assert tuple(check.fetchone()) == (42,)
            finally:
                inject = False
                ddbc.module._test_binding_retention_allocation_failure(False)
                for name, value in originals.items():
                    pointers[name].value = value
        """,
        cleanup,
        str(uuid_object),
    )


@pytest.mark.parametrize("failure", ["later-bind", "paramset-size", "pre-bind-reset"])
@pytest.mark.parametrize(
    "cleanup", ["reuse", "failed-free-disconnect", "failed-free-allocation-retry"]
)
def test_native_array_return_failure_retains_bindings_and_diagnostics(conn_str, failure, cleanup):
    if cleanup == "failed-free-allocation-retry" and not hasattr(
        ddbc_bindings.module, "_test_binding_retention_allocation_failure"
    ):
        if os.getenv("MSSQL_ARROW_TEST_INTERPOSITION", "").upper() in ("1", "ON"):
            pytest.fail("Requested native retention allocation control is unavailable")
        pytest.skip("Requires the retention allocation test control")
    _run_binding_subprocess(
        conn_str,
        """
        import ctypes as ct
        import gc
        import os
        import sys
        import uuid
        import pytest
        from mssql_python import connect, ddbc_bindings as ddbc, pooling, DatabaseError

        failure, cleanup = sys.argv[1:3]
        failed_free = cleanup != "reuse"
        fail_allocation = cleanup == "failed-free-allocation-retry"
        callback = ct.WINFUNCTYPE if os.name == "nt" else ct.CFUNCTYPE
        bind_type = callback(
            ct.c_short, ct.c_void_p, ct.c_ushort, ct.c_short, ct.c_short,
            ct.c_short, ct.c_size_t, ct.c_short, ct.c_void_p, ct.c_ssize_t,
            ct.POINTER(ct.c_ssize_t),
        )
        attr_type = callback(ct.c_short, ct.c_void_p, ct.c_int, ct.c_void_p, ct.c_int)
        reset_type = callback(ct.c_short, ct.c_void_p, ct.c_ushort)
        free_type = callback(ct.c_short, ct.c_short, ct.c_void_p)
        execute_type = callback(ct.c_short, ct.c_void_p)
        diag_type = callback(
            ct.c_short, ct.c_short, ct.c_void_p, ct.c_short,
            ct.POINTER(ct.c_uint16), ct.POINTER(ct.c_int), ct.POINTER(ct.c_uint16),
            ct.c_short, ct.POINTER(ct.c_short),
        )
        pooling(enabled=False)
        with connect(os.environ["DB_CONNECTION_STRING"]) as connection:
            pointers = {
                name: ct.c_void_p.from_address(ddbc.module._arrow_test_pointer_addresses[name])
                for name in (
                    "SQLBindParameter_ptr", "SQLSetStmtAttr_ptr", "SQLFreeStmt_ptr",
                    "SQLExecute_ptr", "SQLGetDiagRec_ptr",
                    "SQLFreeHandle_ptr",
                )
            }
            originals = {name: pointer.value for name, pointer in pointers.items()}
            real_bind = bind_type(originals["SQLBindParameter_ptr"])
            real_attr = attr_type(originals["SQLSetStmtAttr_ptr"])
            real_reset = reset_type(originals["SQLFreeStmt_ptr"])
            real_execute = execute_type(originals["SQLExecute_ptr"])
            real_free = free_type(originals["SQLFreeHandle_ptr"])
            real_diag = diag_type(originals["SQLGetDiagRec_ptr"])
            binds, resets, executions, faults = [], [], [], []
            inject = False
            fail_statement_free = False
            failed_handle = None
            faults_handle = None
            failed_frees = []
            data_address = indicator_address = None
            message = "injected native array " + failure

            @bind_type
            def bind(stmt, ordinal, direction, ctype, sqltype, size, scale, data, length, indicator):
                global data_address, indicator_address
                binds.append(ordinal)
                if inject and failure == "later-bind" and ordinal == 2:
                    faults.append(failure)
                    return -1
                rc = real_bind(
                    stmt, ordinal, direction, ctype, sqltype, size, scale, data, length, indicator
                )
                if ordinal == 1 and rc in (0, 1):
                    data_address = data
                    indicator_address = ct.addressof(indicator.contents)
                return rc

            @attr_type
            def attr(stmt, attribute, value, length):
                if inject and failure == "paramset-size" and attribute == 22:
                    faults.append(failure)
                    return -1
                return real_attr(stmt, attribute, value, length)

            @reset_type
            def reset(stmt, option):
                if option == 3:
                    resets.append(stmt)
                    if inject and failure == "pre-bind-reset":
                        faults.append(failure)
                        return -1
                return real_reset(stmt, option)

            @execute_type
            def execute(stmt):
                executions.append(stmt)
                return real_execute(stmt)

            @free_type
            def free(kind, handle):
                if fail_statement_free and kind == 3 and handle == failed_handle:
                    failed_frees.append(handle)
                    return -1
                return real_free(kind, handle)

            @diag_type
            def diagnostic(kind, handle, record, state, number, text, capacity, length):
                global faults_handle
                free_error = fail_statement_free and kind == 3 and handle == failed_handle
                if not free_error and not (inject and faults):
                    return real_diag(kind, handle, record, state, number, text, capacity, length)
                faults_handle = handle
                if record != 1:
                    return 100
                error_message = "injected native statement free failure" if free_error else message
                for index, char in enumerate("HY000\\0"):
                    state[index] = ord(char)
                for index, char in enumerate(error_message + "\\0"):
                    text[index] = ord(char)
                number[0] = 762 if free_error else 761
                length[0] = len(error_message)
                return 0

            int_info = ddbc.ParamInfo()
            int_info.paramCType = int_info.paramSQLType = 4
            int_info.inputOutputType = 1
            int_info.columnSize = 10
            guid_info = ddbc.ParamInfo()
            guid_info.paramCType = guid_info.paramSQLType = -11
            guid_info.inputOutputType = 1
            guid_info.columnSize = 36
            identifier = uuid.UUID("12345678-9abc-def0-1234-56789abcdef0")
            query = "INSERT INTO #array_return_failure VALUES (?, ?)"
            try:
                for name, function in (
                    ("SQLBindParameter_ptr", bind), ("SQLSetStmtAttr_ptr", attr),
                    ("SQLFreeStmt_ptr", reset), ("SQLExecute_ptr", execute),
                    ("SQLGetDiagRec_ptr", diagnostic),
                    ("SQLFreeHandle_ptr", free),
                ):
                    pointers[name].value = ct.cast(function, ct.c_void_p).value
                with connection.cursor() as current:
                    current.execute("CREATE TABLE #array_return_failure (id INT, value UNIQUEIDENTIFIER)")
                    statement = current.hstmt
                    if failure == "pre-bind-reset":
                        assert ddbc.SQLExecuteMany(
                            statement, query, [[11], [identifier]], [int_info, guid_info], 1, {}
                        ) in (0, 1)
                    binds.clear()
                    resets.clear()
                    executions.clear()
                    inject = True
                    rc = ddbc.SQLExecuteMany(
                        statement, query, [[22], [identifier]], [int_info, guid_info], 1, {}
                    )
                    assert rc == -1
                    assert faults == [failure]
                    error = ddbc.DDBCSQLCheckError(3, statement, rc)
                    assert error.sqlState == "HY000"
                    assert message in error.ddbcErrorMsg
                    assert error.nativeError == 761
                    owners = ddbc.module._test_bound_binding_storage(statement)
                    assert len(owners) == 4 and all(owner() for owner in owners)
                    assert ct.c_int.from_address(data_address).value == (
                        11 if failure == "pre-bind-reset" else 22
                    )
                    assert ct.c_ssize_t.from_address(indicator_address).value == 0
                    assert executions == []
                    assert binds == ([] if failure == "pre-bind-reset" else [1, 2])
                    assert len(resets) == int(failure == "pre-bind-reset")
                    inject = False
                    if failed_free:
                        failed_handle = faults_handle
                        fail_statement_free = True
                        if fail_allocation:
                            ddbc.module._test_binding_retention_allocation_failure(True)
                            with pytest.raises(DatabaseError) as free_error:
                                statement._free_checked()
                            assert free_error.value.sqlstate == "HY000"
                            assert "injected native statement free failure" in str(free_error.value)
                            failures = ddbc.module._test_binding_retention_allocation_failure(False)
                            assert failures == 1
                            assert len(failed_frees) == 1
                            assert all(owner() for owner in owners)
                            retained = ddbc.module._test_retained_binding_storage(statement)
                            assert retained(), "Failed registration must retain native storage"
                            assert ct.c_int.from_address(data_address).value == (
                                11 if failure == "pre-bind-reset" else 22
                            )
                            assert ct.c_ssize_t.from_address(indicator_address).value == 0
                            fail_statement_free = False
                            statement._free_checked()
                            assert not retained(), "Successful retry must release retained arrays"
                            assert all(not owner() for owner in owners)
                        else:
                            current.close()
                            del statement
                    else:
                        assert ddbc.SQLExecuteMany(
                            statement, query, [[33], [identifier]], [int_info, guid_info], 1, {}
                        ) in (0, 1)
                        assert all(not owner() for owner in owners)
                        current.execute("SELECT id, value FROM #array_return_failure ORDER BY id")
                        expected = [(11, identifier)] if failure == "pre-bind-reset" else []
                        assert [tuple(row) for row in current.fetchall()] == expected + [(33, identifier)]
                if failed_free and not fail_allocation:
                    del current
                    gc.collect()
                    assert len(failed_frees) >= 2, "Close and wrapper destruction must fail"
                    assert all(owner() for owner in owners), "Native free failure released arrays"
                    assert ct.c_int.from_address(data_address).value == (
                        11 if failure == "pre-bind-reset" else 22
                    )
                    assert ct.c_ssize_t.from_address(indicator_address).value == 0
                    connection.close()
                    gc.collect()
                    assert all(not owner() for owner in owners), "Disconnect retained arrays"
            finally:
                inject = False
                if fail_allocation:
                    ddbc.module._test_binding_retention_allocation_failure(False)
                for name, value in originals.items():
                    pointers[name].value = value
        """,
        failure,
        cleanup,
    )


@pytest.mark.parametrize(
    "action",
    [
        "execute",
        "native-execute",
        "execdirect",
        "executemany",
        "callproc",
        "reset",
        "close",
        "free",
        "free-unchecked",
    ],
)
@pytest.mark.parametrize("propagate", [False, True], ids=["caught", "propagated"])
def test_native_guid_array_rejects_statement_reentry(conn_str, action, propagate):
    _run_binding_subprocess(
        conn_str,
        """
        import ctypes as ct
        import os
        import sys
        import uuid
        import pytest
        from mssql_python import connect, ddbc_bindings as ddbc, pooling, ProgrammingError

        action, propagate = sys.argv[1], sys.argv[2] == "True"
        identifier = uuid.UUID("12345678-9abc-def0-1234-56789abcdef0")
        int_info = ddbc.ParamInfo()
        int_info.paramCType = int_info.paramSQLType = 4
        int_info.inputOutputType = 1
        int_info.columnSize = 10
        guid_info = ddbc.ParamInfo()
        guid_info.paramCType = guid_info.paramSQLType = -11
        guid_info.inputOutputType = 1
        guid_info.columnSize = 36
        query = "INSERT INTO #guid_reentry VALUES (?, ?)"
        message = "parameter array binding in progress"
        owners, executions = [], []
        callback = ct.WINFUNCTYPE if os.name == "nt" else ct.CFUNCTYPE
        execute_type = callback(ct.c_short, ct.c_void_p)

        class ReentrantUUID(uuid.UUID):
            @property
            def bytes_le(self):
                owners.extend(ddbc.module._test_bound_binding_storage(statement))
                assert len(owners) == 4 and all(owner() for owner in owners)
                with pytest.raises(ProgrammingError, match=message) as rejected:
                    if action == "execute":
                        current.execute("SELECT ?", [99])
                    elif action == "native-execute":
                        ddbc.DDBCSQLExecute(statement, "SELECT ?", [99], None, [False], True, {})
                    elif action == "execdirect":
                        ddbc.DDBCSQLExecDirect(statement, "SELECT 99")
                    elif action == "executemany":
                        ddbc.SQLExecuteMany(statement, query, [[99], [identifier]],
                                            [int_info, guid_info], 1, {})
                    elif action == "callproc":
                        ddbc.module.DDBCCallProc(
                            statement, "SELECT ?", [99], {}, [], "utf-16le", "utf-16le", -8
                        )
                    elif action == "reset":
                        ddbc.DDBCSQLResetStmt(statement)
                    elif action == "close":
                        statement._close_cursor()
                    elif action == "free-unchecked":
                        statement.free()
                    else:
                        statement._free_checked()
                assert all(owner() for owner in owners), "Reentry released in-progress arrays"
                assert not executions, "Rejected reentry executed a statement"
                if propagate:
                    raise rejected.value
                return identifier.bytes_le

        pooling(enabled=False)
        with connect(os.environ["DB_CONNECTION_STRING"]) as connection:
            with connection.cursor() as current:
                current.execute("CREATE TABLE #guid_reentry (id INT, value UNIQUEIDENTIFIER)")
                statement = current.hstmt
                pointer = ct.c_void_p.from_address(
                    ddbc.module._arrow_test_pointer_addresses["SQLExecute_ptr"]
                )
                original = pointer.value
                real_execute = execute_type(original)

                @execute_type
                def execute(stmt):
                    executions.append(stmt)
                    return real_execute(stmt)

                def execute_array():
                    return ddbc.SQLExecuteMany(
                        statement, query, [[12, 34], [identifier, ReentrantUUID(int=0)]],
                        [int_info, guid_info], 2, {},
                    )

                try:
                    pointer.value = ct.cast(execute, ct.c_void_p).value
                    if propagate:
                        with pytest.raises(ProgrammingError, match=message):
                            execute_array()
                        assert not executions
                        assert all(not owner() for owner in owners)
                    else:
                        assert execute_array() in (0, 1)
                        assert len(executions) == 1
                        assert all(owner() for owner in owners)
                finally:
                    pointer.value = original
                with connection.cursor() as check:
                    check.execute("SELECT id, value FROM #guid_reentry ORDER BY id")
                    expected = [] if propagate else [(12, identifier), (34, identifier)]
                    assert [tuple(row) for row in check.fetchall()] == expected
                assert ddbc.SQLExecuteMany(
                    statement, query, [[56], [identifier]], [int_info, guid_info], 1, {}
                ) in (0, 1)
                assert all(not owner() for owner in owners), "Reuse retained old arrays"
                current.execute("SELECT id FROM #guid_reentry ORDER BY id")
                assert [row[0] for row in current.fetchall()] == (
                    [56] if propagate else [12, 34, 56]
                )
        """,
        action,
        str(propagate),
    )


@pytest.mark.parametrize("mode", ["unpooled", "pooled", "pooled-disconnect-failure"])
def test_native_guid_array_connection_close_reentry(conn_str, mode):
    _run_binding_subprocess(
        conn_str,
        """
        import ctypes as ct
        import os
        import sys
        import uuid
        import pytest
        from mssql_python import connect, ddbc_bindings as ddbc, pooling, ProgrammingError
        from mssql_python import DatabaseError

        mode = sys.argv[1]
        fail_disconnect = mode == "pooled-disconnect-failure"
        pooling(enabled=mode != "unpooled")
        callback = ct.WINFUNCTYPE if os.name == "nt" else ct.CFUNCTYPE
        handle_type = callback(ct.c_short, ct.c_void_p)
        disconnects, executions = [], []

        @handle_type
        def disconnect(dbc):
            disconnects.append(dbc)
            return -1  # SQL_ERROR

        @handle_type
        def execute(stmt):
            executions.append(stmt)
            return real_execute(stmt)

        identifier = uuid.UUID("12345678-9abc-def0-1234-56789abcdef0")
        int_info = ddbc.ParamInfo()
        int_info.paramCType = int_info.paramSQLType = 4
        int_info.inputOutputType = 1
        int_info.columnSize = 10
        guid_info = ddbc.ParamInfo()
        guid_info.paramCType = guid_info.paramSQLType = -11
        guid_info.inputOutputType = 1
        guid_info.columnSize = 36
        owners = []

        def physical_connection_id(connection):
            with connection.cursor() as probe:
                try:
                    probe.execute(
                        "SELECT connection_id FROM sys.dm_exec_connections "
                        "WHERE session_id = @@SPID"
                    )
                except DatabaseError as exc:
                    # Requires VIEW SERVER STATE (VIEW SERVER PERFORMANCE STATE on 2022+).
                    if "permission" not in str(exc).lower():
                        raise
                    sys.stderr.write("requires VIEW SERVER STATE to read sys.dm_exec_connections")
                    sys.exit(77)
                return probe.fetchone()[0]

        class ClosingUUID(uuid.UUID):
            @property
            def bytes_le(self):
                owners.extend(ddbc.module._test_bound_binding_storage(statement))
                connection.close()
                assert len(owners) == 4
                assert all(owner() for owner in owners), "Close released in-progress arrays"
                return identifier.bytes_le

        connection = connect(os.environ["DB_CONNECTION_STRING"])
        closed_id = physical_connection_id(connection)
        current = connection.cursor()
        current.execute("CREATE TABLE #guid_close (id INT, value UNIQUEIDENTIFIER)")
        statement = current.hstmt
        pointers = {
            name: ct.c_void_p.from_address(ddbc.module._arrow_test_pointer_addresses[name])
            for name in ("SQLDisconnect_ptr", "SQLExecute_ptr")
        }
        originals = {name: pointer.value for name, pointer in pointers.items()}
        real_execute = handle_type(originals["SQLExecute_ptr"])
        try:
            pointers["SQLExecute_ptr"].value = ct.cast(execute, ct.c_void_p).value
            if fail_disconnect:
                pointers["SQLDisconnect_ptr"].value = ct.cast(disconnect, ct.c_void_p).value
            with pytest.raises(ProgrammingError, match="closed during parameter array binding"):
                ddbc.SQLExecuteMany(
                    statement,
                    "INSERT INTO #guid_close VALUES (?, ?)",
                    [[12, 34], [identifier, ClosingUUID(int=0)]],
                    [int_info, guid_info],
                    2,
                    {},
                )
        finally:
            for name, value in originals.items():
                pointers[name].value = value
        assert executions == [], "Closing the connection must not execute the in-flight batch"
        assert bool(disconnects) == fail_disconnect
        assert all(not owner() for owner in owners), "Failed binding retained arrays"
        # A pooled close must discard, not reuse, a session that was still binding.
        with connect(os.environ["DB_CONNECTION_STRING"]) as fresh:
            assert physical_connection_id(fresh) != closed_id
        """,
        mode,
    )


def test_native_binding_reuse_narrow_codec_lengths(conn_str):
    _run_binding_subprocess(
        conn_str,
        """
        import ctypes as ct
        import os
        import warnings
        from mssql_python import connect, ddbc_bindings as ddbc

        callback = ct.WINFUNCTYPE if os.name == "nt" else ct.CFUNCTYPE
        bind_type = callback(
            ct.c_short, ct.c_void_p, ct.c_ushort, ct.c_short, ct.c_short,
            ct.c_short, ct.c_size_t, ct.c_short, ct.c_void_p, ct.c_ssize_t,
            ct.POINTER(ct.c_ssize_t),
        )
        execute_type = callback(ct.c_short, ct.c_void_p)
        with connect(os.environ["DB_CONNECTION_STRING"]) as connection:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", UserWarning)
                connection.setencoding("utf-8", ctype=1)
            pointers = {
                name: ct.c_void_p.from_address(ddbc.module._arrow_test_pointer_addresses[name])
                for name in ("SQLBindParameter_ptr", "SQLExecute_ptr")
            }
            originals = {name: pointer.value for name, pointer in pointers.items()}
            real_bind = bind_type(originals["SQLBindParameter_ptr"])
            real_execute = execute_type(originals["SQLExecute_ptr"])
            binds, payloads = [], []
            installed = None

            @bind_type
            def bind(stmt, ordinal, direction, ctype, sqltype, size, scale, data, length, indicator):
                global installed
                binds.append((ctype, size, length))
                installed = (data, length, indicator)
                return real_bind(
                    stmt, ordinal, direction, ctype, sqltype, size, scale, data, length, indicator
                )

            @execute_type
            def execute(stmt):
                data, length, indicator = installed
                payloads.append((ct.string_at(data, length), indicator[0]))
                return real_execute(stmt)

            try:
                for name, function in (("SQLBindParameter_ptr", bind), ("SQLExecute_ptr", execute)):
                    pointers[name].value = ct.cast(function, ct.c_void_p).value
                with connection.cursor() as current:
                    for text, count in [("", 1), ("\\u00e9\\u00e9", 2),
                                        ("\\u00e9", 3), ("\\u00e0", 3)]:
                        current._inputsizes = [(12, 1, 100, 0)]
                        current.execute("SELECT ?", [text]).fetchone()
                        encoded = text.encode("utf-8")
                        assert payloads[-1] == (encoded, len(encoded)), payloads
                        assert len(binds) == count, binds
                    assert binds == [(1, 100, 0), (1, 100, 4), (1, 100, 2)]
            finally:
                for name, value in originals.items():
                    pointers[name].value = value
        """,
    )


@pytest.mark.parametrize("fail_cleanup", [False, True], ids=["reset-succeeds", "reset-free-fail"])
@pytest.mark.parametrize("with_null", [False, True], ids=["scalars", "null-companion"])
def test_native_binding_reuse_partial_rebind_failure(conn_str, fail_cleanup, with_null):
    _run_binding_subprocess(
        conn_str,
        """
        import ctypes as ct
        import os
        import sys
        from mssql_python import connect, ddbc_bindings as ddbc, DatabaseError, pooling

        fail_cleanup = sys.argv[1] == "True"
        with_null = sys.argv[2] == "True"
        pooling(enabled=False)
        callback = ct.WINFUNCTYPE if os.name == "nt" else ct.CFUNCTYPE
        bind_type = callback(
            ct.c_short, ct.c_void_p, ct.c_ushort, ct.c_short, ct.c_short,
            ct.c_short, ct.c_size_t, ct.c_short, ct.c_void_p, ct.c_ssize_t,
            ct.POINTER(ct.c_ssize_t),
        )
        execute_type = callback(ct.c_short, ct.c_void_p)
        reset_type = callback(ct.c_short, ct.c_void_p, ct.c_ushort)
        free_type = callback(ct.c_short, ct.c_short, ct.c_void_p)
        diag_type = callback(
            ct.c_short, ct.c_short, ct.c_void_p, ct.c_short,
            ct.POINTER(ct.c_uint16), ct.POINTER(ct.c_int), ct.POINTER(ct.c_uint16),
            ct.c_short, ct.POINTER(ct.c_short),
        )
        with connect(os.environ["DB_CONNECTION_STRING"]) as connection:
            pointers = {
                name: ct.c_void_p.from_address(ddbc.module._arrow_test_pointer_addresses[name])
                for name in ("SQLBindParameter_ptr", "SQLExecute_ptr", "SQLFreeStmt_ptr",
                             "SQLFreeHandle_ptr", "SQLGetDiagRec_ptr")
            }
            originals = {name: pointer.value for name, pointer in pointers.items()}
            real_bind = bind_type(originals["SQLBindParameter_ptr"])
            real_execute = execute_type(originals["SQLExecute_ptr"])
            real_reset = reset_type(originals["SQLFreeStmt_ptr"])
            real_free = free_type(originals["SQLFreeHandle_ptr"])
            binds, executions, snapshots = [], [], []
            installed = {}
            inject = False
            diagnostic_text = "injected original rebind failure"

            def snapshot():
                first, second, third = installed[1], installed[2], installed[3]
                snapshots.append((
                    ct.c_int.from_address(first[0]).value,
                    ct.string_at(second[0], second[1]).decode("utf-16-le"),
                    second[2][0],
                    ct.string_at(third[0], third[1]).decode("utf-16-le"),
                    third[2][0],
                ))
                if with_null:
                    snapshots[-1] += (installed[4][0], installed[4][2][0])

            @bind_type
            def bind(stmt, ordinal, direction, ctype, sqltype, size, scale, data, length, indicator):
                binds.append(ordinal)
                if inject and ordinal == 3:
                    return -1
                rc = real_bind(
                    stmt, ordinal, direction, ctype, sqltype, size, scale, data, length, indicator
                )
                if rc in (0, 1):
                    installed[ordinal] = (data, length, indicator)
                return rc

            @execute_type
            def execute(stmt):
                executions.append(stmt)
                return real_execute(stmt)

            @reset_type
            def reset(stmt, option):
                if inject and option == 3:
                    snapshot()
                    if fail_cleanup:
                        return -1
                return real_reset(stmt, option)

            @free_type
            def free(kind, handle):
                if inject and kind == 3 and fail_cleanup:
                    snapshot()
                    return -1
                return real_free(kind, handle)

            @diag_type
            def diagnostic(kind, handle, record, state, number, message, capacity, length):
                if record != 1:
                    return 100
                for index, char in enumerate("HY000\\0"):
                    state[index] = ord(char)
                for index, char in enumerate(diagnostic_text + "\\0"):
                    message[index] = ord(char)
                number[0] = 761
                length[0] = len(diagnostic_text)
                return 0

            try:
                for name, function in (
                    ("SQLBindParameter_ptr", bind), ("SQLExecute_ptr", execute),
                    ("SQLFreeStmt_ptr", reset), ("SQLFreeHandle_ptr", free),
                ):
                    pointers[name].value = ct.cast(function, ct.c_void_p).value
                with connection.cursor() as current:
                    sql = "SELECT ?,?,?,?" if with_null else "SELECT ?,?,?"
                    def run(values):
                        sizes = [(4, 10, 0), (-9, 100, 0), (-9, 100, 0)]
                        if with_null:
                            sizes.append((-3, 20, 0))
                            values = [*values, None]
                        current.setinputsizes(sizes)
                        row = tuple(current.execute(sql, values).fetchone())
                        if with_null:
                            assert row[-1] is None
                            row = row[:-1]
                        return row
                    assert run([12, "abc", "def"]) == (12, "abc", "def")
                    first_address = installed[1][0]
                    binds.clear()
                    assert run([34, "ghi", "jkl"]) == (34, "ghi", "jkl")
                    assert binds == []
                    assert len(executions) == 2
                    failed_statement = current.hstmt
                    owners = ddbc.module._test_bound_binding_storage(failed_statement)
                    assert len(owners) == (6 if with_null else 5)
                    old_third_payload, old_third_indicator = owners[3:5]
                    old_null_indicator = owners[5] if with_null else None
                    assert old_third_payload() and old_third_indicator()
                    assert ct.string_at(installed[3][0], installed[3][1]).decode("utf-16-le") == "jkl"
                    assert installed[3][2][0] == 6
                    pointers["SQLGetDiagRec_ptr"].value = ct.cast(diagnostic, ct.c_void_p).value
                    inject = True
                    try:
                        run([56, "longer", "changed"])
                    except DatabaseError as error:
                        assert diagnostic_text in str(error), str(error)
                        assert error.sqlstate == "HY000", error
                    else:
                        raise AssertionError("Expected injected binding failure")
                    finally:
                        inject = False
                        pointers["SQLGetDiagRec_ptr"].value = originals["SQLGetDiagRec_ptr"]
                    assert binds == [2, 3], binds
                    assert len(executions) == 2, executions
                    assert installed[1][0] == first_address
                    # The indicator is reused and updated before the third bind fails;
                    # the previous payload remains installed in the ODBC descriptor.
                    expected = (56, "longer", 12, "jkl", 14)
                    if with_null:
                        expected += (None, -1)
                    assert snapshots and all(item == expected for item in snapshots)
                    if fail_cleanup:
                        retained = ddbc.module._test_retained_binding_storage(failed_statement)
                        assert retained(), "Failed reset/free released reusable storage"
                        assert old_third_payload(), "Failed reset/free released old-only payload"
                        assert old_third_indicator(), "Failed reset/free released old indicator"
                        if with_null:
                            assert old_null_indicator(), "Failed reset/free released NULL indicator"
                        snapshot()
                        assert snapshots[-1] == expected
                        failed_statement._free_checked()
                        assert not retained(), "Successful native free retained failed bindings"
                        assert not old_third_payload(), "Successful native free retained old payload"
                        assert not old_third_indicator(), "Successful native free retained old indicator"
                        if with_null:
                            assert not old_null_indicator(), "Successful free retained NULL indicator"
                    assert run([78, "recovered", "safely"]) == (78, "recovered", "safely")
                    assert run([90, "different", "latest"]) == (90, "different", "latest")
            finally:
                for name, value in originals.items():
                    pointers[name].value = value
        """,
        str(fail_cleanup),
        str(with_null),
    )


def _roundtrip(cursor, sql, params):
    cursor.execute(sql, params)
    return cursor.fetchone()[0]


def test_reexecute_same_sql_with_new_values(cursor):
    sql = "SELECT CAST(? AS INT) + CAST(? AS INT)"
    for value in range(20):
        assert _roundtrip(cursor, sql, (value, 1)) == value + 1


# Each value changes at least one parameter definition (type, size, precision or
# data-at-execution) relative to its neighbours on the same statement.
CHANGING_VALUES = [
    1,
    300,
    70_000,
    5_000_000_000,
    None,
    "a",
    "abcdef",
    "x" * 5000,
    "y",
    None,
    1.5,
    decimal.Decimal("1.5"),
    decimal.Decimal("12345.6789"),
    b"\x00\x01",
    b"z" * 9000,
    bytes(3),
    True,
    datetime.date(2024, 2, 29),
    datetime.datetime(2024, 2, 29, 23, 59, 58, 123456),
    None,
    7,
]


def test_reexecute_same_sql_with_changing_types(cursor):
    for _ in range(2):
        for value in CHANGING_VALUES:
            assert _roundtrip(cursor, "SELECT ?", (value,)) == value


def test_reexecute_with_none_into_typed_columns(cursor, db_connection):
    # A permanent table: SQLDescribeParam cannot type parameters against #temp tables.
    table = f"dbo.pytest_param_rebind_nulls_{uuid.uuid4().hex}"
    cursor.execute(f"CREATE TABLE {table} (id INT, b VARBINARY(20), d DECIMAL(10, 2))")
    db_connection.commit()
    try:
        rows = [
            (1, None, None),
            (2, b"xy", decimal.Decimal("1.25")),
            (3, None, decimal.Decimal("2.50")),
            (4, None, None),
            (5, b"z", None),
            (6, b"z", None),
        ]
        for row in rows:
            cursor.execute(f"INSERT INTO {table} (id, b, d) VALUES (?, ?, ?)", row)
            assert cursor.rowcount == 1
        cursor.execute(f"SELECT id, b, d FROM {table} ORDER BY id")
        assert [tuple(r) for r in cursor.fetchall()] == rows
    finally:
        cursor.execute(f"DROP TABLE IF EXISTS {table}")
        db_connection.commit()


def test_changing_sql_and_parameter_count(cursor):
    for value in range(3):
        assert _roundtrip(cursor, "SELECT ? + ? + ?", (value, 1, 2)) == value + 3
        assert _roundtrip(cursor, "SELECT ?", (value,)) == value
        assert _roundtrip(cursor, "SELECT ? * 2", ("4",)) == 8


def test_parameter_free_execute_between_parameterized(cursor):
    sql = "SELECT CAST(? AS INT)"
    assert _roundtrip(cursor, sql, (1,)) == 1
    cursor.execute("SELECT 42")
    assert cursor.fetchone()[0] == 42
    assert _roundtrip(cursor, sql, (2,)) == 2
    assert _roundtrip(cursor, sql, (3,)) == 3


def test_executemany_interleaved_with_execute(cursor):
    cursor.execute("CREATE TABLE #rebind_many (id INT, label NVARCHAR(50))")
    try:
        insert = "INSERT INTO #rebind_many (id, label) VALUES (?, ?)"
        cursor.execute(insert, (1, "one"))
        cursor.executemany(insert, [(2, "two"), (3, None), (4, "four")])
        cursor.execute(insert, (5, "five"))
        cursor.execute(insert, (6, None))
        cursor.executemany(insert, [(7, "seven")])
        cursor.execute(insert, (8, "eight"))
        cursor.execute("SELECT id, label FROM #rebind_many ORDER BY id")
        assert [tuple(r) for r in cursor.fetchall()] == [
            (1, "one"),
            (2, "two"),
            (3, None),
            (4, "four"),
            (5, "five"),
            (6, None),
            (7, "seven"),
            (8, "eight"),
        ]
    finally:
        cursor.execute("DROP TABLE #rebind_many")


@pytest.mark.parametrize(
    "sql, large, small",
    [
        ("SELECT LEN(?)", "x" * 6000, "small"),
        ("SELECT LEN(?)", "ü" * 5000, "ü"),
        ("SELECT DATALENGTH(?)", b"\x01" * 10000, b"\x02\x03"),
    ],
    ids=["varchar", "nvarchar", "varbinary"],
)
def test_data_at_execution_values_alternate_with_inline(cursor, sql, large, small):
    for value in (large, large, small, small, large, small, large):
        assert _roundtrip(cursor, sql, (value,)) == len(value)


def test_reexecute_after_failure_part_way_through_binding(cursor):
    sql = "SELECT CAST(? AS INT), CAST(? AS DATE)"
    cursor.execute(sql, (1, datetime.date(2024, 1, 1)))
    assert tuple(cursor.fetchone()) == (1, datetime.date(2024, 1, 1))
    # The first parameter is bound before the second is rejected.
    with pytest.raises(Exception, match="Date out of range"):
        cursor.execute(sql, (2, datetime.date(1500, 1, 1)))
    cursor.execute(sql, (3, datetime.date(2024, 1, 3)))
    assert tuple(cursor.fetchone()) == (3, datetime.date(2024, 1, 3))
    cursor.execute(sql, (4, datetime.date(2024, 1, 4)))
    assert tuple(cursor.fetchone()) == (4, datetime.date(2024, 1, 4))


def test_reexecute_after_server_error(cursor):
    sql = "SELECT 10 / CAST(? AS INT)"
    assert _roundtrip(cursor, sql, (2,)) == 5
    with pytest.raises(Exception):
        _roundtrip(cursor, sql, (0,))
    assert _roundtrip(cursor, sql, (5,)) == 2
    assert _roundtrip(cursor, sql, (10,)) == 1


def test_bytearray_mutated_between_executes(cursor):
    value = bytearray(b"abc")
    assert _roundtrip(cursor, "SELECT ?", (value,)) == b"abc"
    value[0] = ord("z")
    assert _roundtrip(cursor, "SELECT ?", (value,)) == b"zbc"


def test_reexecution_on_separate_cursors_in_threads(conn_str):
    errors = []

    def worker(seed):
        try:
            with connect(conn_str) as conn:
                cur = conn.cursor()
                sql = "SELECT CAST(? AS INT) + CAST(? AS INT), ?"
                for i in range(100):
                    label = None if i % 7 == 0 else f"t{seed}-{i}"
                    cur.execute(sql, (i, seed, label))
                    assert tuple(cur.fetchone()) == (i + seed, label)
                cur.close()
        except Exception as exc:  # pylint: disable=broad-exception-caught
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(seed,)) for seed in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors


def _rpc_names(admin_cursor, conn_str, run, min_events):
    """Run ``run(cursor)`` on a fresh session and return the RPCs it sent, in order."""
    with connect(conn_str, autocommit=True) as conn:
        cur = conn.cursor()
        cur.execute("SELECT @@SPID")
        spid = cur.fetchone()[0]
        session = f"mssql_python_rebind_{uuid.uuid4().hex}"
        admin_cursor.execute(
            f"CREATE EVENT SESSION [{session}] ON SERVER ADD EVENT sqlserver.rpc_completed("
            f"WHERE sqlserver.session_id = {int(spid)}) ADD TARGET package0.ring_buffer "
            "WITH (MAX_DISPATCH_LATENCY = 1 SECONDS)"
        )
        try:
            admin_cursor.execute(f"ALTER EVENT SESSION [{session}] ON SERVER STATE = START")
            run(cur)
            target_xml, previous = None, -1
            for _ in range(30):
                time.sleep(0.5)
                admin_cursor.execute(
                    "SELECT CAST(t.target_data AS NVARCHAR(MAX)) FROM sys.dm_xe_sessions s "
                    "JOIN sys.dm_xe_session_targets t ON s.address = t.event_session_address "
                    "WHERE s.name = ?",
                    (session,),
                )
                target_xml = admin_cursor.fetchone()[0]
                count = int(ET.fromstring(target_xml).get("eventCount", "0"))
                if count >= min_events and count == previous:
                    break
                previous = count
        finally:
            admin_cursor.execute(f"DROP EVENT SESSION [{session}] ON SERVER")
        cur.close()
    return [
        event.find("data[@name='object_name']/value").text
        for event in ET.fromstring(target_xml).iter("event")
    ]


def _prepare_or_execute(rpcs):
    """Reduce RPCs to one entry per cursor.execute: 'prepare' or 'execute'.

    msodbcsql prepares a statement with data-at-execution parameters through
    sp_prepare followed by sp_execute; mssql-odbc uses sp_prepexec. Unprepare and
    NULL-type discovery RPCs are not executions.
    """
    ops = []
    rpcs = [r for r in rpcs if r not in ("sp_unprepare", "sp_describe_undeclared_parameters")]
    i = 0
    while i < len(rpcs):
        if rpcs[i] == "sp_prepare" and i + 1 < len(rpcs) and rpcs[i + 1] == "sp_execute":
            ops.append("prepare")
            i += 2
            continue
        ops.append({"sp_prepexec": "prepare", "sp_execute": "execute"}.get(rpcs[i], rpcs[i]))
        i += 1
    return ops


def test_repeat_execute_reuses_prepared_statement(conn_str):
    """Same SQL and parameter definitions: the driver executes the prepared handle."""
    if is_azure_sql_connection(conn_str):
        pytest.skip("Server-scoped Extended Events are not available on Azure SQL Database")
    # CREATE EVENT SESSION cannot run inside a user transaction.
    admin_conn = connect(conn_str, autocommit=True)
    admin = admin_conn.cursor()
    admin.execute(
        "SELECT HAS_PERMS_BY_NAME(NULL, NULL, 'ALTER ANY EVENT SESSION'), "
        "CASE WHEN HAS_PERMS_BY_NAME(NULL, NULL, 'VIEW SERVER STATE') = 1 "
        # SQL Server 2022+ can grant the XE DMVs through this narrower permission.
        "OR COALESCE(HAS_PERMS_BY_NAME(NULL, NULL, 'VIEW SERVER PERFORMANCE STATE'), 0) = 1 "
        "THEN 1 ELSE 0 END"
    )
    can_create, can_read = admin.fetchone()
    if can_create != 1 or can_read != 1:
        admin_conn.close()
        pytest.skip("Requires ALTER ANY EVENT SESSION and permission to read the XE DMVs")

    sql = "SELECT CAST(? AS INT) + CAST(? AS INT)"
    lob_sql = "SELECT LEN(CAST(? AS NVARCHAR(MAX)))"

    def run(cur):
        for value in (1, 2, 3):
            assert _roundtrip(cur, sql, (value, 10)) == value + 10
        # 1000 needs SMALLINT instead of TINYINT: a changed definition re-prepares.
        assert _roundtrip(cur, sql, (1000, 10)) == 1010
        assert _roundtrip(cur, sql, (1001, 10)) == 1011
        # A NULL is typed through SQLDescribeParam on unbound records, then reused.
        assert _roundtrip(cur, sql, (None, 10)) is None
        assert _roundtrip(cur, sql, (None, 11)) is None
        # Data-at-execution values with an unchanged definition.
        assert _roundtrip(cur, lob_sql, ("x" * 5000,)) == 5000
        assert _roundtrip(cur, lob_sql, ("y" * 6000,)) == 6000

    try:
        ops = _prepare_or_execute(_rpc_names(admin, conn_str, run, min_events=9))
    finally:
        admin_conn.close()
    assert ops == [
        "prepare",
        "execute",
        "execute",
        "prepare",
        "execute",
        "prepare",
        "execute",
        "prepare",
        "execute",
    ]


@pytest.mark.parametrize("scenario", ["null", "null-sql-type", "length", "dae", "json", "recovery"])
def test_null_reuse_and_changing_length_fallback(conn_str, scenario):
    """Keep pointer interposition and native buffer lifetime failures isolated."""
    from mssql_python import ddbc_bindings, get_native_provider_info

    if scenario == "json" and get_native_provider_info()["id"] != "msodbcsql18":
        pytest.skip("Native JSON binding requires msodbcsql18")

    addresses = getattr(ddbc_bindings.module, "_arrow_test_pointer_addresses", {})
    if "SQLBindParameter_ptr" not in addresses:
        if os.getenv("MSSQL_ARROW_TEST_INTERPOSITION", "").upper() in ("1", "ON"):
            pytest.fail("Requested binding interposition is not compiled")
        pytest.skip("Requires a test-interposition build")
    env = os.environ.copy()
    env["DB_CONNECTION_STRING"] = str(conn_str)
    env["PYTHONPATH"] = os.pathsep.join(sys.path)
    result = subprocess.run(
        [sys.executable, str(Path(__file__).resolve()), scenario],
        env=env,
        capture_output=True,
        text=True,
        timeout=90,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def _binding_reuse_probe(scenario):
    import ctypes as ct

    from mssql_python import Json, SQL_JSON, ddbc_bindings

    callback = ct.WINFUNCTYPE if os.name == "nt" else ct.CFUNCTYPE
    bind_type = callback(
        ct.c_short,
        ct.c_void_p,
        ct.c_ushort,
        ct.c_short,
        ct.c_short,
        ct.c_short,
        ct.c_size_t,
        ct.c_short,
        ct.c_void_p,
        ct.c_ssize_t,
        ct.POINTER(ct.c_ssize_t),
    )
    with connect(os.environ["DB_CONNECTION_STRING"]) as conn:
        pointer = ct.c_void_p.from_address(
            ddbc_bindings.module._arrow_test_pointer_addresses["SQLBindParameter_ptr"]
        )
        original = pointer.value
        real_bind = bind_type(original)
        bindings = []

        @bind_type
        def bind(stmt, ordinal, direction, ctype, sqltype, size, scale, data, length, indicator):
            bindings.append(
                (ordinal, ctype, sqltype, size, data, length, indicator[0] if indicator else None)
            )
            # Exercise native JSON allocation layouts even on pre-JSON servers.
            if sqltype == SQL_JSON:
                sqltype, size = -9, 2000  # SQL_WVARCHAR
            return real_bind(
                stmt, ordinal, direction, ctype, sqltype, size, scale, data, length, indicator
            )

        try:
            pointer.value = ct.cast(bind, ct.c_void_p).value
            with conn.cursor() as cur:
                if scenario == "null":
                    sql = (
                        "SELECT CAST(? AS VARBINARY(20)), CAST(? AS UNIQUEIDENTIFIER), "
                        "CAST(? AS XML), CAST(? AS DECIMAL(10,2))"
                    )
                    for _ in range(3):
                        cur.setinputsizes([(-3, 20, 0), (-11, 36, 0), (-152, 100, 0), (3, 10, 2)])
                        cur.execute(sql, [None] * 4)
                        assert tuple(cur.fetchone()) == (None,) * 4
                    assert len(bindings) == 4, bindings
                    assert all(row[-1] == -1 for row in bindings)
                    for _ in range(2):
                        cur.execute(sql, [None] * 4)
                        assert tuple(cur.fetchone()) == (None,) * 4
                    assert len(bindings) == 8, bindings  # Describe once, then reuse.
                    # A value/NULL transition must install the new C type.
                    cur.execute(sql, [b"\x00a", None, None, decimal.Decimal("1.25")])
                    assert tuple(cur.fetchone()) == (b"\x00a", None, None, decimal.Decimal("1.25"))
                    cur.execute(sql, [None] * 4)
                    assert tuple(cur.fetchone()) == (None,) * 4
                    cur.execute(
                        "CREATE PROCEDURE #null_binding_proc @b VARBINARY(20), "
                        "@g UNIQUEIDENTIFIER, @x XML, @d DECIMAL(10,2) AS "
                        "SELECT @b, @g, @x, @d"
                    )
                    procedure_bind_start = len(bindings)
                    for _ in range(2):
                        cur.setinputsizes([(-3, 20, 0), (-11, 36, 0), (-152, 100, 0), (3, 10, 2)])
                        cur.execute("{CALL #null_binding_proc(?,?,?,?)}", [None] * 4)
                        assert tuple(cur.fetchone()) == (None,) * 4
                        assert len(bindings) == procedure_bind_start + 4, bindings
                elif scenario == "null-sql-type":
                    sql = "SELECT CAST(? AS NVARCHAR(20))"
                    for sqltype, calls in [
                        (SQL.SQL_VARCHAR.value, 1),
                        (SQL.SQL_VARCHAR.value, 0),
                        (SQL.SQL_WVARCHAR.value, 1),
                        (SQL.SQL_WVARCHAR.value, 0),
                    ]:
                        start = len(bindings)
                        cur.setinputsizes([(sqltype, 20, 0)])
                        assert _roundtrip(cur, sql, (None,)) is None
                        assert len(bindings) - start == calls, bindings[start:]
                        assert bindings[-1][1:4] == (SQL.SQL_C_DEFAULT.value, sqltype, 20)
                        assert bindings[-1][-1] == -1
                elif scenario == "length":
                    for hint, values in [
                        ((-9, 100, 0), ["\u03bb" * 60, "\U0001f600\x00x", "z" * 4, "", "y" * 60]),
                        ((-3, 100, 0), [b"x" * 60, b"\x00ab", bytearray(b"def"), b"", b"z" * 60]),
                        (None, ["x" * 60, "abc", "def", "", "y" * 60]),
                    ]:
                        start = len(bindings)
                        for value in values:
                            cur.setinputsizes(None if hint is None else [hint])
                            assert _roundtrip(cur, "SELECT ?", (value,)) == value
                        installed = bindings[start:]
                        assert len(installed) == len(values) - 1, installed
                        for row, value in zip(installed, [*values[:2], *values[3:]]):
                            size = (
                                len(value.encode("utf-16-le"))
                                if isinstance(value, str)
                                else len(value)
                            )
                            assert row[5] == row[6] == size
                    start = len(bindings)
                    for value in ("x" * 60, "y" * 300, "z" * 300):
                        cur.setinputsizes([(-9, 1000, 0)])
                        assert _roundtrip(cur, "SELECT ?", (value,)) == value
                    assert len(bindings) - start == 2, bindings[start:]
                    cur.setinputsizes(None)
                    for value in ("x" * 60, "y" * 300, "z", "\u03bb" * 4001, "\U0001f600" * 2001):
                        assert _roundtrip(cur, "SELECT ?", (value,)) == value
                elif scenario == "dae":
                    sql = "SELECT CAST(? AS VARBINARY(20)), CAST(? AS NVARCHAR(MAX))"
                    for value in ("\u03bb" * 5001, "\u03b1" * 5001):
                        cur.execute(sql, [None, value])
                        assert tuple(cur.fetchone()) == (None, value)
                    assert len(bindings) == 4, bindings  # DAE keeps the original binding path.
                    for value in ("small", "\U0001f600" * 2001, "inline again"):
                        cur.execute(sql, [None, value])
                        assert tuple(cur.fetchone()) == (None, value)
                elif scenario == "json":
                    for value in (Json("{}"), None, Json('{"longer":true}'), None, Json("[]")):
                        cur.setinputsizes([SQL_JSON])
                        assert _roundtrip(cur, "SELECT ?", (value,)) == (
                            None if value is None else value._text
                        )
                    assert len(bindings) == 5, bindings
                else:
                    sql = "SELECT ?, CAST(? AS DATE)"
                    cur.setinputsizes([(-9, 1000, 0), (91, 10, 0)])
                    cur.execute(sql, ("x" * 80, datetime.date(2024, 1, 1)))
                    cur.fetchone()
                    with pytest.raises(Exception, match="Date out of range"):
                        cur.setinputsizes([(-9, 1000, 0), (91, 10, 0)])
                        cur.execute(sql, ("y" * 200, datetime.date(1500, 1, 1)))
                    cur.setinputsizes([(-9, 1000, 0), (91, 10, 0)])
                    cur.execute(sql, ("recovered", datetime.date(2024, 2, 1)))
                    assert tuple(cur.fetchone()) == ("recovered", datetime.date(2024, 2, 1))
                    with pytest.raises(Exception):
                        cur.execute("SELECT ?, 10 / CAST(? AS INT)", ("grown" * 50, 0)).fetchone()
                    assert (
                        _roundtrip(cur, "SELECT ?", ("after server error",)) == "after server error"
                    )
                    with pytest.raises(RuntimeError, match="Unable to cast"):
                        cur.execute("SELECT ?", ("\ud800",))
                    assert (
                        _roundtrip(cur, "SELECT ?", ("after codec error",)) == "after codec error"
                    )
                    cur.execute("CREATE TABLE #inline_array (value NVARCHAR(100))")
                    cur.executemany("INSERT INTO #inline_array VALUES (?)", [("array",), ("row",)])
                    assert _roundtrip(cur, "SELECT ?", ("after array",)) == "after array"
        finally:
            pointer.value = original


if __name__ == "__main__":
    _binding_reuse_probe(sys.argv[1])
