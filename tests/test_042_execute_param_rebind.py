"""
Re-executing a prepared statement keeps its parameter bindings when nothing changed.

Drivers keep their prepared handle (sp_execute) only while the parameter definitions in
the IPD are unchanged; SQL_RESET_PARAMS makes them re-prepare (sp_prepexec) on every
execute. The native execute path therefore rebinds over the previous execute's records
when every parameter definition matches and resets them otherwise. These tests cover the
cases where a stale binding could leak into the next execution: changed types and sizes,
NULLs resolved through SQLDescribeParam, changed SQL, parameter-free executes,
executemany, data-at-execution values, and failures part-way through binding. Uses the
project's fixtures from conftest.py.
"""

import datetime
import decimal
import gc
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
    [None, datetime.date(2024, 1, 2), decimal.Decimal("12.34"), b"x" * 9000],
    ids=["null", "date", "decimal", "dae"],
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
        sizes = [(SQL.SQL_INTEGER.value, 10, 0), (SQL.SQL_SMALLINT.value, 5, 0)]
        current.setinputsizes(sizes)
        current.execute("SELECT ?,?", [12, 13]).fetchone()
        current.setinputsizes(sizes)
        with pytest.raises((RuntimeError, OverflowError, DatabaseError)):
            current.execute("SELECT ?,?", [14, 2**40])
        current.setinputsizes(sizes)
        with binding_measurement() as recovered:
            assert tuple(current.execute("SELECT ?,?", [15, 16]).fetchone()) == (15, 16)
        assert _bind_calls(recovered) == 2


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
