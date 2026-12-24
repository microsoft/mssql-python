# Copyright (c) Microsoft Corporation.
# Licensed under the MIT license.

"""Observe live rowset bindings in isolated processes, including checked metadata."""

import ctypes as ct
import gc
import mmap
import os
from pathlib import Path
import subprocess
import sys

import pytest

import mssql_python as ms
from mssql_python import ddbc_bindings

_POINTER_NAMES = (
    "SQLBindCol_ptr",
    "SQLSetStmtAttr_ptr",
    "SQLFreeStmt_ptr",
    "SQLFetchScroll_ptr",
    "SQLDescribeCol_ptr",
    "SQLFreeHandle_ptr",
    "SQLFetch_ptr",
    "SQLGetData_ptr",
)

_RETAINED_CASES = (
    "persistent-unbind-failure",
    "paged-unbind-failure",
    "persistent-rows-fetched-failure",
    "rowset-reset-failure",
    "partial-bind-cleanup-failure",
    "fetchmany-cleanup-failure",
    "arrow-cleanup-failure",
    "parent-cleanup-failure",
)

_INVALID_ROW_COUNT_CASES = (
    "fetchmany-zero-rows",
    "fetchmany-oversized-rows",
    "fetchall-zero-rows",
    "fetchall-oversized-rows",
    "fetchall-oversized-active-rowset",
    "fetchmany-max-rows",
    "fetchall-max-rows",
    "fetchmany-warning-zero-rows",
    "fetchall-warning-zero-rows",
    "fetchmany-warning-oversized-rows",
    "fetchall-warning-oversized-rows",
)

_FETCH_STATUS_CASES = (
    "fetchmany-warning-valid-rows",
    "fetchall-warning-valid-rows",
    "fetchmany-no-data-count",
    "fetchall-no-data-count",
    "fetchmany-error-count",
    "fetchall-error-count",
)


@pytest.mark.parametrize("item_size,terminator", [(0, 0), (1, sys.maxsize + 1)])
def test_checked_fetch_buffer_preconditions(item_size, terminator):
    checked_bytes = getattr(ddbc_bindings.module, "_test_checked_fetch_buffer_bytes", None)
    if checked_bytes is None:
        if os.getenv("MSSQL_ARROW_TEST_INTERPOSITION", "").upper() in ("1", "ON"):
            pytest.fail("explicitly requested native sizing controls are missing")
        pytest.skip("requires MSSQL_ARROW_TEST_INTERPOSITION=1")
    with pytest.raises(ValueError, match="^Fetch buffer size exceeds supported limits$"):
        checked_bytes(0, item_size, terminator)
    assert checked_bytes(0, 1, sys.maxsize) == sys.maxsize


@pytest.mark.parametrize(
    "case",
    [
        "empty",
        "small",
        "initial-boundary",
        "growth",
        "wide",
        "sparse-pages",
        "paged-text-growth",
        "unicode",
        "narrow",
        "mixed",
        "zero-width",
        "oversized-row",
        "overflow-cell",
        "overflow-row",
        "growth-failure",
        "unbind-failure",
        "bind-failure",
        "partial-bind-failure",
        "persistent-unbind-failure",
        "paged-unbind-failure",
        "persistent-rows-fetched-failure",
        "rowset-reset-failure",
        "partial-bind-cleanup-failure",
        "fetchmany-cleanup-failure",
        "arrow-cleanup-failure",
        "parent-cleanup-failure",
        "repeat-cleanup",
        "lob",
        *_INVALID_ROW_COUNT_CASES,
        *_FETCH_STATUS_CASES,
    ],
)
def test_fetchall_buffer_contract(conn_str, case):
    if not conn_str:
        pytest.skip("DB_CONNECTION_STRING is required")
    if case == "arrow-cleanup-failure":
        pytest.importorskip("pyarrow")
    addresses = getattr(ddbc_bindings.module, "_arrow_test_pointer_addresses", {})
    if (case in _RETAINED_CASES or case == "repeat-cleanup") and not hasattr(
        ddbc_bindings.module, "_test_retained_binding_storage"
    ):
        if os.getenv("MSSQL_ARROW_TEST_INTERPOSITION", "").upper() in ("1", "ON"):
            pytest.fail("explicitly requested native lifetime controls are missing")
        pytest.skip("native lifetime checks require MSSQL_ARROW_TEST_INTERPOSITION=1")
    if sys.platform == "win32" and not all(name in addresses for name in _POINTER_NAMES):
        if os.getenv("MSSQL_ARROW_TEST_INTERPOSITION", "").upper() in ("1", "ON"):
            pytest.fail("explicitly requested ODBC pointer controls are missing")
        pytest.skip("requires MSSQL_ARROW_TEST_INTERPOSITION=1 on Windows")
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            f"import runpy; runpy.run_path({str(Path(__file__).resolve())!r}, run_name='__main__')",
            case,
        ],
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def _resident_pages(address, length):
    page = mmap.PAGESIZE
    start = address - address % page
    count = (address + length - start + page - 1) // page
    if sys.platform == "win32":

        class PageInfo(ct.Structure):
            _fields_ = [("address", ct.c_void_p), ("flags", ct.c_size_t)]

        pages = (PageInfo * count)()
        for i, entry in enumerate(pages):
            entry.address = start + i * page
        query = ct.WinDLL("psapi", use_last_error=True).QueryWorkingSetEx
        query.argtypes = [ct.c_void_p, ct.c_void_p, ct.c_ulong]
        if not query(ct.c_void_p(-1), pages, ct.sizeof(pages)):
            raise ct.WinError(ct.get_last_error())
        return sum(entry.flags & 1 for entry in pages), count
    flags = (ct.c_ubyte * count)()
    query = ct.CDLL(None, use_errno=True).mincore
    query.argtypes = [ct.c_void_p, ct.c_size_t, ct.c_void_p]
    if query(start, count * page, flags) != 0:
        raise OSError(ct.get_errno(), "mincore")
    return sum(value & 1 for value in flags), count


def _run_case(case):
    addresses = getattr(ddbc_bindings.module, "_arrow_test_pointer_addresses", {})
    library = ct.CDLL(str(Path(ddbc_bindings.module.__file__).resolve()))
    pointers = {
        name: (
            ct.c_void_p.from_address(addresses[name])
            if name in addresses
            else ct.c_void_p.in_dll(library, name)
        )
        for name in _POINTER_NAMES
    }
    original_addresses = {}
    callbacks = []
    bindings = []
    residency = []
    text_binding = None
    rowsets = []
    fetches = []
    fetch_results = []
    events = []
    current_size = 1
    rows_fetched = None
    statement = None
    lifetime = None
    persistent = case in _RETAINED_CASES
    sql_len = ct.c_ssize_t
    sql_ulen = ct.c_size_t
    budget = 8 * 1024 * 1024
    count = {"empty": 0, "small": 3, "initial-boundary": 100}.get(case, 1207)
    if case == "oversized-row":
        count = 2
    if case in ("overflow-cell", "overflow-row", "lob"):
        count = 3

    def install(name, args, handler):
        pointer = pointers[name]
        original_addresses[name] = pointer.value
        signature = ct.CFUNCTYPE(ct.c_short, *args)
        original = signature(pointer.value)
        callback = signature(lambda *values: handler(original, *values))
        callbacks.append(callback)
        pointer.value = ct.cast(callback, ct.c_void_p).value

    def bind(original, handle, col, ctype, data, length, indicator):
        nonlocal statement, text_binding
        statement = handle
        bindings.append((col, ctype, length))
        events.append("bind")
        if case in ("sparse-pages", "paged-unbind-failure") and col == 2:
            text_binding = (data, length)
        if case == "bind-failure" and fetches:
            return -2
        if (
            case in ("partial-bind-failure", "partial-bind-cleanup-failure")
            and fetches
            and col == 2
        ):
            return -2
        return original(handle, col, ctype, data, length, indicator)

    def attr(original, handle, attribute, value, length):
        nonlocal current_size, rows_fetched
        if attribute == 26 and value:  # SQL_ATTR_ROWS_FETCHED_PTR
            rows_fetched = ct.cast(value, ct.POINTER(sql_ulen))
        if (
            case in ("persistent-rows-fetched-failure", "arrow-cleanup-failure")
            and attribute == 26
            and not value
        ):
            return -2  # Leave SQL_ATTR_ROWS_FETCHED_PTR installed.
        if attribute == 27:  # SQL_ATTR_ROW_ARRAY_SIZE
            current_size = value
            rowsets.append(value)
            events.append("rowset")
            if case == "rowset-reset-failure" and value == 1:
                return -2
            if case == "growth-failure" and value > 100:
                # SQL_INVALID_HANDLE has no diagnostic record; it still must surface.
                return -2
        return original(handle, attribute, value, length)

    def free(original, handle, option):
        if option == 2:  # SQL_UNBIND
            events.append("unbind")
            if case == "unbind-failure" and events.count("unbind") == 1:
                return -2
            if case in (
                "persistent-unbind-failure",
                "paged-unbind-failure",
                "fetchmany-cleanup-failure",
                "parent-cleanup-failure",
            ):
                return -2
            if case == "partial-bind-cleanup-failure" and events.count("unbind") > 1:
                return -2
        return original(handle, option)

    def free_handle(original, kind, handle):
        if case == "parent-cleanup-failure" and kind == 3 and handle == statement:
            events.append("failed-free")
            return -2
        return original(kind, handle)

    def fetch(original, handle, orientation, offset):
        fetches.append(current_size)
        events.append("fetch")
        if text_binding is not None and not residency:
            data, stride = text_binding
            # Query residency without reading the data (a read would touch the pages).
            try:
                residency.append(_resident_pages(data, stride * current_size))
            except OSError as exc:
                residency.append(exc)  # ctypes callbacks cannot propagate exceptions.
        if case in _FETCH_STATUS_CASES and case.endswith("error-count"):
            result = original(handle, 0, offset)  # Invalid orientation supplies real diagnostics.
        else:
            result = original(handle, orientation, offset)
        if case in _INVALID_ROW_COUNT_CASES and result in (0, 1):
            if case.endswith("max-rows"):
                rows_fetched[0] = sql_ulen(-1).value
            else:
                rows_fetched[0] = 0 if case.endswith("zero-rows") else current_size + 1
        elif case in _FETCH_STATUS_CASES:
            if case.endswith("no-data-count") and result in (0, 1):
                rows_fetched[0] = sql_ulen(-1).value
                result = 100
            elif case.endswith("error-count"):
                rows_fetched[0] = sql_ulen(-1).value
        if "-warning-" in case and result in (0, 1):
            result = 1
        fetch_results.append(result)
        return result

    def arrow_fetch(original, handle):
        fetches.append(current_size)
        return original(handle)

    def get_data(original, *args):
        events.append("get-data")
        return original(*args)

    def describe(original, handle, col, name, capacity, actual, dtype, size, scale, nullable):
        result = original(handle, col, name, capacity, actual, dtype, size, scale, nullable)
        if result in (0, 1) and case == "zero-width" and col == 2:
            dtype[0] = 1
            size[0] = 0
        elif result in (0, 1) and case.startswith("overflow-"):
            dtype[0] = 1  # SQL_CHAR is bound, not routed through LOB streaming.
            if case == "overflow-cell":
                size[0] = sql_ulen(-1).value
            else:
                expansion = 1 if sys.platform == "win32" else 4
                size[0] = (sys.maxsize // 2 - ct.sizeof(sql_len) - 1) // expansion
        return result

    ms.pooling(enabled=False)
    with ms.connect(os.environ["DB_CONNECTION_STRING"]) as connection:
        if case in ("narrow", "overflow-row"):
            connection.setdecoding(ms.SQL_CHAR, encoding="cp1252", ctype=ms.SQL_CHAR)
        columns = ["CAST('x' AS varchar(32))"]
        expected = ["x"]
        row_number = "a.n+10*b.n+100*c.n+1000*e.n"
        id_column = row_number
        if case == "paged-unbind-failure":
            columns = ["CAST('x' AS varchar(8000))"]
        elif case in ("paged-text-growth", "fetchall-oversized-active-rowset"):
            id_column = f"CAST({row_number} AS nvarchar(4000))"
            columns = [
                f"CAST(CASE WHEN {row_number}=100 THEN REPLICATE(N'x', 3998) + "
                "CAST(0x3DD842DE AS nvarchar(2)) ELSE NCHAR(233) END AS nvarchar(4000))"
            ] * 7
        elif case == "sparse-pages":
            columns = [
                "CAST(CASE WHEN a.n+10*b.n+100*c.n+1000*e.n=101 THEN REPLICATE('x',8000) "
                "ELSE 'x' END AS varchar(8000))"
            ] * 8
            expected = ["x"] * 8
        elif case in ("wide", "narrow"):
            columns = [
                "CAST(REPLICATE(CAST(NCHAR(233) AS nvarchar(max)), 8000) "
                "COLLATE Latin1_General_100_BIN2 AS varchar(8000))"
            ] * 8
            expected = ["\u00e9" * 8000] * 8
        elif case == "oversized-row":
            columns = ["CAST('x' AS varchar(8000))"] * 525
            expected = ["x"] * 525
        elif case == "unicode":
            columns = [
                "CAST(REPLICATE(N'x', 3998) + CAST(0x3DD842DE AS nvarchar(2)) AS nvarchar(4000))"
            ] * 8
            expected = ["x" * 3998 + "\U0001f642"] * 8
        elif case == "mixed":
            columns = [
                "CAST(NCHAR(233) AS varchar(8000))",
                "CAST(0x3DD842DE AS nvarchar(4000))",
                "CAST(NULL AS nvarchar(4000))",
                "CAST(0x0001FF AS varbinary(8000))",
                "CAST(12.50 AS decimal(10,2))",
                "CAST('2026-01-02T03:04:05+05:30' AS datetimeoffset)",
            ]
            from datetime import datetime
            from decimal import Decimal

            expected = [
                "\u00e9",
                "\U0001f642",
                None,
                b"\x00\x01\xff",
                Decimal("12.50"),
                datetime.fromisoformat("2026-01-02T03:04:05+05:30"),
            ]
        elif case == "overflow-row":
            columns *= 3
            expected *= 3
        elif case == "lob":
            columns += ["CAST(REPLICATE(CAST(N'y' AS nvarchar(max)), 12000) AS nvarchar(max))"]
            expected += ["y" * 12000]
        sql = (
            "WITH d(n) AS (SELECT n FROM (VALUES (0),(1),(2),(3),(4),"
            "(5),(6),(7),(8),(9)) AS v(n)) "
            f"SELECT {id_column} AS n, {', '.join(columns)} "
            "FROM d a CROSS JOIN d b CROSS JOIN d c CROSS JOIN d e "
            f"WHERE {row_number} < {count} ORDER BY {row_number}"
        )
        with connection.cursor() as cursor:
            cursor.execute(sql)
            try:
                install(
                    "SQLBindCol_ptr",
                    [ct.c_void_p, ct.c_ushort, ct.c_short, ct.c_void_p, sql_len, ct.c_void_p],
                    bind,
                )
                install(
                    "SQLSetStmtAttr_ptr",
                    [ct.c_void_p, ct.c_int, ct.c_void_p, ct.c_int],
                    attr,
                )
                install("SQLFreeStmt_ptr", [ct.c_void_p, ct.c_ushort], free)
                install("SQLFreeHandle_ptr", [ct.c_short, ct.c_void_p], free_handle)
                if case == "arrow-cleanup-failure":
                    install("SQLFetch_ptr", [ct.c_void_p], arrow_fetch)
                if case in ("sparse-pages", "paged-text-growth"):
                    install(
                        "SQLGetData_ptr",
                        [ct.c_void_p, ct.c_ushort, ct.c_short, ct.c_void_p, sql_len, ct.c_void_p],
                        get_data,
                    )
                install("SQLFetchScroll_ptr", [ct.c_void_p, ct.c_short, sql_len], fetch)
                install(
                    "SQLDescribeCol_ptr",
                    [
                        ct.c_void_p,
                        ct.c_ushort,
                        ct.c_void_p,
                        ct.c_short,
                        ct.c_void_p,
                        ct.POINTER(ct.c_short),
                        ct.POINTER(sql_ulen),
                        ct.c_void_p,
                        ct.c_void_p,
                    ],
                    describe,
                )
                if case.startswith("overflow-"):
                    message = (
                        "Fetch buffer size exceeds supported limits"
                        if case == "overflow-cell"
                        else "Fetch row buffer size exceeds supported limits"
                    )
                    with pytest.raises(ValueError, match=f"^{message}$"):
                        cursor.fetchall()
                    assert not bindings
                    assert not fetches
                elif case in _INVALID_ROW_COUNT_CASES:
                    message = (
                        "successful fetch with zero rows"
                        if case.endswith("zero-rows")
                        else "more rows than the requested fetch size"
                    )
                    with pytest.raises(RuntimeError, match=message):
                        if case.startswith("fetchmany-"):
                            cursor.fetchmany(100)
                        else:
                            cursor.fetchall()
                    assert fetches == [100]
                    assert fetch_results == [1 if "-warning-" in case else 0]
                    assert rowsets == [100, 1]
                    assert "unbind" in events
                    if case == "fetchall-oversized-active-rowset":
                        row_bytes = sum(length + ct.sizeof(sql_len) for _, _, length in bindings)
                        # Above 200 rows FetchAll binds only 100, losing the oversized-but-bound case.
                        assert 100 < budget // row_bytes <= 200
                elif case in _FETCH_STATUS_CASES:
                    fetch_rows = (
                        (lambda: cursor.fetchmany(100))
                        if case.startswith("fetchmany-")
                        else cursor.fetchall
                    )
                    if case.endswith("error-count"):
                        with pytest.raises(ms.DatabaseError) as failure:
                            fetch_rows()
                        assert failure.value.sqlstate == "HY106"
                        assert fetch_results == [-1]
                    elif case.endswith("no-data-count"):
                        assert fetch_rows() == []
                        assert fetch_results == [100]
                    else:
                        rows = fetch_rows()
                        expected_count = 100 if case.startswith("fetchmany-") else count
                        assert [tuple(row) for row in rows] == [
                            (i, *expected) for i in range(expected_count)
                        ]
                        assert 1 in fetch_results
                    assert rowsets[-1] == 1
                    assert "unbind" in events
                elif case.endswith("-failure"):
                    error = (
                        RuntimeError
                        if case
                        in ("bind-failure", "partial-bind-failure", "partial-bind-cleanup-failure")
                        else ms.Error
                    )
                    with pytest.raises(error) as failure:
                        if case == "fetchmany-cleanup-failure":
                            cursor.fetchmany(100)
                        elif case == "arrow-cleanup-failure":
                            cursor.arrow_batch(64)
                        else:
                            cursor.fetchall()
                    if error is RuntimeError:
                        assert "Failed to bind column" in str(failure.value)
                    if case == "arrow-cleanup-failure":
                        assert fetches == [64]
                    elif case not in ("persistent-rows-fetched-failure", "rowset-reset-failure"):
                        assert fetches == [100]
                    if case in ("partial-bind-failure", "partial-bind-cleanup-failure"):
                        assert bindings[3][0] == 2
                    if persistent:
                        with pytest.raises(ms.ProgrammingError, match="failed binding cleanup"):
                            ddbc_bindings.DDBCSQLNumResultCols(cursor.hstmt)
                        with pytest.raises(ms.ProgrammingError, match="failed binding cleanup"):
                            cursor.fetchone()
                        lifetime = ddbc_bindings.module._test_retained_binding_storage(cursor.hstmt)
                        gc.collect()
                        assert lifetime(), "ODBC still holds pointers into this native storage"
                        if case == "paged-unbind-failure":
                            assert ct.string_at(text_binding[0], 2) == "x".encode("utf-16le")
                    if case == "parent-cleanup-failure":
                        cursor.close()
                        gc.collect()
                        assert "failed-free" in events
                        assert lifetime(), "failed statement free must retain its bound storage"
                        connection.close()
                        assert not lifetime(), "successful disconnect must release the storage"
                else:
                    rows = cursor.fetchall()
                    if case == "paged-text-growth":
                        assert len(rows) == count
                        for i, row in enumerate(rows):
                            text = "x" * 3998 + "\U0001f642" if i == 100 else "\u00e9"
                            assert tuple(row) == (str(i), *([text] * 7))
                        assert len(bindings) == 8
                        target = budget // (8 * (8002 + ct.sizeof(sql_len)))
                        assert rowsets == [100, target, 1]
                        remaining = (count - 100 + target - 1) // target
                        assert fetches == [100] + [target] * (remaining + 1)
                        assert "get-data" not in events
                        return
                    if case == "sparse-pages":
                        assert "get-data" not in events
                        assert len(rows) == count
                        for i, row in enumerate(rows):
                            assert tuple(row) == (i, *(["x" * 8000] * 8 if i == 101 else expected))
                        assert len(residency) == 1 and not isinstance(residency[0], OSError)
                        resident, available = residency[0]
                        assert resident < available // 4, residency
                    else:
                        assert [tuple(row) for row in rows] == [
                            (i, *expected) for i in range(count)
                        ]
                    assert cursor.fetchall() == []
            finally:
                for name, address in original_addresses.items():
                    pointers[name].value = address

            if persistent:
                cursor.close()
                assert not lifetime()
                if case != "parent-cleanup-failure":
                    with connection.cursor() as sibling:
                        sibling.execute("SELECT 42")
                        assert tuple(sibling.fetchone()) == (42,)
                return

            if (
                not case.startswith("overflow-")
                and case != "lob"
                and not case.endswith("-failure")
                and case not in _INVALID_ROW_COUNT_CASES
                and case not in _FETCH_STATUS_CASES
            ):
                ncols = len(columns) + 1
                first = bindings[:ncols]
                row_bytes = sum(length + ct.sizeof(sql_len) for _, _, length in first)
                target = max(1, min(1000, budget // row_bytes))
                initial = min(100, target)
                # An exhausted second fetchall may bind again; examine the first run.
                assert rowsets[0] == initial
                expected_sizes = [initial]
                if count >= initial and target > initial:
                    expected_sizes.append(target)
                    first_fetch = events.index("fetch")
                    second_bind = events.index("bind", first_fetch + 1)
                    assert "unbind" in events[first_fetch + 1 : second_bind]
                    assert bindings[ncols : 2 * ncols] == first
                assert rowsets[: len(expected_sizes)] == expected_sizes
                batches = 1 if count == 0 else 2 + max(0, (count - initial + target - 1) // target)
                subsequent = target if count >= initial else initial
                assert fetches[:batches] == [initial] + [subsequent] * (batches - 1)
                assert len(fetches) == batches + 1
                assert target * row_bytes <= budget or target == 1
                if case == "wide":
                    assert first[1][1:] == (-8, 16002)  # SQL_C_WCHAR, including terminator.
                elif case == "narrow":
                    width = 32001 if sys.platform != "win32" else 8001
                    assert first[1][1:] == (1, width)
                elif case == "oversized-row":
                    assert row_bytes > budget and initial == target == 1
            elif case == "lob":
                assert not bindings and not fetches
            cursor.execute("SELECT 42")
            assert tuple(cursor.fetchone()) == (42,)


if __name__ == "__main__":
    if sys.argv[1] == "repeat-cleanup":
        for _ in range(10):
            for failure in (
                "small",
                "partial-bind-failure",
                "persistent-unbind-failure",
                "parent-cleanup-failure",
            ):
                _run_case(failure)
    else:
        _run_case(sys.argv[1])
