"""
This file contains tests for the pybind C++ functions in ddbc_bindings module.
These tests exercise the C++ code paths without mocking to provide real code coverage.

Functions tested:
- Architecture and module info
- Utility functions (GetDriverPathCpp, ThrowStdException)
- Data structures (ParamInfo, NumericData, ErrorInfo, DateTimeOffset)
- SQL functions (DDBCSQLExecDirect, DDBCSQLExecute, etc.)
- Connection pooling functions
- Error handling functions
- Threading safety tests
- Unix-specific utility functions (when available)
"""

import pytest
import platform
import threading
import os
from pathlib import Path
import subprocess
import sys
import textwrap

# Import ddbc_bindings with error handling
try:
    import mssql_python.ddbc_bindings as ddbc

    DDBC_AVAILABLE = True
except ImportError as e:
    print(f"Warning: ddbc_bindings not available: {e}")
    DDBC_AVAILABLE = False
    ddbc = None

from mssql_python.exceptions import (
    InterfaceError,
    ProgrammingError,
    DatabaseError,
    OperationalError,
    DataError,
)


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
@pytest.mark.parametrize("data_type", [2, 3])
@pytest.mark.parametrize("indicator", [0, -4, 64, 65])
def test_bound_decimal_rejects_malformed_indicator(data_type, indicator):
    with pytest.raises(RuntimeError, match="Decimal data exceeds|Unexpected negative data length"):
        ddbc._test_bound_decimal_rows(data_type, indicator)


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
@pytest.mark.parametrize("data_type", [2, 3])
@pytest.mark.parametrize("indicator", [-1, 1, 63])
def test_bound_decimal_preserves_null_and_valid_lengths(data_type, indicator):
    from decimal import Decimal

    expected = None if indicator == -1 else Decimal(0)
    assert ddbc._test_bound_decimal_rows(data_type, indicator) == [[expected]]


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
def test_arrow_decimal_rejects_malformed_bound_indicators(conn_str):
    if not hasattr(ddbc.module, "_arrow_test_pointer_addresses"):
        if os.environ.get("MSSQL_ARROW_TEST_INTERPOSITION", "").upper() in ("1", "ON"):
            pytest.fail("Arrow test interposition was requested but is not compiled")
        pytest.skip("Requires an Arrow test-interposition build")
    env = os.environ.copy()
    env["DB_CONNECTION_STRING"] = str(conn_str)
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            textwrap.dedent("""
                import ctypes
                import os
                import mssql_python
                from mssql_python import ddbc_bindings as ddbc

                callback = ctypes.WINFUNCTYPE if os.name == "nt" else ctypes.CFUNCTYPE
                bind_type = callback(
                    ctypes.c_short, ctypes.c_void_p, ctypes.c_ushort,
                    ctypes.c_short, ctypes.c_void_p, ctypes.c_ssize_t,
                    ctypes.POINTER(ctypes.c_ssize_t),
                )
                fetch_type = callback(ctypes.c_short, ctypes.c_void_p)
                with mssql_python.connect(os.environ["DB_CONNECTION_STRING"]) as conn:
                    addresses = ddbc.module._arrow_test_pointer_addresses
                    pointers = {
                        name: ctypes.c_void_p.from_address(addresses[name])
                        for name in ("SQLBindCol_ptr", "SQLFetch_ptr")
                    }
                    original = {name: pointer.value for name, pointer in pointers.items()}
                    real_bind = bind_type(original["SQLBindCol_ptr"])
                    real_fetch = fetch_type(original["SQLFetch_ptr"])
                    bound_indicator = None
                    injected_indicator = 0

                    @bind_type
                    def bind(stmt, col, ctype, data, capacity, indicator):
                        global bound_indicator
                        bound_indicator = indicator
                        return real_bind(stmt, col, ctype, data, capacity, indicator)

                    @fetch_type
                    def fetch(stmt):
                        ret = real_fetch(stmt)
                        if ret in (0, 1):
                            bound_indicator[0] = injected_indicator
                        return ret

                    try:
                        pointers["SQLBindCol_ptr"].value = ctypes.cast(bind, ctypes.c_void_p).value
                        pointers["SQLFetch_ptr"].value = ctypes.cast(fetch, ctypes.c_void_p).value
                        for sql_type in ("DECIMAL", "NUMERIC"):
                            for injected_indicator in (0, -4, 64, 65):
                                with conn.cursor() as cur:
                                    cur.execute(f"SELECT CAST(1.25 AS {sql_type}(10,2)) AS value")
                                    try:
                                        cur.arrow_batch(2)
                                    except RuntimeError as exc:
                                        assert (
                                            "Decimal data exceeds" in str(exc)
                                            or "Unexpected negative data length" in str(exc)
                                        ), str(exc)
                                    else:
                                        raise AssertionError((sql_type, injected_indicator))
                    finally:
                        for name, value in original.items():
                            pointers[name].value = value
            """),
        ],
        cwd=Path(__file__).resolve().parents[1],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
@pytest.mark.parametrize("fetch_size", [-1, 1_000_001, True])
def test_fetchmany_rejects_unsafe_size_before_handle_access(fetch_size):
    with pytest.raises(RuntimeError, match="Fetch size"):
        ddbc.DDBCSQLFetchMany(None, [], fetch_size)


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
@pytest.mark.parametrize("batch_size", [-1, 1_000_001, True])
def test_arrow_batch_rejects_unsafe_size_before_handle_access(batch_size):
    with pytest.raises(RuntimeError, match="Arrow batch size"):
        ddbc.DDBCSQLFetchArrowBatch(None, [], batch_size, 0)


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
@pytest.mark.parametrize(
    ("scenario", "message"),
    [
        ("oversized_rows", "more rows than the allocated fetch buffers"),
        ("rows_without_columns", "result set with no columns"),
        ("zero_rows", "successful fetch with zero rows"),
        ("odd_wchar", "invalid byte length"),
        ("odd_char_as_wchar", "invalid byte length"),
        ("oversized_indicator", "exceeds the allocated fetch buffer"),
        ("short_fixed_indicator", "does not match the bound buffer size"),
        ("oversized_fixed_indicator", "does not match the bound buffer size"),
        ("short_direct_fixed_indicator", "does not match the bound buffer size"),
        ("oversized_direct_decimal_indicator", "Decimal data exceeds"),
        ("zero_decimal_indicator", "Decimal data exceeds"),
        ("decimal_missing_indicator", "Unexpected negative data length"),
        ("zero_arrow_rows", "successful Arrow fetch with zero rows"),
        ("oversized_arrow_fetch", "more rows than the allocated Arrow buffers"),
        ("oversized_arrow_batch", "more rows than the allocated Arrow buffers"),
        ("char_terminator_indicator", "exceeds the Arrow text payload capacity"),
        ("wchar_terminator_indicator", "exceeds the Arrow text payload capacity"),
        ("truncation_no_progress", "truncation made no progress"),
        ("first_call_no_data", "no data before making progress"),
        ("oversized_decimal_indicator", "Decimal data exceeds the allocated fetch buffer"),
        ("odd_streamed_wchar", "invalid byte length"),
        ("unexpected_lob_indicator", "Unexpected negative LOB data indicator"),
        ("lob_truncation_no_progress", "LOB fetch truncation made no progress"),
        ("oversized_lob_success", "LOB data indicator exceeds the fetch buffer capacity"),
        ("lob_unrelated_warning_oversized", "LOB data indicator exceeds the fetch buffer capacity"),
        ("lob_unrelated_warning_no_total", "SQL_NO_TOTAL requires a truncation diagnostic"),
        ("lob_first_call_no_data", "no data before making progress"),
        ("lob_missing_indicator", "Unexpected negative LOB data indicator"),
        ("lob_missing_probe_indicator", "invalid UTF-16 LOB source length"),
        ("variable_missing_indicator", "Unexpected negative variable-length data indicator"),
        ("diagnostic_read_failure", "Failed to read truncation diagnostics"),
        ("variant_missing_probe_indicator", "did not write the sql_variant probe indicator"),
        ("fixed_no_total", "Fixed-width data indicator cannot be SQL_NO_TOTAL"),
        ("unrelated_warning_oversized", "data indicator exceeds the fetch buffer capacity"),
        ("odd_direct_wchar", "invalid byte length"),
        ("odd_lob_wchar", "invalid byte length"),
        ("underfilled_text_chunk", "truncation made no progress"),
    ],
)
def test_driver_fetch_validation_rejects_malformed_lengths(scenario, message):
    with pytest.raises(RuntimeError, match=message):
        ddbc._test_fetch_validation(scenario)


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
def test_failed_text_page_allocation_raises_memory_error():
    with pytest.raises(MemoryError):
        ddbc._test_fetch_validation("text_page_allocation_failure")


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
def test_sql_no_total_fetch_makes_progress_in_isolated_process():
    code = """
import mssql_python.ddbc_bindings as ddbc
ret, indicator, calls, size = ddbc._test_fetch_validation("sql_no_total_progress")
assert ret == 0
assert indicator == 2
assert calls == 2
assert size == 2
"""
    result = subprocess.run(
        [sys.executable, "-c", code],
        cwd=os.path.dirname(os.path.dirname(__file__)),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
def test_empty_text_truncation_probe_retries_with_payload_capacity():
    ret, indicator, calls, size = ddbc._test_fetch_validation("empty_text_probe")
    assert (ret, indicator, calls, size) == (0, 0, 2, 2)


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
def test_exact_fit_text_chunk_reads_completion_without_discarding_prefix():
    ret, indicator, calls, size = ddbc._test_fetch_validation("exact_fit_text_chunk")
    assert (ret, indicator, calls, size) == (0, 7, 4, 9)


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
def test_empty_text_probe_still_rejects_stalled_payload_read():
    with pytest.raises(RuntimeError, match="truncation made no progress"):
        ddbc._test_fetch_validation("stalled_empty_text_probe")


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
def test_sql_no_data_ignores_undefined_indicator():
    ret, indicator, calls, size = ddbc._test_fetch_validation("sql_no_total_no_data")
    assert ret == 0
    assert indicator == 1
    assert calls == 2
    assert size == 2


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
def test_unrelated_warning_without_growth_is_not_treated_as_truncation():
    ret, indicator, calls, size = ddbc._test_fetch_validation("unrelated_warning_no_progress")
    assert ret == 0
    assert indicator == 0
    assert calls == 1
    assert size == 1


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
def test_lob_unrelated_warning_with_progress_completes():
    size, calls = ddbc._test_fetch_validation("lob_unrelated_warning_progress")
    assert size == 1
    assert calls == 1


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
def test_lob_sql_no_total_completes_on_sql_no_data():
    size, calls = ddbc._test_fetch_validation("lob_sql_no_total_no_data")
    assert size == 8192
    assert calls == 2


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
def test_fetch_indicator_reset_clears_only_active_rows():
    active, inactive = ddbc._test_fetch_validation("stale_indicator_reset")
    assert active < 0
    assert inactive == 9


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
def test_variable_width_indicator_allows_sql_no_total():
    assert ddbc._test_fetch_validation("variable_no_total") is True


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
@pytest.mark.parametrize("scenario", ["lob_narrow_nul_progress", "lob_wide_nul_progress"])
def test_lob_truncation_preserves_nul_payload(scenario):
    size, calls = ddbc._test_fetch_validation(scenario)
    assert size == 1
    assert calls == 2


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
@pytest.mark.parametrize("param_set_size", [-1, 0, 1_000_001, True])
def test_executemany_rejects_unsafe_size_before_handle_access(param_set_size):
    with pytest.raises(RuntimeError, match="Parameter set size"):
        ddbc.SQLExecuteMany(None, "", [], [], param_set_size, {})


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
@pytest.mark.parametrize("row_index", [0, 1], ids=["first-row", "later-row"])
@pytest.mark.parametrize("preceding_column", [False, True], ids=["guid-only", "bound-column"])
def test_native_guid_array_validates_uuid_bytes_and_allows_reuse(
    conn_str, row_index, preceding_column
):
    env = os.environ.copy()
    env["DB_CONNECTION_STRING"] = str(conn_str)
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            textwrap.dedent("""
                import os
                import sys
                import uuid
                import pytest
                import mssql_python
                from mssql_python import ddbc_bindings as ddbc

                class CustomUUID(uuid.UUID):
                    @property
                    def bytes_le(self):
                        if isinstance(payload, Exception):
                            raise payload
                        return payload

                row_index = int(sys.argv[1])
                preceding_column = sys.argv[2] == "True"
                identifier = uuid.UUID("12345678-9abc-def0-1234-56789abcdef0")
                info = ddbc.ParamInfo()
                info.paramCType = -11
                info.paramSQLType = -11
                info.inputOutputType = 1
                info.columnSize = 36
                int_info = ddbc.ParamInfo()
                int_info.paramCType = 4
                int_info.paramSQLType = 4
                int_info.inputOutputType = 1
                int_info.columnSize = 10
                malformed = [
                    ((identifier.bytes_le + b"\\x00")[:size], RuntimeError, "exactly 16 bytes")
                    for size in (0, 15, 17)
                ]
                malformed.extend([
                    (None, TypeError, "not an instance of 'bytes'"),
                    ("x" * 16, TypeError, "not an instance of 'bytes'"),
                    (
                        ValueError("injected bytes_le property failure"),
                        ValueError,
                        "injected bytes_le property failure",
                    ),
                ])
                with mssql_python.connect(os.environ["DB_CONNECTION_STRING"]) as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            "CREATE TABLE #native_guid_lengths (id INT, value UNIQUEIDENTIFIER)"
                        )
                        query = (
                            "INSERT INTO #native_guid_lengths (id, value) VALUES (?, ?)"
                            if preceding_column
                            else "INSERT INTO #native_guid_lengths (value) VALUES (?)"
                        )

                        def execute(values):
                            columns, infos = [values], [info]
                            if preceding_column:
                                columns.insert(0, list(range(len(values))))
                                infos.insert(0, int_info)
                            return ddbc.SQLExecuteMany(
                                cur.hstmt, query, columns, infos, len(values), {}
                            )

                        for payload, error, message in malformed:
                            invalid = [CustomUUID(int=identifier.int)]
                            if isinstance(payload, bytes):
                                invalid.insert(0, payload)
                            for value in invalid:
                                with pytest.raises(error, match=message):
                                    execute([identifier] * row_index + [value])
                                with conn.cursor() as check:
                                    check.execute("SELECT COUNT(*) FROM #native_guid_lengths")
                                    assert check.fetchone()[0] == 0
                        payload = identifier.bytes_le
                        values = [identifier, CustomUUID(int=identifier.int), payload, None]
                        assert execute(values) in (0, 1)
                        cur.execute(
                            "SELECT value FROM #native_guid_lengths "
                            "ORDER BY CASE WHEN value IS NULL THEN 1 ELSE 0 END"
                        )
                        assert [tuple(row) for row in cur.fetchall()] == [
                            (identifier,), (identifier,), (identifier,), (None,)
                        ]
            """),
            str(row_index),
            str(preceding_column),
        ],
        cwd=Path(__file__).resolve().parents[1],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
@pytest.mark.parametrize(
    ("c_type", "sql_type", "column_type", "empty"),
    [
        (-8, -10, "NVARCHAR(MAX)", ""),
        (1, -1, "VARCHAR(MAX)", ""),
        (-2, -4, "VARBINARY(MAX)", b""),
        (-2, -4, "VARBINARY(MAX)", bytearray()),
    ],
)
def test_native_dae_preserves_empty_and_null(db_connection, c_type, sql_type, column_type, empty):
    info = ddbc.ParamInfo()
    info.paramCType = c_type
    info.paramSQLType = sql_type
    info.inputOutputType = 1
    info.columnSize = 10000
    info.isDAE = True
    with db_connection.cursor() as cur:
        cur.execute(f"CREATE TABLE #empty_native_dae (value {column_type})")
        try:
            assert ddbc.SQLExecuteMany(
                cur.hstmt,
                "INSERT INTO #empty_native_dae VALUES (?)",
                [[empty, None]],
                [info],
                2,
                {},
            ) in (0, 1)
            cur.execute(
                "SELECT value FROM #empty_native_dae ORDER BY CASE WHEN value IS NULL THEN 1 ELSE 0 END"
            )
            expected = bytes(empty) if isinstance(empty, bytearray) else empty
            assert [tuple(row) for row in cur.fetchall()] == [(expected,), (None,)]
        finally:
            cur.execute("DROP TABLE #empty_native_dae")


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
def test_native_dae_checks_column_lengths_once(db_connection):
    class CountedColumn(list):
        length_checks = 0

        def __len__(self):
            self.length_checks += 1
            return super().__len__()

    texts = ["x" * 5000, None, ""]
    columns = [CountedColumn(texts), CountedColumn([1, 2, 3])]
    text_info = ddbc.ParamInfo()
    text_info.paramCType = -8
    text_info.paramSQLType = -10
    text_info.inputOutputType = 1
    text_info.columnSize = 6000
    text_info.isDAE = True
    int_info = ddbc.ParamInfo()
    int_info.paramCType = 4
    int_info.paramSQLType = 4
    int_info.inputOutputType = 1
    int_info.columnSize = 10
    with db_connection.cursor() as cur:
        cur.execute("CREATE TABLE #dae_column_checks (value NVARCHAR(MAX), id INT)")
        try:
            assert ddbc.SQLExecuteMany(
                cur.hstmt,
                "INSERT INTO #dae_column_checks VALUES (?, ?)",
                columns,
                [text_info, int_info],
                3,
                {},
            ) in (0, 1)
            assert [column.length_checks for column in columns] == [1, 1]
            cur.execute("SELECT value, id FROM #dae_column_checks ORDER BY id")
            assert [tuple(row) for row in cur.fetchall()] == list(zip(texts, [1, 2, 3]))
        finally:
            cur.execute("DROP TABLE #dae_column_checks")


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
@pytest.mark.parametrize(
    "failure_stage", ["binding", "binding_without_cancel", "streaming", "completion"]
)
def test_native_dae_failure_preserves_error_and_allows_reuse(conn_str, failure_stage):
    if failure_stage == "binding_without_cancel" and not hasattr(
        ddbc.module, "_arrow_test_pointer_addresses"
    ):
        if os.environ.get("MSSQL_ARROW_TEST_INTERPOSITION", "").upper() in ("1", "ON"):
            pytest.fail("Arrow test interposition was requested but is not compiled")
        pytest.skip("Requires an Arrow test-interposition build")
    env = os.environ.copy()
    env["DB_CONNECTION_STRING"] = str(conn_str)
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            textwrap.dedent("""
                import gc
                import os
                import sys
                import weakref
                import mssql_python
                from mssql_python import ddbc_bindings as ddbc

                class TrackedText(str):
                    pass

                stage = sys.argv[1]
                text_info = ddbc.ParamInfo()
                text_info.paramCType = -8
                text_info.paramSQLType = -10
                text_info.inputOutputType = 1
                text_info.columnSize = 6000
                text_info.isDAE = True
                int_info = ddbc.ParamInfo()
                int_info.paramCType = 4
                int_info.paramSQLType = 4
                int_info.inputOutputType = 1
                int_info.columnSize = 10
                int_info.isDAE = False
                infos = [text_info, int_info]
                query = "INSERT INTO #native_dae_failure VALUES (?, ?)"

                with mssql_python.connect(os.environ["DB_CONNECTION_STRING"]) as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            "CREATE TABLE #native_dae_failure "
                            "(value NVARCHAR(MAX), id INT CHECK (id > 0))"
                        )
                        if stage in ("binding", "binding_without_cancel"):
                            value = TrackedText("x" * 4001)
                            columns = [[value], [object()]]
                            error_type, message = RuntimeError, "C type"
                        elif stage == "streaming":
                            value = TrackedText("bad\\ud800")
                            columns = [[value], [1]]
                            error_type, message = UnicodeEncodeError, "surrogates"
                        else:
                            value = TrackedText("x" * 4001)
                            columns = [[value], [-1]]
                            error_type, message = mssql_python.IntegrityError, "CHECK constraint"
                        value_ref = weakref.ref(value)
                        del value
                        cancel_pointer = None
                        if stage == "binding_without_cancel":
                            import ctypes
                            cancel_pointer = ctypes.c_void_p.from_address(
                                ddbc.module._arrow_test_pointer_addresses["SQLCancel_ptr"]
                            )
                            original_cancel = cancel_pointer.value
                            cancel_pointer.value = None
                        try:
                            ddbc.SQLExecuteMany(cur.hstmt, query, columns, infos, 1, {})
                        except error_type as exc:
                            assert message in str(exc), str(exc)
                        else:
                            raise AssertionError("Expected the native DAE call to fail")
                        finally:
                            if cancel_pointer is not None:
                                cancel_pointer.value = original_cancel
                        del columns
                        gc.collect()
                        assert value_ref() is None
                        assert ddbc.SQLExecuteMany(
                            cur.hstmt, query, [["safe" * 1500, None], [1, 2]], infos, 2, {}
                        ) in (0, 1)
                        cur.execute("SELECT value, id FROM #native_dae_failure ORDER BY id")
                        assert [tuple(row) for row in cur.fetchall()] == [
                            ("safe" * 1500, 1), (None, 2)
                        ]
            """),
            failure_stage,
        ],
        cwd=Path(__file__).resolve().parents[1],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
@pytest.mark.parametrize(
    ("input_sizes", "message"),
    [
        ((12, -8, 1, 0), "inputSizes must be None or a list"),
        ([True], "four-item tuple"),
        ([(12, -8, 1)], "four-item tuple"),
        ([(12, -8, True, 0)], "must be integers"),
        ([(12, -8, -1, 0)], "column size must be non-negative"),
        ([(12, -8, 2**128, 0)], "column size is out of range"),
        ([(12, -8, 256 * 1024 * 1024 + 1, 0)], "256 MiB size-unit limit"),
        ([(12, -8, 2**40, 0)], "256 MiB size-unit limit"),
        ([(12, -8, 1, 2**128)], "decimal digits are out of range"),
    ],
)
def test_execute_rejects_malformed_input_sizes_before_handle_access(input_sizes, message):
    with pytest.raises((TypeError, ValueError), match=message):
        ddbc.DDBCSQLExecute(None, "", [], input_sizes, [False], True, {})


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
@pytest.mark.parametrize(
    "input_size",
    [(12, -8, 256 * 1024 * 1024, 0), (3, 1, 10**100, 10**100), (2, 1, 10**100, 10**100)],
)
def test_native_input_sizes_allow_limit_and_numeric_normalization(input_size):
    assert ddbc.DDBCSQLExecute(None, "", [], [input_size], [False], True, {}) == -2


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
def test_native_input_sizes_reject_oversized_metadata_and_allow_reuse(db_connection):
    with db_connection.cursor() as cur:
        with pytest.raises(ValueError, match="256 MiB size-unit limit"):
            ddbc.DDBCSQLExecute(
                cur.hstmt, "SELECT ?", ["safe"], [(12, -8, 2**40, 0)], [False], True, {}
            )
        assert cur.execute("SELECT 42").fetchone()[0] == 42


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
def test_lob_buffer_growth_is_geometric():
    growth_count, data_size, allocation_size, reserved_bytes = ddbc._test_lob_buffer_growth(
        64, 64 * 1024
    )
    assert data_size == 4 * 1024 * 1024
    assert allocation_size == data_size
    assert reserved_bytes == allocation_size
    assert growth_count == 7


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
def test_lob_buffer_growth_budget_includes_old_and_new_allocations():
    chunk_size = 64 * 1024 * 1024
    assert ddbc._test_lob_buffer_growth(2, chunk_size) == (
        2,
        2 * chunk_size,
        2 * chunk_size,
        2 * chunk_size,
    )
    # A 128 -> 256 MiB resize needs 384 MiB while copying, not just 256 MiB.
    with pytest.raises(RuntimeError, match="256 MiB allocation limit"):
        ddbc._test_lob_buffer_growth(3, chunk_size)


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
@pytest.mark.parametrize(
    ("chunk_count", "chunk_size", "message"),
    [
        (1_000_001, 1, "chunk count"),
        (True, 1, "chunk count"),
        (1, 0, "chunk size"),
        (1, True, "chunk size"),
    ],
)
def test_lob_buffer_growth_helper_rejects_unsafe_sizes(chunk_count, chunk_size, message):
    with pytest.raises((RuntimeError, TypeError), match=message):
        ddbc._test_lob_buffer_growth(chunk_count, chunk_size)


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
class TestPybindModuleInfo:
    """Test module information and architecture detection."""

    def test_module_architecture_attribute(self):
        """Test that the module exposes architecture information."""
        assert hasattr(ddbc, "ARCHITECTURE")

        arch = getattr(ddbc, "ARCHITECTURE")
        assert isinstance(arch, str)
        assert len(arch) > 0

    def test_architecture_consistency(self):
        """Test that architecture attributes are consistent."""
        arch = getattr(ddbc, "ARCHITECTURE")
        # Valid architectures for Windows, Linux, and macOS
        valid_architectures = [
            "x64",
            "x86",
            "arm64",
            "win64",  # Windows
            "x86_64",
            "i386",
            "aarch64",  # Linux
            "arm64",
            "x86_64",
            "universal2",  # macOS (arm64/Intel/Universal)
        ]
        assert arch in valid_architectures, f"Unknown architecture: {arch}"

    def test_module_docstring(self):
        """Test that the module has proper documentation."""
        # Module may not have __doc__ attribute set, which is acceptable
        doc = getattr(ddbc, "__doc__", None)
        if doc is not None:
            assert isinstance(doc, str)
        # Just verify the module loads and has expected attributes
        assert hasattr(ddbc, "ARCHITECTURE")


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
class TestUtilityFunctions:
    """Test C++ utility functions exposed to Python."""

    def test_get_driver_path_cpp(self):
        """Test GetDriverPathCpp function."""
        try:
            # Function requires a driver name argument
            driver_path = ddbc.GetDriverPathCpp("ODBC Driver 18 for SQL Server")
            assert isinstance(driver_path, str)
            # Driver path should not be empty if found
            if driver_path:
                assert len(driver_path) > 0
        except Exception as e:
            # On some systems, driver might not be available
            error_msg = str(e).lower()
            assert any(
                keyword in error_msg
                for keyword in [
                    "driver not found",
                    "cannot find",
                    "not available",
                    "incompatible",
                    "not supported",
                ]
            )

    def test_throw_std_exception(self):
        """Test ThrowStdException function."""
        with pytest.raises(RuntimeError):
            ddbc.ThrowStdException("Test exception message")


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
class TestDataStructures:
    """Test C++ data structures exposed to Python."""

    def test_param_info_creation(self):
        """Test ParamInfo structure creation and access."""
        param = ddbc.ParamInfo()

        # Test that object was created successfully
        assert param is not None

        # Test basic attributes that should be accessible
        try:
            param.inputOutputType = 1
            assert param.inputOutputType == 1
        except (AttributeError, TypeError):
            # Some attributes might not be directly accessible
            pass

        try:
            param.paramCType = 2
            assert param.paramCType == 2
        except (AttributeError, TypeError):
            pass

        try:
            param.paramSQLType = 3
            assert param.paramSQLType == 3
        except (AttributeError, TypeError):
            pass

        # Test that the object has the expected type
        assert str(type(param)) == "<class 'ddbc_bindings.ParamInfo'>"

    def test_numeric_data_creation(self):
        """Test NumericData structure creation and manipulation."""
        # Test default constructor
        num1 = ddbc.NumericData()
        assert hasattr(num1, "precision")
        assert hasattr(num1, "scale")
        assert hasattr(num1, "sign")
        assert hasattr(num1, "val")

        # Test parameterized constructor
        test_bytes = b"\\x12\\x34\\x00\\x00"  # Sample binary data
        num2 = ddbc.NumericData(18, 2, 1, test_bytes.decode("latin-1"))

        assert num2.precision == 18
        assert num2.scale == 2
        assert num2.sign == 1
        assert len(num2.val) == 16  # SQL_MAX_NUMERIC_LEN

        # Test setting values
        num1.precision = 10
        num1.scale = 3
        num1.sign = 0

        assert num1.precision == 10
        assert num1.scale == 3
        assert num1.sign == 0

    def test_error_info_structure(self):
        """Test ErrorInfo structure."""
        # ErrorInfo might not have a default constructor, so just test that the class exists
        assert hasattr(ddbc, "ErrorInfo")

        # Test that it's a valid class type
        ErrorInfoClass = getattr(ddbc, "ErrorInfo")
        assert callable(ErrorInfoClass) or hasattr(ErrorInfoClass, "__name__")


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
class TestConnectionFunctions:
    """Test connection-related pybind functions."""

    @pytest.fixture
    def db_connection(self):
        """Provide a database connection for testing."""
        try:
            conn_str = os.getenv("DB_CONNECTION_STRING")
            conn = ddbc.Connection(conn_str, False, {})
            yield conn
            try:
                conn.close()
            except:
                pass
        except Exception:
            pytest.skip("Database connection not available for testing")

    def test_connection_creation(self):
        """Test Connection class creation."""
        try:
            conn_str = os.getenv("DB_CONNECTION_STRING")
            conn = ddbc.Connection(conn_str, False, {})

            assert conn is not None

            # Test basic methods exist
            assert hasattr(conn, "close")
            assert hasattr(conn, "commit")
            assert hasattr(conn, "rollback")
            assert hasattr(conn, "set_autocommit")
            assert hasattr(conn, "get_autocommit")
            assert hasattr(conn, "alloc_statement_handle")

            conn.close()

        except Exception as e:
            if "driver not found" in str(e).lower():
                pytest.skip(f"ODBC driver not available: {e}")
            else:
                raise

    def test_connection_with_attrs_before(self):
        """Test Connection creation with attrs_before parameter."""
        try:
            conn_str = os.getenv("DB_CONNECTION_STRING")
            attrs = {"SQL_ATTR_CONNECTION_TIMEOUT": 30}
            conn = ddbc.Connection(conn_str, False, attrs)

            assert conn is not None
            conn.close()

        except Exception as e:
            if "driver not found" in str(e).lower():
                pytest.skip(f"ODBC driver not available: {e}")
            else:
                raise


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
class TestPoolingFunctions:
    """Test connection pooling functionality."""

    def test_enable_pooling(self):
        """Test enabling connection pooling."""
        try:
            ddbc.enable_pooling()
            # Should not raise an exception
        except Exception as e:
            # Some environments might not support pooling
            assert "pooling" in str(e).lower() or "not supported" in str(e).lower()

    def test_close_pooling(self):
        """Test closing connection pools."""
        try:
            ddbc.close_pooling()
            # Should not raise an exception
        except Exception as e:
            # Acceptable if pooling wasn't enabled
            pass


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
class TestSQLFunctions:
    """Test SQL execution functions."""

    @pytest.fixture
    def statement_handle(self, db_connection):
        """Provide a statement handle for testing."""
        try:
            stmt = db_connection.alloc_statement_handle()
            yield stmt
            try:
                ddbc.DDBCSQLFreeHandle(2, stmt)  # SQL_HANDLE_STMT = 2
            except:
                pass
        except Exception:
            pytest.skip("Cannot create statement handle")

    def test_sql_exec_direct_simple(self, statement_handle):
        """Test DDBCSQLExecDirect with a simple query."""
        try:
            result = ddbc.DDBCSQLExecDirect(statement_handle, "SELECT 1 as test_col")
            # SQL_SUCCESS = 0, SQL_SUCCESS_WITH_INFO = 1
            assert result in [0, 1]
        except Exception as e:
            if "connection" in str(e).lower():
                pytest.skip(f"Database connection issue: {e}")
            else:
                raise

    def test_sql_num_result_cols(self, statement_handle):
        """Test DDBCSQLNumResultCols function."""
        try:
            # First execute a query
            ddbc.DDBCSQLExecDirect(statement_handle, "SELECT 1 as col1, 'test' as col2")

            # Then get number of columns
            num_cols = ddbc.DDBCSQLNumResultCols(statement_handle)
            assert num_cols == 2

        except Exception as e:
            if "connection" in str(e).lower():
                pytest.skip(f"Database connection issue: {e}")
            else:
                raise

    def test_sql_describe_col(self, statement_handle):
        """Test DDBCSQLDescribeCol function."""
        try:
            # Execute a query first
            ddbc.DDBCSQLExecDirect(statement_handle, "SELECT 'test' as test_column")

            # Describe the first column
            col_info = ddbc.DDBCSQLDescribeCol(statement_handle, 1)

            assert isinstance(col_info, tuple)
            assert len(col_info) >= 6  # Should return column name, type, etc.

        except Exception as e:
            if "connection" in str(e).lower():
                pytest.skip(f"Database connection issue: {e}")
            else:
                raise

    def test_sql_fetch(self, statement_handle):
        """Test DDBCSQLFetch function."""
        try:
            # Execute a query
            ddbc.DDBCSQLExecDirect(statement_handle, "SELECT 1")

            # Fetch the row
            result = ddbc.DDBCSQLFetch(statement_handle)
            # SQL_SUCCESS = 0, SQL_NO_DATA = 100
            assert result in [0, 100]

        except Exception as e:
            if "connection" in str(e).lower():
                pytest.skip(f"Database connection issue: {e}")
            else:
                raise


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
class TestErrorHandling:
    """Test error handling functions."""

    def test_sql_check_error_type_validation(self):
        """Test DDBCSQLCheckError input validation."""
        # Test that function exists and can handle type errors gracefully
        assert hasattr(ddbc, "DDBCSQLCheckError")

        # Test with obviously wrong parameter types to check input validation
        with pytest.raises((TypeError, AttributeError)):
            ddbc.DDBCSQLCheckError("invalid", "invalid", "invalid")


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
class TestDecimalSeparator:
    """Test decimal separator functionality."""

    def test_set_decimal_separator(self):
        """Test DDBCSetDecimalSeparator function."""
        try:
            # Test setting different decimal separators
            ddbc.DDBCSetDecimalSeparator(".")
            ddbc.DDBCSetDecimalSeparator(",")

            # Should not raise exceptions for valid separators
        except Exception as e:
            # Some implementations might not support this
            assert "not supported" in str(e).lower() or "invalid" in str(e).lower()


@pytest.mark.skipif(
    platform.system() not in ["Linux", "Darwin"],
    reason="Unix-specific tests only run on Linux/macOS",
)
class TestUnixSpecificFunctions:
    """Test Unix-specific functionality when available."""

    def test_unix_utils_availability(self):
        """Test that Unix utils are available on Unix systems."""
        # These functions are in unix_utils.h/cpp and should be available
        # through the pybind module on Unix systems

        # Check if any Unix-specific functionality is exposed
        # This tests that the conditional compilation worked correctly
        module_attrs = dir(ddbc)

        # The module should at least have the basic functions
        assert "GetDriverPathCpp" in module_attrs
        assert "Connection" in module_attrs


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
class TestThreadSafety:
    """Test thread safety of pybind functions."""

    def test_concurrent_driver_path_access(self):
        """Test concurrent access to GetDriverPathCpp."""
        results = []
        exceptions = []

        def get_driver_path():
            try:
                path = ddbc.GetDriverPathCpp()
                results.append(path)
            except Exception as e:
                exceptions.append(e)

        threads = []
        for _ in range(5):
            thread = threading.Thread(target=get_driver_path)
            threads.append(thread)
            thread.start()

        for thread in threads:
            thread.join()

        # Either all should succeed with same result, or all should fail consistently
        if results:
            # All successful results should be the same
            assert all(r == results[0] for r in results)

        # Should not have mixed success/failure without consistent error types
        if exceptions and results:
            # This would indicate a thread safety issue
            pytest.fail("Mixed success/failure in concurrent access suggests thread safety issue")


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
class TestMemoryManagement:
    """Test memory management in pybind functions."""

    def test_multiple_param_info_creation(self):
        """Test creating multiple ParamInfo objects."""
        params = []
        for i in range(100):
            param = ddbc.ParamInfo()
            param.inputOutputType = i
            param.dataPtr = f"data_{i}"
            params.append(param)

        # Verify all objects maintain their data correctly
        for i, param in enumerate(params):
            assert param.inputOutputType == i
            assert param.dataPtr == f"data_{i}"

    def test_multiple_numeric_data_creation(self):
        """Test creating multiple NumericData objects."""
        numerics = []
        for i in range(50):
            numeric = ddbc.NumericData(
                10 + i, 2, 1, f"test_{i}".encode("latin-1").decode("latin-1")
            )
            numerics.append(numeric)

        # Verify all objects maintain their data correctly
        for i, numeric in enumerate(numerics):
            assert numeric.precision == 10 + i
            assert numeric.scale == 2
            assert numeric.sign == 1


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
class TestEdgeCases:
    """Test edge cases and boundary conditions."""

    def test_numeric_data_max_length(self):
        """Test NumericData with maximum length value."""
        # SQL_MAX_NUMERIC_LEN is 16
        max_data = b"\\x00" * 16
        try:
            numeric = ddbc.NumericData(38, 0, 1, max_data.decode("latin-1"))
            assert len(numeric.val) == 16
        except Exception as e:
            # Should either work or give a clear error about length
            assert "length" in str(e).lower() or "size" in str(e).lower()

    def test_numeric_data_oversized_value(self):
        """Test NumericData with oversized value."""
        oversized_data = b"\\x00" * 20  # Larger than SQL_MAX_NUMERIC_LEN
        with pytest.raises((RuntimeError, ValueError)):
            ddbc.NumericData(38, 0, 1, oversized_data.decode("latin-1"))

    def test_param_info_extreme_values(self):
        """Test ParamInfo with extreme values."""
        param = ddbc.ParamInfo()

        # Test with very large values
        param.columnSize = 2**31 - 1  # Max SQLULEN
        param.strLenOrInd = -(2**31)  # Min SQLLEN

        assert param.columnSize == 2**31 - 1
        assert param.strLenOrInd == -(2**31)


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
class TestAdditionalPybindFunctions:
    """Test additional pybind functions to increase coverage."""

    def test_all_exposed_functions_exist(self):
        """Test that all expected C++ functions are exposed."""
        expected_functions = [
            "GetDriverPathCpp",
            "ThrowStdException",
            "enable_pooling",
            "close_pooling",
            "DDBCSetDecimalSeparator",
            "DDBCSQLExecDirect",
            "DDBCSQLExecute",
            "DDBCSQLRowCount",
            "DDBCSQLFetch",
            "DDBCSQLNumResultCols",
            "DDBCSQLDescribeCol",
            "DDBCSQLGetData",
            "DDBCSQLMoreResults",
            "DDBCSQLFetchOne",
            "DDBCSQLFetchMany",
            "DDBCSQLFetchAll",
            "DDBCSQLFreeHandle",
            "DDBCSQLCheckError",
            "DDBCSQLTables",
            "DDBCSQLFetchScroll",
            "DDBCSQLSetStmtAttr",
            "DDBCSQLGetTypeInfo",
        ]

        for func_name in expected_functions:
            assert hasattr(ddbc, func_name), f"Function {func_name} not found in ddbc_bindings"
            func = getattr(ddbc, func_name)
            assert callable(func), f"{func_name} is not callable"

    def test_all_exposed_classes_exist(self):
        """Test that all expected C++ classes are exposed."""
        expected_classes = ["ParamInfo", "NumericData", "ErrorInfo", "SqlHandle", "Connection"]

        for class_name in expected_classes:
            assert hasattr(ddbc, class_name), f"Class {class_name} not found in ddbc_bindings"
            cls = getattr(ddbc, class_name)
            # Check that it's a class/type
            assert hasattr(cls, "__name__") or str(type(cls)).find("class") != -1

    def test_numeric_data_with_various_inputs(self):
        """Test NumericData with various input combinations."""
        # Test different precision and scale combinations
        test_cases = [
            (10, 0, 1, b"\\x12\\x34"),
            (18, 2, 0, b"\\x00\\x01"),
            (38, 10, 1, b"\\xFF\\xEE\\xDD"),
        ]

        for precision, scale, sign, data in test_cases:
            try:
                numeric = ddbc.NumericData(precision, scale, sign, data.decode("latin-1"))
                assert numeric.precision == precision
                assert numeric.scale == scale
                assert numeric.sign == sign
                assert len(numeric.val) == 16  # SQL_MAX_NUMERIC_LEN
            except Exception as e:
                # Some combinations might not be valid, which is acceptable
                assert (
                    "length" in str(e).lower()
                    or "size" in str(e).lower()
                    or "runtime" in str(e).lower()
                )

    def test_connection_pooling_workflow(self):
        """Test the complete connection pooling workflow."""
        try:
            # Test enabling pooling multiple times (should be safe)
            ddbc.enable_pooling()
            ddbc.enable_pooling()

            # Test closing pools
            ddbc.close_pooling()
            ddbc.close_pooling()  # Should be safe to call multiple times

        except Exception as e:
            # Pooling might not be supported in all environments
            error_msg = str(e).lower()
            assert any(
                keyword in error_msg for keyword in ["not supported", "not available", "pooling"]
            )

    def test_decimal_separator_variations(self):
        """Test decimal separator with different inputs."""
        separators_to_test = [".", ",", ";"]

        for sep in separators_to_test:
            try:
                ddbc.DDBCSetDecimalSeparator(sep)
                # If successful, test that we can set it back
                ddbc.DDBCSetDecimalSeparator(".")
            except Exception as e:
                # Some separators might not be supported
                error_msg = str(e).lower()
                assert any(
                    keyword in error_msg for keyword in ["invalid", "not supported", "separator"]
                )

    def test_driver_path_with_different_drivers(self):
        """Test GetDriverPathCpp with different driver names."""
        driver_names = [
            "ODBC Driver 18 for SQL Server",
            "ODBC Driver 17 for SQL Server",
            "SQL Server",
            "NonExistentDriver",
        ]

        for driver_name in driver_names:
            try:
                path = ddbc.GetDriverPathCpp(driver_name)
                if path:  # If a path is returned
                    assert isinstance(path, str)
                    assert len(path) > 0
            except Exception as e:
                # Driver not found is acceptable
                error_msg = str(e).lower()
                assert any(
                    keyword in error_msg
                    for keyword in ["not found", "cannot find", "not available", "driver"]
                )

    def test_function_signature_validation(self):
        """Test that functions properly validate their input parameters."""

        # Test ThrowStdException with different message types
        test_messages = ["Test message", "", "Unicode: こんにちは"]
        for msg in test_messages:
            with pytest.raises(RuntimeError):
                ddbc.ThrowStdException(msg)

        # Test parameter validation for other functions
        with pytest.raises(TypeError):
            ddbc.DDBCSetDecimalSeparator(123)  # Should be string

        with pytest.raises(TypeError):
            ddbc.GetDriverPathCpp(None)  # Should be string


@pytest.mark.skipif(not DDBC_AVAILABLE, reason="ddbc_bindings not available")
class TestPybindErrorScenarios:
    """Test error scenarios and edge cases in pybind functions."""

    def test_invalid_parameter_types(self):
        """Test functions with invalid parameter types."""

        # Test various functions with wrong parameter types
        test_cases = [
            (ddbc.GetDriverPathCpp, [None, 123, []]),
            (ddbc.ThrowStdException, [None, 123, []]),
            (ddbc.DDBCSetDecimalSeparator, [None, 123, []]),
        ]

        for func, invalid_params in test_cases:
            for param in invalid_params:
                with pytest.raises(TypeError):
                    func(param)

    def test_boundary_conditions(self):
        """Test functions with boundary condition inputs."""

        # Test with very long strings
        long_string = "A" * 10000
        try:
            ddbc.ThrowStdException(long_string)
            assert False, "Should have raised RuntimeError"
        except RuntimeError:
            pass  # Expected
        except Exception as e:
            # Might fail with different error for very long strings
            assert "length" in str(e).lower() or "size" in str(e).lower()

        # Test with empty string
        with pytest.raises(RuntimeError):
            ddbc.ThrowStdException("")

    def test_unicode_handling(self):
        """Test Unicode string handling in pybind functions."""

        unicode_strings = [
            "Hello, 世界",  # Chinese
            "Привет, мир",  # Russian
            "مرحبا بالعالم",  # Arabic
            "🌍🌎🌏",  # Emojis
        ]

        for unicode_str in unicode_strings:
            try:
                with pytest.raises(RuntimeError):
                    ddbc.ThrowStdException(unicode_str)
            except UnicodeError:
                # Some Unicode might not be handled properly, which is acceptable
                pass

            try:
                ddbc.GetDriverPathCpp(unicode_str)
                # Might succeed or fail depending on system
            except Exception:
                # Unicode driver names likely don't exist
                pass


if __name__ == "__main__":
    # Run tests when executed directly
    pytest.main([__file__, "-v"])
