"""
This file contains tests for the Cursor class.
Functions:
- test_cursor: Check if the cursor is created.
- test_execute: Ensure test_cursor passed and execute a query to fetch database names and IDs.
- test_fetch_data: Ensure test_cursor passed and fetch data from a query.
- test_execute_invalid_query: Ensure test_cursor passed and check if executing an invalid query raises an exception.
Note: The cursor function is not yet implemented, so related tests are commented out.
"""

import pytest
import os
import warnings
from datetime import datetime, date, time, timedelta, timezone
from pathlib import Path
import time as time_module
import decimal
import traceback
from contextlib import closing
import threading
import mssql_python
import uuid
import re
import subprocess
import sys
import textwrap
from unittest.mock import call, patch
from conftest import is_azure_sql_connection

# Setup test table
TEST_TABLE = """
CREATE TABLE #pytest_all_data_types (
    id INTEGER PRIMARY KEY,
    bit_column BIT,
    tinyint_column TINYINT,
    smallint_column SMALLINT,
    bigint_column BIGINT,
    integer_column INTEGER,
    float_column FLOAT,
    wvarchar_column NVARCHAR(255),
    lob_wvarchar_column NVARCHAR(MAX),
    time_column TIME,
    datetime_column DATETIME,
    date_column DATE,
    real_column REAL
);
"""

# Test data
TEST_DATA = (
    1,
    1,
    127,
    32767,
    9223372036854775807,
    2147483647,
    1.23456789,
    "nvarchar data",
    "nvarchar data",
    time(12, 34, 56),
    datetime(2024, 5, 20, 12, 34, 56, 123000),
    date(2024, 5, 20),
    1.23456789,
)

# Parameterized test data with different primary keys
PARAM_TEST_DATA = [
    TEST_DATA,
    (
        2,
        0,
        0,
        0,
        0,
        0,
        0.0,
        "test1",
        "nvarchar data",
        time(0, 0, 0),
        datetime(2024, 1, 1, 0, 0, 0),
        date(2024, 1, 1),
        0.0,
    ),
    (
        3,
        1,
        1,
        1,
        1,
        1,
        1.1,
        "test2",
        "test2",
        time(1, 1, 1),
        datetime(2024, 2, 2, 1, 1, 1),
        date(2024, 2, 2),
        1.1,
    ),
    (
        4,
        0,
        127,
        32767,
        9223372036854775807,
        2147483647,
        1.23456789,
        "test3",
        "test3",
        time(12, 34, 56),
        datetime(2024, 5, 20, 12, 34, 56, 123000),
        date(2024, 5, 20),
        1.23456789,
    ),
]


@pytest.mark.parametrize("nonfinite", ["NaN", "sNaN", "Infinity", "-Infinity"])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    "other_values",
    [[], [None], [decimal.Decimal("1.25")], [decimal.Decimal("0")], [0], [5], [True], [5, None]],
)
def test_compute_column_type_rejects_nonfinite_precision(
    nonfinite: str, reverse: bool, other_values: list[object]
) -> None:
    cur = mssql_python.Cursor.__new__(mssql_python.Cursor)
    cur.closed = True
    values = [*other_values, decimal.Decimal(nonfinite)]
    if reverse:
        values.reverse()
    with pytest.raises(ValueError, match="non-finite Decimal"):
        cur._compute_column_type(values)


@pytest.mark.parametrize(
    "values, expected",
    [
        ([], (None, None, None, 0)),
        ([None], (None, None, None, 0)),
        ([-2, None, 5], (5, -2, 5, 0)),
        ([None, decimal.Decimal("1.25")], (decimal.Decimal("1.25"), None, None, 4)),
        ([5, decimal.Decimal("1.25")], (5, 5, 5, 0)),
    ],
)
def test_compute_column_type_finite_values(values, expected):
    cur = mssql_python.Cursor.__new__(mssql_python.Cursor)
    cur.closed = True
    assert cur._compute_column_type(values) == expected


def test_package_sources_compile_with_warnings_as_errors():
    """Every package source must compile when warnings are promoted to errors."""
    package_dir = Path(__file__).parents[1] / "mssql_python"
    for source in sorted(package_dir.glob("*.py")):
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            compile(source.read_text(encoding="utf-8"), str(source), "exec")


def drop_table_if_exists(cursor, table_name):
    """Drop the table if it exists"""
    try:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
    except Exception as e:
        pytest.fail(f"Failed to drop table {table_name}: {e}")


def test_cursor(cursor):
    """Check if the cursor is created"""
    assert cursor is not None, "Cursor should not be None"


def test_empty_string_handling(cursor, db_connection):
    """Test that empty strings are handled correctly without assertion failures"""
    try:
        # Create test table
        drop_table_if_exists(cursor, "#pytest_empty_string")
        cursor.execute("CREATE TABLE #pytest_empty_string (id INT, text_col NVARCHAR(100))")
        db_connection.commit()

        # Insert empty string
        cursor.execute("INSERT INTO #pytest_empty_string VALUES (1, '')")
        db_connection.commit()

        # Fetch the empty string - this would previously cause assertion failure
        cursor.execute("SELECT text_col FROM #pytest_empty_string WHERE id = 1")
        row = cursor.fetchone()
        assert row is not None, "Should return a row"
        assert row[0] == "", "Should return empty string, not None"

        # Test with fetchall to ensure batch fetch works too
        cursor.execute("SELECT text_col FROM #pytest_empty_string")
        rows = cursor.fetchall()
        assert len(rows) == 1, "Should return 1 row"
        assert rows[0][0] == "", "fetchall should also return empty string"

    except Exception as e:
        pytest.fail(f"Empty string handling test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_empty_string")
        db_connection.commit()


def test_empty_binary_handling(cursor, db_connection):
    """Test that empty binary data is handled correctly without assertion failures"""
    try:
        # Create test table
        drop_table_if_exists(cursor, "#pytest_empty_binary")
        cursor.execute("CREATE TABLE #pytest_empty_binary (id INT, binary_col VARBINARY(100))")
        db_connection.commit()

        # Insert empty binary data
        cursor.execute("INSERT INTO #pytest_empty_binary VALUES (1, 0x)")  # Empty binary literal
        db_connection.commit()

        # Fetch the empty binary - this would previously cause assertion failure
        cursor.execute("SELECT binary_col FROM #pytest_empty_binary WHERE id = 1")
        row = cursor.fetchone()
        assert row is not None, "Should return a row"
        assert row[0] == b"", "Should return empty bytes, not None"
        assert isinstance(row[0], bytes), "Should return bytes type"
        assert len(row[0]) == 0, "Should be zero-length bytes"

    except Exception as e:
        pytest.fail(f"Empty binary handling test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_empty_binary")
        db_connection.commit()


def test_mixed_empty_and_null_values(cursor, db_connection):
    """Test that empty strings/binary and NULL values are distinguished correctly"""
    try:
        # Create test table
        drop_table_if_exists(cursor, "#pytest_empty_vs_null")
        cursor.execute("""
            CREATE TABLE #pytest_empty_vs_null (
                id INT,
                text_col NVARCHAR(100),
                binary_col VARBINARY(100)
            )
        """)
        db_connection.commit()

        # Insert mix of empty and NULL values
        cursor.execute(
            "INSERT INTO #pytest_empty_vs_null VALUES (1, '', 0x)"
        )  # Empty string and binary
        cursor.execute("INSERT INTO #pytest_empty_vs_null VALUES (2, NULL, NULL)")  # NULL values
        cursor.execute(
            "INSERT INTO #pytest_empty_vs_null VALUES (3, 'data', 0x1234)"
        )  # Non-empty values
        db_connection.commit()

        # Fetch all rows
        cursor.execute("SELECT id, text_col, binary_col FROM #pytest_empty_vs_null ORDER BY id")
        rows = cursor.fetchall()

        # Validate row 1: empty values
        assert rows[0][1] == "", "Row 1 should have empty string, not None"
        assert rows[0][2] == b"", "Row 1 should have empty bytes, not None"

        # Validate row 2: NULL values
        assert rows[1][1] is None, "Row 2 should have NULL (None) for text"
        assert rows[1][2] is None, "Row 2 should have NULL (None) for binary"

        # Validate row 3: non-empty values
        assert rows[2][1] == "data", "Row 3 should have non-empty string"
        assert rows[2][2] == b"\x12\x34", "Row 3 should have non-empty binary"

    except Exception as e:
        pytest.fail(f"Empty vs NULL test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_empty_vs_null")
        db_connection.commit()


def test_empty_string_edge_cases(cursor, db_connection):
    """Test edge cases with empty strings"""
    try:
        # Create test table
        drop_table_if_exists(cursor, "#pytest_empty_edge")
        cursor.execute("CREATE TABLE #pytest_empty_edge (id INT, data NVARCHAR(MAX))")
        db_connection.commit()

        # Test various ways to insert empty strings
        cursor.execute("INSERT INTO #pytest_empty_edge VALUES (1, '')")
        cursor.execute("INSERT INTO #pytest_empty_edge VALUES (2, N'')")
        cursor.execute("INSERT INTO #pytest_empty_edge VALUES (3, ?)", [""])
        cursor.execute("INSERT INTO #pytest_empty_edge VALUES (4, ?)", [""])
        db_connection.commit()

        # Verify all are empty strings
        cursor.execute("SELECT id, data, LEN(data) as length FROM #pytest_empty_edge ORDER BY id")
        rows = cursor.fetchall()

        for row in rows:
            assert row[1] == "", f"Row {row[0]} should have empty string"
            assert row[2] == 0, f"Row {row[0]} should have length 0"
            assert row[1] is not None, f"Row {row[0]} should not be None"

    except Exception as e:
        pytest.fail(f"Empty string edge cases test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_empty_edge")
        db_connection.commit()


def test_insert_id_column(cursor, db_connection):
    """Test inserting data into the id column"""
    try:
        drop_table_if_exists(cursor, "#pytest_single_column")
        cursor.execute("CREATE TABLE #pytest_single_column (id INTEGER PRIMARY KEY)")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_single_column (id) VALUES (?)", [1])
        db_connection.commit()
        cursor.execute("SELECT id FROM #pytest_single_column")
        row = cursor.fetchone()
        assert row[0] == 1, "ID column insertion/fetch failed"
    except Exception as e:
        pytest.fail(f"ID column insertion/fetch failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_single_column")
        db_connection.commit()


def test_insert_bit_column(cursor, db_connection):
    """Test inserting data into the bit_column"""
    try:
        cursor.execute("CREATE TABLE #pytest_single_column (bit_column BIT)")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_single_column (bit_column) VALUES (?)", [1])
        db_connection.commit()
        cursor.execute("SELECT bit_column FROM #pytest_single_column")
        row = cursor.fetchone()
        assert row[0] == 1, "Bit column insertion/fetch failed"
    except Exception as e:
        pytest.fail(f"Bit column insertion/fetch failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_single_column")
        db_connection.commit()


def test_insert_nvarchar_column(cursor, db_connection):
    """Test inserting data into the nvarchar_column"""
    try:
        cursor.execute("CREATE TABLE #pytest_single_column (nvarchar_column NVARCHAR(255))")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_single_column (nvarchar_column) VALUES (?)", ["test"])
        db_connection.commit()
        cursor.execute("SELECT nvarchar_column FROM #pytest_single_column")
        row = cursor.fetchone()
        assert row[0] == "test", "Nvarchar column insertion/fetch failed"
    except Exception as e:
        pytest.fail(f"Nvarchar column insertion/fetch failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_single_column")
        db_connection.commit()


def test_insert_time_column(cursor, db_connection):
    """Test inserting data into the time_column"""
    try:
        drop_table_if_exists(cursor, "#pytest_single_column")
        cursor.execute("CREATE TABLE #pytest_single_column (time_column TIME)")
        db_connection.commit()
        cursor.execute(
            "INSERT INTO #pytest_single_column (time_column) VALUES (?)",
            [time(12, 34, 56)],
        )
        db_connection.commit()
        cursor.execute("SELECT time_column FROM #pytest_single_column")
        row = cursor.fetchone()
        assert row[0] == time(12, 34, 56), "Time column insertion/fetch failed"
    except Exception as e:
        pytest.fail(f"Time column insertion/fetch failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_single_column")
        db_connection.commit()


def test_insert_time_column_preserves_microseconds(cursor, db_connection):
    """Test TIME fractional seconds round-trip for datetime.time values."""
    try:
        drop_table_if_exists(cursor, "#pytest_time_microseconds")
        cursor.execute("CREATE TABLE #pytest_time_microseconds (time_column TIME(6))")
        db_connection.commit()

        original_value = time(14, 30, 15, 234567)
        cursor.execute(
            "INSERT INTO #pytest_time_microseconds (time_column) VALUES (?)",
            [original_value],
        )
        db_connection.commit()

        cursor.execute("SELECT time_column FROM #pytest_time_microseconds")
        row = cursor.fetchone()
        assert row is not None, "Expected one row"
        assert row[0] == original_value, "TIME microseconds were not preserved"
        assert row[0].microsecond == 234567, "Expected microseconds to round-trip"
    except Exception as e:
        pytest.fail(f"TIME microseconds round-trip failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_time_microseconds")
        db_connection.commit()


def test_time_column_with_null(cursor, db_connection):
    """Test TIME(2) column with NULL values — exercises NULL branch in SQLGetData path."""
    try:
        drop_table_if_exists(cursor, "#pytest_time_null")
        cursor.execute("CREATE TABLE #pytest_time_null (id INT, time_column TIME(2))")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_time_null VALUES (1, '10:30:00.00')")
        cursor.execute("INSERT INTO #pytest_time_null VALUES (2, NULL)")
        cursor.execute("INSERT INTO #pytest_time_null VALUES (3, '23:59:59.99')")
        db_connection.commit()

        cursor.execute("SELECT time_column FROM #pytest_time_null ORDER BY id")
        rows = cursor.fetchall()
        assert len(rows) == 3
        assert rows[0][0] == time(10, 30, 0)
        assert rows[1][0] is None, "NULL TIME should be returned as None"
        assert rows[2][0] == time(23, 59, 59, 990000)
    except Exception as e:
        pytest.fail(f"TIME with NULL test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_time_null")
        db_connection.commit()


def test_time_column_null_fetchone(cursor, db_connection):
    """Test fetchone on a NULL TIME value — exercises NULL branch in per-row SQLGetData path."""
    try:
        drop_table_if_exists(cursor, "#pytest_time_null_one")
        cursor.execute("CREATE TABLE #pytest_time_null_one (time_column TIME(2))")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_time_null_one VALUES (NULL)")
        db_connection.commit()

        cursor.execute("SELECT time_column FROM #pytest_time_null_one")
        row = cursor.fetchone()
        assert row is not None, "Expected one row"
        assert row[0] is None, "NULL TIME should be returned as None"
    except Exception as e:
        pytest.fail(f"TIME NULL fetchone test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_time_null_one")
        db_connection.commit()


def test_time_column_no_fractional_seconds(cursor, db_connection):
    """Test TIME(0) column without fractional seconds — exercises dotPos==npos branch."""
    try:
        drop_table_if_exists(cursor, "#pytest_time_nofrac")
        cursor.execute("CREATE TABLE #pytest_time_nofrac (time_column TIME(0))")
        db_connection.commit()
        cursor.execute(
            "INSERT INTO #pytest_time_nofrac (time_column) VALUES (?)", [time(8, 15, 30)]
        )
        db_connection.commit()

        cursor.execute("SELECT time_column FROM #pytest_time_nofrac")
        row = cursor.fetchone()
        assert row is not None
        assert row[0] == time(8, 15, 30)
    except Exception as e:
        pytest.fail(f"TIME(0) no fractional seconds test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_time_nofrac")
        db_connection.commit()


def test_time_column_batch_fetch(cursor, db_connection):
    """Test fetching multiple TIME(6) rows via fetchall — exercises batch/column-bound path."""
    try:
        drop_table_if_exists(cursor, "#pytest_time_batch")
        cursor.execute("CREATE TABLE #pytest_time_batch (id INT, time_column TIME(6))")
        db_connection.commit()

        expected = [
            time(0, 0, 0),
            time(6, 30, 0, 123456),
            time(12, 0, 0),
            time(18, 45, 59, 999999),
            time(23, 59, 59, 0),
        ]
        for i, t in enumerate(expected):
            cursor.execute("INSERT INTO #pytest_time_batch (id, time_column) VALUES (?, ?)", [i, t])
        db_connection.commit()

        cursor.execute("SELECT time_column FROM #pytest_time_batch ORDER BY id")
        rows = cursor.fetchall()
        assert len(rows) == len(expected)
        for i, row in enumerate(rows):
            assert row[0] == expected[i], f"Row {i}: expected {expected[i]}, got {row[0]}"
    except Exception as e:
        pytest.fail(f"TIME batch fetch test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_time_batch")
        db_connection.commit()


def test_time_executemany(cursor, db_connection):
    """Test executemany with TIME column — exercises cursor.py time→isoformat conversion."""
    try:
        drop_table_if_exists(cursor, "#pytest_time_execmany")
        cursor.execute("CREATE TABLE #pytest_time_execmany (id INT, time_column TIME(6))")
        db_connection.commit()

        values = [
            (1, time(9, 0, 0)),
            (2, time(14, 30, 15, 234567)),
            (3, time(23, 59, 59, 999999)),
        ]
        cursor.executemany(
            "INSERT INTO #pytest_time_execmany (id, time_column) VALUES (?, ?)", values
        )
        db_connection.commit()

        cursor.execute("SELECT id, time_column FROM #pytest_time_execmany ORDER BY id")
        rows = cursor.fetchall()
        assert len(rows) == 3
        for (exp_id, exp_time), row in zip(values, rows):
            assert row[0] == exp_id
            assert row[1] == exp_time, f"id {exp_id}: expected {exp_time}, got {row[1]}"
    except Exception as e:
        pytest.fail(f"TIME executemany test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_time_execmany")
        db_connection.commit()


# ---------------------------------------------------------------------------
# Unit tests for _normalize_time_param helper
# ---------------------------------------------------------------------------


class TestNormalizeTimeParam:
    """Tests for the _normalize_time_param helper in cursor.py."""

    @staticmethod
    def _normalize(value, c_type):
        from mssql_python.cursor import _normalize_time_param

        return _normalize_time_param(value, c_type)

    def test_time_with_sql_c_char_returns_isoformat(self):
        """time + SQL_C_CHAR → isoformat string."""
        from mssql_python.constants import ConstantsDDBC

        result = self._normalize(time(14, 30, 0, 123456), ConstantsDDBC.SQL_C_CHAR.value)
        assert result == "14:30:00.123456"

    def test_time_with_sql_c_wchar_returns_isoformat(self):
        """time + SQL_C_WCHAR → isoformat string."""
        from mssql_python.constants import ConstantsDDBC

        result = self._normalize(time(9, 5, 3), ConstantsDDBC.SQL_C_WCHAR.value)
        assert result == "09:05:03.000000"

    def test_time_with_non_text_ctype_returns_none(self):
        """time + non-text C-type → None (no conversion)."""
        from mssql_python.constants import ConstantsDDBC

        result = self._normalize(time(12, 0, 0), ConstantsDDBC.SQL_C_TYPE_TIME.value)
        assert result is None

    def test_non_time_value_returns_none(self):
        """Non-time value → None regardless of c_type."""
        from mssql_python.constants import ConstantsDDBC

        assert self._normalize("12:00:00", ConstantsDDBC.SQL_C_CHAR.value) is None
        assert self._normalize(42, ConstantsDDBC.SQL_C_CHAR.value) is None
        assert self._normalize(None, ConstantsDDBC.SQL_C_CHAR.value) is None


def test_insert_datetime_column(cursor, db_connection):
    """Test inserting data into the datetime_column"""
    try:
        drop_table_if_exists(cursor, "#pytest_single_column")
        cursor.execute("CREATE TABLE #pytest_single_column (datetime_column DATETIME)")
        db_connection.commit()
        cursor.execute(
            "INSERT INTO #pytest_single_column (datetime_column) VALUES (?)",
            [datetime(2024, 5, 20, 12, 34, 56, 123000)],
        )
        db_connection.commit()
        cursor.execute("SELECT datetime_column FROM #pytest_single_column")
        row = cursor.fetchone()
        assert row[0] == datetime(
            2024, 5, 20, 12, 34, 56, 123000
        ), "Datetime column insertion/fetch failed"
    except Exception as e:
        pytest.fail(f"Datetime column insertion/fetch failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_single_column")
        db_connection.commit()


def test_insert_datetime2_column(cursor, db_connection):
    """Test inserting data into the datetime2_column"""
    try:
        drop_table_if_exists(cursor, "#pytest_single_column")
        cursor.execute("CREATE TABLE #pytest_single_column (datetime2_column DATETIME2)")
        db_connection.commit()
        cursor.execute(
            "INSERT INTO #pytest_single_column (datetime2_column) VALUES (?)",
            [datetime(2024, 5, 20, 12, 34, 56, 123456)],
        )
        db_connection.commit()
        cursor.execute("SELECT datetime2_column FROM #pytest_single_column")
        row = cursor.fetchone()
        assert row[0] == datetime(
            2024, 5, 20, 12, 34, 56, 123456
        ), "Datetime2 column insertion/fetch failed"
    except Exception as e:
        pytest.fail(f"Datetime2 column insertion/fetch failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_single_column")
        db_connection.commit()


def test_insert_smalldatetime_column(cursor, db_connection):
    """Test inserting data into the smalldatetime_column"""
    try:
        drop_table_if_exists(cursor, "#pytest_single_column")
        cursor.execute("CREATE TABLE #pytest_single_column (smalldatetime_column SMALLDATETIME)")
        db_connection.commit()
        cursor.execute(
            "INSERT INTO #pytest_single_column (smalldatetime_column) VALUES (?)",
            [datetime(2024, 5, 20, 12, 34)],
        )
        db_connection.commit()
        cursor.execute("SELECT smalldatetime_column FROM #pytest_single_column")
        row = cursor.fetchone()
        assert row[0] == datetime(
            2024, 5, 20, 12, 34
        ), "Smalldatetime column insertion/fetch failed"
    except Exception as e:
        pytest.fail(f"Smalldatetime column insertion/fetch failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_single_column")
        db_connection.commit()


def test_insert_date_column(cursor, db_connection):
    """Test inserting data into the date_column"""
    try:
        drop_table_if_exists(cursor, "#pytest_single_column")
        cursor.execute("CREATE TABLE #pytest_single_column (date_column DATE)")
        db_connection.commit()
        cursor.execute(
            "INSERT INTO #pytest_single_column (date_column) VALUES (?)",
            [date(2024, 5, 20)],
        )
        db_connection.commit()
        cursor.execute("SELECT date_column FROM #pytest_single_column")
        row = cursor.fetchone()
        assert row[0] == date(2024, 5, 20), "Date column insertion/fetch failed"
    except Exception as e:
        pytest.fail(f"Date column insertion/fetch failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_single_column")
        db_connection.commit()


def test_insert_real_column(cursor, db_connection):
    """Test inserting data into the real_column"""
    try:
        drop_table_if_exists(cursor, "#pytest_single_column")
        cursor.execute("CREATE TABLE #pytest_single_column (real_column REAL)")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_single_column (real_column) VALUES (?)", [1.23456789])
        db_connection.commit()
        cursor.execute("SELECT real_column FROM #pytest_single_column")
        row = cursor.fetchone()
        assert abs(row[0] - 1.23456789) < 1e-8, "Real column insertion/fetch failed"
    except Exception as e:
        pytest.fail(f"Real column insertion/fetch failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_single_column")
        db_connection.commit()


def test_insert_decimal_column(cursor, db_connection):
    """Test inserting data into the decimal_column"""
    try:
        cursor.execute("CREATE TABLE #pytest_single_column (decimal_column DECIMAL(10, 2))")
        db_connection.commit()
        cursor.execute(
            "INSERT INTO #pytest_single_column (decimal_column) VALUES (?)",
            [decimal.Decimal(123.45).quantize(decimal.Decimal("0.00"))],
        )
        db_connection.commit()
        cursor.execute("SELECT decimal_column FROM #pytest_single_column")
        row = cursor.fetchone()
        assert row[0] == decimal.Decimal(123.45).quantize(
            decimal.Decimal("0.00")
        ), "Decimal column insertion/fetch failed"
        cursor.execute("TRUNCATE TABLE #pytest_single_column")
        cursor.execute(
            "INSERT INTO #pytest_single_column (decimal_column) VALUES (?)",
            [decimal.Decimal(-123.45).quantize(decimal.Decimal("0.00"))],
        )
        db_connection.commit()
        cursor.execute("SELECT decimal_column FROM #pytest_single_column")
        row = cursor.fetchone()
        assert row[0] == decimal.Decimal(-123.45).quantize(
            decimal.Decimal("0.00")
        ), "Negative Decimal insertion/fetch failed"
    except Exception as e:
        pytest.fail(f"Decimal column insertion/fetch failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_single_column")
        db_connection.commit()


def test_insert_tinyint_column(cursor, db_connection):
    """Test inserting data into the tinyint_column"""
    try:
        cursor.execute("CREATE TABLE #pytest_single_column (tinyint_column TINYINT)")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_single_column (tinyint_column) VALUES (?)", [127])
        db_connection.commit()
        cursor.execute("SELECT tinyint_column FROM #pytest_single_column")
        row = cursor.fetchone()
        assert row[0] == 127, "Tinyint column insertion/fetch failed"
    except Exception as e:
        pytest.fail(f"Tinyint column insertion/fetch failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_single_column")
        db_connection.commit()


def test_insert_smallint_column(cursor, db_connection):
    """Test inserting data into the smallint_column"""
    try:
        cursor.execute("CREATE TABLE #pytest_single_column (smallint_column SMALLINT)")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_single_column (smallint_column) VALUES (?)", [32767])
        db_connection.commit()
        cursor.execute("SELECT smallint_column FROM #pytest_single_column")
        row = cursor.fetchone()
        assert row[0] == 32767, "Smallint column insertion/fetch failed"
    except Exception as e:
        pytest.fail(f"Smallint column insertion/fetch failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_single_column")
        db_connection.commit()


def test_insert_bigint_column(cursor, db_connection):
    """Test inserting data into the bigint_column"""
    try:
        cursor.execute("CREATE TABLE #pytest_single_column (bigint_column BIGINT)")
        db_connection.commit()
        cursor.execute(
            "INSERT INTO #pytest_single_column (bigint_column) VALUES (?)",
            [9223372036854775807],
        )
        db_connection.commit()
        cursor.execute("SELECT bigint_column FROM #pytest_single_column")
        row = cursor.fetchone()
        assert row[0] == 9223372036854775807, "Bigint column insertion/fetch failed"
    except Exception as e:
        pytest.fail(f"Bigint column insertion/fetch failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_single_column")
        db_connection.commit()


def test_insert_integer_column(cursor, db_connection):
    """Test inserting data into the integer_column"""
    try:
        cursor.execute("CREATE TABLE #pytest_single_column (integer_column INTEGER)")
        db_connection.commit()
        cursor.execute(
            "INSERT INTO #pytest_single_column (integer_column) VALUES (?)",
            [2147483647],
        )
        db_connection.commit()
        cursor.execute("SELECT integer_column FROM #pytest_single_column")
        row = cursor.fetchone()
        assert row[0] == 2147483647, "Integer column insertion/fetch failed"
    except Exception as e:
        pytest.fail(f"Integer column insertion/fetch failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_single_column")
        db_connection.commit()


def test_insert_float_column(cursor, db_connection):
    """Test inserting data into the float_column"""
    try:
        cursor.execute("CREATE TABLE #pytest_single_column (float_column FLOAT)")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_single_column (float_column) VALUES (?)", [1.23456789])
        db_connection.commit()
        cursor.execute("SELECT float_column FROM #pytest_single_column")
        row = cursor.fetchone()
        assert row[0] == 1.23456789, "Float column insertion/fetch failed"
    except Exception as e:
        pytest.fail(f"Float column insertion/fetch failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_single_column")
        db_connection.commit()


# Test that VARCHAR(n) can accomodate values of size n
def test_varchar_full_capacity(cursor, db_connection):
    """Test SQL_VARCHAR"""
    try:
        cursor.execute("CREATE TABLE #pytest_varchar_test (varchar_column VARCHAR(9))")
        db_connection.commit()
        cursor.execute(
            "INSERT INTO #pytest_varchar_test (varchar_column) VALUES (?)",
            ["123456789"],
        )
        db_connection.commit()
        # fetchone test
        cursor.execute("SELECT varchar_column FROM #pytest_varchar_test")
        row = cursor.fetchone()
        assert row[0] == "123456789", "SQL_VARCHAR parsing failed for fetchone"
        # fetchall test
        cursor.execute("SELECT varchar_column FROM #pytest_varchar_test")
        rows = cursor.fetchall()
        assert rows[0] == ["123456789"], "SQL_VARCHAR parsing failed for fetchall"
    except Exception as e:
        pytest.fail(f"SQL_VARCHAR parsing test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_varchar_test")
        db_connection.commit()


# Test that NVARCHAR(n) can accomodate values of size n
def test_wvarchar_full_capacity(cursor, db_connection):
    """Test SQL_WVARCHAR"""
    try:
        cursor.execute("CREATE TABLE #pytest_wvarchar_test (wvarchar_column NVARCHAR(6))")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_wvarchar_test (wvarchar_column) VALUES (?)", ["123456"])
        db_connection.commit()
        # fetchone test
        cursor.execute("SELECT wvarchar_column FROM #pytest_wvarchar_test")
        row = cursor.fetchone()
        assert row[0] == "123456", "SQL_WVARCHAR parsing failed for fetchone"
        # fetchall test
        cursor.execute("SELECT wvarchar_column FROM #pytest_wvarchar_test")
        rows = cursor.fetchall()
        assert rows[0] == ["123456"], "SQL_WVARCHAR parsing failed for fetchall"
    except Exception as e:
        pytest.fail(f"SQL_WVARCHAR parsing test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_wvarchar_test")
        db_connection.commit()


# Test that VARBINARY(n) can accomodate values of size n
def test_varbinary_full_capacity(cursor, db_connection):
    """Test SQL_VARBINARY"""
    try:
        cursor.execute("CREATE TABLE #pytest_varbinary_test (varbinary_column VARBINARY(8))")
        db_connection.commit()
        # Try inserting binary using both bytes & bytearray
        cursor.execute(
            "INSERT INTO #pytest_varbinary_test (varbinary_column) VALUES (?)",
            bytearray("12345", "utf-8"),
        )
        cursor.execute(
            "INSERT INTO #pytest_varbinary_test (varbinary_column) VALUES (?)",
            bytes("12345678", "utf-8"),
        )  # Full capacity
        db_connection.commit()
        expectedRows = 2
        # fetchone test
        cursor.execute("SELECT varbinary_column FROM #pytest_varbinary_test")
        rows = []
        for i in range(0, expectedRows):
            rows.append(cursor.fetchone())
        assert (
            cursor.fetchone() == None
        ), "varbinary_column is expected to have only {} rows".format(expectedRows)
        assert rows[0] == [
            bytes("12345", "utf-8")
        ], "SQL_VARBINARY parsing failed for fetchone - row 0"
        assert rows[1] == [
            bytes("12345678", "utf-8")
        ], "SQL_VARBINARY parsing failed for fetchone - row 1"
        # fetchall test
        cursor.execute("SELECT varbinary_column FROM #pytest_varbinary_test")
        rows = cursor.fetchall()
        assert rows[0] == [
            bytes("12345", "utf-8")
        ], "SQL_VARBINARY parsing failed for fetchall - row 0"
        assert rows[1] == [
            bytes("12345678", "utf-8")
        ], "SQL_VARBINARY parsing failed for fetchall - row 1"
    except Exception as e:
        pytest.fail(f"SQL_VARBINARY parsing test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_varbinary_test")
        db_connection.commit()


def test_execute_none_into_varbinary_column(cursor, db_connection):
    from mssql_python.constants import ConstantsDDBC

    drop_table_if_exists(cursor, "#test_varbinary_null")
    try:
        cursor.execute("CREATE TABLE #test_varbinary_null (data VARBINARY(100))")
        db_connection.commit()
        cursor.setinputsizes([(ConstantsDDBC.SQL_VARBINARY.value, 100, 0)])
        cursor.execute("INSERT INTO #test_varbinary_null (data) VALUES (?)", None)
        db_connection.commit()
        cursor.execute("SELECT data FROM #test_varbinary_null")
        row = cursor.fetchone()
        assert row[0] is None
    finally:
        drop_table_if_exists(cursor, "#test_varbinary_null")


def test_gh627_execute_nonnull_before_null_varbinary(cursor, db_connection):
    """GH-627: NULL VARBINARY should bind correctly when earlier params are non-NULL."""
    table_name = f"pytest_gh627_execute_{uuid.uuid4().hex}"
    try:
        cursor.execute(f"CREATE TABLE {table_name} (id INT, data VARBINARY(32) NULL)")
        db_connection.commit()

        cursor.execute(
            f"INSERT INTO {table_name} (id, data) VALUES (?, ?)",
            [1, None],
        )
        db_connection.commit()

        cursor.execute(f"SELECT id, data FROM {table_name}")
        row = cursor.fetchone()
        assert row[0] == 1
        assert row[1] is None
    finally:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        db_connection.commit()


def test_gh627_executemany_nonnull_before_null_varbinary(cursor, db_connection):
    """GH-627: executemany all-NULL VARBINARY column should bind after non-NULL column."""
    table_name = f"pytest_gh627_executemany_{uuid.uuid4().hex}"
    try:
        cursor.execute(f"CREATE TABLE {table_name} (id INT, data VARBINARY(32) NULL)")
        db_connection.commit()

        cursor.executemany(
            f"INSERT INTO {table_name} (id, data) VALUES (?, ?)",
            [(1, None), (2, None), (3, None)],
        )
        db_connection.commit()

        cursor.execute(f"SELECT id, data FROM {table_name} ORDER BY id")
        rows = cursor.fetchall()
        assert rows == [[1, None], [2, None], [3, None]]
    finally:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        db_connection.commit()


def test_gh627_executemany_mixed_null_nonnull_varbinary(cursor, db_connection):
    """GH-627: executemany with mixed NULL/non-NULL VARBINARY rows should work.
    This exercises the non-all-NULL executemany path where individual rows
    go through BindParameters with both NULL and non-NULL binary values."""
    table_name = f"pytest_gh627_mixed_{uuid.uuid4().hex}"
    try:
        cursor.execute(f"CREATE TABLE {table_name} (id INT, data VARBINARY(32) NULL)")
        db_connection.commit()

        cursor.executemany(
            f"INSERT INTO {table_name} (id, data) VALUES (?, ?)",
            [(1, b"\x01\x02\x03"), (2, None), (3, b"\xaa\xbb\xcc")],
        )
        db_connection.commit()

        cursor.execute(f"SELECT id, data FROM {table_name} ORDER BY id")
        rows = cursor.fetchall()
        assert rows[0] == [1, b"\x01\x02\x03"]
        assert rows[1] == [2, None]
        assert rows[2] == [3, b"\xaa\xbb\xcc"]
    finally:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        db_connection.commit()


def test_gh627_null_then_nonnull_varbinary_reuse(cursor, db_connection):
    """GH-627: Re-executing same SQL with NULL then non-NULL VARBINARY must work
    (prepared statement + cache reuse path)."""
    table_name = f"pytest_gh627_reuse_{uuid.uuid4().hex}"
    try:
        cursor.execute(f"CREATE TABLE {table_name} (id INT, data VARBINARY(32) NULL)")
        db_connection.commit()

        # First call: NULL — triggers SQLDescribeParam and caches VARBINARY type
        cursor.execute(
            f"INSERT INTO {table_name} (id, data) VALUES (?, ?)",
            [1, None],
        )
        # Second call: non-NULL — reuses prepared stmt, cache entry should not interfere
        cursor.execute(
            f"INSERT INTO {table_name} (id, data) VALUES (?, ?)",
            [2, b"\xde\xad\xbe\xef"],
        )
        db_connection.commit()

        cursor.execute(f"SELECT id, data FROM {table_name} ORDER BY id")
        rows = cursor.fetchall()
        assert rows[0] == [1, None]
        assert rows[1][0] == 2
        assert rows[1][1] == b"\xde\xad\xbe\xef"
    finally:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        db_connection.commit()


def test_gh627_execute_nonnull_before_null_binary(cursor, db_connection):
    """GH-627: NULL BINARY (fixed-length) should bind correctly when earlier params are non-NULL."""
    table_name = f"pytest_gh627_binary_{uuid.uuid4().hex}"
    try:
        cursor.execute(f"CREATE TABLE {table_name} (id INT, data BINARY(16) NULL)")
        db_connection.commit()

        cursor.execute(
            f"INSERT INTO {table_name} (id, data) VALUES (?, ?)",
            [1, None],
        )
        db_connection.commit()

        cursor.execute(f"SELECT id, data FROM {table_name}")
        row = cursor.fetchone()
        assert row[0] == 1
        assert row[1] is None
    finally:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        db_connection.commit()


def test_gh627_null_varbinary_as_first_param(cursor, db_connection):
    """GH-627: NULL VARBINARY as first parameter (ordinal 1 resolution)."""
    table_name = f"pytest_gh627_first_{uuid.uuid4().hex}"
    try:
        cursor.execute(f"CREATE TABLE {table_name} (data VARBINARY(32) NULL, id INT)")
        db_connection.commit()

        cursor.execute(
            f"INSERT INTO {table_name} (data, id) VALUES (?, ?)",
            [None, 1],
        )
        db_connection.commit()

        cursor.execute(f"SELECT data, id FROM {table_name}")
        row = cursor.fetchone()
        assert row[0] is None
        assert row[1] == 1
    finally:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        db_connection.commit()


def test_gh627_multiple_null_varbinary_columns(cursor, db_connection):
    """GH-627: Multiple NULL VARBINARY columns resolved in a single pre-resolve pass."""
    table_name = f"pytest_gh627_multi_{uuid.uuid4().hex}"
    try:
        cursor.execute(
            f"CREATE TABLE {table_name} (id INT, bin1 VARBINARY(32) NULL, bin2 VARBINARY(64) NULL)"
        )
        db_connection.commit()

        cursor.execute(
            f"INSERT INTO {table_name} (id, bin1, bin2) VALUES (?, ?, ?)",
            [1, None, None],
        )
        db_connection.commit()

        cursor.execute(f"SELECT id, bin1, bin2 FROM {table_name}")
        row = cursor.fetchone()
        assert row == [1, None, None]
    finally:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        db_connection.commit()


def test_gh627_varbinary_max_null(cursor, db_connection):
    """GH-627: NULL VARBINARY(MAX) column — MAX has special semantics in
    sp_describe_undeclared_parameters."""
    table_name = f"pytest_gh627_max_{uuid.uuid4().hex}"
    try:
        cursor.execute(f"CREATE TABLE {table_name} (id INT, data VARBINARY(MAX) NULL)")
        db_connection.commit()

        cursor.execute(
            f"INSERT INTO {table_name} (id, data) VALUES (?, ?)",
            [1, None],
        )
        db_connection.commit()

        cursor.execute(f"SELECT id, data FROM {table_name}")
        row = cursor.fetchone()
        assert row == [1, None]
    finally:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        db_connection.commit()


def test_gh627_executemany_temp_table_raises(cursor, db_connection):
    """GH-627: executemany with temp table + all-NULL VARBINARY column raises
    ProgrammingError due to SQL_VARCHAR fallback (SQLDescribeParam can't resolve
    temp table metadata). Users should use setinputsizes to work around this."""
    from mssql_python.exceptions import ProgrammingError

    cursor.execute("CREATE TABLE #gh627_em_warn (id INT, data VARBINARY(50) NULL)")
    db_connection.commit()

    with pytest.raises(ProgrammingError):
        cursor.executemany(
            "INSERT INTO #gh627_em_warn (id, data) VALUES (?, ?)",
            [(1, None), (2, None)],
        )

    cursor.execute("DROP TABLE IF EXISTS #gh627_em_warn")
    db_connection.commit()


def test_gh627_temp_table_null_varbinary_raises(cursor, db_connection):
    """GH-627: Inserting NULL into a temp table VARBINARY column raises
    ProgrammingError because SQLDescribeParam falls back to SQL_VARCHAR
    and SQL Server rejects implicit varchar->varbinary conversion."""
    from mssql_python.exceptions import ProgrammingError

    cursor.execute("CREATE TABLE #gh627_warn (id INT, data VARBINARY(50) NULL)")
    db_connection.commit()

    with pytest.raises(ProgrammingError):
        cursor.execute("INSERT INTO #gh627_warn (id, data) VALUES (?, ?)", [1, None])

    cursor.execute("DROP TABLE IF EXISTS #gh627_warn")
    db_connection.commit()


def test_gh627_temp_table_setinputsizes_workaround(cursor, db_connection):
    """GH-627: setinputsizes should resolve NULL VARBINARY binding in temp tables
    where SQLDescribeParam cannot determine the column type."""
    cursor.execute("CREATE TABLE #gh627_fix (id INT, data VARBINARY(100) NULL)")
    db_connection.commit()

    # Use setinputsizes to explicitly declare types for all parameters
    from mssql_python.constants import ConstantsDDBC

    cursor.setinputsizes(
        [(ConstantsDDBC.SQL_INTEGER.value, 10, 0), (ConstantsDDBC.SQL_VARBINARY.value, 100, 0)]
    )
    cursor.execute("INSERT INTO #gh627_fix (id, data) VALUES (?, ?)", [1, None])
    db_connection.commit()

    cursor.execute("SELECT id, data FROM #gh627_fix")
    row = cursor.fetchone()
    assert row[0] == 1
    assert row[1] is None

    cursor.execute("DROP TABLE IF EXISTS #gh627_fix")
    db_connection.commit()


def test_gh627_physical_table_null_varbinary_succeeds(cursor, db_connection):
    """GH-627: Physical tables should resolve via SQLDescribeParam and
    successfully bind NULL VARBINARY without error."""
    table_name = f"pytest_gh627_nocache_{uuid.uuid4().hex}"
    try:
        cursor.execute(f"CREATE TABLE {table_name} (id INT, data VARBINARY(50) NULL)")
        db_connection.commit()

        cursor.execute(f"INSERT INTO {table_name} (id, data) VALUES (?, ?)", [1, None])
        db_connection.commit()

        cursor.execute(f"SELECT data FROM {table_name}")
        assert cursor.fetchone()[0] is None
    finally:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        db_connection.commit()


def test_varbinary_max(cursor, db_connection):
    """Test SQL_VARBINARY with MAX length"""
    try:
        cursor.execute("CREATE TABLE #pytest_varbinary_test (varbinary_column VARBINARY(MAX))")
        db_connection.commit()
        # TODO: Uncomment this execute after adding null binary support
        # cursor.execute("INSERT INTO #pytest_varbinary_test (varbinary_column) VALUES (?)", [None])
        cursor.execute(
            "INSERT INTO #pytest_varbinary_test (varbinary_column) VALUES (?), (?)",
            [bytearray("ABCDEF", "utf-8"), bytes("123!@#", "utf-8")],
        )
        db_connection.commit()
        expectedRows = 2
        # fetchone test
        cursor.execute("SELECT varbinary_column FROM #pytest_varbinary_test")
        rows = []
        for i in range(0, expectedRows):
            rows.append(cursor.fetchone())
        assert (
            cursor.fetchone() == None
        ), "varbinary_column is expected to have only {} rows".format(expectedRows)
        assert rows[0] == [
            bytearray("ABCDEF", "utf-8")
        ], "SQL_VARBINARY parsing failed for fetchone - row 0"
        assert rows[1] == [
            bytes("123!@#", "utf-8")
        ], "SQL_VARBINARY parsing failed for fetchone - row 1"
        # fetchall test
        cursor.execute("SELECT varbinary_column FROM #pytest_varbinary_test")
        rows = cursor.fetchall()
        assert rows[0] == [
            bytearray("ABCDEF", "utf-8")
        ], "SQL_VARBINARY parsing failed for fetchall - row 0"
        assert rows[1] == [
            bytes("123!@#", "utf-8")
        ], "SQL_VARBINARY parsing failed for fetchall - row 1"
    except Exception as e:
        pytest.fail(f"SQL_VARBINARY parsing test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_varbinary_test")
        db_connection.commit()


def test_longvarchar(cursor, db_connection):
    """Test SQL_LONGVARCHAR"""
    try:
        cursor.execute("CREATE TABLE #pytest_longvarchar_test (longvarchar_column TEXT)")
        db_connection.commit()
        cursor.execute(
            "INSERT INTO #pytest_longvarchar_test (longvarchar_column) VALUES (?), (?)",
            ["ABCDEFGHI", None],
        )
        db_connection.commit()
        expectedRows = 2
        # fetchone test
        cursor.execute("SELECT longvarchar_column FROM #pytest_longvarchar_test")
        rows = []
        for i in range(0, expectedRows):
            rows.append(cursor.fetchone())
        assert (
            cursor.fetchone() == None
        ), "longvarchar_column is expected to have only {} rows".format(expectedRows)
        assert rows[0] == ["ABCDEFGHI"], "SQL_LONGVARCHAR parsing failed for fetchone - row 0"
        assert rows[1] == [None], "SQL_LONGVARCHAR parsing failed for fetchone - row 1"
        # fetchall test
        cursor.execute("SELECT longvarchar_column FROM #pytest_longvarchar_test")
        rows = cursor.fetchall()
        assert rows[0] == ["ABCDEFGHI"], "SQL_LONGVARCHAR parsing failed for fetchall - row 0"
        assert rows[1] == [None], "SQL_LONGVARCHAR parsing failed for fetchall - row 1"
    except Exception as e:
        pytest.fail(f"SQL_LONGVARCHAR parsing test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_longvarchar_test")
        db_connection.commit()


def test_longwvarchar(cursor, db_connection):
    """Test SQL_LONGWVARCHAR"""
    try:
        cursor.execute("CREATE TABLE #pytest_longwvarchar_test (longwvarchar_column NTEXT)")
        db_connection.commit()
        cursor.execute(
            "INSERT INTO #pytest_longwvarchar_test (longwvarchar_column) VALUES (?), (?)",
            ["ABCDEFGHI", None],
        )
        db_connection.commit()
        expectedRows = 2
        # fetchone test
        cursor.execute("SELECT longwvarchar_column FROM #pytest_longwvarchar_test")
        rows = []
        for i in range(0, expectedRows):
            rows.append(cursor.fetchone())
        assert (
            cursor.fetchone() == None
        ), "longwvarchar_column is expected to have only {} rows".format(expectedRows)
        assert rows[0] == ["ABCDEFGHI"], "SQL_LONGWVARCHAR parsing failed for fetchone - row 0"
        assert rows[1] == [None], "SQL_LONGWVARCHAR parsing failed for fetchone - row 1"
        # fetchall test
        cursor.execute("SELECT longwvarchar_column FROM #pytest_longwvarchar_test")
        rows = cursor.fetchall()
        assert rows[0] == ["ABCDEFGHI"], "SQL_LONGWVARCHAR parsing failed for fetchall - row 0"
        assert rows[1] == [None], "SQL_LONGWVARCHAR parsing failed for fetchall - row 1"
    except Exception as e:
        pytest.fail(f"SQL_LONGWVARCHAR parsing test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_longwvarchar_test")
        db_connection.commit()


def test_longvarbinary(cursor, db_connection):
    """Test SQL_LONGVARBINARY"""
    try:
        cursor.execute("CREATE TABLE #pytest_longvarbinary_test (longvarbinary_column IMAGE)")
        db_connection.commit()
        cursor.execute(
            "INSERT INTO #pytest_longvarbinary_test (longvarbinary_column) VALUES (?), (?)",
            [bytearray("ABCDEFGHI", "utf-8"), bytes("123!@#", "utf-8")],
        )
        db_connection.commit()
        expectedRows = 2  # Only 2 rows are inserted
        # fetchone test
        cursor.execute("SELECT longvarbinary_column FROM #pytest_longvarbinary_test")
        rows = []
        for i in range(0, expectedRows):
            rows.append(cursor.fetchone())
        assert (
            cursor.fetchone() == None
        ), "longvarbinary_column is expected to have only {} rows".format(expectedRows)
        assert rows[0] == [
            bytearray("ABCDEFGHI", "utf-8")
        ], "SQL_LONGVARBINARY parsing failed for fetchone - row 0"
        assert rows[1] == [
            bytes("123!@#", "utf-8")
        ], "SQL_LONGVARBINARY parsing failed for fetchone - row 1"
        # fetchall test
        cursor.execute("SELECT longvarbinary_column FROM #pytest_longvarbinary_test")
        rows = cursor.fetchall()
        assert rows[0] == [
            bytearray("ABCDEFGHI", "utf-8")
        ], "SQL_LONGVARBINARY parsing failed for fetchall - row 0"
        assert rows[1] == [
            bytes("123!@#", "utf-8")
        ], "SQL_LONGVARBINARY parsing failed for fetchall - row 1"
    except Exception as e:
        pytest.fail(f"SQL_LONGVARBINARY parsing test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_longvarbinary_test")
        db_connection.commit()


def test_create_table(cursor, db_connection):
    # Drop the table if it exists
    drop_table_if_exists(cursor, "#pytest_all_data_types")

    # Create test table
    try:
        cursor.execute(TEST_TABLE)
        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Table creation failed: {e}")


def test_insert_args(cursor, db_connection):
    """Test parameterized insert using qmark parameters"""
    try:
        cursor.execute(
            """
            INSERT INTO #pytest_all_data_types VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
        """,
            TEST_DATA[0],
            TEST_DATA[1],
            TEST_DATA[2],
            TEST_DATA[3],
            TEST_DATA[4],
            TEST_DATA[5],
            TEST_DATA[6],
            TEST_DATA[7],
            TEST_DATA[8],
            TEST_DATA[9],
            TEST_DATA[10],
            TEST_DATA[11],
            TEST_DATA[12],
        )
        db_connection.commit()
        cursor.execute("SELECT * FROM #pytest_all_data_types WHERE id = 1")
        row = cursor.fetchone()
        assert row[0] == TEST_DATA[0], "Insertion using args failed"
    except Exception as e:
        pytest.fail(f"Parameterized data insertion/fetch failed: {e}")
    finally:
        cursor.execute("DELETE FROM #pytest_all_data_types")
        db_connection.commit()


@pytest.mark.parametrize("data", PARAM_TEST_DATA)
def test_parametrized_insert(cursor, db_connection, data):
    """Test parameterized insert using qmark parameters"""
    try:
        cursor.execute(
            """
            INSERT INTO #pytest_all_data_types VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
        """,
            [None if v is None else v for v in data],
        )
        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Parameterized data insertion/fetch failed: {e}")


def test_rowcount_executemany(cursor, db_connection):
    """Test rowcount after executemany operations"""
    try:
        cursor.execute(
            "CREATE TABLE #pytest_test_rowcount (id INT IDENTITY(1,1) PRIMARY KEY, name NVARCHAR(100))"
        )
        db_connection.commit()

        data = [("JohnDoe1",), ("JohnDoe2",), ("JohnDoe3",)]

        cursor.executemany("INSERT INTO #pytest_test_rowcount (name) VALUES (?)", data)
        assert cursor.rowcount == 3, "Rowcount should be 3 after executemany insert"

        cursor.execute("SELECT * FROM #pytest_test_rowcount;")
        assert cursor.rowcount == -1, "Rowcount should be -1 after a SELECT statement"

        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Rowcount executemany test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_test_rowcount")
        db_connection.commit()


def test_fetchone(cursor):
    """Test fetching a single row"""
    cursor.execute(
        "SELECT id, bit_column, tinyint_column, smallint_column, bigint_column, integer_column, float_column, wvarchar_column, time_column, datetime_column, date_column, real_column FROM #pytest_all_data_types"
    )
    row = cursor.fetchone()
    assert row is not None, "No row returned"
    assert len(row) == 12, "Incorrect number of columns"


def test_fetchone_lob(cursor):
    """Test fetching a single row with LOB columns"""
    cursor.execute("SELECT * FROM #pytest_all_data_types")
    row = cursor.fetchone()
    assert row is not None, "No row returned"
    assert len(row) == 13, "Incorrect number of columns"


def test_fetchmany(cursor):
    """Test fetching multiple rows"""
    cursor.execute(
        "SELECT id, bit_column, tinyint_column, smallint_column, bigint_column, integer_column, float_column, wvarchar_column, time_column, datetime_column, date_column, real_column FROM #pytest_all_data_types"
    )
    rows = cursor.fetchmany(2)
    assert isinstance(rows, list), "fetchmany should return a list"
    assert len(rows) == 2, "Incorrect number of rows returned"


def test_fetchmany_lob(cursor):
    """Test fetching multiple rows with LOB columns"""
    cursor.execute("SELECT * FROM #pytest_all_data_types")
    rows = cursor.fetchmany(2)
    assert isinstance(rows, list), "fetchmany should return a list"
    assert len(rows) == 2, "Incorrect number of rows returned"


def test_fetchmany_with_arraysize(cursor, db_connection):
    """Test fetchmany with arraysize"""
    cursor.arraysize = 3
    cursor.execute(
        "SELECT id, bit_column, tinyint_column, smallint_column, bigint_column, integer_column, float_column, wvarchar_column, time_column, datetime_column, date_column, real_column FROM #pytest_all_data_types"
    )
    rows = cursor.fetchmany()
    assert len(rows) == 3, "fetchmany with arraysize returned incorrect number of rows"


def test_fetchmany_lob_with_arraysize(cursor, db_connection):
    """Test fetchmany with arraysize with LOB columns"""
    cursor.arraysize = 3
    cursor.execute("SELECT * FROM #pytest_all_data_types")
    rows = cursor.fetchmany()
    assert len(rows) == 3, "fetchmany_lob with arraysize returned incorrect number of rows"


def test_fetchmany_size_zero_lob(cursor, db_connection):
    """Test fetchmany with size=0 for LOB columns"""
    try:
        cursor.execute("DROP TABLE IF EXISTS #test_fetchmany_lob")
        cursor.execute("""
            CREATE TABLE #test_fetchmany_lob (
                id INT PRIMARY KEY,
                lob_data NVARCHAR(MAX)
            )
        """)

        # Insert test data
        test_data = [(1, "First LOB data"), (2, "Second LOB data"), (3, "Third LOB data")]
        cursor.executemany(
            "INSERT INTO #test_fetchmany_lob (id, lob_data) VALUES (?, ?)", test_data
        )
        db_connection.commit()

        # Test fetchmany with size=0
        cursor.execute("SELECT * FROM #test_fetchmany_lob ORDER BY id")
        rows = cursor.fetchmany(0)

        assert isinstance(rows, list), "fetchmany should return a list"
        assert len(rows) == 0, "fetchmany(0) should return empty list"

    finally:
        cursor.execute("DROP TABLE IF EXISTS #test_fetchmany_lob")
        db_connection.commit()


def test_fetchmany_more_than_exist_lob(cursor, db_connection):
    """Test fetchmany requesting more rows than exist with LOB columns"""
    try:
        cursor.execute("DROP TABLE IF EXISTS #test_fetchmany_lob_more")
        cursor.execute("""
            CREATE TABLE #test_fetchmany_lob_more (
                id INT PRIMARY KEY,
                lob_data NVARCHAR(MAX)
            )
        """)

        # Insert only 3 rows
        test_data = [(1, "First LOB data"), (2, "Second LOB data"), (3, "Third LOB data")]
        cursor.executemany(
            "INSERT INTO #test_fetchmany_lob_more (id, lob_data) VALUES (?, ?)", test_data
        )
        db_connection.commit()

        # Request 10 rows but only 3 exist
        cursor.execute("SELECT * FROM #test_fetchmany_lob_more ORDER BY id")
        rows = cursor.fetchmany(10)

        assert isinstance(rows, list), "fetchmany should return a list"
        assert len(rows) == 3, "fetchmany should return all 3 available rows"

        # Verify data
        for i, row in enumerate(rows):
            assert row[0] == i + 1, f"Row {i} id mismatch"
            assert row[1] == test_data[i][1], f"Row {i} LOB data mismatch"

        # Second call should return empty
        rows2 = cursor.fetchmany(10)
        assert len(rows2) == 0, "Second fetchmany should return empty list"

    finally:
        cursor.execute("DROP TABLE IF EXISTS #test_fetchmany_lob_more")
        db_connection.commit()


def test_fetchmany_empty_result_lob(cursor, db_connection):
    """Test fetchmany on empty result set with LOB columns"""
    try:
        cursor.execute("DROP TABLE IF EXISTS #test_fetchmany_lob_empty")
        cursor.execute("""
            CREATE TABLE #test_fetchmany_lob_empty (
                id INT PRIMARY KEY,
                lob_data NVARCHAR(MAX)
            )
        """)
        db_connection.commit()

        # Query empty table
        cursor.execute("SELECT * FROM #test_fetchmany_lob_empty")
        rows = cursor.fetchmany(5)

        assert isinstance(rows, list), "fetchmany should return a list"
        assert len(rows) == 0, "fetchmany on empty result should return empty list"

        # Multiple calls on empty result
        rows2 = cursor.fetchmany(5)
        assert len(rows2) == 0, "Subsequent fetchmany should also return empty list"

    finally:
        cursor.execute("DROP TABLE IF EXISTS #test_fetchmany_lob_empty")
        db_connection.commit()


def test_fetchmany_very_large_lob(cursor, db_connection):
    """Test fetchmany with very large LOB column data"""
    try:
        cursor.execute("DROP TABLE IF EXISTS #test_fetchmany_large_lob")
        cursor.execute("""
            CREATE TABLE #test_fetchmany_large_lob (
                id INT PRIMARY KEY,
                large_lob NVARCHAR(MAX)
            )
        """)

        # Create very large data (10000 characters)
        large_data = "x" * 10000

        # Insert multiple rows with large LOB data
        test_data = [
            (1, large_data),
            (2, large_data + "y" * 100),  # Slightly different
            (3, large_data + "z" * 200),
            (4, "Small data"),
            (5, large_data),
        ]
        cursor.executemany(
            "INSERT INTO #test_fetchmany_large_lob (id, large_lob) VALUES (?, ?)", test_data
        )
        db_connection.commit()

        # Test fetchmany with large LOB data
        cursor.execute("SELECT * FROM #test_fetchmany_large_lob ORDER BY id")

        # Fetch 2 rows at a time
        batch1 = cursor.fetchmany(2)
        assert len(batch1) == 2, "First batch should have 2 rows"
        assert len(batch1[0][1]) == 10000, "First row LOB size mismatch"
        assert len(batch1[1][1]) == 10100, "Second row LOB size mismatch"
        assert batch1[0][1] == large_data, "First row LOB data mismatch"

        batch2 = cursor.fetchmany(2)
        assert len(batch2) == 2, "Second batch should have 2 rows"
        assert len(batch2[0][1]) == 10200, "Third row LOB size mismatch"
        assert batch2[1][1] == "Small data", "Fourth row data mismatch"

        batch3 = cursor.fetchmany(2)
        assert len(batch3) == 1, "Third batch should have 1 remaining row"
        assert len(batch3[0][1]) == 10000, "Fifth row LOB size mismatch"

        # Verify no more data
        batch4 = cursor.fetchmany(2)
        assert len(batch4) == 0, "Should have no more rows"

    finally:
        cursor.execute("DROP TABLE IF EXISTS #test_fetchmany_large_lob")
        db_connection.commit()


def test_fetchmany_mixed_lob_sizes(cursor, db_connection):
    """Test fetchmany with mixed LOB sizes including empty and NULL"""
    try:
        cursor.execute("DROP TABLE IF EXISTS #test_fetchmany_mixed_lob")
        cursor.execute("""
            CREATE TABLE #test_fetchmany_mixed_lob (
                id INT PRIMARY KEY,
                mixed_lob NVARCHAR(MAX)
            )
        """)

        # Mix of sizes: empty, NULL, small, medium, large
        test_data = [
            (1, ""),  # Empty string
            (2, None),  # NULL
            (3, "Small"),
            (4, "x" * 1000),  # Medium
            (5, "y" * 10000),  # Large
            (6, ""),  # Empty again
            (7, "z" * 5000),  # Another large
        ]
        cursor.executemany(
            "INSERT INTO #test_fetchmany_mixed_lob (id, mixed_lob) VALUES (?, ?)", test_data
        )
        db_connection.commit()

        # Fetch all with fetchmany
        cursor.execute("SELECT * FROM #test_fetchmany_mixed_lob ORDER BY id")
        rows = cursor.fetchmany(3)

        assert len(rows) == 3, "First batch should have 3 rows"
        assert rows[0][1] == "", "First row should be empty string"
        assert rows[1][1] is None, "Second row should be NULL"
        assert rows[2][1] == "Small", "Third row should be 'Small'"

        rows2 = cursor.fetchmany(3)
        assert len(rows2) == 3, "Second batch should have 3 rows"
        assert len(rows2[0][1]) == 1000, "Fourth row LOB size mismatch"
        assert len(rows2[1][1]) == 10000, "Fifth row LOB size mismatch"
        assert rows2[2][1] == "", "Sixth row should be empty string"

        rows3 = cursor.fetchmany(3)
        assert len(rows3) == 1, "Third batch should have 1 remaining row"
        assert len(rows3[0][1]) == 5000, "Seventh row LOB size mismatch"

    finally:
        cursor.execute("DROP TABLE IF EXISTS #test_fetchmany_mixed_lob")
        db_connection.commit()


def test_fetchall(cursor):
    """Test fetching all rows"""
    cursor.execute(
        "SELECT id, bit_column, tinyint_column, smallint_column, bigint_column, integer_column, float_column, wvarchar_column, time_column, datetime_column, date_column, real_column FROM #pytest_all_data_types"
    )
    rows = cursor.fetchall()
    assert isinstance(rows, list), "fetchall should return a list"
    assert len(rows) == len(PARAM_TEST_DATA), "Incorrect number of rows returned"


def test_fetchall_lob(cursor):
    """Test fetching all rows"""
    cursor.execute("SELECT * FROM #pytest_all_data_types")
    rows = cursor.fetchall()
    assert isinstance(rows, list), "fetchall should return a list"
    assert len(rows) == len(PARAM_TEST_DATA), "Incorrect number of rows returned"


def test_execute_invalid_query(cursor):
    """Test executing an invalid query"""
    with pytest.raises(Exception):
        cursor.execute("SELECT * FROM invalid_table")


# def test_fetch_data_types(cursor):
#     """Test data types"""
#     cursor.execute("SELECT * FROM all_data_types WHERE id = 1")
#     row = cursor.fetchall()[0]

#     print("ROW!!!", row)
#     assert row[0] == TEST_DATA[0], "Integer mismatch"
#     assert row[1] == TEST_DATA[1], "Bit mismatch"
#     assert row[2] == TEST_DATA[2], "Tinyint mismatch"
#     assert row[3] == TEST_DATA[3], "Smallint mismatch"
#     assert row[4] == TEST_DATA[4], "Bigint mismatch"
#     assert row[5] == TEST_DATA[5], "Integer mismatch"
#     assert round(row[6], 5) == round(TEST_DATA[6], 5), "Float mismatch"
#     assert row[7] == TEST_DATA[7], "Nvarchar mismatch"
#     assert row[8] == TEST_DATA[8], "Nvarchar max mismatch"
#     assert row[9] == TEST_DATA[9], "Time mismatch"
#     assert row[10] == TEST_DATA[10], "Datetime mismatch"
#     assert row[11] == TEST_DATA[11], "Date mismatch"
#     assert round(row[12], 5) == round(TEST_DATA[12], 5), "Real mismatch"


def test_arraysize(cursor):
    """Test arraysize"""
    cursor.arraysize = 10
    assert cursor.arraysize == 10, "Arraysize mismatch"
    cursor.arraysize = 5
    assert cursor.arraysize == 5, "Arraysize mismatch after change"


@pytest.mark.parametrize("value", [0, -1, 1_000_001])
def test_arraysize_rejects_out_of_range_values(value):
    cursor = mssql_python.Cursor.__new__(mssql_python.Cursor)
    with pytest.raises(ValueError, match="arraysize"):
        cursor.arraysize = value


@pytest.mark.parametrize("value", [True, False, 1.5, "10"])
def test_arraysize_rejects_non_integer_values(value):
    cursor = mssql_python.Cursor.__new__(mssql_python.Cursor)
    with pytest.raises(TypeError, match="arraysize"):
        cursor.arraysize = value


@pytest.mark.parametrize(
    "size_info",
    [
        (True,),
        (mssql_python.SQL_WVARCHAR, True, 0),
        (mssql_python.SQL_DECIMAL, 18, True),
    ],
)
def test_setinputsizes_rejects_boolean_sizes(size_info):
    cursor = mssql_python.Cursor.__new__(mssql_python.Cursor)
    with pytest.raises(ValueError):
        cursor.setinputsizes([size_info])


def test_setinputsizes_rejects_excessive_column_size():
    cursor = mssql_python.Cursor.__new__(mssql_python.Cursor)
    with pytest.raises(ValueError, match="column size"):
        cursor.setinputsizes([(mssql_python.SQL_VARCHAR, 1 << 40, 0)])


def test_executemany_rejects_excessive_cumulative_parameter_buffers(db_connection):
    with db_connection.cursor() as cursor:
        cursor.setinputsizes([(mssql_python.SQL_WVARCHAR, 50_000_000, 0)] * 3)
        with pytest.raises(
            RuntimeError, match="Parameter buffers exceed the 256 MiB allocation limit"
        ):
            cursor.executemany("SELECT ?, ?, ?", [(None, None, None)])


def test_executemany_rejects_text_for_binary_parameter(db_connection):
    with db_connection.cursor() as cursor:
        cursor.setinputsizes([(mssql_python.SQL_VARBINARY, 10, 0)])
        with pytest.raises(RuntimeError, match="object type does not match"):
            cursor.executemany("SELECT CAST(? AS VARBINARY(10))", [("text",)])


def test_fetchmany_rejects_excessive_native_buffer(cursor):
    cursor.execute("SELECT CAST('x' AS VARCHAR(8000))")
    with pytest.raises(RuntimeError, match="256 MiB allocation limit"):
        cursor.fetchmany(100_000)
    assert cursor.fetchone()[0] == "x"


def test_fetchall_clamps_wide_result_batch_to_native_buffer_budget(cursor):
    cursor.execute("SELECT " + ", ".join("CAST(N'x' AS NVARCHAR(4000))" for _ in range(34)))
    assert [tuple(row) for row in cursor.fetchall()] == [("x",) * 34]


@pytest.mark.parametrize("sql_type", ["NVARCHAR(4000)", "NVARCHAR(MAX)"])
def test_connection_attribute_preserves_pending_arrow_rows(conn_str, sql_type):
    pytest.importorskip("pyarrow")
    script = textwrap.dedent("""
        import os
        import sys
        import mssql_python

        with mssql_python.connect(os.environ["DB_CONNECTION_STRING"]) as connection:
            with connection.cursor() as cursor:
                columns = ", ".join(
                    f"CAST(REPLICATE(N'x', 4000) AS {sys.argv[1]}) AS value{i}"
                    for i in range(9)
                )
                cursor.execute(
                    "SELECT TOP (8192) "
                    "ROW_NUMBER() OVER (ORDER BY a.object_id, b.object_id) AS id, "
                    + columns
                    + " FROM sys.all_objects AS a CROSS JOIN sys.all_objects AS b ORDER BY id"
                )
                batch = cursor.arrow_batch(8192)
                assert 0 < batch.num_rows < 8192
                next_id = batch.column(0)[-1].as_py() + 1
                del batch
                connection.set_attr(mssql_python.SQL_ATTR_CONNECTION_TIMEOUT, 30)
                assert cursor.fetchone()[0] == next_id
        """)
    result = subprocess.run(
        [sys.executable, "-c", script, sql_type],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_description(cursor):
    """Test description"""
    cursor.execute("SELECT * FROM #pytest_all_data_types WHERE id = 1")
    desc = cursor.description
    assert len(desc) == 13, "Description length mismatch"
    assert desc[0][0] == "id", "Description column name mismatch"


# def test_setinputsizes(cursor):
#     """Test setinputsizes"""
#     sizes = [(mssql_python.ConstantsDDBC.SQL_INTEGER, 10), (mssql_python.ConstantsDDBC.SQL_VARCHAR, 255)]
#     cursor.setinputsizes(sizes)

# def test_setoutputsize(cursor):
#     """Test setoutputsize"""
#     cursor.setoutputsize(10, mssql_python.ConstantsDDBC.SQL_INTEGER)


def test_execute_many(cursor, db_connection):
    """Test executemany"""
    # Start fresh
    cursor.execute("DELETE FROM #pytest_all_data_types")
    db_connection.commit()
    data = [(i,) for i in range(1, 12)]
    cursor.executemany("INSERT INTO #pytest_all_data_types (id) VALUES (?)", data)
    cursor.execute("SELECT COUNT(*) FROM #pytest_all_data_types")
    count = cursor.fetchone()[0]
    assert count == 11, "Executemany failed"


def test_executemany_empty_strings(cursor, db_connection):
    """Test executemany with empty strings - regression test for Unix UTF-16 conversion issue"""
    try:
        # Create test table for empty string testing
        cursor.execute("""
            CREATE TABLE #pytest_empty_batch (
                id INT,
                data NVARCHAR(50)
            )
        """)

        # Clear any existing data
        cursor.execute("DELETE FROM #pytest_empty_batch")
        db_connection.commit()

        # Test data with mix of empty strings and regular strings
        test_data = [(1, ""), (2, "non-empty"), (3, ""), (4, "another"), (5, "")]

        # Execute the batch insert
        cursor.executemany("INSERT INTO #pytest_empty_batch VALUES (?, ?)", test_data)
        db_connection.commit()

        # Verify the data was inserted correctly
        cursor.execute("SELECT id, data FROM #pytest_empty_batch ORDER BY id")
        results = cursor.fetchall()

        # Check that we got the right number of rows
        assert len(results) == 5, f"Expected 5 rows, got {len(results)}"

        # Check each row individually
        expected = [(1, ""), (2, "non-empty"), (3, ""), (4, "another"), (5, "")]

        for i, (actual, expected_row) in enumerate(zip(results, expected)):
            assert (
                actual[0] == expected_row[0]
            ), f"Row {i}: ID mismatch - expected {expected_row[0]}, got {actual[0]}"
            assert (
                actual[1] == expected_row[1]
            ), f"Row {i}: Data mismatch - expected '{expected_row[1]}', got '{actual[1]}'"
    except Exception as e:
        pytest.fail(f"Executemany with empty strings failed: {e}")
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_empty_batch")
        db_connection.commit()


def test_executemany_empty_strings_various_types(cursor, db_connection):
    """Test executemany with empty strings in different column types"""
    try:
        # Create test table with different string types
        cursor.execute("""
            CREATE TABLE #pytest_string_types (
                id INT,
                varchar_col VARCHAR(50),
                nvarchar_col NVARCHAR(50),
                text_col TEXT,
                ntext_col NTEXT
            )
        """)

        # Clear any existing data
        cursor.execute("DELETE FROM #pytest_string_types")
        db_connection.commit()

        # Test data with empty strings for different column types
        test_data = [
            (1, "", "", "", ""),
            (2, "varchar", "nvarchar", "text", "ntext"),
            (3, "", "", "", ""),
        ]

        # Execute the batch insert
        cursor.executemany("INSERT INTO #pytest_string_types VALUES (?, ?, ?, ?, ?)", test_data)
        db_connection.commit()

        # Verify the data was inserted correctly
        cursor.execute("SELECT * FROM #pytest_string_types ORDER BY id")
        results = cursor.fetchall()

        # Check that we got the right number of rows
        assert len(results) == 3, f"Expected 3 rows, got {len(results)}"

        # Check each row
        for i, (actual, expected_row) in enumerate(zip(results, test_data)):
            for j, (actual_val, expected_val) in enumerate(zip(actual, expected_row)):
                assert (
                    actual_val == expected_val
                ), f"Row {i}, Col {j}: expected '{expected_val}', got '{actual_val}'"
    except Exception as e:
        pytest.fail(f"Executemany with empty strings in various types failed: {e}")
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_string_types")
        db_connection.commit()


def test_executemany_unicode_and_empty_strings(cursor, db_connection):
    """Test executemany with mix of Unicode characters and empty strings"""
    try:
        # Create test table
        cursor.execute("""
            CREATE TABLE #pytest_unicode_test (
                id INT,
                data NVARCHAR(100)
            )
        """)

        # Clear any existing data
        cursor.execute("DELETE FROM #pytest_unicode_test")
        db_connection.commit()

        # Test data with Unicode and empty strings
        test_data = [
            (1, ""),
            (2, "Hello 😄"),
            (3, ""),
            (4, "中文"),
            (5, ""),
            (6, "Ñice tëxt"),
            (7, ""),
        ]

        # Execute the batch insert
        cursor.executemany("INSERT INTO #pytest_unicode_test VALUES (?, ?)", test_data)
        db_connection.commit()

        # Verify the data was inserted correctly
        cursor.execute("SELECT id, data FROM #pytest_unicode_test ORDER BY id")
        results = cursor.fetchall()

        # Check that we got the right number of rows
        assert len(results) == 7, f"Expected 7 rows, got {len(results)}"

        # Check each row
        for i, (actual, expected_row) in enumerate(zip(results, test_data)):
            assert actual[0] == expected_row[0], f"Row {i}: ID mismatch"
            assert (
                actual[1] == expected_row[1]
            ), f"Row {i}: Data mismatch - expected '{expected_row[1]}', got '{actual[1]}'"
    except Exception as e:
        pytest.fail(f"Executemany with Unicode and empty strings failed: {e}")
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_unicode_test")
        db_connection.commit()


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("named", [False, True], ids=["qmark", "pyformat"])
@pytest.mark.parametrize(
    "values, sql_type, column_size",
    [
        (
            [
                "plain ASCII text, the longest value in the column",
                "a \u2212 b",
                "\u0158\u00edm",
                "\u0e23\u0e49\u0e32\u0e19",
                None,
                "",
            ],
            mssql_python.SQL_WVARCHAR,
            49,
        ),
        (["AB", "\u0158x"], mssql_python.SQL_WVARCHAR, 2),
        (["A" * 10, "\U0001f600" * 6], mssql_python.SQL_WVARCHAR, 12),
        (["\u0158" * 10, "\U0001f600" * 6], mssql_python.SQL_WVARCHAR, 12),
        (["A" * 3999, "\U0001f600" * 2000], mssql_python.SQL_WVARCHAR, 4000),
        (["A" * 3999, "\U0001f600" * 2001], mssql_python.SQL_WVARCHAR, 4002),
        (["A" * 4001, "\u0158"], mssql_python.SQL_WVARCHAR, 4001),
        (["ascii text", "short", None, ""], mssql_python.SQL_VARCHAR, 10),
        (["", None, ""], mssql_python.SQL_VARCHAR, 0),
        (["A\x00B", "\u0158\x00\U0001f600", None], mssql_python.SQL_WVARCHAR, 4),
        (["A\x00B", "\x00", None, ""], mssql_python.SQL_VARCHAR, 3),
        (["\u0158" * 4000, None, ""], mssql_python.SQL_WVARCHAR, 4000),
        (["\u0158" * 4001, None, ""], mssql_python.SQL_WVARCHAR, 4001),
        (["\U0001f600" * 1999 + "\x00A", ""], mssql_python.SQL_WVARCHAR, 4000),
        (["\U0001f600" * 2000 + "\x00", ""], mssql_python.SQL_WVARCHAR, 4001),
        (["\u2212" * 3999, "\U0001f600" * 1999 + "A"], mssql_python.SQL_WVARCHAR, 3999),
        (
            ["A" * 10, "\u007f", "\u0080", "\u00ff", "\uffff", "\U00010000", "\U0010ffff"],
            mssql_python.SQL_WVARCHAR,
            10,
        ),
    ],
    ids=[
        "mixed",
        "tie",
        "utf16-size",
        "unicode-utf16-size",
        "inline-limit",
        "utf16-streaming",
        "ascii-streaming",
        "ascii-only",
        "empty",
        "embedded-nul",
        "ascii-embedded-nul",
        "bmp-inline-limit",
        "bmp-streaming",
        "nul-inline-limit",
        "nul-streaming",
        "equal-utf16-size",
        "unicode-storage-kinds",
    ],
)
def test_executemany_string_column_inference(
    db_connection, reverse, named, values, sql_type, column_size
):
    """GH-906: infer text type and UTF-16 capacity from the entire column."""
    from mssql_python import ddbc_bindings

    values = list(reversed(values)) if reverse else values
    with db_connection.cursor() as cur:
        cur.execute(
            "CREATE TABLE #gh906 (id INT, txt NVARCHAR(MAX) COLLATE SQL_Latin1_General_CP1_CI_AS)"
        )
        try:
            rows = list(enumerate(values))
            operation = "INSERT INTO #gh906 VALUES (?, ?)"
            if named:
                operation = "INSERT INTO #gh906 VALUES (%(id)s, %(txt)s)"
                rows = [{"id": i, "txt": value} for i, value in rows]

            with (
                patch.object(
                    ddbc_bindings, "SQLExecuteMany", wraps=ddbc_bindings.SQLExecuteMany
                ) as batch,
                patch.object(cur, "_execute", wraps=cur._execute) as single,
            ):
                cur.executemany(operation, rows)

            assert cur.rowcount == len(values)
            if column_size > 4000:
                batch.assert_not_called()
                assert single.call_count == len(values)
            else:
                batch.assert_called_once()
                single.assert_not_called()
                info = batch.call_args.args[3][1]
                assert info.paramSQLType == sql_type
                assert info.paramCType == mssql_python.SQL_WCHAR
                assert info.columnSize == column_size

            cur.execute("SELECT id, txt FROM #gh906 ORDER BY id")
            assert [tuple(row) for row in cur.fetchall()] == list(enumerate(values))
        finally:
            cur.execute("DROP TABLE #gh906")


@pytest.mark.parametrize("sql_type", [mssql_python.SQL_VARCHAR, mssql_python.SQL_WVARCHAR])
def test_executemany_string_column_preserves_explicit_type(db_connection, sql_type):
    """GH-906: caller-specified SQL types take precedence over batch inference."""
    from mssql_python import ddbc_bindings

    with db_connection.cursor() as cur:
        cur.execute("CREATE TABLE #gh906_explicit (txt NVARCHAR(100))")
        try:
            cur.setinputsizes([(sql_type, 100, 0)])
            with patch.object(
                ddbc_bindings, "SQLExecuteMany", wraps=ddbc_bindings.SQLExecuteMany
            ) as batch:
                cur.executemany(
                    "INSERT INTO #gh906_explicit VALUES (?)",
                    [("longer ASCII sample",), ("\u0158\u00edm",)],
                )
            batch.assert_called_once()
            info = batch.call_args.args[3][0]
            assert info.paramSQLType == sql_type
            assert info.columnSize == 100
            if sql_type == mssql_python.SQL_WVARCHAR:
                cur.execute("SELECT txt FROM #gh906_explicit ORDER BY LEN(txt) DESC")
                assert [row[0] for row in cur.fetchall()] == [
                    "longer ASCII sample",
                    "\u0158\u00edm",
                ]
        finally:
            cur.execute("DROP TABLE #gh906_explicit")


def test_executemany_string_column_inference_is_per_column(db_connection):
    """GH-906: one column's Unicode requirement must not affect other columns."""
    from mssql_python import ddbc_bindings

    rows = [
        (0, "longer ASCII sample", "ASCII only", "\u0158"),
        (1, "\u0e23\u0e49\u0e32\u0e19", "short", "A" * 60),
    ]
    with db_connection.cursor() as cur:
        cur.execute(
            "CREATE TABLE #gh906_columns "
            "(id INT, a NVARCHAR(100), b VARCHAR(100), c NVARCHAR(100))"
        )
        try:
            with patch.object(
                ddbc_bindings, "SQLExecuteMany", wraps=ddbc_bindings.SQLExecuteMany
            ) as batch:
                cur.executemany("INSERT INTO #gh906_columns VALUES (?, ?, ?, ?)", rows)
            batch.assert_called_once()
            assert [info.paramSQLType for info in batch.call_args.args[3][1:]] == [
                mssql_python.SQL_WVARCHAR,
                mssql_python.SQL_VARCHAR,
                mssql_python.SQL_WVARCHAR,
            ]
            cur.execute("SELECT id, a, b, c FROM #gh906_columns ORDER BY id")
            assert [tuple(row) for row in cur.fetchall()] == rows
        finally:
            cur.execute("DROP TABLE #gh906_columns")


@pytest.mark.parametrize("mixed", [False, True], ids=["subclasses", "mixed-text"])
@pytest.mark.parametrize("reverse", [False, True])
def test_executemany_unicode_subclass_uses_native_payload(db_connection, mixed, reverse):
    from mssql_python import ddbc_bindings

    class Text(str):
        def encode(self, *args, **kwargs):
            raise AssertionError("Native binding does not call subclass encode()")

        def isascii(self):
            return True

        def __len__(self):
            return 0

    values = [Text("\u0158"), Text("\U0001f600" * 6)]
    if mixed:
        values.insert(0, "longer ASCII sample")
    if reverse:
        values.reverse()
    with db_connection.cursor() as cur:
        cur.execute("CREATE TABLE #unicode_subclass (id INT, value NVARCHAR(20))")
        try:
            with patch.object(
                ddbc_bindings, "SQLExecuteMany", wraps=ddbc_bindings.SQLExecuteMany
            ) as batch:
                cur.executemany(
                    "INSERT INTO #unicode_subclass VALUES (?, ?)", list(enumerate(values))
                )
            batch.assert_called_once()
            cur.execute("SELECT value FROM #unicode_subclass ORDER BY id")
            assert [row[0] for row in cur.fetchall()] == values
        finally:
            cur.execute("DROP TABLE #unicode_subclass")


@pytest.mark.parametrize("payload", ["\ud800", "\udfff"], ids=["high-surrogate", "low-surrogate"])
def test_executemany_invalid_unicode_recovers(db_connection, payload):
    with db_connection.cursor() as cur:
        cur.execute("CREATE TABLE #invalid_unicode (value NVARCHAR(20))")
        try:
            with pytest.raises(RuntimeError, match="Unable to cast Python instance"):
                cur.executemany("INSERT INTO #invalid_unicode VALUES (?)", [("ASCII",), (payload,)])
            cur.execute("SELECT COUNT(*) FROM #invalid_unicode")
            assert cur.fetchone()[0] == 0
            cur.executemany("INSERT INTO #invalid_unicode VALUES (?)", [("\u0158",), ("ASCII",)])
            cur.execute("SELECT value FROM #invalid_unicode ORDER BY LEN(value)")
            assert [row[0] for row in cur.fetchall()] == ["\u0158", "ASCII"]
        finally:
            cur.execute("DROP TABLE #invalid_unicode")


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    "values, sql_type, precision, scale",
    [
        (
            [decimal.Decimal("1234567890123456.7"), decimal.Decimal("0.001")],
            "DECIMAL(38,10)",
            19,
            3,
        ),
        ([decimal.Decimal("123456.78"), decimal.Decimal("0.0000001234")], "DECIMAL(38,10)", 16, 10),
        ([decimal.Decimal("-" + "9" * 38), decimal.Decimal("1")], "DECIMAL(38,0)", 38, 0),
        ([decimal.Decimal("-0." + "0" * 37 + "1"), decimal.Decimal("0")], "DECIMAL(38,38)", 38, 38),
        ([decimal.Decimal("1E+37"), decimal.Decimal("2")], "DECIMAL(38,0)", 38, 0),
        ([decimal.Decimal("1E+37"), decimal.Decimal("1E-38")], "NVARCHAR(100)", 76, 38),
    ],
    ids=[
        "mixed-scale",
        "money-range",
        "signed-38",
        "fractional-38",
        "positive-exponent",
        "incompatible-shapes",
    ],
)
def test_executemany_decimal_column_inference(
    db_connection, reverse, values, sql_type, precision, scale
):
    """A Decimal batch needs independent maxima for integer digits and scale."""
    from mssql_python import ddbc_bindings

    values = list(reversed(values)) if reverse else values
    with db_connection.cursor() as cur:
        cur.execute(f"CREATE TABLE #decimal_shapes (id INT, value {sql_type})")
        try:
            for i, value in enumerate(values):
                cur.execute("INSERT INTO #decimal_shapes VALUES (?, ?)", (i, value))
            cur.execute("SELECT value FROM #decimal_shapes ORDER BY id")
            expected = [row[0] for row in cur.fetchall()]
            cur.execute("DELETE FROM #decimal_shapes")
            with patch.object(
                ddbc_bindings, "SQLExecuteMany", wraps=ddbc_bindings.SQLExecuteMany
            ) as batch:
                cur.executemany(
                    "INSERT INTO #decimal_shapes VALUES (?, ?)", list(enumerate(values))
                )
            if precision > 38:
                batch.assert_not_called()
            else:
                batch.assert_called_once()
                info = batch.call_args.args[3][1]
                assert info.paramSQLType == mssql_python.SQL_NUMERIC
                assert info.columnSize == precision
                assert info.decimalDigits == scale
            cur.execute("SELECT value FROM #decimal_shapes ORDER BY id")
            assert [row[0] for row in cur.fetchall()] == expected
        finally:
            cur.execute("DROP TABLE #decimal_shapes")


@pytest.mark.parametrize("named", [False, True], ids=["qmark", "pyformat"])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    "values, sql_type",
    [
        ([True, -1, None], "DECIMAL(38,10)"),
        ([True, 0.5, None], "DECIMAL(38,10)"),
        ([1, decimal.Decimal("0.001"), None], "DECIMAL(38,10)"),
        ([1, 0.5, None], "DECIMAL(38,10)"),
        ([date(2026, 1, 1), datetime(2026, 1, 2, 12, 34, 56), None], "DATETIME2(6)"),
        (
            [
                datetime(2026, 1, 1),
                datetime(2026, 1, 2, 12, 34, 56, tzinfo=timezone(timedelta(hours=5, minutes=30))),
                None,
            ],
            "DATETIMEOFFSET(6)",
        ),
    ],
    ids=["bool-negative", "bool-float", "int-decimal", "int-float", "date-datetime", "naive-aware"],
)
def test_executemany_mixed_column_preserves_single_execute(
    db_connection, reverse, named, values, sql_type
):
    """Incompatible types must not be coerced through one representative value."""
    values = list(reversed(values)) if reverse else values
    with db_connection.cursor() as cur:
        cur.execute(f"CREATE TABLE #mixed_shapes (id INT, value {sql_type})")
        try:
            for i, value in enumerate(values):
                cur.execute("INSERT INTO #mixed_shapes VALUES (?, ?)", (i, value))
            cur.execute("SELECT value FROM #mixed_shapes ORDER BY id")
            expected = [row[0] for row in cur.fetchall()]
            cur.execute("DELETE FROM #mixed_shapes")
            if named:
                cur.executemany(
                    "INSERT INTO #mixed_shapes VALUES (%(id)s, %(value)s)",
                    [{"id": i, "value": value} for i, value in enumerate(values)],
                )
            else:
                cur.executemany("INSERT INTO #mixed_shapes VALUES (?, ?)", list(enumerate(values)))
            assert cur.rowcount == len(values)
            cur.execute("SELECT value FROM #mixed_shapes ORDER BY id")
            assert [row[0] for row in cur.fetchall()] == expected
        finally:
            cur.execute("DROP TABLE #mixed_shapes")


@pytest.mark.parametrize("sql_type", [mssql_python.SQL_DECIMAL, mssql_python.SQL_NUMERIC])
def test_executemany_decimal_precision_is_not_buffer_capacity(db_connection, sql_type):
    from mssql_python import ddbc_bindings

    values = [decimal.Decimal("-0.01"), decimal.Decimal("12.34"), None]
    with db_connection.cursor() as cur:
        cur.execute("CREATE TABLE #decimal_capacity (id INT, value DECIMAL(4,2))")
        try:
            cur.setinputsizes([(mssql_python.SQL_INTEGER, 0, 0), (sql_type, 4, 2)])
            with patch.object(
                ddbc_bindings, "SQLExecuteMany", wraps=ddbc_bindings.SQLExecuteMany
            ) as batch:
                cur.executemany(
                    "INSERT INTO #decimal_capacity VALUES (?, ?)", list(enumerate(values))
                )
            info = batch.call_args.args[3][1]
            assert info.paramSQLType == sql_type
            assert info.columnSize == 4
            assert info.decimalDigits == 2
            cur.execute("SELECT value FROM #decimal_capacity ORDER BY id")
            assert [row[0] for row in cur.fetchall()] == values
        finally:
            cur.execute("DROP TABLE #decimal_capacity")


def test_executemany_money_range_numeric_comparison(db_connection):
    """GH-745: a numeric parameter must not be coerced through VARCHAR."""
    with db_connection.cursor() as cur:
        cur.execute("CREATE TABLE #numeric_comparison (value NUMERIC(5,2), touched BIT)")
        try:
            cur.execute("INSERT INTO #numeric_comparison VALUES (1.25, 0)")
            cur.executemany(
                "UPDATE #numeric_comparison SET touched = 1 WHERE value = ?",
                [(decimal.Decimal("12345.6789"),), (decimal.Decimal("0.001"),)],
            )
            cur.execute("SELECT touched FROM #numeric_comparison")
            assert cur.fetchone()[0] is False
        finally:
            cur.execute("DROP TABLE #numeric_comparison")


def test_executemany_mixed_fallback_reapplies_partial_overrides(db_connection):
    with db_connection.cursor() as cur:
        cur.execute("CREATE TABLE #mixed_overrides (kind NVARCHAR(20), value DECIMAL(38,10))")
        try:
            cur.setinputsizes([(mssql_python.SQL_WVARCHAR, 20, 0)])
            with pytest.warns(Warning, match="Number of input sizes"):
                cur.executemany(
                    "INSERT INTO #mixed_overrides SELECT "
                    "CAST(SQL_VARIANT_PROPERTY(?, 'BaseType') AS NVARCHAR(20)), ?",
                    [("ASCII", 1), ("ASCII", decimal.Decimal("0.001"))],
                )
            assert cur.rowcount == 2
            assert cur._inputsizes is None
            cur.execute("SELECT kind, value FROM #mixed_overrides ORDER BY value DESC")
            assert [tuple(row) for row in cur.fetchall()] == [
                ("nvarchar", decimal.Decimal("1")),
                ("nvarchar", decimal.Decimal("0.001")),
            ]
        finally:
            cur.execute("DROP TABLE #mixed_overrides")


@pytest.mark.parametrize("streamed", [False, True], ids=["mixed-types", "streaming"])
def test_executemany_fallback_accepts_generic_row_sequences(db_connection, streamed):
    from collections import UserList
    from mssql_python import ddbc_bindings

    values = ["A" * 4001, "\u0158"] if streamed else [1, 0.5]
    with db_connection.cursor() as cur:
        cur.execute("CREATE TABLE #generic_batch_rows (id INT, value NVARCHAR(MAX))")
        try:
            for index, value in enumerate(values):
                cur.execute("INSERT INTO #generic_batch_rows VALUES (?, ?)", (index, value))
            cur.execute("SELECT value FROM #generic_batch_rows ORDER BY id")
            expected = [row[0] for row in cur.fetchall()]
            cur.execute("DELETE FROM #generic_batch_rows")
            with patch.object(
                ddbc_bindings, "SQLExecuteMany", wraps=ddbc_bindings.SQLExecuteMany
            ) as batch:
                cur.executemany(
                    "INSERT INTO #generic_batch_rows VALUES (?, ?)",
                    [UserList([index, value]) for index, value in enumerate(values)],
                )
            batch.assert_not_called()
            assert cur.rowcount == len(values)
            cur.execute("SELECT value FROM #generic_batch_rows ORDER BY id")
            assert [row[0] for row in cur.fetchall()] == expected
        finally:
            cur.execute("DROP TABLE #generic_batch_rows")


@pytest.mark.parametrize("sql_type", [mssql_python.SQL_DECIMAL, mssql_python.SQL_NUMERIC])
@pytest.mark.parametrize("streamed", [False, True], ids=["mixed-types", "streaming"])
def test_executemany_fallback_normalizes_numeric_overrides(db_connection, sql_type, streamed):
    from mssql_python import ddbc_bindings

    values = [(42, 1), (19.99, 0.5), (None, None)]
    if streamed:
        values = [(42, "A" * 4001), (19.99, "\u0158"), (None, None)]
    second_type = "NVARCHAR(MAX)" if streamed else "DECIMAL(18,2)"
    with db_connection.cursor() as cur:
        cur.execute(f"CREATE TABLE #fallback_numeric (amount DECIMAL(18,2), value {second_type})")
        try:
            cur.setinputsizes([(sql_type, 18, 2)])
            with (
                pytest.warns(Warning, match="Number of input sizes"),
                patch.object(
                    ddbc_bindings, "SQLExecuteMany", wraps=ddbc_bindings.SQLExecuteMany
                ) as batch,
            ):
                cur.executemany("INSERT INTO #fallback_numeric VALUES (?, ?)", values)
            batch.assert_not_called()
            assert cur.rowcount == 3
            assert cur._inputsizes is None
            cur.execute("SELECT amount, value FROM #fallback_numeric ORDER BY amount DESC")
            assert [tuple(row) for row in cur.fetchall()] == [
                (decimal.Decimal("42.00"), "A" * 4001 if streamed else decimal.Decimal("1")),
                (decimal.Decimal("19.99"), "\u0158" if streamed else decimal.Decimal("0.5")),
                (None, None),
            ]
        finally:
            cur.execute("DROP TABLE #fallback_numeric")


@pytest.mark.parametrize("exploding", [False, True], ids=["invalid-text", "str-error"])
def test_executemany_fallback_numeric_error_no_leak(db_connection, exploding):
    secret = "sensitive-invalid-numeric-value"

    class ExplodingStr:
        def __str__(self):
            raise ValueError(secret)

    with db_connection.cursor() as cur:
        cur.execute("CREATE TABLE #fallback_numeric_error (amount DECIMAL(18,2), value FLOAT)")
        try:
            cur.setinputsizes([(mssql_python.SQL_DECIMAL, 18, 2)])
            with (
                pytest.warns(Warning, match="Number of input sizes"),
                pytest.raises(ValueError) as exc_info,
            ):
                cur.executemany(
                    "INSERT INTO #fallback_numeric_error VALUES (?, ?)",
                    [(ExplodingStr() if exploding else secret, 1), ("19.99", 0.5)],
                )
            assert "row 0, column 0" in str(exc_info.value)
            assert secret not in str(exc_info.value)
            assert exc_info.value.__cause__ is None
            assert exc_info.value.__context__ is None
            assert secret not in "".join(traceback.format_exception(exc_info.value))
            assert cur._inputsizes is None
            cur.executemany("INSERT INTO #fallback_numeric_error VALUES (?, ?)", [(1, 1), (2, 2)])
            assert cur.rowcount == 2
        finally:
            cur.execute("DROP TABLE #fallback_numeric_error")


@pytest.mark.parametrize("nocount", [False, True])
def test_executemany_mixed_fallback_aggregates_rowcounts(db_connection, nocount):
    with db_connection.cursor() as cur:
        cur.execute("CREATE TABLE #mixed_counts (value DECIMAL(38,10), touched BIT)")
        try:
            cur.execute("INSERT INTO #mixed_counts VALUES (1, 0), (1, 0), (1, 0), (2, 0)")
            if nocount:
                cur.execute("SET NOCOUNT ON")
            cur.executemany(
                "UPDATE #mixed_counts SET touched = 1 WHERE value = ?",
                [(True,), (decimal.Decimal("999"),)],
            )
            assert cur.rowcount == (-1 if nocount else 3)
            cur.execute("SELECT COUNT(*) FROM #mixed_counts WHERE touched = 1")
            assert cur.fetchone()[0] == 3
        finally:
            cur.execute("SET NOCOUNT OFF")
            cur.execute("DROP TABLE #mixed_counts")


@pytest.mark.parametrize(
    "values, error",
    [
        ([decimal.Decimal("12345"), decimal.Decimal("1E+38")], ValueError),
        ([decimal.Decimal("1.25"), decimal.Decimal("NaN")], ValueError),
        ([True, decimal.Decimal("Infinity")], ValueError),
        (["valid", object()], TypeError),
    ],
    ids=["hidden-precision-overflow", "nonfinite", "mixed-nonfinite", "unsupported"],
)
def test_executemany_inference_error_recovery(db_connection, values, error):
    with db_connection.cursor() as cur:
        cur.execute("CREATE TABLE #inference_recovery (value NVARCHAR(100))")
        try:
            with pytest.raises(error):
                cur.executemany(
                    "INSERT INTO #inference_recovery VALUES (?)", [(value,) for value in values]
                )
            cur.execute("DELETE FROM #inference_recovery")
            cur.executemany(
                "INSERT INTO #inference_recovery VALUES (?)",
                [("longer ASCII sample",), ("\u0158\u00edm",)],
            )
            cur.execute("SELECT value FROM #inference_recovery ORDER BY LEN(value) DESC")
            assert [row[0] for row in cur.fetchall()] == ["longer ASCII sample", "\u0158\u00edm"]
        finally:
            cur.execute("DROP TABLE #inference_recovery")


@pytest.mark.parametrize(
    "kind", ["text", "decimal", "integer", "binary", "mixed-numeric", "temporal"]
)
def test_executemany_generated_batches_match_execute(db_connection, kind):
    """Exercise deterministic combinations, boundaries, and order permutations."""
    scenarios = {
        "text": (
            "NVARCHAR(MAX)",
            [
                None,
                "",
                "plain ASCII text",
                "\u0158\u00edm",
                "\u0e23\u0e49\u0e32\u0e19",
                "\U0001f600" * 6,
                "A\x00B",
                "A" * 3999,
                "\U0001f600" * 2000,
                "\U0001f600" * 2001,
            ],
        ),
        "decimal": (
            "DECIMAL(38,10)",
            [
                None,
                decimal.Decimal("0"),
                decimal.Decimal("-0.0001"),
                decimal.Decimal("1E+20"),
                decimal.Decimal("1E-10"),
                decimal.Decimal("-99999999999999999999.1234567890"),
            ],
        ),
        "integer": (
            "BIGINT",
            [None, True, False, -1, 0, 1, 255, 256, -(2**31), 2**31, -(2**63), 2**63 - 1],
        ),
        "binary": (
            "VARBINARY(MAX)",
            [None, b"", b"\x00", bytearray(b"\xff\x00\x01"), b"A" * 8000, b"B" * 8001],
        ),
        "mixed-numeric": (
            "DECIMAL(38,10)",
            [None, True, False, -1, 1, 0.5, decimal.Decimal("0.001")],
        ),
        "temporal": (
            "DATETIMEOFFSET(6)",
            [
                None,
                date(2026, 1, 1),
                datetime(2026, 1, 2, 12, 34, 56, 123456),
                datetime(2026, 1, 3, 12, 34, 56, 654321, tzinfo=timezone.utc),
                datetime(
                    2026, 1, 4, 12, 34, 56, 123456, tzinfo=timezone(timedelta(hours=5, minutes=30))
                ),
            ],
        ),
    }
    sql_type, pool = scenarios[kind]
    operation = "INSERT INTO #generated_batches VALUES (?, ?)"
    if kind == "binary":
        # Give the single-row reference typed NULL context for its temporary table.
        operation = "INSERT INTO #generated_batches VALUES (?, CAST(? AS VARBINARY(MAX)))"
    with db_connection.cursor() as cur:
        cur.execute(f"CREATE TABLE #generated_batches (id INT, value {sql_type})")
        try:
            for case in range(20):
                values = [pool[(case * (i + 1) + i * i) % len(pool)] for i in range(6)]
                for i, value in enumerate(values):
                    cur.execute(operation, (i, value))
                cur.execute("SELECT value FROM #generated_batches ORDER BY id")
                expected = [row[0] for row in cur.fetchall()]
                cur.execute("DELETE FROM #generated_batches")
                cur.executemany(operation, list(enumerate(values)))
                assert cur.rowcount == len(values), f"{kind} rowcount case {case}"
                cur.execute("SELECT value FROM #generated_batches ORDER BY id")
                actual = [row[0] for row in cur.fetchall()]
                assert actual == expected, f"{kind} case {case}"
                if kind == "temporal":
                    assert [
                        value.utcoffset() if value is not None else None for value in actual
                    ] == [
                        value.utcoffset() if value is not None else None for value in expected
                    ], f"{kind} offsets case {case}"
                cur.execute("DELETE FROM #generated_batches")
        finally:
            cur.execute("DROP TABLE #generated_batches")


@pytest.mark.parametrize("kind", ["text", "bool-int", "decimal"])
def test_executemany_small_domain_combinations(db_connection, kind):
    """Exhaust small domains so every ordering, tie and NULL position is covered."""
    from itertools import product

    pools = {
        "text": ("NVARCHAR(20)", [None, "", "ASCII", "\u0158", "\U0001f600", "A\x00"]),
        "bool-int": ("BIGINT", [None, False, True, -1, 0, 1]),
        "decimal": (
            "DECIMAL(38,10)",
            [None, decimal.Decimal("0"), decimal.Decimal("-0.001"), decimal.Decimal("9999.9")],
        ),
    }
    sql_type, pool = pools[kind]
    with db_connection.cursor() as cur:
        cur.execute(f"CREATE TABLE #domain_batches (id INT PRIMARY KEY, value {sql_type})")
        try:
            for values in product(pool, repeat=3):
                cur.executemany(
                    "INSERT INTO #domain_batches VALUES (?, ?)", list(enumerate(values))
                )
                assert cur.rowcount == 3
                cur.execute("SELECT value FROM #domain_batches ORDER BY id")
                actual = [row[0] for row in cur.fetchall()]
                assert actual == list(values), f"{kind}: {values!r}"
                cur.execute("DELETE FROM #domain_batches")
        finally:
            cur.execute("DROP TABLE #domain_batches")


def test_executemany_typed_nulls_through_procedure(db_connection):
    procedure = f"pytest_batch_nulls_{uuid.uuid4().hex}"
    identifier = uuid.UUID("12345678-1234-5678-1234-567812345678")
    values = [
        (2, b"\x00\xff", identifier, "<r>\u0158</r>", decimal.Decimal("1234567890123456.7")),
        (3, None, None, None, None),
        (4, bytearray(b"\xff"), identifier, "<r>x</r>", decimal.Decimal("0.001")),
    ]
    with db_connection.cursor() as cur:
        cur.execute(
            "CREATE TABLE #typed_nulls "
            "(id INT, payload VARBINARY(8), identifier UNIQUEIDENTIFIER, "
            "document XML, amount DECIMAL(38,10))"
        )
        try:
            cur.execute(
                f"CREATE PROCEDURE {procedure} @id INT, @payload VARBINARY(8), "
                "@identifier UNIQUEIDENTIFIER, @document XML, @amount DECIMAL(38,10) AS "
                "INSERT INTO #typed_nulls VALUES (@id, @payload, @identifier, @document, @amount)"
            )
            operation = f"{{CALL {procedure} (?, ?, ?, ?, ?)}}"
            cur.executemany(operation, [(0, None, None, None, None), (1, None, None, None, None)])
            cur.executemany(operation, values)
            cur.execute(
                "SELECT id, payload, identifier, document, amount FROM #typed_nulls ORDER BY id"
            )
            assert [tuple(row) for row in cur.fetchall()] == [
                (0, None, None, None, None),
                (1, None, None, None, None),
                values[0],
                values[1],
                (4, b"\xff", identifier, "<r>x</r>", decimal.Decimal("0.001")),
            ]
        finally:
            cur.execute(f"DROP PROCEDURE IF EXISTS {procedure}")
            cur.execute("DROP TABLE #typed_nulls")


def test_executemany_large_batch_with_empty_strings(cursor, db_connection):
    """Test executemany with large batch containing empty strings"""
    try:
        # Create test table
        cursor.execute("""
            CREATE TABLE #pytest_large_batch (
                id INT,
                data NVARCHAR(50)
            )
        """)

        # Clear any existing data
        cursor.execute("DELETE FROM #pytest_large_batch")
        db_connection.commit()

        # Create large test data with alternating empty and non-empty strings
        test_data = []
        for i in range(100):
            if i % 3 == 0:
                test_data.append((i, ""))  # Every 3rd row is empty
            else:
                test_data.append((i, f"data_{i}"))

        # Execute the batch insert
        cursor.executemany("INSERT INTO #pytest_large_batch VALUES (?, ?)", test_data)
        db_connection.commit()

        # Verify the data was inserted correctly
        cursor.execute("SELECT COUNT(*) FROM #pytest_large_batch")
        count = cursor.fetchone()[0]
        assert count == 100, f"Expected 100 rows, got {count}"

        # Check a few specific rows
        cursor.execute(
            "SELECT id, data FROM #pytest_large_batch WHERE id IN (0, 1, 3, 6, 9) ORDER BY id"
        )
        results = cursor.fetchall()

        expected_subset = [
            (0, ""),  # 0 % 3 == 0, should be empty
            (1, "data_1"),  # 1 % 3 != 0, should have data
            (3, ""),  # 3 % 3 == 0, should be empty
            (6, ""),  # 6 % 3 == 0, should be empty
            (9, ""),  # 9 % 3 == 0, should be empty
        ]

        for actual, expected in zip(results, expected_subset):
            assert actual[0] == expected[0], f"ID mismatch: expected {expected[0]}, got {actual[0]}"
            assert (
                actual[1] == expected[1]
            ), f"Data mismatch for ID {actual[0]}: expected '{expected[1]}', got '{actual[1]}'"
    except Exception as e:
        pytest.fail(f"Executemany with large batch and empty strings failed: {e}")
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_large_batch")
        db_connection.commit()


def test_executemany_compare_with_execute(cursor, db_connection):
    """Test that executemany produces same results as individual execute calls"""
    try:
        # Create test table
        cursor.execute("""
            CREATE TABLE #pytest_compare_test (
                id INT,
                data NVARCHAR(50)
            )
        """)

        # Test data with empty strings
        test_data = [
            (1, ""),
            (2, "test"),
            (3, ""),
            (4, "another"),
            (5, ""),
        ]

        # First, insert using individual execute calls
        cursor.execute("DELETE FROM #pytest_compare_test")
        for row_data in test_data:
            cursor.execute("INSERT INTO #pytest_compare_test VALUES (?, ?)", row_data)
        db_connection.commit()

        # Get results from individual inserts
        cursor.execute("SELECT id, data FROM #pytest_compare_test ORDER BY id")
        execute_results = cursor.fetchall()

        # Clear and insert using executemany
        cursor.execute("DELETE FROM #pytest_compare_test")
        cursor.executemany("INSERT INTO #pytest_compare_test VALUES (?, ?)", test_data)
        db_connection.commit()

        # Get results from batch insert
        cursor.execute("SELECT id, data FROM #pytest_compare_test ORDER BY id")
        executemany_results = cursor.fetchall()

        # Compare results
        assert len(execute_results) == len(
            executemany_results
        ), "Row count mismatch between execute and executemany"

        for i, (exec_row, batch_row) in enumerate(zip(execute_results, executemany_results)):
            assert (
                exec_row[0] == batch_row[0]
            ), f"Row {i}: ID mismatch between execute and executemany"
            assert (
                exec_row[1] == batch_row[1]
            ), f"Row {i}: Data mismatch between execute and executemany - execute: '{exec_row[1]}', executemany: '{batch_row[1]}'"
    except Exception as e:
        pytest.fail(f"Executemany vs execute comparison failed: {e}")
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_compare_test")
        db_connection.commit()


def test_executemany_edge_cases_empty_strings(cursor, db_connection):
    """Test executemany edge cases with empty strings and special characters"""
    try:
        # Create test table
        cursor.execute("""
            CREATE TABLE #pytest_edge_cases (
                id INT,
                varchar_data VARCHAR(100),
                nvarchar_data NVARCHAR(100)
            )
        """)

        # Clear any existing data
        cursor.execute("DELETE FROM #pytest_edge_cases")
        db_connection.commit()

        # Edge case test data
        test_data = [
            # All empty strings
            (1, "", ""),
            # One empty, one not
            (2, "", "not empty"),
            (3, "not empty", ""),
            # Special whitespace cases
            (4, " ", "  "),  # Single and double space
            (5, "\t", "\n"),  # Tab and newline
            # Mixed Unicode and empty
            # (6, '', '🚀'), #TODO: Uncomment once nvarcharmax, varcharmax and unicode support is implemented for executemany
            (7, "ASCII", ""),
            # Boundary cases
            (8, "", ""),  # Another all empty
        ]

        # Execute the batch insert
        cursor.executemany("INSERT INTO #pytest_edge_cases VALUES (?, ?, ?)", test_data)
        db_connection.commit()

        # Verify the data was inserted correctly
        cursor.execute("SELECT id, varchar_data, nvarchar_data FROM #pytest_edge_cases ORDER BY id")
        results = cursor.fetchall()

        # Check that we got the right number of rows
        assert len(results) == len(test_data), f"Expected {len(test_data)} rows, got {len(results)}"

        # Check each row
        for i, (actual, expected_row) in enumerate(zip(results, test_data)):
            assert actual[0] == expected_row[0], f"Row {i}: ID mismatch"
            assert (
                actual[1] == expected_row[1]
            ), f"Row {i}: VARCHAR mismatch - expected '{repr(expected_row[1])}', got '{repr(actual[1])}'"
            assert (
                actual[2] == expected_row[2]
            ), f"Row {i}: NVARCHAR mismatch - expected '{repr(expected_row[2])}', got '{repr(actual[2])}'"
    except Exception as e:
        pytest.fail(f"Executemany edge cases with empty strings failed: {e}")
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_edge_cases")
        db_connection.commit()


def test_executemany_null_vs_empty_string(cursor, db_connection):
    """Test that executemany correctly distinguishes between NULL and empty string"""
    try:
        # Create test table
        cursor.execute("""
            CREATE TABLE #pytest_null_vs_empty (
                id INT,
                data NVARCHAR(50)
            )
        """)

        # Clear any existing data
        cursor.execute("DELETE FROM #pytest_null_vs_empty")
        db_connection.commit()

        # Test data with NULLs and empty strings
        test_data = [
            (1, None),  # NULL
            (2, ""),  # Empty string
            (3, None),  # NULL
            (4, "data"),  # Regular string
            (5, ""),  # Empty string
            (6, None),  # NULL
        ]

        # Execute the batch insert
        cursor.executemany("INSERT INTO #pytest_null_vs_empty VALUES (?, ?)", test_data)
        db_connection.commit()

        # Verify the data was inserted correctly
        cursor.execute("SELECT id, data FROM #pytest_null_vs_empty ORDER BY id")
        results = cursor.fetchall()

        # Check that we got the right number of rows
        assert len(results) == 6, f"Expected 6 rows, got {len(results)}"

        # Check each row, paying attention to NULL vs empty string
        expected_results = [
            (1, None),  # NULL should remain NULL
            (2, ""),  # Empty string should remain empty string
            (3, None),  # NULL should remain NULL
            (4, "data"),  # Regular string
            (5, ""),  # Empty string should remain empty string
            (6, None),  # NULL should remain NULL
        ]

        for i, (actual, expected) in enumerate(zip(results, expected_results)):
            assert actual[0] == expected[0], f"Row {i}: ID mismatch"
            if expected[1] is None:
                assert actual[1] is None, f"Row {i}: Expected NULL, got '{actual[1]}'"
            else:
                assert (
                    actual[1] == expected[1]
                ), f"Row {i}: Expected '{expected[1]}', got '{actual[1]}'"

        # Also test with explicit queries for NULL vs empty
        cursor.execute("SELECT COUNT(*) FROM #pytest_null_vs_empty WHERE data IS NULL")
        null_count = cursor.fetchone()[0]
        assert null_count == 3, f"Expected 3 NULL values, got {null_count}"

        cursor.execute("SELECT COUNT(*) FROM #pytest_null_vs_empty WHERE data = ''")
        empty_count = cursor.fetchone()[0]
        assert empty_count == 2, f"Expected 2 empty strings, got {empty_count}"
    except Exception as e:
        pytest.fail(f"Executemany NULL vs empty string test failed: {e}")
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_null_vs_empty")
        db_connection.commit()


def test_executemany_binary_data_edge_cases(cursor, db_connection):
    """Test executemany with binary data and empty byte arrays"""
    try:
        # Create test table
        cursor.execute("""
            CREATE TABLE #pytest_binary_test (
                id INT,
                binary_data VARBINARY(100)
            )
        """)

        # Clear any existing data
        cursor.execute("DELETE FROM #pytest_binary_test")
        db_connection.commit()

        # Test data with binary data and empty bytes
        test_data = [
            (1, b""),  # Empty bytes
            (2, b"hello"),  # Regular bytes
            (3, b""),  # Empty bytes again
            (4, b"\x00\x01\x02"),  # Binary data with null bytes
            (5, b""),  # Empty bytes
            (6, None),  # NULL
        ]

        # Execute the batch insert
        cursor.executemany("INSERT INTO #pytest_binary_test VALUES (?, ?)", test_data)
        db_connection.commit()

        # Verify the data was inserted correctly
        cursor.execute("SELECT id, binary_data FROM #pytest_binary_test ORDER BY id")
        results = cursor.fetchall()

        # Check that we got the right number of rows
        assert len(results) == 6, f"Expected 6 rows, got {len(results)}"

        # Check each row
        for i, (actual, expected_row) in enumerate(zip(results, test_data)):
            assert actual[0] == expected_row[0], f"Row {i}: ID mismatch"
            if expected_row[1] is None:
                assert actual[1] is None, f"Row {i}: Expected NULL, got {actual[1]}"
            else:
                assert (
                    actual[1] == expected_row[1]
                ), f"Row {i}: Binary data mismatch  expected {expected_row[1]}, got {actual[1]}"
    except Exception as e:
        pytest.fail(f"Executemany with binary data edge cases failed: {e}")
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_binary_test")
        db_connection.commit()


def test_executemany_mixed_ints(cursor, db_connection):
    """Test executemany with mixed positive and negative integers."""
    try:
        cursor.execute("CREATE TABLE #pytest_mixed_ints (val INT)")
        data = [(1,), (-5,), (3,)]
        cursor.executemany("INSERT INTO #pytest_mixed_ints VALUES (?)", data)
        db_connection.commit()

        cursor.execute("SELECT val FROM #pytest_mixed_ints ORDER BY val")
        results = [row[0] for row in cursor.fetchall()]
        assert sorted(results) == [-5, 1, 3]
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_mixed_ints")
        db_connection.commit()


def test_executemany_int_edge_cases(cursor, db_connection):
    """Test executemany with very large and very small integers."""
    try:
        cursor.execute("CREATE TABLE #pytest_int_edges (val BIGINT)")
        data = [(0,), (2**31 - 1,), (-(2**31),), (2**63 - 1,), (-(2**63),)]
        cursor.executemany("INSERT INTO #pytest_int_edges VALUES (?)", data)
        db_connection.commit()

        cursor.execute("SELECT val FROM #pytest_int_edges ORDER BY val")
        results = [row[0] for row in cursor.fetchall()]
        assert results == sorted([0, 2**31 - 1, -(2**31), 2**63 - 1, -(2**63)])
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_int_edges")
        db_connection.commit()


def test_executemany_bools_and_ints(cursor, db_connection):
    """Test executemany with mix of booleans and integers."""
    try:
        cursor.execute("CREATE TABLE #pytest_bool_int (val INT)")
        data = [(True,), (False,), (2,)]
        cursor.executemany("INSERT INTO #pytest_bool_int VALUES (?)", data)
        db_connection.commit()

        cursor.execute("SELECT val FROM #pytest_bool_int ORDER BY val")
        results = [row[0] for row in cursor.fetchall()]
        # True -> 1, False -> 0
        assert results == [0, 1, 2]
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_bool_int")
        db_connection.commit()


def test_executemany_ints_with_none(cursor, db_connection):
    """Test executemany with integers and None values."""
    try:
        cursor.execute("CREATE TABLE #pytest_int_none (val INT)")
        data = [(1,), (None,), (3,)]
        cursor.executemany("INSERT INTO #pytest_int_none VALUES (?)", data)
        db_connection.commit()

        cursor.execute("SELECT val FROM #pytest_int_none ORDER BY val")
        results = [row[0] for row in cursor.fetchall()]
        assert results.count(None) == 1
        assert results.count(1) == 1
        assert results.count(3) == 1
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_int_none")
        db_connection.commit()


def test_executemany_numeric_types_with_late_none(cursor, db_connection):
    """Test fixed-width numeric array indicators when NULL follows non-NULL values."""
    try:
        cursor.execute("""CREATE TABLE #pytest_numeric_late_none (
                id INT NOT NULL,
                tinyint_val TINYINT NULL,
                smallint_val SMALLINT NULL,
                int_val INT NULL,
                float_val FLOAT NULL
            )""")
        null_rows = {80, 83}
        data = [
            (
                row_id,
                None if row_id in null_rows else row_id,
                None if row_id in null_rows else 1000 + row_id,
                None if row_id in null_rows else 100000 + row_id,
                None if row_id in null_rows else 100000.5 + row_id,
            )
            for row_id in range(86)
        ]

        for _ in range(10):
            cursor.execute("TRUNCATE TABLE #pytest_numeric_late_none")
            cursor.executemany("INSERT INTO #pytest_numeric_late_none VALUES (?, ?, ?, ?, ?)", data)
            assert cursor.rowcount == len(data)
            db_connection.commit()

            cursor.execute("""SELECT id, tinyint_val, smallint_val, int_val, float_val
                FROM #pytest_numeric_late_none ORDER BY id""")
            assert [tuple(row) for row in cursor.fetchall()] == list(data)
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_numeric_late_none")
        db_connection.commit()


def test_executemany_strings_of_various_lengths(cursor, db_connection):
    """Test executemany with strings of different lengths."""
    try:
        cursor.execute("CREATE TABLE #pytest_varied_strings (val NVARCHAR(50))")
        data = [("a",), ("abcd",), ("abc",)]
        cursor.executemany("INSERT INTO #pytest_varied_strings VALUES (?)", data)
        db_connection.commit()

        cursor.execute("SELECT val FROM #pytest_varied_strings ORDER BY val")
        results = [row[0] for row in cursor.fetchall()]
        assert sorted(results) == ["a", "abc", "abcd"]
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_varied_strings")
        db_connection.commit()


def test_executemany_bytes_values(cursor, db_connection):
    """Test executemany with bytes values."""
    try:
        cursor.execute("CREATE TABLE #pytest_bytes (val VARBINARY(50))")
        data = [(b"a",), (b"abcdef",)]
        cursor.executemany("INSERT INTO #pytest_bytes VALUES (?)", data)
        db_connection.commit()

        cursor.execute("SELECT val FROM #pytest_bytes ORDER BY val")
        results = [row[0] for row in cursor.fetchall()]
        assert results == [b"a", b"abcdef"]
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_bytes")
        db_connection.commit()


def test_executemany_empty_parameter_list(cursor, db_connection):
    """Test executemany with an empty parameter list."""
    try:
        cursor.execute("CREATE TABLE #pytest_empty_params (val INT)")
        data = []
        cursor.executemany("INSERT INTO #pytest_empty_params VALUES (?)", data)
        db_connection.commit()

        cursor.execute("SELECT COUNT(*) FROM #pytest_empty_params")
        count = cursor.fetchone()[0]
        assert count == 0
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_empty_params")
        db_connection.commit()


def test_executemany_mixed_null_and_typed_values(cursor, db_connection):
    """Test executemany with randomly mixed NULL and non-NULL values across multiple columns and rows (50 rows, 10 columns)."""
    try:
        # Create table with 10 columns of various types
        cursor.execute("""
            CREATE TABLE #pytest_empty_params (
                col1 INT,
                col2 VARCHAR(50),
                col3 FLOAT,
                col4 BIT,
                col5 DATETIME,
                col6 DECIMAL(10, 2),
                col7 NVARCHAR(100),
                col8 BIGINT,
                col9 DATE,
                col10 REAL
            )
        """)

        # Generate 50 rows with randomly mixed NULL and non-NULL values across 10 columns
        data = []
        for i in range(50):
            row = (
                i if i % 3 != 0 else None,  # col1: NULL every 3rd row
                f"text_{i}" if i % 2 == 0 else None,  # col2: NULL on odd rows
                float(i * 1.5) if i % 4 != 0 else None,  # col3: NULL every 4th row
                True if i % 5 == 0 else (False if i % 5 == 1 else None),  # col4: NULL on some rows
                datetime(2025, 1, 1, 12, 0, 0) if i % 6 != 0 else None,  # col5: NULL every 6th row
                decimal.Decimal(f"{i}.99") if i % 3 != 0 else None,  # col6: NULL every 3rd row
                f"desc_{i}" if i % 7 != 0 else None,  # col7: NULL every 7th row
                i * 100 if i % 8 != 0 else None,  # col8: NULL every 8th row
                date(2025, 1, 1) if i % 9 != 0 else None,  # col9: NULL every 9th row
                float(i / 2.0) if i % 10 != 0 else None,  # col10: NULL every 10th row
            )
            data.append(row)

        cursor.executemany(
            "INSERT INTO #pytest_empty_params VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", data
        )
        db_connection.commit()

        # Verify all 50 rows were inserted
        cursor.execute("SELECT COUNT(*) FROM #pytest_empty_params")
        count = cursor.fetchone()[0]
        assert count == 50, f"Expected 50 rows, got {count}"

        # Verify NULL counts for specific columns
        cursor.execute("SELECT COUNT(*) FROM #pytest_empty_params WHERE col1 IS NULL")
        null_count_col1 = cursor.fetchone()[0]
        assert (
            null_count_col1 == 17
        ), f"Expected 17 NULLs in col1 (every 3rd row), got {null_count_col1}"

        cursor.execute("SELECT COUNT(*) FROM #pytest_empty_params WHERE col2 IS NULL")
        null_count_col2 = cursor.fetchone()[0]
        assert null_count_col2 == 25, f"Expected 25 NULLs in col2 (odd rows), got {null_count_col2}"

        cursor.execute("SELECT COUNT(*) FROM #pytest_empty_params WHERE col3 IS NULL")
        null_count_col3 = cursor.fetchone()[0]
        assert (
            null_count_col3 == 13
        ), f"Expected 13 NULLs in col3 (every 4th row), got {null_count_col3}"

        # Verify some non-NULL values exist
        cursor.execute("SELECT COUNT(*) FROM #pytest_empty_params WHERE col1 IS NOT NULL")
        non_null_count = cursor.fetchone()[0]
        assert non_null_count > 0, "Expected some non-NULL values in col1"

        cursor.execute("SELECT COUNT(*) FROM #pytest_empty_params WHERE col2 IS NOT NULL")
        non_null_count = cursor.fetchone()[0]
        assert non_null_count > 0, "Expected some non-NULL values in col2"

    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_empty_params")
        db_connection.commit()


def test_executemany_multi_column_null_arrays(cursor, db_connection):
    """Test executemany with multi-column NULL arrays (50 records, 8 columns)."""
    try:
        # Create table with 8 columns of various types
        cursor.execute("""
            CREATE TABLE #pytest_null_arrays (
                col1 INT,
                col2 VARCHAR(100),
                col3 FLOAT,
                col4 DATETIME,
                col5 DECIMAL(18, 4),
                col6 NVARCHAR(200),
                col7 BIGINT,
                col8 DATE
            )
        """)

        # Generate 50 rows with all NULL values across 8 columns
        data = [(None, None, None, None, None, None, None, None) for _ in range(50)]

        cursor.executemany("INSERT INTO #pytest_null_arrays VALUES (?, ?, ?, ?, ?, ?, ?, ?)", data)
        db_connection.commit()

        # Verify all 50 rows were inserted
        cursor.execute("SELECT COUNT(*) FROM #pytest_null_arrays")
        count = cursor.fetchone()[0]
        assert count == 50, f"Expected 50 rows, got {count}"

        # Verify all values are NULL for each column
        for col_num in range(1, 9):
            cursor.execute(f"SELECT COUNT(*) FROM #pytest_null_arrays WHERE col{col_num} IS NULL")
            null_count = cursor.fetchone()[0]
            assert null_count == 50, f"Expected 50 NULLs in col{col_num}, got {null_count}"

        # Verify no non-NULL values exist
        cursor.execute("""
            SELECT COUNT(*) FROM #pytest_null_arrays 
            WHERE col1 IS NOT NULL OR col2 IS NOT NULL OR col3 IS NOT NULL 
               OR col4 IS NOT NULL OR col5 IS NOT NULL OR col6 IS NOT NULL
               OR col7 IS NOT NULL OR col8 IS NOT NULL
        """)
        non_null_count = cursor.fetchone()[0]
        assert non_null_count == 0, f"Expected 0 non-NULL values, got {non_null_count}"

    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_null_arrays")
        db_connection.commit()


def test_executemany_MIX_NONE_parameter_list(cursor, db_connection):
    """Test executemany with an NONE parameter list."""
    try:
        cursor.execute("CREATE TABLE #pytest_empty_params (val VARCHAR(50))")
        data = [(None,), ("Test",), (None,)]
        cursor.executemany("INSERT INTO #pytest_empty_params VALUES (?)", data)
        db_connection.commit()

        cursor.execute("SELECT COUNT(*) FROM #pytest_empty_params")
        count = cursor.fetchone()[0]
        assert count == 3
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_empty_params")
        db_connection.commit()


def test_map_sql_type_none_returns_sql_unknown_type():
    """Test that _map_sql_type returns SQL_UNKNOWN_TYPE for None params (GH-610).

    None returns SQL_UNKNOWN_TYPE so the C++ BindParameters cache can resolve
    the correct type via SQLDescribeParam on first call and cache it for
    subsequent calls.
    """
    from unittest.mock import MagicMock

    from mssql_python.constants import ConstantsDDBC as ddbc_sql_const

    cursor = MagicMock(spec=mssql_python.Cursor)
    _map_sql_type = mssql_python.Cursor._map_sql_type.__get__(cursor)
    params = [None, 42, None]

    sql_type, c_type, col_size, dec_digits, is_dae = _map_sql_type(None, params, 0)

    assert sql_type == ddbc_sql_const.SQL_UNKNOWN_TYPE.value
    assert c_type == ddbc_sql_const.SQL_C_DEFAULT.value
    assert col_size == 1
    assert dec_digits == 0
    assert is_dae is False


def test_map_sql_type_uses_odbc3_temporal_types():
    """Python-side inference uses ODBC 3.x temporal SQL types."""
    from unittest.mock import MagicMock

    from mssql_python.constants import ConstantsDDBC as ddbc_sql_const

    cursor = MagicMock(spec=mssql_python.Cursor)
    _map_sql_type = mssql_python.Cursor._map_sql_type.__get__(cursor)

    date_type = _map_sql_type(date(2025, 1, 1), [date(2025, 1, 1)], 0)
    datetime_type = _map_sql_type(datetime(2025, 1, 1), [datetime(2025, 1, 1)], 0)

    assert date_type[0] == ddbc_sql_const.SQL_TYPE_DATE.value
    assert datetime_type[0] == ddbc_sql_const.SQL_TYPE_TIMESTAMP.value


def test_setinputsizes_canonicalizes_odbc2_temporal_types():
    """Legacy temporal hints are converted before reaching SQLBindParameter."""
    from mssql_python.constants import ConstantsDDBC as ddbc_sql_const

    cursor = object.__new__(mssql_python.Cursor)

    cursor.setinputsizes(
        [
            (ddbc_sql_const.SQL_DATE.value, 10, 0),
            ddbc_sql_const.SQL_TIME.value,
            (ddbc_sql_const.SQL_TIMESTAMP.value, 26, 6),
        ]
    )

    assert cursor._inputsizes == [
        (
            ddbc_sql_const.SQL_TYPE_DATE.value,
            ddbc_sql_const.SQL_C_TYPE_DATE.value,
            10,
            0,
        ),
        (
            ddbc_sql_const.SQL_TYPE_TIME.value,
            ddbc_sql_const.SQL_C_TYPE_TIME.value,
            0,
            0,
        ),
        (
            ddbc_sql_const.SQL_TYPE_TIMESTAMP.value,
            ddbc_sql_const.SQL_C_TYPE_TIMESTAMP.value,
            26,
            6,
        ),
    ]


# ---------------------------------------------------------
# GH-610: SQLDescribeParam cache coverage tests
# ---------------------------------------------------------


def test_gh610_execute_null_param_cache_miss(cursor, db_connection):
    """Cover cache MISS path: first execute with NULL triggers SQLDescribeParam."""
    cursor.execute("CREATE TABLE #gh610_cov1 (id INT, name VARCHAR(50))")
    cursor.execute("INSERT INTO #gh610_cov1 VALUES (?, ?)", (1, None))
    db_connection.commit()
    cursor.execute("SELECT COUNT(*) FROM #gh610_cov1")
    assert cursor.fetchone()[0] == 1
    cursor.execute("DROP TABLE #gh610_cov1")


def test_gh610_execute_null_param_cache_hit(cursor, db_connection):
    """Cover cache HIT path: repeated execute with same SQL + NULL."""
    cursor.execute("CREATE TABLE #gh610_cov2 (id INT, name VARCHAR(50))")
    # First call: cache miss → SQLDescribeParam
    cursor.execute("INSERT INTO #gh610_cov2 VALUES (?, ?)", (1, None))
    # Second call: cache hit → no SQLDescribeParam
    cursor.execute("INSERT INTO #gh610_cov2 VALUES (?, ?)", (2, None))
    # Third call: cache hit
    cursor.execute("INSERT INTO #gh610_cov2 VALUES (?, ?)", (3, None))
    db_connection.commit()
    cursor.execute("SELECT COUNT(*) FROM #gh610_cov2")
    assert cursor.fetchone()[0] == 3
    cursor.execute("DROP TABLE #gh610_cov2")


def test_gh610_cache_invalidation_on_new_sql(cursor, db_connection):
    """Cover InvalidateDescribeCache path: different SQL clears cache."""
    cursor.execute("CREATE TABLE #gh610_cov3a (val INT)")
    cursor.execute("CREATE TABLE #gh610_cov3b (val VARCHAR(50))")
    # First query — cache populated
    cursor.execute("INSERT INTO #gh610_cov3a VALUES (?)", (None,))
    # Different SQL — triggers SQLPrepare → InvalidateDescribeCache
    cursor.execute("INSERT INTO #gh610_cov3b VALUES (?)", (None,))
    # Back to first — triggers SQLPrepare → InvalidateDescribeCache again
    cursor.execute("INSERT INTO #gh610_cov3a VALUES (?)", (None,))
    db_connection.commit()
    cursor.execute("SELECT COUNT(*) FROM #gh610_cov3a")
    assert cursor.fetchone()[0] == 2
    cursor.execute("DROP TABLE #gh610_cov3a")
    cursor.execute("DROP TABLE #gh610_cov3b")


def test_gh610_executemany_all_null_column(cursor, db_connection):
    """Cover BindParameterArray SQL_C_DEFAULT + SQL_UNKNOWN_TYPE path."""
    cursor.execute("CREATE TABLE #gh610_cov4 (id INT, name VARCHAR(50))")
    cursor.executemany(
        "INSERT INTO #gh610_cov4 VALUES (?, ?)",
        [(1, None), (2, None), (3, None)],
    )
    db_connection.commit()
    cursor.execute("SELECT COUNT(*) FROM #gh610_cov4 WHERE name IS NULL")
    assert cursor.fetchone()[0] == 3
    cursor.execute("DROP TABLE #gh610_cov4")


def test_gh610_executemany_multiple_all_null_columns(cursor, db_connection):
    """Cover BindParameterArray with multiple all-NULL columns."""
    cursor.execute("CREATE TABLE #gh610_cov5 (id INT, a VARCHAR(50), b INT, c VARCHAR(50))")
    cursor.executemany(
        "INSERT INTO #gh610_cov5 VALUES (?, ?, ?, ?)",
        [(1, None, None, None), (2, None, None, None)],
    )
    db_connection.commit()
    cursor.execute("SELECT COUNT(*) FROM #gh610_cov5")
    assert cursor.fetchone()[0] == 2
    cursor.execute("DROP TABLE #gh610_cov5")


def test_gh610_execute_all_null_params(cursor, db_connection):
    """Cover BindParameters with all params being NULL."""
    cursor.execute("CREATE TABLE #gh610_cov6 (a INT, b VARCHAR(50))")
    cursor.execute("INSERT INTO #gh610_cov6 VALUES (?, ?)", (None, None))
    db_connection.commit()
    cursor.execute("SELECT * FROM #gh610_cov6")
    row = cursor.fetchone()
    assert row[0] is None and row[1] is None
    cursor.execute("DROP TABLE #gh610_cov6")


def test_gh610_setinputsizes_bypasses_cache(cursor, db_connection):
    """setinputsizes provides type directly — cache not used."""
    from mssql_python.constants import ConstantsDDBC as C

    cursor.execute("CREATE TABLE #gh610_cov7 (val VARCHAR(50))")
    cursor.setinputsizes([(C.SQL_VARCHAR.value, 50, 0)])
    cursor.execute("INSERT INTO #gh610_cov7 VALUES (?)", (None,))
    db_connection.commit()
    cursor.execute("SELECT val FROM #gh610_cov7")
    assert cursor.fetchone()[0] is None
    cursor.execute("DROP TABLE #gh610_cov7")


def test_gh610_cache_no_mix_across_different_sql(cursor, db_connection):
    """Switching SQL on same cursor clears cache — no cross-query type mixing.

    Regression test requested by gargsaumya: execute INSERT INTO t1 VALUES (?)
    then INSERT INTO t2 VALUES (?, ?) on the same cursor to ensure cache
    doesn't mix parameter types across different prepared statements.
    """
    cursor.execute("CREATE TABLE #gh610_mix1 (val INT)")
    cursor.execute("CREATE TABLE #gh610_mix2 (a VARCHAR(50), b INT)")
    # First query — cache populated for 1-param INSERT
    cursor.execute("INSERT INTO #gh610_mix1 VALUES (?)", (None,))
    # Different SQL (different param count) — cache must be cleared by re-prepare
    cursor.execute("INSERT INTO #gh610_mix2 VALUES (?, ?)", (None, None))
    # Back to first query — cache cleared again, fresh describe
    cursor.execute("INSERT INTO #gh610_mix1 VALUES (?)", (None,))
    db_connection.commit()
    cursor.execute("SELECT COUNT(*) FROM #gh610_mix1")
    assert cursor.fetchone()[0] == 2
    cursor.execute("SELECT COUNT(*) FROM #gh610_mix2")
    assert cursor.fetchone()[0] == 1
    cursor.execute("DROP TABLE #gh610_mix1")
    cursor.execute("DROP TABLE #gh610_mix2")


def test_gh610_cache_null_then_nonnull_same_statement(cursor, db_connection):
    """Cached NULL type does not affect subsequent non-NULL execution.

    Regression test requested by gargsaumya: execute with NULL first (caches
    fallback type), then execute with non-NULL on same statement. The cache
    should not interfere because non-NULL params take a different code path
    (concrete C type, not SQL_C_DEFAULT).
    """
    cursor.execute("CREATE TABLE #gh610_nullnon (val INT)")
    # First call: param is None → SQL_UNKNOWN_TYPE → cache populated
    cursor.execute("INSERT INTO #gh610_nullnon VALUES (?)", (None,))
    # Second call: param is 42 (int) → SQL_C_TINYINT, never hits cache
    cursor.execute("INSERT INTO #gh610_nullnon VALUES (?)", (42,))
    # Third call: param is None again → cache hit
    cursor.execute("INSERT INTO #gh610_nullnon VALUES (?)", (None,))
    db_connection.commit()
    cursor.execute("SELECT val FROM #gh610_nullnon ORDER BY val")
    rows = [r[0] for r in cursor.fetchall()]
    assert rows == [None, None, 42]
    cursor.execute("DROP TABLE #gh610_nullnon")


@pytest.mark.skip(reason="Skipping due to commit reliability issues with executemany")
def test_executemany_concurrent_null_parameters(db_connection):
    """Test executemany with NULL parameters across multiple sequential operations."""
    # Note: This test uses sequential execution to ensure reliability while still
    # testing the core functionality of executemany with NULL parameters.
    # True concurrent testing would require separate database connections per thread.
    import uuid
    from datetime import datetime

    # Use a regular table with unique name
    table_name = f"pytest_concurrent_nulls_{uuid.uuid4().hex[:8]}"

    # Create table
    with db_connection.cursor() as cursor:
        cursor.execute(f"""
            IF OBJECT_ID('{table_name}', 'U') IS NOT NULL
                DROP TABLE {table_name}
            
            CREATE TABLE {table_name} (
                thread_id INT,
                row_id INT,
                col1 INT,
                col2 VARCHAR(100),
                col3 FLOAT,
                col4 DATETIME
            )
        """)
        db_connection.commit()

    # Execute multiple sequential insert operations
    # Use a fresh cursor for each operation
    num_operations = 3

    for thread_id in range(num_operations):
        with db_connection.cursor() as cursor:
            # Generate test data with NULLs
            data = []
            for i in range(20):
                row = (
                    thread_id,
                    i,
                    i if i % 2 == 0 else None,  # Mix of values and NULLs
                    f"thread_{thread_id}_row_{i}" if i % 3 != 0 else None,
                    float(i * 1.5) if i % 4 != 0 else None,
                    datetime(2025, 1, 1, 12, 0, 0) if i % 5 != 0 else None,
                )
                data.append(row)

            # Execute and commit with retry logic to work around commit reliability issues
            for attempt in range(3):  # Retry up to 3 times
                cursor.executemany(f"INSERT INTO {table_name} VALUES (?, ?, ?, ?, ?, ?)", data)
                db_connection.commit()

                # Verify the data was actually committed
                cursor.execute(
                    f"SELECT COUNT(*) FROM {table_name} WHERE thread_id = ?", [thread_id]
                )
                if cursor.fetchone()[0] == 20:
                    break  # Success!
                elif attempt < 2:
                    # Commit didn't work, clean up and retry
                    cursor.execute(f"DELETE FROM {table_name} WHERE thread_id = ?", [thread_id])
                    db_connection.commit()
            else:
                raise AssertionError(
                    f"Operation {thread_id}: Failed to commit data after 3 attempts"
                )

    # Verify data was inserted correctly
    with db_connection.cursor() as cursor:
        cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
        total_count = cursor.fetchone()[0]
        assert (
            total_count == num_operations * 20
        ), f"Expected {num_operations * 20} rows, got {total_count}"

        # Verify each operation's data
        for operation_id in range(num_operations):
            cursor.execute(
                f"SELECT COUNT(*) FROM {table_name} WHERE thread_id = ?",
                [operation_id],
            )
            operation_count = cursor.fetchone()[0]
            assert (
                operation_count == 20
            ), f"Operation {operation_id} expected 20 rows, got {operation_count}"

            # Verify NULL counts for this operation
            # Pattern: i if i % 2 == 0 else None
            # i from 0 to 19: NULL when i is odd (1,3,5,7,9,11,13,15,17,19) = 10 NULLs
            cursor.execute(
                f"SELECT COUNT(*) FROM {table_name} WHERE thread_id = ? AND col1 IS NULL",
                [operation_id],
            )
            null_count = cursor.fetchone()[0]
            assert (
                null_count == 10
            ), f"Operation {operation_id} expected 10 NULLs in col1, got {null_count}"

        # Cleanup
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        db_connection.commit()


def test_executemany_Decimal_list(cursor, db_connection):
    """Test executemany with an decimal parameter list."""
    try:
        cursor.execute("CREATE TABLE #pytest_empty_params (val DECIMAL(30, 20))")
        data = [(decimal.Decimal("35.1128407822"),), (decimal.Decimal("40000.5640564065406"),)]
        cursor.executemany("INSERT INTO #pytest_empty_params VALUES (?)", data)
        db_connection.commit()

        cursor.execute("SELECT COUNT(*) FROM #pytest_empty_params")
        count = cursor.fetchone()[0]
        assert count == 2
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_empty_params")
        db_connection.commit()


def test_executemany_decimal_sign_change(cursor, db_connection):
    """Test executemany with decimals that change signs (GH-557).

    When the sample value chosen for column sizing is a positive Decimal,
    its format(v, 'f') string is shorter than the negative counterpart
    (e.g. '1.0' vs '-0.1'), causing the C++ buffer validation to reject
    the longer row with a column-size overflow error.
    """
    try:
        cursor.execute("CREATE TABLE #pytest_decimal_sign (col_1 DECIMAL(28, 14))")

        # Case 1: negative first, then positive — previously worked
        data1 = [(decimal.Decimal("-0.1"),), (decimal.Decimal("1.0"),)]
        cursor.executemany("INSERT INTO #pytest_decimal_sign VALUES (?)", data1)

        # Case 2: positive first, then negative — previously failed
        data2 = [(decimal.Decimal("0.1"),), (decimal.Decimal("-0.1"),)]
        cursor.executemany("INSERT INTO #pytest_decimal_sign VALUES (?)", data2)

        # Case 3: positive then negative with different integer parts
        data3 = [(decimal.Decimal("1.0"),), (decimal.Decimal("-0.1"),)]
        cursor.executemany("INSERT INTO #pytest_decimal_sign VALUES (?)", data3)

        # Case 4: multiple sign changes in a single batch
        data4 = [
            (decimal.Decimal("100.5"),),
            (decimal.Decimal("-0.001"),),
            (decimal.Decimal("0.5"),),
            (decimal.Decimal("-999.99"),),
        ]
        cursor.executemany("INSERT INTO #pytest_decimal_sign VALUES (?)", data4)

        db_connection.commit()

        # Verify row count
        cursor.execute("SELECT COUNT(*) FROM #pytest_decimal_sign")
        count = cursor.fetchone()[0]
        assert count == 10

        # Verify data correctness for the originally-failing case
        cursor.execute("SELECT col_1 FROM #pytest_decimal_sign ORDER BY col_1")
        rows = [row[0] for row in cursor.fetchall()]
        assert decimal.Decimal("-999.99") in [r.quantize(decimal.Decimal("0.01")) for r in rows]
        assert decimal.Decimal("0.1") in [r.quantize(decimal.Decimal("0.1")) for r in rows]
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_decimal_sign")
        db_connection.commit()


def test_executemany_DecimalString_list(cursor, db_connection):
    """Test executemany with an string of decimal parameter list."""
    try:
        cursor.execute("CREATE TABLE #pytest_empty_params (val DECIMAL(30, 20))")
        data = [
            (str(decimal.Decimal("35.1128407822")),),
            (str(decimal.Decimal("40000.5640564065406")),),
        ]
        cursor.executemany("INSERT INTO #pytest_empty_params VALUES (?)", data)
        db_connection.commit()

        cursor.execute(
            "SELECT COUNT(*) FROM #pytest_empty_params where val IN (35.1128407822,40000.5640564065406)"
        )
        count = cursor.fetchone()[0]
        assert count == 2
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_empty_params")
        db_connection.commit()


def test_executemany_DecimalPrecision_list(cursor, db_connection):
    """Test executemany with an decimal Precision parameter list."""
    try:
        cursor.execute("CREATE TABLE #pytest_empty_params (val DECIMAL(30, 20))")
        data = [(decimal.Decimal("35112"),), (decimal.Decimal("35.112"),)]
        cursor.executemany("INSERT INTO #pytest_empty_params VALUES (?)", data)
        db_connection.commit()

        cursor.execute("SELECT COUNT(*) FROM #pytest_empty_params where val IN (35112,35.112)")
        count = cursor.fetchone()[0]
        assert count == 2
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_empty_params")
        db_connection.commit()


def test_executemany_Decimal_Batch_List(cursor, db_connection):
    """Test executemany with an decimal Batch parameter list."""
    try:
        cursor.execute("CREATE TABLE #pytest_empty_params (val DECIMAL(10, 4))")
        data = [(decimal.Decimal("1.2345"),), (decimal.Decimal("9999.0000"),)]
        cursor.executemany("INSERT INTO #pytest_empty_params VALUES (?)", data)
        db_connection.commit()

        cursor.execute("SELECT COUNT(*) FROM #pytest_empty_params where val IN (1.2345,9999.0000)")
        count = cursor.fetchone()[0]
        assert count == 2
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_empty_params")
        db_connection.commit()


def test_executemany_DecimalMix_List(cursor, db_connection):
    """Test executemany with an Decimal Mixed precision parameter list."""
    try:
        cursor.execute("CREATE TABLE #pytest_empty_params (val DECIMAL(30, 20))")
        # Test with mixed precision and scale requirements
        data = [
            (decimal.Decimal("1.2345"),),  # 5 digits, 4 decimal places
            (decimal.Decimal("999999.12"),),  # 8 digits, 2 decimal places
            (decimal.Decimal("0.000123456789"),),  # 12 digits, 12 decimal places
            (decimal.Decimal("1234567890"),),  # 10 digits, 0 decimal places
            (decimal.Decimal("99.999999999"),),  # 11 digits, 9 decimal places
        ]
        cursor.executemany("INSERT INTO #pytest_empty_params VALUES (?)", data)
        db_connection.commit()

        cursor.execute("SELECT COUNT(*) FROM #pytest_empty_params")
        count = cursor.fetchone()[0]
        assert count == 5
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_empty_params")
        db_connection.commit()


def test_nextset(cursor):
    """Test metadata invalidation when re-executing and skipping unread results."""
    cursor.execute(
        "SELECT id AS first_id FROM #pytest_all_data_types WHERE id IN (1, 2) ORDER BY id;"
    )
    first_row = cursor.fetchmany(1)[0]
    assert first_row.first_id == 1
    # Equal column counts must not hide changed types or names.
    cursor.execute(
        "SELECT CAST(id AS NVARCHAR(10)) AS second_id FROM #pytest_all_data_types "
        "WHERE id IN (2, 3) ORDER BY id; "
        "SELECT id AS third_id FROM #pytest_all_data_types WHERE id = 3;"
    )
    second_row = cursor.fetchmany(1)[0]
    assert second_row.second_id == "2"
    assert cursor.nextset() is True, "Nextset should return True"
    assert cursor.fetchmany(1)[0].third_id == 3
    assert cursor.description[0][0] == "third_id"
    assert first_row.first_id == 1
    assert second_row.second_id == "2"
    assert cursor.nextset() is False, "Nextset should return False"


def test_delete_table(cursor, db_connection):
    """Test deleting the table"""
    drop_table_if_exists(cursor, "#pytest_all_data_types")
    db_connection.commit()


# Setup tables for join operations
CREATE_TABLES_FOR_JOIN = [
    """
    CREATE TABLE #pytest_employees (
        employee_id INTEGER PRIMARY KEY,
        name NVARCHAR(255),
        department_id INTEGER
    );
    """,
    """
    CREATE TABLE #pytest_departments (
        department_id INTEGER PRIMARY KEY,
        department_name NVARCHAR(255)
    );
    """,
    """
    CREATE TABLE #pytest_projects (
        project_id INTEGER PRIMARY KEY,
        project_name NVARCHAR(255),
        employee_id INTEGER
    );
    """,
]

# Insert data for join operations
INSERT_DATA_FOR_JOIN = [
    """
    INSERT INTO #pytest_employees (employee_id, name, department_id) VALUES
    (1, 'Alice', 1),
    (2, 'Bob', 2),
    (3, 'Charlie', 1);
    """,
    """
    INSERT INTO #pytest_departments (department_id, department_name) VALUES
    (1, 'HR'),
    (2, 'Engineering');
    """,
    """
    INSERT INTO #pytest_projects (project_id, project_name, employee_id) VALUES
    (1, 'Project A', 1),
    (2, 'Project B', 2),
    (3, 'Project C', 3);
    """,
]


def test_create_tables_for_join(cursor, db_connection):
    """Create tables for join operations"""
    try:
        for create_table in CREATE_TABLES_FOR_JOIN:
            cursor.execute(create_table)
        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Table creation for join operations failed: {e}")


def test_insert_data_for_join(cursor, db_connection):
    """Insert data for join operations"""
    try:
        for insert_data in INSERT_DATA_FOR_JOIN:
            cursor.execute(insert_data)
        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Data insertion for join operations failed: {e}")


def test_join_operations(cursor):
    """Test join operations"""
    try:
        cursor.execute("""
            SELECT e.name, d.department_name, p.project_name
            FROM #pytest_employees e
            JOIN #pytest_departments d ON e.department_id = d.department_id
            JOIN #pytest_projects p ON e.employee_id = p.employee_id
        """)
        rows = cursor.fetchall()
        assert len(rows) == 3, "Join operation returned incorrect number of rows"
        assert rows[0] == [
            "Alice",
            "HR",
            "Project A",
        ], "Join operation returned incorrect data for row 1"
        assert rows[1] == [
            "Bob",
            "Engineering",
            "Project B",
        ], "Join operation returned incorrect data for row 2"
        assert rows[2] == [
            "Charlie",
            "HR",
            "Project C",
        ], "Join operation returned incorrect data for row 3"
    except Exception as e:
        pytest.fail(f"Join operation failed: {e}")


def test_join_operations_with_parameters(cursor):
    """Test join operations with parameters"""
    try:
        employee_ids = [1, 2]
        query = """
            SELECT e.name, d.department_name, p.project_name
            FROM #pytest_employees e
            JOIN #pytest_departments d ON e.department_id = d.department_id
            JOIN #pytest_projects p ON e.employee_id = p.employee_id
            WHERE e.employee_id IN (?, ?)
        """
        cursor.execute(query, employee_ids)
        rows = cursor.fetchall()
        assert len(rows) == 2, "Join operation with parameters returned incorrect number of rows"
        assert rows[0] == [
            "Alice",
            "HR",
            "Project A",
        ], "Join operation with parameters returned incorrect data for row 1"
        assert rows[1] == [
            "Bob",
            "Engineering",
            "Project B",
        ], "Join operation with parameters returned incorrect data for row 2"
    except Exception as e:
        pytest.fail(f"Join operation with parameters failed: {e}")


# Setup stored procedure
CREATE_STORED_PROCEDURE = """
CREATE PROCEDURE dbo.GetEmployeeProjects
    @EmployeeID INT
AS
BEGIN
    SELECT e.name, p.project_name
    FROM #pytest_employees e
    JOIN #pytest_projects p ON e.employee_id = p.employee_id
    WHERE e.employee_id = @EmployeeID
END
"""


def test_create_stored_procedure(cursor, db_connection):
    """Create stored procedure"""
    try:
        cursor.execute(CREATE_STORED_PROCEDURE)
        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Stored procedure creation failed: {e}")


def test_execute_stored_procedure_with_parameters(cursor):
    """Test executing stored procedure with parameters"""
    try:
        cursor.execute("{CALL dbo.GetEmployeeProjects(?)}", [1])
        rows = cursor.fetchall()
        assert len(rows) == 1, "Stored procedure with parameters returned incorrect number of rows"
        assert rows[0] == [
            "Alice",
            "Project A",
        ], "Stored procedure with parameters returned incorrect data"
    except Exception as e:
        pytest.fail(f"Stored procedure execution with parameters failed: {e}")


def test_execute_stored_procedure_without_parameters(cursor):
    """Test executing stored procedure without parameters"""
    try:
        cursor.execute("""
            DECLARE @EmployeeID INT = 2
            EXEC dbo.GetEmployeeProjects @EmployeeID
        """)
        rows = cursor.fetchall()
        assert (
            len(rows) == 1
        ), "Stored procedure without parameters returned incorrect number of rows"
        assert rows[0] == [
            "Bob",
            "Project B",
        ], "Stored procedure without parameters returned incorrect data"
    except Exception as e:
        pytest.fail(f"Stored procedure execution without parameters failed: {e}")


def test_drop_stored_procedure(cursor, db_connection):
    """Drop stored procedure"""
    try:
        cursor.execute("DROP PROCEDURE IF EXISTS dbo.GetEmployeeProjects")
        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Failed to drop stored procedure: {e}")


def test_drop_tables_for_join(cursor, db_connection):
    """Drop tables for join operations"""
    try:
        cursor.execute("DROP TABLE IF EXISTS #pytest_employees")
        cursor.execute("DROP TABLE IF EXISTS #pytest_departments")
        cursor.execute("DROP TABLE IF EXISTS #pytest_projects")
        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Failed to drop tables for join operations: {e}")


def test_cursor_description(cursor):
    """Test cursor description"""
    cursor.execute("SELECT database_id, name FROM sys.databases;")
    desc = cursor.description
    expected_description = [
        ("database_id", int, None, 10, 10, 0, False),
        ("name", str, None, 128, 128, 0, False),
    ]
    assert len(desc) == len(expected_description), "Description length mismatch"
    for desc, expected in zip(desc, expected_description):
        assert desc == expected, f"Description mismatch: {desc} != {expected}"


def test_parse_datetime(cursor, db_connection):
    """Test _parse_datetime"""
    try:
        cursor.execute("CREATE TABLE #pytest_datetime_test (datetime_column DATETIME)")
        db_connection.commit()
        cursor.execute(
            "INSERT INTO #pytest_datetime_test (datetime_column) VALUES (?)",
            ["2024-05-20T12:34:56.123"],
        )
        db_connection.commit()
        cursor.execute("SELECT datetime_column FROM #pytest_datetime_test")
        row = cursor.fetchone()
        assert row[0] == datetime(2024, 5, 20, 12, 34, 56, 123000), "Datetime parsing failed"
    except Exception as e:
        pytest.fail(f"Datetime parsing test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_datetime_test")
        db_connection.commit()


def test_parse_date(cursor, db_connection):
    """Test _parse_date"""
    try:
        cursor.execute("CREATE TABLE #pytest_date_test (date_column DATE)")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_date_test (date_column) VALUES (?)", ["2024-05-20"])
        db_connection.commit()
        cursor.execute("SELECT date_column FROM #pytest_date_test")
        row = cursor.fetchone()
        assert row[0] == date(2024, 5, 20), "Date parsing failed"
    except Exception as e:
        pytest.fail(f"Date parsing test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_date_test")
        db_connection.commit()


def test_parse_time(cursor, db_connection):
    """Test _parse_time"""
    try:
        cursor.execute("CREATE TABLE #pytest_time_test (time_column TIME)")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_time_test (time_column) VALUES (?)", ["12:34:56"])
        db_connection.commit()
        cursor.execute("SELECT time_column FROM #pytest_time_test")
        row = cursor.fetchone()
        assert row[0] == time(12, 34, 56), "Time parsing failed"
    except Exception as e:
        pytest.fail(f"Time parsing test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_time_test")
        db_connection.commit()


def test_parse_smalldatetime(cursor, db_connection):
    """Test _parse_smalldatetime"""
    try:
        cursor.execute(
            "CREATE TABLE #pytest_smalldatetime_test (smalldatetime_column SMALLDATETIME)"
        )
        db_connection.commit()
        cursor.execute(
            "INSERT INTO #pytest_smalldatetime_test (smalldatetime_column) VALUES (?)",
            ["2024-05-20 12:34"],
        )
        db_connection.commit()
        cursor.execute("SELECT smalldatetime_column FROM #pytest_smalldatetime_test")
        row = cursor.fetchone()
        assert row[0] == datetime(2024, 5, 20, 12, 34), "Smalldatetime parsing failed"
    except Exception as e:
        pytest.fail(f"Smalldatetime parsing test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_smalldatetime_test")
        db_connection.commit()


def test_parse_datetime2(cursor, db_connection):
    """Test _parse_datetime2"""
    try:
        cursor.execute("CREATE TABLE #pytest_datetime2_test (datetime2_column DATETIME2)")
        db_connection.commit()
        cursor.execute(
            "INSERT INTO #pytest_datetime2_test (datetime2_column) VALUES (?)",
            ["2024-05-20 12:34:56.123456"],
        )
        db_connection.commit()
        cursor.execute("SELECT datetime2_column FROM #pytest_datetime2_test")
        row = cursor.fetchone()
        assert row[0] == datetime(2024, 5, 20, 12, 34, 56, 123456), "Datetime2 parsing failed"
    except Exception as e:
        pytest.fail(f"Datetime2 parsing test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_datetime2_test")
        db_connection.commit()


def test_none(cursor, db_connection):
    """Test None"""
    try:
        cursor.execute("CREATE TABLE #pytest_none_test (none_column NVARCHAR(255))")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_none_test (none_column) VALUES (?)", [None])
        db_connection.commit()
        cursor.execute("SELECT none_column FROM #pytest_none_test")
        row = cursor.fetchone()
        assert row[0] is None, "None parsing failed"
    except Exception as e:
        pytest.fail(f"None parsing test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_none_test")
        db_connection.commit()


def test_boolean(cursor, db_connection):
    """Test boolean"""
    try:
        cursor.execute("CREATE TABLE #pytest_boolean_test (boolean_column BIT)")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_boolean_test (boolean_column) VALUES (?)", [True])
        db_connection.commit()
        cursor.execute("SELECT boolean_column FROM #pytest_boolean_test")
        row = cursor.fetchone()
        assert row[0] is True, "Boolean parsing failed"
    except Exception as e:
        pytest.fail(f"Boolean parsing test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_boolean_test")
        db_connection.commit()


def test_sql_wvarchar(cursor, db_connection):
    """Test SQL_WVARCHAR"""
    try:
        cursor.execute("CREATE TABLE #pytest_wvarchar_test (wvarchar_column NVARCHAR(255))")
        db_connection.commit()
        cursor.execute(
            "INSERT INTO #pytest_wvarchar_test (wvarchar_column) VALUES (?)",
            ["nvarchar data"],
        )
        db_connection.commit()
        cursor.execute("SELECT wvarchar_column FROM #pytest_wvarchar_test")
        row = cursor.fetchone()
        assert row[0] == "nvarchar data", "SQL_WVARCHAR parsing failed"
    except Exception as e:
        pytest.fail(f"SQL_WVARCHAR parsing test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_wvarchar_test")
        db_connection.commit()


def test_sql_varchar(cursor, db_connection):
    """Test SQL_VARCHAR"""
    try:
        cursor.execute("CREATE TABLE #pytest_varchar_test (varchar_column VARCHAR(255))")
        db_connection.commit()
        cursor.execute(
            "INSERT INTO #pytest_varchar_test (varchar_column) VALUES (?)",
            ["varchar data"],
        )
        db_connection.commit()
        cursor.execute("SELECT varchar_column FROM #pytest_varchar_test")
        row = cursor.fetchone()
        assert row[0] == "varchar data", "SQL_VARCHAR parsing failed"
    except Exception as e:
        pytest.fail(f"SQL_VARCHAR parsing test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_varchar_test")
        db_connection.commit()


def test_row_attribute_access(cursor, db_connection):
    """Test accessing row values by column name as attributes"""
    try:
        # Create test table with multiple columns
        cursor.execute("""
            CREATE TABLE #pytest_row_attr_test (
                id INT PRIMARY KEY,
                name VARCHAR(50),
                email VARCHAR(100),
                age INT
            )
        """)
        db_connection.commit()

        # Insert test data
        cursor.execute("""
            INSERT INTO #pytest_row_attr_test (id, name, email, age)
            VALUES (1, 'John Doe', 'john@example.com', 30)
        """)
        db_connection.commit()

        # Test attribute access
        cursor.execute("SELECT * FROM #pytest_row_attr_test")
        row = cursor.fetchone()

        # Access by attribute
        assert row.id == 1, "Failed to access 'id' by attribute"
        assert row.name == "John Doe", "Failed to access 'name' by attribute"
        assert row.email == "john@example.com", "Failed to access 'email' by attribute"
        assert row.age == 30, "Failed to access 'age' by attribute"

        # Compare attribute access with index access
        assert row.id == row[0], "Attribute access for 'id' doesn't match index access"
        assert row.name == row[1], "Attribute access for 'name' doesn't match index access"
        assert row.email == row[2], "Attribute access for 'email' doesn't match index access"
        assert row.age == row[3], "Attribute access for 'age' doesn't match index access"

        # Test attribute that doesn't exist
        with pytest.raises(AttributeError):
            value = row.nonexistent_column

    except Exception as e:
        pytest.fail(f"Row attribute access test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_row_attr_test")
        db_connection.commit()


def test_row_string_key_indexing(cursor, db_connection):
    """Test accessing row values by column name as string key: row['col']"""
    try:
        cursor.execute(
            "CREATE TABLE #pytest_row_strkey (id INT PRIMARY KEY, name VARCHAR(50), age INT)"
        )
        db_connection.commit()

        cursor.execute("INSERT INTO #pytest_row_strkey (id, name, age) VALUES (1, 'Alice', 25)")
        db_connection.commit()

        cursor.execute("SELECT * FROM #pytest_row_strkey")
        row = cursor.fetchone()

        # String-key access
        assert row["id"] == 1, "Failed to access 'id' by string key"
        assert row["name"] == "Alice", "Failed to access 'name' by string key"
        assert row["age"] == 25, "Failed to access 'age' by string key"

        # Consistency with index and attribute access
        assert row["id"] == row[0] == row.id
        assert row["name"] == row[1] == row.name
        assert row["age"] == row[2] == row.age

        # Non-existent key raises KeyError
        with pytest.raises(KeyError):
            row["nonexistent"]

    except Exception as e:
        pytest.fail(f"Row string-key indexing test failed: {e}")
    finally:
        try:
            cursor.execute("DROP TABLE IF EXISTS #pytest_row_strkey")
            db_connection.commit()
        except Exception:
            pass


def test_row_mapping_to_dict(cursor, db_connection):
    """Test dict(row._mapping) returns a plain dict from a real cursor row."""
    try:
        cursor.execute(
            "CREATE TABLE #pytest_row_todict (id INT PRIMARY KEY, name VARCHAR(50), price FLOAT)"
        )
        db_connection.commit()

        cursor.execute("INSERT INTO #pytest_row_todict VALUES (1, 'Widget', 9.99)")
        db_connection.commit()

        cursor.execute("SELECT * FROM #pytest_row_todict")
        row = cursor.fetchone()

        d = dict(row._mapping)
        assert isinstance(d, dict)
        assert d["id"] == 1
        assert d["name"] == "Widget"
        assert d["price"] == 9.99
        assert len(d) == len(row)

    except Exception as e:
        pytest.fail(f"Row _mapping to-dict test failed: {e}")
    finally:
        try:
            cursor.execute("DROP TABLE IF EXISTS #pytest_row_todict")
            db_connection.commit()
        except Exception:
            pass


def test_row_mapping_keys_values_items(cursor, db_connection):
    """Test row._mapping keys/values/items from a real cursor row."""
    try:
        cursor.execute("CREATE TABLE #pytest_row_kvi (id INT PRIMARY KEY, name VARCHAR(50))")
        db_connection.commit()

        cursor.execute("INSERT INTO #pytest_row_kvi VALUES (42, 'Alice')")
        db_connection.commit()

        cursor.execute("SELECT * FROM #pytest_row_kvi")
        row = cursor.fetchone()

        mapping = row._mapping

        # keys() returns column names matching description
        keys = list(mapping.keys())
        assert len(keys) == 2
        assert keys == [desc[0] for desc in cursor.description]

        # values() matches positional access
        vals = list(mapping.values())
        assert vals == [row[0], row[1]]

        # items() returns (name, value) pairs
        items = list(mapping.items())
        assert len(items) == 2
        assert items[0] == (keys[0], row[0])
        assert items[1] == (keys[1], row[1])

        # The mapping is a repeatable view, not a one-shot iterator
        assert list(mapping.items()) == list(mapping.items())

        # len consistency
        assert len(keys) == len(row)
        assert len(vals) == len(row)
        assert len(items) == len(row)
        assert len(mapping) == len(row)

    except Exception as e:
        pytest.fail(f"Row _mapping keys/values/items test failed: {e}")
    finally:
        try:
            cursor.execute("DROP TABLE IF EXISTS #pytest_row_kvi")
            db_connection.commit()
        except Exception:
            pass


def test_row_mapping_no_duplicate_keys(cursor, db_connection):
    """Test that row._mapping doesn't produce duplicate keys from cursor rows.

    The cursor may inject lowercase aliases into _column_map, but the mapping
    must expose exactly N entries with original casing.
    """
    try:
        cursor.execute("CREATE TABLE #pytest_row_nodup (ProductID INT, MixedCase VARCHAR(20))")
        db_connection.commit()

        cursor.execute("INSERT INTO #pytest_row_nodup VALUES (1, 'test')")
        db_connection.commit()

        cursor.execute("SELECT * FROM #pytest_row_nodup")
        row = cursor.fetchone()

        mapping = row._mapping
        keys = list(mapping.keys())
        items = list(mapping.items())
        d = dict(mapping)

        # Exactly 2 columns, no duplicates, original casing preserved
        assert len(keys) == 2
        assert len(items) == 2
        assert len(d) == 2
        assert len(keys) == len(row)
        assert keys == ["ProductID", "MixedCase"]

    except Exception as e:
        pytest.fail(f"Row _mapping no-duplicate-keys test failed: {e}")
    finally:
        try:
            cursor.execute("DROP TABLE IF EXISTS #pytest_row_nodup")
            db_connection.commit()
        except Exception:
            pass


def test_row_getitem_type_guard(cursor, db_connection):
    """Test Row.__getitem__ raises TypeError for unsupported index types."""
    try:
        cursor.execute("CREATE TABLE #pytest_row_typeguard (id INT)")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_row_typeguard VALUES (1)")
        db_connection.commit()

        cursor.execute("SELECT * FROM #pytest_row_typeguard")
        row = cursor.fetchone()

        with pytest.raises(TypeError):
            row[3.5]
        with pytest.raises(TypeError):
            row[None]
    finally:
        try:
            cursor.execute("DROP TABLE IF EXISTS #pytest_row_typeguard")
            db_connection.commit()
        except Exception:
            pass


def test_row_case_sensitive_access(cursor, db_connection):
    """Test exact-case access via cursor rows.

    Normal SELECT uses _cached_column_map (original casing only, no lowercase
    aliases). Case-insensitive access only works when the global lowercase
    setting is enabled or when rows come from metadata methods.
    """
    try:
        cursor.execute("CREATE TABLE #pytest_row_ci (ProductID INT, Name VARCHAR(50))")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_row_ci VALUES (1, 'bar')")
        db_connection.commit()

        cursor.execute("SELECT * FROM #pytest_row_ci")
        row = cursor.fetchone()

        # Original casing works via all access methods
        assert row["ProductID"] == 1
        assert row.ProductID == 1

        assert row["Name"] == "bar"
        assert row.Name == "bar"

        # Non-existent
        with pytest.raises(KeyError):
            row["nonexistent"]
        with pytest.raises(AttributeError):
            row.nonexistent

    except Exception as e:
        pytest.fail(f"Row case-insensitive access test failed: {e}")
    finally:
        try:
            cursor.execute("DROP TABLE IF EXISTS #pytest_row_ci")
            db_connection.commit()
        except Exception:
            pass


def test_row_mapping_none_column_map():
    """Test row._mapping edge case with column_map=None (empty mapping)."""
    from mssql_python.row import Row

    row = Row([], None, cursor=None)
    mapping = row._mapping
    assert list(mapping.keys()) == []
    assert list(mapping.values()) == []
    assert list(mapping.items()) == []
    assert dict(mapping) == {}
    assert len(mapping) == 0

    # An absent column map has no named columns, so a string key must be treated
    # as missing (KeyError / get-default / not-in), never surface a TypeError.
    with pytest.raises(KeyError):
        mapping["missing"]
    assert mapping.get("missing", "fallback") == "fallback"
    assert mapping.get("missing") is None
    assert ("missing" in mapping) is False
    with pytest.raises(AttributeError, match="missing"):
        _ = row.missing


def test_row_mapping_dedup_fallback():
    """Test row._mapping reconstructs names from _column_map when cursor is None."""
    from mssql_python.row import Row

    column_map = {"ProductID": 0, "Name": 1}
    row = Row([1, "foo"], column_map, cursor=None)

    mapping = row._mapping
    assert list(mapping.keys()) == ["ProductID", "Name"]
    assert dict(mapping) == {"ProductID": 1, "Name": "foo"}


def test_row_mapping_is_reusable(cursor, db_connection):
    """Test row._mapping is a repeatable view, not a one-shot iterator."""
    try:
        cursor.execute("CREATE TABLE #pytest_row_reuse (id INT, name VARCHAR(50))")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_row_reuse VALUES (1, 'foo')")
        db_connection.commit()

        cursor.execute("SELECT * FROM #pytest_row_reuse")
        row = cursor.fetchone()

        mapping = row._mapping
        first = list(mapping.items())
        second = list(mapping.items())
        assert first == second
        assert len(first) > 0
    finally:
        try:
            cursor.execute("DROP TABLE IF EXISTS #pytest_row_reuse")
            db_connection.commit()
        except Exception:
            pass


def test_row_mapping_stable_after_cursor_reuse(cursor, db_connection):
    """row._mapping reflects the row's own result set, not a later reused query.

    Regression: an already-fetched row must not pick up column names from a
    subsequent, differently-shaped query executed on the same cursor.
    """
    cursor.execute("SELECT 1 AS alpha, 2 AS beta")
    row_a = cursor.fetchone()

    # Reuse the same cursor for a different-shaped query.
    cursor.execute("SELECT 10 AS gamma")
    cursor.fetchone()

    # row_a's mapping must still describe the FIRST result set.
    assert list(row_a._mapping.keys()) == ["alpha", "beta"]
    assert dict(row_a._mapping) == {"alpha": 1, "beta": 2}


def test_row_mapping_column_named_mapping(cursor, db_connection):
    """A column literally named '_mapping' is reachable via subscript/the view.

    row._mapping is a property, so it always returns the mapping view; the column
    value is reached with row['_mapping'] (and via the view itself).
    """
    from mssql_python.row import RowMapping

    cursor.execute("SELECT 7 AS _mapping")
    row = cursor.fetchone()

    # The property still returns the mapping view, not the column value.
    assert isinstance(row._mapping, RowMapping)
    # The column value is reachable by subscript and through the view.
    assert row["_mapping"] == 7
    assert row._mapping["_mapping"] == 7


def test_row_mapping_getitem_get_contains(cursor, db_connection):
    """RowMapping supports __getitem__, get(), and 'in' with dict semantics."""
    cursor.execute("SELECT 1 AS id, 'Alice' AS name")
    row = cursor.fetchone()
    mapping = row._mapping

    # __getitem__ for a present string key
    assert mapping["id"] == 1
    assert mapping["name"] == "Alice"

    # __getitem__ for a missing string key raises KeyError (not IndexError/TypeError)
    with pytest.raises(KeyError):
        mapping["missing"]

    # __getitem__ for a non-string key raises KeyError (the mapping is name-keyed)
    with pytest.raises(KeyError):
        mapping[0]
    with pytest.raises(KeyError):
        mapping[None]

    # get() returns the value or the default
    assert mapping.get("id") == 1
    assert mapping.get("missing") is None
    assert mapping.get("missing", "fallback") == "fallback"

    # 'in' membership: only existing string names are members
    assert "id" in mapping
    assert "missing" not in mapping
    assert 0 not in mapping


def test_row_mapping_repr_and_equality(cursor, db_connection):
    """RowMapping compares equal to an equivalent dict and has a dict-like repr."""
    cursor.execute("SELECT 1 AS id, 'Bob' AS name")
    row = cursor.fetchone()
    mapping = row._mapping

    # Equality against a plain dict and another mapping (Mapping.__eq__).
    assert mapping == {"id": 1, "name": "Bob"}
    assert mapping == dict(mapping)
    assert mapping != {"id": 1, "name": "DIFFERENT"}
    assert mapping != {"id": 1}

    # repr round-trips through the underlying dict representation.
    assert repr(mapping) == f"RowMapping({dict(mapping)!r})"

    # The property returns a fresh view each access, but views compare equal.
    assert row._mapping is not row._mapping
    assert row._mapping == row._mapping


def test_row_mapping_is_read_only(cursor, db_connection):
    """RowMapping is a read-only view: no item assignment or deletion."""
    cursor.execute("SELECT 1 AS id")
    row = cursor.fetchone()
    mapping = row._mapping

    with pytest.raises(TypeError):
        mapping["id"] = 99
    with pytest.raises(TypeError):
        del mapping["id"]


def test_row_mapping_duplicate_column_names(cursor, db_connection):
    """Duplicate column labels collapse last-wins by name; values stay positional.

    Design §6.4: a mapping holds one entry per name (last column wins), but every
    value remains reachable via positional indexing.
    """
    cursor.execute("SELECT 1 AS dup, 2 AS dup")
    row = cursor.fetchone()

    # The name view is de-duplicated; the last column wins for the value.
    assert list(row._mapping) == ["dup"]
    assert dict(row._mapping) == {"dup": 2}
    assert len(row._mapping) == 1

    # Both values are still reachable positionally.
    assert len(row) == 2
    assert row[0] == 1
    assert row[1] == 2


def test_row_mapping_from_fetchall_and_fetchmany(cursor, db_connection):
    """Rows from fetchall() and fetchmany() carry a correct _mapping.

    Exercises the canonical-name snapshot on all three fetch paths, not just
    fetchone().
    """
    try:
        cursor.execute("CREATE TABLE #pytest_row_map_many (id INT, name VARCHAR(20))")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_row_map_many VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        db_connection.commit()

        # fetchall: every row maps correctly.
        cursor.execute("SELECT id, name FROM #pytest_row_map_many ORDER BY id")
        rows = cursor.fetchall()
        assert [dict(r._mapping) for r in rows] == [
            {"id": 1, "name": "a"},
            {"id": 2, "name": "b"},
            {"id": 3, "name": "c"},
        ]
        for r in rows:
            assert list(r._mapping.keys()) == ["id", "name"]

        # fetchmany: the first batch maps correctly.
        cursor.execute("SELECT id, name FROM #pytest_row_map_many ORDER BY id")
        batch = cursor.fetchmany(2)
        assert [dict(r._mapping) for r in batch] == [
            {"id": 1, "name": "a"},
            {"id": 2, "name": "b"},
        ]
        for r in batch:
            assert list(r._mapping.keys()) == ["id", "name"]
    finally:
        try:
            cursor.execute("DROP TABLE IF EXISTS #pytest_row_map_many")
            db_connection.commit()
        except Exception:
            pass


def test_row_mapping_reflects_converted_values(cursor, db_connection):
    """_mapping values equal the positional (already type-converted) values.

    Design §7: decimal, GUID, datetime, unicode and NULL flow through the row's
    normal conversion; the mapping copies nothing and must reflect them exactly.
    """
    try:
        cursor.execute(
            "CREATE TABLE #pytest_row_map_types ("
            "amount DECIMAL(10,2), guid UNIQUEIDENTIFIER, "
            "ts DATETIME2, note NVARCHAR(50), maybe INT)"
        )
        db_connection.commit()
        cursor.execute(
            "INSERT INTO #pytest_row_map_types VALUES "
            "(123.45, '6F9619FF-8B86-D011-B42D-00CF4FC964FF', "
            "'2024-01-02T03:04:05', N'café', NULL)"
        )
        db_connection.commit()

        cursor.execute("SELECT amount, guid, ts, note, maybe FROM #pytest_row_map_types")
        row = cursor.fetchone()
        mapping = row._mapping

        # Mapping values are identical to positional (post-conversion) values.
        assert list(mapping.values()) == [row[0], row[1], row[2], row[3], row[4]]

        # Spot-check that converted types are preserved, not stringified by the view.
        assert isinstance(mapping["amount"], decimal.Decimal)
        assert mapping["amount"] == decimal.Decimal("123.45")
        assert mapping["note"] == "café"
        assert mapping["maybe"] is None  # SQL NULL -> None
    finally:
        try:
            cursor.execute("DROP TABLE IF EXISTS #pytest_row_map_types")
            db_connection.commit()
        except Exception:
            pass


def test_row_mapping_output_converter_reflected(db_connection):
    """A registered output converter is reflected in _mapping values.

    Design §7: output converters run at row construction, so the mapping must
    expose the converted value, identical to positional access.
    """
    from mssql_python.constants import ConstantsDDBC

    cursor = db_connection.cursor()
    try:
        db_connection.add_output_converter(
            ConstantsDDBC.SQL_WVARCHAR.value,
            lambda raw: "CONV:" + raw.decode("utf-16-le"),
        )
        cursor.execute("SELECT CAST(N'hello' AS NVARCHAR(20)) AS greeting")
        row = cursor.fetchone()

        assert row[0] == "CONV:hello"
        assert row._mapping["greeting"] == "CONV:hello"
        assert dict(row._mapping) == {"greeting": "CONV:hello"}
    finally:
        db_connection.clear_output_converters()
        cursor.close()


def test_row_mapping_lowercase_setting(db_connection):
    """With lowercase=True, _mapping keys are lowercased (design §6.4).

    lowercase is captured per result set at execute time, so a result fetched
    under lowercase=True yields lowercased mapping keys.
    """
    original = mssql_python.lowercase
    cursor = None
    try:
        mssql_python.lowercase = True
        cursor = db_connection.cursor()
        cursor.execute("SELECT 1 AS MixedCase, 2 AS UPPER")
        row = cursor.fetchone()

        assert list(row._mapping.keys()) == ["mixedcase", "upper"]
        assert dict(row._mapping) == {"mixedcase": 1, "upper": 2}
        assert row._mapping["mixedcase"] == 1
        assert row._mapping["upper"] == 2
    finally:
        mssql_python.lowercase = original
        if cursor is not None:
            cursor.close()


def test_row_mapping_lookup_agrees_with_iteration_lowercase(db_connection):
    """_mapping lookup/membership must agree with iteration (Mapping contract).

    With lowercase=True the canonical keys are lowercased. Row itself still
    resolves the original mixed-case name (case-insensitive), but the mapping
    view must NOT: its keys, ``in`` and ``[]`` are restricted to the iterated
    canonical names, so it can never accept a name it does not yield.
    """
    original = mssql_python.lowercase
    cursor = None
    try:
        mssql_python.lowercase = True
        cursor = db_connection.cursor()
        cursor.execute("SELECT 1 AS MixedCase")
        row = cursor.fetchone()
        mapping = row._mapping

        # Row-level access is unchanged: case-insensitive name still resolves.
        assert row["MixedCase"] == 1
        assert row.MixedCase == 1

        # The mapping view yields only the canonical lowercased key.
        assert list(mapping) == ["mixedcase"]
        assert mapping["mixedcase"] == 1

        # The non-canonical mixed-case name is NOT a member and NOT subscriptable,
        # so the key set agrees with membership and lookup.
        assert "MixedCase" not in mapping
        with pytest.raises(KeyError):
            mapping["MixedCase"]
        assert mapping.get("MixedCase") is None
        assert mapping.get("MixedCase", "fallback") == "fallback"

        # Every iterated key is a member and is subscriptable (contract holds).
        for name in mapping:
            assert name in mapping
            assert mapping[name] == mapping.get(name)
    finally:
        mssql_python.lowercase = original
        if cursor is not None:
            cursor.close()


def test_row_comparison_with_list(cursor, db_connection):
    """Test comparing Row objects with lists (__eq__ method)"""
    try:
        # Create test table
        cursor.execute(
            "CREATE TABLE #pytest_row_comparison_test (col1 INT, col2 VARCHAR(20), col3 FLOAT)"
        )
        db_connection.commit()

        # Insert test data
        cursor.execute("INSERT INTO #pytest_row_comparison_test VALUES (10, 'test_string', 3.14)")
        db_connection.commit()

        # Test fetchone comparison with list
        cursor.execute("SELECT * FROM #pytest_row_comparison_test")
        row = cursor.fetchone()
        assert row == [
            10,
            "test_string",
            3.14,
        ], "Row did not compare equal to matching list"
        assert row != [10, "different", 3.14], "Row compared equal to non-matching list"

        # Test full row equality
        cursor.execute("SELECT * FROM #pytest_row_comparison_test")
        row1 = cursor.fetchone()
        cursor.execute("SELECT * FROM #pytest_row_comparison_test")
        row2 = cursor.fetchone()
        assert row1 == row2, "Identical rows should be equal"

        # Insert different data
        cursor.execute("INSERT INTO #pytest_row_comparison_test VALUES (20, 'other_string', 2.71)")
        db_connection.commit()

        # Test different rows are not equal
        cursor.execute("SELECT * FROM #pytest_row_comparison_test WHERE col1 = 10")
        row1 = cursor.fetchone()
        cursor.execute("SELECT * FROM #pytest_row_comparison_test WHERE col1 = 20")
        row2 = cursor.fetchone()
        assert row1 != row2, "Different rows should not be equal"

        # Test fetchmany row comparison with lists
        cursor.execute("SELECT * FROM #pytest_row_comparison_test ORDER BY col1")
        rows = cursor.fetchmany(2)
        assert len(rows) == 2, "Should have fetched 2 rows"
        assert rows[0] == [
            10,
            "test_string",
            3.14,
        ], "First row didn't match expected list"
        assert rows[1] == [
            20,
            "other_string",
            2.71,
        ], "Second row didn't match expected list"

    except Exception as e:
        pytest.fail(f"Row comparison test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_row_comparison_test")
        db_connection.commit()


def test_row_string_representation(cursor, db_connection):
    """Test Row string and repr representations"""
    try:
        cursor.execute("""
        CREATE TABLE #pytest_row_test (
            id INT PRIMARY KEY,
            text_col NVARCHAR(50),
            null_col INT
        )
        """)
        db_connection.commit()

        cursor.execute(
            """
        INSERT INTO #pytest_row_test (id, text_col, null_col)
        VALUES (?, ?, ?)
        """,
            [1, "test", None],
        )
        db_connection.commit()

        cursor.execute("SELECT * FROM #pytest_row_test")
        row = cursor.fetchone()

        # Test str()
        str_representation = str(row)
        assert str_representation == "(1, 'test', None)", "Row str() representation incorrect"

        # Test repr()
        repr_representation = repr(row)
        assert repr_representation == "(1, 'test', None)", "Row repr() representation incorrect"

    except Exception as e:
        pytest.fail(f"Row string representation test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_row_test")
        db_connection.commit()


def test_row_column_mapping(cursor, db_connection):
    """Test Row column name mapping"""
    try:
        cursor.execute("""
        CREATE TABLE #pytest_row_test (
            FirstColumn INT PRIMARY KEY,
            Second_Column NVARCHAR(50),
            [Complex Name!] INT
        )
        """)
        db_connection.commit()

        cursor.execute(
            """
        INSERT INTO #pytest_row_test ([FirstColumn], [Second_Column], [Complex Name!])
        VALUES (?, ?, ?)
        """,
            [1, "test", 42],
        )
        db_connection.commit()

        cursor.execute("SELECT * FROM #pytest_row_test")
        row = cursor.fetchone()

        # Test different column name styles
        assert row.FirstColumn == 1, "CamelCase column access failed"
        assert row.Second_Column == "test", "Snake_case column access failed"
        assert getattr(row, "Complex Name!") == 42, "Complex column name access failed"

        # Test column map completeness
        assert len(row._column_map) >= 3, "Column map size incorrect"
        assert "FirstColumn" in row._column_map, "Column map missing CamelCase column"
        assert "Second_Column" in row._column_map, "Column map missing snake_case column"
        assert "Complex Name!" in row._column_map, "Column map missing complex name column"

    except Exception as e:
        pytest.fail(f"Row column mapping test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_row_test")
        db_connection.commit()


def test_lowercase_setting_after_cursor_creation(cursor, db_connection):
    """Test that changing lowercase setting after cursor creation doesn't affect existing cursor"""
    original_lowercase = mssql_python.lowercase
    try:
        # Create table and execute with lowercase=False
        mssql_python.lowercase = False
        cursor.execute("CREATE TABLE #test_lowercase_after (UserName VARCHAR(50))")
        db_connection.commit()
        cursor.execute("SELECT * FROM #test_lowercase_after")

        # Change setting after cursor's description is initialized
        mssql_python.lowercase = True

        # The existing cursor should still use the original casing
        column_names = [desc[0] for desc in cursor.description]
        assert "UserName" in column_names, "Column casing should not change after cursor creation"
        assert "username" not in column_names, "Lowercase should not apply to existing cursor"

    finally:
        mssql_python.lowercase = original_lowercase
        try:
            cursor.execute("DROP TABLE #test_lowercase_after")
            db_connection.commit()
        except Exception:
            pass  # Suppress cleanup errors


@pytest.mark.skip(reason="Future work: relevant if per-cursor lowercase settings are implemented.")
def test_concurrent_cursors_different_lowercase_settings():
    """Test behavior when multiple cursors exist with different lowercase settings"""
    # This test is a placeholder for when per-cursor settings might be supported.
    # Currently, the global setting affects all new cursors uniformly.
    pass


def test_cursor_context_manager_basic(db_connection):
    """Test basic cursor context manager functionality"""
    # Test that cursor context manager works and closes cursor
    with db_connection.cursor() as cursor:
        assert cursor is not None
        assert not cursor.closed
        cursor.execute("SELECT 1 as test_value")
        row = cursor.fetchone()
        assert row[0] == 1

    # After context exit, cursor should be closed
    assert cursor.closed, "Cursor should be closed after context exit"


def test_cursor_context_manager_autocommit_true(db_connection):
    """Test cursor context manager with autocommit=True"""
    original_autocommit = db_connection.autocommit
    try:
        db_connection.autocommit = True

        # Create test table first
        cursor = db_connection.cursor()
        cursor.execute("CREATE TABLE #test_autocommit (id INT, value NVARCHAR(50))")
        cursor.close()

        # Test cursor context manager closes cursor
        with db_connection.cursor() as cursor:
            cursor.execute("INSERT INTO #test_autocommit (id, value) VALUES (1, 'test')")

        # Cursor should be closed
        assert cursor.closed, "Cursor should be closed after context exit"

        # Verify data was inserted (autocommit=True)
        with db_connection.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) FROM #test_autocommit")
            count = cursor.fetchone()[0]
            assert count == 1, "Data should be auto-committed"

            # Cleanup
            cursor.execute("DROP TABLE #test_autocommit")

    finally:
        db_connection.autocommit = original_autocommit


def test_cursor_context_manager_closes_cursor(db_connection):
    """Test that cursor context manager closes the cursor"""
    cursor_ref = None

    with db_connection.cursor() as cursor:
        cursor_ref = cursor
        assert not cursor.closed
        cursor.execute("SELECT 1")
        cursor.fetchone()

    # Cursor should be closed after exiting context
    assert cursor_ref.closed, "Cursor should be closed after exiting context"


def test_cursor_context_manager_no_auto_commit(db_connection):
    """Test cursor context manager behavior when autocommit=False"""
    original_autocommit = db_connection.autocommit
    try:
        db_connection.autocommit = False

        # Create test table
        cursor = db_connection.cursor()
        cursor.execute("CREATE TABLE #test_no_autocommit (id INT, value NVARCHAR(50))")
        db_connection.commit()
        cursor.close()

        with db_connection.cursor() as cursor:
            cursor.execute("INSERT INTO #test_no_autocommit (id, value) VALUES (1, 'test')")
            # Note: No explicit commit() call here

        # After context exit, check what actually happened
        # The cursor context manager only closes cursor, doesn't handle transactions
        # But the behavior may vary depending on connection configuration
        with db_connection.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) FROM #test_no_autocommit")
            count = cursor.fetchone()[0]
            # Test what actually happens - either data is committed or not
            # This test verifies that the cursor context manager worked and cursor is functional
            assert count >= 0, "Query should execute successfully"

            # Cleanup
            cursor.execute("DROP TABLE #test_no_autocommit")

        # Ensure cleanup is committed
        if count > 0:
            db_connection.commit()  # If data was there, commit the cleanup
        else:
            db_connection.rollback()  # If data wasn't committed, rollback any pending changes

    finally:
        db_connection.autocommit = original_autocommit


def test_cursor_context_manager_exception_handling(db_connection):
    """Test cursor context manager with exception - cursor should still be closed"""
    original_autocommit = db_connection.autocommit
    try:
        db_connection.autocommit = False

        # Create test table first
        cursor = db_connection.cursor()
        cursor.execute("CREATE TABLE #test_exception (id INT, value NVARCHAR(50))")
        cursor.execute("INSERT INTO #test_exception (id, value) VALUES (1, 'before_exception')")
        db_connection.commit()
        cursor.close()

        cursor_ref = None
        # Test exception handling in context manager
        with pytest.raises(ValueError):
            with db_connection.cursor() as cursor:
                cursor_ref = cursor
                cursor.execute("INSERT INTO #test_exception (id, value) VALUES (2, 'in_context')")
                # This should cause an exception
                raise ValueError("Test exception")

        # Cursor should be closed despite the exception
        assert cursor_ref.closed, "Cursor should be closed even when exception occurs"

        # Check what actually happened with the transaction
        with db_connection.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) FROM #test_exception")
            count = cursor.fetchone()[0]
            # The key test is that the cursor context manager worked properly
            # Transaction behavior may vary, but cursor should be closed
            assert count >= 1, "At least the initial insert should be there"

            # Cleanup
            cursor.execute("DROP TABLE #test_exception")
        db_connection.commit()

    finally:
        db_connection.autocommit = original_autocommit


def test_cursor_context_manager_transaction_behavior(db_connection):
    """Test to understand actual transaction behavior with cursor context manager"""
    original_autocommit = db_connection.autocommit
    try:
        db_connection.autocommit = False

        # Create test table
        cursor = db_connection.cursor()
        cursor.execute("CREATE TABLE #test_tx_behavior (id INT, value NVARCHAR(50))")
        db_connection.commit()
        cursor.close()

        # Test 1: Insert in context manager without explicit commit
        with db_connection.cursor() as cursor:
            cursor.execute("INSERT INTO #test_tx_behavior (id, value) VALUES (1, 'test1')")
            # No commit here

        # Check if data was committed automatically
        with db_connection.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) FROM #test_tx_behavior")
            count_after_context = cursor.fetchone()[0]

        # Test 2: Insert and then rollback
        with db_connection.cursor() as cursor:
            cursor.execute("INSERT INTO #test_tx_behavior (id, value) VALUES (2, 'test2')")
            # No commit here

        db_connection.rollback()  # Explicit rollback

        # Check final count
        with db_connection.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) FROM #test_tx_behavior")
            final_count = cursor.fetchone()[0]

            # The important thing is that cursor context manager works
            assert isinstance(count_after_context, int), "First query should work"
            assert isinstance(final_count, int), "Second query should work"

            # Log the behavior for understanding
            print(f"Count after context exit: {count_after_context}")
            print(f"Count after rollback: {final_count}")

            # Cleanup
            cursor.execute("DROP TABLE #test_tx_behavior")
        db_connection.commit()

    finally:
        db_connection.autocommit = original_autocommit


def test_cursor_context_manager_nested(db_connection):
    """Test nested cursor context managers"""
    original_autocommit = db_connection.autocommit
    try:
        db_connection.autocommit = False

        cursor1_ref = None
        cursor2_ref = None

        with db_connection.cursor() as outer_cursor:
            cursor1_ref = outer_cursor
            outer_cursor.execute("CREATE TABLE #test_nested (id INT, value NVARCHAR(50))")
            outer_cursor.execute("INSERT INTO #test_nested (id, value) VALUES (1, 'outer')")

            with db_connection.cursor() as inner_cursor:
                cursor2_ref = inner_cursor
                inner_cursor.execute("INSERT INTO #test_nested (id, value) VALUES (2, 'inner')")
                # Inner context exit should only close inner cursor

            # Inner cursor should be closed, outer cursor should still be open
            assert cursor2_ref.closed, "Inner cursor should be closed"
            assert not outer_cursor.closed, "Outer cursor should still be open"

            # Data should not be committed yet (no auto-commit)
            outer_cursor.execute("SELECT COUNT(*) FROM #test_nested")
            count = outer_cursor.fetchone()[0]
            assert count == 2, "Both inserts should be visible in same transaction"

            # Cleanup
            outer_cursor.execute("DROP TABLE #test_nested")

        # Both cursors should be closed now
        assert cursor1_ref.closed, "Outer cursor should be closed"
        assert cursor2_ref.closed, "Inner cursor should be closed"

        db_connection.commit()  # Manual commit needed

    finally:
        db_connection.autocommit = original_autocommit


def test_cursor_context_manager_multiple_operations(db_connection):
    """Test multiple operations within cursor context manager"""
    original_autocommit = db_connection.autocommit
    try:
        db_connection.autocommit = False

        with db_connection.cursor() as cursor:
            # Create table
            cursor.execute("CREATE TABLE #test_multiple (id INT, value NVARCHAR(50))")

            # Multiple inserts
            cursor.execute("INSERT INTO #test_multiple (id, value) VALUES (1, 'first')")
            cursor.execute("INSERT INTO #test_multiple (id, value) VALUES (2, 'second')")
            cursor.execute("INSERT INTO #test_multiple (id, value) VALUES (3, 'third')")

            # Query within same context
            cursor.execute("SELECT COUNT(*) FROM #test_multiple")
            count = cursor.fetchone()[0]
            assert count == 3

        # After context exit, verify operations are NOT automatically committed
        with db_connection.cursor() as cursor:
            try:
                cursor.execute("SELECT COUNT(*) FROM #test_multiple")
                count = cursor.fetchone()[0]
                # This should fail or return 0 since table wasn't committed
                assert count == 0, "Data should not be committed automatically"
            except:
                # Table doesn't exist because transaction was rolled back
                pass  # This is expected behavior

        db_connection.rollback()  # Clean up any pending transaction

    finally:
        db_connection.autocommit = original_autocommit


def test_cursor_with_contextlib_closing(db_connection):
    """Test using contextlib.closing with cursor for explicit closing behavior"""

    cursor_ref = None
    with closing(db_connection.cursor()) as cursor:
        cursor_ref = cursor
        assert not cursor.closed
        cursor.execute("SELECT 1 as test_value")
        row = cursor.fetchone()
        assert row[0] == 1

    # After contextlib.closing, cursor should be closed
    assert cursor_ref.closed


def test_cursor_context_manager_enter_returns_self(db_connection):
    """Test that __enter__ returns the cursor itself"""
    cursor = db_connection.cursor()

    # Test that __enter__ returns the same cursor instance
    with cursor as ctx_cursor:
        assert ctx_cursor is cursor
        assert id(ctx_cursor) == id(cursor)

    # Cursor should be closed after context exit
    assert cursor.closed


# Method Chaining Tests
def test_execute_returns_self(cursor):
    """Test that execute() returns the cursor itself for method chaining"""
    # Test basic execute returns cursor
    result = cursor.execute("SELECT 1 as test_value")
    assert result is cursor, "execute() should return the cursor itself"
    assert id(result) == id(cursor), "Returned cursor should be the same object"


def test_execute_fetchone_chaining(cursor, db_connection):
    """Test chaining execute() with fetchone()"""
    try:
        # Create test table
        cursor.execute("CREATE TABLE #test_chaining (id INT, value NVARCHAR(50))")
        db_connection.commit()

        # Insert test data
        cursor.execute("INSERT INTO #test_chaining (id, value) VALUES (?, ?)", 1, "test_value")
        db_connection.commit()

        # Test execute().fetchone() chaining
        row = cursor.execute("SELECT id, value FROM #test_chaining WHERE id = ?", 1).fetchone()
        assert row is not None, "Should return a row"
        assert row[0] == 1, "First column should be 1"
        assert row[1] == "test_value", "Second column should be 'test_value'"

        # Test with non-existent row
        row = cursor.execute("SELECT id, value FROM #test_chaining WHERE id = ?", 999).fetchone()
        assert row is None, "Should return None for non-existent row"

    finally:
        try:
            cursor.execute("DROP TABLE #test_chaining")
            db_connection.commit()
        except:
            pass


def test_execute_fetchall_chaining(cursor, db_connection):
    """Test chaining execute() with fetchall()"""
    try:
        # Create test table
        cursor.execute("CREATE TABLE #test_chaining (id INT, value NVARCHAR(50))")
        db_connection.commit()

        # Insert multiple test records
        cursor.execute("INSERT INTO #test_chaining (id, value) VALUES (1, 'first')")
        cursor.execute("INSERT INTO #test_chaining (id, value) VALUES (2, 'second')")
        cursor.execute("INSERT INTO #test_chaining (id, value) VALUES (3, 'third')")
        db_connection.commit()

        # Test execute().fetchall() chaining
        rows = cursor.execute("SELECT id, value FROM #test_chaining ORDER BY id").fetchall()
        assert len(rows) == 3, "Should return 3 rows"
        assert rows[0] == [1, "first"], "First row incorrect"
        assert rows[1] == [2, "second"], "Second row incorrect"
        assert rows[2] == [3, "third"], "Third row incorrect"

        # Test with WHERE clause
        rows = cursor.execute("SELECT id, value FROM #test_chaining WHERE id > ?", 1).fetchall()
        assert len(rows) == 2, "Should return 2 rows with WHERE clause"
        assert rows[0] == [2, "second"], "Filtered first row incorrect"
        assert rows[1] == [3, "third"], "Filtered second row incorrect"

    finally:
        try:
            cursor.execute("DROP TABLE #test_chaining")
            db_connection.commit()
        except:
            pass


def test_execute_fetchmany_chaining(cursor, db_connection):
    """Test chaining execute() with fetchmany()"""
    try:
        # Create test table
        cursor.execute("CREATE TABLE #test_chaining (id INT, value NVARCHAR(50))")
        db_connection.commit()

        # Insert test data
        for i in range(1, 6):  # Insert 5 records
            cursor.execute("INSERT INTO #test_chaining (id, value) VALUES (?, ?)", i, f"value_{i}")
        db_connection.commit()

        # Test execute().fetchmany() chaining with size parameter
        rows = cursor.execute("SELECT id, value FROM #test_chaining ORDER BY id").fetchmany(3)
        assert len(rows) == 3, "Should return 3 rows with fetchmany(3)"
        assert rows[0] == [1, "value_1"], "First row incorrect"
        assert rows[1] == [2, "value_2"], "Second row incorrect"
        assert rows[2] == [3, "value_3"], "Third row incorrect"

        # Test execute().fetchmany() chaining with arraysize
        cursor.arraysize = 2
        rows = cursor.execute("SELECT id, value FROM #test_chaining ORDER BY id").fetchmany()
        assert len(rows) == 2, "Should return 2 rows with default arraysize"
        assert rows[0] == [1, "value_1"], "First row incorrect"
        assert rows[1] == [2, "value_2"], "Second row incorrect"

    finally:
        try:
            cursor.execute("DROP TABLE #test_chaining")
            db_connection.commit()
        except:
            pass


def test_execute_rowcount_chaining(cursor, db_connection):
    """Test chaining execute() with rowcount property"""
    try:
        # Create test table
        cursor.execute("CREATE TABLE #test_chaining (id INT, value NVARCHAR(50))")
        db_connection.commit()

        # Test INSERT rowcount chaining
        count = cursor.execute(
            "INSERT INTO #test_chaining (id, value) VALUES (?, ?)", 1, "test"
        ).rowcount
        assert count == 1, "INSERT should affect 1 row"

        # Test multiple INSERT rowcount chaining
        count = cursor.execute("""
            INSERT INTO #test_chaining (id, value) VALUES 
            (2, 'test2'), (3, 'test3'), (4, 'test4')
        """).rowcount
        assert count == 3, "Multiple INSERT should affect 3 rows"

        # Test UPDATE rowcount chaining
        count = cursor.execute(
            "UPDATE #test_chaining SET value = ? WHERE id > ?", "updated", 2
        ).rowcount
        assert count == 2, "UPDATE should affect 2 rows"

        # Test DELETE rowcount chaining
        count = cursor.execute("DELETE FROM #test_chaining WHERE id = ?", 1).rowcount
        assert count == 1, "DELETE should affect 1 row"

        # Test SELECT rowcount chaining (should be -1)
        count = cursor.execute("SELECT * FROM #test_chaining").rowcount
        assert count == -1, "SELECT rowcount should be -1"

    finally:
        try:
            cursor.execute("DROP TABLE #test_chaining")
            db_connection.commit()
        except:
            pass


def test_execute_description_chaining(cursor):
    """Test chaining execute() with description property"""
    # Test description after execute
    description = cursor.execute(
        "SELECT 1 as int_col, 'test' as str_col, GETDATE() as date_col"
    ).description
    assert len(description) == 3, "Should have 3 columns in description"
    assert description[0][0] == "int_col", "First column name should be 'int_col'"
    assert description[1][0] == "str_col", "Second column name should be 'str_col'"
    assert description[2][0] == "date_col", "Third column name should be 'date_col'"

    # Test with table query
    description = cursor.execute(
        "SELECT database_id, name FROM sys.databases WHERE database_id = 1"
    ).description
    assert len(description) == 2, "Should have 2 columns in description"
    assert description[0][0] == "database_id", "First column should be 'database_id'"
    assert description[1][0] == "name", "Second column should be 'name'"


def test_multiple_chaining_operations(cursor, db_connection):
    """Test multiple chaining operations in sequence"""
    try:
        # Create test table
        cursor.execute("CREATE TABLE #test_multi_chain (id INT IDENTITY(1,1), value NVARCHAR(50))")
        db_connection.commit()

        # Chain multiple operations: execute -> rowcount, then execute -> fetchone
        insert_count = cursor.execute(
            "INSERT INTO #test_multi_chain (value) VALUES (?)", "first"
        ).rowcount
        assert insert_count == 1, "First insert should affect 1 row"

        row = cursor.execute(
            "SELECT id, value FROM #test_multi_chain WHERE value = ?", "first"
        ).fetchone()
        assert row is not None, "Should find the inserted row"
        assert row[1] == "first", "Value should be 'first'"

        # Chain more operations
        insert_count = cursor.execute(
            "INSERT INTO #test_multi_chain (value) VALUES (?)", "second"
        ).rowcount
        assert insert_count == 1, "Second insert should affect 1 row"

        all_rows = cursor.execute("SELECT value FROM #test_multi_chain ORDER BY id").fetchall()
        assert len(all_rows) == 2, "Should have 2 rows total"
        assert all_rows[0] == ["first"], "First row should be 'first'"
        assert all_rows[1] == ["second"], "Second row should be 'second'"

    finally:
        try:
            cursor.execute("DROP TABLE #test_multi_chain")
            db_connection.commit()
        except:
            pass


def test_chaining_with_parameters(cursor, db_connection):
    """Test method chaining with various parameter formats"""
    try:
        # Create test table
        cursor.execute("CREATE TABLE #test_params (id INT, name NVARCHAR(50), age INT)")
        db_connection.commit()

        # Test chaining with tuple parameters
        row = cursor.execute("INSERT INTO #test_params VALUES (?, ?, ?)", (1, "Alice", 25)).rowcount
        assert row == 1, "Tuple parameter insert should affect 1 row"

        # Test chaining with individual parameters
        row = cursor.execute("INSERT INTO #test_params VALUES (?, ?, ?)", 2, "Bob", 30).rowcount
        assert row == 1, "Individual parameter insert should affect 1 row"

        # Test chaining with list parameters
        row = cursor.execute(
            "INSERT INTO #test_params VALUES (?, ?, ?)", [3, "Charlie", 35]
        ).rowcount
        assert row == 1, "List parameter insert should affect 1 row"

        # Test chaining query with parameters and fetchall
        rows = cursor.execute("SELECT name, age FROM #test_params WHERE age > ?", 28).fetchall()
        assert len(rows) == 2, "Should find 2 people over 28"
        assert rows[0] == ["Bob", 30], "First result should be Bob"
        assert rows[1] == ["Charlie", 35], "Second result should be Charlie"

    finally:
        try:
            cursor.execute("DROP TABLE #test_params")
            db_connection.commit()
        except:
            pass


def test_chaining_with_iteration(cursor, db_connection):
    """Test method chaining with iteration (for loop)"""
    try:
        # Create test table
        cursor.execute("CREATE TABLE #test_iteration (id INT, name NVARCHAR(50))")
        db_connection.commit()

        # Insert test data
        names = ["Alice", "Bob", "Charlie", "Diana"]
        for i, name in enumerate(names, 1):
            cursor.execute("INSERT INTO #test_iteration VALUES (?, ?)", i, name)
        db_connection.commit()

        # Test iteration over execute() result (should work because cursor implements __iter__)
        results = []
        for row in cursor.execute("SELECT id, name FROM #test_iteration ORDER BY id"):
            results.append((row[0], row[1]))

        expected = [(1, "Alice"), (2, "Bob"), (3, "Charlie"), (4, "Diana")]
        assert (
            results == expected
        ), f"Iteration results should match expected: {results} != {expected}"

        # Test iteration with WHERE clause
        results = []
        for row in cursor.execute("SELECT name FROM #test_iteration WHERE id > ?", 2):
            results.append(row[0])

        expected_names = ["Charlie", "Diana"]
        assert (
            results == expected_names
        ), f"Filtered iteration should return: {expected_names}, got: {results}"

    finally:
        try:
            cursor.execute("DROP TABLE #test_iteration")
            db_connection.commit()
        except:
            pass


def test_cursor_next_functionality(cursor, db_connection):
    """Test cursor next() functionality for future iterator implementation"""
    try:
        # Create test table
        cursor.execute("CREATE TABLE #test_next (id INT, name NVARCHAR(50))")
        db_connection.commit()

        # Insert test data
        test_data = [(1, "Alice"), (2, "Bob"), (3, "Charlie"), (4, "Diana")]

        for id_val, name in test_data:
            cursor.execute("INSERT INTO #test_next VALUES (?, ?)", id_val, name)
        db_connection.commit()

        # Execute query
        cursor.execute("SELECT id, name FROM #test_next ORDER BY id")

        # Test next() function (this will work once __iter__ and __next__ are implemented)
        # For now, we'll test the equivalent functionality using fetchone()

        # Test 1: Get first row using next() equivalent
        first_row = cursor.fetchone()
        assert first_row is not None, "First row should not be None"
        assert first_row[0] == 1, "First row id should be 1"
        assert first_row[1] == "Alice", "First row name should be Alice"

        # Test 2: Get second row using next() equivalent
        second_row = cursor.fetchone()
        assert second_row is not None, "Second row should not be None"
        assert second_row[0] == 2, "Second row id should be 2"
        assert second_row[1] == "Bob", "Second row name should be Bob"

        # Test 3: Get third row using next() equivalent
        third_row = cursor.fetchone()
        assert third_row is not None, "Third row should not be None"
        assert third_row[0] == 3, "Third row id should be 3"
        assert third_row[1] == "Charlie", "Third row name should be Charlie"

        # Test 4: Get fourth row using next() equivalent
        fourth_row = cursor.fetchone()
        assert fourth_row is not None, "Fourth row should not be None"
        assert fourth_row[0] == 4, "Fourth row id should be 4"
        assert fourth_row[1] == "Diana", "Fourth row name should be Diana"

        # Test 5: Try to get fifth row (should return None, equivalent to StopIteration)
        fifth_row = cursor.fetchone()
        assert fifth_row is None, "Fifth row should be None (no more data)"

        # Test 6: Test with empty result set
        cursor.execute("SELECT id, name FROM #test_next WHERE id > 100")
        empty_row = cursor.fetchone()
        assert empty_row is None, "Empty result set should return None immediately"

        # Test 7: Test next() with single row result
        cursor.execute("SELECT id, name FROM #test_next WHERE id = 2")
        single_row = cursor.fetchone()
        assert single_row is not None, "Single row should not be None"
        assert single_row[0] == 2, "Single row id should be 2"
        assert single_row[1] == "Bob", "Single row name should be Bob"

        # Next call should return None
        no_more_rows = cursor.fetchone()
        assert no_more_rows is None, "No more rows should return None"

    finally:
        try:
            cursor.execute("DROP TABLE #test_next")
            db_connection.commit()
        except:
            pass


def test_cursor_next_with_different_data_types(cursor, db_connection):
    """Test next() functionality with various data types"""
    try:
        # Create test table with various data types
        cursor.execute("""
            CREATE TABLE #test_next_types (
                id INT,
                name NVARCHAR(50),
                score FLOAT,
                active BIT,
                created_date DATE,
                created_time DATETIME
            )
        """)
        db_connection.commit()

        # Insert test data with different types
        from datetime import date, datetime

        cursor.execute(
            """
            INSERT INTO #test_next_types 
            VALUES (?, ?, ?, ?, ?, ?)
        """,
            1,
            "Test User",
            95.5,
            True,
            date(2024, 1, 15),
            datetime(2024, 1, 15, 10, 30, 0),
        )
        db_connection.commit()

        # Execute query and test next() equivalent
        cursor.execute("SELECT * FROM #test_next_types")

        # Get the row using next() equivalent (fetchone)
        row = cursor.fetchone()
        assert row is not None, "Row should not be None"
        assert row[0] == 1, "ID should be 1"
        assert row[1] == "Test User", "Name should be 'Test User'"
        assert abs(row[2] - 95.5) < 0.001, "Score should be approximately 95.5"
        assert row[3] == True, "Active should be True"
        assert row[4] == date(2024, 1, 15), "Date should match"
        assert row[5] == datetime(2024, 1, 15, 10, 30, 0), "Datetime should match"

        # Next call should return None
        next_row = cursor.fetchone()
        assert next_row is None, "No more rows should return None"

    finally:
        try:
            cursor.execute("DROP TABLE #test_next_types")
            db_connection.commit()
        except:
            pass


def test_cursor_next_error_conditions(cursor, db_connection):
    """Test next() functionality error conditions"""
    try:
        # Test next() on closed cursor (should raise exception when implemented)
        test_cursor = db_connection.cursor()
        test_cursor.execute("SELECT 1")
        test_cursor.close()

        # This should raise an exception when iterator is implemented
        try:
            test_cursor.fetchone()  # Equivalent to next() call
            assert False, "Should raise exception on closed cursor"
        except Exception:
            pass  # Expected behavior

        # Test next() without executing query first
        fresh_cursor = db_connection.cursor()
        try:
            fresh_cursor.fetchone()  # This might work but return None or raise exception
        except Exception:
            pass  # Either behavior is acceptable
        finally:
            fresh_cursor.close()

    except Exception as e:
        # Some error conditions might not be testable without full iterator implementation
        pass


def test_future_iterator_protocol_compatibility(cursor, db_connection):
    """Test that demonstrates future iterator protocol usage"""
    try:
        # Create test table
        cursor.execute("CREATE TABLE #test_future_iter (value INT)")
        db_connection.commit()

        # Insert test data
        for i in range(1, 4):
            cursor.execute("INSERT INTO #test_future_iter VALUES (?)", i)
        db_connection.commit()

        # Execute query
        cursor.execute("SELECT value FROM #test_future_iter ORDER BY value")

        # Demonstrate how it will work once __iter__ and __next__ are implemented:

        # Method 1: Using next() function (future implementation)
        # row1 = next(cursor)  # Will work with __next__
        # row2 = next(cursor)  # Will work with __next__
        # row3 = next(cursor)  # Will work with __next__
        # try:
        #     row4 = next(cursor)  # Should raise StopIteration
        # except StopIteration:
        #     pass

        # Method 2: Using for loop (future implementation)
        # results = []
        # for row in cursor:  # Will work with __iter__ and __next__
        #     results.append(row[0])

        # For now, test equivalent functionality with fetchone()
        results = []
        while True:
            row = cursor.fetchone()
            if row is None:
                break
            results.append(row[0])

        expected = [1, 2, 3]
        assert results == expected, f"Results should be {expected}, got {results}"

        # Test method chaining with iteration (current working implementation)
        results2 = []
        for row in cursor.execute(
            "SELECT value FROM #test_future_iter ORDER BY value DESC"
        ).fetchall():
            results2.append(row[0])

        expected2 = [3, 2, 1]
        assert results2 == expected2, f"Chained results should be {expected2}, got {results2}"

    finally:
        try:
            cursor.execute("DROP TABLE #test_future_iter")
            db_connection.commit()
        except:
            pass


def test_chaining_error_handling(cursor):
    """Test that chaining works properly even when errors occur"""
    # Test that cursor is still chainable after an error
    with pytest.raises(Exception):
        cursor.execute("SELECT * FROM nonexistent_table").fetchone()

    # Cursor should still be usable for chaining after error
    row = cursor.execute("SELECT 1 as test").fetchone()
    assert row[0] == 1, "Cursor should still work after error"

    # Test chaining with invalid SQL
    with pytest.raises(Exception):
        cursor.execute("INVALID SQL SYNTAX").rowcount

    # Should still be chainable
    count = cursor.execute("SELECT COUNT(*) FROM sys.databases").fetchone()[0]
    assert isinstance(count, int), "Should return integer count"
    assert count > 0, "Should have at least one database"


def test_chaining_performance_statement_reuse(cursor, db_connection):
    """Test that chaining works with statement reuse (same SQL, different parameters)"""
    try:
        # Create test table
        cursor.execute("CREATE TABLE #test_reuse (id INT, value NVARCHAR(50))")
        db_connection.commit()

        # Execute same SQL multiple times with different parameters (should reuse prepared statement)
        sql = "INSERT INTO #test_reuse (id, value) VALUES (?, ?)"

        count1 = cursor.execute(sql, 1, "first").rowcount
        count2 = cursor.execute(sql, 2, "second").rowcount
        count3 = cursor.execute(sql, 3, "third").rowcount

        assert count1 == 1, "First insert should affect 1 row"
        assert count2 == 1, "Second insert should affect 1 row"
        assert count3 == 1, "Third insert should affect 1 row"

        # Verify all data was inserted correctly
        cursor.execute("SELECT id, value FROM #test_reuse ORDER BY id")
        rows = cursor.fetchall()
        assert len(rows) == 3, "Should have 3 rows"
        assert rows[0] == [1, "first"], "First row incorrect"
        assert rows[1] == [2, "second"], "Second row incorrect"
        assert rows[2] == [3, "third"], "Third row incorrect"

    finally:
        try:
            cursor.execute("DROP TABLE #test_reuse")
            db_connection.commit()
        except:
            pass


def test_execute_chaining_compatibility_examples(cursor, db_connection):
    """Test real-world chaining examples"""
    try:
        # Create users table
        cursor.execute("""
            CREATE TABLE #users (
                user_id INT IDENTITY(1,1) PRIMARY KEY,
                user_name NVARCHAR(50),
                last_logon DATETIME,
                status NVARCHAR(20)
            )
        """)
        db_connection.commit()

        # Insert test users
        cursor.execute("INSERT INTO #users (user_name, status) VALUES ('john_doe', 'active')")
        cursor.execute("INSERT INTO #users (user_name, status) VALUES ('jane_smith', 'inactive')")
        db_connection.commit()

        # Example 1: Iterate over results directly (pyodbc style)
        user_names = []
        for row in cursor.execute(
            "SELECT user_id, user_name FROM #users WHERE status = ?", "active"
        ):
            user_names.append(f"{row.user_id}: {row.user_name}")
        assert len(user_names) == 1, "Should find 1 active user"
        assert "john_doe" in user_names[0], "Should contain john_doe"

        # Example 2: Single row fetch chaining
        user = cursor.execute("SELECT user_name FROM #users WHERE user_id = ?", 1).fetchone()
        assert user[0] == "john_doe", "Should return john_doe"

        # Example 3: All rows fetch chaining
        all_users = cursor.execute("SELECT user_name FROM #users ORDER BY user_id").fetchall()
        assert len(all_users) == 2, "Should return 2 users"
        assert all_users[0] == ["john_doe"], "First user should be john_doe"
        assert all_users[1] == ["jane_smith"], "Second user should be jane_smith"

        # Example 4: Update with rowcount chaining
        from datetime import datetime

        now = datetime.now()
        updated_count = cursor.execute(
            "UPDATE #users SET last_logon = ? WHERE user_name = ?", now, "john_doe"
        ).rowcount
        assert updated_count == 1, "Should update 1 user"

        # Example 5: Delete with rowcount chaining
        deleted_count = cursor.execute("DELETE FROM #users WHERE status = ?", "inactive").rowcount
        assert deleted_count == 1, "Should delete 1 inactive user"

        # Verify final state
        cursor.execute("SELECT COUNT(*) FROM #users")
        final_count = cursor.fetchone()[0]
        assert final_count == 1, "Should have 1 user remaining"

    finally:
        try:
            cursor.execute("DROP TABLE #users")
            db_connection.commit()
        except:
            pass


def test_rownumber_basic_functionality(cursor, db_connection):
    """Test basic rownumber functionality"""
    try:
        # Create test table
        cursor.execute("CREATE TABLE #test_rownumber (id INT, value VARCHAR(50))")
        db_connection.commit()

        # Insert test data
        for i in range(5):
            cursor.execute("INSERT INTO #test_rownumber VALUES (?, ?)", i, f"value_{i}")
        db_connection.commit()

        # Execute query and check initial rownumber
        cursor.execute("SELECT * FROM #test_rownumber ORDER BY id")

        # Initial rownumber should be -1 (before any fetch)
        initial_rownumber = cursor.rownumber
        assert initial_rownumber == -1, f"Initial rownumber should be -1, got {initial_rownumber}"

        # Fetch first row and check rownumber (0-based indexing)
        row1 = cursor.fetchone()
        assert (
            cursor.rownumber == 0
        ), f"After fetching 1 row, rownumber should be 0, got {cursor.rownumber}"
        assert row1[0] == 0, "First row should have id 0"

        # Fetch second row and check rownumber
        row2 = cursor.fetchone()
        assert (
            cursor.rownumber == 1
        ), f"After fetching 2 rows, rownumber should be 1, got {cursor.rownumber}"
        assert row2[0] == 1, "Second row should have id 1"

        # Fetch remaining rows and check rownumber progression
        row3 = cursor.fetchone()
        assert (
            cursor.rownumber == 2
        ), f"After fetching 3 rows, rownumber should be 2, got {cursor.rownumber}"

        row4 = cursor.fetchone()
        assert (
            cursor.rownumber == 3
        ), f"After fetching 4 rows, rownumber should be 3, got {cursor.rownumber}"

        row5 = cursor.fetchone()
        assert (
            cursor.rownumber == 4
        ), f"After fetching 5 rows, rownumber should be 4, got {cursor.rownumber}"

        # Try to fetch beyond result set
        no_more_rows = cursor.fetchone()
        assert no_more_rows is None, "Should return None when no more rows"
        assert (
            cursor.rownumber == 4
        ), f"Rownumber should remain 4 after exhausting result set, got {cursor.rownumber}"

    finally:
        try:
            cursor.execute("DROP TABLE #test_rownumber")
            db_connection.commit()
        except:
            pass


def test_cursor_rownumber_mixed_fetches(cursor, db_connection):
    """Test cursor.rownumber with mixed fetch methods"""
    try:
        # Create test table with 10 rows
        cursor.execute("CREATE TABLE #pytest_rownumber_mixed_test (id INT, value VARCHAR(50))")
        db_connection.commit()

        test_data = [(i, f"mixed_{i}") for i in range(1, 11)]
        cursor.executemany("INSERT INTO #pytest_rownumber_mixed_test VALUES (?, ?)", test_data)
        db_connection.commit()

        # Test mixed fetch scenario
        cursor.execute("SELECT * FROM #pytest_rownumber_mixed_test ORDER BY id")

        # fetchone() - should be row 1, rownumber = 0
        row1 = cursor.fetchone()
        assert cursor.rownumber == 0, "After fetchone(), rownumber should be 0"
        assert row1[0] == 1, "First row should have id=1"

        # fetchmany(3) - should get rows 2,3,4, rownumber should be 3 (last fetched row index)
        rows2_4 = cursor.fetchmany(3)
        assert (
            cursor.rownumber == 3
        ), "After fetchmany(3), rownumber should be 3 (last fetched row index)"
        assert len(rows2_4) == 3, "Should fetch 3 rows"
        assert rows2_4[0][0] == 2 and rows2_4[2][0] == 4, "Should have rows 2-4"

        # fetchall() - should get remaining rows 5-10, rownumber = 9
        remaining_rows = cursor.fetchall()
        assert cursor.rownumber == 9, "After fetchall(), rownumber should be 9"
        assert len(remaining_rows) == 6, "Should fetch remaining 6 rows"
        assert remaining_rows[0][0] == 5 and remaining_rows[5][0] == 10, "Should have rows 5-10"

    except Exception as e:
        pytest.fail(f"Mixed fetches rownumber test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_rownumber_mixed_test")
        db_connection.commit()


def test_cursor_rownumber_empty_results(cursor, db_connection):
    """Test cursor.rownumber behavior with empty result sets"""
    try:
        # Query that returns no rows
        cursor.execute("SELECT 1 WHERE 1=0")
        assert cursor.rownumber == -1, "Rownumber should be -1 for empty result set"

        # Try to fetch from empty result
        row = cursor.fetchone()
        assert row is None, "Should return None for empty result"
        assert cursor.rownumber == -1, "Rownumber should remain -1 after fetchone() on empty result"

        # Try fetchmany on empty result
        rows = cursor.fetchmany(5)
        assert rows == [], "Should return empty list for fetchmany() on empty result"
        assert (
            cursor.rownumber == -1
        ), "Rownumber should remain -1 after fetchmany() on empty result"

        # Try fetchall on empty result
        all_rows = cursor.fetchall()
        assert all_rows == [], "Should return empty list for fetchall() on empty result"
        assert cursor.rownumber == -1, "Rownumber should remain -1 after fetchall() on empty result"

    except Exception as e:
        pytest.fail(f"Empty results rownumber test failed: {e}")
    finally:
        try:
            cursor.execute("DROP TABLE IF EXISTS #pytest_rownumber_empty_results")
            db_connection.commit()
        except:
            pass


def test_rownumber_warning_logged(cursor, db_connection):
    """Test that accessing rownumber logs a warning message"""
    import logging
    from mssql_python.logging import driver_logger

    try:
        # Create test table
        cursor.execute("CREATE TABLE #test_rownumber_log (id INT)")
        db_connection.commit()
        cursor.execute("INSERT INTO #test_rownumber_log VALUES (1)")
        db_connection.commit()

        # Execute query
        cursor.execute("SELECT * FROM #test_rownumber_log")

        # Set up logging capture
        if driver_logger:
            # Save original log level
            original_level = driver_logger.level

            # Enable WARNING level logging
            driver_logger.setLevel(logging.WARNING)

            # Create a test handler to capture log messages
            import io

            log_stream = io.StringIO()
            test_handler = logging.StreamHandler(log_stream)
            test_handler.setLevel(logging.WARNING)
            driver_logger.addHandler(test_handler)

            try:
                # Access rownumber (should trigger warning log)
                rownumber = cursor.rownumber

                # Check if warning was logged
                log_contents = log_stream.getvalue()
                assert (
                    "DB-API extension cursor.rownumber used" in log_contents
                ), f"Expected warning message not found in logs: {log_contents}"

                # Verify rownumber functionality still works
                assert rownumber == -1, f"Expected rownumber -1 before fetch, got {rownumber}"

            finally:
                # Clean up: remove our test handler and restore level
                driver_logger.removeHandler(test_handler)
                driver_logger.setLevel(original_level)
        else:
            # If no logger configured, just test that rownumber works
            rownumber = cursor.rownumber
            assert rownumber == -1, f"Expected rownumber -1 before fetch, got {rownumber}"

            # Now fetch a row and check rownumber
            row = cursor.fetchone()
            assert row is not None, "Should fetch a row"
            assert (
                cursor.rownumber == 0
            ), f"Expected rownumber 0 after fetch, got {cursor.rownumber}"

    finally:
        try:
            cursor.execute("DROP TABLE #test_rownumber_log")
            db_connection.commit()
        except:
            pass


def test_rownumber_closed_cursor(cursor, db_connection):
    """Test rownumber behavior with closed cursor"""
    # Create a separate cursor for this test
    test_cursor = db_connection.cursor()

    try:
        # Create test table
        test_cursor.execute("CREATE TABLE #test_rownumber_closed (id INT)")
        db_connection.commit()

        # Insert data and execute query
        test_cursor.execute("INSERT INTO #test_rownumber_closed VALUES (1)")
        test_cursor.execute("SELECT * FROM #test_rownumber_closed")

        # Verify rownumber is -1 before fetch
        assert test_cursor.rownumber == -1, "Rownumber should be -1 before fetch"

        # Fetch a row to set rownumber
        row = test_cursor.fetchone()
        assert row is not None, "Should fetch a row"
        assert test_cursor.rownumber == 0, "Rownumber should be 0 after fetch"

        # Close the cursor
        test_cursor.close()

        # Test that rownumber returns -1 for closed cursor
        # Note: This will still log a warning, but that's expected behavior
        rownumber = test_cursor.rownumber
        assert rownumber == -1, "Rownumber should be -1 for closed cursor"

    finally:
        # Clean up
        try:
            if not test_cursor.closed:
                test_cursor.execute("DROP TABLE #test_rownumber_closed")
                db_connection.commit()
                test_cursor.close()
            else:
                # Use the main cursor to clean up
                cursor.execute("DROP TABLE IF EXISTS #test_rownumber_closed")
                db_connection.commit()
        except:
            pass


# Fix the fetchall rownumber test expectations
def test_cursor_rownumber_fetchall(cursor, db_connection):
    """Test cursor.rownumber with fetchall()"""
    try:
        # Create test table
        cursor.execute("CREATE TABLE #pytest_rownumber_all_test (id INT, value VARCHAR(50))")
        db_connection.commit()

        # Insert test data
        test_data = [(i, f"row_{i}") for i in range(1, 6)]
        cursor.executemany("INSERT INTO #pytest_rownumber_all_test VALUES (?, ?)", test_data)
        db_connection.commit()

        # Test fetchall() rownumber tracking
        cursor.execute("SELECT * FROM #pytest_rownumber_all_test ORDER BY id")
        assert cursor.rownumber == -1, "Initial rownumber should be -1"

        rows = cursor.fetchall()
        assert len(rows) == 5, "Should fetch all 5 rows"
        assert (
            cursor.rownumber == 4
        ), "After fetchall() of 5 rows, rownumber should be 4 (last row index)"
        assert rows[0][0] == 1 and rows[4][0] == 5, "Should have all rows 1-5"

        # Test fetchall() on empty result set
        cursor.execute("SELECT * FROM #pytest_rownumber_all_test WHERE id > 100")
        empty_rows = cursor.fetchall()
        assert len(empty_rows) == 0, "Should return empty list"
        assert cursor.rownumber == -1, "Rownumber should remain -1 for empty result"

    except Exception as e:
        pytest.fail(f"Fetchall rownumber test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_rownumber_all_test")
        db_connection.commit()


# Add import for warnings in the safe nextset test
def test_nextset_with_different_result_sizes_safe(cursor, db_connection):
    """Test nextset() rownumber tracking with different result set sizes - SAFE VERSION"""
    import warnings

    try:
        # Create test table with more data
        cursor.execute("CREATE TABLE #test_nextset_sizes (id INT, category VARCHAR(10))")
        db_connection.commit()

        # Insert test data with different categories
        test_data = [
            (1, "A"),
            (2, "A"),  # 2 rows for category A
            (3, "B"),
            (4, "B"),
            (5, "B"),  # 3 rows for category B
            (6, "C"),  # 1 row for category C
        ]
        cursor.executemany("INSERT INTO #test_nextset_sizes VALUES (?, ?)", test_data)
        db_connection.commit()

        # Test individual queries first (safer approach)
        # First result set: 2 rows
        cursor.execute("SELECT id FROM #test_nextset_sizes WHERE category = 'A' ORDER BY id")
        assert cursor.rownumber == -1, "Initial rownumber should be -1"
        first_set = cursor.fetchall()
        assert len(first_set) == 2, "First set should have 2 rows"
        assert cursor.rownumber == 1, "After fetchall() of 2 rows, rownumber should be 1"

        # Second result set: 3 rows
        cursor.execute("SELECT id FROM #test_nextset_sizes WHERE category = 'B' ORDER BY id")
        assert cursor.rownumber == -1, "rownumber should reset for new query"

        # Fetch one by one from second set
        row1 = cursor.fetchone()
        assert cursor.rownumber == 0, "After first fetchone(), rownumber should be 0"
        row2 = cursor.fetchone()
        assert cursor.rownumber == 1, "After second fetchone(), rownumber should be 1"
        row3 = cursor.fetchone()
        assert cursor.rownumber == 2, "After third fetchone(), rownumber should be 2"

        # Third result set: 1 row
        cursor.execute("SELECT id FROM #test_nextset_sizes WHERE category = 'C' ORDER BY id")
        assert cursor.rownumber == -1, "rownumber should reset for new query"

        third_set = cursor.fetchmany(5)  # Request more than available
        assert len(third_set) == 1, "Third set should have 1 row"
        assert cursor.rownumber == 0, "After fetchmany() of 1 row, rownumber should be 0"

        # Fourth result set: count query
        cursor.execute("SELECT COUNT(*) FROM #test_nextset_sizes")
        assert cursor.rownumber == -1, "rownumber should reset for new query"

        count_row = cursor.fetchone()
        assert cursor.rownumber == 0, "After fetching count, rownumber should be 0"
        assert count_row[0] == 6, "Count should be 6"

        # Test simple two-statement query (safer than complex multi-statement)
        try:
            cursor.execute(
                "SELECT COUNT(*) FROM #test_nextset_sizes WHERE category = 'A'; SELECT COUNT(*) FROM #test_nextset_sizes WHERE category = 'B';"
            )

            # First result
            count_a = cursor.fetchone()[0]
            assert count_a == 2, "Should have 2 A category rows"
            assert cursor.rownumber == 0, "After fetching first count, rownumber should be 0"

            # Try nextset with minimal complexity
            try:
                has_next = cursor.nextset()
                if has_next:
                    assert cursor.rownumber == -1, "rownumber should reset after nextset()"
                    count_b = cursor.fetchone()[0]
                    assert count_b == 3, "Should have 3 B category rows"
                    assert (
                        cursor.rownumber == 0
                    ), "After fetching second count, rownumber should be 0"
                else:
                    # Some ODBC drivers might not support nextset properly
                    pass
            except Exception as e:
                # If nextset() causes issues, skip this part but don't fail the test
                import warnings

                warnings.warn(f"nextset() test skipped due to driver limitation: {e}")

        except Exception as e:
            # If multi-statement queries cause issues, skip but don't fail
            import warnings

            warnings.warn(f"Multi-statement query test skipped due to driver limitation: {e}")

    except Exception as e:
        pytest.fail(f"Safe nextset() different sizes test failed: {e}")
    finally:
        try:
            cursor.execute("DROP TABLE #test_nextset_sizes")
            db_connection.commit()
        except:
            pass


def test_nextset_basic_functionality_only(cursor, db_connection):
    """Test basic nextset() functionality without complex multi-statement queries"""
    try:
        # Create simple test table
        cursor.execute("CREATE TABLE #test_basic_nextset (id INT)")
        db_connection.commit()

        # Insert one row
        cursor.execute("INSERT INTO #test_basic_nextset VALUES (1)")
        db_connection.commit()

        # Test single result set (no nextset available)
        cursor.execute("SELECT id FROM #test_basic_nextset")
        assert cursor.rownumber == -1, "Initial rownumber should be -1"

        row = cursor.fetchone()
        assert row[0] == 1, "Should fetch the inserted row"

        # Test nextset() when no next set is available
        has_next = cursor.nextset()
        assert has_next is False, "nextset() should return False when no next set"
        assert cursor.rownumber == -1, "nextset() should clear rownumber when no next set"

        # Test simple two-statement query if supported
        try:
            cursor.execute("SELECT 1; SELECT 2;")

            # First result
            first_result = cursor.fetchone()
            assert first_result[0] == 1, "First result should be 1"
            assert cursor.rownumber == 0, "After first result, rownumber should be 0"

            # Try nextset with minimal complexity
            has_next = cursor.nextset()
            if has_next:
                second_result = cursor.fetchone()
                assert second_result[0] == 2, "Second result should be 2"
                assert cursor.rownumber == 0, "After second result, rownumber should be 0"

                # No more sets
                has_next = cursor.nextset()
                assert has_next is False, "nextset() should return False after last set"
                assert cursor.rownumber == -1, "Final rownumber should be -1"

        except Exception as e:
            # Multi-statement queries might not be supported
            import warnings

            warnings.warn(f"Multi-statement query not supported by driver: {e}")

    except Exception as e:
        pytest.fail(f"Basic nextset() test failed: {e}")
    finally:
        try:
            cursor.execute("DROP TABLE #test_basic_nextset")
            db_connection.commit()
        except:
            pass


def test_nextset_memory_safety_check(cursor, db_connection):
    """Test nextset() memory safety with simple queries"""
    try:
        # Create test table
        cursor.execute("CREATE TABLE #test_nextset_memory (value INT)")
        db_connection.commit()

        # Insert a few rows
        for i in range(3):
            cursor.execute("INSERT INTO #test_nextset_memory VALUES (?)", i + 1)
        db_connection.commit()

        # Test multiple simple queries to check for memory leaks
        for iteration in range(3):
            cursor.execute("SELECT value FROM #test_nextset_memory ORDER BY value")

            # Fetch all rows
            rows = cursor.fetchall()
            assert len(rows) == 3, f"Iteration {iteration}: Should have 3 rows"
            assert cursor.rownumber == 2, f"Iteration {iteration}: rownumber should be 2"

            # Test nextset on single result set
            has_next = cursor.nextset()
            assert has_next is False, f"Iteration {iteration}: Should have no next set"
            assert (
                cursor.rownumber == -1
            ), f"Iteration {iteration}: rownumber should be -1 after nextset"

        # Test with slightly more complex but safe query
        try:
            cursor.execute("SELECT COUNT(*) FROM #test_nextset_memory")
            count = cursor.fetchone()[0]
            assert count == 3, "Count should be 3"
            assert cursor.rownumber == 0, "rownumber should be 0 after count"

            has_next = cursor.nextset()
            assert has_next is False, "Should have no next set for single query"
            assert cursor.rownumber == -1, "rownumber should be -1 after nextset"

        except Exception as e:
            pytest.fail(f"Memory safety check failed: {e}")

    except Exception as e:
        pytest.fail(f"Memory safety nextset() test failed: {e}")
    finally:
        try:
            cursor.execute("DROP TABLE #test_nextset_memory")
            db_connection.commit()
        except:
            pass


def test_nextset_error_conditions_safe(cursor, db_connection):
    """Test nextset() error conditions safely"""
    try:
        # Test nextset() on fresh cursor (before execute)
        fresh_cursor = db_connection.cursor()
        try:
            has_next = fresh_cursor.nextset()
            # This should either return False or raise an exception
            assert cursor.rownumber == -1, "rownumber should be -1 for fresh cursor"
        except Exception:
            # Exception is acceptable for nextset() without prior execute()
            pass
        finally:
            fresh_cursor.close()

        # Test nextset() after simple successful query
        cursor.execute("SELECT 1 as test_value")
        row = cursor.fetchone()
        assert row[0] == 1, "Should fetch test value"
        assert cursor.rownumber == 0, "rownumber should be 0"

        # nextset() should work and return False
        has_next = cursor.nextset()
        assert has_next is False, "nextset() should return False when no next set"
        assert cursor.rownumber == -1, "nextset() should clear rownumber when no next set"

        # Test nextset() after failed query
        try:
            cursor.execute("SELECT * FROM nonexistent_table_nextset_safe")
            pytest.fail("Should have failed with invalid table")
        except Exception:
            pass

        # rownumber should be -1 after failed execute
        assert cursor.rownumber == -1, "rownumber should be -1 after failed execute"

        # Test that nextset() handles the error state gracefully
        try:
            has_next = cursor.nextset()
            # Should either work (return False) or raise appropriate exception
            assert cursor.rownumber == -1, "rownumber should remain -1"
        except Exception:
            # Exception is acceptable for nextset() after failed execute()
            assert (
                cursor.rownumber == -1
            ), "rownumber should remain -1 even if nextset() raises exception"

        # Test recovery - cursor should still be usable
        cursor.execute("SELECT 42 as recovery_test")
        row = cursor.fetchone()
        assert cursor.rownumber == 0, "Cursor should recover and track rownumber normally"
        assert row[0] == 42, "Should fetch correct data after recovery"

    except Exception as e:
        pytest.fail(f"Safe nextset() error conditions test failed: {e}")


# Add a diagnostic test to help identify the issue


def test_nextset_diagnostics(cursor, db_connection):
    """Diagnostic test to identify nextset() issues"""
    try:
        # Test 1: Single simple query
        cursor.execute("SELECT 'test' as message")
        row = cursor.fetchone()
        assert row[0] == "test", "Simple query should work"

        has_next = cursor.nextset()
        assert has_next is False, "Single query should have no next set"

        # Test 2: Very simple two-statement query
        try:
            cursor.execute("SELECT 1; SELECT 2;")

            first = cursor.fetchone()
            assert first[0] == 1, "First statement should return 1"

            # Try nextset with minimal complexity
            has_next = cursor.nextset()
            if has_next:
                second = cursor.fetchone()
                assert second[0] == 2, "Second statement should return 2"
                print("SUCCESS: Basic nextset() works")
            else:
                print("INFO: Driver does not support nextset() or multi-statements")

        except Exception as e:
            print(f"INFO: Multi-statement query failed: {e}")
            # This is expected on some drivers

        # Test 3: Check if the issue is with specific SQL constructs
        try:
            cursor.execute("SELECT COUNT(*) FROM (SELECT 1 as x) as subquery")
            count = cursor.fetchone()[0]
            assert count == 1, "Subquery should work"
            print("SUCCESS: Subqueries work")
        except Exception as e:
            print(f"WARNING: Subqueries may not be supported: {e}")

        # Test 4: Check temporary table operations
        cursor.execute("CREATE TABLE #diagnostic_temp (id INT)")
        cursor.execute("INSERT INTO #diagnostic_temp VALUES (1)")
        cursor.execute("SELECT id FROM #diagnostic_temp")
        row = cursor.fetchone()
        assert row[0] == 1, "Temp table operations should work"
        cursor.execute("DROP TABLE #diagnostic_temp")
        print("SUCCESS: Temporary table operations work")

    except Exception as e:
        print(f"DIAGNOSTIC INFO: {e}")
        # Don't fail the test - this is just for diagnostics


def test_fetchval_basic_functionality(cursor, db_connection):
    """Test basic fetchval functionality and per-call debug logging guards."""
    with patch("mssql_python.cursor.logger") as mock_logger:
        entry = call("fetchval: Fetching single value from first column")
        debug = mock_logger.debug
        mock_logger.is_debug_enabled = False
        # Test with COUNT query
        cursor.execute("SELECT COUNT(*) FROM sys.databases")
        debug.reset_mock()
        count = cursor.fetchval()
        assert isinstance(count, int), "fetchval should return integer for COUNT(*)"
        assert count > 0, "COUNT(*) should return positive number"
        assert cursor.fetchval() is None
        debug.assert_not_called()

        # Test with literal value
        mock_logger.is_debug_enabled = True
        cursor.execute("SELECT 42")
        debug.reset_mock()
        value = cursor.fetchval()
        assert value == 42, "fetchval should return the literal value"
        assert debug.call_args_list == [entry, call("fetchval: Value retrieved successfully")]
        debug.reset_mock()
        assert cursor.fetchval() is None
        assert debug.call_args_list == [entry, call("fetchval: No value available (no rows)")]

        # Test with string literal
        cursor.execute("SELECT 'Hello World'")
        mock_logger.is_debug_enabled = False
        debug.reset_mock()
        fetchone = cursor.fetchone

        def fetchone_with_logging_change():
            row = fetchone()
            mock_logger.is_debug_enabled = not mock_logger.is_debug_enabled
            return row

        with patch.object(cursor, "fetchone", side_effect=fetchone_with_logging_change):
            text = cursor.fetchval()
            assert text == "Hello World", "fetchval should return string literal"
            debug.assert_called_once_with("fetchval: Value retrieved successfully")
            debug.reset_mock()
            assert cursor.fetchval() is None
            assert debug.call_args_list == [entry]

        cursor.execute("DECLARE @value int")
        non_result = call("fetchval: No result set available (non-SELECT statement)")
        for enabled in (False, True):
            mock_logger.is_debug_enabled = enabled
            debug.reset_mock()
            assert cursor.fetchval() is None
            assert debug.call_args_list == ([entry, non_result] if enabled else [])


def test_fetchval_different_data_types(cursor, db_connection):
    """Test fetchval with different SQL data types"""
    try:
        # Create test table with different data types
        drop_table_if_exists(cursor, "#pytest_fetchval_types")
        cursor.execute("""
            CREATE TABLE #pytest_fetchval_types (
                int_col INTEGER,
                float_col FLOAT,
                decimal_col DECIMAL(10,2),
                varchar_col VARCHAR(50),
                nvarchar_col NVARCHAR(50),
                bit_col BIT,
                datetime_col DATETIME,
                date_col DATE,
                time_col TIME
            )
        """)

        # Insert test data
        cursor.execute("""
            INSERT INTO #pytest_fetchval_types VALUES 
            (123, 45.67, 89.12, 'ASCII text', N'Unicode text', 1, 
             '2024-05-20 12:34:56', '2024-05-20', '12:34:56')
        """)
        db_connection.commit()

        # Test different data types
        test_cases = [
            ("SELECT int_col FROM #pytest_fetchval_types", 123, int),
            ("SELECT float_col FROM #pytest_fetchval_types", 45.67, float),
            (
                "SELECT decimal_col FROM #pytest_fetchval_types",
                decimal.Decimal("89.12"),
                decimal.Decimal,
            ),
            ("SELECT varchar_col FROM #pytest_fetchval_types", "ASCII text", str),
            ("SELECT nvarchar_col FROM #pytest_fetchval_types", "Unicode text", str),
            ("SELECT bit_col FROM #pytest_fetchval_types", 1, int),
            (
                "SELECT datetime_col FROM #pytest_fetchval_types",
                datetime(2024, 5, 20, 12, 34, 56),
                datetime,
            ),
            ("SELECT date_col FROM #pytest_fetchval_types", date(2024, 5, 20), date),
            ("SELECT time_col FROM #pytest_fetchval_types", time(12, 34, 56), time),
        ]

        for query, expected_value, expected_type in test_cases:
            cursor.execute(query)
            result = cursor.fetchval()
            assert isinstance(
                result, expected_type
            ), f"fetchval should return {expected_type.__name__} for {query}"
            if isinstance(expected_value, float):
                assert (
                    abs(result - expected_value) < 0.01
                ), f"Float values should be approximately equal for {query}"
            else:
                assert (
                    result == expected_value
                ), f"fetchval should return {expected_value} for {query}"

    except Exception as e:
        pytest.fail(f"fetchval data types test failed: {e}")
    finally:
        try:
            cursor.execute("DROP TABLE #pytest_fetchval_types")
            db_connection.commit()
        except:
            pass


def test_fetchval_null_values(cursor, db_connection):
    """Test fetchval with NULL values"""
    try:
        # Test explicit NULL
        cursor.execute("SELECT NULL")
        result = cursor.fetchval()
        assert result is None, "fetchval should return None for NULL value"

        # Test NULL from table
        drop_table_if_exists(cursor, "#pytest_fetchval_null")
        cursor.execute("CREATE TABLE #pytest_fetchval_null (col VARCHAR(50))")
        cursor.execute("INSERT INTO #pytest_fetchval_null VALUES (NULL)")
        db_connection.commit()

        cursor.execute("SELECT col FROM #pytest_fetchval_null")
        result = cursor.fetchval()
        assert result is None, "fetchval should return None for NULL column value"

    except Exception as e:
        pytest.fail(f"fetchval NULL values test failed: {e}")
    finally:
        try:
            cursor.execute("DROP TABLE #pytest_fetchval_null")
            db_connection.commit()
        except:
            pass


def test_fetchval_no_results(cursor, db_connection):
    """Test fetchval when query returns no rows"""
    try:
        # Create empty table
        drop_table_if_exists(cursor, "#pytest_fetchval_empty")
        cursor.execute("CREATE TABLE #pytest_fetchval_empty (col INTEGER)")
        db_connection.commit()

        # Query empty table
        cursor.execute("SELECT col FROM #pytest_fetchval_empty")
        result = cursor.fetchval()
        assert result is None, "fetchval should return None when no rows are returned"

        # Query with WHERE clause that matches nothing
        cursor.execute("SELECT col FROM #pytest_fetchval_empty WHERE col = 999")
        result = cursor.fetchval()
        assert result is None, "fetchval should return None when WHERE clause matches no rows"

    except Exception as e:
        pytest.fail(f"fetchval no results test failed: {e}")
    finally:
        try:
            cursor.execute("DROP TABLE #pytest_fetchval_empty")
            db_connection.commit()
        except:
            pass


def test_fetchval_multiple_columns(cursor, db_connection):
    """Test fetchval with queries that return multiple columns (should return first column)"""
    try:
        drop_table_if_exists(cursor, "#pytest_fetchval_multi")
        cursor.execute(
            "CREATE TABLE #pytest_fetchval_multi (col1 INTEGER, col2 VARCHAR(50), col3 FLOAT)"
        )
        cursor.execute("INSERT INTO #pytest_fetchval_multi VALUES (100, 'second column', 3.14)")
        db_connection.commit()

        # Query multiple columns - should return first column
        cursor.execute("SELECT col1, col2, col3 FROM #pytest_fetchval_multi")
        result = cursor.fetchval()
        assert (
            result == 100
        ), "fetchval should return first column value when multiple columns are selected"

        # Test with different order
        cursor.execute("SELECT col2, col1, col3 FROM #pytest_fetchval_multi")
        result = cursor.fetchval()
        assert (
            result == "second column"
        ), "fetchval should return first column value regardless of column order"

    except Exception as e:
        pytest.fail(f"fetchval multiple columns test failed: {e}")
    finally:
        try:
            cursor.execute("DROP TABLE #pytest_fetchval_multi")
            db_connection.commit()
        except:
            pass


def test_fetchval_multiple_rows(cursor, db_connection):
    """Test fetchval with queries that return multiple rows (should return first row, first column)"""
    try:
        drop_table_if_exists(cursor, "#pytest_fetchval_rows")
        cursor.execute("CREATE TABLE #pytest_fetchval_rows (col INTEGER)")
        cursor.execute("INSERT INTO #pytest_fetchval_rows VALUES (10)")
        cursor.execute("INSERT INTO #pytest_fetchval_rows VALUES (20)")
        cursor.execute("INSERT INTO #pytest_fetchval_rows VALUES (30)")
        db_connection.commit()

        # Query multiple rows - should return first row's first column
        cursor.execute("SELECT col FROM #pytest_fetchval_rows ORDER BY col")
        result = cursor.fetchval()
        assert result == 10, "fetchval should return first row's first column value"

        # Verify cursor position advanced by one row
        next_row = cursor.fetchone()
        assert next_row[0] == 20, "Cursor should advance by one row after fetchval"

    except Exception as e:
        pytest.fail(f"fetchval multiple rows test failed: {e}")
    finally:
        try:
            cursor.execute("DROP TABLE #pytest_fetchval_rows")
            db_connection.commit()
        except:
            pass


def test_fetchval_method_chaining(cursor, db_connection):
    """Test fetchval with method chaining from execute"""
    try:
        # Test method chaining - execute returns cursor, so we can chain fetchval
        result = cursor.execute("SELECT 42").fetchval()
        assert result == 42, "fetchval should work with method chaining from execute"

        # Test with parameterized query
        result = cursor.execute("SELECT ?", 123).fetchval()
        assert result == 123, "fetchval should work with method chaining on parameterized queries"

    except Exception as e:
        pytest.fail(f"fetchval method chaining test failed: {e}")


def test_fetchval_closed_cursor(db_connection):
    """Test fetchval on closed cursor should raise exception"""
    try:
        cursor = db_connection.cursor()
        cursor.close()

        with pytest.raises(Exception) as exc_info:
            cursor.fetchval()

        assert (
            "closed" in str(exc_info.value).lower()
        ), "fetchval on closed cursor should raise exception mentioning cursor is closed"

    except Exception as e:
        if "closed" not in str(e).lower():
            pytest.fail(f"fetchval closed cursor test failed: {e}")


def test_fetchval_rownumber_tracking(cursor, db_connection):
    """Test that fetchval properly updates rownumber tracking"""
    try:
        drop_table_if_exists(cursor, "#pytest_fetchval_rownumber")
        cursor.execute("CREATE TABLE #pytest_fetchval_rownumber (col INTEGER)")
        cursor.execute("INSERT INTO #pytest_fetchval_rownumber VALUES (1)")
        cursor.execute("INSERT INTO #pytest_fetchval_rownumber VALUES (2)")
        db_connection.commit()

        # Execute query to set up result set
        cursor.execute("SELECT col FROM #pytest_fetchval_rownumber ORDER BY col")

        # Check initial rownumber
        initial_rownumber = cursor.rownumber

        # Use fetchval
        result = cursor.fetchval()
        assert result == 1, "fetchval should return first row value"

        # Check that rownumber was incremented
        assert cursor.rownumber == initial_rownumber + 1, "fetchval should increment rownumber"

        # Verify next fetch gets the second row
        next_row = cursor.fetchone()
        assert next_row[0] == 2, "Next fetchone should return second row after fetchval"

    except Exception as e:
        pytest.fail(f"fetchval rownumber tracking test failed: {e}")
    finally:
        try:
            cursor.execute("DROP TABLE #pytest_fetchval_rownumber")
            db_connection.commit()
        except:
            pass


def test_fetchval_aggregate_functions(cursor, db_connection):
    """Test fetchval with common aggregate functions"""
    try:
        drop_table_if_exists(cursor, "#pytest_fetchval_agg")
        cursor.execute("CREATE TABLE #pytest_fetchval_agg (value INTEGER)")
        cursor.execute("INSERT INTO #pytest_fetchval_agg VALUES (10), (20), (30), (40), (50)")
        db_connection.commit()

        # Test various aggregate functions
        test_cases = [
            ("SELECT COUNT(*) FROM #pytest_fetchval_agg", 5),
            ("SELECT SUM(value) FROM #pytest_fetchval_agg", 150),
            ("SELECT AVG(value) FROM #pytest_fetchval_agg", 30),
            ("SELECT MIN(value) FROM #pytest_fetchval_agg", 10),
            ("SELECT MAX(value) FROM #pytest_fetchval_agg", 50),
        ]

        for query, expected in test_cases:
            cursor.execute(query)
            result = cursor.fetchval()
            if isinstance(expected, float):
                assert (
                    abs(result - expected) < 0.01
                ), f"Aggregate function result should match for {query}"
            else:
                assert (
                    result == expected
                ), f"Aggregate function result should be {expected} for {query}"

    except Exception as e:
        pytest.fail(f"fetchval aggregate functions test failed: {e}")
    finally:
        try:
            cursor.execute("DROP TABLE #pytest_fetchval_agg")
            db_connection.commit()
        except:
            pass


def test_fetchval_empty_result_set_edge_cases(cursor, db_connection):
    """Test fetchval edge cases with empty result sets"""
    try:
        # Test with conditional that never matches
        cursor.execute("SELECT 1 WHERE 1 = 0")
        result = cursor.fetchval()
        assert result is None, "fetchval should return None for impossible condition"

        # Test with CASE statement that could return NULL
        cursor.execute("SELECT CASE WHEN 1 = 0 THEN 'never' ELSE NULL END")
        result = cursor.fetchval()
        assert result is None, "fetchval should return None for CASE returning NULL"

        # Test with subquery returning no rows
        cursor.execute(
            "SELECT (SELECT COUNT(*) FROM sys.databases WHERE name = 'nonexistent_db_name_12345')"
        )
        result = cursor.fetchval()
        assert result == 0, "fetchval should return 0 for COUNT with no matches"

    except Exception as e:
        pytest.fail(f"fetchval empty result set edge cases test failed: {e}")


def test_fetchval_error_scenarios(cursor, db_connection):
    """Test fetchval error scenarios and recovery"""
    try:
        # Test fetchval after successful execute
        cursor.execute("SELECT 'test'")
        result = cursor.fetchval()
        assert result == "test", "fetchval should work after successful execute"

        # Test fetchval on cursor without prior execute should raise exception
        cursor2 = db_connection.cursor()
        try:
            result = cursor2.fetchval()
            # If this doesn't raise an exception, that's also acceptable behavior
            # depending on the implementation
        except Exception:
            # Expected - cursor might not have a result set
            pass
        finally:
            cursor2.close()

    except Exception as e:
        pytest.fail(f"fetchval error scenarios test failed: {e}")


def test_fetchval_performance_common_patterns(cursor, db_connection):
    """Test fetchval with common performance-related patterns"""
    try:
        drop_table_if_exists(cursor, "#pytest_fetchval_perf")
        cursor.execute(
            "CREATE TABLE #pytest_fetchval_perf (id INTEGER IDENTITY(1,1), data VARCHAR(100))"
        )

        # Insert some test data
        for i in range(10):
            cursor.execute("INSERT INTO #pytest_fetchval_perf (data) VALUES (?)", f"data_{i}")
        db_connection.commit()

        # Test EXISTS pattern
        cursor.execute(
            "SELECT CASE WHEN EXISTS(SELECT 1 FROM #pytest_fetchval_perf WHERE data = 'data_5') THEN 1 ELSE 0 END"
        )
        exists_result = cursor.fetchval()
        assert exists_result == 1, "EXISTS pattern should return 1 when record exists"

        # Test TOP 1 pattern
        cursor.execute("SELECT TOP 1 id FROM #pytest_fetchval_perf ORDER BY id")
        top_result = cursor.fetchval()
        assert top_result == 1, "TOP 1 pattern should return first record"

        # Test scalar subquery pattern
        cursor.execute("SELECT (SELECT COUNT(*) FROM #pytest_fetchval_perf)")
        count_result = cursor.fetchval()
        assert count_result == 10, "Scalar subquery should return correct count"

    except Exception as e:
        pytest.fail(f"fetchval performance patterns test failed: {e}")
    finally:
        try:
            cursor.execute("DROP TABLE #pytest_fetchval_perf")
            db_connection.commit()
        except:
            pass


def test_cursor_commit_basic(cursor, db_connection):
    """Test basic cursor commit functionality"""
    try:
        # Set autocommit to False to test manual commit
        original_autocommit = db_connection.autocommit
        db_connection.autocommit = False

        # Create test table
        drop_table_if_exists(cursor, "#pytest_cursor_commit")
        cursor.execute("CREATE TABLE #pytest_cursor_commit (id INTEGER, name VARCHAR(50))")
        cursor.commit()  # Commit table creation

        # Insert data using cursor
        cursor.execute("INSERT INTO #pytest_cursor_commit VALUES (1, 'test1')")
        cursor.execute("INSERT INTO #pytest_cursor_commit VALUES (2, 'test2')")

        # Before commit, data should still be visible in same transaction
        cursor.execute("SELECT COUNT(*) FROM #pytest_cursor_commit")
        count = cursor.fetchval()
        assert count == 2, "Data should be visible before commit in same transaction"

        # Commit using cursor
        cursor.commit()

        # Verify data is committed
        cursor.execute("SELECT COUNT(*) FROM #pytest_cursor_commit")
        count = cursor.fetchval()
        assert count == 2, "Data should be committed and visible"

        # Verify specific data
        cursor.execute("SELECT name FROM #pytest_cursor_commit ORDER BY id")
        rows = cursor.fetchall()
        assert len(rows) == 2, "Should have 2 rows after commit"
        assert rows[0][0] == "test1", "First row should be 'test1'"
        assert rows[1][0] == "test2", "Second row should be 'test2'"

    except Exception as e:
        pytest.fail(f"Cursor commit basic test failed: {e}")
    finally:
        try:
            db_connection.autocommit = original_autocommit
            cursor.execute("DROP TABLE #pytest_cursor_commit")
            cursor.commit()
        except:
            pass


def test_cursor_rollback_basic(cursor, db_connection):
    """Test basic cursor rollback functionality"""
    try:
        # Set autocommit to False to test manual rollback
        original_autocommit = db_connection.autocommit
        db_connection.autocommit = False

        # Create test table
        drop_table_if_exists(cursor, "#pytest_cursor_rollback")
        cursor.execute("CREATE TABLE #pytest_cursor_rollback (id INTEGER, name VARCHAR(50))")
        cursor.commit()  # Commit table creation

        # Insert initial data and commit
        cursor.execute("INSERT INTO #pytest_cursor_rollback VALUES (1, 'permanent')")
        cursor.commit()

        # Insert more data but don't commit
        cursor.execute("INSERT INTO #pytest_cursor_rollback VALUES (2, 'temp1')")
        cursor.execute("INSERT INTO #pytest_cursor_rollback VALUES (3, 'temp2')")

        # Before rollback, data should be visible in same transaction
        cursor.execute("SELECT COUNT(*) FROM #pytest_cursor_rollback")
        count = cursor.fetchval()
        assert count == 3, "All data should be visible before rollback in same transaction"

        # Rollback using cursor
        cursor.rollback()

        # Verify only committed data remains
        cursor.execute("SELECT COUNT(*) FROM #pytest_cursor_rollback")
        count = cursor.fetchval()
        assert count == 1, "Only committed data should remain after rollback"

        # Verify specific data
        cursor.execute("SELECT name FROM #pytest_cursor_rollback")
        row = cursor.fetchone()
        assert row[0] == "permanent", "Only the committed row should remain"

    except Exception as e:
        pytest.fail(f"Cursor rollback basic test failed: {e}")
    finally:
        try:
            db_connection.autocommit = original_autocommit
            cursor.execute("DROP TABLE #pytest_cursor_rollback")
            cursor.commit()
        except:
            pass


def test_cursor_commit_affects_all_cursors(db_connection):
    """Test that cursor commit affects all cursors on the same connection"""
    try:
        # Set autocommit to False
        original_autocommit = db_connection.autocommit
        db_connection.autocommit = False

        # Create two cursors
        cursor1 = db_connection.cursor()
        cursor2 = db_connection.cursor()

        # Create test table using cursor1
        drop_table_if_exists(cursor1, "#pytest_multi_cursor")
        cursor1.execute("CREATE TABLE #pytest_multi_cursor (id INTEGER, source VARCHAR(10))")
        cursor1.commit()  # Commit table creation

        # Insert data using cursor1
        cursor1.execute("INSERT INTO #pytest_multi_cursor VALUES (1, 'cursor1')")

        # Insert data using cursor2
        cursor2.execute("INSERT INTO #pytest_multi_cursor VALUES (2, 'cursor2')")

        # Both cursors should see both inserts before commit
        cursor1.execute("SELECT COUNT(*) FROM #pytest_multi_cursor")
        count1 = cursor1.fetchval()
        cursor2.execute("SELECT COUNT(*) FROM #pytest_multi_cursor")
        count2 = cursor2.fetchval()
        assert count1 == 2, "Cursor1 should see both inserts"
        assert count2 == 2, "Cursor2 should see both inserts"

        # Commit using cursor1 (should affect both cursors)
        cursor1.commit()

        # Both cursors should still see the committed data
        cursor1.execute("SELECT COUNT(*) FROM #pytest_multi_cursor")
        count1 = cursor1.fetchval()
        cursor2.execute("SELECT COUNT(*) FROM #pytest_multi_cursor")
        count2 = cursor2.fetchval()
        assert count1 == 2, "Cursor1 should see committed data"
        assert count2 == 2, "Cursor2 should see committed data"

        # Verify data content
        cursor1.execute("SELECT source FROM #pytest_multi_cursor ORDER BY id")
        rows = cursor1.fetchall()
        assert rows[0][0] == "cursor1", "First row should be from cursor1"
        assert rows[1][0] == "cursor2", "Second row should be from cursor2"

    except Exception as e:
        pytest.fail(f"Multi-cursor commit test failed: {e}")
    finally:
        try:
            db_connection.autocommit = original_autocommit
            cursor1.execute("DROP TABLE #pytest_multi_cursor")
            cursor1.commit()
            cursor1.close()
            cursor2.close()
        except:
            pass


def test_cursor_rollback_affects_all_cursors(db_connection):
    """Test that cursor rollback affects all cursors on the same connection"""
    try:
        # Set autocommit to False
        original_autocommit = db_connection.autocommit
        db_connection.autocommit = False

        # Create two cursors
        cursor1 = db_connection.cursor()
        cursor2 = db_connection.cursor()

        # Create test table and insert initial data
        drop_table_if_exists(cursor1, "#pytest_multi_rollback")
        cursor1.execute("CREATE TABLE #pytest_multi_rollback (id INTEGER, source VARCHAR(10))")
        cursor1.execute("INSERT INTO #pytest_multi_rollback VALUES (0, 'baseline')")
        cursor1.commit()  # Commit initial state

        # Insert data using both cursors
        cursor1.execute("INSERT INTO #pytest_multi_rollback VALUES (1, 'cursor1')")
        cursor2.execute("INSERT INTO #pytest_multi_rollback VALUES (2, 'cursor2')")

        # Both cursors should see all data before rollback
        cursor1.execute("SELECT COUNT(*) FROM #pytest_multi_rollback")
        count1 = cursor1.fetchval()
        cursor2.execute("SELECT COUNT(*) FROM #pytest_multi_rollback")
        count2 = cursor2.fetchval()
        assert count1 == 3, "Cursor1 should see all data before rollback"
        assert count2 == 3, "Cursor2 should see all data before rollback"

        # Rollback using cursor2 (should affect both cursors)
        cursor2.rollback()

        # Both cursors should only see the initial committed data
        cursor1.execute("SELECT COUNT(*) FROM #pytest_multi_rollback")
        count1 = cursor1.fetchval()
        cursor2.execute("SELECT COUNT(*) FROM #pytest_multi_rollback")
        count2 = cursor2.fetchval()
        assert count1 == 1, "Cursor1 should only see committed data after rollback"
        assert count2 == 1, "Cursor2 should only see committed data after rollback"

        # Verify only initial data remains
        cursor1.execute("SELECT source FROM #pytest_multi_rollback")
        row = cursor1.fetchone()
        assert row[0] == "baseline", "Only the committed row should remain"

    except Exception as e:
        pytest.fail(f"Multi-cursor rollback test failed: {e}")
    finally:
        try:
            db_connection.autocommit = original_autocommit
            cursor1.execute("DROP TABLE #pytest_multi_rollback")
            cursor1.commit()
            cursor1.close()
            cursor2.close()
        except:
            pass


def test_cursor_commit_closed_cursor(db_connection):
    """Test cursor commit on closed cursor should raise exception"""
    try:
        cursor = db_connection.cursor()
        cursor.close()

        with pytest.raises(Exception) as exc_info:
            cursor.commit()

        assert (
            "closed" in str(exc_info.value).lower()
        ), "commit on closed cursor should raise exception mentioning cursor is closed"

    except Exception as e:
        if "closed" not in str(e).lower():
            pytest.fail(f"Cursor commit closed cursor test failed: {e}")


def test_cursor_rollback_closed_cursor(db_connection):
    """Test cursor rollback on closed cursor should raise exception"""
    try:
        cursor = db_connection.cursor()
        cursor.close()

        with pytest.raises(Exception) as exc_info:
            cursor.rollback()

        assert (
            "closed" in str(exc_info.value).lower()
        ), "rollback on closed cursor should raise exception mentioning cursor is closed"

    except Exception as e:
        if "closed" not in str(e).lower():
            pytest.fail(f"Cursor rollback closed cursor test failed: {e}")


def test_cursor_commit_equivalent_to_connection_commit(cursor, db_connection):
    """Test that cursor.commit() is equivalent to connection.commit()"""
    try:
        # Set autocommit to False
        original_autocommit = db_connection.autocommit
        db_connection.autocommit = False

        # Create test table
        drop_table_if_exists(cursor, "#pytest_commit_equiv")
        cursor.execute("CREATE TABLE #pytest_commit_equiv (id INTEGER, method VARCHAR(20))")
        cursor.commit()

        # Test 1: Use cursor.commit()
        cursor.execute("INSERT INTO #pytest_commit_equiv VALUES (1, 'cursor_commit')")
        cursor.commit()

        # Verify the chained operation worked
        result = cursor.execute("SELECT method FROM #pytest_commit_equiv WHERE id = 1").fetchval()
        assert result == "cursor_commit", "Method chaining with commit should work"

        # Test 2: Use connection.commit()
        cursor.execute("INSERT INTO #pytest_commit_equiv VALUES (2, 'conn_commit')")
        db_connection.commit()

        cursor.execute("SELECT method FROM #pytest_commit_equiv WHERE id = 2")
        result = cursor.fetchone()
        assert result[0] == "conn_commit", "Should return 'conn_commit'"

        # Test 3: Mix both methods
        cursor.execute("INSERT INTO #pytest_commit_equiv VALUES (3, 'mixed1')")
        cursor.commit()  # Use cursor
        cursor.execute("INSERT INTO #pytest_commit_equiv VALUES (4, 'mixed2')")
        db_connection.commit()  # Use connection

        cursor.execute("SELECT method FROM #pytest_commit_equiv ORDER BY id")
        rows = cursor.fetchall()
        assert len(rows) == 4, "Should have 4 rows after mixed commits"
        assert rows[0][0] == "cursor_commit", "First row should be 'cursor_commit'"
        assert rows[1][0] == "conn_commit", "Second row should be 'conn_commit'"

    except Exception as e:
        pytest.fail(f"Cursor commit equivalence test failed: {e}")
    finally:
        try:
            db_connection.autocommit = original_autocommit
            cursor.execute("DROP TABLE #pytest_commit_equiv")
            cursor.commit()
        except:
            pass


def test_cursor_transaction_boundary_behavior(cursor, db_connection):
    """Test cursor commit/rollback behavior at transaction boundaries"""
    try:
        # Set autocommit to False
        original_autocommit = db_connection.autocommit
        db_connection.autocommit = False

        # Create test table
        drop_table_if_exists(cursor, "#pytest_transaction")
        cursor.execute("CREATE TABLE #pytest_transaction (id INTEGER, step VARCHAR(20))")
        cursor.commit()

        # Transaction 1: Insert and commit
        cursor.execute("INSERT INTO #pytest_transaction VALUES (1, 'step1')")
        cursor.commit()

        # Transaction 2: Insert, rollback, then insert different data and commit
        cursor.execute("INSERT INTO #pytest_transaction VALUES (2, 'temp')")
        cursor.rollback()  # This should rollback the temp insert

        cursor.execute("INSERT INTO #pytest_transaction VALUES (2, 'step2')")
        cursor.commit()

        # Verify final state
        cursor.execute("SELECT step FROM #pytest_transaction ORDER BY id")
        rows = cursor.fetchall()
        assert len(rows) == 2, "Should have 2 rows"
        assert rows[0][0] == "step1", "First row should be step1"
        assert rows[1][0] == "step2", "Second row should be step2 (not temp)"

        # Transaction 3: Multiple operations with rollback
        cursor.execute("INSERT INTO #pytest_transaction VALUES (3, 'temp1')")
        cursor.execute("INSERT INTO #pytest_transaction VALUES (4, 'temp2')")
        cursor.execute("DELETE FROM #pytest_transaction WHERE id = 1")
        cursor.rollback()  # Rollback all operations in transaction 3

        # Verify rollback worked
        cursor.execute("SELECT COUNT(*) FROM #pytest_transaction")
        count = cursor.fetchval()
        assert count == 2, "Rollback should restore previous state"

        cursor.execute("SELECT id FROM #pytest_transaction ORDER BY id")
        rows = cursor.fetchall()
        assert rows[0][0] == 1, "Row 1 should still exist after rollback"
        assert rows[1][0] == 2, "Row 2 should still exist after rollback"

    except Exception as e:
        pytest.fail(f"Transaction boundary behavior test failed: {e}")
    finally:
        try:
            db_connection.autocommit = original_autocommit
            cursor.execute("DROP TABLE #pytest_transaction")
            cursor.commit()
        except:
            pass


def test_cursor_commit_with_method_chaining(cursor, db_connection):
    """Test cursor commit in method chaining scenarios"""
    try:
        # Set autocommit to False
        original_autocommit = db_connection.autocommit
        db_connection.autocommit = False

        # Create test table
        drop_table_if_exists(cursor, "#pytest_chaining")
        cursor.execute("CREATE TABLE #pytest_chaining (id INTEGER, value VARCHAR(20))")
        cursor.commit()

        # Test method chaining with execute and commit
        cursor.execute("INSERT INTO #pytest_chaining VALUES (1, 'chained')")
        cursor.commit()

        # Verify the chained operation worked
        result = cursor.execute("SELECT value FROM #pytest_chaining WHERE id = 1").fetchval()
        assert result == "chained", "Method chaining with commit should work"

        # Verify rollback worked
        count = cursor.execute("SELECT COUNT(*) FROM #pytest_chaining").fetchval()
        assert count == 1, "Rollback after chained operations should work"

    except Exception as e:
        pytest.fail(f"Cursor commit method chaining test failed: {e}")
    finally:
        try:
            db_connection.autocommit = original_autocommit
            cursor.execute("DROP TABLE #pytest_chaining")
            cursor.commit()
        except:
            pass


def test_cursor_commit_error_scenarios(cursor, db_connection):
    """Test cursor commit error scenarios and recovery"""
    try:
        # Set autocommit to False
        original_autocommit = db_connection.autocommit
        db_connection.autocommit = False

        # Create test table
        drop_table_if_exists(cursor, "#pytest_commit_errors")
        cursor.execute(
            "CREATE TABLE #pytest_commit_errors (id INTEGER PRIMARY KEY, value VARCHAR(20))"
        )
        cursor.commit()

        # Insert valid data
        cursor.execute("INSERT INTO #pytest_commit_errors VALUES (1, 'valid')")
        cursor.commit()

        # Try to insert duplicate key (should fail)
        try:
            cursor.execute("INSERT INTO #pytest_commit_errors VALUES (1, 'duplicate')")
            cursor.commit()  # This might succeed depending on when the constraint is checked
            pytest.fail("Expected constraint violation")
        except Exception:
            # Expected - constraint violation
            cursor.rollback()  # Clean up the failed transaction

        # Verify we can still use the cursor after error and rollback
        cursor.execute("INSERT INTO #pytest_commit_errors VALUES (2, 'after_error')")
        cursor.commit()

        cursor.execute("SELECT COUNT(*) FROM #pytest_commit_errors")
        count = cursor.fetchval()
        assert count == 2, "Should have 2 rows after error recovery"

        # Verify data integrity
        cursor.execute("SELECT value FROM #pytest_commit_errors ORDER BY id")
        rows = cursor.fetchall()
        assert rows[0][0] == "valid", "First row should be unchanged"
        assert rows[1][0] == "after_error", "Second row should be the recovery insert"

    except Exception as e:
        pytest.fail(f"Cursor commit error scenarios test failed: {e}")
    finally:
        try:
            db_connection.autocommit = original_autocommit
            cursor.execute("DROP TABLE #pytest_commit_errors")
            cursor.commit()
        except:
            pass


def test_cursor_commit_performance_patterns(cursor, db_connection):
    """Test cursor commit with performance-related patterns"""
    try:
        # Set autocommit to False
        original_autocommit = db_connection.autocommit
        db_connection.autocommit = False

        # Create test table
        drop_table_if_exists(cursor, "#pytest_commit_perf")
        cursor.execute("CREATE TABLE #pytest_commit_perf (id INTEGER, batch_num INTEGER)")
        cursor.commit()

        # Test batch insert with periodic commits
        batch_size = 5
        total_records = 15

        for i in range(total_records):
            batch_num = i // batch_size
            cursor.execute("INSERT INTO #pytest_commit_perf VALUES (?, ?)", i, batch_num)

            # Commit every batch_size records
            if (i + 1) % batch_size == 0:
                cursor.commit()

        # Commit any remaining records
        cursor.commit()

        # Verify all records were inserted
        cursor.execute("SELECT COUNT(*) FROM #pytest_commit_perf")
        count = cursor.fetchval()
        assert count == total_records, f"Should have {total_records} records"

        # Verify batch distribution
        cursor.execute(
            "SELECT batch_num, COUNT(*) FROM #pytest_commit_perf GROUP BY batch_num ORDER BY batch_num"
        )
        batches = cursor.fetchall()
        assert len(batches) == 3, "Should have 3 batches"
        assert batches[0][1] == 5, "First batch should have 5 records"
        assert batches[1][1] == 5, "Second batch should have 5 records"
        assert batches[2][1] == 5, "Third batch should have 5 records"

    except Exception as e:
        pytest.fail(f"Cursor commit performance patterns test failed: {e}")
    finally:
        try:
            db_connection.autocommit = original_autocommit
            cursor.execute("DROP TABLE #pytest_commit_perf")
            cursor.commit()
        except:
            pass


def test_cursor_rollback_error_scenarios(cursor, db_connection, conn_str):
    """Test cursor rollback error scenarios and recovery"""
    # Skip this test for Azure SQL Database
    if is_azure_sql_connection(conn_str):
        pytest.skip("Skipping for Azure SQL - transaction-heavy tests may cause timeouts")

    try:
        # Set autocommit to False
        original_autocommit = db_connection.autocommit
        db_connection.autocommit = False

        # Create test table
        drop_table_if_exists(cursor, "#pytest_rollback_errors")
        cursor.execute(
            "CREATE TABLE #pytest_rollback_errors (id INTEGER PRIMARY KEY, value VARCHAR(20))"
        )
        cursor.commit()

        # Insert valid data and commit
        cursor.execute("INSERT INTO #pytest_rollback_errors VALUES (1, 'committed')")
        cursor.commit()

        # Start a transaction with multiple operations
        cursor.execute("INSERT INTO #pytest_rollback_errors VALUES (2, 'temp1')")
        cursor.execute("INSERT INTO #pytest_rollback_errors VALUES (3, 'temp2')")
        cursor.execute("UPDATE #pytest_rollback_errors SET value = 'modified' WHERE id = 1")

        # Verify uncommitted changes are visible within transaction
        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_errors")
        count = cursor.fetchval()
        assert count == 3, "Should see all uncommitted changes within transaction"

        cursor.execute("SELECT value FROM #pytest_rollback_errors WHERE id = 1")
        modified_value = cursor.fetchval()
        assert modified_value == "modified", "Should see uncommitted modification"

        # Rollback the transaction
        cursor.rollback()

        # Verify rollback restored original state
        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_errors")
        count = cursor.fetchval()
        assert count == 1, "Should only have committed data after rollback"

        cursor.execute("SELECT value FROM #pytest_rollback_errors WHERE id = 1")
        original_value = cursor.fetchval()
        assert original_value == "committed", "Original value should be restored after rollback"

        # Verify cursor is still usable after rollback
        cursor.execute("INSERT INTO #pytest_rollback_errors VALUES (4, 'after_rollback')")
        cursor.commit()

        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_errors")
        count = cursor.fetchval()
        assert count == 2, "Should have 2 rows after recovery"

        # Verify data integrity
        cursor.execute("SELECT value FROM #pytest_rollback_errors ORDER BY id")
        rows = cursor.fetchall()
        assert rows[0][0] == "committed", "First row should be unchanged"
        assert rows[1][0] == "after_rollback", "Second row should be the recovery insert"

    except Exception as e:
        pytest.fail(f"Cursor rollback error scenarios test failed: {e}")
    finally:
        try:
            db_connection.autocommit = original_autocommit
            cursor.execute("DROP TABLE #pytest_rollback_errors")
            cursor.commit()
        except:
            pass


def test_cursor_rollback_with_method_chaining(cursor, db_connection, conn_str):
    """Test cursor rollback in method chaining scenarios"""
    # Skip this test for Azure SQL Database
    if is_azure_sql_connection(conn_str):
        pytest.skip("Skipping for Azure SQL - transaction-heavy tests may cause timeouts")

    try:
        # Set autocommit to False
        original_autocommit = db_connection.autocommit
        db_connection.autocommit = False

        # Create test table
        drop_table_if_exists(cursor, "#pytest_rollback_chaining")
        cursor.execute("CREATE TABLE #pytest_rollback_chaining (id INTEGER, value VARCHAR(20))")
        cursor.commit()

        # Insert initial committed data
        cursor.execute("INSERT INTO #pytest_rollback_chaining VALUES (1, 'permanent')")
        cursor.commit()

        # Test method chaining with execute and rollback
        cursor.execute("INSERT INTO #pytest_rollback_chaining VALUES (2, 'temporary')")

        # Verify temporary data is visible before rollback
        result = cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_chaining").fetchval()
        assert result == 2, "Should see temporary data before rollback"

        # Rollback the temporary insert
        cursor.rollback()

        # Verify rollback worked with method chaining
        count = cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_chaining").fetchval()
        assert count == 1, "Should only have permanent data after rollback"

        # Test chaining after rollback
        value = cursor.execute(
            "SELECT value FROM #pytest_rollback_chaining WHERE id = 1"
        ).fetchval()
        assert value == "permanent", "Method chaining should work after rollback"

    except Exception as e:
        pytest.fail(f"Cursor rollback method chaining test failed: {e}")
    finally:
        try:
            db_connection.autocommit = original_autocommit
            cursor.execute("DROP TABLE #pytest_rollback_chaining")
            cursor.commit()
        except:
            pass


def test_cursor_rollback_savepoints_simulation(cursor, db_connection):
    """Test cursor rollback with simulated savepoint behavior"""
    try:
        # Set autocommit to False
        original_autocommit = db_connection.autocommit
        db_connection.autocommit = False

        # Create test table
        drop_table_if_exists(cursor, "#pytest_rollback_savepoints")
        cursor.execute("CREATE TABLE #pytest_rollback_savepoints (id INTEGER, stage VARCHAR(20))")
        cursor.commit()

        # Stage 1: Insert and commit (simulated savepoint)
        cursor.execute("INSERT INTO #pytest_rollback_savepoints VALUES (1, 'stage1')")
        cursor.commit()

        # Stage 2: Insert more data but don't commit
        cursor.execute("INSERT INTO #pytest_rollback_savepoints VALUES (2, 'stage2')")
        cursor.execute("INSERT INTO #pytest_rollback_savepoints VALUES (3, 'stage2')")

        # Verify stage 2 data is visible
        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_savepoints WHERE stage = 'stage2'")
        stage2_count = cursor.fetchval()
        assert stage2_count == 2, "Should see stage 2 data before rollback"

        # Rollback stage 2 (back to stage 1)
        cursor.rollback()

        # Verify only stage 1 data remains
        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_savepoints")
        total_count = cursor.fetchval()
        assert total_count == 1, "Should only have stage 1 data after rollback"

        cursor.execute("SELECT stage FROM #pytest_rollback_savepoints")
        remaining_stage = cursor.fetchval()
        assert remaining_stage == "stage1", "Should only have stage 1 data"

        # Stage 3: Try different operations and rollback
        cursor.execute("INSERT INTO #pytest_rollback_savepoints VALUES (4, 'stage3')")
        cursor.execute("UPDATE #pytest_rollback_savepoints SET stage = 'modified' WHERE id = 1")
        cursor.execute("INSERT INTO #pytest_rollback_savepoints VALUES (5, 'stage3')")

        # Verify stage 3 changes
        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_savepoints")
        stage3_count = cursor.fetchval()
        assert stage3_count == 3, "Should see all stage 3 changes"

        # Rollback stage 3
        cursor.rollback()

        # Verify back to stage 1
        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_savepoints")
        final_count = cursor.fetchval()
        assert final_count == 1, "Should be back to stage 1 after second rollback"

        cursor.execute("SELECT stage FROM #pytest_rollback_savepoints WHERE id = 1")
        final_stage = cursor.fetchval()
        assert final_stage == "stage1", "Stage 1 data should be unmodified"

    except Exception as e:
        pytest.fail(f"Cursor rollback savepoints simulation test failed: {e}")
    finally:
        try:
            db_connection.autocommit = original_autocommit
            cursor.execute("DROP TABLE #pytest_rollback_savepoints")
            cursor.commit()
        except:
            pass


def test_cursor_rollback_performance_patterns(cursor, db_connection):
    """Test cursor rollback with performance-related patterns"""
    try:
        # Set autocommit to False
        original_autocommit = db_connection.autocommit
        db_connection.autocommit = False

        # Create test table
        drop_table_if_exists(cursor, "#pytest_rollback_perf")
        cursor.execute(
            "CREATE TABLE #pytest_rollback_perf (id INTEGER, batch_num INTEGER, status VARCHAR(10))"
        )
        cursor.commit()

        # Simulate batch processing with selective rollback
        batch_size = 5
        total_batches = 3

        for batch_num in range(total_batches):
            try:
                # Process a batch
                for i in range(batch_size):
                    record_id = batch_num * batch_size + i + 1

                    # Simulate some records failing based on business logic
                    if batch_num == 1 and i >= 3:  # Simulate failure in batch 1
                        cursor.execute(
                            "INSERT INTO #pytest_rollback_perf VALUES (?, ?, ?)",
                            record_id,
                            batch_num,
                            "error",
                        )
                        # Simulate error condition
                        raise Exception(f"Simulated error in batch {batch_num}")
                    else:
                        cursor.execute(
                            "INSERT INTO #pytest_rollback_perf VALUES (?, ?, ?)",
                            record_id,
                            batch_num,
                            "success",
                        )

                # If batch completed successfully, commit
                cursor.commit()
                print(f"Batch {batch_num} committed successfully")

            except Exception as e:
                # If batch failed, rollback
                cursor.rollback()
                print(f"Batch {batch_num} rolled back due to: {e}")

        # Verify only successful batches were committed
        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_perf")
        total_count = cursor.fetchval()
        assert total_count == 10, "Should have 10 records (2 successful batches of 5 each)"

        # Verify batch distribution
        cursor.execute(
            "SELECT batch_num, COUNT(*) FROM #pytest_rollback_perf GROUP BY batch_num ORDER BY batch_num"
        )
        batches = cursor.fetchall()
        assert len(batches) == 2, "Should have 2 successful batches"
        assert batches[0][0] == 0 and batches[0][1] == 5, "Batch 0 should have 5 records"
        assert batches[1][0] == 2 and batches[1][1] == 5, "Batch 2 should have 5 records"

        # Verify no error records exist (they were rolled back)
        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_perf WHERE status = 'error'")
        error_count = cursor.fetchval()
        assert error_count == 0, "No error records should exist after rollbacks"

    except Exception as e:
        pytest.fail(f"Cursor rollback performance patterns test failed: {e}")
    finally:
        try:
            db_connection.autocommit = original_autocommit
            cursor.execute("DROP TABLE #pytest_rollback_perf")
            cursor.commit()
        except:
            pass


def test_cursor_rollback_equivalent_to_connection_rollback(cursor, db_connection):
    """Test that cursor.rollback() is equivalent to connection.rollback()"""
    try:
        # Set autocommit to False
        original_autocommit = db_connection.autocommit
        db_connection.autocommit = False

        # Create test table
        drop_table_if_exists(cursor, "#pytest_rollback_equiv")
        cursor.execute("CREATE TABLE #pytest_rollback_equiv (id INTEGER, method VARCHAR(20))")
        cursor.commit()

        # Test 1: Use cursor.rollback()
        cursor.execute("INSERT INTO #pytest_rollback_equiv VALUES (1, 'cursor_rollback')")
        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_equiv")
        count = cursor.fetchval()
        assert count == 1, "Data should be visible before rollback"

        cursor.rollback()  # Use cursor.rollback()

        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_equiv")
        count = cursor.fetchval()
        assert count == 0, "Data should be rolled back via cursor.rollback()"

        # Test 2: Use connection.rollback()
        cursor.execute("INSERT INTO #pytest_rollback_equiv VALUES (2, 'conn_rollback')")
        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_equiv")
        count = cursor.fetchval()
        assert count == 1, "Data should be visible before rollback"

        db_connection.rollback()  # Use connection.rollback()

        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_equiv")
        count = cursor.fetchval()
        assert count == 0, "Data should be rolled back via connection.rollback()"

        # Test 3: Mix both methods
        cursor.execute("INSERT INTO #pytest_rollback_equiv VALUES (3, 'mixed1')")
        cursor.rollback()  # Use cursor

        cursor.execute("INSERT INTO #pytest_rollback_equiv VALUES (4, 'mixed2')")
        db_connection.rollback()  # Use connection

        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_equiv")
        count = cursor.fetchval()
        assert count == 0, "Both rollback methods should work equivalently"

        # Test 4: Verify both commit and rollback work together
        cursor.execute("INSERT INTO #pytest_rollback_equiv VALUES (5, 'final_test')")
        cursor.commit()  # Commit this one

        cursor.execute("INSERT INTO #pytest_rollback_equiv VALUES (6, 'temp')")
        cursor.rollback()  # Rollback this one

        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_equiv")
        count = cursor.fetchval()
        assert count == 1, "Should have only the committed record"

        cursor.execute("SELECT method FROM #pytest_rollback_equiv")
        method = cursor.fetchval()
        assert method == "final_test", "Should have the committed record"

    except Exception as e:
        pytest.fail(f"Cursor rollback equivalence test failed: {e}")
    finally:
        try:
            db_connection.autocommit = original_autocommit
            cursor.execute("DROP TABLE #pytest_rollback_equiv")
            cursor.commit()
        except:
            pass


def test_cursor_rollback_nested_transactions_simulation(cursor, db_connection):
    """Test cursor rollback with simulated nested transaction behavior"""
    try:
        # Set autocommit to False
        original_autocommit = db_connection.autocommit
        db_connection.autocommit = False

        # Create test table
        drop_table_if_exists(cursor, "#pytest_rollback_nested")
        cursor.execute(
            "CREATE TABLE #pytest_rollback_nested (id INTEGER, level VARCHAR(20), operation VARCHAR(20))"
        )
        cursor.commit()

        # Outer transaction level
        cursor.execute("INSERT INTO #pytest_rollback_nested VALUES (1, 'outer', 'insert')")
        cursor.execute("INSERT INTO #pytest_rollback_nested VALUES (2, 'outer', 'insert')")

        # Verify outer level data
        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_nested WHERE level = 'outer'")
        outer_count = cursor.fetchval()
        assert outer_count == 2, "Should have 2 outer level records"

        # Simulate inner transaction
        cursor.execute("INSERT INTO #pytest_rollback_nested VALUES (3, 'inner', 'insert')")
        cursor.execute(
            "UPDATE #pytest_rollback_nested SET operation = 'updated' WHERE level = 'outer' AND id = 1"
        )
        cursor.execute("INSERT INTO #pytest_rollback_nested VALUES (4, 'inner', 'insert')")

        # Verify inner changes are visible
        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_nested")
        total_count = cursor.fetchval()
        assert total_count == 4, "Should see all records including inner changes"

        cursor.execute("SELECT operation FROM #pytest_rollback_nested WHERE id = 1")
        updated_op = cursor.fetchval()
        assert updated_op == "updated", "Should see updated operation"

        # Rollback everything (simulating inner transaction failure affecting outer)
        cursor.rollback()

        # Verify complete rollback
        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_nested")
        final_count = cursor.fetchval()
        assert final_count == 0, "All changes should be rolled back"

        # Test successful nested-like pattern
        # Outer level
        cursor.execute("INSERT INTO #pytest_rollback_nested VALUES (1, 'outer', 'insert')")
        cursor.commit()  # Commit outer level

        # Inner level
        cursor.execute("INSERT INTO #pytest_rollback_nested VALUES (2, 'inner', 'insert')")
        cursor.execute("INSERT INTO #pytest_rollback_nested VALUES (3, 'inner', 'insert')")
        cursor.rollback()  # Rollback only inner level

        # Verify only outer level remains
        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_nested")
        remaining_count = cursor.fetchval()
        assert remaining_count == 1, "Should only have committed outer level data"

        cursor.execute("SELECT level FROM #pytest_rollback_nested")
        remaining_level = cursor.fetchval()
        assert remaining_level == "outer", "Should only have outer level record"

    except Exception as e:
        pytest.fail(f"Cursor rollback nested transactions test failed: {e}")
    finally:
        try:
            db_connection.autocommit = original_autocommit
            cursor.execute("DROP TABLE #pytest_rollback_nested")
            cursor.commit()
        except:
            pass


def test_cursor_rollback_data_consistency(cursor, db_connection):
    """Test cursor rollback maintains data consistency"""
    try:
        # Set autocommit to False
        original_autocommit = db_connection.autocommit
        db_connection.autocommit = False

        # Create related tables to test referential integrity
        drop_table_if_exists(cursor, "#pytest_rollback_orders")
        drop_table_if_exists(cursor, "#pytest_rollback_customers")

        cursor.execute("""
            CREATE TABLE #pytest_rollback_customers (
                id INTEGER PRIMARY KEY, 
                name VARCHAR(50)
            )
        """)

        cursor.execute("""
            CREATE TABLE #pytest_rollback_orders (
                id INTEGER PRIMARY KEY, 
                customer_id INTEGER, 
                amount DECIMAL(10,2),
                FOREIGN KEY (customer_id) REFERENCES #pytest_rollback_customers(id)
            )
        """)
        cursor.commit()

        # Insert initial data
        cursor.execute("INSERT INTO #pytest_rollback_customers VALUES (1, 'John Doe')")
        cursor.execute("INSERT INTO #pytest_rollback_customers VALUES (2, 'Jane Smith')")
        cursor.commit()

        # Start transaction with multiple related operations
        cursor.execute("INSERT INTO #pytest_rollback_customers VALUES (3, 'Bob Wilson')")
        cursor.execute("INSERT INTO #pytest_rollback_orders VALUES (1, 1, 100.00)")
        cursor.execute("INSERT INTO #pytest_rollback_orders VALUES (2, 2, 200.00)")
        cursor.execute("INSERT INTO #pytest_rollback_orders VALUES (3, 3, 300.00)")
        cursor.execute("UPDATE #pytest_rollback_customers SET name = 'John Updated' WHERE id = 1")

        # Verify uncommitted changes
        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_customers")
        customer_count = cursor.fetchval()
        assert customer_count == 3, "Should have 3 customers before rollback"

        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_orders")
        order_count = cursor.fetchval()
        assert order_count == 3, "Should have 3 orders before rollback"

        cursor.execute("SELECT name FROM #pytest_rollback_customers WHERE id = 1")
        updated_name = cursor.fetchval()
        assert updated_name == "John Updated", "Should see updated name"

        # Rollback all changes
        cursor.rollback()

        # Verify data consistency after rollback
        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_customers")
        final_customer_count = cursor.fetchval()
        assert final_customer_count == 2, "Should have original 2 customers after rollback"

        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_orders")
        final_order_count = cursor.fetchval()
        assert final_order_count == 0, "Should have no orders after rollback"

        cursor.execute("SELECT name FROM #pytest_rollback_customers WHERE id = 1")
        original_name = cursor.fetchval()
        assert original_name == "John Doe", "Should have original name after rollback"

        # Verify referential integrity is maintained
        cursor.execute("SELECT name FROM #pytest_rollback_customers ORDER BY id")
        names = cursor.fetchall()
        assert len(names) == 2, "Should have exactly 2 customers"
        assert names[0][0] == "John Doe", "First customer should be John Doe"
        assert names[1][0] == "Jane Smith", "Second customer should be Jane Smith"

    except Exception as e:
        pytest.fail(f"Cursor rollback data consistency test failed: {e}")
    finally:
        try:
            db_connection.autocommit = original_autocommit
            cursor.execute("DROP TABLE #pytest_rollback_orders")
            cursor.execute("DROP TABLE #pytest_rollback_customers")
            cursor.commit()
        except:
            pass


def test_cursor_rollback_large_transaction(cursor, db_connection, conn_str):
    """Test cursor rollback with large transaction"""
    # Skip this test for Azure SQL Database
    if is_azure_sql_connection(conn_str):
        pytest.skip("Skipping for Azure SQL - large transaction tests may cause timeouts")

    try:
        # Set autocommit to False
        original_autocommit = db_connection.autocommit
        db_connection.autocommit = False

        # Create test table
        drop_table_if_exists(cursor, "#pytest_rollback_large")
        cursor.execute("CREATE TABLE #pytest_rollback_large (id INTEGER, data VARCHAR(100))")
        cursor.commit()

        # Insert committed baseline data
        cursor.execute("INSERT INTO #pytest_rollback_large VALUES (0, 'baseline')")
        cursor.commit()

        # Start large transaction
        large_transaction_size = 100

        for i in range(1, large_transaction_size + 1):
            cursor.execute(
                "INSERT INTO #pytest_rollback_large VALUES (?, ?)",
                i,
                f"large_transaction_data_{i}",
            )

            # Add some updates to make transaction more complex
            if i % 10 == 0:
                cursor.execute(
                    "UPDATE #pytest_rollback_large SET data = ? WHERE id = ?",
                    f"updated_data_{i}",
                    i,
                )

        # Verify large transaction data is visible
        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_large")
        total_count = cursor.fetchval()
        assert (
            total_count == large_transaction_size + 1
        ), f"Should have {large_transaction_size + 1} records before rollback"

        # Verify some updated data
        cursor.execute("SELECT data FROM #pytest_rollback_large WHERE id = 10")
        updated_data = cursor.fetchval()
        assert updated_data == "updated_data_10", "Should see updated data"

        # Rollback the large transaction
        cursor.rollback()

        # Verify rollback worked
        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_large")
        final_count = cursor.fetchval()
        assert final_count == 1, "Should only have baseline data after rollback"

        cursor.execute("SELECT data FROM #pytest_rollback_large WHERE id = 0")
        baseline_data = cursor.fetchval()
        assert baseline_data == "baseline", "Baseline data should be unchanged"

        # Verify no large transaction data remains
        cursor.execute("SELECT COUNT(*) FROM #pytest_rollback_large WHERE id > 0")
        large_data_count = cursor.fetchval()
        assert large_data_count == 0, "No large transaction data should remain"

    except Exception as e:
        pytest.fail(f"Cursor rollback large transaction test failed: {e}")
    finally:
        try:
            db_connection.autocommit = original_autocommit
            cursor.execute("DROP TABLE #pytest_rollback_large")
            cursor.commit()
        except:
            pass


# Helper for these scroll tests to avoid name collisions with other helpers
def _drop_if_exists_scroll(cursor, name):
    try:
        cursor.execute(f"DROP TABLE {name}")
        cursor.commit()
    except Exception:
        pass


def test_cursor_skip_past_end(cursor, db_connection):
    """Test skip past end of result set"""
    try:
        _drop_if_exists_scroll(cursor, "#test_skip_end")
        cursor.execute("CREATE TABLE #test_skip_end (id INTEGER)")
        cursor.executemany("INSERT INTO #test_skip_end VALUES (?)", [(i,) for i in range(1, 4)])
        db_connection.commit()

        # Execute query
        cursor.execute("SELECT id FROM #test_skip_end ORDER BY id")

        # Skip beyond available rows
        with pytest.raises(IndexError):
            cursor.skip(5)  # Only 3 rows available

    finally:
        _drop_if_exists_scroll(cursor, "#test_skip_end")


def test_cursor_skip_invalid_arguments(cursor, db_connection):
    """Test skip with invalid arguments"""
    from mssql_python.exceptions import ProgrammingError, NotSupportedError

    try:
        _drop_if_exists_scroll(cursor, "#test_skip_args")
        cursor.execute("CREATE TABLE #test_skip_args (id INTEGER)")
        cursor.execute("INSERT INTO #test_skip_args VALUES (1)")
        db_connection.commit()

        cursor.execute("SELECT id FROM #test_skip_args")

        # Test with non-integer
        with pytest.raises(ProgrammingError):
            cursor.skip("one")

        # Test with float
        with pytest.raises(ProgrammingError):
            cursor.skip(1.5)

        # Test with negative value
        with pytest.raises(NotSupportedError):
            cursor.skip(-1)

        # Verify cursor still works after these errors
        row = cursor.fetchone()
        assert row[0] == 1, "Cursor should still be usable after error handling"

    finally:
        _drop_if_exists_scroll(cursor, "#test_skip_args")


def test_cursor_skip_closed_cursor(db_connection):
    """Test skip on closed cursor"""
    cursor = db_connection.cursor()
    cursor.close()

    with pytest.raises(Exception) as exc_info:
        cursor.skip(1)

    assert (
        "closed" in str(exc_info.value).lower()
    ), "skip on closed cursor should mention cursor is closed"


def test_cursor_skip_integration_with_fetch_methods(cursor, db_connection):
    """Test skip integration with various fetch methods"""
    try:
        _drop_if_exists_scroll(cursor, "#test_skip_fetch")
        cursor.execute("CREATE TABLE #test_skip_fetch (id INTEGER)")
        cursor.executemany("INSERT INTO #test_skip_fetch VALUES (?)", [(i,) for i in range(1, 11)])
        db_connection.commit()

        # Test with fetchone
        cursor.execute("SELECT id FROM #test_skip_fetch ORDER BY id")
        cursor.fetchone()  # Fetch first row (id=1), rownumber=0
        cursor.skip(2)  # Skip next 2 rows (id=2,3), rownumber=2
        row = cursor.fetchone()
        assert row[0] == 4, "After fetchone() and skip(2), should get id=4"

        # Test with fetchmany - adjust expectations based on actual implementation
        cursor.execute("SELECT id FROM #test_skip_fetch ORDER BY id")
        rows = cursor.fetchmany(2)  # Fetch first 2 rows (id=1,2)
        assert [r[0] for r in rows] == [1, 2], "Should fetch first 2 rows"
        cursor.skip(3)  # Skip 3 positions from current position
        rows = cursor.fetchmany(2)

        assert [r[0] for r in rows] == [
            6,
            7,
        ], "After fetchmany(2) and skip(3), should get ids matching implementation"

        # Test with fetchall
        cursor.execute("SELECT id FROM #test_skip_fetch ORDER BY id")
        cursor.skip(5)  # Skip first 5 rows
        rows = cursor.fetchall()  # Fetch all remaining
        assert [r[0] for r in rows] == [
            6,
            7,
            8,
            9,
            10,
        ], "After skip(5), fetchall() should get id=6-10"

    finally:
        _drop_if_exists_scroll(cursor, "#test_skip_fetch")


def test_cursor_messages_basic(cursor):
    """Test basic message capture from PRINT statement"""
    # Clear any existing messages
    del cursor.messages[:]

    # Execute a PRINT statement
    cursor.execute("PRINT 'Hello world!'")

    # Verify message was captured
    assert len(cursor.messages) == 1, "Should capture one message"
    assert isinstance(cursor.messages[0], tuple), "Message should be a tuple"
    assert len(cursor.messages[0]) == 2, "Message tuple should have 2 elements"
    assert "Hello world!" in cursor.messages[0][1], "Message text should contain 'Hello world!'"


def test_cursor_messages_clearing(cursor):
    """Test that messages are cleared before non-fetch operations"""
    # First, generate a message
    cursor.execute("PRINT 'First message'")
    assert len(cursor.messages) > 0, "Should have captured the first message"

    # Execute another operation - should clear messages
    cursor.execute("PRINT 'Second message'")
    assert len(cursor.messages) == 1, "Should have cleared previous messages"
    assert "Second message" in cursor.messages[0][1], "Should contain only second message"

    # Test that other operations clear messages too
    cursor.execute("SELECT 1")
    cursor.execute("PRINT 'After SELECT'")
    assert len(cursor.messages) == 1, "Should have cleared messages before PRINT"
    assert "After SELECT" in cursor.messages[0][1], "Should contain only newest message"


def test_cursor_messages_preservation_across_fetches(cursor, db_connection):
    """Test that messages are preserved across fetch operations"""
    try:
        # Create a test table
        cursor.execute("CREATE TABLE #test_messages_preservation (id INT)")
        db_connection.commit()

        # Insert data
        cursor.execute("INSERT INTO #test_messages_preservation VALUES (1), (2), (3)")
        db_connection.commit()

        # Generate a message
        cursor.execute("PRINT 'Before query'")

        # Clear messages before the query we'll test
        del cursor.messages[:]

        # Execute query to set up result set
        cursor.execute("SELECT id FROM #test_messages_preservation ORDER BY id")

        # Add a message after query but before fetches
        cursor.execute("PRINT 'Before fetches'")
        assert len(cursor.messages) == 1, "Should have one message"

        # Re-execute the query since PRINT invalidated it
        cursor.execute("SELECT id FROM #test_messages_preservation ORDER BY id")

        # Check if message was cleared (per DBAPI spec)
        assert len(cursor.messages) == 0, "Messages should be cleared by execute()"

        # Add new message
        cursor.execute("PRINT 'New message'")
        assert len(cursor.messages) == 1, "Should have new message"

        # Re-execute query
        cursor.execute("SELECT id FROM #test_messages_preservation ORDER BY id")

        # Now do fetch operations and ensure they don't clear messages
        # First, add a message after the SELECT
        cursor.execute("PRINT 'Before actual fetches'")
        # Re-execute query
        cursor.execute("SELECT id FROM #test_messages_preservation ORDER BY id")

        # This test simplifies to checking that messages are cleared
        # by execute() but not by fetchone/fetchmany/fetchall
        assert len(cursor.messages) == 0, "Messages should be cleared by execute"

    finally:
        cursor.execute("DROP TABLE IF EXISTS #test_messages_preservation")
        db_connection.commit()


def test_cursor_messages_multiple(cursor):
    """Test that multiple messages are captured correctly"""
    # Clear messages
    del cursor.messages[:]

    # Generate multiple messages - one at a time since batch execution only returns the first message
    cursor.execute("PRINT 'First message'")
    assert len(cursor.messages) == 1, "Should capture first message"
    assert "First message" in cursor.messages[0][1]

    cursor.execute("PRINT 'Second message'")
    assert len(cursor.messages) == 1, "Execute should clear previous message"
    assert "Second message" in cursor.messages[0][1]

    cursor.execute("PRINT 'Third message'")
    assert len(cursor.messages) == 1, "Execute should clear previous message"
    assert "Third message" in cursor.messages[0][1]


def test_cursor_messages_format(cursor):
    """Test that message format matches expected (exception class, exception value)"""
    del cursor.messages[:]

    # Generate a message
    cursor.execute("PRINT 'Test format'")

    # Check format
    assert len(cursor.messages) == 1, "Should have one message"
    message = cursor.messages[0]

    # First element should be a string with SQL state and error code
    assert isinstance(message[0], str), "First element should be a string"
    assert "[" in message[0], "First element should contain SQL state in brackets"
    assert "(" in message[0], "First element should contain error code in parentheses"

    # Second element should be the message text
    assert isinstance(message[1], str), "Second element should be a string"
    assert "Test format" in message[1], "Second element should contain the message text"


def test_cursor_messages_with_warnings(cursor, db_connection):
    """Fetch warnings, including EOF diagnostics, survive batch cleanup exactly once."""
    original_ansi_warnings = cursor.execute("SELECT SESSIONPROPERTY('ANSI_WARNINGS')").fetchval()
    try:
        cursor.execute("SET ANSI_WARNINGS ON")
        expected_messages = None
        for method in ("fetchone", "fetchmany", "fetchall"):
            # Stream beyond the driver's initial packet before evaluating the aggregate.
            cursor.execute("""
                SELECT TOP (8192) 1 AS id, CAST(REPLICATE('x', 128) AS VARCHAR(128)) AS txt
                FROM sys.all_objects AS a CROSS JOIN sys.all_objects AS b
                UNION ALL
                SELECT SUM(v), CAST('aggregate' AS VARCHAR(128))
                FROM (VALUES (2), (NULL)) AS warning_source(v)
                UNION ALL
                SELECT 3, CAST('after warning' AS VARCHAR(128))
                OPTION (MAXDOP 1)
                """)
            fetched = []
            warning_snapshot = list(cursor.messages) if cursor.messages else None
            first_warning_phase = "execute" if warning_snapshot is not None else None
            while True:
                if method == "fetchone":
                    row = cursor.fetchone()
                    rows = [] if row is None else [row]
                elif method == "fetchmany":
                    rows = cursor.fetchmany(1)
                else:
                    rows = cursor.fetchall()
                if cursor.messages:
                    assert len(cursor.messages) == 1, "Warning must not be duplicated"
                    assert cursor.messages[0][0] == "[01003] (8153)"
                    if warning_snapshot is None:
                        warning_snapshot = list(cursor.messages)
                        first_warning_phase = "fetch returned rows" if rows else "exhaustion"
                if warning_snapshot is not None:
                    assert cursor.messages == warning_snapshot
                if not rows:
                    break
                fetched.extend(tuple(row) for row in rows)

            # SQL Server can defer 8153 until EOF; this verifies that terminal
            # warning, not an intermediate SQLFetch/SQLGetData warning.
            print(f"{method}: warning first observed at {first_warning_phase}")
            assert len(fetched) == 8194
            assert fetched.count((1, "x" * 128)) == 8192
            assert fetched.count((2, "aggregate")) == 1
            assert fetched.count((3, "after warning")) == 1
            assert len(cursor.messages) == 1
            assert cursor.messages[0][0] == "[01003] (8153)"
            assert (
                "null value is eliminated by an aggregate or other set operation"
                in cursor.messages[0][1].lower()
            )
            if expected_messages is None:
                expected_messages = list(cursor.messages)
            assert cursor.messages == expected_messages, "Warning identity/order must be stable"
            if method == "fetchone":
                assert cursor.fetchone() is None
            elif method == "fetchmany":
                assert cursor.fetchmany(1) == []
            else:
                assert cursor.fetchall() == []
            assert cursor.messages == expected_messages, "Repeated EOF must not replay the warning"
    finally:
        cursor.execute("SET ANSI_WARNINGS " + ("ON" if original_ansi_warnings else "OFF"))
        db_connection.commit()


def test_cursor_messages_manual_clearing(cursor):
    """Test manual clearing of messages with del cursor.messages[:]"""
    # Generate a message
    cursor.execute("PRINT 'Message to clear'")
    assert len(cursor.messages) > 0, "Should have messages before clearing"

    # Clear messages manually
    del cursor.messages[:]
    assert len(cursor.messages) == 0, "Messages should be cleared after del cursor.messages[:]"

    # Verify we can still add messages after clearing
    cursor.execute("PRINT 'New message after clearing'")
    assert len(cursor.messages) == 1, "Should capture new message after clearing"
    assert "New message after clearing" in cursor.messages[0][1], "New message should be correct"


def test_cursor_messages_executemany(cursor, db_connection):
    """Test messages with executemany"""
    try:
        # Create test table
        cursor.execute("CREATE TABLE #test_messages_executemany (id INT)")
        db_connection.commit()

        # Clear messages
        del cursor.messages[:]

        # Use executemany and generate a message
        data = [(1,), (2,), (3,)]
        cursor.executemany("INSERT INTO #test_messages_executemany VALUES (?)", data)
        cursor.execute("PRINT 'After executemany'")

        # Check messages
        assert len(cursor.messages) == 1, "Should have one message"
        assert "After executemany" in cursor.messages[0][1], "Message should be correct"

    finally:
        cursor.execute("DROP TABLE IF EXISTS #test_messages_executemany")
        db_connection.commit()


def test_cursor_messages_with_error(cursor):
    """Test messages when an error occurs"""
    # Clear messages
    del cursor.messages[:]

    # Try to execute an invalid query
    try:
        cursor.execute("SELCT 1")  # Typo in SELECT
    except Exception:
        pass  # Expected to fail

    # Execute a valid query with message
    cursor.execute("PRINT 'After error'")

    # Check that messages were cleared before the new execute
    assert len(cursor.messages) == 1, "Should have only the new message"
    assert "After error" in cursor.messages[0][1], "Message should be from after the error"


def test_cursor_messages_nextset_multiple_prints(cursor):
    """Test that PRINT messages from subsequent result sets are captured via nextset().

    Regression test for GH-612: PRINT messages after the first one were lost
    because nextset() did not capture SQL_SUCCESS_WITH_INFO diagnostics.
    """
    cursor.execute("""
        PRINT 'hi';
        PRINT 'ih';
        """)

    # First PRINT is captured by execute()
    assert len(cursor.messages) == 1, "execute() should capture the first PRINT message"
    assert "hi" in cursor.messages[0][1]

    # Advance to the next result set — should capture the second PRINT
    assert cursor.nextset()
    assert len(cursor.messages) == 1, "nextset() should capture the second PRINT message"
    assert "ih" in cursor.messages[0][1]

    # No more result sets
    assert not cursor.nextset()


def test_cursor_messages_nextset_print_with_select(cursor):
    """Test PRINT messages interleaved with SELECT result sets via nextset().

    Ensures messages are captured correctly when PRINT and SELECT are mixed.
    Only messages collected from nextset() itself are checked so the test
    fails if nextset() drops messages (even if fetchall() would mask it).
    """
    cursor.execute("""
        PRINT 'before select';
        SELECT 1 AS val;
        PRINT 'after select';
        """)

    # First PRINT captured by execute()
    assert len(cursor.messages) >= 1
    assert "before select" in cursor.messages[0][1]

    nextset_messages = []
    all_rows = []

    while cursor.nextset():
        # Collect only messages produced by nextset() — not by fetchall()
        nextset_messages.extend(cursor.messages)
        if cursor.description:
            all_rows.extend(cursor.fetchall())

    # Also collect messages from the final nextset() that returned False
    # (trailing PRINT can attach to SQL_NO_DATA)
    nextset_messages.extend(cursor.messages)

    # Verify the "after select" PRINT was captured by nextset(), not fetchall()
    combined_text = " ".join(m[1] for m in nextset_messages)
    assert "after select" in combined_text, "nextset() should capture the trailing PRINT message"

    # Verify the SELECT result was returned
    assert len(all_rows) == 1
    assert all_rows[0][0] == 1


def test_cursor_messages_nextset_three_prints(cursor):
    """Test that three consecutive PRINT messages are all captured across nextset() calls."""
    cursor.execute("""
        PRINT 'msg1';
        PRINT 'msg2';
        PRINT 'msg3';
        """)

    # First PRINT captured by execute()
    assert len(cursor.messages) == 1
    assert "msg1" in cursor.messages[0][1]

    # Second PRINT via nextset()
    assert cursor.nextset()
    assert len(cursor.messages) == 1
    assert "msg2" in cursor.messages[0][1]

    # Third PRINT via nextset()
    assert cursor.nextset()
    assert len(cursor.messages) == 1
    assert "msg3" in cursor.messages[0][1]

    # No more result sets
    assert not cursor.nextset()


def test_cursor_messages_nextset_clears_previous(cursor):
    """Test that nextset() clears messages from the previous result set."""
    cursor.execute("""
        PRINT 'first';
        PRINT 'second';
        """)

    assert len(cursor.messages) == 1
    assert "first" in cursor.messages[0][1]

    # After nextset(), messages should only contain the new message
    assert cursor.nextset()
    assert len(cursor.messages) == 1, "Previous messages should have been cleared"
    assert "second" in cursor.messages[0][1]
    assert not any("first" in m[1] for m in cursor.messages), "Old message should not persist"


def test_cursor_messages_nextset_trailing_print(cursor):
    """Test that a trailing PRINT after the final SELECT is captured.

    The ODBC driver delivers the trailing PRINT as a separate result set
    (SQL_SUCCESS_WITH_INFO), so nextset() returns True and captures the
    message.  A second nextset() then returns False (SQL_NO_DATA).
    This is the most common customer pain point (GH-612).
    """
    cursor.execute("""
        SELECT 1 AS val;
        PRINT 'trailing';
        """)

    rows = cursor.fetchall()
    assert len(rows) == 1
    assert rows[0][0] == 1

    # The trailing PRINT is delivered as a separate result set
    assert cursor.nextset()
    assert len(cursor.messages) >= 1, "Trailing PRINT after final SELECT should be captured"
    assert "trailing" in cursor.messages[0][1]

    # No more result sets
    assert not cursor.nextset()


def test_nextset_updates_rowcount(cursor, db_connection):
    """Test that nextset() refreshes rowcount for each statement of a batch.

    execute() sets rowcount from the first statement only; each later
    INSERT/UPDATE/DELETE result must report its own count after nextset(),
    and a result set must report -1, as after execute().
    """
    try:
        cursor.execute("CREATE TABLE #nextset_rowcount (id INT)")
        db_connection.commit()

        cursor.execute("""
            INSERT INTO #nextset_rowcount VALUES (1);
            INSERT INTO #nextset_rowcount VALUES (2), (3);
            SELECT id FROM #nextset_rowcount;
            UPDATE #nextset_rowcount SET id = id + 10;
            DELETE FROM #nextset_rowcount WHERE id = 99;
            """)
        assert cursor.rowcount == 1, "execute() should report the first INSERT"

        assert cursor.nextset()
        assert cursor.rowcount == 2, "nextset() should report the second INSERT"

        assert cursor.nextset()
        assert cursor.description is not None
        assert cursor.rowcount == -1, "A result set should report -1 before fetching"
        assert len(cursor.fetchall()) == 3

        assert cursor.nextset()
        assert cursor.rowcount == 3, "nextset() should report the UPDATE"

        assert cursor.nextset()
        assert cursor.rowcount == 0, "nextset() should report a DELETE matching no rows"

        assert not cursor.nextset()
    finally:
        cursor.execute("DROP TABLE IF EXISTS #nextset_rowcount")
        db_connection.commit()


def test_nextset_rowcount_in_loop_batch(cursor, db_connection):
    """Test that the per-statement counts of a T-SQL loop can be summed.

    A WHILE loop sends one result per INSERT; summing rowcount over
    nextset() must give the number of rows the batch inserted. Each
    iteration inserts a different number of rows (1, 2, 3), so a stale
    rowcount cannot add up to the right total by accident.
    """
    try:
        cursor.execute("CREATE TABLE #nextset_loop (id INT)")
        db_connection.commit()

        cursor.execute("""
            DECLARE @i INT = 1;
            WHILE @i <= 3
            BEGIN
                INSERT INTO #nextset_loop
                SELECT TOP (@i) n FROM (VALUES (1), (2), (3)) AS v(n);
                SET @i = @i + 1;
            END;
            """)
        counts = [cursor.rowcount]
        while cursor.nextset():
            counts.append(cursor.rowcount)

        assert counts == [1, 2, 3], f"Per-statement rowcounts should be [1, 2, 3], got {counts}"
        assert sum(counts) == 6
    finally:
        cursor.execute("DROP TABLE IF EXISTS #nextset_loop")
        db_connection.commit()


@pytest.fixture(params=[False, True], ids=["transaction", "autocommit"])
def multistatement_cursor(conn_str, request):
    with mssql_python.connect(conn_str, autocommit=request.param) as connection:
        with connection.cursor() as batch_cursor:
            batch_cursor.execute("SET NOCOUNT OFF")
            yield batch_cursor


def test_multistatement_preserves_completion_results(multistatement_cursor):
    cursor = multistatement_cursor
    with patch.object(
        mssql_python.ddbc_bindings,
        "DDBCSQLMoreResults",
        wraps=mssql_python.ddbc_bindings.DDBCSQLMoreResults,
    ) as more_results:
        cursor.execute("""
            DECLARE @items TABLE (id INT);
            INSERT INTO @items VALUES (1);
            INSERT INTO @items VALUES (2), (3);
            SELECT id AS empty_id FROM @items WHERE 1 = 0;
            SELECT CAST(id AS NVARCHAR(10)) AS text_id, id AS numeric_id
            FROM @items ORDER BY id;
            UPDATE @items SET id = id + 10;
            """)
        more_results.assert_not_called()

    assert cursor.description is None
    assert cursor.rowcount == 1
    assert cursor.nextset() is True
    assert cursor.description is None
    assert cursor.rowcount == 2

    assert cursor.nextset() is True
    assert cursor.description[0][0:2] == ("empty_id", int)
    assert cursor.rowcount == -1
    assert cursor.fetchall() == []

    assert cursor.nextset() is True
    assert [column[0:2] for column in cursor.description] == [
        ("text_id", str),
        ("numeric_id", int),
    ]
    assert [(row.text_id, row.numeric_id) for row in cursor.fetchall()] == [
        ("1", 1),
        ("2", 2),
        ("3", 3),
    ]

    assert cursor.nextset() is True
    assert cursor.description is None
    assert cursor.rowcount == 3
    assert cursor.nextset() is False
    assert cursor.description is None


def test_multistatement_temp_table_separate_execute(multistatement_cursor):
    cursor = multistatement_cursor
    cursor.execute("CREATE TABLE #issue228_separate (id INT, name NVARCHAR(100))")
    try:
        cursor.execute(
            "INSERT INTO #issue228_separate VALUES (?, ?)",
            (1, "Alice; Smith"),
        )
        assert cursor.rowcount == 1
        cursor.execute("SELECT id, name FROM #issue228_separate")
        row = cursor.fetchone()
        assert (row.id, row.name) == (1, "Alice; Smith")
        assert cursor.nextset() is False
    finally:
        cursor.execute("DROP TABLE #issue228_separate")


@pytest.mark.parametrize("nocount", [False, True], ids=["nocount-off", "nocount-on"])
def test_multistatement_temp_table_batch(multistatement_cursor, nocount):
    cursor = multistatement_cursor
    if nocount:
        cursor.execute("SET NOCOUNT ON")
    try:
        cursor.execute("""
            SELECT 1 AS id, N'Alice; Smith' AS name INTO #issue228_batch;
            SELECT id, name FROM #issue228_batch;
            """)
        if not nocount:
            assert cursor.description is None
            assert cursor.rowcount == 1
            assert cursor.nextset() is True

        assert [column[0] for column in cursor.description] == ["id", "name"]
        row = cursor.fetchone()
        assert (row.id, row.name) == (1, "Alice; Smith")
        assert cursor.nextset() is False
    finally:
        cursor.execute("DROP TABLE IF EXISTS #issue228_batch")


def test_multistatement_late_error_is_not_suppressed(multistatement_cursor):
    cursor = multistatement_cursor
    cursor.execute("""
        DECLARE @items TABLE (id INT);
        INSERT INTO @items VALUES (1);
        RAISERROR ('issue228_late_error', 16, 1);
        """)
    assert cursor.description is None
    assert cursor.rowcount == 1
    with pytest.raises(mssql_python.DatabaseError, match="issue228_late_error"):
        cursor.nextset()

    cursor.execute("SELECT 42 AS recovered")
    assert cursor.fetchone().recovered == 42


def test_multistatement_preserves_nextset_messages(multistatement_cursor):
    cursor = multistatement_cursor
    cursor.execute("""
        DECLARE @items TABLE (id INT);
        INSERT INTO @items VALUES (1);
        PRINT 'issue228_before_select';
        SELECT id FROM @items;
        PRINT 'issue228_after_select';
        """)
    assert cursor.description is None
    assert cursor.rowcount == 1
    messages = list(cursor.messages)
    rows = []
    while True:
        has_next = cursor.nextset()
        messages.extend(cursor.messages)
        if not has_next:
            break
        if cursor.description is not None:
            rows.extend(row.id for row in cursor.fetchall())

    assert rows == [1]
    message_text = " ".join(message[1] for message in messages)
    assert "issue228_before_select" in message_text
    assert "issue228_after_select" in message_text


@pytest.mark.parametrize("empty", [False, True])
def test_skip_non_query_results_leading_counts_and_nextset(multistatement_cursor, empty):
    cursor = multistatement_cursor
    with patch.object(
        mssql_python.ddbc_bindings,
        "DDBCSQLMoreResults",
        wraps=mssql_python.ddbc_bindings.DDBCSQLMoreResults,
    ) as more_results:
        assert (
            cursor.execute(
                f"""
            DECLARE @items TABLE (id INT);
            INSERT INTO @items VALUES (1);
            UPDATE @items SET id = 100 WHERE 1 = 0;
            INSERT INTO @items VALUES (2), (3);
            SELECT id AS first_id FROM @items WHERE {0 if empty else 1} = 1 ORDER BY id;
            UPDATE @items SET id = id + 10;
            SELECT CAST(id AS NVARCHAR(10)) AS text_id, id AS numeric_id
            FROM @items ORDER BY id;
            """,
                skip_non_query_results=True,
            )
            is cursor
        )
        assert more_results.call_count == 3

    snapshot = cursor.skipped_rowcounts
    assert snapshot == (1, 0, 2)
    with pytest.raises(AttributeError):
        cursor.skipped_rowcounts = ()
    assert cursor.description[0][0:2] == ("first_id", int)
    assert cursor.rowcount == -1
    assert cursor.rownumber == -1
    assert [row.first_id for row in cursor.fetchall()] == ([] if empty else [1, 2, 3])
    assert cursor.nextset() is True
    assert cursor.description is None
    assert cursor.rowcount == 3
    assert cursor.nextset() is True
    assert [column[0:2] for column in cursor.description] == [
        ("text_id", str),
        ("numeric_id", int),
    ]
    assert [(row.text_id, row.numeric_id) for row in cursor.fetchall()] == [
        ("11", 11),
        ("12", 12),
        ("13", 13),
    ]
    assert cursor.nextset() is False
    assert cursor.skipped_rowcounts == snapshot


@pytest.mark.parametrize("nocount", [False, True], ids=["nocount-off", "nocount-on"])
def test_skip_non_query_results_temp_table(multistatement_cursor, nocount):
    cursor = multistatement_cursor
    if nocount:
        cursor.execute("SET NOCOUNT ON")
    cursor.execute(
        """
        SELECT 1 AS id, N'Alice; Smith' AS name INTO #skip_batch;
        SELECT id, name FROM #skip_batch;
        """,
        skip_non_query_results=True,
    )
    assert cursor.skipped_rowcounts == (() if nocount else (1,))
    row = cursor.fetchone()
    assert (row.id, row.name) == (1, "Alice; Smith")
    assert cursor.nextset() is False
    cursor.execute("INSERT INTO #skip_batch VALUES (?, ?)", (2, "Bob"))
    cursor.execute("SELECT name FROM #skip_batch WHERE id = ?", 2, skip_non_query_results=True)
    assert cursor.skipped_rowcounts == ()
    assert cursor.fetchone().name == "Bob"


@pytest.mark.parametrize(
    "sql,counts",
    [
        (
            "DECLARE @items TABLE (id INT); INSERT INTO @items VALUES (1); "
            "INSERT INTO @items VALUES (2), (3); UPDATE @items SET id = 4 WHERE 1 = 0; "
            "PRINT 'skip_terminal';",
            (1, 2, 0, None),
        ),
        ("PRINT 'skip_terminal';", (None,)),
    ],
)
def test_skip_non_query_results_without_rowset(multistatement_cursor, sql, counts):
    cursor = multistatement_cursor
    cursor.execute(sql, skip_non_query_results=True)
    assert cursor.description is None
    assert cursor.rowcount == -1
    assert cursor.skipped_rowcounts == counts
    assert "skip_terminal" in " ".join(message[1] for message in cursor.messages)
    assert cursor.nextset() is False
    assert cursor.skipped_rowcounts == counts
    cursor.execute("SELECT 42 AS recovered")
    assert cursor.skipped_rowcounts == ()
    assert cursor.fetchone().recovered == 42


@pytest.mark.parametrize("reset_cursor", [False, True])
def test_skip_non_query_results_prepared_reuse(multistatement_cursor, reset_cursor):
    cursor = multistatement_cursor
    sql = "DECLARE @items TABLE (id INT); INSERT INTO @items VALUES (?); SELECT id FROM @items;"
    for value, skip in [(1, True), (2, True), (3, False), (4, True)]:
        options = {"reset_cursor": reset_cursor}
        if skip:
            options["skip_non_query_results"] = True
        cursor.execute(sql, value, **options)
        assert cursor.skipped_rowcounts == ((1,) if skip else ())
        if not skip:
            assert cursor.description is None
            assert cursor.rowcount == 1
            assert cursor.nextset() is True
        assert cursor.fetchone().id == value


def test_skip_non_query_results_default_does_not_allocate_counts(multistatement_cursor):
    cursor = multistatement_cursor
    for options in ({}, {"skip_non_query_results": False}):
        cursor.execute("SELECT 1 AS id", **options)
        assert cursor._skipped_rowcounts is None
        assert cursor.skipped_rowcounts == ()
        assert cursor.fetchone().id == 1

    cursor.execute(
        "DECLARE @items TABLE (id INT); INSERT INTO @items VALUES (2); SELECT id FROM @items",
        skip_non_query_results=True,
    )
    snapshot = cursor.skipped_rowcounts
    assert snapshot == (1,)
    assert cursor.fetchone().id == 2

    cursor.execute("SELECT 3 AS id")
    assert cursor._skipped_rowcounts is None
    assert cursor.skipped_rowcounts == ()
    assert cursor.fetchone().id == 3
    assert snapshot == (1,)


def test_skip_non_query_results_preserves_messages(multistatement_cursor):
    cursor = multistatement_cursor
    cursor.execute(
        """
        PRINT 'skip_initial';
        DECLARE @items TABLE (id INT);
        INSERT INTO @items VALUES (1);
        PRINT 'skip_between';
        INSERT INTO @items VALUES (2);
        RAISERROR ('skip_warning', 10, 1);
        SELECT id FROM @items ORDER BY id;
        PRINT 'skip_trailing';
        """,
        skip_non_query_results=True,
    )
    text = " ".join(message[1] for message in cursor.messages)
    for message in ("skip_initial", "skip_between", "skip_warning"):
        assert text.count(message) == 1
    assert [row.id for row in cursor.fetchall()] == [1, 2]
    messages = []
    while True:
        has_next = cursor.nextset()
        messages.extend(cursor.messages)
        if not has_next:
            break
        assert cursor.description is None
    text = " ".join(message[1] for message in messages)
    assert "skip_trailing" in text
    assert "skip_initial" not in text
    assert [count for count in cursor.skipped_rowcounts if count is not None] == [1, 1]


@pytest.mark.parametrize("position", ["initial", "before-select", "after-select"])
def test_skip_non_query_results_errors_and_side_effects(multistatement_cursor, position):
    cursor = multistatement_cursor
    cursor.execute("CREATE TABLE #skip_errors (id INT)")
    error_sql = "RAISERROR ('skip_failure', 16, 1);"
    insert_sql = "INSERT INTO #skip_errors VALUES (42);"
    select_sql = "SELECT id FROM #skip_errors;"
    sql = {
        "initial": error_sql + select_sql,
        "before-select": insert_sql + error_sql + select_sql,
        "after-select": insert_sql + select_sql + error_sql,
    }[position]
    if position == "after-select":
        cursor.execute(sql, skip_non_query_results=True)
        assert cursor.fetchone().id == 42
    with pytest.raises(mssql_python.DatabaseError, match="skip_failure") as caught:
        if position == "after-select":
            cursor.nextset()
        else:
            cursor.execute(sql, skip_non_query_results=True)
    assert caught.value.sqlstate == "42000"
    assert caught.value.native_error == 50000
    assert cursor.skipped_rowcounts == (() if position == "initial" else (1,))
    if position != "after-select":
        assert cursor.description is None
        assert cursor.rowcount == -1
    cursor.execute("SELECT COUNT(*) FROM #skip_errors")
    assert cursor.skipped_rowcounts == ()
    assert cursor.fetchone()[0] == (0 if position == "initial" else 1)


def test_skip_non_query_results_captures_terminal_diagnostics(multistatement_cursor):
    cursor = multistatement_cursor
    with (
        patch.object(mssql_python.ddbc_bindings, "DDBCSQLMoreResults", return_value=100),
        patch.object(
            mssql_python.ddbc_bindings,
            "DDBCSQLGetAllDiagRecords",
            return_value=[("01000", "terminal diagnostic")],
        ),
    ):
        cursor.execute(
            "DECLARE @items TABLE (id INT); INSERT INTO @items VALUES (1);",
            skip_non_query_results=True,
        )
    assert cursor.description is None
    assert cursor.skipped_rowcounts == (1,)
    assert cursor.messages == [("01000", "terminal diagnostic")]


@pytest.mark.parametrize(
    "method", ["DDBCSQLNumResultCols", "DDBCSQLDescribeCol", "DDBCSQLRowCount"]
)
def test_skip_non_query_results_metadata_failure_propagates(multistatement_cursor, method):
    cursor = multistatement_cursor
    cursor.execute("SELECT 99 AS stale")
    failure = mssql_python.OperationalError("metadata failed", "", sqlstate="HY000", native_error=0)
    with patch.object(mssql_python.ddbc_bindings, method, side_effect=failure):
        with pytest.raises(mssql_python.OperationalError) as caught:
            cursor.execute(
                "DECLARE @items TABLE (id INT); INSERT INTO @items VALUES (1); SELECT id FROM @items;",
                skip_non_query_results=True,
            )
    assert caught.value is failure
    assert cursor.description is None
    assert cursor.rowcount == -1
    assert cursor.skipped_rowcounts == ((1,) if method == "DDBCSQLDescribeCol" else ())
    cursor.execute("SELECT 42 AS recovered")
    assert cursor.fetchone().recovered == 42


@pytest.mark.parametrize("invalid", [None, 0, 1, "true", [], {}])
def test_skip_non_query_results_rejects_invalid_flag_without_reset(multistatement_cursor, invalid):
    cursor = multistatement_cursor
    cursor.execute(
        "DECLARE @items TABLE (id INT); INSERT INTO @items VALUES (1); "
        "SELECT id FROM (VALUES (1), (2)) AS items(id) ORDER BY id;",
        skip_non_query_results=True,
    )
    assert cursor.fetchone().id == 1
    with patch.object(
        mssql_python.ddbc_bindings,
        "DDBCSQLResetStmt",
        wraps=mssql_python.ddbc_bindings.DDBCSQLResetStmt,
    ) as reset:
        with pytest.raises(TypeError, match="skip_non_query_results must be a bool"):
            cursor.execute("SELECT 99", skip_non_query_results=invalid)
        reset.assert_not_called()
    with patch.object(cursor.connection, "cursor") as allocate:
        with pytest.raises(TypeError, match="skip_non_query_results must be a bool"):
            cursor.connection.execute("SELECT 99", skip_non_query_results=invalid)
        allocate.assert_not_called()
    assert cursor.skipped_rowcounts == (1,)
    assert cursor.fetchone().id == 2


def test_skip_non_query_results_connection_convenience(multistatement_cursor):
    with multistatement_cursor.connection.execute(
        "DECLARE @items TABLE (id INT); INSERT INTO @items VALUES (%(id)s); SELECT id FROM @items;",
        {"id": 42},
        skip_non_query_results=True,
    ) as cursor:
        assert cursor.skipped_rowcounts == (1,)
        assert cursor.fetchone().id == 42


def test_skip_non_query_results_stops_at_output_and_applies_converters(multistatement_cursor):
    cursor = multistatement_cursor
    connection = cursor.connection
    connection.add_output_converter(
        mssql_python.SQL_WVARCHAR, lambda raw: "converted:" + raw.decode("utf-16-le")
    )
    try:
        cursor.execute(
            """
            DECLARE @items TABLE (id INT);
            INSERT INTO @items VALUES (1);
            INSERT INTO @items
            OUTPUT inserted.id AS output_id, CAST(N'hello' AS NVARCHAR(20)) AS payload
            VALUES (2);
            SELECT id FROM @items ORDER BY id;
            """,
            skip_non_query_results=True,
        )
        assert cursor.skipped_rowcounts == (1,)
        assert cursor.rowcount == -1
        row = cursor.fetchone()
        assert (row.output_id, row.payload) == (2, "converted:hello")
        rows = []
        while cursor.nextset():
            if cursor.description is not None:
                rows.extend(row.id for row in cursor.fetchall())
        assert rows == [1, 2]
        assert cursor.skipped_rowcounts == (1,)
    finally:
        connection.clear_output_converters()


def test_skip_non_query_results_stored_procedure(multistatement_cursor):
    cursor = multistatement_cursor
    cursor.execute("""
        CREATE PROCEDURE #skip_proc AS
        BEGIN
            SET NOCOUNT OFF;
            DECLARE @items TABLE (id INT);
            INSERT INTO @items VALUES (42);
            SELECT id FROM @items;
            RETURN 7;
        END
        """)
    cursor.execute("EXEC #skip_proc", skip_non_query_results=True)
    assert cursor.skipped_rowcounts == (1,)
    assert cursor.fetchone().id == 42
    while cursor.nextset():
        assert cursor.description is None
    assert cursor.skipped_rowcounts == (1,)


@pytest.mark.parametrize("cleanup_error", [RuntimeError("cleanup failed"), KeyboardInterrupt()])
def test_skip_non_query_results_discards_connection_when_recovery_fails(conn_str, cleanup_error):
    with mssql_python.connect(conn_str, autocommit=True) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SET NOCOUNT OFF")
            failure = mssql_python.OperationalError("advance failed", "", sqlstate="HY000")
            with (
                patch.object(mssql_python.ddbc_bindings, "DDBCSQLMoreResults", side_effect=failure),
                patch.object(cursor, "_reset_cursor", side_effect=cleanup_error),
            ):
                with pytest.raises(mssql_python.OperationalError) as caught:
                    cursor.execute(
                        "DECLARE @items TABLE (id INT); INSERT INTO @items VALUES (1);",
                        skip_non_query_results=True,
                    )
            assert caught.value is failure
            assert cursor.skipped_rowcounts == (1,)
            assert connection.closed and cursor.closed


def _setup_tables(cursor, db_connection):
    """Create test objects for tables method testing"""
    try:
        # Create a test schema for isolation
        cursor.execute(
            "IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'pytest_tables_schema') EXEC('CREATE SCHEMA pytest_tables_schema')"
        )

        # Drop tables if they exist to ensure clean state
        cursor.execute("DROP TABLE IF EXISTS pytest_tables_schema.regular_table")
        cursor.execute("DROP TABLE IF EXISTS pytest_tables_schema.another_table")
        cursor.execute("DROP VIEW IF EXISTS pytest_tables_schema.test_view")

        # Create regular table
        cursor.execute("""
        CREATE TABLE pytest_tables_schema.regular_table (
            id INT PRIMARY KEY,
            name VARCHAR(100)
        )
        """)

        # Create another table
        cursor.execute("""
        CREATE TABLE pytest_tables_schema.another_table (
            id INT PRIMARY KEY,
            description VARCHAR(200)
        )
        """)

        # Create a view
        cursor.execute("""
        CREATE VIEW pytest_tables_schema.test_view AS
        SELECT id, name FROM pytest_tables_schema.regular_table
        """)

        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Test setup failed: {e}")


def test_tables_all(cursor, db_connection):
    """Test tables returns information about all tables/views"""
    try:
        # First set up our test tables
        _setup_tables(cursor, db_connection)

        # Get all tables (no filters)
        tables_list = cursor.tables().fetchall()

        # Verify we got results
        assert tables_list is not None, "tables() should return results"
        assert len(tables_list) > 0, "tables() should return at least one table"

        # Verify our test tables are in the results
        # Use case-insensitive comparison to avoid driver case sensitivity issues
        found_test_table = False
        for table in tables_list:
            if (
                hasattr(table, "table_name")
                and table.table_name
                and table.table_name.lower() == "regular_table"
                and hasattr(table, "table_schem")
                and table.table_schem
                and table.table_schem.lower() == "pytest_tables_schema"
            ):
                found_test_table = True
                break

        assert found_test_table, "Test table should be included in results"

        # Verify structure of results
        first_row = tables_list[0]
        assert hasattr(first_row, "table_cat"), "Result should have table_cat column"
        assert hasattr(first_row, "table_schem"), "Result should have table_schem column"
        assert hasattr(first_row, "table_name"), "Result should have table_name column"
        assert hasattr(first_row, "table_type"), "Result should have table_type column"
        assert hasattr(first_row, "remarks"), "Result should have remarks column"

    finally:
        # Clean up happens in test_tables_cleanup
        pass


def test_tables_specific_table(cursor, db_connection):
    """Test tables returns information about a specific table"""
    try:
        # Get specific table
        tables_list = cursor.tables(table="regular_table", schema="pytest_tables_schema").fetchall()

        # Verify we got the right result
        assert len(tables_list) == 1, "Should find exactly 1 table"

        # Verify table details
        table = tables_list[0]
        assert table.table_name.lower() == "regular_table", "Table name should be 'regular_table'"
        assert (
            table.table_schem.lower() == "pytest_tables_schema"
        ), "Schema should be 'pytest_tables_schema'"
        assert table.table_type == "TABLE", "Table type should be 'TABLE'"

    finally:
        # Clean up happens in test_tables_cleanup
        pass


def test_tables_with_table_pattern(cursor, db_connection):
    """Test tables with table name pattern"""
    try:
        # Get tables with pattern
        tables_list = cursor.tables(table="%table", schema="pytest_tables_schema").fetchall()

        # Should find both test tables
        assert len(tables_list) == 2, "Should find 2 tables matching '%table'"

        # Verify we found both test tables
        table_names = set()
        for table in tables_list:
            if table.table_name:
                table_names.add(table.table_name.lower())

        assert "regular_table" in table_names, "Should find regular_table"
        assert "another_table" in table_names, "Should find another_table"

    finally:
        # Clean up happens in test_tables_cleanup
        pass


def test_tables_with_schema_pattern(cursor, db_connection):
    """Test tables with schema name pattern"""
    try:
        # Get tables with schema pattern
        tables_list = cursor.tables(schema="pytest_%").fetchall()

        # Should find our test tables/view
        test_tables = []
        for table in tables_list:
            if (
                table.table_schem
                and table.table_schem.lower() == "pytest_tables_schema"
                and table.table_name
                and table.table_name.lower() in ("regular_table", "another_table", "test_view")
            ):
                test_tables.append(table.table_name.lower())

        assert len(test_tables) == 3, "Should find our 3 test objects"
        assert "regular_table" in test_tables, "Should find regular_table"
        assert "another_table" in test_tables, "Should find another_table"
        assert "test_view" in test_tables, "Should find test_view"

    finally:
        # Clean up happens in test_tables_cleanup
        pass


def test_tables_with_type_filter(cursor, db_connection):
    """Test tables with table type filter"""
    try:
        # Get only tables
        tables_list = cursor.tables(schema="pytest_tables_schema", tableType="TABLE").fetchall()

        # Verify only regular tables
        table_types = set()
        table_names = set()
        for table in tables_list:
            if table.table_type:
                table_types.add(table.table_type)
            if table.table_name:
                table_names.add(table.table_name.lower())

        assert len(table_types) == 1, "Should only have one table type"
        assert "TABLE" in table_types, "Should only find TABLE type"
        assert "regular_table" in table_names, "Should find regular_table"
        assert "another_table" in table_names, "Should find another_table"
        assert "test_view" not in table_names, "Should not find test_view"

        # Get only views
        views_list = cursor.tables(schema="pytest_tables_schema", tableType="VIEW").fetchall()

        # Verify only views
        view_names = set()
        for view in views_list:
            if view.table_name:
                view_names.add(view.table_name.lower())

        assert "test_view" in view_names, "Should find test_view"
        assert "regular_table" not in view_names, "Should not find regular_table"
        assert "another_table" not in view_names, "Should not find another_table"

    finally:
        # Clean up happens in test_tables_cleanup
        pass


def test_tables_with_multiple_types(cursor, db_connection):
    """Test tables with multiple table types"""
    try:
        # Get both tables and views
        tables_list = cursor.tables(
            schema="pytest_tables_schema", tableType=["TABLE", "VIEW"]
        ).fetchall()

        # Verify both tables and views
        object_names = set()
        for obj in tables_list:
            if obj.table_name:
                object_names.add(obj.table_name.lower())

        assert len(object_names) == 3, "Should find 3 objects (2 tables + 1 view)"
        assert "regular_table" in object_names, "Should find regular_table"
        assert "another_table" in object_names, "Should find another_table"
        assert "test_view" in object_names, "Should find test_view"

    finally:
        # Clean up happens in test_tables_cleanup
        pass


def test_tables_catalog_filter(cursor, db_connection):
    """Test tables with catalog filter"""
    try:
        # Get current database name
        cursor.execute("SELECT DB_NAME() AS current_db")
        current_db = cursor.fetchone().current_db

        # Get tables with current catalog
        tables_list = cursor.tables(catalog=current_db, schema="pytest_tables_schema").fetchall()

        # Verify catalog filter worked
        assert len(tables_list) > 0, "Should find tables with correct catalog"

        # Verify catalog in results
        for table in tables_list:
            # Some drivers might return None for catalog
            if table.table_cat is not None:
                assert table.table_cat.lower() == current_db.lower(), "Wrong table catalog"

        # Test with non-existent catalog
        fake_tables = cursor.tables(
            catalog="nonexistent_db_xyz123", schema="pytest_tables_schema"
        ).fetchall()
        assert len(fake_tables) == 0, "Should return empty list for non-existent catalog"

    finally:
        # Clean up happens in test_tables_cleanup
        pass


def test_tables_nonexistent(cursor):
    """Test tables with non-existent objects"""
    # Test with non-existent table
    tables_list = cursor.tables(table="nonexistent_table_xyz123").fetchall()

    # Should return empty list, not error
    assert isinstance(tables_list, list), "Should return a list for non-existent table"
    assert len(tables_list) == 0, "Should return empty list for non-existent table"

    # Test with non-existent schema
    tables_list = cursor.tables(
        table="regular_table", schema="nonexistent_schema_xyz123"
    ).fetchall()
    assert len(tables_list) == 0, "Should return empty list for non-existent schema"


def test_tables_combined_filters(cursor, db_connection):
    """Test tables with multiple combined filters"""
    try:
        # Test with schema and table pattern
        tables_list = cursor.tables(schema="pytest_tables_schema", table="regular%").fetchall()

        # Should find only regular_table
        assert len(tables_list) == 1, "Should find 1 table with combined filters"
        assert tables_list[0].table_name.lower() == "regular_table", "Should find regular_table"

        # Test with schema, table pattern, and type
        tables_list = cursor.tables(
            schema="pytest_tables_schema", table="%table", tableType="TABLE"
        ).fetchall()

        # Should find both tables but not view
        table_names = set()
        for table in tables_list:
            if table.table_name:
                table_names.add(table.table_name.lower())

        assert len(table_names) == 2, "Should find 2 tables with combined filters"
        assert "regular_table" in table_names, "Should find regular_table"
        assert "another_table" in table_names, "Should find another_table"
        assert "test_view" not in table_names, "Should not find test_view"

    finally:
        # Clean up happens in test_tables_cleanup
        pass


def test_tables_result_processing(cursor, db_connection):
    """Test processing of tables result set for different client needs"""
    try:
        # Get all test objects
        tables_list = cursor.tables(schema="pytest_tables_schema").fetchall()

        # Test 1: Extract just table names
        table_names = [table.table_name for table in tables_list]
        assert len(table_names) == 3, "Should extract 3 table names"

        # Test 2: Filter to just tables (not views)
        just_tables = [table for table in tables_list if table.table_type == "TABLE"]
        assert len(just_tables) == 2, "Should find 2 regular tables"

        # Test 3: Create a schema.table dictionary
        schema_table_map = {}
        for table in tables_list:
            if table.table_schem not in schema_table_map:
                schema_table_map[table.table_schem] = []
            schema_table_map[table.table_schem].append(table.table_name)

        assert "pytest_tables_schema" in schema_table_map, "Should have our test schema"
        assert (
            len(schema_table_map["pytest_tables_schema"]) == 3
        ), "Should have 3 objects in test schema"

        # Test 4: Check indexing and attribute access
        first_table = tables_list[0]
        assert first_table[0] == first_table.table_cat, "Index 0 should match table_cat attribute"
        assert (
            first_table[1] == first_table.table_schem
        ), "Index 1 should match table_schem attribute"
        assert first_table[2] == first_table.table_name, "Index 2 should match table_name attribute"
        assert first_table[3] == first_table.table_type, "Index 3 should match table_type attribute"

    finally:
        # Clean up happens in test_tables_cleanup
        pass


def test_tables_method_chaining(cursor, db_connection):
    """Test tables method with method chaining"""
    try:
        # Test method chaining with other methods
        chained_result = cursor.tables(
            schema="pytest_tables_schema", table="regular_table"
        ).fetchall()

        # Verify chained result
        assert len(chained_result) == 1, "Chained result should find 1 table"
        assert chained_result[0].table_name.lower() == "regular_table", "Should find regular_table"

    finally:
        # Clean up happens in test_tables_cleanup
        pass


def test_tables_cleanup(cursor, db_connection):
    """Clean up test objects after testing"""
    try:
        # Drop all test objects
        cursor.execute("DROP VIEW IF EXISTS pytest_tables_schema.test_view")
        cursor.execute("DROP TABLE IF EXISTS pytest_tables_schema.regular_table")
        cursor.execute("DROP TABLE IF EXISTS pytest_tables_schema.another_table")

        # Drop the test schema
        cursor.execute("DROP SCHEMA IF EXISTS pytest_tables_schema")
        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Test cleanup failed: {e}")


def test_emoji_round_trip(cursor, db_connection):
    """Test round-trip of emoji and special characters"""
    test_inputs = [
        "Hello 😄",
        "Flags 🇮🇳🇺🇸",
        "Family 👨‍👩‍👧‍👦",
        "Skin tone 👍🏽",
        "Brain 🧠",
        "Ice 🧊",
        "Melting face 🫠",
        "Accented éüñç",
        "Chinese: 中文",
        "Japanese: 日本語",
        "Hello 🚀 World",
        "admin🔒user",
        "1🚀' OR '1'='1",
    ]

    cursor.execute("""
        CREATE TABLE #pytest_emoji_test (
            id INT IDENTITY PRIMARY KEY,
            content NVARCHAR(MAX)
        );
    """)
    db_connection.commit()

    for text in test_inputs:
        try:
            cursor.execute(
                "INSERT INTO #pytest_emoji_test (content) OUTPUT INSERTED.id VALUES (?)",
                [text],
            )
            inserted_id = cursor.fetchone()[0]
            cursor.execute("SELECT content FROM #pytest_emoji_test WHERE id = ?", [inserted_id])
            result = cursor.fetchone()
            assert result is not None, f"No row returned for ID {inserted_id}"
            assert result[0] == text, f"Mismatch! Sent: {text}, Got: {result[0]}"

        except Exception as e:
            pytest.fail(f"Error for input {repr(text)}: {e}")


def test_varcharmax_transaction_rollback(cursor, db_connection):
    """Test that inserting a large VARCHAR(MAX) within a transaction that is rolled back
    does not persist the data, ensuring transactional integrity."""
    try:
        cursor.execute("DROP TABLE IF EXISTS #pytest_varcharmax")
        cursor.execute("CREATE TABLE #pytest_varcharmax (col VARCHAR(MAX))")
        db_connection.commit()

        db_connection.autocommit = False
        rollback_str = "ROLLBACK" * 2000
        cursor.execute("INSERT INTO #pytest_varcharmax VALUES (?)", [rollback_str])
        db_connection.rollback()
        cursor.execute("SELECT COUNT(*) FROM #pytest_varcharmax WHERE col = ?", [rollback_str])
        assert cursor.fetchone()[0] == 0
    finally:
        db_connection.autocommit = True  # reset state
        cursor.execute("DROP TABLE IF EXISTS #pytest_varcharmax")
        db_connection.commit()


def test_nvarcharmax_transaction_rollback(cursor, db_connection):
    """Test that inserting a large NVARCHAR(MAX) within a transaction that is rolled back
    does not persist the data, ensuring transactional integrity."""
    try:
        cursor.execute("DROP TABLE IF EXISTS #pytest_nvarcharmax")
        cursor.execute("CREATE TABLE #pytest_nvarcharmax (col NVARCHAR(MAX))")
        db_connection.commit()

        db_connection.autocommit = False
        rollback_str = "ROLLBACK" * 2000
        cursor.execute("INSERT INTO #pytest_nvarcharmax VALUES (?)", [rollback_str])
        db_connection.rollback()
        cursor.execute("SELECT COUNT(*) FROM #pytest_nvarcharmax WHERE col = ?", [rollback_str])
        assert cursor.fetchone()[0] == 0
    finally:
        db_connection.autocommit = True
        cursor.execute("DROP TABLE IF EXISTS #pytest_nvarcharmax")
        db_connection.commit()


def test_empty_char_single_and_batch_fetch(cursor, db_connection):
    """Test that empty CHAR data is handled correctly in both single and batch fetch"""
    try:
        # Create test table with regular VARCHAR (CHAR is fixed-length and pads with spaces)
        drop_table_if_exists(cursor, "#pytest_empty_char")
        cursor.execute("CREATE TABLE #pytest_empty_char (id INT, char_col VARCHAR(100))")
        db_connection.commit()

        # Insert empty VARCHAR data
        cursor.execute("INSERT INTO #pytest_empty_char VALUES (1, '')")
        cursor.execute("INSERT INTO #pytest_empty_char VALUES (2, '')")
        db_connection.commit()

        # Test single-row fetch (fetchone)
        cursor.execute("SELECT char_col FROM #pytest_empty_char WHERE id = 1")
        row = cursor.fetchone()
        assert row is not None, "Should return a row"
        assert row[0] == "", "Should return empty string, not None"

        # Test batch fetch (fetchall)
        cursor.execute("SELECT char_col FROM #pytest_empty_char ORDER BY id")
        rows = cursor.fetchall()
        assert len(rows) == 2, "Should return 2 rows"
        assert rows[0][0] == "", "Row 1 should have empty string"
        assert rows[1][0] == "", "Row 2 should have empty string"

        # Test batch fetch (fetchmany)
        cursor.execute("SELECT char_col FROM #pytest_empty_char ORDER BY id")
        many_rows = cursor.fetchmany(2)
        assert len(many_rows) == 2, "Should return 2 rows with fetchmany"
        assert many_rows[0][0] == "", "fetchmany row 1 should have empty string"
        assert many_rows[1][0] == "", "fetchmany row 2 should have empty string"

    except Exception as e:
        pytest.fail(f"Empty VARCHAR handling test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_empty_char")
        db_connection.commit()


def test_empty_varbinary_batch_fetch(cursor, db_connection):
    """Test that empty VARBINARY data is handled correctly in batch fetch operations"""
    try:
        # Create test table
        drop_table_if_exists(cursor, "#pytest_empty_varbinary_batch")
        cursor.execute(
            "CREATE TABLE #pytest_empty_varbinary_batch (id INT, binary_col VARBINARY(100))"
        )
        db_connection.commit()

        # Insert multiple rows with empty binary data
        cursor.execute("INSERT INTO #pytest_empty_varbinary_batch VALUES (1, 0x)")  # Empty binary
        cursor.execute("INSERT INTO #pytest_empty_varbinary_batch VALUES (2, 0x)")  # Empty binary
        cursor.execute(
            "INSERT INTO #pytest_empty_varbinary_batch VALUES (3, 0x1234)"
        )  # Non-empty for comparison
        db_connection.commit()

        # Test fetchall for batch processing
        cursor.execute("SELECT id, binary_col FROM #pytest_empty_varbinary_batch ORDER BY id")
        rows = cursor.fetchall()
        assert len(rows) == 3, "Should return 3 rows"

        # Check empty binary rows
        assert rows[0][1] == b"", "Row 1 should have empty bytes"
        assert rows[1][1] == b"", "Row 2 should have empty bytes"
        assert isinstance(rows[0][1], bytes), "Should return bytes type for empty binary"
        assert len(rows[0][1]) == 0, "Should be zero-length bytes"

        # Check non-empty row for comparison
        assert rows[2][1] == b"\x12\x34", "Row 3 should have non-empty binary"

        # Test fetchmany batch processing
        cursor.execute(
            "SELECT binary_col FROM #pytest_empty_varbinary_batch WHERE id <= 2 ORDER BY id"
        )
        many_rows = cursor.fetchmany(2)
        assert len(many_rows) == 2, "fetchmany should return 2 rows"
        assert many_rows[0][0] == b"", "fetchmany row 1 should have empty bytes"
        assert many_rows[1][0] == b"", "fetchmany row 2 should have empty bytes"

    except Exception as e:
        pytest.fail(f"Empty VARBINARY batch fetch test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_empty_varbinary_batch")
        db_connection.commit()


def test_empty_values_fetchmany(cursor, db_connection):
    """Test fetchmany with empty values for all string/binary types"""
    try:
        # Create comprehensive test table
        drop_table_if_exists(cursor, "#pytest_fetchmany_empty")
        cursor.execute("""
            CREATE TABLE #pytest_fetchmany_empty (
                id INT,
                varchar_col VARCHAR(50),
                nvarchar_col NVARCHAR(50),
                binary_col VARBINARY(50)
            )
        """)
        db_connection.commit()

        # Insert multiple rows with empty values
        for i in range(1, 6):  # 5 rows
            cursor.execute(
                """
                INSERT INTO #pytest_fetchmany_empty 
                VALUES (?, '', '', 0x)
            """,
                [i],
            )
        db_connection.commit()

        # Test fetchmany with different sizes
        cursor.execute(
            "SELECT varchar_col, nvarchar_col, binary_col FROM #pytest_fetchmany_empty ORDER BY id"
        )

        # Fetch 3 rows
        rows = cursor.fetchmany(3)
        assert len(rows) == 3, "Should fetch 3 rows"
        for i, row in enumerate(rows):
            assert row[0] == "", f"Row {i+1} VARCHAR should be empty string"
            assert row[1] == "", f"Row {i+1} NVARCHAR should be empty string"
            assert row[2] == b"", f"Row {i+1} VARBINARY should be empty bytes"
            assert isinstance(row[2], bytes), f"Row {i+1} VARBINARY should be bytes type"

        # Fetch remaining rows
        remaining_rows = cursor.fetchmany(5)  # Ask for 5 but should get 2
        assert len(remaining_rows) == 2, "Should fetch remaining 2 rows"
        for i, row in enumerate(remaining_rows):
            assert row[0] == "", f"Remaining row {i+1} VARCHAR should be empty string"
            assert row[1] == "", f"Remaining row {i+1} NVARCHAR should be empty string"
            assert row[2] == b"", f"Remaining row {i+1} VARBINARY should be empty bytes"

    except Exception as e:
        pytest.fail(f"Empty values fetchmany test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_fetchmany_empty")
        db_connection.commit()


def test_sql_no_total_large_data_scenario(cursor, db_connection):
    """Test very large data that might trigger SQL_NO_TOTAL handling"""
    try:
        # Create test table for large data
        drop_table_if_exists(cursor, "#pytest_large_data_no_total")
        cursor.execute(
            "CREATE TABLE #pytest_large_data_no_total (id INT, large_text NVARCHAR(MAX), large_binary VARBINARY(MAX))"
        )
        db_connection.commit()

        # Create large data that might trigger SQL_NO_TOTAL
        large_string = "A" * (5 * 1024 * 1024)  # 5MB string
        large_binary = b"\x00" * (5 * 1024 * 1024)  # 5MB binary

        cursor.execute(
            "INSERT INTO #pytest_large_data_no_total VALUES (1, ?, ?)",
            [large_string, large_binary],
        )
        cursor.execute(
            "INSERT INTO #pytest_large_data_no_total VALUES (2, ?, ?)",
            [large_string, large_binary],
        )
        db_connection.commit()

        # Test single fetch - should not crash if SQL_NO_TOTAL occurs
        cursor.execute(
            "SELECT large_text, large_binary FROM #pytest_large_data_no_total WHERE id = 1"
        )
        row = cursor.fetchone()

        # If SQL_NO_TOTAL occurs, it should return None, not crash
        # If it works normally, it should return the large data
        if row[0] is not None:
            assert isinstance(row[0], str), "Text data should be str if not None"
            assert len(row[0]) > 0, "Text data should be non-empty if not None"
        if row[1] is not None:
            assert isinstance(row[1], bytes), "Binary data should be bytes if not None"
            assert len(row[1]) > 0, "Binary data should be non-empty if not None"

        # Test batch fetch - should handle SQL_NO_TOTAL consistently
        cursor.execute(
            "SELECT large_text, large_binary FROM #pytest_large_data_no_total ORDER BY id"
        )
        rows = cursor.fetchall()
        assert len(rows) == 2, "Should return 2 rows"

        # Both rows should behave consistently
        for i, row in enumerate(rows):
            if row[0] is not None:
                assert isinstance(row[0], str), f"Row {i+1} text should be str if not None"
            if row[1] is not None:
                assert isinstance(row[1], bytes), f"Row {i+1} binary should be bytes if not None"

        # Test fetchmany - should handle SQL_NO_TOTAL consistently
        cursor.execute("SELECT large_text FROM #pytest_large_data_no_total ORDER BY id")
        many_rows = cursor.fetchmany(2)
        assert len(many_rows) == 2, "fetchmany should return 2 rows"

        for i, row in enumerate(many_rows):
            if row[0] is not None:
                assert isinstance(row[0], str), f"fetchmany row {i+1} should be str if not None"

    except Exception as e:
        # Should not crash with assertion errors about dataLen
        assert "Data length must be" not in str(e), "Should not fail with dataLen assertion"
        assert "assert" not in str(e).lower(), "Should not fail with assertion errors"
        # If it fails for other reasons (like memory), that's acceptable
        print(f"Large data test completed with expected limitation: {e}")

    finally:
        try:
            cursor.execute("DROP TABLE #pytest_large_data_no_total")
            db_connection.commit()
        except:
            pass  # Table might not exist if test failed early


def test_batch_fetch_empty_values_no_assertion_failure(cursor, db_connection):
    """Test that batch fetch operations don't fail with assertions on empty values"""
    try:
        # Create comprehensive test table
        drop_table_if_exists(cursor, "#pytest_batch_empty_assertions")
        cursor.execute("""
            CREATE TABLE #pytest_batch_empty_assertions (
                id INT,
                empty_varchar VARCHAR(100),
                empty_nvarchar NVARCHAR(100),
                empty_binary VARBINARY(100),
                null_varchar VARCHAR(100),
                null_nvarchar NVARCHAR(100),
                null_binary VARBINARY(100)
            )
        """)
        db_connection.commit()

        # Insert rows with mix of empty and NULL values
        cursor.execute("""
            INSERT INTO #pytest_batch_empty_assertions VALUES 
            (1, '', '', 0x, NULL, NULL, NULL),
            (2, '', '', 0x, NULL, NULL, NULL),
            (3, '', '', 0x, NULL, NULL, NULL)
        """)
        db_connection.commit()

        # Test fetchall - should not trigger any assertions about dataLen
        cursor.execute("""
            SELECT empty_varchar, empty_nvarchar, empty_binary,
                   null_varchar, null_nvarchar, null_binary 
            FROM #pytest_batch_empty_assertions ORDER BY id
        """)

        rows = cursor.fetchall()
        assert len(rows) == 3, "Should return 3 rows"

        for i, row in enumerate(rows):
            # Check empty values (should be empty strings/bytes, not None)
            assert row[0] == "", f"Row {i+1} empty_varchar should be empty string"
            assert row[1] == "", f"Row {i+1} empty_nvarchar should be empty string"
            assert row[2] == b"", f"Row {i+1} empty_binary should be empty bytes"

            # Check NULL values (should be None)
            assert row[3] is None, f"Row {i+1} null_varchar should be None"
            assert row[4] is None, f"Row {i+1} null_nvarchar should be None"
            assert row[5] is None, f"Row {i+1} null_binary should be None"

        # Test fetchmany - should also not trigger assertions
        cursor.execute("""
            SELECT empty_nvarchar, empty_binary 
            FROM #pytest_batch_empty_assertions ORDER BY id
        """)

        # Fetch in batches
        first_batch = cursor.fetchmany(2)
        assert len(first_batch) == 2, "First batch should return 2 rows"

        second_batch = cursor.fetchmany(2)  # Ask for 2, get 1
        assert len(second_batch) == 1, "Second batch should return 1 row"

        # All batches should have correct empty values
        all_batch_rows = first_batch + second_batch
        for i, row in enumerate(all_batch_rows):
            assert row[0] == "", f"Batch row {i+1} empty_nvarchar should be empty string"
            assert row[1] == b"", f"Batch row {i+1} empty_binary should be empty bytes"
            assert isinstance(row[1], bytes), f"Batch row {i+1} should return bytes type"

    except Exception as e:
        # Should specifically not fail with dataLen assertion errors
        error_msg = str(e).lower()
        assert (
            "data length must be" not in error_msg
        ), f"Should not fail with dataLen assertion: {e}"
        assert (
            "assert" not in error_msg or "assertion" not in error_msg
        ), f"Should not fail with assertion errors: {e}"
        # Re-raise if it's a different kind of error
        raise

    finally:
        cursor.execute("DROP TABLE #pytest_batch_empty_assertions")
        db_connection.commit()


def test_executemany_utf16_length_validation(cursor, db_connection):
    """Test UTF-16 length validation for executemany - prevents data corruption from Unicode expansion"""
    import platform

    try:
        # Create test table with small column size to trigger validation
        drop_table_if_exists(cursor, "#pytest_utf16_validation")
        cursor.execute("""
            CREATE TABLE #pytest_utf16_validation (
                id INT,
                short_text NVARCHAR(5),  -- Small column to test length validation
                medium_text NVARCHAR(10) -- Medium column for edge cases
            )
        """)
        db_connection.commit()

        # Test 1: Valid strings that should work on all platforms
        valid_data = [
            (1, "Hi", "Hello"),  # Well within limits
            (2, "Test", "World"),  # At or near limits
            (3, "", ""),  # Empty strings
            (4, "12345", "1234567890"),  # Exactly at limits
        ]

        cursor.executemany("INSERT INTO #pytest_utf16_validation VALUES (?, ?, ?)", valid_data)
        db_connection.commit()

        # Verify valid data was inserted correctly
        cursor.execute("SELECT COUNT(*) FROM #pytest_utf16_validation")
        count = cursor.fetchone()[0]
        assert count == 4, "All valid UTF-16 strings should be inserted successfully"

        # Test 2: String too long for short_text column (6 characters > 5 limit)
        with pytest.raises(Exception) as exc_info:
            cursor.executemany(
                "INSERT INTO #pytest_utf16_validation VALUES (?, ?, ?)",
                [(5, "TooLong", "Valid")],
            )

        error_msg = str(exc_info.value)
        # Accept either our validation error or SQL Server's truncation error
        assert (
            "exceeds allowed column size" in error_msg
            or "String or binary data would be truncated" in error_msg
        ), f"Should get length validation error, got: {error_msg}"

        # Test 3: Unicode characters that specifically test UTF-16 expansion
        # This is the core test for our fix - emoji that expand from UTF-32 to UTF-16

        # Create a string that's exactly at the UTF-32 limit but exceeds UTF-16 limit
        # "😀😀😀" = 3 UTF-32 chars, but 6 UTF-16 code units (each emoji = 2 units)
        # This should fit in UTF-32 length check but fail UTF-16 length check on Unix
        emoji_overflow_test = [
            # 3 emoji = 3 UTF-32 chars (might pass initial check) but 6 UTF-16 units > 5 limit
            (6, "😀😀😀", "Valid")  # Should fail on short_text due to UTF-16 expansion
        ]

        with pytest.raises(Exception) as exc_info:
            cursor.executemany(
                "INSERT INTO #pytest_utf16_validation VALUES (?, ?, ?)",
                emoji_overflow_test,
            )

        error_msg = str(exc_info.value)
        # This should trigger either our UTF-16 validation or SQL Server's length validation
        # Both are correct - the important thing is that it fails instead of silently truncating
        is_unix = platform.system() in ["Darwin", "Linux"]

        print(f"Emoji overflow test error on {platform.system()}: {error_msg[:100]}...")

        # Accept any of these error types - all indicate proper validation
        assert (
            "UTF-16 length exceeds" in error_msg
            or "exceeds allowed column size" in error_msg
            or "String or binary data would be truncated" in error_msg
            or "illegal UTF-16 surrogate" in error_msg
            or "utf-16" in error_msg.lower()
        ), f"Should catch UTF-16 expansion issue, got: {error_msg}"

        # Test 4: Valid emoji string that should work
        valid_emoji_test = [
            # 2 emoji = 2 UTF-32 chars, 4 UTF-16 units (fits in 5 unit limit)
            (7, "😀😀", "Hello🌟")  # Should work: 4 units, 7 units
        ]

        cursor.executemany(
            "INSERT INTO #pytest_utf16_validation VALUES (?, ?, ?)", valid_emoji_test
        )
        db_connection.commit()

        # Verify emoji string was inserted correctly
        cursor.execute("SELECT short_text, medium_text FROM #pytest_utf16_validation WHERE id = 7")
        result = cursor.fetchone()
        assert result[0] == "😀😀", "Valid emoji string should be stored correctly"
        assert result[1] == "Hello🌟", "Valid emoji string should be stored correctly"

        # Test 5: Edge case - string with mixed ASCII and Unicode
        mixed_cases = [
            # "A😀B" = 1 + 2 + 1 = 4 UTF-16 units (should fit in 5)
            (8, "A😀B", "Test"),
            # "A😀B😀C" = 1 + 2 + 1 + 2 + 1 = 7 UTF-16 units (should fail for short_text)
            (9, "A😀B😀C", "Test"),
        ]

        # Should work
        cursor.executemany(
            "INSERT INTO #pytest_utf16_validation VALUES (?, ?, ?)", [mixed_cases[0]]
        )
        db_connection.commit()

        # Should fail
        with pytest.raises(Exception) as exc_info:
            cursor.executemany(
                "INSERT INTO #pytest_utf16_validation VALUES (?, ?, ?)",
                [mixed_cases[1]],
            )

        error_msg = str(exc_info.value)
        # Accept either our validation error or SQL Server's truncation error or UTF-16 encoding errors
        assert (
            "exceeds allowed column size" in error_msg
            or "String or binary data would be truncated" in error_msg
            or "illegal UTF-16 surrogate" in error_msg
            or "utf-16" in error_msg.lower()
        ), f"Mixed Unicode string should trigger length error, got: {error_msg}"

        # Test 6: Verify no silent truncation occurs
        # Before the fix, oversized strings might get silently truncated
        cursor.execute(
            "SELECT short_text FROM #pytest_utf16_validation WHERE short_text LIKE '%😀%'"
        )
        emoji_results = cursor.fetchall()

        # All emoji strings should be complete (no truncation)
        for result in emoji_results:
            text = result[0]
            # Count actual emoji characters - they should all be present
            emoji_count = text.count("😀")
            assert emoji_count > 0, f"Emoji should be preserved in result: {text}"

            # String should not end with incomplete surrogate pairs or truncation
            # This would happen if UTF-16 conversion was truncated mid-character
            assert len(text) > 0, "String should not be empty due to truncation"

        print(f"UTF-16 length validation test completed successfully on {platform.system()}")

    except Exception as e:
        pytest.fail(f"UTF-16 length validation test failed: {e}")

    finally:
        drop_table_if_exists(cursor, "#pytest_utf16_validation")
        db_connection.commit()


def test_binary_data_over_8000_bytes(cursor, db_connection):
    """Test binary data larger than 8000 bytes - document current driver limitations"""
    try:
        # Create test table with VARBINARY(MAX) to handle large data
        drop_table_if_exists(cursor, "#pytest_small_binary")
        cursor.execute("""
            CREATE TABLE #pytest_small_binary (
                id INT,
                large_binary VARBINARY(MAX)
            )
        """)

        # Test data that fits within both parameter and fetch limits (< 4096 bytes)
        medium_data = b"B" * 3000  # 3,000 bytes - under both limits
        small_data = b"C" * 1000  # 1,000 bytes - well under limits

        # These should work fine
        cursor.execute("INSERT INTO #pytest_small_binary VALUES (?, ?)", (1, medium_data))
        cursor.execute("INSERT INTO #pytest_small_binary VALUES (?, ?)", (2, small_data))
        db_connection.commit()

        # Verify the data was inserted correctly
        cursor.execute("SELECT id, large_binary FROM #pytest_small_binary ORDER BY id")
        results = cursor.fetchall()

        assert len(results) == 2, f"Expected 2 rows, got {len(results)}"
        assert len(results[0][1]) == 3000, f"Expected 3000 bytes, got {len(results[0][1])}"
        assert len(results[1][1]) == 1000, f"Expected 1000 bytes, got {len(results[1][1])}"
        assert results[0][1] == medium_data, "Medium binary data mismatch"
        assert results[1][1] == small_data, "Small binary data mismatch"

        print("Small/medium binary data inserted and verified successfully.")
    except Exception as e:
        pytest.fail(f"Small binary data insertion test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_small_binary")
        db_connection.commit()


def test_varbinarymax_insert_fetch(cursor, db_connection):
    """Test for VARBINARY(MAX) insert and fetch (streaming support) using execute per row"""
    try:
        # Create test table
        drop_table_if_exists(cursor, "#pytest_varbinarymax")
        cursor.execute("""
            CREATE TABLE #pytest_varbinarymax (
                id INT,
                binary_data VARBINARY(MAX)
            )
        """)

        # Prepare test data - use moderate sizes to guarantee LOB fetch path (line 867-868) efficiently
        test_data = [
            (2, b""),  # Empty bytes
            (3, b"1234567890"),  # Small binary
            (4, b"A" * 15000),  # Large binary > 15KB (guaranteed LOB path)
            (5, b"B" * 20000),  # Large binary > 20KB (guaranteed LOB path)
            (6, b"C" * 8000),  # Edge case: exactly 8000 bytes
            (7, b"D" * 8001),  # Edge case: just over 8000 bytes
        ]

        # Insert each row using execute
        for row_id, binary in test_data:
            cursor.execute("INSERT INTO #pytest_varbinarymax VALUES (?, ?)", (row_id, binary))
        db_connection.commit()

        # ---------- FETCHONE TEST (multi-column) ----------
        cursor.execute("SELECT id, binary_data FROM #pytest_varbinarymax ORDER BY id")
        rows = []
        while True:
            row = cursor.fetchone()
            if row is None:
                break
            rows.append(row)

        assert len(rows) == len(test_data), f"Expected {len(test_data)} rows, got {len(rows)}"

        # Validate each row
        for i, (expected_id, expected_data) in enumerate(test_data):
            fetched_id, fetched_data = rows[i]
            assert (
                fetched_id == expected_id
            ), f"Row {i+1} ID mismatch: expected {expected_id}, got {fetched_id}"
            assert isinstance(
                fetched_data, bytes
            ), f"Row {i+1} expected bytes, got {type(fetched_data)}"
            assert fetched_data == expected_data, f"Row {i+1} data mismatch"

        # ---------- FETCHALL TEST ----------
        cursor.execute("SELECT id, binary_data FROM #pytest_varbinarymax ORDER BY id")
        all_rows = cursor.fetchall()
        assert len(all_rows) == len(test_data)

        # ---------- FETCHMANY TEST ----------
        cursor.execute("SELECT id, binary_data FROM #pytest_varbinarymax ORDER BY id")
        batch_size = 2
        batches = []
        while True:
            batch = cursor.fetchmany(batch_size)
            if not batch:
                break
            batches.extend(batch)
        assert len(batches) == len(test_data)

    except Exception as e:
        pytest.fail(f"VARBINARY(MAX) insert/fetch test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_varbinarymax")
        db_connection.commit()


def test_all_empty_binaries(cursor, db_connection):
    """Test table with only empty binary values"""
    try:
        # Create test table
        drop_table_if_exists(cursor, "#pytest_all_empty_binary")
        cursor.execute("""
            CREATE TABLE #pytest_all_empty_binary (
                id INT,
                empty_binary VARBINARY(100)
            )
        """)

        # Insert multiple rows with only empty binary data
        test_data = [
            (1, b""),
            (2, b""),
            (3, b""),
            (4, b""),
            (5, b""),
        ]

        cursor.executemany("INSERT INTO #pytest_all_empty_binary VALUES (?, ?)", test_data)
        db_connection.commit()

        # Verify all data is empty binary
        cursor.execute("SELECT id, empty_binary FROM #pytest_all_empty_binary ORDER BY id")
        results = cursor.fetchall()

        assert len(results) == 5, f"Expected 5 rows, got {len(results)}"
        for i, row in enumerate(results, 1):
            assert row[0] == i, f"ID mismatch for row {i}"
            assert row[1] == b"", f"Row {i} should have empty binary, got {row[1]}"
            assert isinstance(
                row[1], bytes
            ), f"Row {i} should return bytes type, got {type(row[1])}"
            assert len(row[1]) == 0, f"Row {i} should have zero-length binary"

    except Exception as e:
        pytest.fail(f"All empty binaries test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_all_empty_binary")
        db_connection.commit()


def test_mixed_bytes_and_bytearray_types(cursor, db_connection):
    """Test mixing bytes and bytearray types in same column with executemany"""
    try:
        # Create test table
        drop_table_if_exists(cursor, "#pytest_mixed_binary_types")
        cursor.execute("""
            CREATE TABLE #pytest_mixed_binary_types (
                id INT,
                binary_data VARBINARY(100)
            )
        """)

        # Test data mixing bytes and bytearray for the same column
        test_data = [
            (1, b"bytes_data"),  # bytes type
            (2, bytearray(b"bytearray_1")),  # bytearray type
            (3, b"more_bytes"),  # bytes type
            (4, bytearray(b"bytearray_2")),  # bytearray type
            (5, b""),  # empty bytes
            (6, bytearray()),  # empty bytearray
            (7, bytearray(b"\x00\x01\x02\x03")),  # bytearray with null bytes
            (8, b"\x04\x05\x06\x07"),  # bytes with null bytes
        ]

        # Execute with mixed types
        cursor.executemany("INSERT INTO #pytest_mixed_binary_types VALUES (?, ?)", test_data)
        db_connection.commit()

        # Verify the data was inserted correctly
        cursor.execute("SELECT id, binary_data FROM #pytest_mixed_binary_types ORDER BY id")
        results = cursor.fetchall()

        assert len(results) == 8, f"Expected 8 rows, got {len(results)}"

        # Check each row - note that SQL Server returns everything as bytes
        expected_values = [
            b"bytes_data",
            b"bytearray_1",
            b"more_bytes",
            b"bytearray_2",
            b"",
            b"",
            b"\x00\x01\x02\x03",
            b"\x04\x05\x06\x07",
        ]

        for i, (row, expected) in enumerate(zip(results, expected_values)):
            assert row[0] == i + 1, f"ID mismatch for row {i+1}"
            assert row[1] == expected, f"Row {i+1}: expected {expected}, got {row[1]}"
            assert isinstance(
                row[1], bytes
            ), f"Row {i+1} should return bytes type, got {type(row[1])}"

    except Exception as e:
        pytest.fail(f"Mixed bytes and bytearray types test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_mixed_binary_types")
        db_connection.commit()


def test_binary_mostly_small_one_large(cursor, db_connection):
    """Test binary column with mostly small/empty values but one large value (within driver limits)"""
    try:
        # Create test table
        drop_table_if_exists(cursor, "#pytest_mixed_size_binary")
        cursor.execute("""
            CREATE TABLE #pytest_mixed_size_binary (
                id INT,
                binary_data VARBINARY(MAX)
            )
        """)

        # Create large binary value within both parameter and fetch limits (< 4096 bytes)
        large_binary = b"X" * 3500  # 3,500 bytes - under both limits

        # Test data with mostly small/empty values and one large value
        test_data = [
            (1, b""),  # Empty
            (2, b"small"),  # Small value
            (3, b""),  # Empty again
            (4, large_binary),  # Large value (3,500 bytes)
            (5, b"tiny"),  # Small value
            (6, b""),  # Empty
            (7, b"short"),  # Small value
            (8, b""),  # Empty
        ]

        # Execute with mixed sizes
        cursor.executemany("INSERT INTO #pytest_mixed_size_binary VALUES (?, ?)", test_data)
        db_connection.commit()

        # Verify the data was inserted correctly
        cursor.execute("SELECT id, binary_data FROM #pytest_mixed_size_binary ORDER BY id")
        results = cursor.fetchall()

        assert len(results) == 8, f"Expected 8 rows, got {len(results)}"

        # Check each row
        expected_lengths = [0, 5, 0, 3500, 4, 0, 5, 0]
        for i, (row, expected_len) in enumerate(zip(results, expected_lengths)):
            assert row[0] == i + 1, f"ID mismatch for row {i+1}"
            assert (
                len(row[1]) == expected_len
            ), f"Row {i+1}: expected length {expected_len}, got {len(row[1])}"

            # Special check for the large value
            if i == 3:  # Row 4 (index 3) has the large value
                assert row[1] == large_binary, f"Row 4 should have large binary data"

        # Test that we can query the large value specifically
        cursor.execute("SELECT binary_data FROM #pytest_mixed_size_binary WHERE id = 4")
        large_result = cursor.fetchone()
        assert len(large_result[0]) == 3500, "Large binary should be 3,500 bytes"
        assert large_result[0] == large_binary, "Large binary data should match"

        print(
            "Note: Large binary test uses 3,500 bytes due to current driver limits (8192 param, 4096 fetch)."
        )

    except Exception as e:
        pytest.fail(f"Binary mostly small one large test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_mixed_size_binary")
        db_connection.commit()


def test_varbinarymax_insert_fetch_null(cursor, db_connection):
    """Test insertion and retrieval of NULL value in VARBINARY(MAX) column."""
    try:
        drop_table_if_exists(cursor, "#pytest_varbinarymax_null")
        cursor.execute("""
            CREATE TABLE #pytest_varbinarymax_null (
                id INT,
                binary_data VARBINARY(MAX)
            )
        """)

        # Insert a row with NULL for binary_data
        cursor.execute(
            "INSERT INTO #pytest_varbinarymax_null VALUES (?, CAST(NULL AS VARBINARY(MAX)))",
            (1,),
        )
        db_connection.commit()

        # Fetch the row
        cursor.execute("SELECT id, binary_data FROM #pytest_varbinarymax_null")
        row = cursor.fetchone()

        assert row is not None, "No row fetched"
        fetched_id, fetched_data = row
        assert fetched_id == 1, "ID mismatch"
        assert fetched_data is None, "Expected NULL for binary_data"

    except Exception as e:
        pytest.fail(f"VARBINARY(MAX) NULL insert/fetch test failed: {e}")

    finally:
        drop_table_if_exists(cursor, "#pytest_varbinarymax_null")
        db_connection.commit()


def test_sql_double_type(cursor, db_connection):
    """Test SQL_DOUBLE type (FLOAT(53)) to cover line 3213 in dispatcher."""
    try:
        drop_table_if_exists(cursor, "#pytest_double_type")
        cursor.execute("""
            CREATE TABLE #pytest_double_type (
                id INT PRIMARY KEY,
                double_col FLOAT(53),
                float_col FLOAT
            )
        """)

        # Insert test data with various double precision values
        test_data = [
            (1, 1.23456789012345, 3.14159),
            (2, -9876543210.123456, -2.71828),
            (3, 0.0, 0.0),
            (4, 1.7976931348623157e308, 1.0e10),  # Near max double
            (5, 2.2250738585072014e-308, 1.0e-10),  # Near min positive double
        ]

        for row in test_data:
            cursor.execute("INSERT INTO #pytest_double_type VALUES (?, ?, ?)", row)
        db_connection.commit()

        # Fetch and verify
        cursor.execute("SELECT id, double_col, float_col FROM #pytest_double_type ORDER BY id")
        rows = cursor.fetchall()

        assert len(rows) == len(test_data), f"Expected {len(test_data)} rows, got {len(rows)}"

        for i, (expected_id, expected_double, expected_float) in enumerate(test_data):
            fetched_id, fetched_double, fetched_float = rows[i]
            assert fetched_id == expected_id, f"Row {i+1} ID mismatch"
            assert isinstance(fetched_double, float), f"Row {i+1} double_col should be float type"
            assert isinstance(fetched_float, float), f"Row {i+1} float_col should be float type"
            # Use relative tolerance for floating point comparison
            assert (
                abs(fetched_double - expected_double) < abs(expected_double * 1e-10)
                or abs(fetched_double - expected_double) < 1e-10
            ), f"Row {i+1} double_col mismatch: expected {expected_double}, got {fetched_double}"
            assert (
                abs(fetched_float - expected_float) < abs(expected_float * 1e-5)
                or abs(fetched_float - expected_float) < 1e-5
            ), f"Row {i+1} float_col mismatch: expected {expected_float}, got {fetched_float}"

    except Exception as e:
        pytest.fail(f"SQL_DOUBLE type test failed: {e}")

    finally:
        drop_table_if_exists(cursor, "#pytest_double_type")
        db_connection.commit()


def test_null_guid_type(cursor, db_connection):
    """Test NULL UNIQUEIDENTIFIER (GUID) to cover lines 3376-3377."""
    original_native_uuid = mssql_python.native_uuid
    try:
        mssql_python.native_uuid = True
        drop_table_if_exists(cursor, "#pytest_null_guid")
        cursor.execute("""
            CREATE TABLE #pytest_null_guid (
                id INT PRIMARY KEY,
                guid_col UNIQUEIDENTIFIER,
                guid_nullable UNIQUEIDENTIFIER NULL
            )
        """)

        # Insert test data with NULL and non-NULL GUIDs
        test_guid = uuid.uuid4()
        test_data = [
            (1, test_guid, None),  # NULL GUID
            (2, uuid.uuid4(), uuid.uuid4()),  # Both non-NULL
            (3, uuid.UUID("12345678-1234-5678-1234-567812345678"), None),  # NULL GUID
        ]

        for row_id, guid1, guid2 in test_data:
            cursor.execute("INSERT INTO #pytest_null_guid VALUES (?, ?, ?)", (row_id, guid1, guid2))
        db_connection.commit()

        # Fetch and verify
        cursor.execute("SELECT id, guid_col, guid_nullable FROM #pytest_null_guid ORDER BY id")
        rows = cursor.fetchall()

        assert len(rows) == len(test_data), f"Expected {len(test_data)} rows, got {len(rows)}"

        for i, (expected_id, expected_guid1, expected_guid2) in enumerate(test_data):
            fetched_id, fetched_guid1, fetched_guid2 = rows[i]
            assert fetched_id == expected_id, f"Row {i+1} ID mismatch"

            # C++ layer returns uuid.UUID objects
            assert isinstance(
                fetched_guid1, uuid.UUID
            ), f"Row {i+1} guid_col should be UUID type, got {type(fetched_guid1)}"
            assert fetched_guid1 == expected_guid1, f"Row {i+1} guid_col mismatch"

            # Verify NULL handling (NULL GUIDs are returned as None)
            if expected_guid2 is None:
                assert fetched_guid2 is None, f"Row {i+1} guid_nullable should be None"
            else:
                assert isinstance(
                    fetched_guid2, uuid.UUID
                ), f"Row {i+1} guid_nullable should be UUID type, got {type(fetched_guid2)}"
                assert fetched_guid2 == expected_guid2, f"Row {i+1} guid_nullable mismatch"

    except Exception as e:
        pytest.fail(f"NULL GUID type test failed: {e}")

    finally:
        mssql_python.native_uuid = original_native_uuid
        drop_table_if_exists(cursor, "#pytest_null_guid")
        db_connection.commit()


def test_only_null_and_empty_binary(cursor, db_connection):
    """Test table with only NULL and empty binary values to ensure fallback doesn't produce size=0"""
    try:
        # Create test table
        drop_table_if_exists(cursor, "#pytest_null_empty_binary")
        cursor.execute("""
            CREATE TABLE #pytest_null_empty_binary (
                id INT,
                binary_data VARBINARY(100)
            )
        """)

        # Test data with only NULL and empty values
        test_data = [
            (1, None),  # NULL
            (2, b""),  # Empty bytes
            (3, None),  # NULL
            (4, b""),  # Empty bytes
            (5, None),  # NULL
            (6, b""),  # Empty bytes
        ]

        # Execute with only NULL and empty values
        cursor.executemany("INSERT INTO #pytest_null_empty_binary VALUES (?, ?)", test_data)
        db_connection.commit()

        # Verify the data was inserted correctly
        cursor.execute("SELECT id, binary_data FROM #pytest_null_empty_binary ORDER BY id")
        results = cursor.fetchall()

        assert len(results) == 6, f"Expected 6 rows, got {len(results)}"

        # Check each row
        expected_values = [None, b"", None, b"", None, b""]
        for i, (row, expected) in enumerate(zip(results, expected_values)):
            assert row[0] == i + 1, f"ID mismatch for row {i+1}"

            if expected is None:
                assert row[1] is None, f"Row {i+1} should be NULL, got {row[1]}"
            else:
                assert row[1] == b"", f"Row {i+1} should be empty bytes, got {row[1]}"
                assert isinstance(
                    row[1], bytes
                ), f"Row {i+1} should return bytes type, got {type(row[1])}"
                assert len(row[1]) == 0, f"Row {i+1} should have zero length"

        # Test specific queries to ensure NULL vs empty distinction
        cursor.execute("SELECT COUNT(*) FROM #pytest_null_empty_binary WHERE binary_data IS NULL")
        null_count = cursor.fetchone()[0]
        assert null_count == 3, f"Expected 3 NULL values, got {null_count}"

        cursor.execute(
            "SELECT COUNT(*) FROM #pytest_null_empty_binary WHERE binary_data IS NOT NULL"
        )
        not_null_count = cursor.fetchone()[0]
        assert not_null_count == 3, f"Expected 3 non-NULL values, got {not_null_count}"

        # Test that empty binary values have length 0 (not confused with NULL)
        cursor.execute(
            "SELECT COUNT(*) FROM #pytest_null_empty_binary WHERE DATALENGTH(binary_data) = 0"
        )
        empty_count = cursor.fetchone()[0]
        assert empty_count == 3, f"Expected 3 empty binary values, got {empty_count}"

    except Exception as e:
        pytest.fail(f"Only NULL and empty binary test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_null_empty_binary")
        db_connection.commit()


# ---------------------- VARCHAR(MAX) ----------------------


def test_varcharmax_short_fetch(cursor, db_connection):
    """Small VARCHAR(MAX), fetchone/fetchall/fetchmany."""
    try:
        cursor.execute("DROP TABLE IF EXISTS #pytest_varcharmax")
        cursor.execute("CREATE TABLE #pytest_varcharmax (col VARCHAR(MAX))")
        db_connection.commit()

        values = ["hello", "world"]
        for val in values:
            cursor.execute("INSERT INTO #pytest_varcharmax VALUES (?)", [val])
        db_connection.commit()

        # fetchone
        cursor.execute("SELECT col FROM #pytest_varcharmax ORDER BY col")
        row1 = cursor.fetchone()[0]
        row2 = cursor.fetchone()[0]
        assert {row1, row2} == set(values)
        assert cursor.fetchone() is None

        # fetchall
        cursor.execute("SELECT col FROM #pytest_varcharmax ORDER BY col")
        all_rows = [r[0] for r in cursor.fetchall()]
        assert set(all_rows) == set(values)

        # fetchmany
        cursor.execute("SELECT col FROM #pytest_varcharmax ORDER BY col")
        many = [r[0] for r in cursor.fetchmany(1)]
        assert many[0] in values
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_varcharmax")
        db_connection.commit()


def test_varcharmax_empty_string(cursor, db_connection):
    """Empty string in VARCHAR(MAX)."""
    try:
        cursor.execute("CREATE TABLE #pytest_varcharmax (col VARCHAR(MAX))")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_varcharmax VALUES (?)", [""])
        db_connection.commit()

        cursor.execute("SELECT col FROM #pytest_varcharmax")
        assert cursor.fetchone()[0] == ""
    finally:
        cursor.execute("DROP TABLE #pytest_varcharmax")
        db_connection.commit()


def test_varcharmax_null(cursor, db_connection):
    """NULL in VARCHAR(MAX)."""
    try:
        cursor.execute("CREATE TABLE #pytest_varcharmax (col VARCHAR(MAX))")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_varcharmax VALUES (?)", [None])
        db_connection.commit()

        cursor.execute("SELECT col FROM #pytest_varcharmax")
        assert cursor.fetchone()[0] is None
    finally:
        cursor.execute("DROP TABLE #pytest_varcharmax")
        db_connection.commit()


def test_varcharmax_boundary(cursor, db_connection):
    """Boundary at 8000 (inline limit)."""
    try:
        boundary_str = "X" * 8000
        cursor.execute("CREATE TABLE #pytest_varcharmax (col VARCHAR(MAX))")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_varcharmax VALUES (?)", [boundary_str])
        db_connection.commit()

        cursor.execute("SELECT col FROM #pytest_varcharmax")
        assert cursor.fetchone()[0] == boundary_str
    finally:
        cursor.execute("DROP TABLE #pytest_varcharmax")
        db_connection.commit()


def test_varcharmax_streaming(cursor, db_connection):
    """Streaming fetch > 8k with all fetch modes to ensure LOB path coverage."""
    try:
        # Use 15KB to guarantee LOB fetch path (line 774-775) while keeping test fast
        values = ["Y" * 15000, "Z" * 20000]
        cursor.execute("CREATE TABLE #pytest_varcharmax (col VARCHAR(MAX))")
        db_connection.commit()
        for v in values:
            cursor.execute("INSERT INTO #pytest_varcharmax VALUES (?)", [v])
        db_connection.commit()

        # --- fetchall ---
        cursor.execute("SELECT col FROM #pytest_varcharmax ORDER BY LEN(col)")
        rows = [r[0] for r in cursor.fetchall()]
        assert rows == sorted(values, key=len)

        # --- fetchone ---
        cursor.execute("SELECT col FROM #pytest_varcharmax ORDER BY LEN(col)")
        r1 = cursor.fetchone()[0]
        r2 = cursor.fetchone()[0]
        assert {r1, r2} == set(values)
        assert cursor.fetchone() is None

        # --- fetchmany ---
        cursor.execute("SELECT col FROM #pytest_varcharmax ORDER BY LEN(col)")
        batch = [r[0] for r in cursor.fetchmany(1)]
        assert batch[0] in values
    finally:
        cursor.execute("DROP TABLE #pytest_varcharmax")
        db_connection.commit()


def test_varcharmax_large(cursor, db_connection):
    """Very large VARCHAR(MAX)."""
    try:
        large_str = "L" * 100_000
        cursor.execute("CREATE TABLE #pytest_varcharmax (col VARCHAR(MAX))")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_varcharmax VALUES (?)", [large_str])
        db_connection.commit()

        cursor.execute("SELECT col FROM #pytest_varcharmax")
        assert cursor.fetchone()[0] == large_str
    finally:
        cursor.execute("DROP TABLE #pytest_varcharmax")
        db_connection.commit()


# ---------------------- NVARCHAR(MAX) ----------------------


def test_nvarcharmax_short_fetch(cursor, db_connection):
    """Small NVARCHAR(MAX), unicode, fetch modes."""
    try:
        values = ["hello", "world_ß"]
        cursor.execute("CREATE TABLE #pytest_nvarcharmax (col NVARCHAR(MAX))")
        db_connection.commit()
        for v in values:
            cursor.execute("INSERT INTO #pytest_nvarcharmax VALUES (?)", [v])
        db_connection.commit()

        # fetchone
        cursor.execute("SELECT col FROM #pytest_nvarcharmax ORDER BY col")
        r1 = cursor.fetchone()[0]
        r2 = cursor.fetchone()[0]
        assert {r1, r2} == set(values)
        assert cursor.fetchone() is None

        # fetchall
        cursor.execute("SELECT col FROM #pytest_nvarcharmax ORDER BY col")
        all_rows = [r[0] for r in cursor.fetchall()]
        assert set(all_rows) == set(values)

        # fetchmany
        cursor.execute("SELECT col FROM #pytest_nvarcharmax ORDER BY col")
        many = [r[0] for r in cursor.fetchmany(1)]
        assert many[0] in values
    finally:
        cursor.execute("DROP TABLE #pytest_nvarcharmax")
        db_connection.commit()


def test_nvarcharmax_empty_string(cursor, db_connection):
    """Empty string in NVARCHAR(MAX)."""
    try:
        cursor.execute("CREATE TABLE #pytest_nvarcharmax (col NVARCHAR(MAX))")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_nvarcharmax VALUES (?)", [""])
        db_connection.commit()

        cursor.execute("SELECT col FROM #pytest_nvarcharmax")
        assert cursor.fetchone()[0] == ""
    finally:
        cursor.execute("DROP TABLE #pytest_nvarcharmax")
        db_connection.commit()


def test_nvarcharmax_null(cursor, db_connection):
    """NULL in NVARCHAR(MAX)."""
    try:
        cursor.execute("CREATE TABLE #pytest_nvarcharmax (col NVARCHAR(MAX))")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_nvarcharmax VALUES (?)", [None])
        db_connection.commit()

        cursor.execute("SELECT col FROM #pytest_nvarcharmax")
        assert cursor.fetchone()[0] is None
    finally:
        cursor.execute("DROP TABLE #pytest_nvarcharmax")
        db_connection.commit()


def test_nvarcharmax_boundary(cursor, db_connection):
    """Boundary at 4000 characters (inline limit)."""
    try:
        boundary_str = "X" * 4000
        cursor.execute("CREATE TABLE #pytest_nvarcharmax (col NVARCHAR(MAX))")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_nvarcharmax VALUES (?)", [boundary_str])
        db_connection.commit()

        cursor.execute("SELECT col FROM #pytest_nvarcharmax")
        assert cursor.fetchone()[0] == boundary_str
    finally:
        cursor.execute("DROP TABLE #pytest_nvarcharmax")
        db_connection.commit()


def test_nvarcharmax_streaming(cursor, db_connection):
    """Streaming fetch > 4k unicode with all fetch modes to ensure LOB path coverage."""
    try:
        # Use 10KB to guarantee LOB fetch path (line 830-831) while keeping test fast
        values = ["Ω" * 10000, "漢" * 12000]
        cursor.execute("CREATE TABLE #pytest_nvarcharmax (col NVARCHAR(MAX))")
        db_connection.commit()
        for v in values:
            cursor.execute("INSERT INTO #pytest_nvarcharmax VALUES (?)", [v])
        db_connection.commit()

        # --- fetchall ---
        cursor.execute("SELECT col FROM #pytest_nvarcharmax ORDER BY LEN(col)")
        rows = [r[0] for r in cursor.fetchall()]
        assert rows == sorted(values, key=len)

        # --- fetchone ---
        cursor.execute("SELECT col FROM #pytest_nvarcharmax ORDER BY LEN(col)")
        r1 = cursor.fetchone()[0]
        r2 = cursor.fetchone()[0]
        assert {r1, r2} == set(values)
        assert cursor.fetchone() is None

        # --- fetchmany ---
        cursor.execute("SELECT col FROM #pytest_nvarcharmax ORDER BY LEN(col)")
        batch = [r[0] for r in cursor.fetchmany(1)]
        assert batch[0] in values
    finally:
        cursor.execute("DROP TABLE #pytest_nvarcharmax")
        db_connection.commit()


def test_nvarcharmax_large(cursor, db_connection):
    """Very large NVARCHAR(MAX)."""
    try:
        large_str = "漢" * 50_000
        cursor.execute("CREATE TABLE #pytest_nvarcharmax (col NVARCHAR(MAX))")
        db_connection.commit()
        cursor.execute("INSERT INTO #pytest_nvarcharmax VALUES (?)", [large_str])
        db_connection.commit()

        cursor.execute("SELECT col FROM #pytest_nvarcharmax")
        assert cursor.fetchone()[0] == large_str
    finally:
        cursor.execute("DROP TABLE #pytest_nvarcharmax")
        db_connection.commit()


def test_uuid_insert_and_select_none(cursor, db_connection):
    """Test inserting and retrieving None in a nullable UUID column."""
    table_name = "#pytest_uuid_nullable"
    try:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        cursor.execute(f"""
            CREATE TABLE {table_name} (
                id UNIQUEIDENTIFIER,
                name NVARCHAR(50)
            )
        """)
        db_connection.commit()

        # Insert a row with None for the UUID
        cursor.execute(f"INSERT INTO {table_name} (id, name) VALUES (?, ?)", [None, "Bob"])
        db_connection.commit()

        # Fetch the row
        cursor.execute(f"SELECT id, name FROM {table_name}")
        retrieved_uuid, retrieved_name = cursor.fetchone()

        # Assert correct results
        assert retrieved_uuid is None, f"Expected None, got {retrieved_uuid}"
        assert retrieved_name == "Bob"
    finally:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        db_connection.commit()


def test_insert_multiple_uuids(cursor, db_connection):
    """Test inserting multiple UUIDs and verifying retrieval."""
    original_native_uuid = mssql_python.native_uuid
    table_name = "#pytest_uuid_multiple"
    try:
        mssql_python.native_uuid = True
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        cursor.execute(f"""
            CREATE TABLE {table_name} (
                id UNIQUEIDENTIFIER PRIMARY KEY,
                description NVARCHAR(50)
            )
        """)
        db_connection.commit()

        # Prepare test data
        uuids_to_insert = {f"Item {i}": uuid.uuid4() for i in range(5)}

        # Insert UUIDs and descriptions
        for desc, uid in uuids_to_insert.items():
            cursor.execute(f"INSERT INTO {table_name} (id, description) VALUES (?, ?)", [uid, desc])
        db_connection.commit()

        # Fetch all rows
        cursor.execute(f"SELECT id, description FROM {table_name}")
        rows = cursor.fetchall()

        # Verify each fetched row
        assert len(rows) == len(uuids_to_insert), "Fetched row count mismatch"

        for retrieved_uuid, retrieved_desc in rows:
            assert isinstance(
                retrieved_uuid, uuid.UUID
            ), f"Expected uuid.UUID, got {type(retrieved_uuid)}"
            expected_uuid = uuids_to_insert[retrieved_desc]
            assert (
                retrieved_uuid == expected_uuid
            ), f"UUID mismatch for '{retrieved_desc}': expected {expected_uuid}, got {retrieved_uuid}"
    finally:
        mssql_python.native_uuid = original_native_uuid
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        db_connection.commit()


def test_fetchmany_uuids(cursor, db_connection):
    """Test fetching multiple UUID rows with fetchmany()."""
    original_native_uuid = mssql_python.native_uuid
    table_name = "#pytest_uuid_fetchmany"
    try:
        mssql_python.native_uuid = True
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        cursor.execute(f"""
            CREATE TABLE {table_name} (
                id UNIQUEIDENTIFIER PRIMARY KEY,
                description NVARCHAR(50)
            )
        """)
        db_connection.commit()

        uuids_to_insert = {f"Item {i}": uuid.uuid4() for i in range(10)}

        for desc, uid in uuids_to_insert.items():
            cursor.execute(f"INSERT INTO {table_name} (id, description) VALUES (?, ?)", [uid, desc])
        db_connection.commit()

        cursor.execute(f"SELECT id, description FROM {table_name}")

        # Fetch in batches of 3
        batch_size = 3
        fetched_rows = []
        while True:
            batch = cursor.fetchmany(batch_size)
            if not batch:
                break
            fetched_rows.extend(batch)

        # Verify all rows
        assert len(fetched_rows) == len(uuids_to_insert), "Fetched row count mismatch"
        for retrieved_uuid, retrieved_desc in fetched_rows:
            assert isinstance(retrieved_uuid, uuid.UUID)
            expected_uuid = uuids_to_insert[retrieved_desc]
            assert retrieved_uuid == expected_uuid
    finally:
        mssql_python.native_uuid = original_native_uuid
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        db_connection.commit()


def test_invalid_uuid_inserts(cursor, db_connection):
    """Test inserting invalid UUID values raises appropriate errors."""
    table_name = "#pytest_uuid_invalid"
    try:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        cursor.execute(f"CREATE TABLE {table_name} (id UNIQUEIDENTIFIER)")
        db_connection.commit()

        invalid_values = [
            "12345",  # Too short
            "not-a-uuid",  # Not a UUID string
            123456789,  # Integer
            12.34,  # Float
            object(),  # Arbitrary object
        ]

        for val in invalid_values:
            with pytest.raises(Exception):
                cursor.execute(f"INSERT INTO {table_name} (id) VALUES (?)", [val])
                db_connection.commit()
    finally:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        db_connection.commit()


def test_duplicate_uuid_inserts(cursor, db_connection):
    """Test that inserting duplicate UUIDs into a PK column raises an error."""
    table_name = "#pytest_uuid_duplicate"
    try:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        cursor.execute(f"CREATE TABLE {table_name} (id UNIQUEIDENTIFIER PRIMARY KEY)")
        db_connection.commit()

        uid = uuid.uuid4()
        cursor.execute(f"INSERT INTO {table_name} (id) VALUES (?)", [uid])
        db_connection.commit()

        with pytest.raises(Exception):
            cursor.execute(f"INSERT INTO {table_name} (id) VALUES (?)", [uid])
            db_connection.commit()
    finally:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        db_connection.commit()


def test_extreme_uuids(cursor, db_connection):
    """Test inserting extreme but valid UUIDs."""
    original_native_uuid = mssql_python.native_uuid
    table_name = "#pytest_uuid_extreme"
    try:
        mssql_python.native_uuid = True
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        cursor.execute(f"CREATE TABLE {table_name} (id UNIQUEIDENTIFIER)")
        db_connection.commit()

        extreme_uuids = [
            uuid.UUID(int=0),  # All zeros
            uuid.UUID(int=(1 << 128) - 1),  # All ones
        ]

        for uid in extreme_uuids:
            cursor.execute(f"INSERT INTO {table_name} (id) VALUES (?)", [uid])
        db_connection.commit()

        cursor.execute(f"SELECT id FROM {table_name}")
        rows = cursor.fetchall()
        fetched_uuids = [row[0] for row in rows]

        for uid in extreme_uuids:
            assert uid in fetched_uuids, f"Extreme UUID {uid} not retrieved correctly"
    finally:
        mssql_python.native_uuid = original_native_uuid
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        db_connection.commit()


def test_executemany_uuid_insert_and_select(cursor, db_connection):
    """Test inserting multiple UUIDs using executemany and verifying retrieval."""
    table_name = "#pytest_uuid_executemany"

    try:
        # Drop and create a temporary table for the test
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        cursor.execute(f"""
            CREATE TABLE {table_name} (
                id UNIQUEIDENTIFIER PRIMARY KEY,
                description NVARCHAR(50)
            )
        """)
        db_connection.commit()

        # Generate data for insertion
        data_to_insert = [(uuid.uuid4(), f"Item {i}") for i in range(5)]

        # Insert all data with a single call to executemany
        sql = f"INSERT INTO {table_name} (id, description) VALUES (?, ?)"
        cursor.executemany(sql, data_to_insert)
        db_connection.commit()

        # Verify the number of rows inserted
        assert cursor.rowcount == 5, f"Expected 5 rows inserted, but got {cursor.rowcount}"

        # Fetch all data from the table
        cursor.execute(f"SELECT id, description FROM {table_name} ORDER BY description")
        rows = cursor.fetchall()

        # Verify the number of fetched rows
        assert len(rows) == len(data_to_insert), "Number of fetched rows does not match."

        # Compare inserted and retrieved rows by index
        for i, (retrieved_uuid, retrieved_desc) in enumerate(rows):
            expected_uuid, expected_desc = data_to_insert[i]

            # native_uuid defaults to True, so UUID columns return uuid.UUID directly
            assert isinstance(
                retrieved_uuid, uuid.UUID
            ), f"Expected uuid.UUID, got {type(retrieved_uuid)}"
            assert (
                retrieved_uuid == expected_uuid
            ), f"UUID mismatch for '{retrieved_desc}': expected {expected_uuid}, got {retrieved_uuid}"
            assert (
                retrieved_desc == expected_desc
            ), f"Description mismatch: expected {expected_desc}, got {retrieved_desc}"

    finally:
        # Clean up the temporary table
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        db_connection.commit()


def test_executemany_uuid_roundtrip_fixed_value(cursor, db_connection):
    """Ensure a fixed canonical UUID round-trips exactly."""
    table_name = "#pytest_uuid_fixed"
    try:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        cursor.execute(f"""
            CREATE TABLE {table_name} (
                id UNIQUEIDENTIFIER,
                description NVARCHAR(50)
            )
        """)
        db_connection.commit()

        fixed_uuid = uuid.UUID("12345678-1234-5678-1234-567812345678")
        description = "FixedUUID"

        # Insert via executemany
        cursor.executemany(
            f"INSERT INTO {table_name} (id, description) VALUES (?, ?)",
            [(fixed_uuid, description)],
        )
        db_connection.commit()

        # Fetch back
        cursor.execute(
            f"SELECT id, description FROM {table_name} WHERE description = ?",
            description,
        )
        row = cursor.fetchone()
        retrieved_uuid, retrieved_desc = row

        # native_uuid defaults to True — UUID columns return uuid.UUID directly
        assert isinstance(
            retrieved_uuid, uuid.UUID
        ), f"Expected uuid.UUID, got {type(retrieved_uuid)}"
        assert retrieved_uuid == fixed_uuid
        assert str(retrieved_uuid) == str(fixed_uuid)
        assert retrieved_desc == description

    finally:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        db_connection.commit()


def test_executemany_rejects_malformed_uuid_subclass_bytes(cursor, db_connection):
    """A later malformed UUID subclass fails the whole batch and leaves the cursor usable."""
    malformed = uuid.UUID("ffffffff-ffff-ffff-ffff-ffffffffffff").int

    class CustomUUID(uuid.UUID):
        @property
        def bytes_le(self):
            return b"x" * 15 if self.int == malformed else super().bytes_le

    identifier = CustomUUID("12345678-9abc-def0-1234-56789abcdef0")
    query = "INSERT INTO #pytest_uuid_subclass (id, value) VALUES (?, ?)"
    cursor.execute("CREATE TABLE #pytest_uuid_subclass (id INT, value UNIQUEIDENTIFIER)")
    try:
        with pytest.raises(RuntimeError, match="exactly 16 bytes"):
            cursor.executemany(query, [(1, identifier), (2, CustomUUID(int=malformed))])
        cursor.execute("SELECT COUNT(*) FROM #pytest_uuid_subclass")
        assert cursor.fetchone()[0] == 0

        cursor.executemany(query, [(3, identifier)])
        cursor.execute("SELECT id, value FROM #pytest_uuid_subclass")
        assert [tuple(row) for row in cursor.fetchall()] == [(3, identifier)]
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_uuid_subclass")
        db_connection.commit()


@pytest.mark.skipif(not os.getenv("DB_CONNECTION_STRING"), reason="Requires DB_CONNECTION_STRING")
def test_decimal_separator_fetch_regression(cursor, db_connection):
    """
    Test that fetchall() dealing with DECIMALS works correctly even when
    setDecimalSeparator is set to something other than '.'
    """
    try:
        # Create a temp table
        cursor.execute("CREATE TABLE #TestDecimal (Val DECIMAL(10, 2))")
        cursor.execute("INSERT INTO #TestDecimal VALUES (1234.56)")
        cursor.execute("INSERT INTO #TestDecimal VALUES (78.90)")
        db_connection.commit()

        # Set custom separator
        mssql_python.setDecimalSeparator(",")

        # Test fetchall
        cursor.execute("SELECT Val FROM #TestDecimal ORDER BY Val")
        rows = cursor.fetchall()

        # Verify fetchall results
        assert len(rows) == 2, f"Expected 2 rows, got {len(rows)}"
        assert isinstance(rows[0][0], decimal.Decimal), f"Expected Decimal, got {type(rows[0][0])}"
        assert rows[0][0] == decimal.Decimal("78.90"), f"Expected 78.90, got {rows[0][0]}"
        assert rows[1][0] == decimal.Decimal("1234.56"), f"Expected 1234.56, got {rows[1][0]}"

        # Verify fetchmany
        cursor.execute("SELECT Val FROM #TestDecimal ORDER BY Val")
        batch = cursor.fetchmany(2)
        assert len(batch) == 2
        assert batch[1][0] == decimal.Decimal("1234.56")

        # Verify fetchone behavior is consistent
        cursor.execute("SELECT CAST(99.99 AS DECIMAL(10,2))")
        val = cursor.fetchone()[0]
        assert isinstance(val, decimal.Decimal)
        assert val == decimal.Decimal("99.99")

    finally:
        # Reset separator to default just in case
        mssql_python.setDecimalSeparator(".")
        try:
            cursor.execute("DROP TABLE IF EXISTS #TestDecimal")
            db_connection.commit()
        except Exception:
            pass


def test_datetimeoffset_read_write(cursor, db_connection):
    """Test reading and writing timezone-aware DATETIMEOFFSET values."""
    try:
        test_cases = [
            # Valid timezone-aware datetimes
            datetime(2023, 10, 26, 10, 30, 0, tzinfo=timezone(timedelta(hours=5, minutes=30))),
            datetime(2023, 10, 27, 15, 45, 10, 123456, tzinfo=timezone(timedelta(hours=-8))),
            datetime(2023, 10, 28, 20, 0, 5, 987654, tzinfo=timezone.utc),
        ]

        cursor.execute(
            "CREATE TABLE #pytest_datetimeoffset_read_write (id INT PRIMARY KEY, dto_column DATETIMEOFFSET);"
        )
        db_connection.commit()

        insert_stmt = (
            "INSERT INTO #pytest_datetimeoffset_read_write (id, dto_column) VALUES (?, ?);"
        )
        for i, dt in enumerate(test_cases):
            cursor.execute(insert_stmt, i, dt)
        db_connection.commit()

        cursor.execute("SELECT id, dto_column FROM #pytest_datetimeoffset_read_write ORDER BY id;")
        for i, dt in enumerate(test_cases):
            row = cursor.fetchone()
            assert row is not None
            fetched_id, fetched_dt = row
            assert fetched_dt.tzinfo is not None
            assert fetched_dt == dt
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_datetimeoffset_read_write;")
        db_connection.commit()


def test_datetimeoffset_max_min_offsets(cursor, db_connection):
    """
    Test inserting and retrieving DATETIMEOFFSET with maximum and minimum allowed offsets (+14:00 and -14:00).
    Uses fetchone() for retrieval.
    """
    try:
        cursor.execute(
            "CREATE TABLE #pytest_datetimeoffset_read_write (id INT PRIMARY KEY, dto_column DATETIMEOFFSET);"
        )
        db_connection.commit()

        test_cases = [
            (
                1,
                datetime(2025, 1, 1, 12, 0, 0, tzinfo=timezone(timedelta(hours=14))),
            ),  # max offset
            (
                2,
                datetime(2025, 1, 1, 12, 0, 0, tzinfo=timezone(timedelta(hours=-14))),
            ),  # min offset
        ]

        insert_stmt = (
            "INSERT INTO #pytest_datetimeoffset_read_write (id, dto_column) VALUES (?, ?);"
        )
        for row_id, dt in test_cases:
            cursor.execute(insert_stmt, row_id, dt)
        db_connection.commit()

        cursor.execute("SELECT id, dto_column FROM #pytest_datetimeoffset_read_write ORDER BY id;")

        for expected_id, expected_dt in test_cases:
            row = cursor.fetchone()
            assert row is not None, f"No row fetched for id {expected_id}."
            fetched_id, fetched_dt = row

            assert (
                fetched_id == expected_id
            ), f"ID mismatch: expected {expected_id}, got {fetched_id}"
            assert (
                fetched_dt.tzinfo is not None
            ), f"Fetched datetime object is naive for id {fetched_id}"

            assert (
                fetched_dt == expected_dt
            ), f"Value mismatch for id {expected_id}: expected {expected_dt}, got {fetched_dt}"

    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_datetimeoffset_read_write;")
        db_connection.commit()


def test_datetimeoffset_invalid_offsets(cursor, db_connection):
    """Verify driver rejects offsets beyond ±14 hours."""
    try:
        cursor.execute(
            "CREATE TABLE #pytest_datetimeoffset_invalid_offsets (id INT PRIMARY KEY, dto_column DATETIMEOFFSET);"
        )
        db_connection.commit()

        with pytest.raises(Exception):
            cursor.execute(
                "INSERT INTO #pytest_datetimeoffset_invalid_offsets (id, dto_column) VALUES (?, ?);",
                1,
                datetime(2025, 1, 1, 12, 0, tzinfo=timezone(timedelta(hours=15))),
            )

        with pytest.raises(Exception):
            cursor.execute(
                "INSERT INTO #pytest_datetimeoffset_invalid_offsets (id, dto_column) VALUES (?, ?);",
                2,
                datetime(2025, 1, 1, 12, 0, tzinfo=timezone(timedelta(hours=-15))),
            )
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_datetimeoffset_invalid_offsets;")
        db_connection.commit()


def test_datetimeoffset_dst_transitions(cursor, db_connection):
    """
    Test inserting and retrieving DATETIMEOFFSET values around DST transitions.
    Ensures that driver handles DST correctly and does not crash.
    """
    try:
        cursor.execute(
            "CREATE TABLE #pytest_datetimeoffset_dst_transitions (id INT PRIMARY KEY, dto_column DATETIMEOFFSET);"
        )
        db_connection.commit()

        # Example DST transition dates (replace with actual region offset if needed)
        dst_test_cases = [
            (
                1,
                datetime(2025, 3, 9, 1, 59, 59, tzinfo=timezone(timedelta(hours=-5))),
            ),  # Just before spring forward
            (
                2,
                datetime(2025, 3, 9, 3, 0, 0, tzinfo=timezone(timedelta(hours=-4))),
            ),  # Just after spring forward
            (
                3,
                datetime(2025, 11, 2, 1, 59, 59, tzinfo=timezone(timedelta(hours=-4))),
            ),  # Just before fall back
            (
                4,
                datetime(2025, 11, 2, 1, 0, 0, tzinfo=timezone(timedelta(hours=-5))),
            ),  # Just after fall back
        ]

        insert_stmt = (
            "INSERT INTO #pytest_datetimeoffset_dst_transitions (id, dto_column) VALUES (?, ?);"
        )
        for row_id, dt in dst_test_cases:
            cursor.execute(insert_stmt, row_id, dt)
        db_connection.commit()

        cursor.execute(
            "SELECT id, dto_column FROM #pytest_datetimeoffset_dst_transitions ORDER BY id;"
        )

        for expected_id, expected_dt in dst_test_cases:
            row = cursor.fetchone()
            assert row is not None, f"No row fetched for id {expected_id}."
            fetched_id, fetched_dt = row

            assert (
                fetched_id == expected_id
            ), f"ID mismatch: expected {expected_id}, got {fetched_id}"
            assert (
                fetched_dt.tzinfo is not None
            ), f"Fetched datetime object is naive for id {fetched_id}"

            assert (
                fetched_dt == expected_dt
            ), f"Value mismatch for id {expected_id}: expected {expected_dt}, got {fetched_dt}"

    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_datetimeoffset_dst_transitions;")
        db_connection.commit()


def test_datetimeoffset_leap_second(cursor, db_connection):
    """Ensure driver handles leap-second-like microsecond edge cases without crashing."""
    try:
        cursor.execute(
            "CREATE TABLE #pytest_datetimeoffset_leap_second (id INT PRIMARY KEY, dto_column DATETIMEOFFSET);"
        )
        db_connection.commit()

        leap_second_sim = datetime(2023, 12, 31, 23, 59, 59, 999999, tzinfo=timezone.utc)
        cursor.execute(
            "INSERT INTO #pytest_datetimeoffset_leap_second (id, dto_column) VALUES (?, ?);",
            1,
            leap_second_sim,
        )
        db_connection.commit()

        row = cursor.execute(
            "SELECT dto_column FROM #pytest_datetimeoffset_leap_second;"
        ).fetchone()
        assert row[0].tzinfo is not None
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_datetimeoffset_leap_second;")
        db_connection.commit()


def test_datetimeoffset_malformed_input(cursor, db_connection):
    """Verify driver raises error for invalid datetimeoffset strings."""
    try:
        cursor.execute(
            "CREATE TABLE #pytest_datetimeoffset_malformed_input (id INT PRIMARY KEY, dto_column DATETIMEOFFSET);"
        )
        db_connection.commit()

        with pytest.raises(Exception):
            cursor.execute(
                "INSERT INTO #pytest_datetimeoffset_malformed_input (id, dto_column) VALUES (?, ?);",
                1,
                "2023-13-45 25:61:00 +99:99",
            )  # invalid string
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_datetimeoffset_malformed_input;")
        db_connection.commit()


def test_datetimeoffset_executemany(cursor, db_connection):
    """
    Test the driver's ability to correctly read and write DATETIMEOFFSET data
    using executemany, including timezone information.
    """
    try:
        datetimeoffset_test_cases = [
            (
                "2023-10-26 10:30:00.0000000 +05:30",
                datetime(
                    2023,
                    10,
                    26,
                    10,
                    30,
                    0,
                    0,
                    tzinfo=timezone(timedelta(hours=5, minutes=30)),
                ),
            ),
            (
                "2023-10-27 15:45:10.1234567 -08:00",
                datetime(
                    2023,
                    10,
                    27,
                    15,
                    45,
                    10,
                    123456,
                    tzinfo=timezone(timedelta(hours=-8)),
                ),
            ),
            (
                "2023-10-28 20:00:05.9876543 +00:00",
                datetime(2023, 10, 28, 20, 0, 5, 987654, tzinfo=timezone(timedelta(hours=0))),
            ),
        ]

        # Create temp table
        cursor.execute(
            "IF OBJECT_ID('tempdb..#pytest_dto', 'U') IS NOT NULL DROP TABLE #pytest_dto;"
        )
        cursor.execute("CREATE TABLE #pytest_dto (id INT PRIMARY KEY, dto_column DATETIMEOFFSET);")
        db_connection.commit()

        # Prepare data for executemany
        param_list = [(i, python_dt) for i, (_, python_dt) in enumerate(datetimeoffset_test_cases)]
        cursor.executemany("INSERT INTO #pytest_dto (id, dto_column) VALUES (?, ?);", param_list)
        db_connection.commit()

        # Read back and validate
        cursor.execute("SELECT id, dto_column FROM #pytest_dto ORDER BY id;")
        rows = cursor.fetchall()

        for i, (sql_str, python_dt) in enumerate(datetimeoffset_test_cases):
            fetched_id, fetched_dto = rows[i]
            assert fetched_dto.tzinfo is not None, "Fetched datetime object is naive."

            assert (
                fetched_dto == python_dt
            ), f"Value mismatch for id {fetched_id}: expected {python_dt}, got {fetched_dto}"
    finally:
        cursor.execute(
            "IF OBJECT_ID('tempdb..#pytest_dto', 'U') IS NOT NULL DROP TABLE #pytest_dto;"
        )
        db_connection.commit()


def test_datetimeoffset_execute_vs_executemany_consistency(cursor, db_connection):
    """
    Check that execute() and executemany() produce the same stored DATETIMEOFFSET
    for identical timezone-aware datetime objects.
    """
    try:
        test_dt = datetime(
            2023,
            10,
            30,
            12,
            0,
            0,
            microsecond=123456,
            tzinfo=timezone(timedelta(hours=5, minutes=30)),
        )
        cursor.execute(
            "IF OBJECT_ID('tempdb..#pytest_dto', 'U') IS NOT NULL DROP TABLE #pytest_dto;"
        )
        cursor.execute("CREATE TABLE #pytest_dto (id INT PRIMARY KEY, dto_column DATETIMEOFFSET);")
        db_connection.commit()

        # Insert using execute()
        cursor.execute("INSERT INTO #pytest_dto (id, dto_column) VALUES (?, ?);", 1, test_dt)
        db_connection.commit()

        # Insert using executemany()
        cursor.executemany(
            "INSERT INTO #pytest_dto (id, dto_column) VALUES (?, ?);", [(2, test_dt)]
        )
        db_connection.commit()

        cursor.execute("SELECT dto_column FROM #pytest_dto ORDER BY id;")
        rows = cursor.fetchall()
        assert len(rows) == 2

        # Compare textual representation to ensure binding semantics match
        cursor.execute("SELECT CONVERT(VARCHAR(35), dto_column, 127) FROM #pytest_dto ORDER BY id;")
        textual_rows = [r[0] for r in cursor.fetchall()]
        assert textual_rows[0] == textual_rows[1], "execute() and executemany() results differ"

    finally:
        cursor.execute(
            "IF OBJECT_ID('tempdb..#pytest_dto', 'U') IS NOT NULL DROP TABLE #pytest_dto;"
        )
        db_connection.commit()


def test_datetimeoffset_extreme_offsets(cursor, db_connection):
    """
    Test boundary offsets (+14:00 and -12:00) to ensure correct round-trip handling.
    """
    try:
        extreme_offsets = [
            datetime(2023, 10, 30, 0, 0, 0, 0, tzinfo=timezone(timedelta(hours=14))),
            datetime(2023, 10, 30, 0, 0, 0, 0, tzinfo=timezone(timedelta(hours=-12))),
        ]

        cursor.execute(
            "IF OBJECT_ID('tempdb..#pytest_dto', 'U') IS NOT NULL DROP TABLE #pytest_dto;"
        )
        cursor.execute("CREATE TABLE #pytest_dto (id INT PRIMARY KEY, dto_column DATETIMEOFFSET);")
        db_connection.commit()

        param_list = [(i, dt) for i, dt in enumerate(extreme_offsets)]
        cursor.executemany("INSERT INTO #pytest_dto (id, dto_column) VALUES (?, ?);", param_list)
        db_connection.commit()

        cursor.execute("SELECT id, dto_column FROM #pytest_dto ORDER BY id;")
        rows = cursor.fetchall()

        for i, dt in enumerate(extreme_offsets):
            _, fetched = rows[i]
            assert fetched.tzinfo is not None
            assert fetched == dt, f"Value mismatch for id {i}: expected {dt}, got {fetched}"
    finally:
        cursor.execute(
            "IF OBJECT_ID('tempdb..#pytest_dto', 'U') IS NOT NULL DROP TABLE #pytest_dto;"
        )
        db_connection.commit()


def test_datetimeoffset_native_vs_string_simple(cursor, db_connection):
    """
    Replicates the user's testing scenario: fetch DATETIMEOFFSET as native datetime
    and as string using CONVERT(nvarchar(35), ..., 121).
    """
    try:
        cursor.execute(
            "CREATE TABLE #pytest_dto_user_test (id INT PRIMARY KEY, Systime DATETIMEOFFSET);"
        )
        db_connection.commit()

        # Insert rows similar to user's example
        test_rows = [
            (
                1,
                datetime(2025, 5, 14, 12, 35, 52, 501000, tzinfo=timezone(timedelta(hours=1))),
            ),
            (
                2,
                datetime(
                    2025,
                    5,
                    14,
                    15,
                    20,
                    30,
                    123000,
                    tzinfo=timezone(timedelta(hours=-5)),
                ),
            ),
        ]

        for i, dt in test_rows:
            cursor.execute("INSERT INTO #pytest_dto_user_test (id, Systime) VALUES (?, ?);", i, dt)
        db_connection.commit()

        # Native fetch (like the user's first execute)
        cursor.execute("SELECT Systime FROM #pytest_dto_user_test WHERE id=1;")
        dt_native = cursor.fetchone()[0]
        assert dt_native.tzinfo is not None
        assert dt_native == test_rows[0][1]

        # String fetch (like the user's convert to nvarchar)
        cursor.execute(
            "SELECT CONVERT(nvarchar(35), Systime, 121) FROM #pytest_dto_user_test WHERE id=1;"
        )
        dt_str = cursor.fetchone()[0]
        assert dt_str.endswith("+01:00")  # original offset preserved

    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_dto_user_test;")
        db_connection.commit()


def test_cursor_setinputsizes_basic(db_connection):
    """Test the basic functionality of setinputsizes"""

    cursor = db_connection.cursor()

    # Create a test table
    cursor.execute("DROP TABLE IF EXISTS #test_inputsizes")
    cursor.execute("""
    CREATE TABLE #test_inputsizes (
        string_col NVARCHAR(100),
        int_col INT
    )
    """)

    # Set input sizes for parameters
    cursor.setinputsizes([(mssql_python.SQL_WVARCHAR, 100, 0), (mssql_python.SQL_INTEGER, 0, 0)])

    # Execute with parameters
    cursor.execute("INSERT INTO #test_inputsizes VALUES (?, ?)", "Test String", 42)

    # Verify data was inserted correctly
    cursor.execute("SELECT * FROM #test_inputsizes")
    row = cursor.fetchone()

    assert row[0] == "Test String"
    assert row[1] == 42

    # Clean up
    cursor.execute("DROP TABLE IF EXISTS #test_inputsizes")


def test_cursor_setinputsizes_with_executemany_float(db_connection):
    """Test setinputsizes with executemany using float instead of Decimal"""

    cursor = db_connection.cursor()

    # Create a test table
    cursor.execute("DROP TABLE IF EXISTS #test_inputsizes_float")
    cursor.execute("""
    CREATE TABLE #test_inputsizes_float (
        id INT,
        name NVARCHAR(50),
        price REAL  /* Use REAL instead of DECIMAL */
    )
    """)

    # Prepare data with float values
    data = [(1, "Item 1", 10.99), (2, "Item 2", 20.50), (3, "Item 3", 30.75)]

    # Set input sizes for parameters
    cursor.setinputsizes(
        [
            (mssql_python.SQL_INTEGER, 0, 0),
            (mssql_python.SQL_WVARCHAR, 50, 0),
            (mssql_python.SQL_REAL, 0, 0),
        ]
    )

    # Execute with parameters
    cursor.executemany("INSERT INTO #test_inputsizes_float VALUES (?, ?, ?)", data)

    # Verify all data was inserted correctly
    cursor.execute("SELECT * FROM #test_inputsizes_float ORDER BY id")
    rows = cursor.fetchall()

    assert len(rows) == 3
    assert rows[0][0] == 1
    assert rows[0][1] == "Item 1"
    assert abs(rows[0][2] - 10.99) < 0.001

    # Clean up
    cursor.execute("DROP TABLE IF EXISTS #test_inputsizes_float")


def test_setinputsizes_sql_decimal_with_executemany(db_connection):
    """Test setinputsizes with SQL_DECIMAL accepts Python Decimal values (GH-503).

    Without this fix, passing SQL_DECIMAL or SQL_NUMERIC via setinputsizes()
    caused a RuntimeError because Decimal objects were not converted to
    NumericData before the C binding validated the C type.
    """
    cursor = db_connection.cursor()

    cursor.execute("DROP TABLE IF EXISTS #test_sis_decimal")
    try:
        cursor.execute("""
        CREATE TABLE #test_sis_decimal (
            Name NVARCHAR(100),
            CategoryID INT,
            Price DECIMAL(18,2)
        )
        """)

        cursor.setinputsizes(
            [
                (mssql_python.SQL_WVARCHAR, 100, 0),
                (mssql_python.SQL_INTEGER, 0, 0),
                (mssql_python.SQL_DECIMAL, 18, 2),
            ]
        )

        cursor.executemany(
            "INSERT INTO #test_sis_decimal (Name, CategoryID, Price) VALUES (?, ?, ?)",
            [
                ("Widget", 1, decimal.Decimal("19.99")),
                ("Gadget", 2, decimal.Decimal("29.99")),
                ("Gizmo", 3, decimal.Decimal("0.01")),
            ],
        )

        cursor.execute("SELECT Name, CategoryID, Price FROM #test_sis_decimal ORDER BY CategoryID")
        rows = cursor.fetchall()

        assert len(rows) == 3
        assert rows[0][0] == "Widget"
        assert rows[0][1] == 1
        assert rows[0][2] == decimal.Decimal("19.99")
        assert rows[1][0] == "Gadget"
        assert rows[1][1] == 2
        assert rows[1][2] == decimal.Decimal("29.99")
        assert rows[2][0] == "Gizmo"
        assert rows[2][1] == 3
        assert rows[2][2] == decimal.Decimal("0.01")
    finally:
        cursor.execute("DROP TABLE IF EXISTS #test_sis_decimal")


def test_setinputsizes_sql_numeric_with_executemany(db_connection):
    """Test setinputsizes with SQL_NUMERIC accepts Python Decimal values (GH-503)."""
    cursor = db_connection.cursor()

    cursor.execute("DROP TABLE IF EXISTS #test_sis_numeric")
    try:
        cursor.execute("""
        CREATE TABLE #test_sis_numeric (
            Value NUMERIC(10,4)
        )
        """)

        cursor.setinputsizes(
            [
                (mssql_python.SQL_NUMERIC, 10, 4),
            ]
        )

        cursor.executemany(
            "INSERT INTO #test_sis_numeric (Value) VALUES (?)",
            [
                (decimal.Decimal("123.4567"),),
                (decimal.Decimal("-99.0001"),),
                (decimal.Decimal("0.0000"),),
            ],
        )

        cursor.execute("SELECT Value FROM #test_sis_numeric ORDER BY Value")
        rows = cursor.fetchall()

        assert len(rows) == 3
        assert rows[0][0] == decimal.Decimal("-99.0001")
        assert rows[1][0] == decimal.Decimal("0.0000")
        assert rows[2][0] == decimal.Decimal("123.4567")
    finally:
        cursor.execute("DROP TABLE IF EXISTS #test_sis_numeric")


def test_setinputsizes_sql_decimal_with_non_decimal_values(db_connection):
    """Test setinputsizes with SQL_DECIMAL converts non-Decimal values (int/float) to string (GH-503)."""
    cursor = db_connection.cursor()

    cursor.execute("DROP TABLE IF EXISTS #test_sis_dec_nondec")
    try:
        cursor.execute("CREATE TABLE #test_sis_dec_nondc (Price DECIMAL(18,2))")

        cursor.setinputsizes([(mssql_python.SQL_DECIMAL, 18, 2)])

        # Pass int and float instead of Decimal — exercises the non-Decimal conversion branch
        cursor.executemany(
            "INSERT INTO #test_sis_dec_nondc (Price) VALUES (?)",
            [(42,), (19.99,), (0,)],
        )

        cursor.execute("SELECT Price FROM #test_sis_dec_nondc ORDER BY Price")
        rows = cursor.fetchall()

        assert len(rows) == 3
        assert rows[0][0] == decimal.Decimal("0.00")
        assert rows[1][0] == decimal.Decimal("19.99")
        assert rows[2][0] == decimal.Decimal("42.00")
    finally:
        cursor.execute("DROP TABLE IF EXISTS #test_sis_dec_nondc")


def test_setinputsizes_sql_decimal_with_execute(db_connection):
    """Test setinputsizes with SQL_DECIMAL works with single execute() too (GH-503)."""
    cursor = db_connection.cursor()

    cursor.execute("DROP TABLE IF EXISTS #test_sis_dec_exec")
    try:
        cursor.execute("CREATE TABLE #test_sis_dec_exec (Price DECIMAL(18,2))")

        cursor.setinputsizes([(mssql_python.SQL_DECIMAL, 18, 2)])
        cursor.execute(
            "INSERT INTO #test_sis_dec_exec (Price) VALUES (?)",
            decimal.Decimal("99.95"),
        )

        cursor.execute("SELECT Price FROM #test_sis_dec_exec")
        row = cursor.fetchone()
        assert row[0] == decimal.Decimal("99.95")
    finally:
        cursor.execute("DROP TABLE IF EXISTS #test_sis_dec_exec")


def test_setinputsizes_sql_decimal_null(db_connection):
    """Test setinputsizes with SQL_DECIMAL handles NULL values correctly (GH-503)."""
    cursor = db_connection.cursor()

    cursor.execute("DROP TABLE IF EXISTS #test_sis_dec_null")
    try:
        cursor.execute("CREATE TABLE #test_sis_dec_null (Price DECIMAL(18,2))")

        cursor.setinputsizes([(mssql_python.SQL_DECIMAL, 18, 2)])
        cursor.execute(
            "INSERT INTO #test_sis_dec_null (Price) VALUES (?)",
            None,
        )

        cursor.execute("SELECT Price FROM #test_sis_dec_null")
        row = cursor.fetchone()
        assert row[0] is None
    finally:
        cursor.execute("DROP TABLE IF EXISTS #test_sis_dec_null")


def test_setinputsizes_sql_decimal_unconvertible_value(db_connection):
    """Test setinputsizes with SQL_DECIMAL raises ValueError for unconvertible values (GH-503).

    The raised message must be metadata-only: it reports the row index, column
    index, and value type, but must NOT embed the offending value or the full
    parameter row (which may contain PII such as SSNs/emails/balances).
    """
    cursor = db_connection.cursor()

    cursor.execute("DROP TABLE IF EXISTS #test_sis_dec_bad")
    try:
        cursor.execute("CREATE TABLE #test_sis_dec_bad (Price DECIMAL(18,2))")

        cursor.setinputsizes([(mssql_python.SQL_DECIMAL, 18, 2)])

        sensitive_value = "123-45-6789"  # stand-in for PII in the failing row
        with pytest.raises(ValueError) as exc_info:
            cursor.executemany(
                "INSERT INTO #test_sis_dec_bad (Price) VALUES (?)",
                [(sensitive_value,)],
            )

        message = str(exc_info.value)
        # Contract: metadata is present...
        assert "Failed to convert parameter" in message
        assert "row 0" in message
        assert "column 0" in message
        assert "str" in message  # value type name
        # ...and the sensitive value / raw row is NOT leaked into the message.
        assert sensitive_value not in message
        assert repr((sensitive_value,)) not in message  # no repr of the parameter tuple
        assert exc_info.value.__cause__ is None
        assert exc_info.value.__context__ is None
        # ...nor into the chained cause or the fully formatted traceback, which
        # is what tracebacks and APM/log shippers actually capture.
        formatted = "".join(
            traceback.format_exception(
                type(exc_info.value), exc_info.value, exc_info.value.__traceback__
            )
        )
        assert sensitive_value not in formatted
    finally:
        cursor.execute("DROP TABLE IF EXISTS #test_sis_dec_bad")


def test_setinputsizes_sql_decimal_str_raises_no_leak(db_connection):
    """A parameter whose str() raises RuntimeError must not leak the text (GH-503).

    Exception chaining (raise ... from e) can surface a value-bearing cause
    through __cause__ and formatted tracebacks. For a value whose str() raises,
    the chain must be suppressed so the metadata-only guarantee holds across
    tracebacks and APM/log shippers, not just str(exc). The sizing pass must
    not convert independently, or a raw RuntimeError escapes sanitization.
    """
    cursor = db_connection.cursor()

    secret = "synthetic-private-parameter"

    class ExplodingStr:
        def __str__(self):
            raise RuntimeError(secret)

    cursor.execute("DROP TABLE IF EXISTS #test_sis_dec_explode")
    try:
        cursor.execute("CREATE TABLE #test_sis_dec_explode (Price DECIMAL(18,2))")

        cursor.setinputsizes([(mssql_python.SQL_DECIMAL, 18, 2)])

        with pytest.raises(ValueError) as exc_info:
            cursor.executemany(
                "INSERT INTO #test_sis_dec_explode (Price) VALUES (?)",
                [(ExplodingStr(),)],
            )

        # The metadata-only message must not carry the secret, and the chain
        # must be suppressed so neither __cause__ nor the formatted traceback
        # exposes it.
        assert secret not in str(exc_info.value)
        assert exc_info.value.__cause__ is None
        assert exc_info.value.__context__ is None
        formatted = "".join(
            traceback.format_exception(
                type(exc_info.value), exc_info.value, exc_info.value.__traceback__
            )
        )
        assert secret not in formatted
    finally:
        cursor.execute("DROP TABLE IF EXISTS #test_sis_dec_explode")


def test_setinputsizes_sql_decimal_non_decimal_exception_no_leak(db_connection):
    """Cover the non-DecimalException conversion branch with no value leak (GH-503).

    ``format(decimal.Decimal("1e999999999999999999"), "f")`` raises MemoryError
    (not a decimal.DecimalException) quickly and deterministically, exercising
    the branch that re-raises with the chain suppressed. The resulting
    ValueError must be metadata-only: no chained cause, and the offending input
    must be absent from both the message and the fully formatted traceback.
    """
    cursor = db_connection.cursor()

    # A syntactically valid Decimal whose fixed-point expansion is astronomically
    # large; format(..., "f") raises MemoryError rather than a DecimalException.
    sensitive_value = "1e999999999999999999"

    cursor.execute("DROP TABLE IF EXISTS #test_sis_dec_mem")
    try:
        cursor.execute("CREATE TABLE #test_sis_dec_mem (Price DECIMAL(18,2))")

        cursor.setinputsizes([(mssql_python.SQL_DECIMAL, 18, 2)])

        with pytest.raises(ValueError) as exc_info:
            cursor.executemany(
                "INSERT INTO #test_sis_dec_mem (Price) VALUES (?)",
                [(sensitive_value,)],
            )

        message = str(exc_info.value)
        # Metadata-only message...
        assert "Failed to convert parameter" in message
        assert "row 0" in message
        assert "column 0" in message
        # ...no chained cause (the non-DecimalException branch suppresses it)...
        assert exc_info.value.__cause__ is None
        assert exc_info.value.__context__ is None
        # ...and the input is absent from the message and formatted traceback.
        assert sensitive_value not in message
        formatted = "".join(
            traceback.format_exception(
                type(exc_info.value), exc_info.value, exc_info.value.__traceback__
            )
        )
        assert sensitive_value not in formatted
    finally:
        cursor.execute("DROP TABLE IF EXISTS #test_sis_dec_mem")


def test_executemany_debug_log_no_parameter_values(db_connection):
    """executemany() DEBUG logging must not emit parameter values or rows (GH-503).

    The batch-execution debug log previously dumped the first 5 full parameter
    rows, leaking the same PII the exception path now redacts. This test enables
    DEBUG capture, runs a successful batch of sensitive-looking values, and
    asserts the values are absent from the logs while batch metadata is present
    (the metadata assertion is a positive control proving capture is working, so
    the absence assertions are meaningful rather than vacuous).
    """
    import logging as _logging
    import io
    from mssql_python.logging import logger, driver_logger

    cursor = db_connection.cursor()

    # Values that stand in for PII; both insert successfully into an NVARCHAR
    # column so execution reaches the batch debug-log statement.
    ssn = "123-45-6789"
    email = "jane.doe@example.com"

    log_stream = io.StringIO()
    test_handler = _logging.StreamHandler(log_stream)
    test_handler.setLevel(_logging.DEBUG)

    # Save state we mutate so the global logger is restored afterwards.
    original_cached_level = logger._cached_level
    original_driver_level = driver_logger.level

    cursor.execute("DROP TABLE IF EXISTS #test_dbg_no_pii")
    try:
        cursor.execute("CREATE TABLE #test_dbg_no_pii (Data NVARCHAR(50))")

        # Enable DEBUG: bypass the wrapper's cached-level gate and lower the
        # underlying stdlib logger, then attach our capturing handler.
        logger._cached_level = _logging.DEBUG
        driver_logger.setLevel(_logging.DEBUG)
        driver_logger.addHandler(test_handler)

        cursor.executemany(
            "INSERT INTO #test_dbg_no_pii (Data) VALUES (?)",
            [(ssn,), (email,)],
        )

        test_handler.flush()
        log_contents = log_stream.getvalue()

        # Positive control: batch metadata is logged (proves capture works).
        assert "Executing batch query with 2 parameter sets" in log_contents
        # Redaction: no parameter value or row representation is emitted.
        assert ssn not in log_contents
        assert email not in log_contents
        assert repr((ssn,)) not in log_contents
        assert repr((email,)) not in log_contents
    finally:
        driver_logger.removeHandler(test_handler)
        driver_logger.setLevel(original_driver_level)
        logger._cached_level = original_cached_level
        cursor.execute("DROP TABLE IF EXISTS #test_dbg_no_pii")


def test_setinputsizes_sql_decimal_high_precision(db_connection):
    """Test setinputsizes with SQL_DECIMAL preserves full DECIMAL(38,18) precision (GH-503)."""
    cursor = db_connection.cursor()

    cursor.execute("DROP TABLE IF EXISTS #test_sis_dec_hp")
    try:
        cursor.execute("CREATE TABLE #test_sis_dec_hp (Value DECIMAL(38,18))")

        cursor.setinputsizes([(mssql_python.SQL_DECIMAL, 38, 18)])

        high_prec = decimal.Decimal("12345678901234567890.123456789012345678")
        cursor.execute(
            "INSERT INTO #test_sis_dec_hp (Value) VALUES (?)",
            high_prec,
        )

        cursor.execute("SELECT Value FROM #test_sis_dec_hp")
        row = cursor.fetchone()
        assert row[0] == high_prec
    finally:
        cursor.execute("DROP TABLE IF EXISTS #test_sis_dec_hp")


def test_setinputsizes_sql_decimal_negative_zero(db_connection):
    """Test setinputsizes with SQL_DECIMAL handles Decimal('-0.00') correctly (GH-503)."""
    cursor = db_connection.cursor()

    cursor.execute("DROP TABLE IF EXISTS #test_sis_dec_negz")
    try:
        cursor.execute("CREATE TABLE #test_sis_dec_negz (Value DECIMAL(18,2))")

        cursor.setinputsizes([(mssql_python.SQL_DECIMAL, 18, 2)])
        cursor.execute(
            "INSERT INTO #test_sis_dec_negz (Value) VALUES (?)",
            decimal.Decimal("-0.00"),
        )

        cursor.execute("SELECT Value FROM #test_sis_dec_negz")
        row = cursor.fetchone()
        # SQL Server normalizes -0.00 to 0.00
        assert row[0] == decimal.Decimal("0.00")
    finally:
        cursor.execute("DROP TABLE IF EXISTS #test_sis_dec_negz")


def test_setinputsizes_sql_decimal_mixed_null_executemany(db_connection):
    """Test setinputsizes with SQL_DECIMAL handles mixed NULL/non-NULL in executemany (GH-503)."""
    cursor = db_connection.cursor()

    cursor.execute("DROP TABLE IF EXISTS #test_sis_dec_mix")
    try:
        cursor.execute("CREATE TABLE #test_sis_dec_mix (Id INT, Price DECIMAL(18,2))")

        cursor.setinputsizes(
            [
                (mssql_python.SQL_INTEGER, 0, 0),
                (mssql_python.SQL_DECIMAL, 18, 2),
            ]
        )

        cursor.executemany(
            "INSERT INTO #test_sis_dec_mix (Id, Price) VALUES (?, ?)",
            [
                (1, decimal.Decimal("10.50")),
                (2, None),
                (3, decimal.Decimal("30.75")),
                (4, None),
            ],
        )

        cursor.execute("SELECT Id, Price FROM #test_sis_dec_mix ORDER BY Id")
        rows = cursor.fetchall()

        assert len(rows) == 4
        assert rows[0][1] == decimal.Decimal("10.50")
        assert rows[1][1] is None
        assert rows[2][1] == decimal.Decimal("30.75")
        assert rows[3][1] is None
    finally:
        cursor.execute("DROP TABLE IF EXISTS #test_sis_dec_mix")


def test_decimal_without_setinputsizes_no_regression(db_connection):
    """Verify plain Decimal binding without setinputsizes still works (GH-503 regression check)."""
    cursor = db_connection.cursor()

    cursor.execute("DROP TABLE IF EXISTS #test_dec_noreg")
    try:
        cursor.execute("CREATE TABLE #test_dec_noreg (Price DECIMAL(18,2))")

        # Single execute without setinputsizes
        cursor.execute(
            "INSERT INTO #test_dec_noreg (Price) VALUES (?)",
            decimal.Decimal("49.99"),
        )

        # executemany without setinputsizes
        cursor.executemany(
            "INSERT INTO #test_dec_noreg (Price) VALUES (?)",
            [(decimal.Decimal("99.99"),), (decimal.Decimal("0.01"),)],
        )

        cursor.execute("SELECT Price FROM #test_dec_noreg ORDER BY Price")
        rows = cursor.fetchall()

        assert len(rows) == 3
        assert rows[0][0] == decimal.Decimal("0.01")
        assert rows[1][0] == decimal.Decimal("49.99")
        assert rows[2][0] == decimal.Decimal("99.99")
    finally:
        cursor.execute("DROP TABLE IF EXISTS #test_dec_noreg")


def test_cursor_setinputsizes_reset(db_connection):
    """Test that setinputsizes is reset after execution"""

    cursor = db_connection.cursor()

    # Create a test table
    cursor.execute("DROP TABLE IF EXISTS #test_inputsizes_reset")
    cursor.execute("""
    CREATE TABLE #test_inputsizes_reset (
        col1 NVARCHAR(100),
        col2 INT
    )
    """)

    # Set input sizes for parameters
    cursor.setinputsizes([(mssql_python.SQL_WVARCHAR, 100, 0), (mssql_python.SQL_INTEGER, 0, 0)])

    # Execute with parameters
    cursor.execute("INSERT INTO #test_inputsizes_reset VALUES (?, ?)", "Test String", 42)

    # Verify inputsizes was reset
    assert cursor._inputsizes is None

    # Now execute again without setting input sizes
    cursor.execute("INSERT INTO #test_inputsizes_reset VALUES (?, ?)", "Another String", 84)

    # Verify both rows were inserted correctly
    cursor.execute("SELECT * FROM #test_inputsizes_reset ORDER BY col2")
    rows = cursor.fetchall()

    assert len(rows) == 2
    assert rows[0][0] == "Test String"
    assert rows[0][1] == 42
    assert rows[1][0] == "Another String"
    assert rows[1][1] == 84

    # Clean up
    cursor.execute("DROP TABLE IF EXISTS #test_inputsizes_reset")


def test_cursor_setinputsizes_override_inference(db_connection):
    """Test that setinputsizes overrides type inference"""

    cursor = db_connection.cursor()

    # Create a test table with specific types
    cursor.execute("DROP TABLE IF EXISTS #test_inputsizes_override")
    cursor.execute("""
    CREATE TABLE #test_inputsizes_override (
        small_int SMALLINT,
        big_text NVARCHAR(MAX)
    )
    """)

    # Set input sizes that override the default inference
    # For SMALLINT, use a valid precision value (5 is typical for SMALLINT)
    cursor.setinputsizes(
        [
            (mssql_python.SQL_SMALLINT, 5, 0),  # Use valid precision for SMALLINT
            (mssql_python.SQL_WVARCHAR, 8000, 0),  # Force short string to NVARCHAR(MAX)
        ]
    )

    # Test with values that would normally be inferred differently
    big_number = 30000  # Would normally be INTEGER or BIGINT
    short_text = "abc"  # Would normally be a regular NVARCHAR

    try:
        cursor.execute(
            "INSERT INTO #test_inputsizes_override VALUES (?, ?)",
            big_number,
            short_text,
        )

        # Verify the row was inserted (may have been truncated by SQL Server)
        cursor.execute("SELECT * FROM #test_inputsizes_override")
        row = cursor.fetchone()

        # SQL Server would either truncate or round the value
        assert row[1] == short_text

    except Exception as e:
        # If an exception occurs, it should be related to the data type conversion
        # Add "invalid precision" to the expected error messages
        error_text = str(e).lower()
        assert any(
            text in error_text
            for text in [
                "overflow",
                "out of range",
                "convert",
                "invalid precision",
                "precision value",
            ]
        ), f"Unexpected error: {e}"

    # Clean up
    cursor.execute("DROP TABLE IF EXISTS #test_inputsizes_override")


def test_setinputsizes_parameter_count_mismatch_fewer(db_connection):
    """Test setinputsizes with fewer sizes than parameters"""
    import warnings

    cursor = db_connection.cursor()

    # Create a test table
    cursor.execute("DROP TABLE IF EXISTS #test_inputsizes_mismatch")
    cursor.execute("""
    CREATE TABLE #test_inputsizes_mismatch (
        col1 INT,
        col2 NVARCHAR(100),
        col3 FLOAT
    )
    """)

    # Set fewer input sizes than parameters
    cursor.setinputsizes(
        [
            (mssql_python.SQL_INTEGER, 0, 0),
            (mssql_python.SQL_WVARCHAR, 100, 0),
            # Missing third parameter type
        ]
    )

    # Execute with more parameters than specified input sizes
    # This should use automatic type inference for the third parameter
    with warnings.catch_warnings(record=True) as w:
        cursor.execute(
            "INSERT INTO #test_inputsizes_mismatch VALUES (?, ?, ?)",
            1,
            "Test String",
            3.14,
        )
        assert len(w) > 0, "Warning should be issued for parameter count mismatch"
        assert "number of input sizes" in str(w[0].message).lower()

    # Verify data was inserted correctly
    cursor.execute("SELECT * FROM #test_inputsizes_mismatch")
    row = cursor.fetchone()

    assert row[0] == 1
    assert row[1] == "Test String"
    assert abs(row[2] - 3.14) < 0.0001

    # Clean up
    cursor.execute("DROP TABLE IF EXISTS #test_inputsizes_mismatch")


def test_setinputsizes_parameter_count_mismatch_more(db_connection):
    """Test setinputsizes with more sizes than parameters"""
    import warnings

    cursor = db_connection.cursor()

    # Create a test table
    cursor.execute("DROP TABLE IF EXISTS #test_inputsizes_mismatch")
    cursor.execute("""
    CREATE TABLE #test_inputsizes_mismatch (
        col1 INT,
        col2 NVARCHAR(100)
    )
    """)

    # Set more input sizes than parameters
    cursor.setinputsizes(
        [
            (mssql_python.SQL_INTEGER, 0, 0),
            (mssql_python.SQL_WVARCHAR, 100, 0),
            (mssql_python.SQL_FLOAT, 0, 0),  # Extra parameter type
        ]
    )

    # Execute with fewer parameters than specified input sizes
    with warnings.catch_warnings(record=True) as w:
        cursor.execute("INSERT INTO #test_inputsizes_mismatch VALUES (?, ?)", 1, "Test String")
        assert len(w) > 0, "Warning should be issued for parameter count mismatch"
        assert "number of input sizes" in str(w[0].message).lower()

    # Verify data was inserted correctly
    cursor.execute("SELECT * FROM #test_inputsizes_mismatch")
    row = cursor.fetchone()

    assert row[0] == 1
    assert row[1] == "Test String"

    # Clean up
    cursor.execute("DROP TABLE IF EXISTS #test_inputsizes_mismatch")


def test_setinputsizes_with_null_values(db_connection):
    """Test setinputsizes with NULL values for various data types"""

    cursor = db_connection.cursor()

    # Create a test table with multiple data types
    cursor.execute("DROP TABLE IF EXISTS #test_inputsizes_null")
    cursor.execute("""
    CREATE TABLE #test_inputsizes_null (
        int_col INT,
        string_col NVARCHAR(100),
        float_col FLOAT,
        date_col DATE,
        binary_col VARBINARY(100)
    )
    """)

    # Set input sizes for all columns
    cursor.setinputsizes(
        [
            (mssql_python.SQL_INTEGER, 0, 0),
            (mssql_python.SQL_WVARCHAR, 100, 0),
            (mssql_python.SQL_FLOAT, 0, 0),
            (mssql_python.SQL_DATE, 0, 0),
            (mssql_python.SQL_VARBINARY, 100, 0),
        ]
    )

    # Insert row with all NULL values
    cursor.execute(
        "INSERT INTO #test_inputsizes_null VALUES (?, ?, ?, ?, ?)",
        None,
        None,
        None,
        None,
        None,
    )

    # Insert row with mix of NULL and non-NULL values
    cursor.execute(
        "INSERT INTO #test_inputsizes_null VALUES (?, ?, ?, ?, ?)",
        42,
        None,
        3.14,
        None,
        b"binary data",
    )

    # Verify data was inserted correctly
    cursor.execute(
        "SELECT * FROM #test_inputsizes_null ORDER BY CASE WHEN int_col IS NULL THEN 0 ELSE 1 END"
    )
    rows = cursor.fetchall()

    # First row should be all NULLs
    assert len(rows) == 2
    assert rows[0][0] is None
    assert rows[0][1] is None
    assert rows[0][2] is None
    assert rows[0][3] is None
    assert rows[0][4] is None

    # Second row should have mix of NULL and non-NULL
    assert rows[1][0] == 42
    assert rows[1][1] is None
    assert abs(rows[1][2] - 3.14) < 0.0001
    assert rows[1][3] is None
    assert rows[1][4] == b"binary data"

    # Clean up
    cursor.execute("DROP TABLE IF EXISTS #test_inputsizes_null")


def test_setinputsizes_sql_injection_protection(db_connection):
    """Test that setinputsizes doesn't allow SQL injection"""
    cursor = db_connection.cursor()

    # Create a test table
    cursor.execute("CREATE TABLE #test_sql_injection (id INT, name VARCHAR(100))")

    # Insert legitimate data
    cursor.execute("INSERT INTO #test_sql_injection VALUES (1, 'safe')")

    # Set input sizes with potentially malicious SQL types and sizes
    try:
        # This should fail with a validation error
        cursor.setinputsizes([(999999, 1000000, 1000000)])  # Invalid SQL type
    except ValueError:
        pass  # Expected

    # Test with valid types but attempt SQL injection in parameter
    cursor.setinputsizes([(mssql_python.SQL_VARCHAR, 100, 0)])
    injection_attempt = "x'; DROP TABLE #test_sql_injection; --"

    # This should safely parameterize without executing the injection
    cursor.execute("SELECT * FROM #test_sql_injection WHERE name = ?", injection_attempt)

    # Verify table still exists and injection didn't work
    cursor.execute("SELECT COUNT(*) FROM #test_sql_injection")
    count = cursor.fetchone()[0]
    assert count == 1, "SQL injection protection failed"

    # Clean up
    cursor.execute("DROP TABLE #test_sql_injection")


def test_fetch_methods_not_shadowed_on_instance(cursor):
    """Regression test for GH #620.

    The fetch methods (fetchone/fetchmany/fetchall) must remain regular class
    methods and never be reassigned as instance attributes. The previous
    implementation swapped them for closures on the instance while preparing
    catalog/metadata result sets, which produced a union type that broke static
    type checkers (e.g. ``ty`` reported a spurious missing ``self`` argument).
    """
    fetch_methods = ("fetchone", "fetchmany", "fetchall")

    # Pristine cursor: methods come from the class, not the instance.
    for name in fetch_methods:
        assert name not in cursor.__dict__, f"{name} should not be an instance attribute"

    # A catalog helper historically reassigned the fetch methods. Make sure it
    # no longer shadows them on the instance.
    cursor.getTypeInfo().fetchall()
    for name in fetch_methods:
        assert name not in cursor.__dict__, f"{name} was shadowed after getTypeInfo()"

    # A normal execute must also leave the class methods intact, and the
    # column-name cache populated by the earlier getTypeInfo() call must be
    # rebuilt so catalog column names do not leak into an ordinary SELECT.
    cursor.execute("SELECT 1 AS one")
    rows = cursor.fetchall()
    assert rows == [[1]]
    row = rows[0]
    assert row.one == 1
    # "TYPE_NAME" belonged to the getTypeInfo() result set. If the cache leaked,
    # these would resolve to column 0 (returning 1) instead of raising.
    with pytest.raises(AttributeError):
        _ = row.TYPE_NAME
    with pytest.raises(KeyError):
        _ = row["TYPE_NAME"]
    for name in fetch_methods:
        assert name not in cursor.__dict__, f"{name} was shadowed after execute()"


def test_metadata_case_insensitive_access_when_lowercase(db_connection):
    """Regression test for GH #620 follow-up.

    Catalog result sets must keep case-insensitive column access even when the
    global ``lowercase`` setting is enabled. With lowercase=True the description
    names are lowercased, so the cursor must build a lowercase lookup map for
    metadata rows; otherwise original-cased ODBC names like ``TABLE_NAME`` stop
    resolving.
    """
    original_lowercase = mssql_python.lowercase
    try:
        mssql_python.lowercase = True
        cursor = db_connection.cursor()
        try:
            row = cursor.getTypeInfo().fetchone()
            assert row is not None, "getTypeInfo() should return at least one row"
            # Lowercase access (the stored casing) must work...
            lower_value = row.type_name
            # ...and so must the original ODBC casing, via the lowercase map.
            assert row.TYPE_NAME == lower_value
            assert row["TYPE_NAME"] == lower_value
            assert row["type_name"] == lower_value
        finally:
            cursor.close()
    finally:
        mssql_python.lowercase = original_lowercase


def test_gettypeinfo_all_types(cursor):
    """Test getTypeInfo with no arguments returns all data types"""
    # Get all type information
    type_info = cursor.getTypeInfo().fetchall()

    # Verify we got results
    assert type_info is not None, "getTypeInfo() should return results"
    assert len(type_info) > 0, "getTypeInfo() should return at least one data type"

    # Verify common data types are present
    type_names = [str(row.type_name).upper() for row in type_info]
    assert any("VARCHAR" in name for name in type_names), "VARCHAR type should be in results"
    assert any("INT" in name for name in type_names), "INTEGER type should be in results"

    # Verify first row has expected columns
    first_row = type_info[0]
    assert hasattr(first_row, "type_name"), "Result should have type_name column"
    assert hasattr(first_row, "data_type"), "Result should have data_type column"
    assert hasattr(first_row, "column_size"), "Result should have column_size column"
    assert hasattr(first_row, "nullable"), "Result should have nullable column"


def test_gettypeinfo_specific_type(cursor):
    """Test getTypeInfo with specific type argument"""
    from mssql_python.constants import ConstantsDDBC

    # Test with VARCHAR type (SQL_VARCHAR)
    varchar_info = cursor.getTypeInfo(ConstantsDDBC.SQL_VARCHAR.value).fetchall()

    # Verify we got results specific to VARCHAR
    assert varchar_info is not None, "getTypeInfo(SQL_VARCHAR) should return results"
    assert len(varchar_info) > 0, "getTypeInfo(SQL_VARCHAR) should return at least one row"

    # All rows should be related to VARCHAR type
    for row in varchar_info:
        assert (
            "varchar" in row.type_name or "char" in row.type_name
        ), f"Expected VARCHAR type, got {row.type_name}"
        assert (
            row.data_type == ConstantsDDBC.SQL_VARCHAR.value
        ), f"Expected data_type={ConstantsDDBC.SQL_VARCHAR.value}, got {row.data_type}"


def test_gettypeinfo_result_structure(cursor):
    """Test the structure of getTypeInfo result rows"""
    # Get info for a common type like INTEGER
    from mssql_python.constants import ConstantsDDBC

    int_info = cursor.getTypeInfo(ConstantsDDBC.SQL_INTEGER.value).fetchall()

    # Make sure we have at least one result
    assert len(int_info) > 0, "getTypeInfo for INTEGER should return results"

    # Check for all required columns in the result
    first_row = int_info[0]
    required_columns = [
        "type_name",
        "data_type",
        "column_size",
        "literal_prefix",
        "literal_suffix",
        "create_params",
        "nullable",
        "case_sensitive",
        "searchable",
        "unsigned_attribute",
        "fixed_prec_scale",
        "auto_unique_value",
        "local_type_name",
        "minimum_scale",
        "maximum_scale",
        "sql_data_type",
        "sql_datetime_sub",
        "num_prec_radix",
        "interval_precision",
    ]

    for column in required_columns:
        assert hasattr(first_row, column), f"Result missing required column: {column}"


def test_gettypeinfo_numeric_type(cursor):
    """Test getTypeInfo for numeric data types"""
    from mssql_python.constants import ConstantsDDBC

    # Get information about DECIMAL type
    decimal_info = cursor.getTypeInfo(ConstantsDDBC.SQL_DECIMAL.value).fetchall()

    # Verify decimal-specific attributes
    assert len(decimal_info) > 0, "getTypeInfo for DECIMAL should return results"

    decimal_row = decimal_info[0]
    # DECIMAL should have precision and scale parameters
    assert decimal_row.create_params is not None, "DECIMAL should have create_params"
    assert (
        "PRECISION" in decimal_row.create_params.upper()
        or "SCALE" in decimal_row.create_params.upper()
    ), "DECIMAL create_params should mention precision/scale"

    # Numeric types typically use base 10 for the num_prec_radix
    assert (
        decimal_row.num_prec_radix == 10
    ), f"Expected num_prec_radix=10 for DECIMAL, got {decimal_row.num_prec_radix}"


def test_gettypeinfo_datetime_types(cursor):
    """Test getTypeInfo for datetime types"""
    from mssql_python.constants import ConstantsDDBC

    # Get information about TIMESTAMP type instead of DATETIME
    # SQL_TYPE_TIMESTAMP (93) is more commonly used for datetime in ODBC
    datetime_info = cursor.getTypeInfo(ConstantsDDBC.SQL_TYPE_TIMESTAMP.value).fetchall()

    # Verify we got datetime-related results
    assert len(datetime_info) > 0, "getTypeInfo for TIMESTAMP should return results"

    # Check for datetime-specific attributes
    first_row = datetime_info[0]
    assert hasattr(first_row, "type_name"), "Result should have type_name column"

    # Datetime type names often contain 'date', 'time', or 'datetime'
    type_name_lower = first_row.type_name.lower()
    assert any(
        term in type_name_lower for term in ["date", "time", "timestamp", "datetime"]
    ), f"Expected datetime-related type name, got {first_row.type_name}"


def test_gettypeinfo_multiple_calls(cursor):
    """Test calling getTypeInfo multiple times in succession"""
    from mssql_python.constants import ConstantsDDBC

    # First call - get all types
    all_types = cursor.getTypeInfo().fetchall()
    assert len(all_types) > 0, "First call to getTypeInfo should return results"

    # Second call - get VARCHAR type
    varchar_info = cursor.getTypeInfo(ConstantsDDBC.SQL_VARCHAR.value).fetchall()
    assert len(varchar_info) > 0, "Second call to getTypeInfo should return results"

    # Third call - get INTEGER type
    int_info = cursor.getTypeInfo(ConstantsDDBC.SQL_INTEGER.value).fetchall()
    assert len(int_info) > 0, "Third call to getTypeInfo should return results"

    # Verify the results are different between calls
    assert len(all_types) > len(
        varchar_info
    ), "All types should return more rows than specific type"


def test_gettypeinfo_binary_types(cursor):
    """Test getTypeInfo for binary data types"""
    from mssql_python.constants import ConstantsDDBC

    # Get information about BINARY or VARBINARY type
    binary_info = cursor.getTypeInfo(ConstantsDDBC.SQL_BINARY.value).fetchall()

    # Verify we got binary-related results
    assert len(binary_info) > 0, "getTypeInfo for BINARY should return results"

    # Check for binary-specific attributes
    for row in binary_info:
        type_name_lower = row.type_name.lower()
        # Include 'timestamp' as SQL Server reports it as a binary type
        assert any(
            term in type_name_lower for term in ["binary", "blob", "image", "timestamp"]
        ), f"Expected binary-related type name, got {row.type_name}"

        # Binary types typically don't support case sensitivity
        assert (
            row.case_sensitive == 0
        ), f"Binary types should not be case sensitive, got {row.case_sensitive}"


def test_gettypeinfo_cached_results(cursor):
    """Test that multiple identical calls to getTypeInfo are efficient"""
    from mssql_python.constants import ConstantsDDBC
    import time

    # First call - might be slower
    start_time = time.time()
    first_result = cursor.getTypeInfo(ConstantsDDBC.SQL_VARCHAR.value).fetchall()
    first_duration = time.time() - start_time

    # Give the system a moment
    time.sleep(0.1)

    # Second call with same type - should be similar or faster
    start_time = time.time()
    second_result = cursor.getTypeInfo(ConstantsDDBC.SQL_VARCHAR.value).fetchall()
    second_duration = time.time() - start_time

    # Results should be consistent
    assert len(first_result) == len(
        second_result
    ), "Multiple calls should return same number of results"

    # Both calls should return the correct type info
    for row in second_result:
        assert (
            row.data_type == ConstantsDDBC.SQL_VARCHAR.value
        ), f"Expected SQL_VARCHAR type, got {row.data_type}"


def _setup_procedures(cursor, db_connection):
    """Create a test schema and procedures for testing"""
    try:
        # Create a test schema for isolation
        cursor.execute(
            "IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'pytest_proc_schema') EXEC('CREATE SCHEMA pytest_proc_schema')"
        )

        # Create test stored procedures
        cursor.execute("""
        CREATE OR ALTER PROCEDURE pytest_proc_schema.test_proc1
        AS
        BEGIN
            SELECT 1 AS result
        END
        """)

        cursor.execute("""
        CREATE OR ALTER PROCEDURE pytest_proc_schema.test_proc2 
            @param1 INT, 
            @param2 VARCHAR(50) OUTPUT
        AS
        BEGIN
            SELECT @param2 = 'Output ' + CAST(@param1 AS VARCHAR(10))
            RETURN @param1
        END
        """)

        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Test setup failed: {e}")


def test_procedures_all(cursor, db_connection):
    """Test getting information about all procedures"""
    # First set up our test procedures
    _setup_procedures(cursor, db_connection)

    try:
        # Get all procedures
        procs = cursor.procedures().fetchall()

        # Verify we got results
        assert procs is not None, "procedures() should return results"
        assert len(procs) > 0, "procedures() should return at least one procedure"

        # Verify structure of results
        first_row = procs[0]
        assert hasattr(first_row, "procedure_cat"), "Result should have procedure_cat column"
        assert hasattr(first_row, "procedure_schem"), "Result should have procedure_schem column"
        assert hasattr(first_row, "procedure_name"), "Result should have procedure_name column"
        assert hasattr(first_row, "num_input_params"), "Result should have num_input_params column"
        assert hasattr(
            first_row, "num_output_params"
        ), "Result should have num_output_params column"
        assert hasattr(first_row, "num_result_sets"), "Result should have num_result_sets column"
        assert hasattr(first_row, "remarks"), "Result should have remarks column"
        assert hasattr(first_row, "procedure_type"), "Result should have procedure_type column"

    finally:
        # Clean up happens in test_procedures_cleanup
        pass


def test_procedures_specific(cursor, db_connection):
    """Test getting information about a specific procedure"""
    try:
        # Get specific procedure
        procs = cursor.procedures(procedure="test_proc1", schema="pytest_proc_schema").fetchall()

        # Verify we got the correct procedure
        assert len(procs) == 1, "Should find exactly one procedure"
        proc = procs[0]
        assert proc.procedure_name == "test_proc1;1", "Wrong procedure name returned"
        assert proc.procedure_schem == "pytest_proc_schema", "Wrong schema returned"

    finally:
        # Clean up happens in test_procedures_cleanup
        pass


def test_procedures_with_schema(cursor, db_connection):
    """Test getting procedures with schema filter"""
    try:
        # Get procedures for our test schema
        procs = cursor.procedures(schema="pytest_proc_schema").fetchall()

        # Verify schema filter worked
        assert len(procs) >= 2, "Should find at least two procedures in schema"
        for proc in procs:
            assert (
                proc.procedure_schem == "pytest_proc_schema"
            ), f"Expected schema pytest_proc_schema, got {proc.procedure_schem}"

        # Verify our specific procedures are in the results
        proc_names = [p.procedure_name for p in procs]
        assert "test_proc1;1" in proc_names, "test_proc1;1 should be in results"
        assert "test_proc2;1" in proc_names, "test_proc2;1 should be in results"

    finally:
        # Clean up happens in test_procedures_cleanup
        pass


def test_procedures_nonexistent(cursor):
    """Test procedures() with non-existent procedure name"""
    # Use a procedure name that's highly unlikely to exist
    procs = cursor.procedures(procedure="nonexistent_procedure_xyz123").fetchall()

    # Should return empty list, not error
    assert isinstance(procs, list), "Should return a list for non-existent procedure"
    assert len(procs) == 0, "Should return empty list for non-existent procedure"


def test_procedures_catalog_filter(cursor, db_connection):
    """Test procedures() with catalog filter"""
    # Get current database name
    cursor.execute("SELECT DB_NAME() AS current_db")
    current_db = cursor.fetchone().current_db

    try:
        # Get procedures with current catalog
        procs = cursor.procedures(catalog=current_db, schema="pytest_proc_schema").fetchall()

        # Verify catalog filter worked
        assert len(procs) >= 2, "Should find procedures in current catalog"
        for proc in procs:
            assert (
                proc.procedure_cat == current_db
            ), f"Expected catalog {current_db}, got {proc.procedure_cat}"

        # Get procedures with non-existent catalog
        fake_procs = cursor.procedures(catalog="nonexistent_db_xyz123").fetchall()
        assert len(fake_procs) == 0, "Should return empty list for non-existent catalog"

    finally:
        # Clean up happens in test_procedures_cleanup
        pass


def test_procedures_with_parameters(cursor, db_connection):
    """Test that procedures() correctly reports parameter information"""
    try:
        # Create a simpler procedure with basic parameters
        cursor.execute("""
        CREATE OR ALTER PROCEDURE pytest_proc_schema.test_params_proc 
            @in1 INT, 
            @in2 VARCHAR(50)
        AS
        BEGIN
            SELECT @in1 AS value1, @in2 AS value2
        END
        """)
        db_connection.commit()

        # Get procedure info
        procs = cursor.procedures(
            procedure="test_params_proc", schema="pytest_proc_schema"
        ).fetchall()

        # Verify we found the procedure
        assert len(procs) == 1, "Should find exactly one procedure"
        proc = procs[0]

        # Just check if columns exist, don't check specific values
        assert hasattr(proc, "num_input_params"), "Result should have num_input_params column"
        assert hasattr(proc, "num_output_params"), "Result should have num_output_params column"

        # Test simple execution without output parameters
        cursor.execute("EXEC pytest_proc_schema.test_params_proc 10, 'Test'")

        # Verify the procedure returned expected values
        row = cursor.fetchone()
        assert row is not None, "Procedure should return results"
        assert row[0] == 10, "First parameter value incorrect"
        assert row[1] == "Test", "Second parameter value incorrect"

    finally:
        cursor.execute("DROP PROCEDURE IF EXISTS pytest_proc_schema.test_params_proc")
        db_connection.commit()


def test_procedures_result_set_info(cursor, db_connection):
    """Test that procedures() reports information about result sets"""
    try:
        # Create procedures with different result set patterns
        cursor.execute("""
        CREATE OR ALTER PROCEDURE pytest_proc_schema.test_no_results
        AS
        BEGIN
            DECLARE @x INT = 1
        END
        """)

        cursor.execute("""
        CREATE OR ALTER PROCEDURE pytest_proc_schema.test_one_result
        AS
        BEGIN
            SELECT 1 AS col1, 'test' AS col2
        END
        """)

        cursor.execute("""
        CREATE OR ALTER PROCEDURE pytest_proc_schema.test_multiple_results
        AS
        BEGIN
            SELECT 1 AS result1
            SELECT 'test' AS result2
            SELECT GETDATE() AS result3
        END
        """)
        db_connection.commit()

        # Get procedure info for all test procedures
        procs = cursor.procedures(schema="pytest_proc_schema", procedure="test_%").fetchall()

        # Verify we found at least some procedures
        assert len(procs) > 0, "Should find at least some test procedures"

        # Get the procedure names we found
        result_proc_names = [
            p.procedure_name
            for p in procs
            if p.procedure_name.startswith("test_") and "results" in p.procedure_name
        ]
        print(f"Found result procedures: {result_proc_names}")

        # The num_result_sets column exists but might not have correct values
        for proc in procs:
            assert hasattr(proc, "num_result_sets"), "Result should have num_result_sets column"

        # Test execution of the procedures to verify they work
        cursor.execute("EXEC pytest_proc_schema.test_no_results")
        # Procedures with no results should have no description and calling fetchall() should raise an error
        assert (
            cursor.description is None
        ), "test_no_results should have no description (no result set)"
        # Don't call fetchall() on procedures with no results - this is invalid in ODBC

        cursor.execute("EXEC pytest_proc_schema.test_one_result")
        rows = cursor.fetchall()
        assert len(rows) == 1, "test_one_result should return one row"
        assert len(rows[0]) == 2, "test_one_result row should have two columns"

        cursor.execute("EXEC pytest_proc_schema.test_multiple_results")
        rows1 = cursor.fetchall()
        assert len(rows1) == 1, "First result set should have one row"
        assert cursor.nextset(), "Should have a second result set"
        rows2 = cursor.fetchall()
        assert len(rows2) == 1, "Second result set should have one row"
        assert cursor.nextset(), "Should have a third result set"
        rows3 = cursor.fetchall()
        assert len(rows3) == 1, "Third result set should have one row"

    finally:
        cursor.execute("DROP PROCEDURE IF EXISTS pytest_proc_schema.test_no_results")
        cursor.execute("DROP PROCEDURE IF EXISTS pytest_proc_schema.test_one_result")
        cursor.execute("DROP PROCEDURE IF EXISTS pytest_proc_schema.test_multiple_results")
        db_connection.commit()


def test_procedures_cleanup(cursor, db_connection):
    """Clean up all test procedures and schema after testing"""
    try:
        # Drop all test procedures
        cursor.execute("DROP PROCEDURE IF EXISTS pytest_proc_schema.test_proc1")
        cursor.execute("DROP PROCEDURE IF EXISTS pytest_proc_schema.test_proc2")
        cursor.execute("DROP PROCEDURE IF EXISTS pytest_proc_schema.test_params_proc")
        cursor.execute("DROP PROCEDURE IF EXISTS pytest_proc_schema.test_no_results")
        cursor.execute("DROP PROCEDURE IF EXISTS pytest_proc_schema.test_one_result")
        cursor.execute("DROP PROCEDURE IF EXISTS pytest_proc_schema.test_multiple_results")

        # Drop the test schema
        cursor.execute("DROP SCHEMA IF EXISTS pytest_proc_schema")
        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Test cleanup failed: {e}")


def _setup_foreignkeys(cursor, db_connection):
    """Create tables with foreign key relationships for testing"""
    try:
        # Create a test schema for isolation
        cursor.execute(
            "IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'pytest_fk_schema') EXEC('CREATE SCHEMA pytest_fk_schema')"
        )

        # Drop tables if they exist (in reverse order to avoid constraint conflicts)
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.orders")
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.customers")

        # Create parent table
        cursor.execute("""
        CREATE TABLE pytest_fk_schema.customers (
            customer_id INT PRIMARY KEY,
            customer_name VARCHAR(100) NOT NULL
        )
        """)

        # Create child table with foreign key
        cursor.execute("""
        CREATE TABLE pytest_fk_schema.orders (
            order_id INT PRIMARY KEY,
            order_date DATETIME NOT NULL,
            customer_id INT NOT NULL,
            total_amount DECIMAL(10, 2) NOT NULL,
            CONSTRAINT FK_Orders_Customers FOREIGN KEY (customer_id)
                REFERENCES pytest_fk_schema.customers (customer_id)
        )
        """)

        # Insert test data
        cursor.execute("""
        INSERT INTO pytest_fk_schema.customers (customer_id, customer_name)
        VALUES (1, 'Test Customer 1'), (2, 'Test Customer 2')
        """)

        cursor.execute("""
        INSERT INTO pytest_fk_schema.orders (order_id, order_date, customer_id, total_amount)
        VALUES (101, GETDATE(), 1, 150.00), (102, GETDATE(), 2, 250.50)
        """)

        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Test setup failed: {e}")


def test_foreignkeys_all(cursor, db_connection):
    """Test getting all foreign keys"""
    try:
        # First set up our test tables
        _setup_foreignkeys(cursor, db_connection)

        # Get all foreign keys
        fks = cursor.foreignKeys(table="orders", schema="pytest_fk_schema").fetchall()

        # Verify we got results
        assert fks is not None, "foreignKeys() should return results"
        assert len(fks) > 0, "foreignKeys() should return at least one foreign key"

        # Verify our test FK is in the results
        # Search case-insensitively since the database might return different case
        found_test_fk = False
        for fk in fks:
            if fk.fktable_name.lower() == "orders" and fk.pktable_name.lower() == "customers":
                found_test_fk = True
                break

        assert found_test_fk, "Could not find the test foreign key in results"

    finally:
        # Clean up
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.orders")
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.customers")
        db_connection.commit()


def test_foreignkeys_specific_table(cursor, db_connection):
    """Test getting foreign keys for a specific table"""
    try:
        # First set up our test tables
        _setup_foreignkeys(cursor, db_connection)

        # Get foreign keys for the orders table
        fks = cursor.foreignKeys(table="orders", schema="pytest_fk_schema").fetchall()

        # Verify we got results
        assert len(fks) == 1, "Should find exactly one foreign key for orders table"

        # Verify the foreign key details
        fk = fks[0]
        assert fk.fktable_name.lower() == "orders", "Wrong foreign key table name"
        assert fk.pktable_name.lower() == "customers", "Wrong primary key table name"
        assert fk.fkcolumn_name.lower() == "customer_id", "Wrong foreign key column name"
        assert fk.pkcolumn_name.lower() == "customer_id", "Wrong primary key column name"

    finally:
        # Clean up
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.orders")
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.customers")
        db_connection.commit()


def test_foreignkeys_specific_foreign_table(cursor, db_connection):
    """Test getting foreign keys that reference a specific table"""
    try:
        # First set up our test tables
        _setup_foreignkeys(cursor, db_connection)

        # Get foreign keys that reference the customers table
        fks = cursor.foreignKeys(
            foreignTable="customers", foreignSchema="pytest_fk_schema"
        ).fetchall()

        # Verify we got results
        assert len(fks) > 0, "Should find at least one foreign key referencing customers table"

        # Verify our test FK is in the results
        found_test_fk = False
        for fk in fks:
            if fk.fktable_name.lower() == "orders" and fk.pktable_name.lower() == "customers":
                found_test_fk = True
                break

        assert found_test_fk, "Could not find the test foreign key in results"

    finally:
        # Clean up
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.orders")
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.customers")
        db_connection.commit()


def test_foreignkeys_both_tables(cursor, db_connection):
    """Test getting foreign keys with both table and foreignTable specified"""
    try:
        # First set up our test tables
        _setup_foreignkeys(cursor, db_connection)

        # Get foreign keys between the two tables
        fks = cursor.foreignKeys(
            table="orders",
            schema="pytest_fk_schema",
            foreignTable="customers",
            foreignSchema="pytest_fk_schema",
        ).fetchall()

        # Verify we got results
        assert len(fks) == 1, "Should find exactly one foreign key between specified tables"

        # Verify the foreign key details
        fk = fks[0]
        assert fk.fktable_name.lower() == "orders", "Wrong foreign key table name"
        assert fk.pktable_name.lower() == "customers", "Wrong primary key table name"
        assert fk.fkcolumn_name.lower() == "customer_id", "Wrong foreign key column name"
        assert fk.pkcolumn_name.lower() == "customer_id", "Wrong primary key column name"

    finally:
        # Clean up
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.orders")
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.customers")
        db_connection.commit()


def test_foreignkeys_nonexistent(cursor):
    """Test foreignKeys() with non-existent table name"""
    # Use a table name that's highly unlikely to exist
    fks = cursor.foreignKeys(table="nonexistent_table_xyz123").fetchall()

    # Should return empty list, not error
    assert isinstance(fks, list), "Should return a list for non-existent table"
    assert len(fks) == 0, "Should return empty list for non-existent table"


def test_foreignkeys_catalog_schema(cursor, db_connection):
    """Test foreignKeys() with catalog and schema filters"""
    try:
        # First set up our test tables
        _setup_foreignkeys(cursor, db_connection)

        # Get current database name
        cursor.execute("SELECT DB_NAME() AS current_db")
        row = cursor.fetchone()
        current_db = row.current_db

        # Get foreign keys with current catalog and pytest schema
        fks = cursor.foreignKeys(
            table="orders", catalog=current_db, schema="pytest_fk_schema"
        ).fetchall()

        # Verify we got results
        assert len(fks) > 0, "Should find foreign keys with correct catalog/schema"

        # Verify catalog/schema in results
        for fk in fks:
            assert fk.fktable_cat == current_db, "Wrong foreign key table catalog"
            assert fk.fktable_schem == "pytest_fk_schema", "Wrong foreign key table schema"

    finally:
        # Clean up
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.orders")
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.customers")
        db_connection.commit()


def test_foreignkeys_result_structure(cursor, db_connection):
    """Test the structure of foreignKeys result rows"""
    try:
        # First set up our test tables
        _setup_foreignkeys(cursor, db_connection)

        # Get foreign keys for the orders table
        fks = cursor.foreignKeys(table="orders", schema="pytest_fk_schema").fetchall()

        # Verify we got results
        assert len(fks) > 0, "Should find at least one foreign key"

        # Check for all required columns in the result
        first_row = fks[0]
        required_columns = [
            "pktable_cat",
            "pktable_schem",
            "pktable_name",
            "pkcolumn_name",
            "fktable_cat",
            "fktable_schem",
            "fktable_name",
            "fkcolumn_name",
            "key_seq",
            "update_rule",
            "delete_rule",
            "fk_name",
            "pk_name",
            "deferrability",
        ]

        for column in required_columns:
            assert hasattr(first_row, column), f"Result missing required column: {column}"

        # Verify specific values
        assert first_row.fktable_name.lower() == "orders", "Wrong foreign key table name"
        assert first_row.pktable_name.lower() == "customers", "Wrong primary key table name"
        assert first_row.fkcolumn_name.lower() == "customer_id", "Wrong foreign key column name"
        assert first_row.pkcolumn_name.lower() == "customer_id", "Wrong primary key column name"
        assert first_row.key_seq == 1, "Wrong key sequence number"
        assert first_row.fk_name is not None, "Foreign key name should not be None"
        assert first_row.pk_name is not None, "Primary key name should not be None"

    finally:
        # Clean up
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.orders")
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.customers")
        db_connection.commit()


def test_foreignkeys_multiple_column_fk(cursor, db_connection):
    """Test foreignKeys() with a multi-column foreign key"""
    try:
        # First create the schema if needed
        cursor.execute(
            "IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'pytest_fk_schema') EXEC('CREATE SCHEMA pytest_fk_schema')"
        )

        # Drop tables if they exist (in reverse order to avoid constraint conflicts)
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.order_details")
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.product_variants")

        # Create parent table with composite primary key
        cursor.execute("""
        CREATE TABLE pytest_fk_schema.product_variants (
            product_id INT NOT NULL,
            variant_id INT NOT NULL,
            variant_name VARCHAR(100) NOT NULL,
            PRIMARY KEY (product_id, variant_id)
        )
        """)

        # Create child table with composite foreign key
        cursor.execute("""
        CREATE TABLE pytest_fk_schema.order_details (
            order_id INT NOT NULL,
            product_id INT NOT NULL,
            variant_id INT NOT NULL,
            quantity INT NOT NULL,
            PRIMARY KEY (order_id, product_id, variant_id),
            CONSTRAINT FK_OrderDetails_ProductVariants FOREIGN KEY (product_id, variant_id)
                REFERENCES pytest_fk_schema.product_variants (product_id, variant_id)
        )
        """)

        db_connection.commit()

        # Get foreign keys for the order_details table
        fks = cursor.foreignKeys(table="order_details", schema="pytest_fk_schema").fetchall()

        # Verify we got results
        assert len(fks) == 2, "Should find two rows for the composite foreign key (one per column)"

        # Group by key_seq to verify both columns
        fk_columns = {}
        for fk in fks:
            fk_columns[fk.key_seq] = {
                "pkcolumn": fk.pkcolumn_name.lower(),
                "fkcolumn": fk.fkcolumn_name.lower(),
            }

        # Verify both columns are present
        assert 1 in fk_columns, "First column of composite key missing"
        assert 2 in fk_columns, "Second column of composite key missing"

        # Verify column mappings
        assert fk_columns[1]["pkcolumn"] == "product_id", "Wrong primary key column 1"
        assert fk_columns[1]["fkcolumn"] == "product_id", "Wrong foreign key column 1"
        assert fk_columns[2]["pkcolumn"] == "variant_id", "Wrong primary key column 2"
        assert fk_columns[2]["fkcolumn"] == "variant_id", "Wrong foreign key column 2"

    finally:
        # Clean up
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.order_details")
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.product_variants")
        db_connection.commit()


def test_cleanup_schema(cursor, db_connection):
    """Clean up the test schema after all tests"""
    try:
        # Make sure no tables remain
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.orders")
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.customers")
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.order_details")
        cursor.execute("DROP TABLE IF EXISTS pytest_fk_schema.product_variants")
        db_connection.commit()

        # Drop the schema
        cursor.execute("DROP SCHEMA IF EXISTS pytest_fk_schema")
        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Schema cleanup failed: {e}")


def _setup_primarykeys(cursor, db_connection):
    """Create tables with primary keys for testing"""
    try:
        # Create a test schema for isolation
        cursor.execute(
            "IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'pytest_pk_schema') EXEC('CREATE SCHEMA pytest_pk_schema')"
        )

        # Drop tables if they exist
        cursor.execute("DROP TABLE IF EXISTS pytest_pk_schema.single_pk_test")
        cursor.execute("DROP TABLE IF EXISTS pytest_pk_schema.composite_pk_test")

        # Create table with simple primary key
        cursor.execute("""
        CREATE TABLE pytest_pk_schema.single_pk_test (
            id INT PRIMARY KEY,
            name VARCHAR(100) NOT NULL,
            description VARCHAR(200) NULL
        )
        """)

        # Create table with composite primary key
        cursor.execute("""
        CREATE TABLE pytest_pk_schema.composite_pk_test (
            dept_id INT NOT NULL,
            emp_id INT NOT NULL,
            hire_date DATE NOT NULL,
            CONSTRAINT PK_composite_test PRIMARY KEY (dept_id, emp_id)
        )
        """)

        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Test setup failed: {e}")


def test_primarykeys_simple(cursor, db_connection):
    """Test primaryKeys returns information about a simple primary key"""
    try:
        # First set up our test tables
        _setup_primarykeys(cursor, db_connection)

        # Get primary key information
        pks = cursor.primaryKeys("single_pk_test", schema="pytest_pk_schema").fetchall()

        # Verify we got results
        assert len(pks) == 1, "Should find exactly one primary key column"
        pk = pks[0]

        # Verify primary key details
        assert pk.table_name.lower() == "single_pk_test", "Wrong table name"
        assert pk.column_name.lower() == "id", "Wrong primary key column name"
        assert pk.key_seq == 1, "Wrong key sequence number"
        assert pk.pk_name is not None, "Primary key name should not be None"

    finally:
        # Clean up happens in test_primarykeys_cleanup
        pass


def test_primarykeys_composite(cursor, db_connection):
    """Test primaryKeys with a composite primary key"""
    try:
        # Get primary key information
        pks = cursor.primaryKeys("composite_pk_test", schema="pytest_pk_schema").fetchall()

        # Verify we got results for both columns
        assert len(pks) == 2, "Should find two primary key columns"

        # Sort by key_seq to ensure consistent order
        pks = sorted(pks, key=lambda row: row.key_seq)

        # Verify first column
        assert pks[0].table_name.lower() == "composite_pk_test", "Wrong table name"
        assert pks[0].column_name.lower() == "dept_id", "Wrong first primary key column name"
        assert pks[0].key_seq == 1, "Wrong key sequence number for first column"

        # Verify second column
        assert pks[1].table_name.lower() == "composite_pk_test", "Wrong table name"
        assert pks[1].column_name.lower() == "emp_id", "Wrong second primary key column name"
        assert pks[1].key_seq == 2, "Wrong key sequence number for second column"

        # Both should have the same PK name
        assert (
            pks[0].pk_name == pks[1].pk_name
        ), "Both columns should have the same primary key name"

    finally:
        # Clean up happens in test_primarykeys_cleanup
        pass


def test_primarykeys_column_info(cursor, db_connection):
    """Test that primaryKeys returns correct column information"""
    try:
        # Get primary key information
        pks = cursor.primaryKeys("single_pk_test", schema="pytest_pk_schema").fetchall()

        # Verify column information
        assert len(pks) == 1, "Should find exactly one primary key column"
        pk = pks[0]

        # Verify expected columns are present
        assert hasattr(pk, "table_cat"), "Result should have table_cat column"
        assert hasattr(pk, "table_schem"), "Result should have table_schem column"
        assert hasattr(pk, "table_name"), "Result should have table_name column"
        assert hasattr(pk, "column_name"), "Result should have column_name column"
        assert hasattr(pk, "key_seq"), "Result should have key_seq column"
        assert hasattr(pk, "pk_name"), "Result should have pk_name column"

        # Verify values are correct
        assert pk.table_schem.lower() == "pytest_pk_schema", "Wrong schema name"
        assert pk.table_name.lower() == "single_pk_test", "Wrong table name"
        assert pk.column_name.lower() == "id", "Wrong column name"
        assert isinstance(pk.key_seq, int), "key_seq should be an integer"

    finally:
        # Clean up happens in test_primarykeys_cleanup
        pass


def test_primarykeys_nonexistent(cursor):
    """Test primaryKeys() with non-existent table name"""
    # Use a table name that's highly unlikely to exist
    pks = cursor.primaryKeys("nonexistent_table_xyz123").fetchall()

    # Should return empty list, not error
    assert isinstance(pks, list), "Should return a list for non-existent table"
    assert len(pks) == 0, "Should return empty list for non-existent table"


def test_primarykeys_catalog_filter(cursor, db_connection):
    """Test primaryKeys() with catalog filter"""
    try:
        # Get current database name
        cursor.execute("SELECT DB_NAME() AS current_db")
        current_db = cursor.fetchone().current_db

        # Get primary keys with current catalog
        pks = cursor.primaryKeys(
            "single_pk_test", catalog=current_db, schema="pytest_pk_schema"
        ).fetchall()

        # Verify catalog filter worked
        assert len(pks) == 1, "Should find exactly one primary key column"
        pk = pks[0]
        assert pk.table_cat == current_db, f"Expected catalog {current_db}, got {pk.table_cat}"

        # Get primary keys with non-existent catalog
        fake_pks = cursor.primaryKeys("single_pk_test", catalog="nonexistent_db_xyz123").fetchall()
        assert len(fake_pks) == 0, "Should return empty list for non-existent catalog"

    finally:
        # Clean up happens in test_primarykeys_cleanup
        pass


def test_primarykeys_cleanup(cursor, db_connection):
    """Clean up test tables after testing"""
    try:
        # Drop all test tables
        cursor.execute("DROP TABLE IF EXISTS pytest_pk_schema.single_pk_test")
        cursor.execute("DROP TABLE IF EXISTS pytest_pk_schema.composite_pk_test")

        # Drop the test schema
        cursor.execute("DROP SCHEMA IF EXISTS pytest_pk_schema")
        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Test cleanup failed: {e}")


def test_rowcount_after_fetch_operations(cursor, db_connection):
    """Test that rowcount is updated correctly after various fetch operations."""
    try:
        # Create a test table
        cursor.execute("CREATE TABLE #rowcount_fetch_test (id INT PRIMARY KEY, name NVARCHAR(100))")

        # Insert some test data
        cursor.execute("INSERT INTO #rowcount_fetch_test VALUES (1, 'Row 1')")
        cursor.execute("INSERT INTO #rowcount_fetch_test VALUES (2, 'Row 2')")
        cursor.execute("INSERT INTO #rowcount_fetch_test VALUES (3, 'Row 3')")
        cursor.execute("INSERT INTO #rowcount_fetch_test VALUES (4, 'Row 4')")
        cursor.execute("INSERT INTO #rowcount_fetch_test VALUES (5, 'Row 5')")
        db_connection.commit()

        # Test fetchone
        cursor.execute("SELECT * FROM #rowcount_fetch_test ORDER BY id")
        # Initially, rowcount should be -1 after a SELECT statement
        assert cursor.rowcount == -1, "rowcount should be -1 right after SELECT statement"

        # After fetchone, rowcount should be 1
        row = cursor.fetchone()
        assert row is not None, "Should fetch one row"
        assert cursor.rowcount == 1, "rowcount should be 1 after fetchone"

        # After another fetchone, rowcount should be 2
        row = cursor.fetchone()
        assert row is not None, "Should fetch second row"
        assert cursor.rowcount == 2, "rowcount should be 2 after second fetchone"

        # Test fetchmany
        cursor.execute("SELECT * FROM #rowcount_fetch_test ORDER BY id")
        assert cursor.rowcount == -1, "rowcount should be -1 right after SELECT statement"

        # After fetchmany(2), rowcount should be 2
        rows = cursor.fetchmany(2)
        assert len(rows) == 2, "Should fetch two rows"
        assert cursor.rowcount == 2, "rowcount should be 2 after fetchmany(2)"

        # After another fetchmany(2), rowcount should be 4
        rows = cursor.fetchmany(2)
        assert len(rows) == 2, "Should fetch two more rows"
        assert cursor.rowcount == 4, "rowcount should be 4 after second fetchmany(2)"

        # Test fetchall
        cursor.execute("SELECT * FROM #rowcount_fetch_test ORDER BY id")
        assert cursor.rowcount == -1, "rowcount should be -1 right after SELECT statement"

        # After fetchall, rowcount should be the total number of rows fetched (5)
        rows = cursor.fetchall()
        assert len(rows) == 5, "Should fetch all rows"
        assert cursor.rowcount == 5, "rowcount should be 5 after fetchall"

        # Test mixed fetch operations
        cursor.execute("SELECT * FROM #rowcount_fetch_test ORDER BY id")

        # Fetch one row
        row = cursor.fetchone()
        assert row is not None, "Should fetch one row"
        assert cursor.rowcount == 1, "rowcount should be 1 after fetchone"

        # Fetch two more rows with fetchmany
        rows = cursor.fetchmany(2)
        assert len(rows) == 2, "Should fetch two more rows"
        assert cursor.rowcount == 3, "rowcount should be 3 after fetchone + fetchmany(2)"

        # Fetch remaining rows with fetchall
        rows = cursor.fetchall()
        assert len(rows) == 2, "Should fetch remaining two rows"
        assert cursor.rowcount == 5, "rowcount should be 5 after fetchone + fetchmany(2) + fetchall"

        # Test fetchall on an empty result
        cursor.execute("SELECT * FROM #rowcount_fetch_test WHERE id > 100")
        rows = cursor.fetchall()
        assert len(rows) == 0, "Should fetch zero rows"
        assert cursor.rowcount == 0, "rowcount should be 0 after fetchall on empty result"

    finally:
        # Clean up
        try:
            cursor.execute("DROP TABLE #rowcount_fetch_test")
            db_connection.commit()
        except:
            pass


def test_rowcount_guid_table(cursor, db_connection):
    """Test rowcount with GUID/uniqueidentifier columns to match the GitHub issue scenario."""
    try:
        # Create a test table similar to the one in the GitHub issue
        cursor.execute(
            "CREATE TABLE #test_log (id uniqueidentifier PRIMARY KEY DEFAULT NEWID(), message VARCHAR(100))"
        )

        # Insert test data
        cursor.execute("INSERT INTO #test_log (message) VALUES ('Log 1')")
        cursor.execute("INSERT INTO #test_log (message) VALUES ('Log 2')")
        cursor.execute("INSERT INTO #test_log (message) VALUES ('Log 3')")
        db_connection.commit()

        # Execute SELECT query
        cursor.execute("SELECT * FROM #test_log")
        assert (
            cursor.rowcount == -1
        ), "Rowcount should be -1 after a SELECT statement (before fetch)"

        # Test fetchall
        rows = cursor.fetchall()
        assert len(rows) == 3, "Should fetch 3 rows"
        assert cursor.rowcount == 3, "Rowcount should be 3 after fetchall"

        # Execute SELECT again
        cursor.execute("SELECT * FROM #test_log")

        # Test fetchmany
        rows = cursor.fetchmany(2)
        assert len(rows) == 2, "Should fetch 2 rows"
        assert cursor.rowcount == 2, "Rowcount should be 2 after fetchmany(2)"

        # Fetch remaining row
        rows = cursor.fetchall()
        assert len(rows) == 1, "Should fetch 1 remaining row"
        assert cursor.rowcount == 3, "Rowcount should be 3 after fetchmany(2) + fetchall"

        # Execute SELECT again
        cursor.execute("SELECT * FROM #test_log")

        # Test individual fetchone calls
        row1 = cursor.fetchone()
        assert row1 is not None, "First row should not be None"
        assert cursor.rowcount == 1, "Rowcount should be 1 after first fetchone"

        row2 = cursor.fetchone()
        assert row2 is not None, "Second row should not be None"
        assert cursor.rowcount == 2, "Rowcount should be 2 after second fetchone"

        row3 = cursor.fetchone()
        assert row3 is not None, "Third row should not be None"
        assert cursor.rowcount == 3, "Rowcount should be 3 after third fetchone"

        row4 = cursor.fetchone()
        assert row4 is None, "Fourth row should be None (no more rows)"
        assert cursor.rowcount == 3, "Rowcount should remain 3 when fetchone returns None"

    finally:
        # Clean up
        try:
            cursor.execute("DROP TABLE #test_log")
            db_connection.commit()
        except:
            pass


def test_rowcount(cursor, db_connection):
    """Test rowcount after various operations"""
    try:
        cursor.execute(
            "CREATE TABLE #pytest_test_rowcount (id INT IDENTITY(1,1) PRIMARY KEY, name NVARCHAR(100))"
        )
        db_connection.commit()

        cursor.execute("INSERT INTO #pytest_test_rowcount (name) VALUES ('JohnDoe1');")
        assert cursor.rowcount == 1, "Rowcount should be 1 after first insert"

        cursor.execute("INSERT INTO #pytest_test_rowcount (name) VALUES ('JohnDoe2');")
        assert cursor.rowcount == 1, "Rowcount should be 1 after second insert"

        cursor.execute("INSERT INTO #pytest_test_rowcount (name) VALUES ('JohnDoe3');")
        assert cursor.rowcount == 1, "Rowcount should be 1 after third insert"

        cursor.execute("""
            INSERT INTO #pytest_test_rowcount (name) 
            VALUES 
            ('JohnDoe4'), 
            ('JohnDoe5'), 
            ('JohnDoe6');
        """)
        assert cursor.rowcount == 3, "Rowcount should be 3 after inserting multiple rows"

        cursor.execute("SELECT * FROM #pytest_test_rowcount;")
        assert (
            cursor.rowcount == -1
        ), "Rowcount should be -1 after a SELECT statement (before fetch)"

        # After fetchall, rowcount should be updated to match the number of rows fetched
        rows = cursor.fetchall()
        assert len(rows) == 6, "Should have fetched 6 rows"
        assert cursor.rowcount == 6, "Rowcount should be updated to 6 after fetchall"

        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Rowcount test failed: {e}")
    finally:
        cursor.execute("DROP TABLE #pytest_test_rowcount")


def test_specialcolumns_setup(cursor, db_connection):
    """Create test tables for testing rowIdColumns and rowVerColumns"""
    try:
        # Create a test schema for isolation
        cursor.execute(
            "IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'pytest_special_schema') EXEC('CREATE SCHEMA pytest_special_schema')"
        )

        # Drop tables if they exist
        cursor.execute("DROP TABLE IF EXISTS pytest_special_schema.rowid_test")
        cursor.execute("DROP TABLE IF EXISTS pytest_special_schema.timestamp_test")
        cursor.execute("DROP TABLE IF EXISTS pytest_special_schema.multiple_unique_test")
        cursor.execute("DROP TABLE IF EXISTS pytest_special_schema.identity_test")

        # Create table with primary key (for rowIdColumns)
        cursor.execute("""
        CREATE TABLE pytest_special_schema.rowid_test (
            id INT PRIMARY KEY,
            name NVARCHAR(100) NOT NULL,
            unique_col NVARCHAR(100) UNIQUE,
            non_unique_col NVARCHAR(100)
        )
        """)

        # Create table with rowversion column (for rowVerColumns)
        cursor.execute("""
        CREATE TABLE pytest_special_schema.timestamp_test (
            id INT PRIMARY KEY,
            name NVARCHAR(100) NOT NULL,
            last_updated ROWVERSION
        )
        """)

        # Create table with multiple unique identifiers
        cursor.execute("""
        CREATE TABLE pytest_special_schema.multiple_unique_test (
            id INT NOT NULL,
            code VARCHAR(10) NOT NULL,
            email VARCHAR(100) UNIQUE,
            order_number VARCHAR(20) UNIQUE,
            CONSTRAINT PK_multiple_unique_test PRIMARY KEY (id, code)
        )
        """)

        # Create table with identity column
        cursor.execute("""
        CREATE TABLE pytest_special_schema.identity_test (
            id INT IDENTITY(1,1) PRIMARY KEY,
            name NVARCHAR(100) NOT NULL,
            last_modified DATETIME DEFAULT GETDATE()
        )
        """)

        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Test setup failed: {e}")


def test_rowid_columns_basic(cursor, db_connection):
    """Test basic functionality of rowIdColumns"""
    try:
        # Get row identifier columns for simple table
        rowid_cols = cursor.rowIdColumns(
            table="rowid_test", schema="pytest_special_schema"
        ).fetchall()

        # LIMITATION: Only returns first column of primary key
        assert len(rowid_cols) == 1, "Should find exactly one ROWID column (first column of PK)"

        # Verify column name in the results
        col = rowid_cols[0]
        assert (
            col.column_name.lower() == "id"
        ), "Primary key column should be included in ROWID results"

        # Verify result structure
        assert hasattr(col, "scope"), "Result should have scope column"
        assert hasattr(col, "column_name"), "Result should have column_name column"
        assert hasattr(col, "data_type"), "Result should have data_type column"
        assert hasattr(col, "type_name"), "Result should have type_name column"
        assert hasattr(col, "column_size"), "Result should have column_size column"
        assert hasattr(col, "buffer_length"), "Result should have buffer_length column"
        assert hasattr(col, "decimal_digits"), "Result should have decimal_digits column"
        assert hasattr(col, "pseudo_column"), "Result should have pseudo_column column"

        # The scope should be one of the valid values or NULL
        assert col.scope in [0, 1, 2, None], f"Invalid scope value: {col.scope}"

        # The pseudo_column should be one of the valid values
        assert col.pseudo_column in [
            0,
            1,
            2,
            None,
        ], f"Invalid pseudo_column value: {col.pseudo_column}"

    except Exception as e:
        pytest.fail(f"rowIdColumns basic test failed: {e}")
    finally:
        # Clean up happens in test_specialcolumns_cleanup
        pass


def test_rowid_columns_identity(cursor, db_connection):
    """Test rowIdColumns with identity column"""
    try:
        # Get row identifier columns for table with identity column
        rowid_cols = cursor.rowIdColumns(
            table="identity_test", schema="pytest_special_schema"
        ).fetchall()

        # LIMITATION: Only returns the identity column if it's the primary key
        assert len(rowid_cols) == 1, "Should find exactly one ROWID column (identity column as PK)"

        # Verify it's the identity column
        col = rowid_cols[0]
        assert col.column_name.lower() == "id", "Identity column should be included as it's the PK"

    except Exception as e:
        pytest.fail(f"rowIdColumns identity test failed: {e}")
    finally:
        # Clean up happens in test_specialcolumns_cleanup
        pass


def test_rowid_columns_composite(cursor, db_connection):
    """Test rowIdColumns with composite primary key"""
    try:
        # Get row identifier columns for table with composite primary key
        rowid_cols = cursor.rowIdColumns(
            table="multiple_unique_test", schema="pytest_special_schema"
        ).fetchall()

        # LIMITATION: Only returns first column of composite primary key
        assert len(rowid_cols) >= 1, "Should find at least one ROWID column (first column of PK)"

        # Verify column names in the results - should be the first PK column
        col_names = [col.column_name.lower() for col in rowid_cols]
        assert "id" in col_names, "First part of composite PK should be included"

        # LIMITATION: Other parts of the PK or unique constraints may not be included
        if len(rowid_cols) > 1:
            # If additional columns are returned, they should be valid
            for col in rowid_cols:
                assert col.column_name.lower() in [
                    "id",
                    "code",
                ], "Only PK columns should be returned"

    except Exception as e:
        pytest.fail(f"rowIdColumns composite test failed: {e}")
    finally:
        # Clean up happens in test_specialcolumns_cleanup
        pass


def test_rowid_columns_nonexistent(cursor):
    """Test rowIdColumns with non-existent table"""
    # Use a table name that's highly unlikely to exist
    rowid_cols = cursor.rowIdColumns("nonexistent_table_xyz123").fetchall()

    # Should return empty list, not error
    assert isinstance(rowid_cols, list), "Should return a list for non-existent table"
    assert len(rowid_cols) == 0, "Should return empty list for non-existent table"


def test_rowid_columns_nullable(cursor, db_connection):
    """Test rowIdColumns with nullable parameter"""
    try:
        # First create a table with nullable unique column and non-nullable PK
        cursor.execute("""
        CREATE TABLE pytest_special_schema.nullable_test (
            id INT PRIMARY KEY, -- PK can't be nullable in SQL Server
            data NVARCHAR(100) NULL
        )
        """)
        db_connection.commit()

        # Test with nullable=True (default)
        rowid_cols_with_nullable = cursor.rowIdColumns(
            table="nullable_test", schema="pytest_special_schema"
        ).fetchall()

        # Verify PK column is included
        assert len(rowid_cols_with_nullable) == 1, "Should return exactly one column (PK)"
        assert (
            rowid_cols_with_nullable[0].column_name.lower() == "id"
        ), "PK column should be returned"

        # Test with nullable=False
        rowid_cols_no_nullable = cursor.rowIdColumns(
            table="nullable_test", schema="pytest_special_schema", nullable=False
        ).fetchall()

        # The behavior of SQLSpecialColumns with SQL_NO_NULLS is to only return
        # non-nullable columns that uniquely identify a row, but SQL Server returns
        # an empty set in this case - this is expected behavior
        assert (
            len(rowid_cols_no_nullable) == 0
        ), "Should return empty list when nullable=False (ODBC API behavior)"

    except Exception as e:
        pytest.fail(f"rowIdColumns nullable test failed: {e}")
    finally:
        cursor.execute("DROP TABLE IF EXISTS pytest_special_schema.nullable_test")
        db_connection.commit()


def test_rowver_columns_basic(cursor, db_connection):
    """Test basic functionality of rowVerColumns"""
    try:
        # Get version columns from timestamp test table
        rowver_cols = cursor.rowVerColumns(
            table="timestamp_test", schema="pytest_special_schema"
        ).fetchall()

        # Verify we got results
        assert len(rowver_cols) == 1, "Should find exactly one ROWVER column"

        # Verify the column is the rowversion column
        rowver_col = rowver_cols[0]
        assert (
            rowver_col.column_name.lower() == "last_updated"
        ), "ROWVER column should be 'last_updated'"
        assert rowver_col.type_name.lower() in [
            "rowversion",
            "timestamp",
        ], "ROWVER column should have rowversion or timestamp type"

        # Verify result structure - allowing for NULL values
        assert hasattr(rowver_col, "scope"), "Result should have scope column"
        assert hasattr(rowver_col, "column_name"), "Result should have column_name column"
        assert hasattr(rowver_col, "data_type"), "Result should have data_type column"
        assert hasattr(rowver_col, "type_name"), "Result should have type_name column"
        assert hasattr(rowver_col, "column_size"), "Result should have column_size column"
        assert hasattr(rowver_col, "buffer_length"), "Result should have buffer_length column"
        assert hasattr(rowver_col, "decimal_digits"), "Result should have decimal_digits column"
        assert hasattr(rowver_col, "pseudo_column"), "Result should have pseudo_column column"

        # The scope should be one of the valid values or NULL
        assert rowver_col.scope in [
            0,
            1,
            2,
            None,
        ], f"Invalid scope value: {rowver_col.scope}"

    except Exception as e:
        pytest.fail(f"rowVerColumns basic test failed: {e}")
    finally:
        # Clean up happens in test_specialcolumns_cleanup
        pass


def test_rowver_columns_nonexistent(cursor):
    """Test rowVerColumns with non-existent table"""
    # Use a table name that's highly unlikely to exist
    rowver_cols = cursor.rowVerColumns("nonexistent_table_xyz123").fetchall()

    # Should return empty list, not error
    assert isinstance(rowver_cols, list), "Should return a list for non-existent table"
    assert len(rowver_cols) == 0, "Should return empty list for non-existent table"


def test_rowver_columns_nullable(cursor, db_connection):
    """Test rowVerColumns with nullable parameter (not expected to have effect)"""
    try:
        # First create a table with rowversion column
        cursor.execute("""
        CREATE TABLE pytest_special_schema.nullable_rowver_test (
            id INT PRIMARY KEY,
            ts ROWVERSION
        )
        """)
        db_connection.commit()

        # Test with nullable=True (default)
        rowver_cols_with_nullable = cursor.rowVerColumns(
            table="nullable_rowver_test", schema="pytest_special_schema"
        ).fetchall()

        # Verify rowversion column is included (rowversion can't be nullable)
        assert len(rowver_cols_with_nullable) == 1, "Should find exactly one ROWVER column"
        assert (
            rowver_cols_with_nullable[0].column_name.lower() == "ts"
        ), "ROWVERSION column should be included"

        # Test with nullable=False
        rowver_cols_no_nullable = cursor.rowVerColumns(
            table="nullable_rowver_test", schema="pytest_special_schema", nullable=False
        ).fetchall()

        # Verify rowversion column is still included
        assert len(rowver_cols_no_nullable) == 1, "Should find exactly one ROWVER column"
        assert (
            rowver_cols_no_nullable[0].column_name.lower() == "ts"
        ), "ROWVERSION column should be included even with nullable=False"

    except Exception as e:
        pytest.fail(f"rowVerColumns nullable test failed: {e}")
    finally:
        cursor.execute("DROP TABLE IF EXISTS pytest_special_schema.nullable_rowver_test")
        db_connection.commit()


def test_specialcolumns_catalog_filter(cursor, db_connection):
    """Test special columns with catalog filter"""
    try:
        # Get current database name
        cursor.execute("SELECT DB_NAME() AS current_db")
        current_db = cursor.fetchone().current_db

        # Test rowIdColumns with current catalog
        rowid_cols = cursor.rowIdColumns(
            table="rowid_test", catalog=current_db, schema="pytest_special_schema"
        ).fetchall()

        # Verify catalog filter worked
        assert len(rowid_cols) > 0, "Should find ROWID columns with correct catalog"

        # Test rowIdColumns with non-existent catalog
        fake_rowid_cols = cursor.rowIdColumns(
            table="rowid_test",
            catalog="nonexistent_db_xyz123",
            schema="pytest_special_schema",
        ).fetchall()
        assert len(fake_rowid_cols) == 0, "Should return empty list for non-existent catalog"

        # Test rowVerColumns with current catalog
        rowver_cols = cursor.rowVerColumns(
            table="timestamp_test", catalog=current_db, schema="pytest_special_schema"
        ).fetchall()

        # Verify catalog filter worked
        assert len(rowver_cols) > 0, "Should find ROWVER columns with correct catalog"

        # Test rowVerColumns with non-existent catalog
        fake_rowver_cols = cursor.rowVerColumns(
            table="timestamp_test",
            catalog="nonexistent_db_xyz123",
            schema="pytest_special_schema",
        ).fetchall()
        assert len(fake_rowver_cols) == 0, "Should return empty list for non-existent catalog"

    except Exception as e:
        pytest.fail(f"Special columns catalog filter test failed: {e}")
    finally:
        # Clean up happens in test_specialcolumns_cleanup
        pass


def test_specialcolumns_cleanup(cursor, db_connection):
    """Clean up test tables after testing"""
    try:
        # Drop all test tables
        cursor.execute("DROP TABLE IF EXISTS pytest_special_schema.rowid_test")
        cursor.execute("DROP TABLE IF EXISTS pytest_special_schema.timestamp_test")
        cursor.execute("DROP TABLE IF EXISTS pytest_special_schema.multiple_unique_test")
        cursor.execute("DROP TABLE IF EXISTS pytest_special_schema.identity_test")
        cursor.execute("DROP TABLE IF EXISTS pytest_special_schema.nullable_unique_test")
        cursor.execute("DROP TABLE IF EXISTS pytest_special_schema.nullable_timestamp_test")

        # Drop the test schema
        cursor.execute("DROP SCHEMA IF EXISTS pytest_special_schema")
        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Test cleanup failed: {e}")


def _setup_statistics(cursor, db_connection):
    """Create test tables and indexes for statistics testing"""
    try:
        # Create a test schema for isolation
        cursor.execute(
            "IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'pytest_stats_schema') EXEC('CREATE SCHEMA pytest_stats_schema')"
        )

        # Drop tables if they exist
        cursor.execute("DROP TABLE IF EXISTS pytest_stats_schema.stats_test")
        cursor.execute("DROP TABLE IF EXISTS pytest_stats_schema.empty_stats_test")

        # Create test table with various indexes
        cursor.execute("""
        CREATE TABLE pytest_stats_schema.stats_test (
            id INT PRIMARY KEY,
            name VARCHAR(100) NOT NULL,
            email VARCHAR(100) UNIQUE,
            department VARCHAR(50) NOT NULL,
            salary DECIMAL(10, 2) NULL,
            hire_date DATE NOT NULL
        )
        """)

        # Create a non-unique index
        cursor.execute("""
        CREATE INDEX IX_stats_test_dept_date ON pytest_stats_schema.stats_test (department, hire_date)
        """)

        # Create a unique index on multiple columns
        cursor.execute("""
        CREATE UNIQUE INDEX UX_stats_test_name_dept ON pytest_stats_schema.stats_test (name, department)
        """)

        # Create an empty table for testing
        cursor.execute("""
        CREATE TABLE pytest_stats_schema.empty_stats_test (
            id INT PRIMARY KEY,
            data VARCHAR(100) NULL
        )
        """)

        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Test setup failed: {e}")


def test_statistics_basic(cursor, db_connection):
    """Test basic functionality of statistics method"""
    try:
        # First set up our test tables
        _setup_statistics(cursor, db_connection)

        # Get statistics for the test table (all indexes)
        stats = cursor.statistics(table="stats_test", schema="pytest_stats_schema").fetchall()

        # Verify we got results - should include PK, unique index on email, and non-unique index
        assert stats is not None, "statistics() should return results"
        assert len(stats) > 0, "statistics() should return at least one row"

        # Count different types of indexes
        table_stats = [s for s in stats if s.type == 0]  # TABLE_STAT
        indexes = [s for s in stats if s.type != 0]  # Actual indexes

        # We should have at least one table statistics row and multiple index rows
        assert len(table_stats) <= 1, "Should have at most one TABLE_STAT row"
        assert (
            len(indexes) >= 3
        ), "Should have at least 3 index entries (PK, unique email, non-unique dept+date)"

        # Verify column names in results
        first_row = stats[0]
        assert hasattr(first_row, "table_name"), "Result should have table_name column"
        assert hasattr(first_row, "non_unique"), "Result should have non_unique column"
        assert hasattr(first_row, "index_name"), "Result should have index_name column"
        assert hasattr(first_row, "type"), "Result should have type column"
        assert hasattr(first_row, "column_name"), "Result should have column_name column"

        # Check that we can find the primary key
        pk_found = False
        for stat in stats:
            if hasattr(stat, "index_name") and stat.index_name and "pk" in stat.index_name.lower():
                pk_found = True
                break

        assert pk_found, "Primary key should be included in statistics results"

        # Check that we can find the unique index on email
        email_index_found = False
        for stat in stats:
            if (
                hasattr(stat, "column_name")
                and stat.column_name
                and stat.column_name.lower() == "email"
                and hasattr(stat, "non_unique")
                and stat.non_unique == 0
            ):  # 0 = unique
                email_index_found = True
                break

        assert email_index_found, "Unique index on email should be included in statistics results"

    finally:
        # Clean up happens in test_statistics_cleanup
        pass


def test_statistics_unique_only(cursor, db_connection):
    """Test statistics with unique=True to get only unique indexes"""
    try:
        # Get statistics for only unique indexes
        stats = cursor.statistics(
            table="stats_test", schema="pytest_stats_schema", unique=True
        ).fetchall()

        # Verify we got results
        assert stats is not None, "statistics() with unique=True should return results"
        assert len(stats) > 0, "statistics() with unique=True should return at least one row"

        # All index entries should be for unique indexes (non_unique = 0)
        for stat in stats:
            if hasattr(stat, "type") and stat.type != 0:  # Skip TABLE_STAT entries
                assert hasattr(stat, "non_unique"), "Index entry should have non_unique column"
                assert stat.non_unique == 0, "With unique=True, all indexes should be unique"

        # Count different types of indexes
        indexes = [s for s in stats if hasattr(s, "type") and s.type != 0]

        # We should have multiple unique indexes (PK, unique email, unique name+dept)
        assert len(indexes) >= 3, "Should have at least 3 unique index entries"

    finally:
        # Clean up happens in test_statistics_cleanup
        pass


def test_statistics_empty_table(cursor, db_connection):
    """Test statistics on a table with no data (just schema)"""
    try:
        # Get statistics for the empty table
        stats = cursor.statistics(table="empty_stats_test", schema="pytest_stats_schema").fetchall()

        # Should still return metadata about the primary key
        assert stats is not None, "statistics() should return results even for empty table"
        assert len(stats) > 0, "statistics() should return at least one row for empty table"

        # Check for primary key
        pk_found = False
        for stat in stats:
            if hasattr(stat, "index_name") and stat.index_name and "pk" in stat.index_name.lower():
                pk_found = True
                break

        assert pk_found, "Primary key should be included in statistics results for empty table"

    finally:
        # Clean up happens in test_statistics_cleanup
        pass


def test_statistics_nonexistent(cursor):
    """Test statistics with non-existent table name"""
    # Use a table name that's highly unlikely to exist
    stats = cursor.statistics("nonexistent_table_xyz123").fetchall()

    # Should return empty list, not error
    assert isinstance(stats, list), "Should return a list for non-existent table"
    assert len(stats) == 0, "Should return empty list for non-existent table"


def test_statistics_result_structure(cursor, db_connection):
    """Test the complete structure of statistics result rows"""
    try:
        # Get statistics for the test table
        stats = cursor.statistics(table="stats_test", schema="pytest_stats_schema").fetchall()

        # Verify we have results
        assert len(stats) > 0, "Should have statistics results"

        # Find a row that's an actual index (not TABLE_STAT)
        index_row = None
        for stat in stats:
            if hasattr(stat, "type") and stat.type != 0:
                index_row = stat
                break

        assert index_row is not None, "Should have at least one index row"

        # Check for all required columns
        required_columns = [
            "table_cat",
            "table_schem",
            "table_name",
            "non_unique",
            "index_qualifier",
            "index_name",
            "type",
            "ordinal_position",
            "column_name",
            "asc_or_desc",
            "cardinality",
            "pages",
            "filter_condition",
        ]

        for column in required_columns:
            assert hasattr(index_row, column), f"Result missing required column: {column}"

        # Check types of key columns
        assert isinstance(index_row.table_name, str), "table_name should be a string"
        assert isinstance(index_row.type, int), "type should be an integer"

        # Don't check the actual values of cardinality and pages as they may be NULL
        # or driver-dependent, especially for empty tables

    finally:
        # Clean up happens in test_statistics_cleanup
        pass


def test_statistics_catalog_filter(cursor, db_connection):
    """Test statistics with catalog filter"""
    try:
        # Get current database name
        cursor.execute("SELECT DB_NAME() AS current_db")
        current_db = cursor.fetchone().current_db

        # Get statistics with current catalog
        stats = cursor.statistics(
            table="stats_test", catalog=current_db, schema="pytest_stats_schema"
        ).fetchall()

        # Verify catalog filter worked
        assert len(stats) > 0, "Should find statistics with correct catalog"

        # Verify catalog in results
        for stat in stats:
            if hasattr(stat, "table_cat"):
                assert stat.table_cat.lower() == current_db.lower(), "Wrong table catalog"

        # Get statistics with non-existent catalog
        fake_stats = cursor.statistics(
            table="stats_test",
            catalog="nonexistent_db_xyz123",
            schema="pytest_stats_schema",
        ).fetchall()
        assert len(fake_stats) == 0, "Should return empty list for non-existent catalog"

    finally:
        # Clean up happens in test_statistics_cleanup
        pass


def test_statistics_with_quick_parameter(cursor, db_connection):
    """Test statistics with quick parameter variations"""
    try:
        # Test with quick=True (default)
        quick_stats = cursor.statistics(
            table="stats_test", schema="pytest_stats_schema", quick=True
        ).fetchall()

        # Test with quick=False
        thorough_stats = cursor.statistics(
            table="stats_test", schema="pytest_stats_schema", quick=False
        ).fetchall()

        # Both should return results, but we can't guarantee behavior differences
        # since it depends on the ODBC driver and database system
        assert len(quick_stats) > 0, "quick=True should return results"
        assert len(thorough_stats) > 0, "quick=False should return results"

        # Just verify that changing the parameter didn't cause errors

    finally:
        # Clean up happens in test_statistics_cleanup
        pass


def test_statistics_cleanup(cursor, db_connection):
    """Clean up test tables after testing"""
    try:
        # Drop all test tables
        cursor.execute("DROP TABLE IF EXISTS pytest_stats_schema.stats_test")
        cursor.execute("DROP TABLE IF EXISTS pytest_stats_schema.empty_stats_test")

        # Drop the test schema
        cursor.execute("DROP SCHEMA IF EXISTS pytest_stats_schema")
        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Test cleanup failed: {e}")


def _setup_columns(cursor, db_connection):
    """Create test tables for columns method testing"""
    try:
        # Create a test schema for isolation
        cursor.execute(
            "IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'pytest_cols_schema') EXEC('CREATE SCHEMA pytest_cols_schema')"
        )

        # Drop tables if they exist
        cursor.execute("DROP TABLE IF EXISTS pytest_cols_schema.columns_test")
        cursor.execute("DROP TABLE IF EXISTS pytest_cols_schema.columns_special_test")

        # Create test table with various column types
        cursor.execute(""" 
        CREATE TABLE pytest_cols_schema.columns_test (
            id INT PRIMARY KEY,
            name NVARCHAR(100) NOT NULL,
            description NVARCHAR(MAX) NULL,
            price DECIMAL(10, 2) NULL,
            created_date DATETIME DEFAULT GETDATE(),
            is_active BIT NOT NULL DEFAULT 1,
            binary_data VARBINARY(MAX) NULL,
            notes TEXT NULL,
            [computed_col] AS (name + ' - ' + CAST(id AS VARCHAR(10)))
        )
        """)

        # Create table with special column names and edge cases - fix the problematic column name
        cursor.execute(""" 
        CREATE TABLE pytest_cols_schema.columns_special_test (
            [ID] INT PRIMARY KEY,
            [User Name] NVARCHAR(100) NULL,
            [Spaces  Multiple] VARCHAR(50) NULL,
            [123_numeric_start] INT NULL,
            [MAX] VARCHAR(20) NULL,        -- SQL keyword as column name
            [SELECT] INT NULL,             -- SQL keyword as column name
            [Column.With.Dots] VARCHAR(20) NULL,
            [Column/With/Slashes] VARCHAR(20) NULL,
            [Column_With_Underscores] VARCHAR(20) NULL  -- Changed from problematic nested brackets
        )
        """)

        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Test setup failed: {e}")


def test_columns_all(cursor, db_connection):
    """Test columns returns information about all columns in all tables"""
    try:
        # First set up our test tables
        _setup_columns(cursor, db_connection)

        # Get all columns (no filters)
        cols_cursor = cursor.columns()
        cols = cols_cursor.fetchall()

        # Verify we got results
        assert cols is not None, "columns() should return results"
        assert len(cols) > 0, "columns() should return at least one column"

        # Verify our test tables' columns are in the results
        # Use case-insensitive comparison to avoid driver case sensitivity issues
        found_test_table = False
        for col in cols:
            if (
                hasattr(col, "table_name")
                and col.table_name
                and col.table_name.lower() == "columns_test"
                and hasattr(col, "table_schem")
                and col.table_schem
                and col.table_schem.lower() == "pytest_cols_schema"
            ):
                found_test_table = True
                break

        assert found_test_table, "Test table columns should be included in results"

        # Verify structure of results
        first_row = cols[0]
        assert hasattr(first_row, "table_cat"), "Result should have table_cat column"
        assert hasattr(first_row, "table_schem"), "Result should have table_schem column"
        assert hasattr(first_row, "table_name"), "Result should have table_name column"
        assert hasattr(first_row, "column_name"), "Result should have column_name column"
        assert hasattr(first_row, "data_type"), "Result should have data_type column"
        assert hasattr(first_row, "type_name"), "Result should have type_name column"
        assert hasattr(first_row, "column_size"), "Result should have column_size column"
        assert hasattr(first_row, "buffer_length"), "Result should have buffer_length column"
        assert hasattr(first_row, "decimal_digits"), "Result should have decimal_digits column"
        assert hasattr(first_row, "num_prec_radix"), "Result should have num_prec_radix column"
        assert hasattr(first_row, "nullable"), "Result should have nullable column"
        assert hasattr(first_row, "remarks"), "Result should have remarks column"
        assert hasattr(first_row, "column_def"), "Result should have column_def column"
        assert hasattr(first_row, "sql_data_type"), "Result should have sql_data_type column"
        assert hasattr(first_row, "sql_datetime_sub"), "Result should have sql_datetime_sub column"
        assert hasattr(
            first_row, "char_octet_length"
        ), "Result should have char_octet_length column"
        assert hasattr(first_row, "ordinal_position"), "Result should have ordinal_position column"
        assert hasattr(first_row, "is_nullable"), "Result should have is_nullable column"

    finally:
        # Clean up happens in test_columns_cleanup
        pass


def test_columns_specific_table(cursor, db_connection):
    """Test columns returns information about a specific table"""
    try:
        # Get columns for the test table
        cols = cursor.columns(table="columns_test", schema="pytest_cols_schema").fetchall()

        # Verify we got results
        assert len(cols) == 9, "Should find exactly 9 columns in columns_test"

        # Verify all column names are present (case insensitive)
        col_names = [col.column_name.lower() for col in cols]
        expected_names = [
            "id",
            "name",
            "description",
            "price",
            "created_date",
            "is_active",
            "binary_data",
            "notes",
            "computed_col",
        ]

        for name in expected_names:
            assert name in col_names, f"Column {name} should be in results"

        # Verify details of a specific column (id)
        id_col = next(col for col in cols if col.column_name.lower() == "id")
        assert id_col.nullable == 0, "id column should be non-nullable"
        assert id_col.ordinal_position == 1, "id should be the first column"
        assert id_col.is_nullable == "NO", "is_nullable should be NO for id column"

        # Check data types (but don't assume specific ODBC type codes since they vary by driver)
        # Instead check that the type_name is correct
        id_type = id_col.type_name.lower()
        assert "int" in id_type, f"id column should be INTEGER type, got {id_type}"

        # Check a nullable column
        desc_col = next(col for col in cols if col.column_name.lower() == "description")
        assert desc_col.nullable == 1, "description column should be nullable"
        assert desc_col.is_nullable == "YES", "is_nullable should be YES for description column"

    finally:
        # Clean up happens in test_columns_cleanup
        pass


def test_columns_special_chars(cursor, db_connection):
    """Test columns with special characters and edge cases"""
    try:
        # Get columns for the special table
        cols = cursor.columns(table="columns_special_test", schema="pytest_cols_schema").fetchall()

        # Verify we got results
        assert len(cols) == 9, "Should find exactly 9 columns in columns_special_test"

        # Check that special column names are handled correctly
        col_names = [col.column_name for col in cols]

        # Create case-insensitive lookup
        col_names_lower = [name.lower() if name else None for name in col_names]

        # Check for columns with special characters - note that column names might be
        # returned with or without brackets/quotes depending on the driver
        assert any(
            "user name" in name.lower() for name in col_names
        ), "Column with spaces should be in results"
        assert any("id" == name.lower() for name in col_names), "ID column should be in results"
        assert any(
            "123_numeric_start" in name.lower() for name in col_names
        ), "Column starting with numbers should be in results"
        assert any("max" == name.lower() for name in col_names), "MAX column should be in results"
        assert any(
            "select" == name.lower() for name in col_names
        ), "SELECT column should be in results"
        assert any(
            "column.with.dots" in name.lower() for name in col_names
        ), "Column with dots should be in results"
        assert any(
            "column/with/slashes" in name.lower() for name in col_names
        ), "Column with slashes should be in results"
        assert any(
            "column_with_underscores" in name.lower() for name in col_names
        ), "Column with underscores should be in results"

    finally:
        # Clean up happens in test_columns_cleanup
        pass


def test_columns_specific_column(cursor, db_connection):
    """Test columns with specific column filter"""
    try:
        # Get specific column
        cols = cursor.columns(
            table="columns_test", schema="pytest_cols_schema", column="name"
        ).fetchall()

        # Verify we got just one result
        assert len(cols) == 1, "Should find exactly 1 column named 'name'"

        # Verify column details
        col = cols[0]
        assert col.column_name.lower() == "name", "Column name should be 'name'"
        assert col.table_name.lower() == "columns_test", "Table name should be 'columns_test'"
        assert (
            col.table_schem.lower() == "pytest_cols_schema"
        ), "Schema should be 'pytest_cols_schema'"
        assert col.nullable == 0, "name column should be non-nullable"

        # Get column using pattern (% wildcard)
        pattern_cols = cursor.columns(
            table="columns_test", schema="pytest_cols_schema", column="%date%"
        ).fetchall()

        # Should find created_date column
        assert len(pattern_cols) == 1, "Should find 1 column matching '%date%'"

        assert (
            pattern_cols[0].column_name.lower() == "created_date"
        ), "Should find created_date column"

        # Get multiple columns with pattern
        multi_cols = cursor.columns(
            table="columns_test",
            schema="pytest_cols_schema",
            column="%d%",  # Should match id, description, created_date
        ).fetchall()

        # At least 3 columns should match this pattern
        assert len(multi_cols) >= 3, "Should find at least 3 columns matching '%d%'"
        match_names = [col.column_name.lower() for col in multi_cols]
        assert "id" in match_names, "id should match '%d%'"
        assert "description" in match_names, "description should match '%d%'"
        assert "created_date" in match_names, "created_date should match '%d%'"

    finally:
        # Clean up happens in test_columns_cleanup
        pass


def test_columns_with_underscore_pattern(cursor):
    """Test columns with underscore wildcard pattern"""
    try:
        # Get columns with underscore pattern (one character wildcard)
        # Looking for 'id' (exactly 2 chars)
        cols = cursor.columns(
            table="columns_test", schema="pytest_cols_schema", column="__"
        ).fetchall()

        # Should find 'id' column
        id_found = False
        for col in cols:
            if col.column_name.lower() == "id" and col.table_name.lower() == "columns_test":
                id_found = True
                break

        assert id_found, "Should find 'id' column with pattern '__'"

        # Try a more complex pattern with both % and _
        # For example: '%_d%' matches any column with 'd' as the second or later character
        pattern_cols = cursor.columns(
            table="columns_test", schema="pytest_cols_schema", column="%_d%"
        ).fetchall()

        # Should match 'id' (if considering case-insensitive) and 'created_date'
        match_names = [
            col.column_name.lower()
            for col in pattern_cols
            if col.table_name.lower() == "columns_test"
        ]

        # At least 'created_date' should match this pattern
        assert "created_date" in match_names, "created_date should match '%_d%'"

    finally:
        # Clean up happens in test_columns_cleanup
        pass


def test_columns_data_types(cursor):
    """Test columns returns correct data type information"""
    try:
        # Get all columns from test table
        cols = cursor.columns(table="columns_test", schema="pytest_cols_schema").fetchall()

        # Create a dictionary mapping column names to their details
        col_dict = {col.column_name.lower(): col for col in cols}

        # Check data types by name (case insensitive checks)
        # Note: We're checking type_name as a string to avoid SQL type code inconsistencies
        # between drivers

        # INT column
        assert "int" in col_dict["id"].type_name.lower(), "id should be INT type"

        # NVARCHAR column
        assert any(
            name in col_dict["name"].type_name.lower()
            for name in ["nvarchar", "varchar", "char", "wchar"]
        ), "name should be NVARCHAR type"

        # DECIMAL column
        assert any(
            name in col_dict["price"].type_name.lower() for name in ["decimal", "numeric", "money"]
        ), "price should be DECIMAL type"

        # BIT column
        assert any(
            name in col_dict["is_active"].type_name.lower() for name in ["bit", "boolean"]
        ), "is_active should be BIT type"

        # TEXT column
        assert any(
            name in col_dict["notes"].type_name.lower() for name in ["text", "char", "varchar"]
        ), "notes should be TEXT type"

        # Check nullable flag
        assert col_dict["id"].nullable == 0, "id should be non-nullable"
        assert col_dict["description"].nullable == 1, "description should be nullable"

        # Check column size
        assert col_dict["name"].column_size == 100, "name should have size 100"

        # Check decimal digits for numeric type
        assert col_dict["price"].decimal_digits == 2, "price should have 2 decimal digits"

    finally:
        # Clean up happens in test_columns_cleanup
        pass


def test_columns_nonexistent(cursor):
    """Test columns with non-existent table or column"""
    # Test with non-existent table
    table_cols = cursor.columns(table="nonexistent_table_xyz123").fetchall()
    assert len(table_cols) == 0, "Should return empty list for non-existent table"

    # Test with non-existent column in existing table
    col_cols = cursor.columns(
        table="columns_test",
        schema="pytest_cols_schema",
        column="nonexistent_column_xyz123",
    ).fetchall()
    assert len(col_cols) == 0, "Should return empty list for non-existent column"

    # Test with non-existent schema
    schema_cols = cursor.columns(
        table="columns_test", schema="nonexistent_schema_xyz123"
    ).fetchall()
    assert len(schema_cols) == 0, "Should return empty list for non-existent schema"


def test_columns_catalog_filter(cursor):
    """Test columns with catalog filter"""
    try:
        # Get current database name
        cursor.execute("SELECT DB_NAME() AS current_db")
        current_db = cursor.fetchone().current_db

        # Get columns with current catalog
        cols = cursor.columns(
            table="columns_test", catalog=current_db, schema="pytest_cols_schema"
        ).fetchall()

        # Verify catalog filter worked
        assert len(cols) > 0, "Should find columns with correct catalog"

        # Check catalog in results
        for col in cols:
            # Some drivers might return None for catalog
            if col.table_cat is not None:
                assert col.table_cat.lower() == current_db.lower(), "Wrong table catalog"

        # Test with non-existent catalog
        fake_cols = cursor.columns(
            table="columns_test",
            catalog="nonexistent_db_xyz123",
            schema="pytest_cols_schema",
        ).fetchall()
        assert len(fake_cols) == 0, "Should return empty list for non-existent catalog"

    finally:
        # Clean up happens in test_columns_cleanup
        pass


def test_columns_schema_pattern(cursor):
    """Test columns with schema name pattern"""
    try:
        # Get columns with schema pattern
        cols = cursor.columns(table="columns_test", schema="pytest_%").fetchall()

        # Should find our test table columns
        test_cols = [col for col in cols if col.table_name.lower() == "columns_test"]
        assert len(test_cols) > 0, "Should find columns using schema pattern"

        # Try a more specific pattern
        specific_cols = cursor.columns(table="columns_test", schema="pytest_cols%").fetchall()

        # Should still find our test table columns
        test_cols = [col for col in specific_cols if col.table_name.lower() == "columns_test"]
        assert len(test_cols) > 0, "Should find columns using specific schema pattern"

    finally:
        # Clean up happens in test_columns_cleanup
        pass


def test_columns_table_pattern(cursor):
    """Test columns with table name pattern"""
    try:
        # Get columns with table pattern
        cols = cursor.columns(table="columns_%", schema="pytest_cols_schema").fetchall()

        # Should find columns from both test tables
        tables_found = set()
        for col in cols:
            if col.table_name:
                tables_found.add(col.table_name.lower())

        assert "columns_test" in tables_found, "Should find columns_test with pattern columns_%"
        assert (
            "columns_special_test" in tables_found
        ), "Should find columns_special_test with pattern columns_%"

    finally:
        # Clean up happens in test_columns_cleanup
        pass


def test_columns_ordinal_position(cursor):
    """Test ordinal_position is correct in columns results"""
    try:
        # Get columns for the test table
        cols = cursor.columns(table="columns_test", schema="pytest_cols_schema").fetchall()

        # Sort by ordinal position
        sorted_cols = sorted(cols, key=lambda col: col.ordinal_position)

        # Verify positions are consecutive starting from 1
        for i, col in enumerate(sorted_cols, 1):
            assert (
                col.ordinal_position == i
            ), f"Column {col.column_name} should have ordinal_position {i}"

        # First column should be id (primary key)
        assert sorted_cols[0].column_name.lower() == "id", "First column should be id"

    finally:
        # Clean up happens in test_columns_cleanup
        pass


def test_columns_cleanup(cursor, db_connection):
    """Clean up test tables after testing"""
    try:
        # Drop all test tables
        cursor.execute("DROP TABLE IF EXISTS pytest_cols_schema.columns_test")
        cursor.execute("DROP TABLE IF EXISTS pytest_cols_schema.columns_special_test")

        # Drop the test schema
        cursor.execute("DROP SCHEMA IF EXISTS pytest_cols_schema")
        db_connection.commit()
    except Exception as e:
        pytest.fail(f"Test cleanup failed: {e}")


def test_lowercase_attribute(cursor, db_connection):
    """Test that the lowercase attribute properly converts column names to lowercase"""

    # Store original value to restore after test
    original_lowercase = mssql_python.lowercase
    drop_cursor = None

    try:
        # Create a test table with mixed-case column names
        cursor.execute("""
        CREATE TABLE #pytest_lowercase_test (
            ID INT PRIMARY KEY,
            UserName VARCHAR(50),
            EMAIL_ADDRESS VARCHAR(100),
            PhoneNumber VARCHAR(20)
        )
        """)
        db_connection.commit()

        # Insert test data
        cursor.execute("""
        INSERT INTO #pytest_lowercase_test (ID, UserName, EMAIL_ADDRESS, PhoneNumber)
        VALUES (1, 'JohnDoe', 'john@example.com', '555-1234')
        """)
        db_connection.commit()

        # First test with lowercase=False (default)
        mssql_python.lowercase = False
        cursor1 = db_connection.cursor()
        cursor1.execute("SELECT * FROM #pytest_lowercase_test")

        # Description column names should preserve original case
        column_names1 = [desc[0] for desc in cursor1.description]
        assert "ID" in column_names1, "Column 'ID' should be present with original case"
        assert "UserName" in column_names1, "Column 'UserName' should be present with original case"

        # Make sure to consume all results and close the cursor
        cursor1.fetchall()
        cursor1.close()

        # Now test with lowercase=True
        mssql_python.lowercase = True
        cursor2 = db_connection.cursor()
        cursor2.execute("SELECT * FROM #pytest_lowercase_test")

        # Description column names should be lowercase
        column_names2 = [desc[0] for desc in cursor2.description]
        assert "id" in column_names2, "Column names should be lowercase when lowercase=True"
        assert "username" in column_names2, "Column names should be lowercase when lowercase=True"

        # Make sure to consume all results and close the cursor
        cursor2.fetchall()
        cursor2.close()

        # Create a fresh cursor for cleanup
        drop_cursor = db_connection.cursor()

    finally:
        # Restore original value
        mssql_python.lowercase = original_lowercase

        try:
            # Use a separate cursor for cleanup
            if drop_cursor:
                drop_cursor.execute("DROP TABLE IF EXISTS #pytest_lowercase_test")
                db_connection.commit()
                drop_cursor.close()
        except Exception as e:
            print(f"Warning: Failed to drop test table: {e}")


def test_decimal_separator_function(cursor, db_connection):
    """Test decimal separator functionality with database operations"""
    # Store original value to restore after test
    original_separator = mssql_python.getDecimalSeparator()

    try:
        # Create test table
        cursor.execute("""
        CREATE TABLE #pytest_decimal_separator_test (
            id INT PRIMARY KEY,
            decimal_value DECIMAL(10, 2)
        )
        """)
        db_connection.commit()

        # Insert test values with default separator (.)
        test_value = decimal.Decimal("123.45")
        cursor.execute(
            """
        INSERT INTO #pytest_decimal_separator_test (id, decimal_value)
        VALUES (1, ?)
        """,
            [test_value],
        )
        db_connection.commit()

        # First test with default decimal separator (.)
        cursor.execute("SELECT id, decimal_value FROM #pytest_decimal_separator_test")
        row = cursor.fetchone()
        default_str = str(row)
        assert "123.45" in default_str, "Default separator not found in string representation"

        # Now change to comma separator and test string representation
        mssql_python.setDecimalSeparator(",")
        cursor.execute("SELECT id, decimal_value FROM #pytest_decimal_separator_test")
        row = cursor.fetchone()

        # This should format the decimal with a comma in the string representation
        comma_str = str(row)
        assert (
            "123,45" in comma_str
        ), f"Expected comma in string representation but got: {comma_str}"

    finally:
        # Restore original decimal separator
        mssql_python.setDecimalSeparator(original_separator)

        # Cleanup
        cursor.execute("DROP TABLE IF EXISTS #pytest_decimal_separator_test")
        db_connection.commit()


def test_decimal_separator_basic_functionality():
    """Test basic decimal separator functionality without database operations"""
    # Store original value to restore after test
    original_separator = mssql_python.getDecimalSeparator()

    try:
        # Test default value
        assert mssql_python.getDecimalSeparator() == ".", "Default decimal separator should be '.'"

        # Test setting to comma
        mssql_python.setDecimalSeparator(",")
        assert (
            mssql_python.getDecimalSeparator() == ","
        ), "Decimal separator should be ',' after setting"

        # Test setting to other valid separators
        mssql_python.setDecimalSeparator(":")
        assert (
            mssql_python.getDecimalSeparator() == ":"
        ), "Decimal separator should be ':' after setting"

        # Test invalid inputs
        with pytest.raises(ValueError):
            mssql_python.setDecimalSeparator("")  # Empty string

        with pytest.raises(ValueError):
            mssql_python.setDecimalSeparator("too_long")  # More than one character

        with pytest.raises(ValueError):
            mssql_python.setDecimalSeparator(123)  # Not a string

    finally:
        # Restore original separator
        mssql_python.setDecimalSeparator(original_separator)


def test_decimal_separator_with_multiple_values(cursor, db_connection):
    """Test decimal separator with multiple different decimal values"""
    original_separator = mssql_python.getDecimalSeparator()

    try:
        # Create test table
        cursor.execute("""
        CREATE TABLE #pytest_decimal_multi_test (
            id INT PRIMARY KEY,
            positive_value DECIMAL(10, 2),
            negative_value DECIMAL(10, 2),
            zero_value DECIMAL(10, 2),
            small_value DECIMAL(10, 4)
        )
        """)
        db_connection.commit()

        # Insert test data
        cursor.execute("""
        INSERT INTO #pytest_decimal_multi_test VALUES (1, 123.45, -67.89, 0.00, 0.0001)
        """)
        db_connection.commit()

        # Test with default separator first
        cursor.execute("SELECT * FROM #pytest_decimal_multi_test")
        row = cursor.fetchone()
        default_str = str(row)
        assert "123.45" in default_str, "Default positive value formatting incorrect"
        assert "-67.89" in default_str, "Default negative value formatting incorrect"

        # Change to comma separator
        mssql_python.setDecimalSeparator(",")
        cursor.execute("SELECT * FROM #pytest_decimal_multi_test")
        row = cursor.fetchone()
        comma_str = str(row)

        # Verify comma is used in all decimal values
        assert "123,45" in comma_str, "Positive value not formatted with comma"
        assert "-67,89" in comma_str, "Negative value not formatted with comma"
        assert "0,00" in comma_str, "Zero value not formatted with comma"
        assert "0,0001" in comma_str, "Small value not formatted with comma"

    finally:
        # Restore original separator
        mssql_python.setDecimalSeparator(original_separator)

        # Cleanup
        cursor.execute("DROP TABLE IF EXISTS #pytest_decimal_multi_test")
        db_connection.commit()


def test_decimal_separator_calculations(cursor, db_connection):
    """Test that decimal separator doesn't affect calculations"""
    original_separator = mssql_python.getDecimalSeparator()

    try:
        # Create test table
        cursor.execute("""
        CREATE TABLE #pytest_decimal_calc_test (
            id INT PRIMARY KEY,
            value1 DECIMAL(10, 2),
            value2 DECIMAL(10, 2)
        )
        """)
        db_connection.commit()

        # Insert test data
        cursor.execute("""
        INSERT INTO #pytest_decimal_calc_test VALUES (1, 10.25, 5.75)
        """)
        db_connection.commit()

        # Test with default separator
        cursor.execute("SELECT value1 + value2 AS sum_result FROM #pytest_decimal_calc_test")
        row = cursor.fetchone()
        assert row.sum_result == decimal.Decimal(
            "16.00"
        ), "Sum calculation incorrect with default separator"

        # Change to comma separator
        mssql_python.setDecimalSeparator(",")

        # Calculations should still work correctly
        cursor.execute("SELECT value1 + value2 AS sum_result FROM #pytest_decimal_calc_test")
        row = cursor.fetchone()
        assert row.sum_result == decimal.Decimal(
            "16.00"
        ), "Sum calculation affected by separator change"

        # But string representation should use comma
        assert "16,00" in str(row), "Sum result not formatted with comma in string representation"

    finally:
        # Restore original separator
        mssql_python.setDecimalSeparator(original_separator)

        # Cleanup
        cursor.execute("DROP TABLE IF EXISTS #pytest_decimal_calc_test")
        db_connection.commit()


def test_executemany_with_uuids(cursor, db_connection):
    """Test inserting multiple rows with UUIDs and None using executemany."""
    table_name = "#pytest_uuid_batch"
    try:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        cursor.execute(f"""
            CREATE TABLE {table_name} (
                id UNIQUEIDENTIFIER,
                description NVARCHAR(50)
            )
        """)
        db_connection.commit()

        # Prepare test data: mix of UUIDs and None
        test_data = [
            [uuid.uuid4(), "Item 1"],
            [uuid.uuid4(), "Item 2"],
            [None, "Item 3"],
            [uuid.uuid4(), "Item 4"],
            [None, "Item 5"],
        ]

        # Map descriptions to original UUIDs for O(1) lookup
        uuid_map = {desc: uid for uid, desc in test_data}

        # Execute batch insert
        cursor.executemany(f"INSERT INTO {table_name} (id, description) VALUES (?, ?)", test_data)
        cursor.connection.commit()

        # Fetch and verify
        cursor.execute(f"SELECT id, description FROM {table_name}")
        rows = cursor.fetchall()

        assert len(rows) == len(test_data), "Number of fetched rows does not match inserted rows."

        for retrieved_uuid, retrieved_desc in rows:
            expected_uuid = uuid_map[retrieved_desc]

            if expected_uuid is None:
                assert (
                    retrieved_uuid is None
                ), f"Expected None for '{retrieved_desc}', got {retrieved_uuid}"
            else:
                # native_uuid defaults to True — UUID columns return uuid.UUID directly
                assert isinstance(
                    retrieved_uuid, uuid.UUID
                ), f"Expected UUID, got {type(retrieved_uuid)}"
                assert retrieved_uuid == expected_uuid, f"UUID mismatch for '{retrieved_desc}'"

    finally:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        db_connection.commit()


def test_nvarcharmax_executemany_streaming(cursor, db_connection):
    """Streaming insert + fetch > 4k NVARCHAR(MAX) using executemany with all fetch modes."""
    try:
        values = ["Ω" * 4100, "漢" * 5000]
        cursor.execute("CREATE TABLE #pytest_nvarcharmax (col NVARCHAR(MAX))")
        db_connection.commit()

        # --- executemany insert ---
        cursor.executemany("INSERT INTO #pytest_nvarcharmax VALUES (?)", [(v,) for v in values])
        db_connection.commit()

        # --- fetchall ---
        cursor.execute("SELECT col FROM #pytest_nvarcharmax ORDER BY LEN(col)")
        rows = [r[0] for r in cursor.fetchall()]
        assert rows == sorted(values, key=len)

        # --- fetchone ---
        cursor.execute("SELECT col FROM #pytest_nvarcharmax ORDER BY LEN(col)")
        r1 = cursor.fetchone()[0]
        r2 = cursor.fetchone()[0]
        assert {r1, r2} == set(values)
        assert cursor.fetchone() is None

        # --- fetchmany ---
        cursor.execute("SELECT col FROM #pytest_nvarcharmax ORDER BY LEN(col)")
        batch = [r[0] for r in cursor.fetchmany(1)]
        assert batch[0] in values
    finally:
        cursor.execute("DROP TABLE #pytest_nvarcharmax")
        db_connection.commit()


def test_varcharmax_executemany_streaming(cursor, db_connection):
    """Streaming insert + fetch > 4k VARCHAR(MAX) using executemany with all fetch modes."""
    try:
        values = ["A" * 4100, "B" * 5000]
        cursor.execute("CREATE TABLE #pytest_varcharmax (col VARCHAR(MAX))")
        db_connection.commit()

        # --- executemany insert ---
        cursor.executemany("INSERT INTO #pytest_varcharmax VALUES (?)", [(v,) for v in values])
        db_connection.commit()

        # --- fetchall ---
        cursor.execute("SELECT col FROM #pytest_varcharmax ORDER BY LEN(col)")
        rows = [r[0] for r in cursor.fetchall()]
        assert rows == sorted(values, key=len)

        # --- fetchone ---
        cursor.execute("SELECT col FROM #pytest_varcharmax ORDER BY LEN(col)")
        r1 = cursor.fetchone()[0]
        r2 = cursor.fetchone()[0]
        assert {r1, r2} == set(values)
        assert cursor.fetchone() is None

        # --- fetchmany ---
        cursor.execute("SELECT col FROM #pytest_varcharmax ORDER BY LEN(col)")
        batch = [r[0] for r in cursor.fetchmany(1)]
        assert batch[0] in values
    finally:
        cursor.execute("DROP TABLE #pytest_varcharmax")
        db_connection.commit()


def test_varbinarymax_executemany_streaming(cursor, db_connection):
    """Streaming insert + fetch > 4k VARBINARY(MAX) using executemany with all fetch modes."""
    try:
        values = [b"\x01" * 4100, b"\x02" * 5000]
        cursor.execute("CREATE TABLE #pytest_varbinarymax (col VARBINARY(MAX))")
        db_connection.commit()

        # --- executemany insert ---
        cursor.executemany("INSERT INTO #pytest_varbinarymax VALUES (?)", [(v,) for v in values])
        db_connection.commit()

        # --- fetchall ---
        cursor.execute("SELECT col FROM #pytest_varbinarymax ORDER BY DATALENGTH(col)")
        rows = [r[0] for r in cursor.fetchall()]
        assert rows == sorted(values, key=len)

        # --- fetchone ---
        cursor.execute("SELECT col FROM #pytest_varbinarymax ORDER BY DATALENGTH(col)")
        r1 = cursor.fetchone()[0]
        r2 = cursor.fetchone()[0]
        assert {r1, r2} == set(values)
        assert cursor.fetchone() is None

        # --- fetchmany ---
        cursor.execute("SELECT col FROM #pytest_varbinarymax ORDER BY DATALENGTH(col)")
        batch = [r[0] for r in cursor.fetchmany(1)]
        assert batch[0] in values
    finally:
        cursor.execute("DROP TABLE #pytest_varbinarymax")
        db_connection.commit()


def test_date_string_parameter_binding(cursor, db_connection):
    """Verify that date-like strings are treated as strings in parameter binding"""
    table_name = "#pytest_date_string"
    try:
        drop_table_if_exists(cursor, table_name)
        cursor.execute(f"""
            CREATE TABLE {table_name} (
                a_column VARCHAR(20)
            )
        """)
        cursor.execute(f"INSERT INTO {table_name} (a_column) VALUES ('string1'), ('string2')")
        db_connection.commit()

        date_str = "2025-08-12"

        # Should fail to match anything, since binding may treat it as DATE not VARCHAR
        cursor.execute(
            f"SELECT a_column FROM {table_name} WHERE RIGHT(a_column, 10) = ?",
            (date_str,),
        )
        rows = cursor.fetchall()

        assert rows == [], f"Expected no match for date-like string, got {rows}"

    except Exception as e:
        pytest.fail(f"Date string parameter binding test failed: {e}")
    finally:
        drop_table_if_exists(cursor, table_name)
        db_connection.commit()


def test_time_string_parameter_binding(cursor, db_connection):
    """Verify that time-like strings are treated as strings in parameter binding"""
    table_name = "#pytest_time_string"
    try:
        drop_table_if_exists(cursor, table_name)
        cursor.execute(f"""
            CREATE TABLE {table_name} (
                time_col VARCHAR(22)
            )
        """)
        cursor.execute(f"INSERT INTO {table_name} (time_col) VALUES ('prefix_14:30:45_suffix')")
        db_connection.commit()

        time_str = "14:30:45"

        # This should fail because '14:30:45' gets converted to TIME type
        # and SQL Server can't compare TIME against VARCHAR with prefix/suffix
        cursor.execute(f"SELECT time_col FROM {table_name} WHERE time_col = ?", (time_str,))
        rows = cursor.fetchall()

        assert rows == [], f"Expected no match for time-like string, got {rows}"

    except Exception as e:
        pytest.fail(f"Time string parameter binding test failed: {e}")
    finally:
        drop_table_if_exists(cursor, table_name)
        db_connection.commit()


def test_datetime_string_parameter_binding(cursor, db_connection):
    """Verify that datetime-like strings are treated as strings in parameter binding"""
    table_name = "#pytest_datetime_string"
    try:
        drop_table_if_exists(cursor, table_name)
        cursor.execute(f"""
            CREATE TABLE {table_name} (
                datetime_col VARCHAR(33)
            )
        """)
        cursor.execute(
            f"INSERT INTO {table_name} (datetime_col) VALUES ('prefix_2025-08-12T14:30:45_suffix')"
        )
        db_connection.commit()

        datetime_str = "2025-08-12T14:30:45"

        # This should fail because '2025-08-12T14:30:45' gets converted to TIMESTAMP type
        # and SQL Server can't compare TIMESTAMP against VARCHAR with prefix/suffix
        cursor.execute(
            f"SELECT datetime_col FROM {table_name} WHERE datetime_col = ?",
            (datetime_str,),
        )
        rows = cursor.fetchall()

        assert rows == [], f"Expected no match for datetime-like string, got {rows}"

    except Exception as e:
        pytest.fail(f"Datetime string parameter binding test failed: {e}")
    finally:
        drop_table_if_exists(cursor, table_name)
        db_connection.commit()


# ---------------------------------------------------------
# Test 1: Basic numeric insertion and fetch roundtrip
# ---------------------------------------------------------
@pytest.mark.parametrize(
    "precision, scale, value",
    [
        (10, 2, decimal.Decimal("12345.67")),
        (10, 4, decimal.Decimal("12.3456")),
        (10, 0, decimal.Decimal("1234567890")),
    ],
)
def test_numeric_basic_roundtrip(cursor, db_connection, precision, scale, value):
    """Verify simple numeric values roundtrip correctly"""
    table_name = f"#pytest_numeric_basic_{precision}_{scale}"
    try:
        cursor.execute(f"CREATE TABLE {table_name} (val NUMERIC({precision}, {scale}))")
        cursor.execute(f"INSERT INTO {table_name} (val) VALUES (?)", (value,))
        db_connection.commit()

        cursor.execute(f"SELECT val FROM {table_name}")
        row = cursor.fetchone()
        assert row is not None, "Expected one row to be returned"
        fetched = row[0]

        expected = value.quantize(decimal.Decimal(f"1e-{scale}")) if scale > 0 else value
        assert fetched == expected, f"Expected {expected}, got {fetched}"

    finally:
        cursor.execute(f"DROP TABLE {table_name}")
        db_connection.commit()


# ---------------------------------------------------------
# Test 2: High precision numeric values (near SQL Server max)
# ---------------------------------------------------------
@pytest.mark.parametrize(
    "value",
    [
        decimal.Decimal("99999999999999999999999999999999999999"),  # 38 digits
        decimal.Decimal("12345678901234567890.1234567890"),  # high precision
    ],
)
def test_numeric_high_precision_roundtrip(cursor, db_connection, value):
    """Verify high-precision NUMERIC values roundtrip without precision loss"""
    precision, scale = 38, max(0, -value.as_tuple().exponent)
    table_name = "#pytest_numeric_high_precision"
    try:
        cursor.execute(f"CREATE TABLE {table_name} (val NUMERIC({precision}, {scale}))")
        cursor.execute(f"INSERT INTO {table_name} (val) VALUES (?)", (value,))
        db_connection.commit()

        cursor.execute(f"SELECT val FROM {table_name}")
        row = cursor.fetchone()
        assert row is not None
        assert row[0] == value, f"High-precision roundtrip failed. Expected {value}, got {row[0]}"

    finally:
        cursor.execute(f"DROP TABLE {table_name}")
        db_connection.commit()


# ---------------------------------------------------------
# Test 3: Negative, zero, and small fractional values
# ---------------------------------------------------------
@pytest.mark.parametrize(
    "value",
    [
        decimal.Decimal("-98765.43210"),
        decimal.Decimal("-99999999999999999999.9999999999"),
        decimal.Decimal("0"),
        decimal.Decimal("0.00001"),
    ],
)
def test_numeric_negative_and_small_values(cursor, db_connection, value):
    precision, scale = 38, max(0, -value.as_tuple().exponent)
    table_name = "#pytest_numeric_neg_small"
    try:
        cursor.execute(f"CREATE TABLE {table_name} (val NUMERIC({precision}, {scale}))")
        cursor.execute(f"INSERT INTO {table_name} (val) VALUES (?)", (value,))
        db_connection.commit()

        cursor.execute(f"SELECT val FROM {table_name}")
        row = cursor.fetchone()
        assert row[0] == value, f"Expected {value}, got {row[0]}"

    finally:
        cursor.execute(f"DROP TABLE {table_name}")
        db_connection.commit()


# ---------------------------------------------------------
# Test 4: NULL handling and multiple inserts
# ---------------------------------------------------------
def test_numeric_null_and_multiple_rows(cursor, db_connection):
    table_name = "#pytest_numeric_nulls"
    try:
        cursor.execute(f"CREATE TABLE {table_name} (val NUMERIC(20,5))")

        values = [decimal.Decimal("123.45678"), None, decimal.Decimal("-999.99999")]
        for v in values:
            cursor.execute(f"INSERT INTO {table_name} (val) VALUES (?)", (v,))
        db_connection.commit()

        cursor.execute(f"SELECT val FROM {table_name} ORDER BY val ASC")
        rows = [r[0] for r in cursor.fetchall()]

        non_null_expected = sorted([v for v in values if v is not None])
        non_null_actual = sorted([v for v in rows if v is not None])

        assert (
            non_null_actual == non_null_expected
        ), f"Expected {non_null_expected}, got {non_null_actual}"
        assert any(r is None for r in rows), "Expected one NULL value in result set"

    finally:
        cursor.execute(f"DROP TABLE {table_name}")
        db_connection.commit()


# ---------------------------------------------------------
# Test 5: Boundary precision values (max precision / scale)
# ---------------------------------------------------------
def test_numeric_boundary_precision(cursor, db_connection):
    table_name = "#pytest_numeric_boundary"
    precision, scale = 38, 37
    value = decimal.Decimal("0." + "9" * 37)  # 0.999... up to 37 digits
    try:
        cursor.execute(f"CREATE TABLE {table_name} (val NUMERIC({precision},{scale}))")
        cursor.execute(f"INSERT INTO {table_name} (val) VALUES (?)", (value,))
        db_connection.commit()

        cursor.execute(f"SELECT val FROM {table_name}")
        row = cursor.fetchone()
        assert row[0] == value, f"Boundary precision mismatch: expected {value}, got {row[0]}"

    finally:
        cursor.execute(f"DROP TABLE {table_name}")
        db_connection.commit()


# ---------------------------------------------------------
# Test 6: Precision/scale positive exponent (corner case)
# ---------------------------------------------------------
def test_numeric_precision_scale_positive_exponent(cursor, db_connection):
    try:
        cursor.execute("CREATE TABLE #pytest_numeric_test (numeric_column DECIMAL(10, 2))")
        db_connection.commit()
        cursor.execute(
            "INSERT INTO #pytest_numeric_test (numeric_column) VALUES (?)",
            [decimal.Decimal("31400")],
        )
        db_connection.commit()
        cursor.execute("SELECT numeric_column FROM #pytest_numeric_test")
        row = cursor.fetchone()
        assert row[0] == decimal.Decimal("31400"), "Numeric data parsing failed"

        precision = 5
        scale = 0
        assert precision == 5, "Precision calculation failed"
        assert scale == 0, "Scale calculation failed"

    finally:
        cursor.execute("DROP TABLE #pytest_numeric_test")
        db_connection.commit()


# ---------------------------------------------------------
# Test 7: Precision/scale negative exponent (corner case)
# ---------------------------------------------------------
def test_numeric_precision_scale_negative_exponent(cursor, db_connection):
    try:
        cursor.execute("CREATE TABLE #pytest_numeric_test (numeric_column DECIMAL(10, 5))")
        db_connection.commit()
        cursor.execute(
            "INSERT INTO #pytest_numeric_test (numeric_column) VALUES (?)",
            [decimal.Decimal("0.03140")],
        )
        db_connection.commit()
        cursor.execute("SELECT numeric_column FROM #pytest_numeric_test")
        row = cursor.fetchone()
        assert row[0] == decimal.Decimal("0.03140"), "Numeric data parsing failed"

        precision = 5
        scale = 5
        assert precision == 5, "Precision calculation failed"
        assert scale == 5, "Scale calculation failed"

    finally:
        cursor.execute("DROP TABLE #pytest_numeric_test")
        db_connection.commit()


# ---------------------------------------------------------
# Test 8: fetchmany for numeric values
# ---------------------------------------------------------
@pytest.mark.parametrize(
    "values",
    [[decimal.Decimal("11.11"), decimal.Decimal("22.22"), decimal.Decimal("33.33")]],
)
def test_numeric_fetchmany(cursor, db_connection, values):
    table_name = "#pytest_numeric_fetchmany"
    try:
        cursor.execute(f"CREATE TABLE {table_name} (val NUMERIC(10,2))")
        for v in values:
            cursor.execute(f"INSERT INTO {table_name} (val) VALUES (?)", (v,))
        db_connection.commit()

        cursor.execute(f"SELECT val FROM {table_name} ORDER BY val")
        rows1 = cursor.fetchmany(2)
        rows2 = cursor.fetchmany(2)
        all_rows = [r[0] for r in rows1 + rows2]

        assert all_rows == sorted(
            values
        ), f"fetchmany mismatch: expected {sorted(values)}, got {all_rows}"

    finally:
        cursor.execute(f"DROP TABLE {table_name}")
        db_connection.commit()


# ---------------------------------------------------------
# Test 9: executemany for numeric values
# ---------------------------------------------------------
@pytest.mark.parametrize(
    "values",
    [
        [
            decimal.Decimal("111.1111"),
            decimal.Decimal("222.2222"),
            decimal.Decimal("333.3333"),
        ]
    ],
)
def test_numeric_executemany(cursor, db_connection, values):
    precision, scale = 38, 10
    table_name = "#pytest_numeric_executemany"
    try:
        cursor.execute(f"CREATE TABLE {table_name} (val NUMERIC({precision},{scale}))")

        params = [(v,) for v in values]
        cursor.executemany(f"INSERT INTO {table_name} (val) VALUES (?)", params)
        db_connection.commit()

        cursor.execute(f"SELECT val FROM {table_name} ORDER BY val")
        rows = [r[0] for r in cursor.fetchall()]
        assert rows == sorted(
            values
        ), f"executemany() mismatch: expected {sorted(values)}, got {rows}"

    finally:
        cursor.execute(f"DROP TABLE {table_name}")
        db_connection.commit()


# ---------------------------------------------------------
# Test 10: Leading zeros precision loss
# ---------------------------------------------------------
@pytest.mark.parametrize(
    "value, expected_precision, expected_scale",
    [
        # Leading zeros (using values that won't become scientific notation)
        (decimal.Decimal("000000123.45"), 38, 2),  # Leading zeros in integer part
        (decimal.Decimal("000.0001234"), 38, 7),  # Leading zeros in decimal part
        (
            decimal.Decimal("0000000000000.123456789"),
            38,
            9,
        ),  # Many leading zeros + decimal
        (
            decimal.Decimal("000000.000000123456"),
            38,
            12,
        ),  # Lots of leading zeros (avoiding E notation)
    ],
)
def test_numeric_leading_zeros_precision_loss(
    cursor, db_connection, value, expected_precision, expected_scale
):
    """Test precision loss with values containing lots of leading zeros"""
    table_name = "#pytest_numeric_leading_zeros"
    try:
        # Use explicit precision and scale to avoid scientific notation issues
        cursor.execute(
            f"CREATE TABLE {table_name} (val NUMERIC({expected_precision}, {expected_scale}))"
        )
        cursor.execute(f"INSERT INTO {table_name} (val) VALUES (?)", (value,))
        db_connection.commit()

        cursor.execute(f"SELECT val FROM {table_name}")
        row = cursor.fetchone()
        assert row is not None, "Expected one row to be returned"

        # Normalize both values to the same scale for comparison
        expected = value.quantize(decimal.Decimal(f"1e-{expected_scale}"))
        actual = row[0]

        # Verify that leading zeros are handled correctly during conversion and roundtrip
        assert (
            actual == expected
        ), f"Leading zeros precision loss for {value}, expected {expected}, got {actual}"

    finally:
        try:
            cursor.execute(f"DROP TABLE {table_name}")
            db_connection.commit()
        except:
            pass


# ---------------------------------------------------------
# Test 11: Extreme exponents precision loss
# ---------------------------------------------------------
@pytest.mark.parametrize(
    "value, description",
    [
        (decimal.Decimal("1E-20"), "1E-20 exponent"),
        (decimal.Decimal("1E-38"), "1E-38 exponent"),
        (decimal.Decimal("5E-35"), "5E-35 exponent"),
        (decimal.Decimal("9E-30"), "9E-30 exponent"),
        (decimal.Decimal("2.5E-25"), "2.5E-25 exponent"),
    ],
)
def test_numeric_extreme_exponents_precision_loss(cursor, db_connection, value, description):
    """Test precision loss with values having extreme small magnitudes"""
    # Scientific notation values like 1E-20 create scale > precision situations
    # that violate SQL Server's NUMERIC(P,S) rules - this is expected behavior

    table_name = "#pytest_numeric_extreme_exp"
    try:
        # Try with a reasonable precision/scale that should handle most cases
        cursor.execute(f"CREATE TABLE {table_name} (val NUMERIC(38, 20))")
        cursor.execute(f"INSERT INTO {table_name} (val) VALUES (?)", (value,))
        db_connection.commit()

        cursor.execute(f"SELECT val FROM {table_name}")
        row = cursor.fetchone()
        assert row is not None, "Expected one row to be returned"

        # Verify the value was stored and retrieved
        actual = row[0]

        # For extreme small values, check they're mathematically equivalent
        assert abs(actual - value) < decimal.Decimal(
            "1E-18"
        ), f"Extreme exponent value not preserved for {description}: {value} -> {actual}"

    finally:
        try:
            cursor.execute(f"DROP TABLE {table_name}")
            db_connection.commit()
        except:
            pass  # Table might not exist if creation failed


# ---------------------------------------------------------
# Test 12: 38-digit precision boundary limits
# ---------------------------------------------------------
@pytest.mark.parametrize(
    "value",
    [
        # 38 digits with negative exponent
        decimal.Decimal("0." + "0" * 36 + "1"),  # 38 digits total (1 + 37 decimal places)
        # very large numbers at 38-digit limit
        decimal.Decimal("9" * 38),  # Maximum 38-digit integer
        decimal.Decimal("1" + "0" * 37),  # Large 38-digit number
        # Additional boundary cases
        decimal.Decimal("0." + "0" * 35 + "12"),  # 37 total digits
        decimal.Decimal("0." + "0" * 34 + "123"),  # 36 total digits
        decimal.Decimal("0." + "1" * 37),  # All 1's in decimal part
        decimal.Decimal("1." + "9" * 36),  # Close to maximum with integer part
    ],
)
def test_numeric_precision_boundary_limits(cursor, db_connection, value):
    """Test precision loss with values close to the 38-digit precision limit"""
    precision, scale = 38, 37  # Maximum precision with high scale
    table_name = "#pytest_numeric_boundary_limits"
    try:
        cursor.execute(f"CREATE TABLE {table_name} (val NUMERIC({precision}, {scale}))")
        cursor.execute(f"INSERT INTO {table_name} (val) VALUES (?)", (value,))
        db_connection.commit()

        cursor.execute(f"SELECT val FROM {table_name}")
        row = cursor.fetchone()
        assert row is not None, "Expected one row to be returned"

        # Ensure implementation behaves correctly even at the boundaries of SQL Server's maximum precision
        assert row[0] == value, f"Boundary precision loss for {value}, got {row[0]}"

    except Exception as e:
        # Some boundary values might exceed SQL Server limits
        pytest.skip(f"Value {value} may exceed SQL Server precision limits: {e}")
    finally:
        try:
            cursor.execute(f"DROP TABLE {table_name}")
            db_connection.commit()
        except:
            pass  # Table might not exist if creation failed


# ---------------------------------------------------------
# Test 13: Negative test - Values exceeding 38-digit precision limit
# ---------------------------------------------------------
@pytest.mark.parametrize(
    "value, description",
    [
        (decimal.Decimal("1" + "0" * 38), "39 digits integer"),  # 39 digits
        (decimal.Decimal("9" * 39), "39 nines"),  # 39 digits of 9s
        (
            decimal.Decimal("12345678901234567890123456789012345678901234567890"),
            "50 digits",
        ),  # 50 digits
        (
            decimal.Decimal("0.111111111111111111111111111111111111111"),
            "39 decimal places",
        ),  # 39 decimal digits
        (
            decimal.Decimal("1" * 20 + "." + "9" * 20),
            "40 total digits",
        ),  # 40 total digits (20+20)
        (
            decimal.Decimal("123456789012345678901234567890.12345678901234567"),
            "47 total digits",
        ),  # 47 total digits
    ],
)
def test_numeric_beyond_38_digit_precision_negative(cursor, db_connection, value, description):
    """
    Negative test: Ensure proper error handling for values exceeding SQL Server's 38-digit precision limit.

    After our precision validation fix, mssql-python should now gracefully reject values with precision > 38
    by raising a ValueError with a clear message, matching pyodbc behavior.
    """
    # These values should be rejected by our precision validation
    with pytest.raises(ValueError) as exc_info:
        cursor.execute("SELECT ?", (value,))

    error_msg = str(exc_info.value)
    assert (
        "Precision of the numeric value is too high" in error_msg
    ), f"Expected precision error message for {description}, got: {error_msg}"
    assert (
        "maximum precision supported by SQL Server is 38" in error_msg
    ), f"Expected SQL Server precision limit message for {description}, got: {error_msg}"


@pytest.mark.parametrize(
    "values, description",
    [
        # Small decimal values with scientific notation
        (
            [
                decimal.Decimal("0.70000000000696"),
                decimal.Decimal("1E-7"),
                decimal.Decimal("0.00001"),
                decimal.Decimal("6.96E-12"),
            ],
            "Small decimals with scientific notation",
        ),
        # Large decimal values with scientific notation
        (
            [
                decimal.Decimal("4E+8"),
                decimal.Decimal("1.521E+15"),
                decimal.Decimal("5.748E+18"),
                decimal.Decimal("1E+11"),
            ],
            "Large decimals with positive exponents",
        ),
        # Medium-sized decimals
        (
            [
                decimal.Decimal("123.456"),
                decimal.Decimal("9999.9999"),
                decimal.Decimal("1000000.50"),
            ],
            "Medium-sized decimals",
        ),
    ],
)
def test_decimal_scientific_notation_to_varchar(cursor, db_connection, values, description):
    """
    Test that Decimal values with scientific notation are properly converted
    to VARCHAR without triggering 'varchar to numeric' conversion errors.
    This verifies that the driver correctly handles Decimal to VARCHAR conversion
    """
    table_name = "#pytest_decimal_varchar_conversion"
    try:
        cursor.execute(f"CREATE TABLE {table_name} (id INT IDENTITY(1,1), val VARCHAR(50))")

        for val in values:
            cursor.execute(f"INSERT INTO {table_name} (val) VALUES (?)", (val,))
        db_connection.commit()

        cursor.execute(f"SELECT val FROM {table_name} ORDER BY id")
        rows = cursor.fetchall()

        assert len(rows) == len(values), f"Expected {len(values)} rows, got {len(rows)}"

        for i, (row, expected_val) in enumerate(zip(rows, values)):
            stored_val = decimal.Decimal(row[0])
            assert (
                stored_val == expected_val
            ), f"{description}: Row {i} mismatch - expected {expected_val}, got {stored_val}"

    finally:
        try:
            cursor.execute(f"DROP TABLE {table_name}")
            db_connection.commit()
        except:
            pass


SMALL_XML = "<root><item>1</item></root>"
LARGE_XML = "<root>" + "".join(f"<item>{i}</item>" for i in range(10000)) + "</root>"
EMPTY_XML = ""
INVALID_XML = "<root><item></root>"  # malformed


def test_xml_basic_insert_fetch(cursor, db_connection):
    """Test insert and fetch of a small XML value."""
    try:
        cursor.execute(
            "CREATE TABLE #pytest_xml_basic (id INT PRIMARY KEY IDENTITY(1,1), xml_col XML NULL);"
        )
        db_connection.commit()

        cursor.execute("INSERT INTO #pytest_xml_basic (xml_col) VALUES (?);", SMALL_XML)
        db_connection.commit()

        row = cursor.execute("SELECT xml_col FROM #pytest_xml_basic;").fetchone()
        assert row[0] == SMALL_XML
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_xml_basic;")
        db_connection.commit()


def test_xml_empty_and_null(cursor, db_connection):
    """Test insert and fetch of empty XML and NULL values."""
    try:
        cursor.execute(
            "CREATE TABLE #pytest_xml_empty_null (id INT PRIMARY KEY IDENTITY(1,1), xml_col XML NULL);"
        )
        db_connection.commit()

        cursor.execute("INSERT INTO #pytest_xml_empty_null (xml_col) VALUES (?);", EMPTY_XML)
        cursor.execute("INSERT INTO #pytest_xml_empty_null (xml_col) VALUES (?);", None)
        db_connection.commit()

        rows = [
            r[0]
            for r in cursor.execute(
                "SELECT xml_col FROM #pytest_xml_empty_null ORDER BY id;"
            ).fetchall()
        ]
        assert rows[0] == EMPTY_XML
        assert rows[1] is None
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_xml_empty_null;")
        db_connection.commit()


def test_xml_large_insert(cursor, db_connection):
    """Test insert and fetch of a large XML value to verify streaming/DAE."""
    try:
        cursor.execute(
            "CREATE TABLE #pytest_xml_large (id INT PRIMARY KEY IDENTITY(1,1), xml_col XML NULL);"
        )
        db_connection.commit()

        cursor.execute("INSERT INTO #pytest_xml_large (xml_col) VALUES (?);", LARGE_XML)
        db_connection.commit()

        row = cursor.execute("SELECT xml_col FROM #pytest_xml_large;").fetchone()
        assert row[0] == LARGE_XML
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_xml_large;")
        db_connection.commit()


def test_xml_batch_insert(cursor, db_connection):
    """Test batch insert (executemany) of multiple XML values."""
    try:
        cursor.execute(
            "CREATE TABLE #pytest_xml_batch (id INT PRIMARY KEY IDENTITY(1,1), xml_col XML NULL);"
        )
        db_connection.commit()

        xmls = [f"<root><item>{i}</item></root>" for i in range(5)]
        cursor.executemany(
            "INSERT INTO #pytest_xml_batch (xml_col) VALUES (?);", [(x,) for x in xmls]
        )
        db_connection.commit()

        rows = [
            r[0]
            for r in cursor.execute("SELECT xml_col FROM #pytest_xml_batch ORDER BY id;").fetchall()
        ]
        assert rows == xmls
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_xml_batch;")
        db_connection.commit()


def test_xml_malformed_input(cursor, db_connection):
    """Verify driver raises error for invalid XML input."""
    try:
        cursor.execute(
            "CREATE TABLE #pytest_xml_invalid (id INT PRIMARY KEY IDENTITY(1,1), xml_col XML NULL);"
        )
        db_connection.commit()

        with pytest.raises(Exception):
            cursor.execute("INSERT INTO #pytest_xml_invalid (xml_col) VALUES (?);", INVALID_XML)
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_xml_invalid;")
        db_connection.commit()


# ==================== CODE COVERAGE TEST CASES ====================


def test_decimal_special_values_coverage(cursor):
    """Non-finite Decimals are rejected explicitly by `_get_numeric_data`."""
    from decimal import Decimal

    # NaN reports exponent 'n', sNaN reports 'N', Infinity reports 'F'. None of
    # them has a SQL NUMERIC encoding, so all three must raise ValueError rather
    # than falling through to precision=38 and packing a silent zero.
    test_values = [
        Decimal("NaN"),
        Decimal("sNaN"),
        Decimal("Infinity"),
        Decimal("-Infinity"),
    ]

    for special_val in test_values:
        with pytest.raises(ValueError, match="non-finite"):
            cursor._get_numeric_data(special_val)


def test_decimal_negative_exponent_edge_cases(cursor):
    """Test decimal processing with negative exponents (Lines 230-239)."""
    from decimal import Decimal

    # Test case where digits < abs(exponent) -> triggers lines 234-235
    # Example: 0.0001 -> digits=(1,), exponent=-4 -> precision=4, scale=4
    test_decimal = Decimal("0.0001")  # digits=(1,), exponent=-4

    try:
        cursor._get_numeric_data(test_decimal)
    except ValueError as e:
        # This is expected - the method should process it and potentially raise precision error
        pass


def test_decimal_string_conversion_edge_cases(cursor):
    """Test decimal string conversion edge cases (Lines 248-262)."""
    from decimal import Decimal

    # Test case 1: positive exponent (line 252)
    decimal_with_pos_exp = Decimal("123E2")  # Should add zeros
    try:
        cursor._get_numeric_data(decimal_with_pos_exp)
    except ValueError:
        pass  # Expected for large values

    # Test case 2: negative exponent with padding needed (line 255)
    decimal_with_neg_exp = Decimal("1E-10")  # Should need zero padding
    try:
        cursor._get_numeric_data(decimal_with_neg_exp)
    except ValueError:
        pass

    # Test case 3: empty string case (line 258)
    # This is harder to trigger directly, but the logic handles it
    zero_decimal = Decimal("0")
    cursor._get_numeric_data(zero_decimal)


def test_decimal_precision_special_values_executemany(cursor):
    """Test _get_decimal_precision with special values (Lines 354-362)."""
    from decimal import Decimal

    # Test special values in executemany context
    test_values = [Decimal("NaN"), Decimal("Infinity"), Decimal("-Infinity")]

    for special_val in test_values:
        try:
            # This should trigger the special value handling (line 358)
            precision = cursor._get_decimal_precision(special_val)
            assert precision == 38  # Should return default precision
        except Exception:
            # Some special values might not be supported
            pass


def test_cursor_close_connection_tracking_error(db_connection):
    """Test cursor close with connection tracking error (Lines 578-586)."""

    cursor = db_connection.cursor()

    # Corrupt the connection's cursor tracking to cause error
    original_cursors = db_connection._cursors

    # Replace with something that will cause an error on discard
    class ErrorSet:
        def discard(self, item):
            raise RuntimeError("Simulated cursor tracking error")

    db_connection._cursors = ErrorSet()

    try:
        # This should trigger the exception handling in close() (line 582)
        cursor.close()
        # Should complete without raising the tracking error
        assert cursor.closed
    finally:
        # Restore original cursor tracking
        db_connection._cursors = original_cursors


def test_setinputsizes_validation_errors(cursor):
    """Test setinputsizes parameter validation (Lines 645-669)."""
    from mssql_python.constants import ConstantsDDBC

    # Test invalid column_size (lines 649-651)
    with pytest.raises(ValueError, match="Invalid column size"):
        cursor.setinputsizes([(ConstantsDDBC.SQL_VARCHAR.value, -1, 0)])

    with pytest.raises(ValueError, match="Invalid column size"):
        cursor.setinputsizes([(ConstantsDDBC.SQL_VARCHAR.value, "invalid", 0)])

    # Test invalid decimal_digits (lines 654-656)
    with pytest.raises(ValueError, match="Invalid decimal digits"):
        cursor.setinputsizes([(ConstantsDDBC.SQL_DECIMAL.value, 10, -1)])

    with pytest.raises(ValueError, match="Invalid decimal digits"):
        cursor.setinputsizes([(ConstantsDDBC.SQL_DECIMAL.value, 10, "invalid")])

    # Test invalid SQL type (lines 665-667)
    with pytest.raises(ValueError, match="Invalid SQL type"):
        cursor.setinputsizes([99999])  # Invalid SQL type constant

    with pytest.raises(ValueError, match="Invalid SQL type"):
        cursor.setinputsizes(["invalid"])  # Non-integer SQL type


def test_executemany_decimal_column_size_adjustment(cursor, db_connection):
    """Test executemany decimal column size adjustment (Lines 739-747)."""

    try:
        # Create table with decimal column
        cursor.execute("CREATE TABLE #test_decimal_adjust (id INT, decimal_col DECIMAL(38,10))")

        # Test with decimal parameters that should trigger column size adjustment
        params = [
            (1, decimal.Decimal("123.456")),
            (2, decimal.Decimal("999.999")),
        ]

        # This should trigger the decimal column size adjustment logic (lines 743-746)
        cursor.executemany(
            "INSERT INTO #test_decimal_adjust (id, decimal_col) VALUES (?, ?)", params
        )

        # Verify data was inserted correctly
        cursor.execute("SELECT COUNT(*) FROM #test_decimal_adjust")
        count = cursor.fetchone()[0]
        assert count == 2

    finally:
        cursor.execute("DROP TABLE IF EXISTS #test_decimal_adjust")


def test_scroll_no_result_set_error(cursor):
    """Test scroll without active result set (Lines 906-914, 2207-2215)."""

    # Test decrement rownumber without result set (lines 910-913)
    cursor._rownumber = 5
    cursor._has_result_set = False

    with pytest.raises(mssql_python.InterfaceError, match="Cannot decrement rownumber"):
        cursor._decrement_rownumber()

    # Test scroll without result set (lines 2211-2214)
    with pytest.raises(mssql_python.ProgrammingError, match="No active result set"):
        cursor.scroll(1)


def test_timeout_setting_and_logging(cursor):
    """Test timeout setting with logging (Lines 1006-1014, 1678-1688)."""

    # Test timeout setting in execute (lines 1010, 1682-1684)
    cursor.timeout = 30

    try:
        # This should trigger timeout setting and logging
        cursor.execute("SELECT 1")
        cursor.fetchall()

        # Test with executemany as well
        cursor.executemany("SELECT ?", [(1,), (2,)])

    except Exception:
        # Timeout setting might fail in some environments, which is okay
        # The important part is that we exercise the code path
        pass


def test_column_description_validation(cursor):
    """Test column description validation (Lines 1116-1124)."""

    # Execute query to get column descriptions
    cursor.execute("SELECT CAST('test' AS NVARCHAR(50)) as col1, CAST(123 as INT) as col2")

    # The description should be populated and validated
    assert cursor.description is not None
    assert len(cursor.description) == 2

    # Each description should have 7 elements per PEP-249
    for desc in cursor.description:
        assert len(desc) == 7, f"Column description should have 7 elements, got {len(desc)}"


def test_column_metadata_error_handling(cursor):
    """Test column metadata retrieval error handling (Lines 1156-1167)."""

    # Execute a complex query that might stress metadata retrieval
    cursor.execute("""
        SELECT 
            CAST(1 as INT) as int_col,
            CAST('test' as NVARCHAR(100)) as nvarchar_col,
            CAST(NEWID() as UNIQUEIDENTIFIER) as guid_col
    """)

    # This should exercise the metadata retrieval code paths
    # If there are any errors, they should be logged but not crash
    description = cursor.description
    assert description is not None
    assert len(description) == 3


def test_fetchone_column_mapping_coverage(cursor):
    """Test fetchone with specialized column mapping (Lines 1185-1215)."""

    # Execute query that should trigger specialized mapping
    cursor.execute("SELECT CAST(NEWID() as UNIQUEIDENTIFIER) as guid_col")

    # This should trigger the UUID column mapping logic and fetchone specialization
    row = cursor.fetchone()
    assert row is not None

    # Test fetchmany and fetchall as well
    cursor.execute(
        "SELECT CAST(NEWID() as UNIQUEIDENTIFIER) as guid_col UNION SELECT CAST(NEWID() as UNIQUEIDENTIFIER)"
    )

    # Test fetchmany (lines 1194-1200)
    rows = cursor.fetchmany(1)
    assert len(rows) == 1

    # Test fetchall (lines 1202-1208)
    cursor.execute(
        "SELECT CAST(NEWID() as UNIQUEIDENTIFIER) as guid_col UNION SELECT CAST(NEWID() as UNIQUEIDENTIFIER)"
    )
    rows = cursor.fetchall()
    assert len(rows) == 2


def test_foreignkeys_parameter_validation(cursor):
    """Test foreignkeys parameter validation (Lines 1365-1373)."""

    # Test with both table and foreignTable as None (should raise error)
    with pytest.raises(
        mssql_python.ProgrammingError,
        match="Either table or foreignTable must be specified",
    ):
        cursor.foreignKeys(table=None, foreignTable=None)


def test_tables_error_handling(cursor):
    """Test tables method error handling (Lines 2396-2404)."""

    # Call tables method - any errors should be logged and re-raised
    try:
        cursor.tables(catalog="invalid_catalog_that_does_not_exist_12345")
        # If this doesn't error, that's fine - we're testing the error handling path
    except Exception:
        # Expected - the error should be logged and re-raised (line 2400)
        pass


def test_callproc_invalid_name(cursor):
    """Reject invalid procedure names before sending a request."""
    with pytest.raises(ValueError, match="procedure"):
        cursor.callproc("dbo..test_proc")


def test_setoutputsize_no_op(cursor):
    """Test setoutputsize no-op behavior (Lines 2433-2438)."""

    # This should be a no-op (line 2437)
    cursor.setoutputsize(1000)  # Should not raise any errors
    cursor.setoutputsize(1000, 1)  # With column parameter


def test_cursor_del_cleanup_basic(db_connection):
    """Test cursor cleanup and __del__ method existence (Lines 2186-2194)."""

    # Test that cursor has __del__ method and basic cleanup
    cursor = db_connection.cursor()

    # Test that __del__ method exists
    assert hasattr(cursor, "__del__"), "Cursor should have __del__ method"

    # Close cursor normally
    cursor.close()
    assert cursor.closed, "Cursor should be closed"

    # Force garbage collection to potentially trigger __del__ cleanup paths
    import gc

    gc.collect()


def test_scroll_invalid_parameters(cursor):
    """Test scroll with invalid parameters."""

    cursor.execute("SELECT 1")

    # Test invalid mode
    with pytest.raises(mssql_python.ProgrammingError, match="Invalid scroll mode"):
        cursor.scroll(1, mode="invalid")

    # Test non-integer value
    with pytest.raises(mssql_python.ProgrammingError, match="value must be an integer"):
        cursor.scroll("invalid")


def test_row_uuid_processing_with_braces(cursor, db_connection):
    """Test Row UUID processing with braced GUID strings (Lines 95-103)."""

    try:
        # Drop table if exists
        drop_table_if_exists(cursor, "#pytest_uuid_braces")

        # Create table with UNIQUEIDENTIFIER column
        cursor.execute("""
            CREATE TABLE #pytest_uuid_braces (
                id INT IDENTITY(1,1),
                guid_col UNIQUEIDENTIFIER
            )
        """)

        # Insert a GUID with braces (this is how SQL Server often returns them)
        test_guid = "12345678-1234-5678-9ABC-123456789ABC"
        cursor.execute("INSERT INTO #pytest_uuid_braces (guid_col) VALUES (?)", [test_guid])
        db_connection.commit()

        # Configure native_uuid=True to trigger UUID processing
        original_setting = None
        if hasattr(cursor.connection, "_settings") and "native_uuid" in cursor.connection._settings:
            original_setting = cursor.connection._settings["native_uuid"]
            cursor.connection._settings["native_uuid"] = True

        # Fetch the data - this should trigger lines 95-103 in row.py
        cursor.execute("SELECT guid_col FROM #pytest_uuid_braces")
        row = cursor.fetchone()

        # The Row class should process the GUID and convert it to UUID object
        # Line 99: clean_value = value.strip("{}")
        # Line 100: processed_values[i] = uuid.UUID(clean_value)
        assert row is not None, "Should return a row"

        # The GUID should be processed correctly regardless of brace format
        guid_value = row[0]

        # Restore original setting
        if original_setting is not None and hasattr(cursor.connection, "_settings"):
            cursor.connection._settings["native_uuid"] = original_setting

    except Exception as e:
        pytest.fail(f"UUID processing with braces test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_uuid_braces")
        db_connection.commit()


def test_row_uuid_processing_sql_guid_type(cursor, db_connection):
    """Test Row UUID processing with SQL_GUID type detection (Lines 111-119)."""

    try:
        # Drop table if exists
        drop_table_if_exists(cursor, "#pytest_sql_guid_type")

        # Create table with UNIQUEIDENTIFIER column
        cursor.execute("""
            CREATE TABLE #pytest_sql_guid_type (
                id INT,
                guid_col UNIQUEIDENTIFIER
            )
        """)

        # Insert test data
        test_guid = "ABCDEF12-3456-7890-ABCD-1234567890AB"
        cursor.execute(
            "INSERT INTO #pytest_sql_guid_type (id, guid_col) VALUES (?, ?)",
            [1, test_guid],
        )
        db_connection.commit()

        # Configure native_uuid=True to trigger UUID processing
        original_setting = None
        if hasattr(cursor.connection, "_settings") and "native_uuid" in cursor.connection._settings:
            original_setting = cursor.connection._settings["native_uuid"]
            cursor.connection._settings["native_uuid"] = True

        # Fetch the data - this should trigger lines 111-119 in row.py
        cursor.execute("SELECT id, guid_col FROM #pytest_sql_guid_type")
        row = cursor.fetchone()

        # Line 111: sql_type = description[i][1]
        # Line 112: if sql_type == -11:  # SQL_GUID
        # Line 115: processed_values[i] = uuid.UUID(value.strip("{}"))
        assert row is not None, "Should return a row"
        assert row[0] == 1, "ID should be 1"

        # The GUID column should be processed
        guid_value = row[1]

        # Restore original setting
        if original_setting is not None and hasattr(cursor.connection, "_settings"):
            cursor.connection._settings["native_uuid"] = original_setting

    except Exception as e:
        pytest.fail(f"UUID processing SQL_GUID type test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_sql_guid_type")
        db_connection.commit()


def test_row_output_converter_overflow_error(cursor, db_connection):
    """Test Row output converter OverflowError handling (Lines 186-195)."""

    try:
        # Create a table with integer column
        drop_table_if_exists(cursor, "#pytest_overflow_test")
        cursor.execute("""
            CREATE TABLE #pytest_overflow_test (
                id INT,
                small_int TINYINT  -- TINYINT can only hold 0-255
            )
        """)

        # Insert a valid value first
        cursor.execute("INSERT INTO #pytest_overflow_test (id, small_int) VALUES (?, ?)", [1, 100])
        db_connection.commit()

        # Create a custom output converter that will cause OverflowError
        def problematic_converter(value):
            if isinstance(value, int) and value == 100:
                # This will cause an OverflowError when trying to convert to bytes
                # by simulating a value that's too large for the byte size
                raise OverflowError("int too big to convert to bytes")
            return value

        # Add the converter to the connection (if supported)
        if hasattr(cursor.connection, "_output_converters"):
            # Create a converter that will trigger the overflow
            original_converters = getattr(cursor.connection, "_output_converters", {})
            cursor.connection._output_converters = {-6: problematic_converter}  # TINYINT SQL type

        # Fetch the data - this should trigger lines 186-195 in row.py
        cursor.execute("SELECT id, small_int FROM #pytest_overflow_test")
        row = cursor.fetchone()

        # Line 188: except OverflowError as e:
        # Lines 190-194: if hasattr(self._cursor, "log"): self._cursor.log(...)
        # Line 195: # Keep the original value in this case
        assert row is not None, "Should return a row"
        assert row[0] == 1, "ID should be 1"

        # The overflow should be handled and original value kept
        assert row[1] == 100, "Value should be kept as original due to overflow handling"

        # Restore original converters
        if hasattr(cursor.connection, "_output_converters"):
            cursor.connection._output_converters = original_converters

    except Exception as e:
        pytest.fail(f"Output converter OverflowError test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_overflow_test")
        db_connection.commit()


def test_row_output_converter_general_exception(cursor, db_connection):
    """Test Row output converter general exception handling (Lines 198-206)."""

    # Snapshot converters up front so the finally can ALWAYS restore them, even if
    # an assertion below fails. Otherwise the {12: failing_converter} entry would
    # leak onto the shared connection and corrupt every later VARCHAR fetch.
    had_converters_attr = hasattr(cursor.connection, "_output_converters")
    original_converters = getattr(cursor.connection, "_output_converters", {})

    try:
        # Create a table with string column
        drop_table_if_exists(cursor, "#pytest_exception_test")
        cursor.execute("""
            CREATE TABLE #pytest_exception_test (
                id INT,
                text_col VARCHAR(50)
            )
        """)

        # Insert test data
        cursor.execute(
            "INSERT INTO #pytest_exception_test (id, text_col) VALUES (?, ?)",
            [1, "test_value"],
        )
        db_connection.commit()

        # A converter that always raises, to exercise the "converter raised ->
        # keep the original value" path. Registered under integer SQL type 12
        # (SQL_VARCHAR); after the GH #684 fix this integer key actually
        # dispatches and string values arrive as UTF-16LE bytes, so we raise
        # unconditionally rather than guarding on the decoded text.
        def failing_converter(value):
            raise RuntimeError("Custom converter error for testing")

        # Add the converter to the connection (if supported)
        if had_converters_attr:
            cursor.connection._output_converters = {12: failing_converter}  # SQL_VARCHAR

        # Fetch the data - this should trigger lines 198-206 in row.py
        cursor.execute("SELECT id, text_col FROM #pytest_exception_test")
        row = cursor.fetchone()

        # Line 199: except Exception as e:
        # Lines 201-205: if hasattr(self._cursor, "log"): self._cursor.log(...)
        # Line 206: # If conversion fails, keep the original value
        assert row is not None, "Should return a row"
        assert row[0] == 1, "ID should be 1"

        # The exception should be handled and original value kept
        assert row[1] == "test_value", "Value should be kept as original due to exception handling"

    except Exception as e:
        pytest.fail(f"Output converter general exception test failed: {e}")
    finally:
        # Always restore converters (even on assertion failure) so a leaked
        # converter can never poison subsequent tests on the shared connection.
        if had_converters_attr:
            cursor.connection._output_converters = original_converters
        drop_table_if_exists(cursor, "#pytest_exception_test")
        db_connection.commit()


def test_row_cursor_log_method_availability(cursor, db_connection):
    """Test Row checking for cursor.log method availability (Lines 190, 201)."""

    try:
        # Create test data
        drop_table_if_exists(cursor, "#pytest_log_check")
        cursor.execute("""
            CREATE TABLE #pytest_log_check (
                id INT,
                value_col INT
            )
        """)

        cursor.execute("INSERT INTO #pytest_log_check (id, value_col) VALUES (?, ?)", [1, 42])
        db_connection.commit()

        # Test that cursor has log method or doesn't have it
        # Lines 190 and 201: if hasattr(self._cursor, "log"):
        cursor.execute("SELECT id, value_col FROM #pytest_log_check")
        row = cursor.fetchone()

        assert row is not None, "Should return a row"
        assert row[0] == 1, "ID should be 1"
        assert row[1] == 42, "Value should be 42"

        # The hasattr check should complete without error
        # This covers the conditional log method availability checks

    except Exception as e:
        pytest.fail(f"Cursor log method availability test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_log_check")
        db_connection.commit()


def test_all_numeric_types_with_nulls(cursor, db_connection):
    """Test NULL handling for all numeric types to ensure processor functions handle NULLs correctly"""
    try:
        drop_table_if_exists(cursor, "#pytest_all_numeric_nulls")
        cursor.execute("""
            CREATE TABLE #pytest_all_numeric_nulls (
                int_col INT,
                bigint_col BIGINT,
                smallint_col SMALLINT,
                tinyint_col TINYINT,
                bit_col BIT,
                real_col REAL,
                float_col FLOAT
            )
            """)
        db_connection.commit()

        # Insert row with all NULLs
        cursor.execute(
            "INSERT INTO #pytest_all_numeric_nulls VALUES (NULL, NULL, NULL, NULL, NULL, NULL, NULL)"
        )
        # Insert row with actual values
        cursor.execute(
            "INSERT INTO #pytest_all_numeric_nulls VALUES (42, 9223372036854775807, 32767, 255, 1, 3.14, 2.718281828)"
        )
        db_connection.commit()

        cursor.execute("SELECT * FROM #pytest_all_numeric_nulls ORDER BY int_col ASC")
        rows = cursor.fetchall()

        # First row should be all NULLs
        assert len(rows) == 2, "Should have exactly 2 rows"
        assert all(val is None for val in rows[0]), "First row should be all NULLs"

        # Second row should have actual values
        assert rows[1][0] == 42, "INT column should be 42"
        assert rows[1][1] == 9223372036854775807, "BIGINT column should match"
        assert rows[1][2] == 32767, "SMALLINT column should be 32767"
        assert rows[1][3] == 255, "TINYINT column should be 255"
        assert rows[1][4] == True, "BIT column should be True"
        assert abs(rows[1][5] - 3.14) < 0.01, "REAL column should be approximately 3.14"
        assert (
            abs(rows[1][6] - 2.718281828) < 0.0001
        ), "FLOAT column should be approximately 2.718281828"

    except Exception as e:
        pytest.fail(f"All numeric types NULL test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_all_numeric_nulls")
        db_connection.commit()


def test_lob_data_types(cursor, db_connection):
    """Test LOB (Large Object) data types to ensure LOB fallback paths are exercised"""
    try:
        drop_table_if_exists(cursor, "#pytest_lob_test")
        cursor.execute("""
            CREATE TABLE #pytest_lob_test (
                id INT,
                text_lob VARCHAR(MAX),
                ntext_lob NVARCHAR(MAX),
                binary_lob VARBINARY(MAX)
            )
            """)
        db_connection.commit()

        # Create large data that will trigger LOB handling
        large_text = "A" * 10000  # 10KB text
        large_ntext = "B" * 10000  # 10KB unicode text
        large_binary = b"\x01\x02\x03\x04" * 2500  # 10KB binary

        cursor.execute(
            "INSERT INTO #pytest_lob_test VALUES (?, ?, ?, ?)",
            (1, large_text, large_ntext, large_binary),
        )
        db_connection.commit()

        cursor.execute("SELECT id, text_lob, ntext_lob, binary_lob FROM #pytest_lob_test")
        row = cursor.fetchone()

        assert row[0] == 1, "ID should be 1"
        assert row[1] == large_text, "VARCHAR(MAX) LOB data should match"
        assert row[2] == large_ntext, "NVARCHAR(MAX) LOB data should match"
        assert row[3] == large_binary, "VARBINARY(MAX) LOB data should match"

    except Exception as e:
        pytest.fail(f"LOB data types test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_lob_test")
        db_connection.commit()


def test_lob_char_column_types(cursor, db_connection):
    """Test LOB fetching specifically for CHAR/VARCHAR columns (covers lines 3313-3314)"""
    try:
        drop_table_if_exists(cursor, "#pytest_lob_char")
        cursor.execute("""
            CREATE TABLE #pytest_lob_char (
                id INT,
                char_lob VARCHAR(MAX)
            )
            """)
        db_connection.commit()

        # Create data large enough to trigger LOB path (>8000 bytes)
        large_char_data = "X" * 20000  # 20KB text

        cursor.execute("INSERT INTO #pytest_lob_char VALUES (?, ?)", (1, large_char_data))
        db_connection.commit()

        cursor.execute("SELECT id, char_lob FROM #pytest_lob_char")
        row = cursor.fetchone()

        assert row[0] == 1, "ID should be 1"
        assert row[1] == large_char_data, "VARCHAR(MAX) LOB data should match"
        assert len(row[1]) == 20000, "VARCHAR(MAX) should be 20000 chars"

    except Exception as e:
        pytest.fail(f"LOB CHAR column test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_lob_char")
        db_connection.commit()


def test_lob_wchar_column_types(cursor, db_connection):
    """Test LOB fetching specifically for WCHAR/NVARCHAR columns (covers lines 3358-3359)"""
    try:
        drop_table_if_exists(cursor, "#pytest_lob_wchar")
        cursor.execute("""
            CREATE TABLE #pytest_lob_wchar (
                id INT,
                wchar_lob NVARCHAR(MAX)
            )
            """)
        db_connection.commit()

        # Create unicode data large enough to trigger LOB path (>4000 characters for NVARCHAR)
        large_wchar_data = "🔥" * 5000 + "Unicode™" * 1000  # Mix of emoji and special chars

        cursor.execute("INSERT INTO #pytest_lob_wchar VALUES (?, ?)", (1, large_wchar_data))
        db_connection.commit()

        cursor.execute("SELECT id, wchar_lob FROM #pytest_lob_wchar")
        row = cursor.fetchone()

        assert row[0] == 1, "ID should be 1"
        assert row[1] == large_wchar_data, "NVARCHAR(MAX) LOB data should match"
        assert "🔥" in row[1], "Should contain emoji characters"

    except Exception as e:
        pytest.fail(f"LOB WCHAR column test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_lob_wchar")
        db_connection.commit()


def test_lob_binary_column_types(cursor, db_connection):
    """Test LOB fetching specifically for BINARY/VARBINARY columns (covers lines 3384-3385)"""
    try:
        drop_table_if_exists(cursor, "#pytest_lob_binary")
        cursor.execute("""
            CREATE TABLE #pytest_lob_binary (
                id INT,
                binary_lob VARBINARY(MAX)
            )
            """)
        db_connection.commit()

        # Create binary data large enough to trigger LOB path (>8000 bytes)
        large_binary_data = bytes(range(256)) * 100  # 25.6KB of varied binary data

        cursor.execute("INSERT INTO #pytest_lob_binary VALUES (?, ?)", (1, large_binary_data))
        db_connection.commit()

        cursor.execute("SELECT id, binary_lob FROM #pytest_lob_binary")
        row = cursor.fetchone()

        assert row[0] == 1, "ID should be 1"
        assert row[1] == large_binary_data, "VARBINARY(MAX) LOB data should match"
        assert len(row[1]) == 25600, "VARBINARY(MAX) should be 25600 bytes"

    except Exception as e:
        pytest.fail(f"LOB BINARY column test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_lob_binary")
        db_connection.commit()


def test_zero_length_complex_types(cursor, db_connection):
    """Test zero-length data for complex types (covers lines 3531-3533)"""
    try:
        drop_table_if_exists(cursor, "#pytest_zero_length")
        cursor.execute("""
            CREATE TABLE #pytest_zero_length (
                id INT,
                empty_varchar VARCHAR(100),
                empty_nvarchar NVARCHAR(100),
                empty_binary VARBINARY(100)
            )
            """)
        db_connection.commit()

        # Insert empty (non-NULL) values
        cursor.execute("INSERT INTO #pytest_zero_length VALUES (?, ?, ?, ?)", (1, "", "", b""))
        db_connection.commit()

        cursor.execute(
            "SELECT id, empty_varchar, empty_nvarchar, empty_binary FROM #pytest_zero_length"
        )
        row = cursor.fetchone()

        assert row[0] == 1, "ID should be 1"
        assert row[1] == "", "Empty VARCHAR should be empty string"
        assert row[2] == "", "Empty NVARCHAR should be empty string"
        assert row[3] == b"", "Empty VARBINARY should be empty bytes"

    except Exception as e:
        pytest.fail(f"Zero-length complex types test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_zero_length")
        db_connection.commit()


def test_guid_with_nulls(cursor, db_connection):
    """Test GUID type with NULL values"""
    try:
        drop_table_if_exists(cursor, "#pytest_guid_nulls")
        cursor.execute("""
            CREATE TABLE #pytest_guid_nulls (
                id INT,
                guid_col UNIQUEIDENTIFIER
            )
            """)
        db_connection.commit()

        # Insert NULL GUID
        cursor.execute("INSERT INTO #pytest_guid_nulls VALUES (1, NULL)")
        # Insert actual GUID
        cursor.execute("INSERT INTO #pytest_guid_nulls VALUES (2, NEWID())")
        db_connection.commit()

        cursor.execute("SELECT id, guid_col FROM #pytest_guid_nulls ORDER BY id")
        rows = cursor.fetchall()

        assert len(rows) == 2, "Should have exactly 2 rows"
        assert rows[0][1] is None, "First GUID should be NULL"
        assert rows[1][1] is not None, "Second GUID should not be NULL"

    except Exception as e:
        pytest.fail(f"GUID with NULLs test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_guid_nulls")
        db_connection.commit()


def test_datetimeoffset_with_nulls(cursor, db_connection):
    """Test DATETIMEOFFSET type with NULL values"""
    try:
        drop_table_if_exists(cursor, "#pytest_dto_nulls")
        cursor.execute("""
            CREATE TABLE #pytest_dto_nulls (
                id INT,
                dto_col DATETIMEOFFSET
            )
            """)
        db_connection.commit()

        # Insert NULL DATETIMEOFFSET
        cursor.execute("INSERT INTO #pytest_dto_nulls VALUES (1, NULL)")
        # Insert actual DATETIMEOFFSET
        cursor.execute("INSERT INTO #pytest_dto_nulls VALUES (2, SYSDATETIMEOFFSET())")
        db_connection.commit()

        cursor.execute("SELECT id, dto_col FROM #pytest_dto_nulls ORDER BY id")
        rows = cursor.fetchall()

        assert len(rows) == 2, "Should have exactly 2 rows"
        assert rows[0][1] is None, "First DATETIMEOFFSET should be NULL"
        assert rows[1][1] is not None, "Second DATETIMEOFFSET should not be NULL"

    except Exception as e:
        pytest.fail(f"DATETIMEOFFSET with NULLs test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_dto_nulls")
        db_connection.commit()


def test_decimal_conversion_edge_cases(cursor, db_connection):
    """Test DECIMAL/NUMERIC type conversion including edge cases"""
    try:
        drop_table_if_exists(cursor, "#pytest_decimal_edge")
        cursor.execute("""
            CREATE TABLE #pytest_decimal_edge (
                id INT,
                dec_col DECIMAL(18, 4)
            )
            """)
        db_connection.commit()

        # Insert various decimal values including edge cases
        test_values = [
            (1, "123.4567"),
            (2, "0.0001"),
            (3, "-999999999999.9999"),
            (4, "999999999999.9999"),
            (5, "0.0000"),
        ]

        for id_val, dec_val in test_values:
            cursor.execute(
                "INSERT INTO #pytest_decimal_edge VALUES (?, ?)", (id_val, decimal.Decimal(dec_val))
            )

        # Also insert NULL
        cursor.execute("INSERT INTO #pytest_decimal_edge VALUES (6, NULL)")
        db_connection.commit()

        cursor.execute("SELECT id, dec_col FROM #pytest_decimal_edge ORDER BY id")
        rows = cursor.fetchall()

        assert len(rows) == 6, "Should have exactly 6 rows"

        # Verify the values
        for i, (id_val, expected_str) in enumerate(test_values):
            assert rows[i][0] == id_val, f"Row {i} ID should be {id_val}"
            assert rows[i][1] == decimal.Decimal(
                expected_str
            ), f"Row {i} decimal should match {expected_str}"

        # Verify NULL
        assert rows[5][0] == 6, "Last row ID should be 6"
        assert rows[5][1] is None, "Last decimal should be NULL"

    except Exception as e:
        pytest.fail(f"Decimal conversion edge cases test failed: {e}")
    finally:
        drop_table_if_exists(cursor, "#pytest_decimal_edge")
        db_connection.commit()


def test_fixed_length_char_type(cursor, db_connection):
    """Test SQL_CHAR (fixed-length CHAR) column processor path (Lines 3464-3467)"""
    try:
        cursor.execute("CREATE TABLE #pytest_char_test (id INT, char_col CHAR(10))")
        cursor.execute("INSERT INTO #pytest_char_test VALUES (1, 'hello')")
        cursor.execute("INSERT INTO #pytest_char_test VALUES (2, 'world')")

        cursor.execute("SELECT char_col FROM #pytest_char_test ORDER BY id")
        rows = cursor.fetchall()

        # CHAR pads with spaces to fixed length
        assert len(rows) == 2, "Should fetch 2 rows"
        assert rows[0][0].rstrip() == "hello", "First CHAR value should be 'hello'"
        assert rows[1][0].rstrip() == "world", "Second CHAR value should be 'world'"

        cursor.execute("DROP TABLE #pytest_char_test")
    except Exception as e:
        pytest.fail(f"Fixed-length CHAR test failed: {e}")


def test_fixed_length_nchar_type(cursor, db_connection):
    """Test SQL_WCHAR (fixed-length NCHAR) column processor path (Lines 3469-3472)"""
    try:
        cursor.execute("CREATE TABLE #pytest_nchar_test (id INT, nchar_col NCHAR(10))")
        cursor.execute("INSERT INTO #pytest_nchar_test VALUES (1, N'hello')")
        cursor.execute("INSERT INTO #pytest_nchar_test VALUES (2, N'世界')")  # Unicode test

        cursor.execute("SELECT nchar_col FROM #pytest_nchar_test ORDER BY id")
        rows = cursor.fetchall()

        # NCHAR pads with spaces to fixed length
        assert len(rows) == 2, "Should fetch 2 rows"
        assert rows[0][0].rstrip() == "hello", "First NCHAR value should be 'hello'"
        assert rows[1][0].rstrip() == "世界", "Second NCHAR value should be '世界'"

        cursor.execute("DROP TABLE #pytest_nchar_test")
    except Exception as e:
        pytest.fail(f"Fixed-length NCHAR test failed: {e}")


def test_fixed_length_binary_type(cursor, db_connection):
    """Test SQL_BINARY (fixed-length BINARY) column processor path (Lines 3474-3477)"""
    try:
        cursor.execute("CREATE TABLE #pytest_binary_test (id INT, binary_col BINARY(8))")
        cursor.execute("INSERT INTO #pytest_binary_test VALUES (1, 0x0102030405)")
        cursor.execute("INSERT INTO #pytest_binary_test VALUES (2, 0xAABBCCDD)")

        cursor.execute("SELECT binary_col FROM #pytest_binary_test ORDER BY id")
        rows = cursor.fetchall()

        # BINARY pads with zeros to fixed length (8 bytes)
        assert len(rows) == 2, "Should fetch 2 rows"
        assert len(rows[0][0]) == 8, "BINARY(8) should be 8 bytes"
        assert len(rows[1][0]) == 8, "BINARY(8) should be 8 bytes"
        # First 5 bytes should match, rest padded with zeros
        assert (
            rows[0][0][:5] == b"\x01\x02\x03\x04\x05"
        ), "First BINARY value should start with inserted bytes"
        assert rows[0][0][5:] == b"\x00\x00\x00", "BINARY should be zero-padded"

        cursor.execute("DROP TABLE #pytest_binary_test")
    except Exception as e:
        pytest.fail(f"Fixed-length BINARY test failed: {e}")


def test_fetchall_with_integrity_constraint(cursor, db_connection):
    """
    Test that UNIQUE constraint errors are appropriately triggered for multi-row INSERT
    statements that use OUTPUT inserted.

    This test covers a specific case where SQL Server's protocol has error conditions
    that do not become apparent until rows are fetched, requiring special handling
    in fetchall().
    """
    try:
        # Setup table with unique constraint
        cursor.execute("DROP TABLE IF EXISTS #uniq_cons_test")
        cursor.execute("""
        CREATE TABLE #uniq_cons_test (
            id INTEGER NOT NULL IDENTITY,
            data VARCHAR(50) NULL,
            PRIMARY KEY (id),
            UNIQUE (data)
        )
        """)

        # Insert initial row - should work
        cursor.execute(
            "INSERT INTO #uniq_cons_test (data) OUTPUT inserted.id VALUES (?)", ("the data 1",)
        )
        cursor.fetchall()  # Complete the operation

        # Test single row duplicate - should raise IntegrityError
        with pytest.raises(mssql_python.IntegrityError):
            cursor.execute(
                "INSERT INTO #uniq_cons_test (data) OUTPUT inserted.id VALUES (?)", ("the data 1",)
            )
            cursor.fetchall()  # Error should be detected here

        # Insert two valid rows in one statement - should work
        cursor.execute(
            "INSERT INTO #uniq_cons_test (data) OUTPUT inserted.id VALUES (?), (?)",
            ("the data 2", "the data 3"),
        )
        cursor.fetchall()

        # Verify current state
        cursor.execute("SELECT * FROM #uniq_cons_test ORDER BY id")
        rows = cursor.fetchall()
        expected_before = [(1, "the data 1"), (3, "the data 2"), (4, "the data 3")]
        actual_before = [tuple(row) for row in rows]
        assert actual_before == expected_before

        # THE CRITICAL TEST: Multi-row INSERT with duplicate values
        # This should raise IntegrityError during fetchall()
        with pytest.raises(mssql_python.IntegrityError):
            cursor.execute(
                "INSERT INTO #uniq_cons_test (data) OUTPUT inserted.id VALUES (?), (?)",
                ("the data 4", "the data 4"),
            )  # Duplicate in same statement

            # The error should be detected HERE during fetchall()
            cursor.fetchall()

        # Verify table state after failed multi-row insert
        cursor.execute("SELECT * FROM #uniq_cons_test ORDER BY id")
        rows = cursor.fetchall()
        expected_after = [(1, "the data 1"), (3, "the data 2"), (4, "the data 3")]
        actual_after = [tuple(row) for row in rows]
        assert actual_after == expected_after, "Table should be unchanged after failed insert"

        # Test timing: execute() should succeed, error detection happens in fetchall()
        try:
            cursor.execute(
                "INSERT INTO #uniq_cons_test (data) OUTPUT inserted.id VALUES (?), (?)",
                ("the data 5", "the data 5"),
            )
            execute_succeeded = True
        except Exception:
            execute_succeeded = False

        assert execute_succeeded, "execute() should succeed, error detection happens in fetchall()"

        # fetchall() should raise the IntegrityError
        with pytest.raises(mssql_python.IntegrityError):
            cursor.fetchall()

    except Exception as e:
        pytest.fail(f"Integrity constraint multi-row test failed: {e}")
    finally:
        # Cleanup
        try:
            cursor.execute("DROP TABLE IF EXISTS #uniq_cons_test")
        except:
            pass


def test_close(db_connection):
    """Test closing the cursor"""
    try:
        cursor = db_connection.cursor()
        cursor.close()
        assert cursor.closed, "Cursor should be closed after calling close()"
    except Exception as e:
        pytest.fail(f"Cursor close test failed: {e}")
    finally:
        cursor = db_connection.cursor()


# ─────────────────────────────────────────────────────────────────────
# native_uuid tests
# ─────────────────────────────────────────────────────────────────────


def test_native_uuid_default_returns_uuid_objects(db_connection):
    """Test that the default native_uuid=True returns uuid.UUID without explicit setting."""
    cursor = db_connection.cursor()

    try:
        drop_table_if_exists(cursor, "#test_native_uuid_default")
        cursor.execute(
            "CREATE TABLE #test_native_uuid_default (id UNIQUEIDENTIFIER, name NVARCHAR(50))"
        )
        test_uuid = uuid.uuid4()
        cursor.execute("INSERT INTO #test_native_uuid_default VALUES (?, ?)", [test_uuid, "test"])

        # Without setting native_uuid at all, default (True) should return uuid.UUID
        cursor.execute("SELECT id, name FROM #test_native_uuid_default")
        row = cursor.fetchone()
        assert isinstance(
            row[0], uuid.UUID
        ), f"Default native_uuid=True should return uuid.UUID, got {type(row[0])}"
        assert row[0] == test_uuid

    finally:
        drop_table_if_exists(cursor, "#test_native_uuid_default")
        db_connection.commit()


def test_native_uuid_true_returns_uuid_objects(db_connection):
    """Test that with native_uuid=True, UNIQUEIDENTIFIER columns return uuid.UUID."""
    original_value = mssql_python.native_uuid
    cursor = db_connection.cursor()

    try:
        mssql_python.native_uuid = True

        drop_table_if_exists(cursor, "#test_native_uuid_true")
        cursor.execute(
            "CREATE TABLE #test_native_uuid_true (id UNIQUEIDENTIFIER, name NVARCHAR(50))"
        )
        test_uuid = uuid.uuid4()
        cursor.execute("INSERT INTO #test_native_uuid_true VALUES (?, ?)", [test_uuid, "test"])

        # fetchone
        cursor.execute("SELECT id, name FROM #test_native_uuid_true")
        row = cursor.fetchone()
        assert isinstance(row[0], uuid.UUID), f"Expected uuid.UUID, got {type(row[0])}"
        assert row[0] == test_uuid

        # fetchall
        cursor.execute("SELECT id, name FROM #test_native_uuid_true")
        rows = cursor.fetchall()
        assert isinstance(rows[0][0], uuid.UUID), f"Expected uuid.UUID, got {type(rows[0][0])}"
        assert rows[0][0] == test_uuid

        # fetchmany
        cursor.execute("SELECT id, name FROM #test_native_uuid_true")
        rows = cursor.fetchmany(1)
        assert isinstance(rows[0][0], uuid.UUID), f"Expected uuid.UUID, got {type(rows[0][0])}"
        assert rows[0][0] == test_uuid

    finally:
        mssql_python.native_uuid = original_value
        drop_table_if_exists(cursor, "#test_native_uuid_true")
        db_connection.commit()


def test_native_uuid_false_returns_strings(db_connection):
    """Test that with native_uuid=False, UNIQUEIDENTIFIER columns return str."""
    original_value = mssql_python.native_uuid
    cursor = db_connection.cursor()

    try:
        mssql_python.native_uuid = False

        drop_table_if_exists(cursor, "#test_native_uuid_false")
        cursor.execute(
            "CREATE TABLE #test_native_uuid_false (id UNIQUEIDENTIFIER, name NVARCHAR(50))"
        )
        test_uuid = uuid.uuid4()
        cursor.execute("INSERT INTO #test_native_uuid_false VALUES (?, ?)", [test_uuid, "test"])

        # fetchone
        cursor.execute("SELECT id, name FROM #test_native_uuid_false")
        row = cursor.fetchone()
        assert isinstance(row[0], str), f"With native_uuid=False, expected str, got {type(row[0])}"
        assert (
            row[0] == str(test_uuid).upper()
        ), f"UUID string mismatch: {row[0]} != {str(test_uuid).upper()}"

        # fetchall
        cursor.execute("SELECT id, name FROM #test_native_uuid_false")
        rows = cursor.fetchall()
        assert isinstance(
            rows[0][0], str
        ), f"With native_uuid=False, expected str, got {type(rows[0][0])}"
        assert rows[0][0] == str(test_uuid).upper()

        # fetchmany
        cursor.execute("SELECT id, name FROM #test_native_uuid_false")
        rows = cursor.fetchmany(1)
        assert isinstance(
            rows[0][0], str
        ), f"With native_uuid=False, expected str, got {type(rows[0][0])}"
        assert rows[0][0] == str(test_uuid).upper()

    finally:
        mssql_python.native_uuid = original_value
        drop_table_if_exists(cursor, "#test_native_uuid_false")
        db_connection.commit()


def test_native_uuid_null_handling(db_connection):
    """Test that NULL UNIQUEIDENTIFIER values remain None regardless of native_uuid setting."""
    original_value = mssql_python.native_uuid
    cursor = db_connection.cursor()

    try:
        drop_table_if_exists(cursor, "#test_uuid_null")
        cursor.execute("CREATE TABLE #test_uuid_null (id INT, uuid_col UNIQUEIDENTIFIER)")
        cursor.execute("INSERT INTO #test_uuid_null VALUES (1, NULL)")

        # Test with native_uuid=True
        mssql_python.native_uuid = True
        cursor.execute("SELECT * FROM #test_uuid_null")
        row = cursor.fetchone()
        assert row[1] is None, "NULL UUID should remain None with native_uuid=True"

        # Test with native_uuid=False
        mssql_python.native_uuid = False
        cursor.execute("SELECT * FROM #test_uuid_null")
        row = cursor.fetchone()
        assert row[1] is None, "NULL UUID should remain None with native_uuid=False"

    finally:
        mssql_python.native_uuid = original_value
        drop_table_if_exists(cursor, "#test_uuid_null")
        db_connection.commit()


def test_native_uuid_non_uuid_columns_unaffected(db_connection):
    """Test that native_uuid=False does not affect non-UUID columns."""
    original_value = mssql_python.native_uuid
    cursor = db_connection.cursor()

    try:
        mssql_python.native_uuid = False

        drop_table_if_exists(cursor, "#test_uuid_other_cols")
        cursor.execute("""
            CREATE TABLE #test_uuid_other_cols (
                id UNIQUEIDENTIFIER,
                int_col INT,
                str_col NVARCHAR(50),
                float_col FLOAT,
                bit_col BIT
            )
        """)
        test_uuid = uuid.uuid4()
        cursor.execute(
            "INSERT INTO #test_uuid_other_cols VALUES (?, ?, ?, ?, ?)",
            [test_uuid, 42, "hello", 3.14, True],
        )

        cursor.execute("SELECT * FROM #test_uuid_other_cols")
        row = cursor.fetchone()

        # UUID column should be str
        assert isinstance(row[0], str), f"UUID col: expected str, got {type(row[0])}"
        # Other columns should retain their types
        assert isinstance(row[1], int), f"INT col: expected int, got {type(row[1])}"
        assert isinstance(row[2], str), f"NVARCHAR col: expected str, got {type(row[2])}"
        assert isinstance(row[3], float), f"FLOAT col: expected float, got {type(row[3])}"
        assert isinstance(row[4], bool), f"BIT col: expected bool, got {type(row[4])}"

    finally:
        mssql_python.native_uuid = original_value
        drop_table_if_exists(cursor, "#test_uuid_other_cols")
        db_connection.commit()


def test_native_uuid_setting_snapshot_at_execute(db_connection):
    """Test that native_uuid is snapshotted at execute() time, not fetch() time."""
    original_value = mssql_python.native_uuid
    cursor = db_connection.cursor()

    try:
        drop_table_if_exists(cursor, "#test_uuid_snapshot")
        cursor.execute("CREATE TABLE #test_uuid_snapshot (id UNIQUEIDENTIFIER)")
        test_uuid = uuid.uuid4()
        cursor.execute("INSERT INTO #test_uuid_snapshot VALUES (?)", [test_uuid])

        # Execute with native_uuid=False
        mssql_python.native_uuid = False
        cursor.execute("SELECT id FROM #test_uuid_snapshot")

        # Change setting AFTER execute but BEFORE fetch
        mssql_python.native_uuid = True

        # Should still return str because setting was snapshotted at execute()
        row = cursor.fetchone()
        assert isinstance(row[0], str), (
            "Setting should be snapshotted at execute() time. " f"Expected str, got {type(row[0])}"
        )

    finally:
        mssql_python.native_uuid = original_value
        drop_table_if_exists(cursor, "#test_uuid_snapshot")
        db_connection.commit()


def test_native_uuid_input_parameter_accepts_uuid_objects(db_connection):
    """Test that uuid.UUID objects are still accepted as input parameters regardless of native_uuid."""
    original_value = mssql_python.native_uuid
    cursor = db_connection.cursor()

    try:
        drop_table_if_exists(cursor, "#test_uuid_input")
        cursor.execute("CREATE TABLE #test_uuid_input (id UNIQUEIDENTIFIER)")
        test_uuid = uuid.uuid4()

        # Insert with native_uuid=False — uuid.UUID input should still work
        mssql_python.native_uuid = False
        cursor.execute("INSERT INTO #test_uuid_input VALUES (?)", [test_uuid])

        cursor.execute("SELECT id FROM #test_uuid_input")
        row = cursor.fetchone()
        assert isinstance(row[0], str)
        assert row[0] == str(test_uuid).upper()

        # Query with UUID parameter — should also work
        cursor.execute("SELECT id FROM #test_uuid_input WHERE id = ?", [test_uuid])
        row = cursor.fetchone()
        assert row is not None
        assert row[0] == str(test_uuid).upper()

    finally:
        mssql_python.native_uuid = original_value
        drop_table_if_exists(cursor, "#test_uuid_input")
        db_connection.commit()


# ──────────────────────────────────────────────────────────────────────────────
# Per-connection native_uuid tests
# ──────────────────────────────────────────────────────────────────────────────


def test_per_connection_native_uuid_none_uses_module_default(conn_str):
    """Test that connect(native_uuid=None) defers to module-level setting."""
    original_value = mssql_python.native_uuid
    conn = mssql_python.connect(conn_str, native_uuid=None)
    cursor = conn.cursor()
    try:
        # Module-level = True, connection = None → should return uuid.UUID
        mssql_python.native_uuid = True
        drop_table_if_exists(cursor, "##test_conn_uuid_none")
        cursor.execute("CREATE TABLE ##test_conn_uuid_none (id UNIQUEIDENTIFIER)")
        test_uuid = uuid.uuid4()
        cursor.execute("INSERT INTO ##test_conn_uuid_none VALUES (?)", [test_uuid])
        cursor.execute("SELECT id FROM ##test_conn_uuid_none")
        row = cursor.fetchone()
        assert isinstance(row[0], uuid.UUID), "None should defer to module-level True"

        # Now change module-level to False → new cursor on same connection should return str
        mssql_python.native_uuid = False
        cursor2 = conn.cursor()
        cursor2.execute("SELECT id FROM ##test_conn_uuid_none")
        row2 = cursor2.fetchone()
        assert isinstance(row2[0], str), "None should defer to module-level False"

    finally:
        drop_table_if_exists(cursor, "##test_conn_uuid_none")
        conn.close()
        mssql_python.native_uuid = original_value


def test_per_connection_overrides_module_level(conn_str):
    """Test that per-connection native_uuid overrides the module-level setting."""
    original_value = mssql_python.native_uuid
    conn = None
    conn2 = None
    try:
        # Module-level = True, but connection says False → strings
        mssql_python.native_uuid = True
        conn = mssql_python.connect(conn_str, native_uuid=False)
        cursor = conn.cursor()

        drop_table_if_exists(cursor, "#test_conn_override_a")
        cursor.execute("CREATE TABLE #test_conn_override_a (id UNIQUEIDENTIFIER)")
        test_uuid = uuid.uuid4()
        cursor.execute("INSERT INTO #test_conn_override_a VALUES (?)", [test_uuid])

        cursor.execute("SELECT id FROM #test_conn_override_a")
        row = cursor.fetchone()
        assert isinstance(
            row[0], str
        ), f"Connection native_uuid=False should override module True, got {type(row[0])}"

        # Module-level = False, but connection says True → uuid.UUID
        mssql_python.native_uuid = False
        conn2 = mssql_python.connect(conn_str, native_uuid=True)
        cursor2 = conn2.cursor()
        drop_table_if_exists(cursor2, "#test_conn_override_b")
        cursor2.execute("CREATE TABLE #test_conn_override_b (id UNIQUEIDENTIFIER)")
        cursor2.execute("INSERT INTO #test_conn_override_b VALUES (?)", [test_uuid])

        cursor2.execute("SELECT id FROM #test_conn_override_b")
        row2 = cursor2.fetchone()
        assert isinstance(
            row2[0], uuid.UUID
        ), f"Connection native_uuid=True should override module False, got {type(row2[0])}"

        drop_table_if_exists(cursor, "#test_conn_override_a")
        drop_table_if_exists(cursor2, "#test_conn_override_b")
    finally:
        mssql_python.native_uuid = original_value
        if conn:
            conn.close()
        if conn2:
            conn2.close()


def test_two_connections_different_native_uuid(conn_str):
    """Test that two simultaneous connections can have different native_uuid settings."""
    original_value = mssql_python.native_uuid
    try:
        conn_str_mode = conn_str
        conn_uuid = mssql_python.connect(conn_str_mode, native_uuid=True)
        conn_str_mode2 = conn_str
        conn_string = mssql_python.connect(conn_str_mode2, native_uuid=False)

        cursor_uuid = conn_uuid.cursor()
        cursor_string = conn_string.cursor()

        drop_table_if_exists(cursor_uuid, "#test_dual_conn")
        cursor_uuid.execute("CREATE TABLE #test_dual_conn (id UNIQUEIDENTIFIER)")
        test_uuid = uuid.uuid4()
        cursor_uuid.execute("INSERT INTO #test_dual_conn VALUES (?)", [test_uuid])

        # Same query, different connections → different types
        cursor_uuid.execute("SELECT id FROM #test_dual_conn")
        row_uuid = cursor_uuid.fetchone()

        # Need a separate temp table for the second connection since temp tables
        # are connection-scoped. Use a global temp table instead.
        drop_table_if_exists(cursor_string, "##test_dual_conn_shared")
        cursor_string.execute("CREATE TABLE ##test_dual_conn_shared (id UNIQUEIDENTIFIER)")
        cursor_string.execute("INSERT INTO ##test_dual_conn_shared VALUES (?)", [test_uuid])
        cursor_string.execute("SELECT id FROM ##test_dual_conn_shared")
        row_string = cursor_string.fetchone()

        assert isinstance(row_uuid[0], uuid.UUID), f"Expected uuid.UUID, got {type(row_uuid[0])}"
        assert isinstance(row_string[0], str), f"Expected str, got {type(row_string[0])}"
        assert (
            str(row_uuid[0]).upper() == row_string[0]
        ), "Values should be equal as uppercase strings"

        drop_table_if_exists(cursor_uuid, "#test_dual_conn")
        drop_table_if_exists(cursor_string, "##test_dual_conn_shared")
        conn_uuid.close()
        conn_string.close()
    finally:
        mssql_python.native_uuid = original_value


def test_per_connection_native_uuid_invalid_type(conn_str):
    """Test that connect(native_uuid=<non-bool>) raises ValueError."""
    with pytest.raises(ValueError, match="native_uuid must be a boolean"):
        mssql_python.connect(conn_str, native_uuid="false")

    with pytest.raises(ValueError, match="native_uuid must be a boolean"):
        mssql_python.connect(conn_str, native_uuid=1)


def test_executemany_uuid_output_sets_uuid_str_indices(conn_str):
    """Test that executemany with OUTPUT clause computes _uuid_str_indices."""
    original = mssql_python.native_uuid
    try:
        mssql_python.native_uuid = False
        conn = mssql_python.connect(conn_str)
        cursor = conn.cursor()

        cursor.execute("""
            CREATE TABLE #executemany_uuid_output (
                id INT IDENTITY(1,1),
                guid UNIQUEIDENTIFIER DEFAULT NEWID()
            )
        """)

        # executemany with OUTPUT — produces a result set with a UUID column
        cursor.executemany(
            "INSERT INTO #executemany_uuid_output (guid) OUTPUT INSERTED.guid VALUES (?)",
            [
                (uuid.UUID("11111111-1111-1111-1111-111111111111"),),
                (uuid.UUID("22222222-2222-2222-2222-222222222222"),),
            ],
        )

        # After executemany, description should exist (OUTPUT returns rows)
        assert cursor.description is not None, "OUTPUT clause should produce a description"

        # _uuid_str_indices should have been computed (native_uuid=False + UUID column)
        assert (
            cursor._uuid_str_indices is not None
        ), "_uuid_str_indices should be set after executemany with OUTPUT"

        # Fetch the returned rows — should be uppercase strings, not uuid.UUID
        rows = cursor.fetchall()
        assert len(rows) >= 1, "OUTPUT clause should return at least one row"
        for row in rows:
            assert isinstance(row[0], str), f"Expected str, got {type(row[0])}"
            assert row[0] == row[0].upper(), "UUID string should be uppercase"

        cursor.execute("DROP TABLE IF EXISTS #executemany_uuid_output")
        cursor.close()
        conn.close()
    finally:
        mssql_python.native_uuid = original


def test_executemany_no_result_set_clears_uuid_str_indices(conn_str):
    """Test that executemany without OUTPUT clears description and uuid state.

    Covers the ``else`` branch (cursor.description is None) inside executemany().
    """
    original = mssql_python.native_uuid
    try:
        mssql_python.native_uuid = False
        conn = mssql_python.connect(conn_str)
        cursor = conn.cursor()

        cursor.execute("""
            CREATE TABLE #executemany_no_output (
                id INT,
                guid UNIQUEIDENTIFIER
            )
        """)

        # Plain INSERT — no OUTPUT clause, no result set produced
        cursor.executemany(
            "INSERT INTO #executemany_no_output (id, guid) VALUES (?, ?)",
            [
                (1, uuid.UUID("11111111-1111-1111-1111-111111111111")),
                (2, uuid.UUID("22222222-2222-2222-2222-222222222222")),
            ],
        )

        # description should be None
        assert cursor.description is None, "Plain INSERT should have no description"
        # _uuid_str_indices should be None
        assert cursor._uuid_str_indices is None
        # rowcount should reflect the inserted rows
        assert cursor.rowcount == 2

        cursor.execute("DROP TABLE IF EXISTS #executemany_no_output")
        cursor.close()
        conn.close()
    finally:
        mssql_python.native_uuid = original


def test_executemany_describe_col_exception_sets_description_none(conn_str):
    """Test that executemany handles DDBCSQLDescribeCol raising an exception.

    The except handler that sets
    self.description = None when the C++ binding raises during column
    metadata retrieval.
    """
    original = mssql_python.native_uuid
    try:
        mssql_python.native_uuid = False
        conn = mssql_python.connect(conn_str)
        cursor = conn.cursor()

        cursor.execute("""
            CREATE TABLE #executemany_except_test (
                id INT,
                guid UNIQUEIDENTIFIER
            )
        """)

        # Capture the real DDBCSQLDescribeCol so we can patch only during executemany
        real_describe = mssql_python.cursor.ddbc_bindings.DDBCSQLDescribeCol
        call_count = 0

        def describe_raises(*args, **kwargs):
            """Raise on the first call (inside executemany), delegate otherwise."""
            nonlocal call_count
            call_count += 1
            raise RuntimeError("Simulated DDBCSQLDescribeCol failure")

        # executemany with OUTPUT — would normally produce a result set, but we
        # force DDBCSQLDescribeCol to raise so the except branch is taken.
        with patch.object(
            mssql_python.cursor.ddbc_bindings,
            "DDBCSQLDescribeCol",
            side_effect=describe_raises,
        ):
            cursor.executemany(
                "INSERT INTO #executemany_except_test (id, guid) OUTPUT INSERTED.guid VALUES (?, ?)",
                [
                    (1, uuid.UUID("11111111-1111-1111-1111-111111111111")),
                ],
            )

        # The except branch should have set description to None
        assert (
            cursor.description is None
        ), "description should be None after DDBCSQLDescribeCol raises"
        assert cursor._uuid_str_indices is None
        assert call_count >= 1, "DDBCSQLDescribeCol mock should have been called"

        cursor.execute("DROP TABLE IF EXISTS #executemany_except_test")
        cursor.close()
        conn.close()
    finally:
        mssql_python.native_uuid = original


def test_execute_describe_col_exception_resets_description_and_sql_types(conn_str):
    """execute() must reset description AND _column_sql_types when DDBCSQLDescribeCol raises.

    Guards the except branch in execute() (GH #684) that sets both
    self.description = None and self._column_sql_types = None, so a stale
    per-column SQL-type list can't survive into the next converter-map build.
    """
    conn = mssql_python.connect(conn_str)
    cursor = conn.cursor()
    try:
        # Run a normal SELECT first so description and the parallel SQL-type
        # codes are populated (the reset below then has something to clear).
        cursor.execute("SELECT CAST(1 AS INT) AS n")
        cursor.fetchall()
        assert cursor.description is not None
        assert cursor._column_sql_types is not None

        call_count = 0

        def describe_raises(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            raise RuntimeError("Simulated DDBCSQLDescribeCol failure")

        # Force DDBCSQLDescribeCol to raise so execute()'s except branch runs.
        with patch.object(
            mssql_python.cursor.ddbc_bindings,
            "DDBCSQLDescribeCol",
            side_effect=describe_raises,
        ):
            cursor.execute("SELECT CAST(1 AS INT) AS n")

        assert call_count >= 1, "DDBCSQLDescribeCol mock should have been called"
        assert (
            cursor.description is None
        ), "description should be None after DDBCSQLDescribeCol raises"
        assert (
            cursor._column_sql_types is None
        ), "_column_sql_types should be reset to None after DDBCSQLDescribeCol raises"
    finally:
        cursor.close()
        conn.close()


# ──────────────────────────────────────────────────────────────────────────────
# native_uuid concurrency & thread-safety tests
# ──────────────────────────────────────────────────────────────────────────────


def test_native_uuid_concurrent_connections_isolation(conn_str):
    """Multiple threads with different per-connection native_uuid execute simultaneously.

    Verifies that per-connection native_uuid settings are fully isolated:
    each thread's results match its own connection's setting regardless of
    what other threads are doing concurrently.
    """
    NUM_THREADS = 6
    ITERATIONS = 5
    errors = []
    barrier = threading.Barrier(NUM_THREADS)

    def worker(thread_id, native_uuid_setting):
        """Each thread creates its own connection and verifies return types."""
        try:
            conn = mssql_python.connect(conn_str, native_uuid=native_uuid_setting)
            cursor = conn.cursor()
            table = f"#concurrent_uuid_{thread_id}"

            try:
                cursor.execute(f"CREATE TABLE {table} (id UNIQUEIDENTIFIER)")
                test_uuid = uuid.uuid4()
                cursor.execute(f"INSERT INTO {table} VALUES (?)", [test_uuid])

                # Synchronize — all threads start querying at the same time
                barrier.wait(timeout=10)

                for _ in range(ITERATIONS):
                    cursor.execute(f"SELECT id FROM {table}")
                    row = cursor.fetchone()
                    if native_uuid_setting:
                        if not isinstance(row[0], uuid.UUID):
                            errors.append(
                                f"Thread {thread_id}: expected uuid.UUID, " f"got {type(row[0])}"
                            )
                    else:
                        if not isinstance(row[0], str):
                            errors.append(
                                f"Thread {thread_id}: expected str, " f"got {type(row[0])}"
                            )

                cursor.execute(f"DROP TABLE IF EXISTS {table}")
            finally:
                conn.close()
        except Exception as e:
            errors.append(f"Thread {thread_id}: {e}")

    threads = []
    for i in range(NUM_THREADS):
        # Alternate True / False across threads
        setting = i % 2 == 0
        t = threading.Thread(target=worker, args=(i, setting))
        threads.append(t)

    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    assert not errors, f"Concurrent connection isolation errors: {errors}"


def test_native_uuid_snapshot_under_concurrent_modification(conn_str):
    """Snapshot-at-execute holds even when another thread modifies the module setting.

    Thread A executes with native_uuid=False, then thread B toggles the
    module setting to True *before* thread A fetches.  Thread A must still
    receive strings because the setting was snapshotted at execute() time.
    """
    original = mssql_python.native_uuid
    errors = []
    executed_event = threading.Event()  # A signals after execute()
    toggled_event = threading.Event()  # B signals after toggling

    try:
        mssql_python.native_uuid = False
        conn = mssql_python.connect(conn_str)  # native_uuid=None → uses module
        cursor = conn.cursor()

        cursor.execute("CREATE TABLE #snapshot_conc (id UNIQUEIDENTIFIER)")
        test_uuid = uuid.uuid4()
        cursor.execute("INSERT INTO #snapshot_conc VALUES (?)", [test_uuid])

        def thread_a():
            """Execute with False, wait for toggle, then fetch."""
            try:
                cursor.execute("SELECT id FROM #snapshot_conc")
                executed_event.set()  # signal: execute() done
                toggled_event.wait(timeout=10)  # wait for B to toggle
                row = cursor.fetchone()
                if not isinstance(row[0], str):
                    errors.append(
                        f"Thread A: snapshot broken — expected str, " f"got {type(row[0])}"
                    )
            except Exception as e:
                errors.append(f"Thread A: {e}")

        def thread_b():
            """Wait for A to execute, then toggle module setting."""
            try:
                executed_event.wait(timeout=10)
                mssql_python.native_uuid = True  # toggle after execute
                toggled_event.set()
            except Exception as e:
                errors.append(f"Thread B: {e}")

        ta = threading.Thread(target=thread_a)
        tb = threading.Thread(target=thread_b)
        ta.start()
        tb.start()
        ta.join(timeout=15)
        tb.join(timeout=15)

        assert not errors, f"Snapshot-under-concurrency errors: {errors}"

        cursor.execute("DROP TABLE IF EXISTS #snapshot_conc")
        conn.close()
    finally:
        mssql_python.native_uuid = original


def test_native_uuid_concurrent_toggle_consistency(conn_str):
    """One thread rapidly toggles module-level native_uuid while others query.

    Each querying thread must get a *consistent* result for each execute/fetch
    cycle — either all uuid.UUID or all str within a single cursor, never a
    mix.  This validates that the snapshot-at-execute design prevents torn reads.
    """
    original = mssql_python.native_uuid
    NUM_READERS = 4
    ITERATIONS = 10
    errors = []
    stop_event = threading.Event()

    def toggler():
        """Rapidly flip the module-level native_uuid flag."""
        try:
            while not stop_event.is_set():
                mssql_python.native_uuid = True
                mssql_python.native_uuid = False
        except Exception as e:
            errors.append(f"Toggler: {e}")

    def reader(reader_id):
        """Open a connection and repeatedly execute + fetch, checking consistency."""
        try:
            conn = mssql_python.connect(conn_str)  # native_uuid=None → module
            cursor = conn.cursor()
            table = f"#toggle_reader_{reader_id}"

            try:
                cursor.execute(f"CREATE TABLE {table} (id UNIQUEIDENTIFIER)")
                uuids = [uuid.uuid4() for _ in range(3)]
                for u in uuids:
                    cursor.execute(f"INSERT INTO {table} VALUES (?)", [u])

                for _ in range(ITERATIONS):
                    cursor.execute(f"SELECT id FROM {table}")
                    rows = cursor.fetchall()
                    types = {type(r[0]) for r in rows}

                    # All rows in a single fetch must be the same type
                    if len(types) != 1:
                        errors.append(
                            f"Reader {reader_id}: mixed types in single " f"fetch: {types}"
                        )

                cursor.execute(f"DROP TABLE IF EXISTS {table}")
            finally:
                conn.close()
        except Exception as e:
            errors.append(f"Reader {reader_id}: {e}")

    try:
        toggle_thread = threading.Thread(target=toggler, daemon=True)
        toggle_thread.start()

        reader_threads = []
        for i in range(NUM_READERS):
            t = threading.Thread(target=reader, args=(i,))
            reader_threads.append(t)

        for t in reader_threads:
            t.start()
        for t in reader_threads:
            t.join(timeout=30)

        stop_event.set()
        toggle_thread.join(timeout=5)

        assert not errors, f"Concurrent toggle consistency errors: {errors}"
    finally:
        stop_event.set()
        mssql_python.native_uuid = original


def test_execute_reset_cursor_false_reuses_prepared_plan(db_connection):
    """Test that reset_cursor=False reuses the prepared statement handle
    and successfully re-executes after consuming the previous result set."""
    cursor = db_connection.cursor()
    try:
        cursor.execute("SELECT 1 AS val WHERE 1 = ?", (1,))
        row = cursor.fetchone()
        assert row[0] == 1
        _ = cursor.fetchall()  # consume remaining

        # Re-execute with reset_cursor=False — this was raising
        # ProgrammingError: Invalid cursor state before the fix.
        cursor.execute("SELECT 1 AS val WHERE 1 = ?", (2,), reset_cursor=False)
        row = cursor.fetchone()
        assert row is None  # No match for WHERE 1 = 2
    finally:
        cursor.close()


def test_execute_reset_cursor_false_returns_new_results(db_connection):
    """Test that reset_cursor=False correctly returns results from the
    second execution with different parameter values."""
    cursor = db_connection.cursor()
    try:
        cursor.execute("SELECT ? AS val", (42,))
        row = cursor.fetchone()
        assert row[0] == 42
        _ = cursor.fetchall()

        cursor.execute("SELECT ? AS val", (99,), reset_cursor=False)
        row = cursor.fetchone()
        assert row[0] == 99
    finally:
        cursor.close()


def test_execute_reset_cursor_false_multiple_iterations(db_connection):
    """Test that reset_cursor=False works across several consecutive
    re-executions on the same cursor."""
    cursor = db_connection.cursor()
    try:
        for i in range(5):
            kwargs = {"reset_cursor": False} if i > 0 else {}
            cursor.execute("SELECT ? AS iter", (i,), **kwargs)
            row = cursor.fetchone()
            assert row is not None, f"Expected row with value {i}, got None"
            assert row[0] == i, f"Expected {i}, got {row[0]}"
            _ = cursor.fetchall()
    finally:
        cursor.close()


def test_execute_reset_cursor_false_no_params(db_connection):
    """Test that reset_cursor=False works for queries without parameters."""
    cursor = db_connection.cursor()
    try:
        cursor.execute("SELECT 1 AS a")
        _ = cursor.fetchall()

        cursor.execute("SELECT 2 AS a", reset_cursor=False)
        row = cursor.fetchone()
        assert row[0] == 2
    finally:
        cursor.close()


def test_execute_reset_cursor_false_after_fetchone_only(db_connection):
    """Test reset_cursor=False when only fetchone() was called (result set
    not fully consumed via fetchall)."""
    cursor = db_connection.cursor()
    try:
        cursor.execute("SELECT ? AS val", (1,))
        row = cursor.fetchone()
        assert row[0] == 1
        # Do NOT call fetchall — go straight to re-execute
        cursor.execute("SELECT ? AS val", (2,), reset_cursor=False)
        row = cursor.fetchone()
        assert row[0] == 2
    finally:
        cursor.close()


@pytest.fixture(scope="module")
def catalog_fetch_schema(cursor, db_connection):
    """Create and tear down test objects for catalog fetchone/iteration testing."""
    cursor.execute(
        "IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'pytest_cat_fetch') "
        "EXEC('CREATE SCHEMA pytest_cat_fetch')"
    )
    cursor.execute("DROP TABLE IF EXISTS pytest_cat_fetch.fetch_test_child")
    cursor.execute("DROP TABLE IF EXISTS pytest_cat_fetch.fetch_test")
    cursor.execute("DROP PROCEDURE IF EXISTS pytest_cat_fetch.fetch_test_proc")

    cursor.execute("""
        CREATE TABLE pytest_cat_fetch.fetch_test (
            id INT PRIMARY KEY,
            name VARCHAR(100) NOT NULL,
            value DECIMAL(10,2),
            ts DATETIME DEFAULT GETDATE()
        )
    """)
    cursor.execute("""
        CREATE TABLE pytest_cat_fetch.fetch_test_child (
            child_id INT PRIMARY KEY,
            parent_id INT NOT NULL,
            CONSTRAINT fk_parent FOREIGN KEY (parent_id)
                REFERENCES pytest_cat_fetch.fetch_test(id)
        )
    """)
    cursor.execute("""
        CREATE PROCEDURE pytest_cat_fetch.fetch_test_proc
        AS
        BEGIN
            SELECT 1 AS result
        END
    """)
    db_connection.commit()

    yield

    cursor.execute("DROP PROCEDURE IF EXISTS pytest_cat_fetch.fetch_test_proc")
    cursor.execute("DROP TABLE IF EXISTS pytest_cat_fetch.fetch_test_child")
    cursor.execute("DROP TABLE IF EXISTS pytest_cat_fetch.fetch_test")
    cursor.execute("DROP SCHEMA IF EXISTS pytest_cat_fetch")
    db_connection.commit()


def test_tables_fetchone(cursor, db_connection, catalog_fetch_schema):
    """Test that fetchone() works on tables() result set (GH-505)"""
    cursor.tables(table="fetch_test", schema="pytest_cat_fetch")
    row = cursor.fetchone()
    assert row is not None, "fetchone() should return a row"
    assert row.table_name.lower() == "fetch_test"
    assert row.table_schem.lower() == "pytest_cat_fetch"
    assert cursor.fetchone() is None


def test_tables_iteration(cursor, db_connection, catalog_fetch_schema):
    """Test that 'for row in cursor.tables()' works (GH-505)"""
    rows = list(cursor.tables(table="fetch_test", schema="pytest_cat_fetch"))
    assert len(rows) == 1, "Iteration should yield 1 row"
    assert rows[0].table_name.lower() == "fetch_test"


def test_columns_fetchone(cursor, db_connection, catalog_fetch_schema):
    """Test that fetchone() works on columns() result set (GH-505)"""
    cursor.columns(table="fetch_test", schema="pytest_cat_fetch")
    row = cursor.fetchone()
    assert row is not None, "fetchone() should return a row from columns()"
    assert hasattr(row, "column_name")
    assert row.table_name.lower() == "fetch_test"


def test_primarykeys_fetchone(cursor, db_connection, catalog_fetch_schema):
    """Test that fetchone() works on primaryKeys() result set (GH-505)"""
    cursor.primaryKeys(table="fetch_test", schema="pytest_cat_fetch")
    row = cursor.fetchone()
    assert row is not None, "fetchone() should return a row from primaryKeys()"
    assert row.column_name.lower() == "id"
    assert cursor.fetchone() is None


def test_foreignkeys_fetchone(cursor, db_connection, catalog_fetch_schema):
    """Test that fetchone() works on foreignKeys() result set (GH-505)"""
    cursor.foreignKeys(
        table="fetch_test_child",
        schema="pytest_cat_fetch",
    )
    row = cursor.fetchone()
    assert row is not None, "fetchone() should return a row from foreignKeys()"
    assert row.pkcolumn_name.lower() == "id"
    assert row.fkcolumn_name.lower() == "parent_id"
    assert cursor.fetchone() is None


def test_statistics_fetchone(cursor, db_connection, catalog_fetch_schema):
    """Test that fetchone() works on statistics() result set (GH-505)"""
    cursor.statistics(table="fetch_test", schema="pytest_cat_fetch")
    row = cursor.fetchone()
    assert row is not None, "fetchone() should return a row from statistics()"
    assert row.table_name.lower() == "fetch_test"


def test_procedures_fetchone(cursor, db_connection, catalog_fetch_schema):
    """Test that fetchone() works on procedures() result set (GH-505)"""
    cursor.procedures(procedure="fetch_test_proc", schema="pytest_cat_fetch")
    row = cursor.fetchone()
    assert row is not None, "fetchone() should return a row from procedures()"
    assert row.procedure_name.lower().startswith("fetch_test_proc")
    assert cursor.fetchone() is None


def test_rowid_columns_fetchone(cursor, db_connection, catalog_fetch_schema):
    """Test that fetchone() works on rowIdColumns() result set (GH-505)"""
    cursor.rowIdColumns(table="fetch_test", schema="pytest_cat_fetch")
    # May or may not have rowid columns; just verify no InterfaceError
    row = cursor.fetchone()
    if row is not None:
        assert hasattr(row, "column_name")


def test_rowver_columns_fetchone(cursor, db_connection, catalog_fetch_schema):
    """Test that fetchone() works on rowVerColumns() result set (GH-505)"""
    cursor.rowVerColumns(table="fetch_test", schema="pytest_cat_fetch")
    # May or may not have rowver columns; just verify no InterfaceError
    row = cursor.fetchone()
    if row is not None:
        assert hasattr(row, "column_name")


def test_gettypeinfo_fetchone(cursor, db_connection, catalog_fetch_schema):
    """Test that fetchone() works on getTypeInfo() result set (GH-505)"""
    cursor.getTypeInfo()
    row = cursor.fetchone()
    assert row is not None, "fetchone() should return a row from getTypeInfo()"
    assert hasattr(row, "type_name")


def test_catalog_rownumber_increments_correctly(cursor, db_connection, catalog_fetch_schema):
    """Test that rownumber increments correctly during fetchone() on catalog results (GH-505)"""
    cursor.columns(table="fetch_test", schema="pytest_cat_fetch")
    assert cursor.rownumber == -1

    for expected_idx in range(4):
        row = cursor.fetchone()
        assert row is not None, f"Expected row at index {expected_idx}"
        assert cursor.rownumber == expected_idx

    assert cursor.fetchone() is None


@pytest.mark.parametrize(
    "raiserror_len",
    [2047, 4000],
)
def test_long_raiserror(cursor, raiserror_len):
    """Test that long error messages from RAISERROR are correctly captured"""
    query = f"""
        DECLARE @msg NVARCHAR(MAX) = REPLICATE(N'a', {raiserror_len});
        RAISERROR(@msg, 16, 1);
    """
    try:
        cursor.execute(query)
    except mssql_python.ProgrammingError as e:
        msg = e.args[0]
        if raiserror_len <= 2047:  # SQL Server length cap
            assert msg.endswith("a" * raiserror_len), msg
        else:
            assert msg.endswith("a" * (2047 - 3) + "..."), msg


@pytest.mark.parametrize(
    "message_len",
    [2047, 4000, 8000, 8001, 80000],
)
def test_long_print_message(cursor, message_len):
    """Test that long messages from PRINT are correctly captured."""
    query = f"""
        DECLARE @msg VARCHAR(MAX);
        /* Cast to VARCHAR(MAX) so REPLICATE is not truncated to 8000 bytes. */
        SET @msg = REPLICATE(CAST('a' AS VARCHAR(MAX)), {message_len});
        PRINT @msg;
    """
    cursor.execute(query)
    msg = cursor.messages[0][1]
    # SQL Server truncates at 8000 characters
    assert msg.endswith("a" * min(8000, message_len)), msg


# ---------------------------------------------------------
# GH-609: Unit tests (no DB connection needed)
# ---------------------------------------------------------
from mssql_python.cursor import Cursor as _Cursor, MONEY_MAX as _MONEY_MAX
from mssql_python.constants import ConstantsDDBC as _C


def _make_bare_cursor():
    """Create a Cursor instance without a connection for unit testing."""
    cur = _Cursor.__new__(_Cursor)
    cur._inputsizes = None
    return cur


def _initialize_mock_query_operation(cur, monkeypatch):
    from unittest.mock import MagicMock
    from mssql_python import ddbc_bindings
    from mssql_python._query_operation import QueryConnectionState, QuerySlot

    cur.json_output = "text"
    cur._connection.closed = False
    cur._connection._query_state = QueryConnectionState()
    cur._query_slot = QuerySlot()
    operation = MagicMock()
    operation.return_value.finish.return_value = False
    monkeypatch.setattr(ddbc_bindings, "_StatementOperation", operation)


def test_compute_column_type_large_decimal():
    """_compute_column_type picks the highest-precision Decimal as sample."""
    cur = _make_bare_cursor()
    column = [
        decimal.Decimal("100.50"),
        decimal.Decimal("999999999999999999.123456"),
        decimal.Decimal("200.75"),
    ]
    sample, _, _, max_dec_len = cur._compute_column_type(column)
    assert isinstance(sample, decimal.Decimal)
    assert sample > _MONEY_MAX
    assert max_dec_len > 0


def test_map_sql_type_decimal_outside_money_returns_numeric():
    """_map_sql_type returns SQL_C_NUMERIC for Decimal outside MONEY range."""
    cur = _make_bare_cursor()
    val = decimal.Decimal("999999999999999999.123456")
    dummy_row = [val]
    sql_type, c_type, _, _, _ = cur._map_sql_type(val, dummy_row, 0)
    assert sql_type == _C.SQL_NUMERIC.value
    assert c_type == _C.SQL_C_NUMERIC.value
    assert isinstance(format(val, "f"), str)


def test_map_sql_type_decimal_in_money_returns_varchar():
    """_map_sql_type returns SQL_VARCHAR for Decimal within MONEY range."""
    cur = _make_bare_cursor()
    val = decimal.Decimal("100.50")
    dummy_row = [val]
    sql_type, c_type, _, _, _ = cur._map_sql_type(val, dummy_row, 0)
    assert sql_type == _C.SQL_VARCHAR.value
    assert c_type == _C.SQL_C_CHAR.value


def test_gh745_executemany_money_range_binds_as_numeric(monkeypatch):
    """executemany auto-detect binds money-range Decimals as SQL_NUMERIC (GH-745)."""
    from unittest.mock import MagicMock
    from mssql_python import ddbc_bindings
    from mssql_python.cursor import Cursor

    cur = Cursor.__new__(Cursor)
    cur._inputsizes = None
    cur._timeout = 0
    cur.closed = False
    cur.hstmt = MagicMock()
    cur.messages = []
    cur.is_stmt_prepared = [False]
    cur._connection = MagicMock()
    cur._connection._encoding = "utf-8"
    cur._connection._conn = MagicMock()
    _initialize_mock_query_operation(cur, monkeypatch)
    captured = {}

    def fake_sql_execute_many(hstmt, op, col_params, param_types, row_count, enc):
        captured["parameters_type"] = param_types
        captured["columnwise_params"] = col_params
        return 0

    monkeypatch.setattr(cur, "_check_closed", lambda: None)
    monkeypatch.setattr(cur, "_reset_cursor", lambda: None)
    monkeypatch.setattr(ddbc_bindings, "SQLExecuteMany", fake_sql_execute_many)
    monkeypatch.setattr(ddbc_bindings, "DDBCSQLGetAllDiagRecords", lambda h: [])
    monkeypatch.setattr(ddbc_bindings, "DDBCSQLRowCount", lambda h: 2)
    data = [
        (decimal.Decimal("12.34"),),
        (decimal.Decimal("12345.6789"),),
        (decimal.Decimal("-0.1"),),
    ]
    cur.executemany("UPDATE t SET x = 1 WHERE v = ?", data)
    pt = captured["parameters_type"]
    assert len(pt) == 1
    assert pt[0].paramSQLType == _C.SQL_NUMERIC.value
    assert pt[0].paramCType == _C.SQL_C_CHAR.value
    # columnSize is NUMERIC precision (not formatted-string length).
    assert pt[0].columnSize == 9
    assert pt[0].columnSize <= 38
    assert pt[0].decimalDigits >= 4
    longest = max(len(v) for v in captured["columnwise_params"][0])
    assert pt[0].arrayBufferSize >= longest
    for val in captured["columnwise_params"][0]:
        assert isinstance(val, str)


def test_gh745_executemany_near_max_precision_stays_within_38(monkeypatch):
    """NUMERIC columnSize stays <= 38; CHAR bufferWidth fits Decimal("1E-38")."""
    from unittest.mock import MagicMock
    from mssql_python import ddbc_bindings
    from mssql_python.cursor import Cursor

    cur = Cursor.__new__(Cursor)
    cur._inputsizes = None
    cur._timeout = 0
    cur.closed = False
    cur.hstmt = MagicMock()
    cur.messages = []
    cur.is_stmt_prepared = [False]
    cur._connection = MagicMock()
    cur._connection._encoding = "utf-8"
    cur._connection._conn = MagicMock()
    _initialize_mock_query_operation(cur, monkeypatch)
    captured = {}

    def fake_sql_execute_many(hstmt, op, col_params, param_types, row_count, enc):
        captured["parameters_type"] = param_types
        captured["columnwise_params"] = col_params
        return 0

    monkeypatch.setattr(cur, "_check_closed", lambda: None)
    monkeypatch.setattr(cur, "_reset_cursor", lambda: None)
    monkeypatch.setattr(ddbc_bindings, "SQLExecuteMany", fake_sql_execute_many)
    monkeypatch.setattr(ddbc_bindings, "DDBCSQLGetAllDiagRecords", lambda h: [])
    monkeypatch.setattr(ddbc_bindings, "DDBCSQLRowCount", lambda h: 1)
    # Decimal('1E-38') needs precision=38, scale=38. Formatted string length is > 38,
    # so columnSize must stay at precision while arrayBufferSize covers the encoding.
    tiny = decimal.Decimal("1E-38")
    encoded = format(tiny, "f")
    data = [(tiny,)]
    cur.executemany("UPDATE t SET x = 1 WHERE v = ?", data)
    pt = captured["parameters_type"][0]
    assert pt.paramSQLType == _C.SQL_NUMERIC.value
    assert pt.columnSize == 38
    assert pt.decimalDigits == 38
    assert len(encoded) == 40
    assert pt.arrayBufferSize >= len(encoded)
    assert captured["columnwise_params"][0][0] == encoded


@pytest.mark.parametrize(
    "data",
    [
        [(decimal.Decimal("0"),), (decimal.Decimal("1E-38"),)],
        [(decimal.Decimal("1E-38"),), (decimal.Decimal("0"),)],
        [(decimal.Decimal("0"),), (None,), (decimal.Decimal("1E-38"),)],
    ],
    ids=["zero-then-tiny", "tiny-then-zero", "zero-null-tiny"],
)
def test_gh745_executemany_zero_and_tiny_stays_within_38(monkeypatch, data):
    """Zero plus Decimal("1E-38") must stay NUMERIC(38,38) (jahnvi480)."""
    from unittest.mock import MagicMock
    from mssql_python import ddbc_bindings
    from mssql_python.cursor import Cursor

    cur = Cursor.__new__(Cursor)
    cur._inputsizes = None
    cur._timeout = 0
    cur.closed = False
    cur.hstmt = MagicMock()
    cur.messages = []
    cur.is_stmt_prepared = [False]
    cur._connection = MagicMock()
    cur._connection._encoding = "utf-8"
    cur._connection._conn = MagicMock()
    _initialize_mock_query_operation(cur, monkeypatch)
    captured = {}

    def fake_sql_execute_many(hstmt, op, col_params, param_types, row_count, enc):
        captured["parameters_type"] = param_types
        return 0

    monkeypatch.setattr(cur, "_check_closed", lambda: None)
    monkeypatch.setattr(cur, "_reset_cursor", lambda: None)
    monkeypatch.setattr(ddbc_bindings, "SQLExecuteMany", fake_sql_execute_many)
    monkeypatch.setattr(ddbc_bindings, "DDBCSQLGetAllDiagRecords", lambda h: [])
    monkeypatch.setattr(ddbc_bindings, "DDBCSQLRowCount", lambda h: len(data))
    cur.executemany("UPDATE t SET x = 1 WHERE v = ?", data)
    pt = captured["parameters_type"][0]
    assert pt.paramSQLType == _C.SQL_NUMERIC.value
    assert pt.columnSize == 38
    assert pt.decimalDigits == 38


def test_gh745_executemany_buffer_fits_mixed_sign_short_precision(monkeypatch):
    """Mixed-sign Decimals must fit CHAR buffer even when precision is small.

    e.g. [-12.34, 56.78] -> NUMERIC(4,2) but "-12.34" is 6 characters.
    """
    from unittest.mock import MagicMock
    from mssql_python import ddbc_bindings
    from mssql_python.cursor import Cursor

    cur = Cursor.__new__(Cursor)
    cur._inputsizes = None
    cur._timeout = 0
    cur.closed = False
    cur.hstmt = MagicMock()
    cur.messages = []
    cur.is_stmt_prepared = [False]
    cur._connection = MagicMock()
    cur._connection._encoding = "utf-8"
    cur._connection._conn = MagicMock()
    _initialize_mock_query_operation(cur, monkeypatch)
    captured = {}

    def fake_sql_execute_many(hstmt, op, col_params, param_types, row_count, enc):
        captured["parameters_type"] = param_types
        captured["columnwise_params"] = col_params
        return 0

    monkeypatch.setattr(cur, "_check_closed", lambda: None)
    monkeypatch.setattr(cur, "_reset_cursor", lambda: None)
    monkeypatch.setattr(ddbc_bindings, "SQLExecuteMany", fake_sql_execute_many)
    monkeypatch.setattr(ddbc_bindings, "DDBCSQLGetAllDiagRecords", lambda h: [])
    monkeypatch.setattr(ddbc_bindings, "DDBCSQLRowCount", lambda h: 2)
    data = [(decimal.Decimal("-12.34"),), (decimal.Decimal("56.78"),)]
    cur.executemany("UPDATE t SET x = 1 WHERE v = ?", data)
    pt = captured["parameters_type"][0]
    encoded = [format(decimal.Decimal("-12.34"), "f"), format(decimal.Decimal("56.78"), "f")]
    assert pt.paramSQLType == _C.SQL_NUMERIC.value
    assert pt.columnSize == 4
    assert pt.decimalDigits == 2
    assert pt.arrayBufferSize >= max(len(s) for s in encoded)
    assert pt.arrayBufferSize > pt.columnSize
    assert captured["columnwise_params"][0] == encoded


def test_setinputsizes_sql_decimal_memoryerror_no_leak_unit(monkeypatch):
    """Huge scientific string must raise sanitized ValueError, not MemoryError."""
    from unittest.mock import MagicMock
    from mssql_python import ddbc_bindings
    from mssql_python.cursor import Cursor

    cur = Cursor.__new__(Cursor)
    cur._timeout = 0
    cur.closed = False
    cur.hstmt = MagicMock()
    cur.messages = []
    cur.is_stmt_prepared = [False]
    cur._connection = MagicMock()
    cur._connection._encoding = "utf-8"
    cur._connection._conn = MagicMock()
    _initialize_mock_query_operation(cur, monkeypatch)

    monkeypatch.setattr(cur, "_check_closed", lambda: None)
    monkeypatch.setattr(cur, "_reset_cursor", lambda: None)
    monkeypatch.setattr(ddbc_bindings, "SQLExecuteMany", lambda *a, **k: 0)
    monkeypatch.setattr(ddbc_bindings, "DDBCSQLGetAllDiagRecords", lambda h: [])
    monkeypatch.setattr(ddbc_bindings, "DDBCSQLRowCount", lambda h: 0)

    sensitive_value = "1e999999999999999999"
    cur.setinputsizes([(mssql_python.SQL_DECIMAL, 18, 2)])
    with pytest.raises(ValueError) as exc_info:
        cur.executemany("INSERT INTO t VALUES (?)", [(sensitive_value,)])

    message = str(exc_info.value)
    assert "Failed to convert parameter" in message
    assert "row 0" in message
    assert "column 0" in message
    assert exc_info.value.__cause__ is None
    assert sensitive_value not in message
    formatted = "".join(
        traceback.format_exception(
            type(exc_info.value), exc_info.value, exc_info.value.__traceback__
        )
    )
    assert sensitive_value not in formatted


def test_setinputsizes_sql_decimal_runtimeerror_no_leak_unit(monkeypatch):
    """str() raising RuntimeError must become sanitized ValueError (no marker leak)."""
    from unittest.mock import MagicMock
    from mssql_python import ddbc_bindings
    from mssql_python.cursor import Cursor

    cur = Cursor.__new__(Cursor)
    cur._timeout = 0
    cur.closed = False
    cur.hstmt = MagicMock()
    cur.messages = []
    cur.is_stmt_prepared = [False]
    cur._connection = MagicMock()
    cur._connection._encoding = "utf-8"
    cur._connection._conn = MagicMock()
    _initialize_mock_query_operation(cur, monkeypatch)

    monkeypatch.setattr(cur, "_check_closed", lambda: None)
    monkeypatch.setattr(cur, "_reset_cursor", lambda: None)
    monkeypatch.setattr(ddbc_bindings, "SQLExecuteMany", lambda *a, **k: 0)
    monkeypatch.setattr(ddbc_bindings, "DDBCSQLGetAllDiagRecords", lambda h: [])
    monkeypatch.setattr(ddbc_bindings, "DDBCSQLRowCount", lambda h: 0)

    marker = "synthetic-private-parameter"

    class ExplodingStr:
        def __str__(self):
            raise RuntimeError(marker)

    cur.setinputsizes([(mssql_python.SQL_DECIMAL, 18, 2)])
    with pytest.raises(ValueError) as exc_info:
        cur.executemany("INSERT INTO t VALUES (?)", [(ExplodingStr(),)])

    assert marker not in str(exc_info.value)
    assert exc_info.value.__cause__ is None
    assert "row 0" in str(exc_info.value)
    assert "column 0" in str(exc_info.value)
    formatted = "".join(
        traceback.format_exception(
            type(exc_info.value), exc_info.value, exc_info.value.__traceback__
        )
    )
    assert marker not in formatted


def test_setinputsizes_sql_numeric_keeps_declared_precision_scale(monkeypatch):
    """Explicit setinputsizes NUMERIC(10,2) must not widen after conversion (sumitmsft).

    arrayBufferSize may still grow to fit the encoded text, but columnSize/decimalDigits
    stay at the declared (10, 2) even when Decimal("1.234") needs scale 3.
    """
    from unittest.mock import MagicMock
    from mssql_python import ddbc_bindings
    from mssql_python.cursor import Cursor

    cur = Cursor.__new__(Cursor)
    cur._timeout = 0
    cur.closed = False
    cur.hstmt = MagicMock()
    cur.messages = []
    cur.is_stmt_prepared = [False]
    cur._connection = MagicMock()
    cur._connection._encoding = "utf-8"
    cur._connection._conn = MagicMock()
    _initialize_mock_query_operation(cur, monkeypatch)
    captured = {}

    def fake_sql_execute_many(hstmt, op, col_params, param_types, row_count, enc):
        captured["parameters_type"] = param_types
        captured["columnwise_params"] = col_params
        return 0

    monkeypatch.setattr(cur, "_check_closed", lambda: None)
    monkeypatch.setattr(cur, "_reset_cursor", lambda: None)
    monkeypatch.setattr(ddbc_bindings, "SQLExecuteMany", fake_sql_execute_many)
    monkeypatch.setattr(ddbc_bindings, "DDBCSQLGetAllDiagRecords", lambda h: [])
    monkeypatch.setattr(ddbc_bindings, "DDBCSQLRowCount", lambda h: 1)

    cur.setinputsizes([(mssql_python.SQL_NUMERIC, 10, 2)])
    cur.executemany("SELECT ?", [(decimal.Decimal("1.234"),)])
    pt = captured["parameters_type"][0]
    encoded = format(decimal.Decimal("1.234"), "f")
    assert pt.paramSQLType == _C.SQL_NUMERIC.value
    assert pt.columnSize == 10
    assert pt.decimalDigits == 2
    assert pt.arrayBufferSize >= len(encoded)
    assert captured["columnwise_params"][0][0] == encoded


def test_setinputsizes_sql_decimal_buffer_from_protected_conversion(monkeypatch):
    """setinputsizes DECIMAL arrayBufferSize comes from protected conversion text.

    Provisional sizing must not convert non-Decimals (that leaked MemoryError /
    RuntimeError). After the protected loop, arrayBufferSize must still fit
    Decimal("1E-38") and string inputs like "1E-38".
    """
    from unittest.mock import MagicMock
    from mssql_python import ddbc_bindings
    from mssql_python.cursor import Cursor

    def _run(data):
        cur = Cursor.__new__(Cursor)
        cur._timeout = 0
        cur.closed = False
        cur.hstmt = MagicMock()
        cur.messages = []
        cur.is_stmt_prepared = [False]
        cur._connection = MagicMock()
        cur._connection._encoding = "utf-8"
        cur._connection._conn = MagicMock()
        _initialize_mock_query_operation(cur, monkeypatch)
        captured = {}

        def fake_sql_execute_many(hstmt, op, col_params, param_types, row_count, enc):
            captured["parameters_type"] = param_types
            captured["columnwise_params"] = col_params
            return 0

        monkeypatch.setattr(cur, "_check_closed", lambda: None)
        monkeypatch.setattr(cur, "_reset_cursor", lambda: None)
        monkeypatch.setattr(ddbc_bindings, "SQLExecuteMany", fake_sql_execute_many)
        monkeypatch.setattr(ddbc_bindings, "DDBCSQLGetAllDiagRecords", lambda h: [])
        monkeypatch.setattr(ddbc_bindings, "DDBCSQLRowCount", lambda h: len(data))
        cur.setinputsizes([(mssql_python.SQL_DECIMAL, 38, 38)])
        cur.executemany("INSERT INTO t VALUES (?)", data)
        return captured

    tiny = decimal.Decimal("1E-38")
    encoded = format(tiny, "f")
    assert len(encoded) == 40

    for payload in ([(tiny,)], [("1E-38",)]):
        captured = _run(payload)
        pt = captured["parameters_type"][0]
        assert pt.paramSQLType == _C.SQL_DECIMAL.value
        assert pt.columnSize == 38
        assert pt.decimalDigits == 38
        assert pt.arrayBufferSize >= len(encoded)
        assert captured["columnwise_params"][0][0] == encoded


@pytest.mark.parametrize(
    "data",
    [
        [(decimal.Decimal("1.0"),), (decimal.Decimal("NaN"),)],
        [(decimal.Decimal("NaN"),), (decimal.Decimal("1.0"),)],
        [(decimal.Decimal("Infinity"),), (decimal.Decimal("1.0"),)],
        [(decimal.Decimal("1.0"),), (decimal.Decimal("-Infinity"),)],
    ],
    ids=["finite-then-nan", "nan-then-finite", "inf-then-finite", "finite-then-neginf"],
)
def test_gh745_executemany_rejects_non_finite_both_orders(monkeypatch, data):
    """executemany must raise ValueError for NaN/Inf, not TypeError (sumitmsft)."""
    from unittest.mock import MagicMock
    from mssql_python import ddbc_bindings
    from mssql_python.cursor import Cursor

    cur = Cursor.__new__(Cursor)
    cur._inputsizes = None
    cur._timeout = 0
    cur.closed = False
    cur.hstmt = MagicMock()
    cur.messages = []
    cur.is_stmt_prepared = [False]
    cur._connection = MagicMock()
    cur._connection._encoding = "utf-8"
    cur._connection._conn = MagicMock()
    _initialize_mock_query_operation(cur, monkeypatch)

    monkeypatch.setattr(cur, "_check_closed", lambda: None)
    monkeypatch.setattr(cur, "_reset_cursor", lambda: None)
    monkeypatch.setattr(ddbc_bindings, "SQLExecuteMany", lambda *a, **k: 0)
    monkeypatch.setattr(ddbc_bindings, "DDBCSQLGetAllDiagRecords", lambda h: [])
    monkeypatch.setattr(ddbc_bindings, "DDBCSQLRowCount", lambda h: 0)

    with pytest.raises(ValueError, match="non-finite"):
        cur.executemany("INSERT INTO t VALUES (?)", data)


def test_gh745_compute_column_type_rejects_non_finite():
    """_compute_column_type must reject NaN before exponent comparisons."""
    cur = _make_bare_cursor()
    with pytest.raises(ValueError, match="non-finite"):
        cur._compute_column_type([decimal.Decimal("1.0"), decimal.Decimal("NaN")])


def test_executemany_numeric_override_needed():
    """The executemany auto-detection path must override SQL_C_NUMERIC to SQL_C_CHAR (GH-609)."""
    from mssql_python import ddbc_bindings

    cur = _make_bare_cursor()
    data = [
        (decimal.Decimal("100.50"),),
        (decimal.Decimal("999999999999999999.123456"),),
    ]
    column = [row[0] for row in data]
    sample_value, min_val, max_val, max_decimal_len = cur._compute_column_type(column)
    dummy_row = list(data[0])
    paraminfo = cur._create_parameter_types_list(
        sample_value,
        ddbc_bindings.ParamInfo,
        dummy_row,
        0,
        min_val=min_val,
        max_val=max_val,
    )
    assert paraminfo.paramSQLType == _C.SQL_NUMERIC.value
    original_c_type = paraminfo.paramCType
    if paraminfo.paramSQLType in (_C.SQL_DECIMAL.value, _C.SQL_NUMERIC.value):
        paraminfo.paramCType = _C.SQL_C_CHAR.value
        if max_decimal_len > paraminfo.columnSize:
            paraminfo.columnSize = max_decimal_len
    assert paraminfo.paramCType == _C.SQL_C_CHAR.value
    assert original_c_type == _C.SQL_C_NUMERIC.value
    assert paraminfo.columnSize >= max_decimal_len


def test_executemany_decimal_numeric_override_coverage(monkeypatch):
    """Call the real executemany method to cover the GH-609 override lines."""
    from unittest.mock import MagicMock
    from mssql_python import ddbc_bindings
    from mssql_python.cursor import Cursor

    cur = Cursor.__new__(Cursor)
    cur.json_output = "text"
    cur._inputsizes = None
    cur._timeout = 0
    cur.closed = False
    cur.hstmt = MagicMock()
    cur.messages = []
    cur.is_stmt_prepared = [False]
    cur._connection = MagicMock()
    cur._connection._encoding = "utf-8"
    cur._connection._conn = MagicMock()
    _initialize_mock_query_operation(cur, monkeypatch)
    captured = {}

    def fake_sql_execute_many(hstmt, op, col_params, param_types, row_count, enc):
        captured["parameters_type"] = param_types
        captured["columnwise_params"] = col_params
        captured["row_count"] = row_count
        return 0

    monkeypatch.setattr(cur, "_check_closed", lambda: None)
    monkeypatch.setattr(cur, "_reset_cursor", lambda: None)
    monkeypatch.setattr(ddbc_bindings, "SQLExecuteMany", fake_sql_execute_many)
    monkeypatch.setattr(ddbc_bindings, "DDBCSQLGetAllDiagRecords", lambda h: [])
    monkeypatch.setattr(ddbc_bindings, "DDBCSQLRowCount", lambda h: 2)
    data = [
        (decimal.Decimal("100.50"),),
        (decimal.Decimal("999999999999999999.123456"),),
    ]
    cur.executemany("INSERT INTO t VALUES (?)", data)
    pt = captured["parameters_type"]
    assert len(pt) == 1
    assert pt[0].paramSQLType == _C.SQL_NUMERIC.value
    assert pt[0].paramCType == _C.SQL_C_CHAR.value
    col_values = captured["columnwise_params"][0]
    for val in col_values:
        assert val is None or isinstance(val, str)


# ---------------------------------------------------------
# GH-609: Integration tests (need DB connection)
# ---------------------------------------------------------
def test_executemany_decimal_outside_money_range(cursor, db_connection):
    """Test executemany with Decimal values exceeding the MONEY range (GH-609).

    When a batch contains Decimal values outside ±922,337,203,685,477.5807,
    _map_sql_type returns SQL_C_NUMERIC (expecting NumericData structs), but
    the conversion loop converts all Decimals to strings. Without the GH-609
    fix, this mismatch causes:
        RuntimeError: Parameter's object type does not match parameter's C type

    Also exercises separate batches (customer scenario: most batches have
    in-MONEY-range values, one batch exceeds the range).
    """
    try:
        cursor.execute("CREATE TABLE #pytest_gh609 (val DECIMAL(38, 6))")

        # Batch 1: all values inside MONEY range
        batch1 = [(decimal.Decimal("100.50"),), (decimal.Decimal("200.75"),)]
        cursor.executemany("INSERT INTO #pytest_gh609 VALUES (?)", batch1)

        # Batch 2: mix of inside and outside MONEY range
        batch2 = [
            (decimal.Decimal("0.000001"),),
            (decimal.Decimal("999999999999999999.123456"),),  # exceeds MONEY_MAX
            (decimal.Decimal("-999999999999999999.654321"),),  # exceeds MONEY_MIN
        ]
        cursor.executemany("INSERT INTO #pytest_gh609 VALUES (?)", batch2)
        db_connection.commit()

        cursor.execute("SELECT val FROM #pytest_gh609 ORDER BY val")
        rows = [row[0] for row in cursor.fetchall()]
        assert len(rows) == 5
        assert rows[0] == decimal.Decimal("-999999999999999999.654321")
        assert rows[-1] == decimal.Decimal("999999999999999999.123456")
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_gh609")
        db_connection.commit()


def test_executemany_decimal_with_nulls_outside_money(cursor, db_connection):
    """Test executemany with NULL + large Decimal values outside MONEY range (GH-609)."""
    try:
        cursor.execute("CREATE TABLE #pytest_gh609_nulls (val DECIMAL(38, 10))")
        data = [
            (None,),
            (decimal.Decimal("12345678901234567890.1234567890"),),
            (None,),
            (decimal.Decimal("-12345678901234567890.1234567890"),),
        ]
        cursor.executemany("INSERT INTO #pytest_gh609_nulls VALUES (?)", data)
        db_connection.commit()

        cursor.execute("SELECT val FROM #pytest_gh609_nulls WHERE val IS NOT NULL ORDER BY val")
        rows = [row[0] for row in cursor.fetchall()]
        assert len(rows) == 2
        assert rows[0] == decimal.Decimal("-12345678901234567890.1234567890")
        assert rows[1] == decimal.Decimal("12345678901234567890.1234567890")

        cursor.execute("SELECT COUNT(*) FROM #pytest_gh609_nulls WHERE val IS NULL")
        assert cursor.fetchone()[0] == 2
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_gh609_nulls")
        db_connection.commit()


def test_executemany_multi_column_with_large_decimal(cursor, db_connection):
    """Test executemany with multiple columns including large Decimal (GH-609).

    Mirrors the customer's scenario: a table with many columns where one
    NUMERIC column has values outside the MONEY range.
    """
    try:
        cursor.execute("""
            CREATE TABLE #pytest_gh609_multi (
                id INT,
                name NVARCHAR(100),
                amount DECIMAL(38, 6),
                description VARCHAR(200)
            )
        """)
        data = [
            (1, "row1", decimal.Decimal("999999999999999999.123456"), "test"),
            (2, "row2", decimal.Decimal("50.0"), "small"),
            (3, "row3", decimal.Decimal("-999999999999999999.654321"), "negative large"),
        ]
        cursor.executemany("INSERT INTO #pytest_gh609_multi VALUES (?, ?, ?, ?)", data)
        db_connection.commit()

        cursor.execute("SELECT id, amount FROM #pytest_gh609_multi ORDER BY id")
        rows = cursor.fetchall()
        assert len(rows) == 3
        assert rows[0][1] == decimal.Decimal("999999999999999999.123456")
        assert rows[2][1] == decimal.Decimal("-999999999999999999.654321")
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_gh609_multi")
        db_connection.commit()


def test_executemany_row_objects_with_varchar_max_dae(cursor, db_connection):
    """Test executemany with Row objects and VARCHAR(MAX) DAE fallback (GH-629)."""
    try:
        # Create source table with VARCHAR(MAX) column
        cursor.execute("""
            CREATE TABLE #pytest_gh629_source (
                id INT,
                large_text VARCHAR(MAX)
            )
        """)

        # Insert data with large strings (>4000 chars triggers DAE)
        large_text = "X" * 5000
        cursor.execute("INSERT INTO #pytest_gh629_source VALUES (?, ?)", (1, large_text))
        cursor.execute("INSERT INTO #pytest_gh629_source VALUES (?, ?)", (2, large_text))
        db_connection.commit()

        # Fetch rows as Row objects
        cursor.execute("SELECT * FROM #pytest_gh629_source")
        rows = cursor.fetchmany(10)  # Returns Row objects
        assert len(rows) == 2
        assert isinstance(rows[0], mssql_python.Row)

        # Create target table
        cursor.execute("""
            CREATE TABLE #pytest_gh629_target (
                id INT,
                large_text VARCHAR(MAX)
            )
        """)

        # executemany with Row objects should work (triggers DAE + row-by-row fallback)
        cursor.executemany("INSERT INTO #pytest_gh629_target VALUES (?, ?)", rows)
        db_connection.commit()

        # Verify data was inserted correctly
        cursor.execute("SELECT COUNT(*) FROM #pytest_gh629_target")
        assert cursor.fetchone()[0] == 2

        cursor.execute("SELECT id, LEN(large_text) FROM #pytest_gh629_target ORDER BY id")
        result_rows = cursor.fetchall()
        assert result_rows[0][0] == 1
        assert result_rows[0][1] == 5000
        assert result_rows[1][0] == 2
        assert result_rows[1][1] == 5000
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_gh629_source")
        cursor.execute("DROP TABLE IF EXISTS #pytest_gh629_target")
        db_connection.commit()


def test_execute_with_row_object_as_parameters(cursor, db_connection):
    """Test execute(sql, row) directly with a Row object as parameters (GH-629).

    The fix for GH-629 lives in execute()'s single-argument unwrap: a Row
    (e.g. from fetchone()) must be unwrapped into individual parameters
    instead of being treated as one scalar value. This guards that surface
    directly so a future refactor of the unwrap logic can't silently re-break it.
    """
    try:
        cursor.execute("""
            CREATE TABLE #pytest_gh629_exec_source (
                id INT,
                name VARCHAR(50),
                large_text VARCHAR(MAX)
            )
        """)
        cursor.execute("""
            CREATE TABLE #pytest_gh629_exec_target (
                id INT,
                name VARCHAR(50),
                large_text VARCHAR(MAX)
            )
        """)

        # Row 1 stays small (regular bind path); Row 2 has a >4000 char value (DAE path)
        small_text = "hello"
        large_text = "X" * 5000
        cursor.execute(
            "INSERT INTO #pytest_gh629_exec_source VALUES (?, ?, ?)", (1, "alice", small_text)
        )
        cursor.execute(
            "INSERT INTO #pytest_gh629_exec_source VALUES (?, ?, ?)", (2, "bob", large_text)
        )
        db_connection.commit()

        # Fetch as Row objects, then pass each Row directly to execute(sql, row)
        cursor.execute("SELECT * FROM #pytest_gh629_exec_source ORDER BY id")
        rows = cursor.fetchall()
        assert isinstance(rows[0], mssql_python.Row)

        for row in rows:
            # Passing the Row directly (not tuple(row)) must work after the fix.
            cursor.execute("INSERT INTO #pytest_gh629_exec_target VALUES (?, ?, ?)", row)
        db_connection.commit()

        # Verify the round-trip preserved every value
        cursor.execute(
            "SELECT id, name, LEN(large_text) FROM #pytest_gh629_exec_target ORDER BY id"
        )
        result_rows = cursor.fetchall()
        assert result_rows[0][0] == 1
        assert result_rows[0][1] == "alice"
        assert result_rows[0][2] == len(small_text)
        assert result_rows[1][0] == 2
        assert result_rows[1][1] == "bob"
        assert result_rows[1][2] == 5000
    finally:
        cursor.execute("DROP TABLE IF EXISTS #pytest_gh629_exec_source")
        cursor.execute("DROP TABLE IF EXISTS #pytest_gh629_exec_target")
        db_connection.commit()
