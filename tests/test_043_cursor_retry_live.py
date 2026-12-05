"""
Live tests for statement scope retry on Cursor.execute(), the second part of
https://github.com/microsoft/mssql-python/issues/682.

They need a SQL Server through DB_CONNECTION_STRING and are skipped without one. Each test opens
its own connections from the conn_str fixture and closes them. The one second query timeout,
the SQLSTATE read from the driver's diagnostic record, the fresh statement handle and the second
prepare are all real; only the retry module's sleep is replaced, so no test waits out a retry
delay. test_043_cursor_retry_policy.py covers the same rules with fakes and no server.
"""

import datetime
import decimal
import gc
import logging
import os
import uuid

import pytest

import mssql_python.logging
import mssql_python.retry
from mssql_python import OperationalError, RetryPolicy, connect

pytestmark = pytest.mark.skipif(not os.getenv("DB_CONNECTION_STRING"), reason="Requires SQL Server")

# Only the one second query timeout can end these, even on a slow runner.
SLOW_DIRECT = "WAITFOR DELAY '00:00:05'; SELECT 1"
SLOW_PREPARED = "WAITFOR DELAY ?; SELECT 1"


@pytest.fixture
def sleeps(monkeypatch):
    """Replace the retry module's sleep with a recorder of the delays it was asked for."""
    recorded = []
    monkeypatch.setattr(mssql_python.retry, "_sleep", recorded.append)
    return recorded


@pytest.fixture
def driver_log(caplog, monkeypatch):
    """Capture what the driver logger emits, down to debug level, as test_043 does.

    The driver logger does not propagate, so caplog's handler goes on it directly. It also
    drops anything below warning on a cached level, so that level is lowered for the test.
    """
    gc.collect()
    monkeypatch.setattr(mssql_python.logging.logger, "_cached_level", logging.DEBUG)
    with caplog.at_level(logging.DEBUG, logger="mssql_python"):
        mssql_python.logging.logger.addHandler(caplog.handler)
        try:
            yield caplog
        finally:
            mssql_python.logging.logger.removeHandler(caplog.handler)


def retry_lines(driver_log, level):
    """The log lines statement retry wrote at one level."""
    messages = [record.getMessage() for record in driver_log.records if record.levelno == level]
    return [
        message
        for message in messages
        if "Statement attempt" in message or "Statement failed" in message
    ]


@pytest.mark.parametrize(
    "sql, parameters",
    [
        pytest.param(SLOW_DIRECT, (), id="direct"),
        pytest.param(SLOW_PREPARED, ("00:00:05",), id="prepared"),
    ],
)
def test_query_timeout_is_retried_then_gives_up(conn_str, sleeps, driver_log, sql, parameters):
    conn = connect(conn_str, autocommit=True)
    try:
        # Set before the cursor exists: a cursor takes the connection's timeout when created
        # and applies it to every statement handle it allocates, the retry's included.
        conn.timeout = 1
        cursor = conn.cursor(retry_policy=RetryPolicy(max_attempts=2, jitter=False))
        with pytest.raises(OperationalError) as exc_info:
            cursor.execute(sql, *parameters)
    finally:
        conn.close()
    # The SQLSTATE comes from the driver's diagnostic record for the timed out attempt; a
    # parameterized statement gets it from the error the native execute raised.
    assert exc_info.value.sqlstate == "HYT00"
    assert sleeps == [1.0]
    warnings = retry_lines(driver_log, logging.WARNING)
    assert len(warnings) == 2
    assert "attempt 1 of 2 failed with SQLSTATE HYT00" in warnings[0]
    assert "attempt 2 of 2 with SQLSTATE HYT00" in warnings[1]
    assert "attempt limit" in warnings[1]


def test_parameterized_retry_prepares_again_on_a_fresh_handle(conn_str, monkeypatch, driver_log):
    table = "##retry_" + uuid.uuid4().hex
    amount = decimal.Decimal("100.50")
    tag = uuid.uuid4()
    sql = (
        f"SELECT t.id, ? AS amount, ? AS tag FROM {table} AS t WITH (READCOMMITTEDLOCK) "
        "WHERE t.id = ?"
    )
    owner = connect(conn_str, autocommit=True)
    try:
        with owner.cursor() as control:
            control.execute(f"CREATE TABLE {table} (id INT PRIMARY KEY, n INT NOT NULL)")
            control.execute(f"INSERT INTO {table} (id, n) VALUES (1, 0)")
        worker = connect(conn_str, autocommit=True)
        try:
            owner.autocommit = False
            with owner.cursor() as locker:
                # An exclusive lock on the row, held until owner rolls back.
                locker.execute(f"UPDATE {table} SET n = n + 1 WHERE id = 1")

            delays = []

            def release_the_lock_during_the_delay(delay):
                delays.append(delay)
                owner.rollback()

            # The lock is released inside the retry delay itself, so there is no timer and no
            # race: the first attempt always times out and the retry never waits on the lock.
            monkeypatch.setattr(mssql_python.retry, "_sleep", release_the_lock_during_the_delay)
            # Long enough for the retry and the baseline on a slow runner; the first attempt
            # still always times out on the held lock.
            worker.timeout = 3
            cursor = worker.cursor(retry_policy=RetryPolicy(max_attempts=2, jitter=False))
            first_handle = cursor.hstmt
            cursor.execute(sql, amount, tag, 1)
            rows = cursor.fetchall()
            assert delays == [1.0]
            # The failed attempt's handle was released and the retry was prepared again on a
            # fresh one.
            assert cursor.hstmt is not first_handle
            assert cursor.is_stmt_prepared == [True]
            cursor.close()
            warnings = retry_lines(driver_log, logging.WARNING)
            assert len(warnings) == 1
            assert "attempt 1 of 2 failed with SQLSTATE HYT00" in warnings[0]
            # The native type detector rewrites the Decimal and UUID slots of the list it is
            # given, so the retry must have bound the original values: it returns exactly what
            # a single attempt returns.
            single = worker.cursor()
            baseline = single.execute(sql, amount, tag, 1).fetchall()
            single.close()
            assert len(rows) == 1 and len(baseline) == 1
            assert tuple(rows[0]) == tuple(baseline[0])
            assert [type(value) for value in rows[0]] == [type(value) for value in baseline[0]]
            assert rows[0][0] == 1 and rows[0][1] == amount
            assert uuid.UUID(str(rows[0][2])) == tag
        finally:
            worker.close()
    finally:
        try:
            owner.rollback()
            owner.autocommit = True
            with owner.cursor() as control:
                control.execute(f"DROP TABLE IF EXISTS {table}")
        finally:
            owner.close()


def test_autocommit_off_makes_a_single_attempt(conn_str, sleeps, driver_log):
    conn = connect(conn_str)
    try:
        assert conn.autocommit is False
        conn.timeout = 1
        cursor = conn.cursor(retry_policy=RetryPolicy(max_attempts=3, jitter=False))
        with pytest.raises(OperationalError) as exc_info:
            cursor.execute(SLOW_DIRECT)
    finally:
        conn.close()
    assert exc_info.value.sqlstate == "HYT00"
    assert sleeps == []
    assert retry_lines(driver_log, logging.WARNING) == []
    debug = retry_lines(driver_log, logging.DEBUG)
    assert len(debug) == 1
    assert "attempt 1 of 3" in debug[0] and "autocommit is off" in debug[0]


def test_driver_exception_from_a_conversion_callback_is_not_retried(conn_str, sleeps, driver_log):
    # The native type detector calls isoformat on a time parameter, and an exception the
    # callback raises leaves the native execute unchanged. It carries a SQLSTATE the policy
    # lists, but the driver did not build it from a diagnostic record, so it is not retried.
    error = OperationalError("Raised by isoformat", "", sqlstate="HYT00")
    calls = []

    class TimeoutFromIsoformat(datetime.time):
        def isoformat(self, timespec="auto"):
            calls.append(timespec)
            raise error

    conn = connect(conn_str, autocommit=True)
    try:
        cursor = conn.cursor(retry_policy=RetryPolicy(max_attempts=3, jitter=False))
        with pytest.raises(OperationalError) as exc_info:
            cursor.execute("SELECT ?", TimeoutFromIsoformat(1, 2, 3))
        assert exc_info.value is error
        assert calls == ["microseconds"]
        assert sleeps == []
        assert retry_lines(driver_log, logging.WARNING) == []
        # The failed execute released the connection like any other.
        assert cursor.execute("SELECT 1").fetchone()[0] == 1
    finally:
        conn.close()
