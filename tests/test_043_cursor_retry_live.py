"""
Live tests for statement scope retry on Cursor.execute(), the second part of
https://github.com/microsoft/mssql-python/issues/682.

They need a SQL Server through DB_CONNECTION_STRING and are skipped without one. Each test opens
its own connections from the conn_str fixture and closes them. The one second query timeout,
the SQLSTATE read from the driver's diagnostic record, the fresh statement handle and the second
prepare are all real. The retry module's wait is replaced, so no test waits out a retry delay,
except the one where cancel() ends it, which also counts the statements that reach the native
execute. test_043_cursor_retry_policy.py covers the same rules with fakes and no server.
"""

import datetime
import decimal
import gc
import logging
import os
import threading
import uuid

import pytest

import mssql_python.logging
import mssql_python.retry
from mssql_python import OperationalError, RetryPolicy, connect, ddbc_bindings

pytestmark = pytest.mark.skipif(not os.getenv("DB_CONNECTION_STRING"), reason="Requires SQL Server")

# Only the one second query timeout can end these, even on a slow runner.
SLOW_DIRECT = "WAITFOR DELAY '00:00:05'; SELECT 1"
SLOW_PREPARED = "WAITFOR DELAY ?; SELECT 1"
# The real wait, kept before a test replaces it.
REAL_WAIT = mssql_python.retry._wait


@pytest.fixture
def sleeps(monkeypatch):
    """Replace the retry module's wait with a recorder of the delays it was asked for."""
    recorded = []

    def wait(wake, delay):
        recorded.append(delay)
        return wake.acquire(blocking=False)

    monkeypatch.setattr(mssql_python.retry, "_wait", wait)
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


@pytest.mark.parametrize(
    "sql, parameters",
    [
        pytest.param(SLOW_DIRECT, (), id="direct"),
        pytest.param(SLOW_PREPARED, ("00:00:05",), id="prepared"),
    ],
)
def test_cancel_during_the_retry_delay_ends_the_execute_at_once(
    conn_str, monkeypatch, driver_log, sql, parameters
):
    waiting = threading.Event()

    def wait(wake, delay):
        waiting.set()
        return REAL_WAIT(wake, delay)

    monkeypatch.setattr(mssql_python.retry, "_wait", wait)
    # Every statement that reaches the native execute, to prove nothing ran after the cancel.
    executed = []
    exec_direct = ddbc_bindings.DDBCSQLExecDirect
    execute = ddbc_bindings.DDBCSQLExecute

    def counted_exec_direct(*args):
        executed.append(args[1])
        return exec_direct(*args)

    def counted_execute(*args):
        executed.append(args[1])
        return execute(*args)

    monkeypatch.setattr(ddbc_bindings, "DDBCSQLExecDirect", counted_exec_direct)
    monkeypatch.setattr(ddbc_bindings, "DDBCSQLExecute", counted_execute)
    conn = connect(conn_str, autocommit=True)
    try:
        conn.timeout = 1
        # A delay long enough that only cancel() can end it within the time this test allows.
        policy = RetryPolicy(max_attempts=3, base_delay=60, max_delay=60, jitter=False)
        cursor = conn.cursor(retry_policy=policy)
        errors = []
        done = threading.Event()

        def run():
            try:
                cursor.execute(sql, *parameters)
            except BaseException as error:
                errors.append(error)
            finally:
                done.set()

        worker = threading.Thread(target=run, daemon=True)
        worker.start()
        try:
            assert waiting.wait(15), "the first attempt never reached the retry delay"
            cursor.cancel()
            assert done.wait(10), "execute kept waiting after cancel()"
        finally:
            # A worker that missed the cancel waits out the whole delay; this bounds the test.
            worker.join(70)
        assert len(errors) == 1 and isinstance(errors[0], OperationalError), errors
        assert errors[0].driver_error == "Operation canceled" and errors[0].sqlstate == "HY008"
        assert errors[0].__cause__.sqlstate == "HYT00"
        assert executed.count(sql) == 1
        assert cursor.description is None and cursor.rowcount == -1
        warnings = retry_lines(driver_log, logging.WARNING)
        assert len(warnings) == 2 and "cancelled during the delay" in warnings[1]
        # The connection is not held: the same cursor and another one run their statements.
        assert cursor.execute("SELECT 99").fetchone()[0] == 99
        with conn.cursor() as other:
            assert other.execute("SELECT 100").fetchone()[0] == 100
        assert not conn.closed
    finally:
        conn.close()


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

            def release_the_lock_during_the_delay(wake, delay):
                delays.append(delay)
                owner.rollback()

            # The lock is released inside the retry delay itself, so there is no timer and no
            # race: the first attempt always times out and the retry never waits on the lock.
            monkeypatch.setattr(mssql_python.retry, "_wait", release_the_lock_during_the_delay)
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


@pytest.mark.parametrize("prepared", [False, True], ids=["direct", "prepared"])
@pytest.mark.parametrize("skip_results", [False, True], ids=["default", "skip-results"])
def test_lock_timeout_retries_after_the_lock_is_released(
    conn_str, monkeypatch, prepared, skip_results
):
    table = "##retry_lock_" + uuid.uuid4().hex
    with connect(conn_str, autocommit=True) as owner:
        try:
            owner.execute(f"CREATE TABLE {table} (id INT PRIMARY KEY, n INT NOT NULL)")
            owner.execute(f"INSERT INTO {table} (id, n) VALUES (1, 0)")
            with connect(conn_str, autocommit=True) as worker:
                # The query timeout is disabled: only SET LOCK_TIMEOUT can end this attempt.
                worker.timeout = 0
                worker.execute("SET LOCK_TIMEOUT 100")
                try:
                    owner.autocommit = False
                    owner.execute(f"UPDATE {table} SET n = 1 WHERE id = 1")
                    delays = []

                    def release_lock(wake, delay):
                        delays.append(delay)
                        owner.rollback()
                        return False

                    monkeypatch.setattr(mssql_python.retry, "_wait", release_lock)
                    with worker.cursor(
                        retry_policy=RetryPolicy(max_attempts=2, jitter=False)
                    ) as cursor:
                        first_handle = cursor.hstmt
                        suffix = f"; SELECT n FROM {table} WHERE id = 1" if skip_results else ""
                        if prepared:
                            cursor.execute(
                                f"UPDATE {table} SET n = ? WHERE id = 1" + suffix,
                                2,
                                skip_non_query_results=skip_results,
                            )
                        else:
                            cursor.execute(
                                f"UPDATE {table} SET n = 2 WHERE id = 1" + suffix,
                                skip_non_query_results=skip_results,
                            )
                        if skip_results:
                            assert cursor.fetchone()[0] == 2
                            assert cursor.skipped_rowcounts == (1,)
                        else:
                            assert cursor.rowcount == 1
                        assert cursor.hstmt is not first_handle
                    assert delays == [1.0]
                    assert worker.execute(f"SELECT n FROM {table} WHERE id = 1").fetchone()[0] == 2
                finally:
                    worker.execute("SET LOCK_TIMEOUT -1")
        finally:
            owner.rollback()
            owner.autocommit = True
            owner.execute(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("prepared", [False, True], ids=["direct", "prepared"])
def test_result_advancement_timeout_does_not_replay_committed_update(conn_str, sleeps, prepared):
    with connect(conn_str, autocommit=True) as conn:
        conn.execute("CREATE TABLE #retry_advance (n INT NOT NULL)")
        conn.execute("INSERT INTO #retry_advance VALUES (0)")
        conn.timeout = 1
        with conn.cursor(retry_policy=RetryPolicy(max_attempts=3, jitter=False)) as cursor:
            increment = "?" if prepared else "1"
            sql = (
                f"SET NOCOUNT OFF; UPDATE #retry_advance SET n = n + {increment}; "
                "RAISERROR ('retry_advance_flush', 10, 1) WITH NOWAIT; "
                "WAITFOR DELAY '00:00:05'; SELECT n FROM #retry_advance"
            )
            parameters = (1,) if prepared else ()
            with pytest.raises(OperationalError) as caught:
                cursor.execute(sql, *parameters, skip_non_query_results=True)
            assert caught.value.sqlstate == "HYT00"
            assert cursor.skipped_rowcounts[0] == 1
            assert sleeps == []
            assert cursor.execute("SELECT n FROM #retry_advance").fetchone()[0] == 1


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


def test_timeout_of_another_statement_run_by_a_callback_is_not_retried(
    conn_str, sleeps, driver_log
):
    # The callback runs a query on another connection, and that query's timeout escapes it. The
    # driver raised that error for the other statement, so the statement that ran the callback
    # is not retried, although the policy lists HYT00.
    lookup = connect(conn_str, autocommit=True)
    conn = connect(conn_str, autocommit=True)
    try:
        lookup.timeout = 1
        calls = []

        class LookupInIsoformat(datetime.time):
            def isoformat(self, timespec="auto"):
                calls.append(timespec)
                with lookup.cursor() as other:
                    other.execute(SLOW_DIRECT)
                return super().isoformat(timespec)

        cursor = conn.cursor(retry_policy=RetryPolicy(max_attempts=3, jitter=False))
        with pytest.raises(OperationalError) as exc_info:
            cursor.execute("SELECT ?", LookupInIsoformat(1, 2, 3))
        assert exc_info.value.sqlstate == "HYT00"
        assert calls == ["microseconds"]
        assert sleeps == []
        assert retry_lines(driver_log, logging.WARNING) == []
        assert cursor.execute("SELECT 1").fetchone()[0] == 1
    finally:
        conn.close()
        lookup.close()
