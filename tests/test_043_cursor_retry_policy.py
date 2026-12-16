"""
Tests for statement scope retry on Cursor.execute(), the second part of
https://github.com/microsoft/mssql-python/issues/682.

No test here needs a server. A bare Cursor is built the way test_004_cursor.py builds one, on a
fake connection that hands out fake statement handles, and the native execute and diagnostic
functions on mssql_python.cursor.ddbc_bindings are replaced with fakes that fail a chosen number
of times with a chosen SQLSTATE: the direct entry point returns SQL_ERROR for check_error to
raise, and the prepared one raises the mapped error itself, as the native execute does. The
retry module's wait and random seams are replaced so nothing waits and every delay sequence is
asserted exactly; only the tests that cancel during a delay wait on the real lock, and cancel()
releases it to end that wait. Neither the db_connection nor the cursor fixture is requested, so
the file runs with DB_CONNECTION_STRING unset. test_043_cursor_retry_live.py covers a real query
timeout, the second prepare on a fresh handle and autocommit off against a server.
"""

import datetime
import decimal
import gc
import logging
import threading
import uuid
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

import mssql_python.cursor
import mssql_python.logging
import mssql_python.retry
from mssql_python import RetryPolicy
from mssql_python._query_operation import QueryConnectionState, QueryOperation, QuerySlot
from mssql_python.connection import Connection
from mssql_python.constants import ConstantsDDBC
from mssql_python.cursor import MAX_INLINE_CHAR, Cursor
from mssql_python.exceptions import (
    DatabaseError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    raise_exception,
)
from mssql_python.retry import DEFAULT_RETRIABLE_SQLSTATES
from mssql_python.table_valued_parameter import TableValuedParameter

# The real wait, kept before the sleeps fixture replaces it in every test.
REAL_WAIT = mssql_python.retry._wait

DRIVER_PREFIX = "[Microsoft][ODBC Driver 18 for SQL Server]"
SQL_SUCCESS = 0
SQL_ERROR = -1
THE_SEVEN = ("HYT00", "HYT01", "08001", "08S01", "08007", "40001", "40003")
MESSAGES = {
    "HYT00": "Query timeout expired",
    "HYT01": "Connection timeout expired",
    "08S01": "Communication link failure",
    "40001": "Transaction (Process ID 52) was deadlocked on lock resources with another process "
    "and has been chosen as the deadlock victim. Rerun the transaction.",
    "40003": "Statement completion unknown",
    "42000": "Incorrect syntax near 'SELEC'.",
    "HY008": "Operation canceled",
    "S1T00": "Timeout expired",
    "": "General error",
}
NATIVE_ERRORS = {"40001": 1205, "42000": 102}


class FakeHandle:
    """Stand in for a native statement handle. Records whether it was freed."""

    def __init__(self, number):
        self.number = number
        self.freed = False

    def free(self):
        self.freed = True

    def _free_checked(self):
        # Cancellation recovery frees the handle through the checked call.
        self.freed = True

    def _close_cursor(self):
        pass


class FakeConnection:
    """Just enough of Connection for execute(): a native connection that hands out statement
    handles, the query admission state, the autocommit property and the encoding settings
    execute() reads. Its type is not Connection, so execute() takes the Python admission path."""

    def __init__(self, autocommit=True):
        self.closed = False
        self._query_state = QueryConnectionState()
        self.handles = []
        self._conn = SimpleNamespace(alloc_statement_handle=self._alloc)
        self._cursors = set()
        self._native_uuid = None
        self._autocommit = autocommit
        self.autocommit_error = None
        self.autocommit_reads = 0
        # Number of the handle whose allocation fails, as it would on a dead link; None for
        # never.
        self.fail_alloc_at = None

    def _alloc(self):
        number = len(self.handles) + 1
        if number == self.fail_alloc_at:
            raise RuntimeError("SQLSTATE:08S01:Communication link failure")
        handle = FakeHandle(number)
        self.handles.append(handle)
        return handle

    @property
    def autocommit(self):
        self.autocommit_reads += 1
        if self.autocommit_error is not None:
            raise self.autocommit_error
        return self._autocommit

    def getencoding(self):
        return {"encoding": "utf-16le", "ctype": ConstantsDDBC.SQL_WCHAR.value}


class FakeNative:
    """Stand in for the native execute and diagnostic functions used by execute().

    Both execute entry points fail ``failures`` times with ``sqlstate`` and then succeed. The
    direct entry point returns SQL_ERROR, which check_error turns into the mapped error. The
    prepared one reads the diagnostics and raises the mapped error itself, with the
    "Executing parameters" prefix, as the native execute does; ``raised`` keeps those errors.
    Every call records the handle, the parameter list object, a snapshot of the values in it,
    the input sizes, the is_stmt_prepared list object and the prepare flag, so a test can
    assert exactly what each attempt was given. Like the native type detector, the fake
    rewrites the Decimal and UUID slots of the list it was handed in place, so a list reused on
    a later attempt would show up as str values in that attempt's snapshot. It also calls
    ``isoformat("microseconds")`` on a ``datetime.time`` slot, as the native detector does, so
    an override on a time subclass runs inside the native call. Like the native execute, it
    refuses a statement that is neither prepared nor asked to be, and marks the statement
    prepared before running it. A parameterless statement goes to the direct entry point, which
    never prepares. The diagnostic fake records the handle of every read.
    """

    def __init__(self, failures=0, sqlstate="40001"):
        self.failures = failures
        self.sqlstate = sqlstate
        self.calls = []
        self.raised = []
        # The rows each execution read from every TVP it was given, as the native binder does.
        self.rows_sent = []
        self.check_error_calls = 0
        self.check_error_handles = []
        # Index, counting from 1, of the call that raises instead of failing with a SQLSTATE;
        # None for never. It raises ``raise_error``, or a RuntimeError when that is None.
        self.raise_on_call = None
        self.raise_error = None

    def install(self, monkeypatch):
        bindings = mssql_python.cursor.ddbc_bindings
        monkeypatch.setattr(bindings, "DDBCSQLExecute", self.execute)
        monkeypatch.setattr(bindings, "DDBCSQLExecDirect", self.exec_direct)
        monkeypatch.setattr(bindings, "DDBCSQLCheckError", self.check_error)
        monkeypatch.setattr(bindings, "DDBCSQLResetStmt", lambda hstmt: SQL_SUCCESS)
        monkeypatch.setattr(bindings, "DDBCSQLRowCount", lambda hstmt: 1)
        monkeypatch.setattr(bindings, "DDBCSQLDescribeCol", lambda hstmt, metadata: None)
        return self

    def execute(
        self, hstmt, operation, params, input_sizes, is_stmt_prepared, use_prepare, encoding
    ):
        self._record(hstmt, params, input_sizes, is_stmt_prepared, use_prepare)
        for i, value in enumerate(params):
            if isinstance(value, (decimal.Decimal, uuid.UUID)):
                params[i] = str(value)
            elif isinstance(value, datetime.time):
                params[i] = value.isoformat("microseconds")
            elif isinstance(value, TableValuedParameter):
                self.rows_sent.append(list(value.rows))
        if not is_stmt_prepared[0]:
            if not use_prepare:
                raise RuntimeError("Cannot execute unprepared statement")
            is_stmt_prepared[0] = True
        if self._outcome() == SQL_ERROR:
            info = self.check_error(ConstantsDDBC.SQL_HANDLE_STMT.value, hstmt, SQL_ERROR)
            try:
                raise_exception(
                    info.sqlState,
                    "Executing parameters: " + info.ddbcErrorMsg,
                    native_error=info.nativeError,
                )
            except Exception as e:
                self.raised.append(e)
                raise
        return SQL_SUCCESS

    def exec_direct(self, hstmt, operation):
        self._record(hstmt, [], None, None, None)
        return self._outcome()

    def _record(self, hstmt, params, input_sizes, is_stmt_prepared, use_prepare):
        self.calls.append(
            SimpleNamespace(
                hstmt=hstmt,
                params=params,
                values=list(params),
                input_sizes=input_sizes,
                is_stmt_prepared=is_stmt_prepared,
                use_prepare=use_prepare,
            )
        )
        if len(self.calls) == self.raise_on_call:
            if self.raise_error is not None:
                raise self.raise_error
            raise RuntimeError("native layer raised")

    def _outcome(self):
        return SQL_ERROR if len(self.calls) <= self.failures else SQL_SUCCESS

    def check_error(self, handle_type, handle, ret):
        self.check_error_calls += 1
        self.check_error_handles.append(handle)
        return SimpleNamespace(
            sqlState=self.sqlstate,
            ddbcErrorMsg=DRIVER_PREFIX + MESSAGES[self.sqlstate],
            nativeError=NATIVE_ERRORS.get(self.sqlstate, 0),
        )


def make_cursor(connection=None, retry_policy=None):
    """Build a Cursor without __init__, as test_004_cursor.py does, with what execute() reads.

    The retry policy attribute is set only when a policy is given, so a cursor built here
    without one also proves that execute() tolerates the attribute being absent.
    """
    connection = FakeConnection() if connection is None else connection
    cur = Cursor.__new__(Cursor)
    cur.closed = False
    cur._query_slot = QuerySlot()
    cur._connection = connection
    cur._timeout = 0
    cur._executing = False
    cur._inputsizes = None
    cur._json_output = "text"
    cur._procedure_results = None
    cur._procedure_rows = None
    cur.hstmt = connection._conn.alloc_statement_handle()
    cur.is_stmt_prepared = [False]
    cur.messages = []
    cur.last_executed_stmt = ""
    cur.description = None
    cur.rowcount = -1
    cur._clear_rownumber()
    if retry_policy is not None:
        cur._retry_policy = retry_policy
    return cur


def connection_stub():
    """A Connection shaped mock with the attributes cursor() and Cursor.__init__ read."""
    conn = MagicMock(spec=Connection)
    conn._closed = False
    conn.closed = False
    conn._query_state = QueryConnectionState()
    conn._timeout = 0
    conn._cursors = set()
    conn._native_uuid = None
    conn._converters_generation = 0
    conn._decoding_generation = 0
    settings = {"encoding": "utf-16le", "ctype": ConstantsDDBC.SQL_WCHAR.value}
    conn.getencoding.return_value = settings
    conn.getdecoding.return_value = settings
    conn._conn = MagicMock()
    return conn


def retry_lines(driver_log, level=None):
    """The log lines statement retry writes, optionally only those at one level."""
    messages = [(record.levelno, record.getMessage()) for record in driver_log.records]
    return [
        msg
        for levelno, msg in messages
        if ("Statement attempt" in msg or "Statement failed" in msg)
        and (level is None or levelno == level)
    ]


@pytest.fixture(autouse=True)
def sleeps(monkeypatch):
    """Replace the retry module's wait with a recorder so no test ever waits.

    Like the real wait once its delay is over, it reports whether cancel() released the lock.
    """
    recorded = []

    def wait(wake, delay):
        recorded.append(delay)
        return wake.acquire(blocking=False)

    monkeypatch.setattr(mssql_python.retry, "_wait", wait)
    return recorded


@pytest.fixture(autouse=True)
def steady_random(monkeypatch):
    """Pin the jitter source so no delay can depend on the random source."""
    monkeypatch.setattr(mssql_python.retry, "_random", lambda: 0.5)


@pytest.fixture(autouse=True)
def statement_operation(monkeypatch):
    """Stand in for the native statement operation execute() runs under, as test_004 does.

    The native one only accepts a real statement handle, and these tests use fake ones.
    """
    operation = MagicMock()
    operation.return_value.finish.return_value = False
    monkeypatch.setattr(mssql_python.cursor.ddbc_bindings, "_StatementOperation", operation)
    return operation


class LatchingOperation:
    """Stand in for the native statement operation, with the request latch it keeps.

    While no ODBC call runs, as during a retry delay, cancel() only records the request, and
    finish() reports it so the operation recovers the cursor as any cancelled one does.
    """

    def __init__(self, hstmt):
        self.hstmt = hstmt
        self.requested = False
        self.finished = False
        self.failed = False

    def bind(self, hstmt):
        self.hstmt = hstmt

    def cancel(self):
        if not self.finished:
            self.requested = True

    def finish(self):
        self.finished = True
        return self.requested


def held_lock():
    """A lock as execute() makes it for a retry delay: held until cancel() releases it."""
    lock = threading.Lock()
    lock.acquire()
    return lock


@pytest.fixture
def operations(monkeypatch):
    """Run each execute() under a LatchingOperation and return every one made, in order."""
    made = []

    def make(hstmt):
        made.append(LatchingOperation(hstmt))
        return made[-1]

    monkeypatch.setattr(mssql_python.cursor.ddbc_bindings, "_StatementOperation", make)
    return made


@pytest.fixture
def native(monkeypatch):
    """Install a FakeNative in place of the native execute and diagnostic functions."""
    return FakeNative().install(monkeypatch)


@pytest.fixture
def driver_log(caplog, monkeypatch):
    """Capture what the driver logger emits, down to debug level, for one test.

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


@pytest.fixture
def raised(monkeypatch):
    """Record every exception check_error raises inside execute(), to assert identity later."""
    real_check_error = mssql_python.cursor.check_error
    seen = []

    def recording_check_error(*args):
        try:
            real_check_error(*args)
        except Exception as e:
            seen.append(e)
            raise

    monkeypatch.setattr(mssql_python.cursor, "check_error", recording_check_error)
    return seen


def test_no_policy_makes_a_single_attempt_and_raises_as_before(native, sleeps, driver_log):
    native.failures = 1
    native.sqlstate = "HYT00"
    cur = make_cursor()
    assert not hasattr(cur, "_retry_policy")
    with pytest.raises(OperationalError) as exc_info:
        cur.execute("SELECT 1")
    # No lock for cancel() to release is made when no retry can happen.
    assert not hasattr(cur, "_retry_wake")
    assert len(native.calls) == 1
    # Only check_error reads the diagnostics.
    assert native.check_error_calls == 1
    assert type(exc_info.value) is OperationalError
    assert exc_info.value.driver_error == "Timeout expired"
    assert "Query timeout expired" in exc_info.value.ddbc_error
    assert sleeps == []
    warnings = [r.getMessage() for r in driver_log.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1 and "Execute failed, resetting cursor" in warnings[0]
    assert retry_lines(driver_log) == []
    assert cur._connection.autocommit_reads == 0
    # The failed handle was released and a fresh one allocated, as before.
    assert cur._connection.handles[0].freed
    assert cur.hstmt is cur._connection.handles[1]


def test_policy_with_no_failure_is_a_single_attempt_without_a_diagnostic_read(native, sleeps):
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=3, jitter=False))
    assert cur.execute("SELECT 1") is cur
    assert len(native.calls) == 1
    assert native.check_error_calls == 0
    assert sleeps == []


def test_policy_of_one_attempt_adds_no_diagnostic_read(native, sleeps, driver_log):
    native.failures = 1
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=1))
    with pytest.raises(OperationalError):
        cur.execute("SELECT 1")
    assert len(native.calls) == 1
    assert native.check_error_calls == 1
    assert cur._connection.autocommit_reads == 0
    assert retry_lines(driver_log) == []


def test_policy_on_cursor_retries_a_parameterless_statement(native, sleeps):
    native.failures = 2
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=3, jitter=False))
    cur.execute("DELETE FROM queue WHERE done = 1")
    assert len(native.calls) == 3
    assert sleeps == [1.0, 2.0]
    # A parameterless statement goes to the direct entry point on every attempt, on the handle
    # current at the time.
    assert all(call.is_stmt_prepared is None for call in native.calls)
    handles = cur._connection.handles
    assert [call.hstmt for call in native.calls] == handles[:3]
    assert handles[0].freed and handles[1].freed and not handles[2].freed
    assert cur.hstmt is handles[2]
    assert cur.is_stmt_prepared == [False]
    assert cur.last_executed_stmt == "DELETE FROM queue WHERE done = 1"
    # Autocommit is read before each delay and again after it.
    assert cur._connection.autocommit_reads == 4


def test_retry_after_plan_reuse_prepares_again_on_the_fresh_handle(native, sleeps):
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=2, jitter=False))
    sql = "UPDATE t SET n = n + 1 WHERE id = ?"
    cur.execute(sql, 7)
    assert [call.use_prepare for call in native.calls] == [True]
    # The same SQL again reuses the prepared plan, so the first attempt asks for no prepare.
    # It fails; the retry runs on a fresh handle, where the plan is gone, so it prepares.
    native.failures = 2
    cur.execute(sql, 7)
    assert [call.use_prepare for call in native.calls] == [True, False, True]
    first_handle, retry_handle = native.calls[1].hstmt, native.calls[2].hstmt
    assert first_handle is not retry_handle and first_handle.freed
    assert native.calls[2].is_stmt_prepared is cur.is_stmt_prepared
    assert cur.is_stmt_prepared == [True]
    assert sleeps == [1.0]


def test_each_attempt_binds_a_fresh_copy_of_the_original_parameters(native, sleeps):
    native.failures = 2
    amount = decimal.Decimal("100.50")
    row_id = uuid.uuid4()
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=3, jitter=False))
    cur.execute("UPDATE t SET amount = ? WHERE id = ?", amount, row_id)
    assert len(native.calls) == 3
    assert sleeps == [1.0, 2.0]
    for call in native.calls:
        assert call.values[0] is amount and call.values[1] is row_id
        # The fake rewrote the list it was given, as the native detector does, so a reused
        # list would have arrived here holding these strings instead of the originals.
        assert call.params == [str(amount), str(row_id)]
    assert len({id(call.params) for call in native.calls}) == 3


def id_list(rows):
    """A one column TVP of ints over ``rows``."""
    return TableValuedParameter("dbo.IdList", [("id", ConstantsDDBC.SQL_INTEGER.value)], rows)


def test_tvp_rows_from_a_list_are_sent_again_on_a_retry(native, sleeps):
    native.failures = 1
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=2, jitter=False))
    cur.execute("EXEC dbo.load_ids ?", id_list([(1,), (2,)]))
    assert len(native.calls) == 2
    assert sleeps == [1.0]
    assert native.rows_sent == [[(1,), (2,)], [(1,), (2,)]]


def test_tvp_rows_from_an_iterator_are_never_retried(native, sleeps, driver_log):
    native.failures = 1
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=2, jitter=False))
    with pytest.raises(OperationalError) as exc_info:
        cur.execute("EXEC dbo.load_ids ?", id_list(iter([(1,), (2,)])))
    assert exc_info.value is native.raised[0]
    # The first attempt consumed the rows, so a retry would have sent an empty table.
    assert native.rows_sent == [[(1,), (2,)]]
    assert len(native.calls) == 1
    assert sleeps == []
    assert cur._connection.autocommit_reads == 0
    debug = retry_lines(driver_log, logging.DEBUG)
    assert len(debug) == 1 and "reads its rows from an iterator" in debug[0]
    assert retry_lines(driver_log, logging.WARNING) == []


def test_input_sizes_reach_every_attempt_and_are_cleared_after(native, sleeps):
    native.failures = 1
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=2, jitter=False))
    cur.setinputsizes([(ConstantsDDBC.SQL_DECIMAL.value, 18, 4)])
    sizes = cur._inputsizes
    cur.execute("INSERT INTO t (amount) VALUES (?)", decimal.Decimal("100.50"))
    assert [call.input_sizes for call in native.calls] == [sizes, sizes]
    assert native.calls[1].input_sizes is sizes
    # Cleared once, after the statement finally succeeded, as for any execute().
    assert cur._inputsizes is None


def test_autocommit_off_raises_at_once_and_says_why(native, sleeps, driver_log):
    native.failures = 1
    connection = FakeConnection(autocommit=False)
    cur = make_cursor(connection, RetryPolicy(max_attempts=3, jitter=False))
    with pytest.raises(OperationalError) as exc_info:
        cur.execute("UPDATE t SET n = n + 1")
    assert len(native.calls) == 1
    assert sleeps == []
    assert exc_info.value.driver_error == "Serialization failure"
    assert connection.autocommit_reads == 1
    debug = retry_lines(driver_log, logging.DEBUG)
    assert len(debug) == 1
    assert "attempt 1 of 3" in debug[0] and "40001" in debug[0]
    assert "autocommit is off" in debug[0]
    assert retry_lines(driver_log, logging.WARNING) == []


@pytest.mark.parametrize("value", [1, "on", MagicMock()], ids=["one", "text", "mock"])
def test_autocommit_must_read_exactly_true(native, sleeps, driver_log, value):
    # Fail closed: only the bool True allows a retry, not any value that merely tests true.
    native.failures = 1
    connection = FakeConnection(autocommit=value)
    cur = make_cursor(connection, RetryPolicy(max_attempts=3, jitter=False))
    with pytest.raises(OperationalError):
        cur.execute("SELECT 1")
    assert len(native.calls) == 1
    assert sleeps == []
    assert connection.autocommit_reads == 1
    debug = retry_lines(driver_log, logging.DEBUG)
    assert len(debug) == 1 and "autocommit is off" in debug[0]
    assert retry_lines(driver_log, logging.WARNING) == []


@pytest.mark.parametrize("sqlstate", ["08S01", "40003", "HYT01"])
def test_connection_lost_codes_are_not_retried_on_the_same_connection(
    native, sleeps, driver_log, sqlstate
):
    policy = RetryPolicy(max_attempts=3, jitter=False)
    assert policy.is_retriable(sqlstate)
    native.failures = 1
    native.sqlstate = sqlstate
    connection = FakeConnection()
    cur = make_cursor(connection, policy)
    with pytest.raises(OperationalError) as exc_info:
        cur.execute("SELECT 1")
    assert len(native.calls) == 1
    assert sleeps == []
    assert (
        exc_info.value.driver_error
        == {
            "08S01": "Communication link failure",
            "40003": "Statement completion unknown",
            "HYT01": "Connection timeout expired",
        }[sqlstate]
    )
    # Refused before the autocommit read, a native call that a dead link could not answer.
    assert connection.autocommit_reads == 0
    debug = retry_lines(driver_log, logging.DEBUG)
    assert len(debug) == 1 and "never retried on the same connection" in debug[0]


@pytest.mark.parametrize("sqlstate", THE_SEVEN)
def test_is_retriable_on_same_connection_for_each_default_code(sqlstate):
    policy = RetryPolicy()
    expected = sqlstate in ("HYT00", "40001")
    assert policy.is_retriable(sqlstate)
    assert policy.is_retriable_on_same_connection(sqlstate) is expected
    assert policy.is_retriable_on_same_connection(sqlstate.lower()) is expected


def test_is_retriable_on_same_connection_with_a_custom_set():
    policy = RetryPolicy(retriable_sqlstates={"08004", "40001", "42000"})
    assert policy.is_retriable("08004")
    assert not policy.is_retriable_on_same_connection("08004")
    assert policy.is_retriable_on_same_connection("40001")
    assert policy.is_retriable_on_same_connection("42000")
    # Not in the custom set, so not retriable at either scope.
    assert not policy.is_retriable_on_same_connection("HYT00")
    for sqlstate in (None, "", "08S0", "40001x"):
        assert not policy.is_retriable_on_same_connection(sqlstate)
    # Of the default set, exactly HYT00 and 40001 survive the same connection filter.
    survivors = {
        code
        for code in DEFAULT_RETRIABLE_SQLSTATES
        if RetryPolicy().is_retriable_on_same_connection(code)
    }
    assert survivors == {"HYT00", "40001"}


@pytest.mark.parametrize(
    "sqlstate, native_error, codes, expected",
    [
        ("42000", 1222, None, True),
        ("HY000", 1222, None, True),
        ("42000", 102, None, False),
        ("42000", None, None, False),
        ("42000", 1222, {"HYT00"}, True),
        ("42000", 1222, {"40001"}, False),
        ("42000", 1222, set(), False),
        ("08S01", 1222, None, False),
        ("HYT01", 1222, None, False),
        ("40003", 1222, None, False),
        ("HY008", 1222, None, False),
        (None, 1222, None, False),
    ],
)
def test_lock_timeout_classification_respects_timeout_selection_and_safety_filters(
    sqlstate, native_error, codes, expected
):
    policy = RetryPolicy(retriable_sqlstates=codes)
    assert policy.is_retriable_on_same_connection(sqlstate, native_error) is expected
    # Native lock timeout classification is statement-only, not a broader SQLSTATE retry.
    assert not policy.is_retriable("42000")


@pytest.mark.parametrize("native_error", [10928, 10929, 40197, 40501, 40613, 49918, 49919, 49920])
@pytest.mark.parametrize("sqlstate", ["42000", "HY000", "HYT00", "40001"])
def test_azure_native_errors_require_a_fresh_connection_even_with_custom_sqlstates(
    native_error, sqlstate
):
    assert not RetryPolicy().is_retriable_on_same_connection(sqlstate, native_error)
    assert not RetryPolicy(retriable_sqlstates={sqlstate}).is_retriable_on_same_connection(
        sqlstate, native_error
    )


@pytest.mark.parametrize("parameters", [(), (2,)], ids=["direct", "prepared"])
@pytest.mark.parametrize("sqlstate", ["42000", "HYT00", "40001"])
@pytest.mark.parametrize("custom_policy", [False, True], ids=["default", "custom"])
def test_azure_statement_errors_are_not_replayed_or_reconnected(
    native, sleeps, raised, monkeypatch, driver_log, parameters, sqlstate, custom_policy
):
    native.failures = 1
    native.sqlstate = sqlstate
    monkeypatch.setitem(NATIVE_ERRORS, sqlstate, 40501)
    connection = FakeConnection()
    policy = RetryPolicy(max_attempts=3, retriable_sqlstates={sqlstate} if custom_policy else None)
    cur = make_cursor(connection, policy)
    with pytest.raises(DatabaseError) as caught:
        cur.execute("SELECT ?" if parameters else "SELECT 2", *parameters)
    assert caught.value is (native.raised if parameters else raised)[0]
    assert caught.value.sqlstate == sqlstate
    assert caught.value.native_error == 40501
    assert len(native.calls) == 1
    assert connection.autocommit_reads == 0
    assert sleeps == []
    debug = retry_lines(driver_log, logging.DEBUG)
    assert len(debug) == 1 and "never retried on the same connection" in debug[0]


@pytest.mark.parametrize("parameters", [(), (2,)], ids=["direct", "prepared"])
def test_azure_error_on_a_later_attempt_stops_statement_retries(
    native, sleeps, raised, monkeypatch, parameters
):
    native.failures = 2
    native.sqlstate = "HYT00"
    original_check_error = native.check_error

    def check_error(*args):
        info = original_check_error(*args)
        info.nativeError = 0 if len(native.calls) == 1 else 40501
        return info

    monkeypatch.setattr(native, "check_error", check_error)
    native.install(monkeypatch)
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=3, jitter=False))

    with pytest.raises(OperationalError) as caught:
        cur.execute("SELECT ?" if parameters else "SELECT 2", *parameters)

    errors = native.raised if parameters else raised
    assert len(native.calls) == 2
    assert sleeps == [1.0]
    assert errors[0].sqlstate == caught.value.sqlstate == "HYT00"
    assert errors[0].native_error == 0
    assert caught.value is errors[1]
    assert caught.value.native_error == 40501


@pytest.mark.parametrize(
    "sql, parameters",
    [
        pytest.param("UPDATE t SET n = 2", (), id="direct"),
        pytest.param("UPDATE t SET n = ?", (2,), id="prepared"),
    ],
)
@pytest.mark.parametrize(
    "autocommit, codes, expected_calls",
    [(True, None, 2), (False, None, 1), (True, {"40001"}, 1)],
)
def test_native_lock_timeout_uses_the_statement_retry_guards(
    native, sleeps, raised, monkeypatch, sql, parameters, autocommit, codes, expected_calls
):
    native.failures = 1
    native.sqlstate = "42000"
    monkeypatch.setitem(NATIVE_ERRORS, "42000", 1222)
    monkeypatch.setitem(MESSAGES, "42000", "Lock request time out period exceeded.")
    connection = FakeConnection(autocommit=autocommit)
    cur = make_cursor(
        connection, RetryPolicy(max_attempts=2, jitter=False, retriable_sqlstates=codes)
    )
    if expected_calls == 2:
        cur.execute(sql, *parameters)
    else:
        with pytest.raises(ProgrammingError) as exc_info:
            cur.execute(sql, *parameters)
        assert exc_info.value is (raised if not parameters else native.raised)[0]
        assert exc_info.value.sqlstate == "42000" and exc_info.value.native_error == 1222
    assert len(native.calls) == expected_calls
    assert sleeps == ([1.0] if expected_calls == 2 else [])


def test_policy_does_not_retry_a_code_it_does_not_list(native, sleeps, driver_log):
    native.failures = 1
    native.sqlstate = "42000"
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=3, jitter=False))
    with pytest.raises(ProgrammingError):
        cur.execute("SELEC 1")
    assert len(native.calls) == 1
    assert sleeps == []
    assert cur._connection.autocommit_reads == 0
    assert retry_lines(driver_log) == []


@pytest.mark.parametrize("prepared", [False, True], ids=["direct", "prepared"])
def test_result_advancement_failure_never_retries_successful_execution(
    native, sleeps, monkeypatch, prepared
):
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=3, jitter=False))

    def failed_advancement(self):
        self._skipped_rowcounts = [1]
        raise_exception("HYT00", DRIVER_PREFIX + "Query timeout expired")

    monkeypatch.setattr(Cursor, "_skip_non_query_results", failed_advancement)
    with pytest.raises(OperationalError) as caught:
        if prepared:
            cur.execute("UPDATE t SET n = ?; SELECT n FROM t", 2, skip_non_query_results=True)
        else:
            cur.execute("UPDATE t SET n = 2; SELECT n FROM t", skip_non_query_results=True)
    assert caught.value.sqlstate == "HYT00"
    assert len(native.calls) == 1
    assert sleeps == []
    assert cur.skipped_rowcounts == (1,)
    assert cur.description is None and cur.rowcount == -1
    assert cur.last_executed_stmt == ""
    cur.execute("SELECT 1")
    assert len(native.calls) == 2


@pytest.mark.parametrize(
    "sql, parameters",
    [pytest.param("SELECT 1", (), id="direct"), pytest.param("SELECT ?", (1,), id="prepared")],
)
def test_exhaustion_raises_the_mapped_type_after_the_last_attempt(
    native, sleeps, driver_log, raised, sql, parameters
):
    native.failures = 3
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=3, jitter=False))
    with pytest.raises(OperationalError) as exc_info:
        cur.execute(sql, *parameters)
    assert len(native.calls) == 3
    assert sleeps == [1.0, 2.0]
    # The last attempt's own error, unchanged, whichever call raised it.
    assert exc_info.value is (raised if not parameters else native.raised)[-1]
    assert type(exc_info.value) is OperationalError
    assert exc_info.value.driver_error == "Serialization failure"
    assert exc_info.value.sqlstate == "40001"
    assert exc_info.value.native_error == 1205
    assert "deadlock victim" in exc_info.value.ddbc_error
    assert ("Executing parameters" in exc_info.value.ddbc_error) is bool(parameters)
    # Each failure is read once, on the handle that failed, before _reset_cursor replaces it.
    handles = cur._connection.handles
    assert native.check_error_handles == handles[:3]
    warnings = retry_lines(driver_log, logging.WARNING)
    assert len(warnings) == 3
    assert "attempt 1 of 3" in warnings[0] and "1.00 seconds" in warnings[0]
    assert "attempt 2 of 3" in warnings[1] and "2.00 seconds" in warnings[1]
    assert "attempt 3 of 3" in warnings[2] and "attempt limit" in warnings[2]
    assert "40001" in warnings[2]
    # Every failed handle was released and the cursor holds a fresh one.
    assert len(handles) == 4
    assert all(handle.freed for handle in handles[:3]) and cur.hstmt is handles[3]


def test_a_different_failure_after_a_retry_logs_the_give_up(
    native, sleeps, driver_log, monkeypatch
):
    native.failures = 2
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=3, jitter=False))

    def syntax_error_after_first_sleep(wake, delay):
        sleeps.append(delay)
        native.sqlstate = "42000"

    monkeypatch.setattr(mssql_python.retry, "_wait", syntax_error_after_first_sleep)
    with pytest.raises(ProgrammingError):
        cur.execute("SELECT 1")
    assert len(native.calls) == 2
    assert sleeps == [1.0]
    warnings = retry_lines(driver_log, logging.WARNING)
    assert len(warnings) == 2
    assert "attempt 2 of 3" in warnings[1] and "42000" in warnings[1]
    assert "does not list the SQLSTATE" in warnings[1]


def test_native_error_on_a_retry_keeps_its_type_and_logs_the_give_up(native, sleeps, driver_log):
    native.failures = 1
    native.raise_on_call = 2
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=3, jitter=False))
    with pytest.raises(RuntimeError, match="native layer raised"):
        cur.execute("SELECT 1")
    assert len(native.calls) == 2
    assert sleeps == [1.0]
    warnings = retry_lines(driver_log, logging.WARNING)
    assert len(warnings) == 2
    assert "attempt 2 of 3" in warnings[1] and "SQLSTATE none" in warnings[1]
    assert "RuntimeError" in warnings[1]


def test_native_error_on_the_first_attempt_is_raised_as_before(native, sleeps, driver_log):
    native.raise_on_call = 1
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=3, jitter=False))
    with pytest.raises(RuntimeError, match="native layer raised"):
        cur.execute("SELECT 1")
    assert len(native.calls) == 1
    assert sleeps == []
    assert retry_lines(driver_log) == []
    # Reset like any failed execute, exactly as without a policy.
    assert cur._connection.handles[0].freed
    assert cur.hstmt is cur._connection.handles[1]


class RuntimeErrorWithASqlstate(RuntimeError):
    """Not an error the driver raised, though it carries a SQLSTATE the policy lists."""

    sqlstate = "40001"


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(TypeError("a parameter could not be converted"), id="TypeError"),
        pytest.param(KeyboardInterrupt(), id="KeyboardInterrupt"),
        pytest.param(RuntimeErrorWithASqlstate("not a driver error"), id="sqlstate_attribute"),
        pytest.param(
            OperationalError("Raised by other code", "", sqlstate="HYT00"),
            id="driver_class_not_from_diagnostics",
        ),
    ],
)
@pytest.mark.parametrize(
    "sql, parameters",
    [pytest.param("SELECT 1", (), id="direct"), pytest.param("SELECT ?", (1,), id="prepared")],
)
def test_only_errors_the_driver_raised_are_retried(
    native, sleeps, driver_log, error, sql, parameters
):
    # The SQLSTATE that is checked comes only from an error the driver raised for this
    # statement; any other exception, even a driver exception class that carries a SQLSTATE
    # the policy lists, is raised at once after the usual reset.
    native.raise_on_call = 1
    native.raise_error = error
    connection = FakeConnection()
    cur = make_cursor(connection, RetryPolicy(max_attempts=3, jitter=False))
    with pytest.raises(type(error)) as exc_info:
        cur.execute(sql, *parameters)
    assert exc_info.value is error
    assert len(native.calls) == 1
    assert sleeps == []
    assert connection.autocommit_reads == 0
    assert retry_lines(driver_log) == []
    assert connection.handles[0].freed


@pytest.mark.parametrize("sqlstate, native_error", [("HYT00", None), ("42000", 1222)])
def test_driver_exception_from_a_conversion_callback_is_not_retried(
    native, sleeps, driver_log, sqlstate, native_error
):
    # The native type detector calls isoformat on a time parameter inside the native execute,
    # and an exception the callback raises leaves that call unchanged. This one carries a
    # SQLSTATE the policy lists, but the driver did not build it from a diagnostic record.
    error = OperationalError(
        "Raised by isoformat", "", sqlstate=sqlstate, native_error=native_error
    )
    calls = []

    class TimeoutFromIsoformat(datetime.time):
        def isoformat(self, timespec="auto"):
            calls.append(timespec)
            raise error

    connection = FakeConnection()
    cur = make_cursor(connection, RetryPolicy(max_attempts=3, jitter=False))
    with pytest.raises(OperationalError) as exc_info:
        cur.execute("SELECT ?", TimeoutFromIsoformat(1, 2, 3))
    assert exc_info.value is error and exc_info.value.sqlstate == sqlstate
    assert calls == ["microseconds"]
    assert len(native.calls) == 1
    assert sleeps == []
    assert connection.autocommit_reads == 0
    assert retry_lines(driver_log) == []
    assert connection.handles[0].freed


def test_failure_of_another_statement_run_by_a_callback_is_not_retried(
    native, sleeps, driver_log, raised
):
    # This callback runs a query on another connection, and that query's timeout escapes it.
    # The driver built that error from a diagnostic record, but for the other statement, so it
    # loses the mark as it leaves that statement's execute() and the statement that ran the
    # callback is not retried.
    native.failures = 2
    native.sqlstate = "HYT00"
    other = make_cursor()
    calls = []

    class LookupInIsoformat(datetime.time):
        def isoformat(self, timespec="auto"):
            calls.append(timespec)
            other.execute("SELECT 1")
            return super().isoformat(timespec)

    connection = FakeConnection()
    cur = make_cursor(connection, RetryPolicy(max_attempts=3, jitter=False))
    with pytest.raises(OperationalError) as exc_info:
        cur.execute("SELECT ?", LookupInIsoformat(1, 2, 3))
    assert exc_info.value is raised[0] and exc_info.value.sqlstate == "HYT00"
    assert calls == ["microseconds"]
    assert [call.hstmt for call in native.calls] == [
        connection.handles[0],
        other._connection.handles[0],
    ]
    assert sleeps == []
    assert connection.autocommit_reads == 0
    assert retry_lines(driver_log) == []


def test_failed_row_read_of_another_statement_in_a_callback_is_not_retried(
    native, sleeps, driver_log
):
    # The native fetch path reads a later row without the operation wrapper and hands a failed
    # read to _complete_fetchone, as this callback does for a lookup it is iterating. That
    # timeout belongs to the lookup, so the statement that ran the callback is not retried.
    native.sqlstate = "HYT00"
    other = make_cursor()
    calls = []

    class LookupInIsoformat(datetime.time):
        def isoformat(self, timespec="auto"):
            calls.append(timespec)
            other._complete_fetchone([], SQL_ERROR)
            return super().isoformat(timespec)

    connection = FakeConnection()
    cur = make_cursor(connection, RetryPolicy(max_attempts=3, jitter=False))
    with pytest.raises(OperationalError) as exc_info:
        cur.execute("SELECT ?", LookupInIsoformat(1, 2, 3))
    assert exc_info.value.sqlstate == "HYT00"
    assert native.check_error_handles == [other.hstmt]
    assert calls == ["microseconds"]
    assert len(native.calls) == 1
    assert sleeps == []
    assert retry_lines(driver_log) == []


def test_driver_error_for_an_unmapped_sqlstate_is_retried_when_listed(native, sleeps, raised):
    # For a code it does not map, the driver raises a DatabaseError built from the same
    # diagnostic record, so a policy that lists the code still retries it.
    native.failures = 1
    native.sqlstate = "S1T00"
    policy = RetryPolicy(max_attempts=2, jitter=False, retriable_sqlstates={"S1T00"})
    cur = make_cursor(retry_policy=policy)
    cur.execute("SELECT 1")
    assert type(raised[0]) is DatabaseError and raised[0].sqlstate == "S1T00"
    assert len(native.calls) == 2
    assert sleeps == [1.0]


@pytest.mark.parametrize(
    "sql, parameters",
    [pytest.param("SELECT 1", (), id="direct"), pytest.param("SELECT ?", (1,), id="prepared")],
)
def test_driver_error_without_a_sqlstate_is_not_retried(
    native, sleeps, driver_log, raised, sql, parameters
):
    native.failures = 1
    native.sqlstate = ""
    connection = FakeConnection()
    cur = make_cursor(connection, RetryPolicy(max_attempts=3, jitter=False))
    with pytest.raises(DatabaseError) as exc_info:
        cur.execute(sql, *parameters)
    assert exc_info.value is (raised if not parameters else native.raised)[0]
    assert exc_info.value.sqlstate is None
    assert len(native.calls) == 1
    assert sleeps == []
    assert connection.autocommit_reads == 0
    assert retry_lines(driver_log) == []


def test_parameterized_failure_is_retried_on_a_fresh_prepared_handle(native, sleeps, driver_log):
    # The native execute raises the mapped error for a parameterized statement and releases
    # the handle itself; the retry reads the SQLSTATE from that error.
    native.failures = 1
    native.sqlstate = "HYT00"
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=2, jitter=False))
    cur.execute("SELECT * FROM t WHERE id = ?", 7)
    assert len(native.calls) == 2
    assert sleeps == [1.0]
    handles = cur._connection.handles
    assert [call.hstmt for call in native.calls] == handles[:2]
    assert handles[0].freed and cur.hstmt is handles[1]
    assert [call.use_prepare for call in native.calls] == [True, True]
    assert cur.is_stmt_prepared == [True]
    assert native.check_error_handles == [handles[0]]
    warnings = retry_lines(driver_log, logging.WARNING)
    assert len(warnings) == 1 and "attempt 1 of 2 failed with SQLSTATE HYT00" in warnings[0]


def test_jittered_delays_are_used_when_retrying(native, sleeps, monkeypatch):
    monkeypatch.setattr(mssql_python.retry, "_random", lambda: 0.25)
    native.failures = 2
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=3))
    cur.execute("SELECT 1")
    assert sleeps == [0.25, 0.5]


def test_close_during_the_delay_is_refused_and_the_retry_runs(native, sleeps, monkeypatch):
    native.failures = 1
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=3, jitter=False))
    refused = []

    def close_while_sleeping(wake, delay):
        sleeps.append(delay)
        with pytest.raises(ProgrammingError) as exc_info:
            cur.close()
        refused.append(exc_info.value)

    monkeypatch.setattr(mssql_python.retry, "_wait", close_while_sleeping)
    cur.execute("SELECT 1")
    # The execute is still in flight during the delay, so close() is refused like any close
    # during an execute, and the retry goes ahead.
    assert len(refused) == 1
    assert len(native.calls) == 2
    assert sleeps == [1.0]
    assert not cur.closed
    cur.close()
    assert cur.closed


def test_cursor_closed_during_the_delay_stops_the_loop(
    native, sleeps, driver_log, raised, monkeypatch
):
    native.failures = 1
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=3, jitter=False))

    def mark_closed_while_sleeping(wake, delay):
        sleeps.append(delay)
        # close() is refused during an execute, but the driver marks every cursor closed when
        # it discards a connection, which the check after the delay still has to honour.
        cur.closed = True

    monkeypatch.setattr(mssql_python.retry, "_wait", mark_closed_while_sleeping)
    with pytest.raises(OperationalError) as exc_info:
        cur.execute("SELECT 1")
    assert len(native.calls) == 1
    assert sleeps == [1.0]
    assert cur.closed
    assert exc_info.value is raised[0]
    # The retry was announced, so the refusal after the delay is a warning too.
    warnings = retry_lines(driver_log, logging.WARNING)
    assert len(warnings) == 2
    assert "the cursor was closed" in warnings[1] and "after the delay" in warnings[1]


def test_autocommit_turned_off_during_the_delay_stops_the_loop(
    native, sleeps, driver_log, raised, monkeypatch
):
    native.failures = 1
    connection = FakeConnection()
    cur = make_cursor(connection, RetryPolicy(max_attempts=3, jitter=False))

    def disable_autocommit_while_sleeping(wake, delay):
        sleeps.append(delay)
        connection._autocommit = False

    monkeypatch.setattr(mssql_python.retry, "_wait", disable_autocommit_while_sleeping)
    with pytest.raises(OperationalError) as exc_info:
        cur.execute("UPDATE t SET n = n + 1")
    assert len(native.calls) == 1
    assert sleeps == [1.0]
    assert exc_info.value is raised[0]
    # Read once before the delay, when it was still on, and once after it.
    assert connection.autocommit_reads == 2
    assert not cur.closed
    warnings = retry_lines(driver_log, logging.WARNING)
    assert len(warnings) == 2
    assert "autocommit is off" in warnings[1] and "after the delay" in warnings[1]


@pytest.mark.parametrize(
    "sql, parameters",
    [pytest.param("SELECT 1", (), id="direct"), pytest.param("SELECT ?", (1,), id="prepared")],
)
@pytest.mark.parametrize(
    "failures, fail_alloc_at, expected_sleeps",
    [
        pytest.param(1, 2, [], id="first_attempt"),
        pytest.param(2, 3, [1.0], id="after_one_retry"),
        pytest.param(3, 4, [1.0, 2.0], id="last_attempt"),
    ],
)
def test_reset_failure_raises_the_statement_error_and_logs_the_give_up(
    native, sleeps, driver_log, raised, sql, parameters, failures, fail_alloc_at, expected_sleeps
):
    native.failures = failures
    connection = FakeConnection()
    # Attempt n runs on handle n. When it fails, _reset_cursor releases that handle and
    # allocates handle n + 1 before the retry decision, and here that allocation fails as it
    # would on a dead link, so the last attempt to run is attempt number ``failures``.
    connection.fail_alloc_at = fail_alloc_at
    cur = make_cursor(connection, RetryPolicy(max_attempts=3, jitter=False))
    with pytest.raises(OperationalError) as exc_info:
        cur.execute(sql, *parameters)
    attempt = failures
    # The failed attempt's own error, not the allocation error, exactly as without a policy.
    assert exc_info.value is (raised if not parameters else native.raised)[-1]
    assert exc_info.value.sqlstate == "40001"
    assert len(native.calls) == attempt
    assert sleeps == expected_sleeps
    # Autocommit is read before and after each delay, and not at all once the reset failed.
    assert connection.autocommit_reads == 2 * (attempt - 1)
    assert len(connection.handles) == attempt
    assert connection.handles[-1].freed and cur.hstmt is None
    messages = [r.getMessage() for r in driver_log.records if r.levelno == logging.WARNING]
    assert sum("Cursor recovery failed" in message for message in messages) == 1
    give_up = (
        f"attempt {attempt} of 3 with SQLSTATE 40001; "
        "not retrying because the cursor could not be reset (RuntimeError)"
    )
    warnings = retry_lines(driver_log, logging.WARNING)
    debug = retry_lines(driver_log, logging.DEBUG)
    if attempt == 1:
        # No retry was announced, so the refusal is a debug line like any other refusal.
        assert warnings == []
        assert len(debug) == 1 and give_up in debug[0]
    else:
        # A warning for each retry, then the give up with the attempt count and the reason.
        assert len(warnings) == attempt
        assert give_up in warnings[-1]
        assert sum("not retrying" in warning for warning in warnings) == 1
        assert debug == []


def test_executemany_row_by_row_fallback_follows_the_cursor_policy(native, sleeps):
    native.failures = 1
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=2, jitter=False))
    # A string past the inline limit is sent as data at execution, which makes executemany()
    # run the rows one at a time through execute(); that call carries the cursor's policy like
    # any other, so the first row's failure is retried.
    big = "x" * (MAX_INLINE_CHAR + 1)
    cur.executemany("INSERT INTO notes (body) VALUES (?)", [(big,), ("short",)])
    assert len(native.calls) == 3
    assert sleeps == [1.0]
    assert [call.values for call in native.calls] == [[big], [big], ["short"]]


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(
            OperationalError(driver_error="Connection operation failed", ddbc_error=""),
            id="mapped",
        ),
        pytest.param(RuntimeError("SQLSTATE:08003:Connection not open"), id="native"),
    ],
)
def test_autocommit_read_failure_fails_closed(native, sleeps, driver_log, raised, error):
    native.failures = 1
    connection = FakeConnection()
    connection.autocommit_error = error
    cur = make_cursor(connection, RetryPolicy(max_attempts=3, jitter=False))
    with pytest.raises(OperationalError) as exc_info:
        cur.execute("SELECT 1")
    # The statement's own failure surfaces, not the error from the guardrail read.
    assert exc_info.value is raised[0]
    assert exc_info.value.driver_error == "Serialization failure"
    assert len(native.calls) == 1
    assert sleeps == []
    assert connection.autocommit_reads == 1
    debug = retry_lines(driver_log, logging.DEBUG)
    assert len(debug) == 1 and "autocommit state could not be read" in debug[0]


def test_execute_retry_policy_applies_to_that_call_only(native, sleeps):
    native.failures = 1
    cur = make_cursor()
    cur.execute("SELECT 1", retry_policy=RetryPolicy(max_attempts=2, jitter=False))
    assert len(native.calls) == 2
    assert sleeps == [1.0]
    assert not hasattr(cur, "_retry_policy")
    # The next call without the override is back to a single attempt.
    native.calls.clear()
    native.failures = 1
    with pytest.raises(OperationalError):
        cur.execute("SELECT 1")
    assert len(native.calls) == 1
    assert sleeps == [1.0]


def test_execute_retry_policy_overrides_the_cursor_policy(native, sleeps):
    native.failures = 1
    cursor_policy = RetryPolicy(max_attempts=3, jitter=False)
    cur = make_cursor(retry_policy=cursor_policy)
    with pytest.raises(OperationalError):
        cur.execute("SELECT 1", retry_policy=RetryPolicy(max_attempts=1))
    assert len(native.calls) == 1
    assert sleeps == []
    assert cur._retry_policy is cursor_policy


def test_connection_cursor_passes_the_policy_to_the_cursor():
    policy = RetryPolicy(max_attempts=2)
    conn = connection_stub()
    conn._retry_policy = RetryPolicy(max_attempts=5)
    cursor = Connection.cursor(conn, retry_policy=policy)
    try:
        assert isinstance(cursor, Cursor)
        assert cursor._retry_policy is policy
        assert cursor in conn._cursors
    finally:
        cursor.close()


def test_cursor_does_not_inherit_the_connection_policy(native, sleeps):
    conn = connection_stub()
    conn._retry_policy = RetryPolicy(max_attempts=5, jitter=False)
    cursor = Connection.cursor(conn)
    try:
        assert cursor._retry_policy is None
        # Behaviourally too: a transient failure on such a cursor is a single attempt.
        native.failures = 1
        with pytest.raises(OperationalError):
            cursor.execute("SELECT 1")
        assert len(native.calls) == 1
        assert sleeps == []
    finally:
        cursor.close()
    direct = Cursor(conn)
    try:
        assert direct._retry_policy is None
    finally:
        direct.close()


@pytest.mark.parametrize("bad", ["nope", {"max_attempts": 3}, 3])
def test_wrong_retry_policy_type_is_rejected(native, sleeps, bad):
    conn = connection_stub()
    # The match pins the driver's own check: without it an unexpected keyword would also
    # raise TypeError and the test would pass on a build without this feature.
    with pytest.raises(TypeError, match="RetryPolicy instance or None"):
        Connection.cursor(conn, retry_policy=bad)
    assert conn._cursors == set()
    assert conn._conn.alloc_statement_handle.call_count == 0
    cur = make_cursor()
    with pytest.raises(TypeError, match="RetryPolicy instance or None"):
        cur.execute("SELECT 1", retry_policy=bad)
    assert native.calls == []
    assert sleeps == []
    assert not cur.closed


def test_cursor_rejected_for_its_policy_closes_cleanly():
    conn = connection_stub()
    cur = Cursor.__new__(Cursor)
    with pytest.raises(TypeError, match="RetryPolicy instance or None"):
        cur.__init__(conn, retry_policy="nope")
    # The close() invariant was set before the check, so the half built cursor releases
    # nothing and its cleanup cannot fail on a missing attribute.
    assert cur.hstmt is None
    cur.close()
    assert cur.closed
    assert conn._conn.alloc_statement_handle.call_count == 0


def test_retry_log_lines_omit_the_sql_text_and_parameter_values(native, sleeps, driver_log):
    native.failures = 3
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=3, jitter=False))
    with pytest.raises(OperationalError):
        cur.execute("UPDATE accounts SET secret_note = ? WHERE owner = ?", "S3CR3T", "owner_7")
    lines = retry_lines(driver_log)
    # Two retries and the give up after them, all at warning level.
    assert len(lines) == 3
    for line in lines:
        assert "accounts" not in line and "secret_note" not in line
        assert "S3CR3T" not in line and "owner_7" not in line
        assert "40001" in line


def test_wait_ends_when_woken_and_waits_in_short_slices(monkeypatch):
    # A clock that only the waits move, so the slices are exact however busy the machine is.
    now = [0.0]
    monkeypatch.setattr(mssql_python.retry, "time", SimpleNamespace(monotonic=lambda: now[0]))
    timeouts = []

    class RecordingLock:
        def __init__(self, released):
            self.released = released

        def acquire(self, blocking=True, timeout=-1):
            if not blocking:
                return self.released
            timeouts.append(timeout)
            if self.released:
                return True
            now[0] += timeout
            return False

    assert REAL_WAIT(RecordingLock(released=False), 3.5) is False
    # No single wait is longer than a slice, so a signal such as Ctrl+C is seen between them.
    assert timeouts == [1.0, 1.0, 1.0, 0.5]
    timeouts.clear()
    assert REAL_WAIT(RecordingLock(released=True), 86400) is True
    assert timeouts == [1.0]


@pytest.mark.parametrize(
    "sql, parameters",
    [pytest.param("SELECT 1", (), id="direct"), pytest.param("SELECT ?", (1,), id="prepared")],
)
@pytest.mark.parametrize("cancel_requests", [1, 2], ids=["once", "twice"])
def test_cancel_during_the_delay_ends_the_execute_at_once(
    native, operations, driver_log, raised, monkeypatch, sql, parameters, cancel_requests
):
    native.failures = 1
    native.sqlstate = "HYT00"
    connection = FakeConnection()
    # A delay of a whole day, so only cancel() can end it within the time this test allows.
    policy = RetryPolicy(max_attempts=3, base_delay=86400, max_delay=86400, jitter=False)
    cur = make_cursor(connection, policy)
    cur.rowcount = 7
    cur.last_executed_stmt = "SELECT 0"
    waiting = threading.Event()
    start_wait = threading.Event()

    def wait(wake, delay):
        waiting.set()
        assert start_wait.wait(5), "cancel() calls did not finish"
        return REAL_WAIT(wake, delay)

    monkeypatch.setattr(mssql_python.retry, "_wait", wait)
    errors = []
    done = threading.Event()

    def run():
        try:
            cur.execute(sql, *parameters)
        except BaseException as error:
            errors.append(error)
        finally:
            done.set()

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    try:
        assert waiting.wait(5), "execute never reached the retry delay"
        for _ in range(cancel_requests):
            cur.cancel()
        # Both cancels run before the worker acquires the released lock, exercising the
        # already-released fallback on the second call.
        start_wait.set()
        assert done.wait(5), "execute kept waiting after cancel()"
    finally:
        start_wait.set()
        worker.join(5)
    # What a cancelled statement raises, caused by the failure that asked for the retry.
    assert len(errors) == 1 and type(errors[0]) is OperationalError
    assert errors[0].driver_error == "Operation canceled" and errors[0].sqlstate == "HY008"
    assert errors[0].__cause__ is (raised if not parameters else native.raised)[0]
    assert errors[0].__cause__.sqlstate == "HYT00"
    # No attempt after the cancel reached the native layer.
    assert len(native.calls) == 1
    # The operation recovered as any cancelled one does and released the connection.
    assert operations[0].requested and operations[0].finished
    assert cur._query_slot.active is None and not connection._query_state.busy
    assert cur.description is None and cur.rowcount == -1 and cur.last_executed_stmt == ""
    assert connection.handles[1].freed and cur.hstmt is connection.handles[2]
    assert not cur.closed and not connection.closed
    warnings = retry_lines(driver_log, logging.WARNING)
    assert len(warnings) == 2 and "cancelled during the delay" in warnings[1]
    # The same cursor runs the next statement on the same connection.
    cur.execute("SELECT 2")
    assert len(native.calls) == 2 and native.calls[1].hstmt is cur.hstmt
    assert not operations[1].requested


def test_cancel_inside_the_failing_call_skips_the_delay(
    native, operations, sleeps, raised, monkeypatch
):
    # A cancel() that lands while the attempt is still in the native call is seen before the
    # delay starts, so the wait returns at once and the statement does not run again.
    native.failures = 1
    native.sqlstate = "HYT00"
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=3, jitter=False))
    exec_direct = native.exec_direct

    def cancelled_during_the_call(hstmt, operation):
        cur.cancel()
        return exec_direct(hstmt, operation)

    monkeypatch.setattr(
        mssql_python.cursor.ddbc_bindings, "DDBCSQLExecDirect", cancelled_during_the_call
    )
    with pytest.raises(OperationalError) as exc_info:
        cur.execute("SELECT 1")
    assert exc_info.value.sqlstate == "HY008" and exc_info.value.__cause__ is raised[0]
    assert len(native.calls) == 1
    assert sleeps == [1.0]
    assert operations[0].requested and operations[0].finished


def test_each_execute_waits_on_its_own_lock(native, operations, sleeps):
    native.failures = 1
    cur = make_cursor(retry_policy=RetryPolicy(max_attempts=2, jitter=False))
    cur.execute("SELECT 1")
    first = cur._retry_wake
    # A lock released for an earlier execute cannot end the delay of a later one, and an idle
    # cancel() releases nothing.
    first.release()
    cur.cancel()
    native.calls.clear()
    native.failures = 1
    cur.execute("SELECT 1")
    assert cur._retry_wake is not first and cur._retry_wake.locked()
    assert sleeps == [1.0, 1.0]
    assert len(native.calls) == 2
    assert not any(operation.requested for operation in operations)


def test_cancel_that_stalls_before_its_latch_still_ends_the_delay(
    native, operations, raised, monkeypatch
):
    # cancel() finds the operation before execute() publishes its lock, then stalls before it
    # latches the request until the first attempt has failed and the worker waits out a delay
    # of a whole day. The lock cancel() releases must still be the one the worker waits on.
    native.failures = 1
    native.sqlstate = "HYT00"
    connection = FakeConnection()
    policy = RetryPolicy(max_attempts=3, base_delay=86400, max_delay=86400, jitter=False)
    cur = make_cursor(connection, policy)
    admitted = threading.Event()
    found = threading.Event()
    waiting = threading.Event()
    read_encoding_settings = Cursor._get_encoding_settings
    latch = QueryOperation.cancel

    def encoding_settings(self):
        # Runs under the operation, before execute() publishes its lock.
        admitted.set()
        assert found.wait(5), "cancel() never found the operation"
        return read_encoding_settings(self)

    def stalled_cancel(self):
        found.set()
        assert waiting.wait(5), "execute never reached the retry delay"
        latch(self)

    def wait(wake, delay):
        waiting.set()
        return REAL_WAIT(wake, delay)

    monkeypatch.setattr(Cursor, "_get_encoding_settings", encoding_settings)
    monkeypatch.setattr(QueryOperation, "cancel", stalled_cancel)
    monkeypatch.setattr(mssql_python.retry, "_wait", wait)
    errors = []
    done = threading.Event()

    def run():
        try:
            cur.execute("SELECT 1")
        except BaseException as error:
            errors.append(error)
        finally:
            done.set()

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    try:
        assert admitted.wait(5), "execute never started"
        cur.cancel()
        assert done.wait(5), "execute kept waiting after cancel()"
    finally:
        # Never leave the worker waiting out that delay, even when an assertion failed.
        wake = getattr(cur, "_retry_wake", None)
        if wake is not None and wake.locked():
            wake.release()
        worker.join(5)
    assert len(errors) == 1 and type(errors[0]) is OperationalError
    assert errors[0].sqlstate == "HY008" and errors[0].__cause__ is raised[0]
    assert raised[0].sqlstate == "HYT00"
    assert len(native.calls) == 1
    assert operations[0].requested and operations[0].finished


class StubOperation:
    """Stand in for the active operation in the tests that call cancel() with no execute().

    Its cancel() raises ``error`` when one is given, and runs ``during`` first, so a test can
    change what cancel() reads after it.
    """

    def __init__(self, error=None, during=None):
        self.error = error
        self.during = during
        self.cancelled = False

    def cancel(self):
        self.cancelled = True
        if self.during is not None:
            self.during()
        if self.error is not None:
            raise self.error


@pytest.mark.parametrize(
    "sqlstate, releases",
    [
        pytest.param(None, True, id="latched"),
        pytest.param("HY000", True, id="sqlcancel_failed_after_the_latch"),
        pytest.param("HYC00", False, id="not_supported"),
    ],
)
def test_cancel_releases_the_lock_once_the_request_is_latched(sqlstate, releases):
    # A failed SQLCancel comes after the request was latched, and the latch keeps the statement
    # from running again, so the delay still ends. HYC00 means nothing was latched.
    error = None
    if sqlstate is not None:
        try:
            raise_exception(sqlstate, DRIVER_PREFIX + "Cancel failed")
        except Exception as e:
            error = e
    cur = make_cursor()
    operation = StubOperation(error)
    cur._query_slot.active = operation
    cur._retry_wake = held_lock()
    if error is None:
        cur.cancel()
    else:
        expected = NotSupportedError if sqlstate == "HYC00" else OperationalError
        with pytest.raises(expected) as exc_info:
            cur.cancel()
        assert exc_info.value is error
    assert operation.cancelled
    assert cur._retry_wake.locked() is not releases


def test_cancel_releases_no_lock_for_an_operation_that_ended_first():
    # The operation ends and a later execute starts with its own operation and lock before
    # cancel() reads the lock; that lock belongs to the later execute and stays held.
    cur = make_cursor()
    later = held_lock()

    def ended():
        cur._query_slot.active = StubOperation()
        cur._retry_wake = later

    cur._query_slot.active = StubOperation(during=ended)
    cur._retry_wake = held_lock()
    cur.cancel()
    assert later.locked()


def test_cancel_on_the_waiting_thread_ends_the_delay(native, operations, raised, monkeypatch):
    # A Ctrl+C handler that calls cancel() runs on the thread that waits out the delay. Here it
    # runs as the wait asks for the lock, and the wait then ends at once. A handler can also land
    # inside the wait itself, where Event.set() could block; releasing a lock cannot.
    native.failures = 1
    native.sqlstate = "HYT00"
    policy = RetryPolicy(max_attempts=3, base_delay=86400, max_delay=86400, jitter=False)
    cur = make_cursor(retry_policy=policy)

    class CancelledDuringTheWait:
        def __init__(self, lock):
            self.lock = lock

        def acquire(self, blocking=True, timeout=-1):
            cur.cancel()
            assert not self.lock.locked(), "cancel() did not end the delay"
            return self.lock.acquire(blocking, timeout)

    monkeypatch.setattr(
        mssql_python.retry,
        "_wait",
        lambda wake, delay: REAL_WAIT(CancelledDuringTheWait(wake), delay),
    )
    with pytest.raises(OperationalError) as exc_info:
        cur.execute("SELECT 1")
    assert exc_info.value.sqlstate == "HY008" and exc_info.value.__cause__ is raised[0]
    assert len(native.calls) == 1
    assert operations[0].requested and operations[0].finished


def test_cancelled_statement_is_never_retried_even_when_listed(native, sleeps, driver_log):
    native.failures = 1
    native.sqlstate = "HY008"
    policy = RetryPolicy(max_attempts=3, jitter=False, retriable_sqlstates={"HY008"})
    cur = make_cursor(retry_policy=policy)
    with pytest.raises(OperationalError) as exc_info:
        cur.execute("SELECT 1")
    assert exc_info.value.sqlstate == "HY008"
    assert len(native.calls) == 1
    assert sleeps == []
    assert cur._connection.autocommit_reads == 0
    debug = retry_lines(driver_log, logging.DEBUG)
    assert len(debug) == 1 and "the statement was cancelled" in debug[0]
