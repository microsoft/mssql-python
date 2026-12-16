"""
Tests for the optional retry policy on connect(), added for
https://github.com/microsoft/mssql-python/issues/682.

No test here needs a server. The native connection constructor is replaced with a fake that
fails a chosen number of times, and the retry module's sleep and random seams are replaced so
nothing sleeps and every delay sequence is asserted exactly. Neither the db_connection nor the
cursor fixture is requested, so the file runs with DB_CONNECTION_STRING unset.
"""

import ast
import gc
import logging
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

import mssql_python
import mssql_python.connection
import mssql_python.logging
import mssql_python.retry
from mssql_python import Connection, RetryPolicy, connect
from mssql_python.exceptions import InterfaceError, OperationalError, ProgrammingError
from mssql_python.retry import DEFAULT_RETRIABLE_SQLSTATES

CONN_STR = "Server=testserver;Database=mydb;Trusted_Connection=yes;"
DRIVER_PREFIX = "[Microsoft][ODBC Driver 18 for SQL Server]"
LINK_FAILURE = "SQLSTATE:08S01:" + DRIVER_PREFIX + "Communication link failure"
LOGIN_FAILURE = "SQLSTATE:28000:" + DRIVER_PREFIX + "Login failed for user 'baduser'."
THE_SEVEN = ("HYT00", "HYT01", "08001", "08S01", "08007", "40001", "40003")


class FakeNativeConnection:
    """Stand in for ddbc_bindings.Connection that fails a set number of times, then succeeds.

    Every call records its positional arguments, so a test can assert how many attempts were
    made and that each attempt received exactly the same inputs.
    """

    def __init__(self, failures=0, message=LINK_FAILURE):
        self.failures = failures
        self.message = message
        self.calls = []

    def __call__(self, *args, **kwargs):
        # Snapshot any dict argument, so a mutation between attempts shows up as a difference
        # between recorded calls instead of the same object being compared with itself.
        self.calls.append(tuple(dict(arg) if isinstance(arg, dict) else arg for arg in args))
        if len(self.calls) <= self.failures:
            raise RuntimeError(self.message)
        native = MagicMock()
        native.get_autocommit.return_value = False
        return native


class CountingTokenProvider:
    """Minimal token_provider whose get_token() counts how often a token is requested."""

    def __init__(self):
        self.calls = 0

    def get_token(self, scope):
        self.calls += 1
        return SimpleNamespace(token="header.payload.signature", expires_on=None)


@pytest.fixture(autouse=True)
def sleeps(monkeypatch):
    """Replace the retry module's sleep with a recorder so no test ever waits."""
    recorded = []
    monkeypatch.setattr(mssql_python.retry, "_sleep", recorded.append)
    return recorded


@pytest.fixture
def native(monkeypatch):
    """Install a FakeNativeConnection in place of the pybind constructor."""
    fake = FakeNativeConnection()
    monkeypatch.setattr(mssql_python.connection.ddbc_bindings, "Connection", fake)
    return fake


@pytest.fixture
def driver_log(caplog):
    """Capture what the driver logger emits for the duration of a test.

    The driver logger does not propagate, so caplog's handler goes on it directly.
    """
    # A failed connect() leaves a half built Connection in a reference cycle; if the collector
    # frees one from an earlier test inside this window, its cleanup warning would be counted.
    gc.collect()
    with caplog.at_level(logging.WARNING, logger="mssql_python"):
        mssql_python.logging.logger.addHandler(caplog.handler)
        try:
            yield caplog
        finally:
            mssql_python.logging.logger.removeHandler(caplog.handler)


def test_no_policy_makes_a_single_attempt_and_raises_as_before(native, sleeps):
    native.failures = 1
    with pytest.raises(OperationalError) as exc_info:
        connect(CONN_STR)
    assert len(native.calls) == 1
    assert sleeps == []
    assert exc_info.value.driver_error == "Communication link failure"
    assert "Communication link failure" in exc_info.value.ddbc_error
    assert not isinstance(exc_info.value, RuntimeError)


def test_no_policy_is_stored_as_none(native):
    conn = connect(CONN_STR)
    assert conn._retry_policy is None
    assert len(native.calls) == 1


@pytest.mark.parametrize("map_sqlstate,attempts", [(True, 3), (False, 1)])
def test_structured_diagnostics_preserve_retry_attempts_and_final_metadata(
    monkeypatch, sleeps, map_sqlstate, attempts
):
    bindings = mssql_python.connection.ddbc_bindings
    error = bindings.NativeDatabaseError("Connection operation failed")
    error.sqlstate = "08S01"
    error.native_error = 0
    error.ddbc_error = "Communication link failure"
    error.map_sqlstate = map_sqlstate
    native = MagicMock(side_effect=error)
    monkeypatch.setattr(bindings, "Connection", native)

    with pytest.raises(OperationalError) as caught:
        connect(CONN_STR, retry_policy=RetryPolicy(max_attempts=3, jitter=False))

    assert native.call_count == attempts
    assert sleeps == ([1.0, 2.0] if map_sqlstate else [])
    assert caught.value.sqlstate == "08S01"
    assert caught.value.native_error == 0


def test_policy_retries_transient_failure_until_success(native, sleeps):
    native.failures = 2
    policy = RetryPolicy(max_attempts=3, jitter=False)
    conn = connect(CONN_STR, retry_policy=policy)
    assert len(native.calls) == 3
    assert sleeps == [1.0, 2.0]
    assert conn._retry_policy is policy
    # Every attempt is made with exactly the same arguments.
    assert all(call == native.calls[0] for call in native.calls)


@pytest.mark.parametrize("native_error", [10928, 10929, 40197, 40501, 40613, 49918, 49919, 49920])
def test_azure_native_connect_error_retries_without_broadening_sqlstates(
    monkeypatch, sleeps, native_error
):
    bindings = mssql_python.connection.ddbc_bindings
    error = bindings.NativeDatabaseError("Azure service unavailable")
    error.sqlstate = "42000"
    error.native_error = native_error
    error.ddbc_error = "Localized service diagnostic"
    error.map_sqlstate = True
    connection = MagicMock()
    connection.get_autocommit.return_value = False
    native = MagicMock(side_effect=[error, connection])
    monkeypatch.setattr(bindings, "Connection", native)

    conn = connect(CONN_STR, retry_policy=RetryPolicy(max_attempts=2, jitter=False))
    try:
        assert native.call_count == 2
        assert native.call_args_list[0] == native.call_args_list[1]
        assert sleeps == [1.0]
        assert not RetryPolicy().is_retriable("42000")
    finally:
        conn.close()


@pytest.mark.parametrize(
    "sqlstate, native_error, mapped, policy, attempts",
    [
        ("HY000", 40501, True, RetryPolicy(jitter=False), 3),
        ("ZZZZZ", 49918, True, RetryPolicy(jitter=False), 3),
        ("42000", 40197, False, RetryPolicy(jitter=False), 1),
        ("", 40501, True, RetryPolicy(jitter=False), 1),
        ("HY008", 40501, True, RetryPolicy(jitter=False), 1),
        ("42000", 40501, True, None, 1),
        ("42000", 40501, True, RetryPolicy(max_attempts=1), 1),
        ("42000", 40501, True, RetryPolicy(retriable_sqlstates=()), 1),
        ("42000", 40501, True, RetryPolicy(retriable_sqlstates={"HYT00"}), 1),
        ("42000", 40501, True, RetryPolicy(retriable_sqlstates={"42000"}, jitter=False), 3),
        (
            "42000",
            40501,
            True,
            RetryPolicy(retriable_sqlstates=DEFAULT_RETRIABLE_SQLSTATES),
            1,
        ),
        ("42000", 102, True, RetryPolicy(), 1),
        ("28000", 18456, True, RetryPolicy(), 1),
        ("42000", 4060, True, RetryPolicy(), 1),
        ("42000", None, True, RetryPolicy(), 1),
        ("42000", 0, True, RetryPolicy(), 1),
        ("HY000", 0, True, RetryPolicy(), 1),
    ],
)
def test_native_connect_classification_preserves_opt_in_provenance_and_final_metadata(
    monkeypatch, sleeps, sqlstate, native_error, mapped, policy, attempts
):
    bindings = mssql_python.connection.ddbc_bindings
    error = bindings.NativeDatabaseError("Connection operation failed")
    error.sqlstate = sqlstate
    error.native_error = native_error
    error.ddbc_error = "Localized diagnostic"
    error.map_sqlstate = mapped
    native = MagicMock(side_effect=error)
    monkeypatch.setattr(bindings, "Connection", native)

    with pytest.raises(mssql_python.Error) as caught:
        connect(CONN_STR, retry_policy=policy)

    assert native.call_count == attempts
    assert sleeps == ([1.0, 2.0] if attempts == 3 else [])
    assert caught.value.native_error == native_error
    assert caught.value.sqlstate == (sqlstate or None)


def test_native_connect_classification_does_not_trust_runtime_error_attributes_or_text(
    monkeypatch, sleeps
):
    error = RuntimeError("SQLSTATE:42000:" + DRIVER_PREFIX + "Service busy (40501)")
    error.native_error = 40501
    native = MagicMock(side_effect=error)
    monkeypatch.setattr(mssql_python.connection.ddbc_bindings, "Connection", native)

    with pytest.raises(ProgrammingError) as caught:
        connect(CONN_STR, retry_policy=RetryPolicy())

    assert native.call_count == 1
    assert sleeps == []
    assert caught.value.native_error is None


@pytest.mark.parametrize("sqlstate", ["4200", "420000"])
def test_native_connect_fallback_rejects_malformed_sqlstate_lengths(sqlstate):
    assert not RetryPolicy().is_retriable(sqlstate, 40501)


def test_connect_rechecks_native_number_after_a_transient_failure(monkeypatch, sleeps):
    bindings = mssql_python.connection.ddbc_bindings
    errors = []
    for number in (40501, 4060):
        error = bindings.NativeDatabaseError("Connection operation failed")
        error.sqlstate = "42000"
        error.native_error = number
        error.ddbc_error = f"Diagnostic for native error {number}"
        error.map_sqlstate = True
        errors.append(error)
    native = MagicMock(side_effect=errors)
    monkeypatch.setattr(bindings, "Connection", native)

    with pytest.raises(ProgrammingError) as caught:
        connect(CONN_STR, retry_policy=RetryPolicy(max_attempts=3, jitter=False))

    assert native.call_count == 2
    assert sleeps == [1.0]
    assert caught.value.sqlstate == "42000"
    assert caught.value.native_error == 4060
    assert caught.value.ddbc_error == errors[1].ddbc_error


def test_policy_does_not_retry_permanent_failure(native, sleeps):
    native.failures = 1
    native.message = LOGIN_FAILURE
    with pytest.raises(OperationalError) as exc_info:
        connect(CONN_STR, retry_policy=RetryPolicy(max_attempts=3, jitter=False))
    assert len(native.calls) == 1
    assert sleeps == []
    assert exc_info.value.driver_error == "Invalid authorization specification"


def test_policy_exhausts_attempts_and_raises_the_mapped_type(native, sleeps):
    native.failures = 3
    with pytest.raises(OperationalError) as exc_info:
        connect(CONN_STR, retry_policy=RetryPolicy(max_attempts=3, jitter=False))
    assert len(native.calls) == 3
    assert sleeps == [1.0, 2.0]
    assert type(exc_info.value) is OperationalError
    assert exc_info.value.driver_error == "Communication link failure"
    assert "Communication link failure" in exc_info.value.ddbc_error
    assert not isinstance(exc_info.value, RuntimeError)


@pytest.mark.parametrize(
    "message",
    [
        pytest.param(DRIVER_PREFIX + "Connection handle not allocated", id="no_prefix"),
        pytest.param("SQLSTATE::" + DRIVER_PREFIX + "Invalid handle!", id="empty_code"),
    ],
)
def test_policy_does_not_retry_error_without_a_sqlstate(native, sleeps, message):
    native.failures = 1
    native.message = message
    with pytest.raises(OperationalError) as exc_info:
        connect(CONN_STR, retry_policy=RetryPolicy(max_attempts=3, jitter=False))
    assert len(native.calls) == 1
    assert sleeps == []
    assert exc_info.value.driver_error == "Connection operation failed"


def test_non_runtime_error_from_native_is_not_retried_or_rewrapped(monkeypatch, sleeps):
    # An exception raised inside the deferred token factory reaches Python as its own type,
    # not as a RuntimeError, so the retry loop must let it through untouched.
    def fail(*args):
        fail.calls += 1
        raise InterfaceError(driver_error="token factory failed", ddbc_error="")

    fail.calls = 0
    monkeypatch.setattr(mssql_python.connection.ddbc_bindings, "Connection", fail)
    with pytest.raises(InterfaceError) as exc_info:
        connect(CONN_STR, retry_policy=RetryPolicy(max_attempts=3, jitter=False))
    assert type(exc_info.value) is InterfaceError
    assert fail.calls == 1
    assert sleeps == []


def test_non_runtime_error_after_a_retry_logs_the_give_up_and_keeps_its_type(
    monkeypatch, sleeps, driver_log
):
    # A deferred token factory can fail with its own exception type on a later attempt.
    def fail(*args):
        fail.calls += 1
        if fail.calls == 1:
            raise RuntimeError(LINK_FAILURE)
        raise InterfaceError(driver_error="token factory failed", ddbc_error="")

    fail.calls = 0
    monkeypatch.setattr(mssql_python.connection.ddbc_bindings, "Connection", fail)
    with pytest.raises(InterfaceError) as exc_info:
        connect(CONN_STR, retry_policy=RetryPolicy(max_attempts=3, jitter=False))
    assert type(exc_info.value) is InterfaceError
    assert fail.calls == 2
    assert sleeps == [1.0]
    lines = [r.getMessage() for r in driver_log.records if "attempt" in r.getMessage()]
    assert len(lines) == 2
    assert "attempt 1 of 3" in lines[0] and "08S01" in lines[0]
    assert "attempt 2 of 3" in lines[1] and "SQLSTATE none;" in lines[1]


def test_default_set_is_exactly_the_seven_transient_codes():
    assert DEFAULT_RETRIABLE_SQLSTATES == frozenset(THE_SEVEN)
    assert RetryPolicy().retriable_sqlstates is DEFAULT_RETRIABLE_SQLSTATES


@pytest.mark.parametrize("sqlstate", THE_SEVEN)
def test_default_policy_retries_each_transient_sqlstate(native, sleeps, sqlstate):
    assert RetryPolicy().is_retriable(sqlstate)
    assert RetryPolicy().is_retriable(sqlstate.lower())
    native.failures = 1
    native.message = "SQLSTATE:" + sqlstate + ":" + DRIVER_PREFIX + "transient failure"
    connect(CONN_STR, retry_policy=RetryPolicy(max_attempts=2, jitter=False))
    assert len(native.calls) == 2
    assert sleeps == [1.0]


@pytest.mark.parametrize(
    "sqlstate, expected",
    [
        ("08004", OperationalError),
        ("28000", OperationalError),
        ("42000", ProgrammingError),
    ],
)
def test_default_policy_does_not_retry_permanent_sqlstate(native, sleeps, sqlstate, expected):
    assert not RetryPolicy().is_retriable(sqlstate)
    native.failures = 1
    native.message = "SQLSTATE:" + sqlstate + ":" + DRIVER_PREFIX + "permanent failure"
    with pytest.raises(expected):
        connect(CONN_STR, retry_policy=RetryPolicy(max_attempts=3, jitter=False))
    assert len(native.calls) == 1
    assert sleeps == []


@pytest.mark.parametrize("sqlstate", [None, "", "08S0", "08S011"])
def test_is_retriable_rejects_missing_or_malformed_codes(sqlstate):
    assert not RetryPolicy().is_retriable(sqlstate)


def test_custom_sqlstates_replace_the_default_set(native, sleeps):
    policy = RetryPolicy(max_attempts=2, jitter=False, retriable_sqlstates={"28000"})
    assert policy.retriable_sqlstates == frozenset({"28000"})
    assert policy.is_retriable("28000")
    assert not policy.is_retriable("08S01")
    native.failures = 1
    native.message = LOGIN_FAILURE
    connect(CONN_STR, retry_policy=policy)
    assert len(native.calls) == 2
    assert sleeps == [1.0]


def test_custom_sqlstates_do_not_retry_a_default_code(native, sleeps):
    policy = RetryPolicy(max_attempts=2, jitter=False, retriable_sqlstates={"28000"})
    native.failures = 1
    with pytest.raises(OperationalError) as exc_info:
        connect(CONN_STR, retry_policy=policy)
    assert len(native.calls) == 1
    assert sleeps == []
    assert exc_info.value.driver_error == "Communication link failure"


def test_custom_sqlstates_are_upper_cased_and_accept_any_iterable():
    policy = RetryPolicy(retriable_sqlstates=["08s01", "hyt00"])
    assert policy.retriable_sqlstates == frozenset({"08S01", "HYT00"})
    assert RetryPolicy(retriable_sqlstates=()).retriable_sqlstates == frozenset()


def test_exponential_delay_doubles_and_is_capped():
    policy = RetryPolicy(max_attempts=6, base_delay=1.0, max_delay=5.0, jitter=False)
    assert [policy.compute_delay(n) for n in range(1, 6)] == [1.0, 2.0, 4.0, 5.0, 5.0]


def test_exponential_delay_with_a_huge_attempt_number_stays_at_the_cap():
    policy = RetryPolicy(jitter=False)
    assert policy.compute_delay(5000) == 30.0
    assert RetryPolicy(base_delay=0.0, jitter=False).compute_delay(5000) == 0.0


def test_fixed_delay_is_constant():
    policy = RetryPolicy(backoff="fixed", base_delay=0.25, max_delay=5.0, jitter=False)
    assert [policy.compute_delay(n) for n in range(1, 5)] == [0.25, 0.25, 0.25, 0.25]


def test_jitter_scales_the_delay_down_and_never_exceeds_the_cap(monkeypatch):
    policy = RetryPolicy(base_delay=1.0, max_delay=5.0, jitter=True)
    monkeypatch.setattr(mssql_python.retry, "_random", lambda: 0.0)
    assert [policy.compute_delay(n) for n in (1, 2, 3)] == [0.0, 0.0, 0.0]
    monkeypatch.setattr(mssql_python.retry, "_random", lambda: 0.5)
    assert [policy.compute_delay(n) for n in (1, 2, 3, 4)] == [0.5, 1.0, 2.0, 2.5]


def test_jitter_keeps_capped_delays_spread_out(monkeypatch):
    # Once backoff reaches max_delay every client is asking for the same number, so the jitter is
    # the only thing keeping them apart. Scaling around the delay used to clamp roughly half of
    # the draws to exactly max_delay.
    # The seam is fed an evenly spaced sweep of [0, 1) rather than a seeded generator. It covers
    # the interval the same way, so the assertions below hold on every run instead of for one
    # seed, and the test carries no random source of its own.
    sweep = iter([(i + 0.5) / 2000 for i in range(2000)])
    monkeypatch.setattr(mssql_python.retry, "_random", lambda: next(sweep))
    policy = RetryPolicy(base_delay=1.0, max_delay=30.0, jitter=True)
    delays = [policy.compute_delay(5000) for _ in range(2000)]
    assert all(0.0 <= d < 30.0 for d in delays)
    # a uniform draw over [0, 30) should not pile up in any one tenth of the range
    buckets = [0] * 10
    for d in delays:
        buckets[int(d / 3.0)] += 1
    assert max(buckets) < len(delays) / 4


def test_jittered_delays_are_used_when_retrying(native, sleeps, monkeypatch):
    monkeypatch.setattr("random.random", lambda: 0.5)
    native.failures = 2
    connect(CONN_STR, retry_policy=RetryPolicy(max_attempts=3))
    assert sleeps == [0.5, 1.0]


@pytest.mark.parametrize("attempt", [0, -1, 1.0, True])
def test_compute_delay_rejects_an_invalid_attempt_number(attempt):
    with pytest.raises(ValueError):
        RetryPolicy().compute_delay(attempt)


def test_default_settings_match_the_issue_proposal():
    policy = RetryPolicy()
    assert policy.max_attempts == 3
    assert policy.backoff == "exponential"
    assert policy.base_delay == 1.0
    assert policy.max_delay == 30.0
    assert policy.jitter is True
    assert policy.retriable_sqlstates == DEFAULT_RETRIABLE_SQLSTATES
    assert repr(policy).startswith("RetryPolicy(max_attempts=3, backoff='exponential'")
    assert "retriable_sqlstates=None" in repr(policy)


@pytest.mark.parametrize("codes", [None, (), {"42000"}, DEFAULT_RETRIABLE_SQLSTATES])
def test_repr_preserves_native_classification_selection(codes):
    policy = RetryPolicy(retriable_sqlstates=codes)
    expression = ast.parse(repr(policy), mode="eval").body
    assert isinstance(expression, ast.Call)
    assert isinstance(expression.func, ast.Name) and expression.func.id == "RetryPolicy"
    assert not expression.args
    assert all(keyword.arg is not None for keyword in expression.keywords)
    settings = {keyword.arg: ast.literal_eval(keyword.value) for keyword in expression.keywords}
    restored = RetryPolicy(**settings)
    for sqlstate in ("42000", "HYT00", "08S01"):
        assert restored.is_retriable(sqlstate, 40501) == policy.is_retriable(sqlstate, 40501)


@pytest.mark.parametrize(
    "name, value",
    [
        ("max_attempts", 0),
        ("backoff", "fixed"),
        ("base_delay", 2.0),
        ("max_delay", 60.0),
        ("jitter", False),
        ("retriable_sqlstates", frozenset({"28000"})),
    ],
)
def test_policy_settings_cannot_be_changed_after_construction(name, value):
    policy = RetryPolicy()
    with pytest.raises(AttributeError):
        setattr(policy, name, value)
    assert getattr(policy, name) == getattr(RetryPolicy(), name)


def test_single_attempt_policy_never_retries(native, sleeps):
    native.failures = 1
    with pytest.raises(OperationalError):
        connect(CONN_STR, retry_policy=RetryPolicy(max_attempts=1))
    assert len(native.calls) == 1
    assert sleeps == []


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({"max_attempts": 0}, id="max_attempts_zero"),
        pytest.param({"max_attempts": True}, id="max_attempts_bool"),
        pytest.param({"max_attempts": 2.0}, id="max_attempts_float"),
        pytest.param({"backoff": "linear"}, id="backoff_linear"),
        pytest.param({"base_delay": -1.0}, id="base_delay_negative"),
        pytest.param({"base_delay": float("nan")}, id="base_delay_nan"),
        pytest.param({"base_delay": 2.0, "max_delay": 1.0}, id="max_delay_below_base"),
        pytest.param({"max_delay": float("inf")}, id="max_delay_infinite"),
        pytest.param({"base_delay": 10**400}, id="base_delay_huge_int"),
        pytest.param({"max_delay": 10**400}, id="max_delay_huge_int"),
        pytest.param({"max_delay": 86400.5}, id="max_delay_above_limit"),
        pytest.param({"jitter": 1}, id="jitter_not_bool"),
        pytest.param({"retriable_sqlstates": ["08S0"]}, id="sqlstate_four_chars"),
        pytest.param({"retriable_sqlstates": "08S01"}, id="sqlstate_bare_string"),
        pytest.param({"retriable_sqlstates": [8001]}, id="sqlstate_not_a_string"),
        pytest.param({"retriable_sqlstates": 123}, id="sqlstate_not_iterable"),
        pytest.param({"retriable_sqlstates": ["08-01"]}, id="sqlstate_bad_chars"),
        pytest.param({"retriable_sqlstates": ["08ßAB"]}, id="sqlstate_non_ascii"),
    ],
)
def test_invalid_settings_raise_value_error(kwargs):
    with pytest.raises(ValueError):
        RetryPolicy(**kwargs)


def test_delays_up_to_one_day_are_accepted():
    policy = RetryPolicy(base_delay=86400, max_delay=86400, jitter=False)
    assert policy.compute_delay(1) == 86400.0


def test_connect_rejects_a_value_that_is_not_a_policy(native, sleeps):
    with pytest.raises(TypeError):
        connect(CONN_STR, retry_policy="nope")
    with pytest.raises(TypeError):
        Connection(CONN_STR, retry_policy={"max_attempts": 3})
    assert native.calls == []
    assert sleeps == []


def test_wrong_policy_type_fails_before_a_token_is_acquired(native, sleeps):
    provider = CountingTokenProvider()
    with pytest.raises(TypeError):
        connect("Server=testserver;Database=mydb;", token_provider=provider, retry_policy="nope")
    assert provider.calls == 0
    assert native.calls == []


def test_connect_passes_the_policy_through_to_the_connection(native):
    policy = RetryPolicy(max_attempts=2)
    conn = connect(CONN_STR, retry_policy=policy)
    assert conn._retry_policy is policy
    assert len(native.calls) == 1


def test_token_is_acquired_once_across_attempts(native, sleeps):
    native.failures = 2
    provider = CountingTokenProvider()
    connect(
        "Server=testserver;Database=mydb;",
        token_provider=provider,
        retry_policy=RetryPolicy(max_attempts=3, jitter=False),
    )
    assert len(native.calls) == 3
    assert provider.calls == 1
    assert sleeps == [1.0, 2.0]
    # Here attrs_before carries the token and the pool key is not empty, so this also shows
    # that neither changes between attempts.
    assert all(call == native.calls[0] for call in native.calls)


def test_deferred_token_factory_and_pool_key_are_reused_on_every_attempt(native, sleeps):
    # ActiveDirectoryMsi builds a token factory that the native layer calls on each physical
    # connect. Building it does no network work, and the fake native never calls it.
    native.failures = 2
    connect(
        "Server=testserver;Database=mydb;Authentication=ActiveDirectoryMsi;",
        retry_policy=RetryPolicy(max_attempts=3, jitter=False),
    )
    assert len(native.calls) == 3
    assert callable(native.calls[0][4])
    assert len({id(call[4]) for call in native.calls}) == 1
    assert native.calls[0][3]
    assert all(call[3] == native.calls[0][3] for call in native.calls)


def test_retry_log_lines_name_the_attempt_and_omit_the_connection_string(
    native, sleeps, driver_log
):
    native.failures = 3
    with pytest.raises(OperationalError):
        connect(CONN_STR, retry_policy=RetryPolicy(max_attempts=3, jitter=False))
    warnings = [r.getMessage() for r in driver_log.records if r.levelno == logging.WARNING]
    errors = [r.getMessage() for r in driver_log.records if r.levelno == logging.ERROR]
    assert len(warnings) == 3
    assert "attempt 1 of 3" in warnings[0] and "08S01" in warnings[0]
    assert "attempt 2 of 3" in warnings[1] and "2.00 seconds" in warnings[1]
    # Giving up adds one warning that says how many attempts ran.
    assert "3 of 3" in warnings[2] and "08S01" in warnings[2] and "not retrying" in warnings[2]
    # The final failure still logs only the one error line _raise_connection_error has always
    # written.
    assert len(errors) == 1
    assert "Connection attempt" not in errors[0]
    for message in warnings:
        assert "testserver" not in message
        assert "Trusted_Connection" not in message


@pytest.mark.parametrize(
    "second, sqlstate",
    [
        pytest.param(LOGIN_FAILURE, "28000", id="permanent_sqlstate"),
        pytest.param(DRIVER_PREFIX + "Connection handle not allocated", "none", id="no_sqlstate"),
    ],
)
def test_failure_after_a_retry_logs_the_attempt_that_gave_up(
    monkeypatch, sleeps, driver_log, second, sqlstate
):
    messages = [LINK_FAILURE, second]

    def fail(*args):
        fail.calls += 1
        raise RuntimeError(messages[fail.calls - 1])

    fail.calls = 0
    monkeypatch.setattr(mssql_python.connection.ddbc_bindings, "Connection", fail)
    with pytest.raises(OperationalError):
        connect(CONN_STR, retry_policy=RetryPolicy(max_attempts=3, jitter=False))
    assert fail.calls == 2
    assert sleeps == [1.0]
    # Only the retry loop's own lines are counted. A Connection left half built by a failed
    # connect logs a cleanup warning whenever the garbage collector reaches it, which can be now.
    lines = [r.getMessage() for r in driver_log.records if "attempt" in r.getMessage()]
    assert len(lines) == 2
    assert "attempt 1 of 3" in lines[0] and "08S01" in lines[0]
    assert "attempt 2 of 3" in lines[1] and f"SQLSTATE {sqlstate};" in lines[1]


def test_no_policy_adds_no_extra_log_lines(native, driver_log):
    native.failures = 1
    with pytest.raises(OperationalError):
        connect(CONN_STR)
    assert [r.getMessage() for r in driver_log.records if r.levelno == logging.WARNING] == []
    # Only the one error line _raise_connection_error has always written.
    errors = [r.getMessage() for r in driver_log.records if r.levelno == logging.ERROR]
    assert len(errors) == 1
    assert "Connection attempt" not in errors[0]


def test_retry_policy_is_exported_from_the_package():
    assert mssql_python.RetryPolicy is RetryPolicy
    assert "RetryPolicy" in mssql_python.__all__
