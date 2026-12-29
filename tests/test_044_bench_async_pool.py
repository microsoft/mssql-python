"""No-database tests for benchmarks/bench_async_pool.py.

The scenarios run against a fake pool and connection, so teardown, leak
classification and CLI validation are checked without SQL Server.
"""

import asyncio
import importlib.util
import json
from pathlib import Path
import re
import sys

import pytest

from mssql_python import OperationalError

ROOT = Path(__file__).resolve().parents[1]
BENCH_PATH = ROOT / "benchmarks" / "bench_async_pool.py"
if not BENCH_PATH.is_file():
    pytest.skip("benchmarks are not installed in driver wheels", allow_module_level=True)


def load_bench():
    spec = importlib.util.spec_from_file_location("_bench_async_pool_under_test", BENCH_PATH)
    module = importlib.util.module_from_spec(spec)
    # dataclasses look the defining module up by name while the class is built.
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


bench = load_bench()
BUDGETS = bench.Budgets(30, 5, 30)
CONNECT_FAILURE = "injected connect failure"
CLOSE_FAILURE = "injected close failure"


class Session:
    """Server-side session state that a pooled connection carries."""

    def __init__(self, world):
        world.sessions += 1
        self.id = f"connection-{world.sessions}"
        self.fresh()

    def fresh(self):
        self.lock, self.text, self.ansi = -1, -1, 8
        self.tables = set()


class FakePool:
    def __init__(self, world, max_size, max_waiting):
        self.world = world
        self.slots = asyncio.Semaphore(max_size)
        self.max_waiting = max_waiting
        self.waiting = 0
        self.idle = []
        self.resets = 0
        self.aclosed = 0

    async def aclose(self):
        self.aclosed += 1
        if self.world.fail_aclose:
            raise RuntimeError("injected aclose failure")


class FakeCursor:
    def __init__(self, world, session):
        self.world = world
        self.session = session
        self.rows = []

    async def execute(self, sql, use_prepare=True):
        session = self.session
        if sql.startswith("SELECT COUNT_BIG"):
            self.rows = [(int(re.search(r"TOP \((\d+)\)", sql).group(1)),)]
        elif "@@LOCK_TIMEOUT" in sql:
            identity = None if sql.startswith("SELECT NULL") else session.id
            self.rows = [
                (
                    identity,
                    session.lock,
                    session.text,
                    session.ansi,
                    1 if "#bench_state" in session.tables else None,
                    2 if "#bench_pending" in session.tables else None,
                )
            ]
        elif "connection_id" in sql:
            if not self.world.identity_available:
                raise RuntimeError("VIEW SERVER STATE permission was denied")
            self.rows = [(session.id,)]
        else:
            for table in ("#bench_state", "#bench_pending"):
                if f"CREATE TABLE {table}" in sql:
                    if table in session.tables:
                        raise RuntimeError(f"There is already an object named '{table}'")
                    session.tables.add(table)
            if "SET LOCK_TIMEOUT" in sql:
                session.lock, session.text, session.ansi = 1000, 2048, 0
            self.rows = []

    async def fetchall(self):
        return self.rows

    async def close(self):
        pass


class FakeConnection:
    world = None

    def __init__(self, session, pool):
        self.session = session
        self.pool = pool
        self.closed = False

    @classmethod
    async def connect(cls, connection_string, autocommit=True, pool=None):
        world = cls.world
        if pool is None:
            return cls(Session(world), None)
        world.connect_calls += 1
        call = world.connect_calls
        await asyncio.sleep(0.001 * call)
        if call == world.fail_connect_at:
            raise RuntimeError(CONNECT_FAILURE)
        if world.slow_after_first and call > 1:
            await asyncio.sleep(60)
        if pool.slots.locked():
            if pool.max_waiting is not None and pool.waiting >= pool.max_waiting:
                error = OperationalError("wait queue full", "wait queue full")
                error.pool_reason = "WaitQueueFull"
                raise error
            pool.waiting += 1
            try:
                await pool.slots.acquire()
            finally:
                pool.waiting -= 1
        else:
            await pool.slots.acquire()
        if pool.idle:
            pool.resets += 1
            session = world.reset(pool, pool.idle.pop())
        else:
            session = Session(world)
        connection = cls(session, pool)
        world.opened.append(connection)
        return connection

    def cursor(self):
        return FakeCursor(self.world, self.session)

    async def close(self):
        world = self.world
        world.close_calls += 1
        if world.close_delay and self.pool is not None:
            await asyncio.sleep(world.close_delay)  # a return cleanup that takes time
        if not self.closed:
            self.closed = True
            if self.pool is not None:
                self.pool.idle.append(self.session)
                self.pool.slots.release()
        if world.close_calls == world.fail_close_at:
            raise RuntimeError(CLOSE_FAILURE)


class World:
    def __init__(self):
        self.sessions = 0
        self.connect_calls = 0
        self.close_calls = 0
        self.fail_connect_at = None
        self.fail_close_at = None
        self.fail_aclose = False
        self.close_delay = 0
        self.slow_after_first = False
        self.identity_available = True
        self.leak_on_reset = None
        self.replace_on_reset = None
        self.replacement_dirty = False
        self.opened = []
        self.pools = []

    def make_pool(self, budgets, max_size, max_waiting=None):
        pool = FakePool(self, max_size, max_waiting)
        self.pools.append(pool)
        return pool

    def reset(self, pool, session):
        """Checkout reset; optionally keep temp tables or hand out a new session."""
        if pool.resets == self.replace_on_reset:
            session = Session(self)
            if self.replacement_dirty:
                session.lock = 1000
            return session
        tables = set(session.tables)
        session.fresh()
        if pool.resets == self.leak_on_reset:
            session.tables = tables
        return session

    def leaked(self):
        return [connection for connection in self.opened if not connection.closed]

    def all_pools_closed(self):
        return bool(self.pools) and all(pool.aclosed for pool in self.pools)


@pytest.fixture
def world(monkeypatch):
    world = World()
    monkeypatch.setattr(FakeConnection, "world", world)
    monkeypatch.setattr(bench, "_AsyncConnection", FakeConnection)
    monkeypatch.setattr(bench, "make_pool", world.make_pool)
    return world


def run(coroutine):
    return asyncio.run(coroutine)


async def raises_and_joins(coroutine):
    """Run a scenario that should fail; return its error and any task left running."""
    with pytest.raises(Exception) as caught:
        await coroutine
    pending = [
        task
        for task in asyncio.all_tasks()
        if task is not asyncio.current_task() and not task.done()
    ]
    for task in pending:
        task.cancel()
    await asyncio.gather(*pending, return_exceptions=True)
    return caught.value, pending


async def cancel_after_first_borrow(coroutine, world):
    task = asyncio.create_task(coroutine)
    while not world.opened:
        await asyncio.sleep(0.001)
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def cancel_when(coroutine, condition):
    """Cancel a scenario once ``condition()`` holds; return tasks it left running."""
    task = asyncio.create_task(coroutine)
    while not condition():
        assert not task.done(), "scenario finished before the cancellation point"
        await asyncio.sleep(0.001)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    pending = [
        other
        for other in asyncio.all_tasks()
        if other is not asyncio.current_task() and not other.done()
    ]
    for other in pending:
        other.cancel()
    await asyncio.gather(*pending, return_exceptions=True)
    return pending


# connect_all


def test_connect_all_closes_successful_borrows_when_one_fails(world):
    world.fail_connect_at = 3

    async def scenario():
        pool = world.make_pool(BUDGETS, 4)
        with pytest.raises(RuntimeError, match=CONNECT_FAILURE):
            await bench.connect_all("cs", pool, 4)

    run(scenario())
    assert len(world.opened) == 3
    assert not world.leaked()


def test_connect_all_closes_successful_borrows_when_cancelled(world):
    world.slow_after_first = True

    async def scenario():
        pool = world.make_pool(BUDGETS, 4)
        await cancel_after_first_borrow(bench.connect_all("cs", pool, 4), world)

    run(scenario())
    assert len(world.opened) == 1
    assert not world.leaked()


# shutdown teardown


def test_shutdown_acquisition_failure_closes_siblings_and_pool(world):
    world.fail_connect_at = 3

    async def scenario():
        error, pending = await raises_and_joins(
            bench.run_shutdown_matrix("cs", [4], 0.5, 1, 1, BUDGETS)
        )
        assert str(error) == CONNECT_FAILURE
        assert not pending

    run(scenario())
    assert len(world.opened) == 3
    assert not world.leaked()
    assert world.all_pools_closed()


def test_shutdown_keeps_original_error_when_teardown_also_fails(world):
    world.fail_close_at = 1  # first idle return, before aclose() starts
    world.fail_aclose = True

    async def scenario():
        error, pending = await raises_and_joins(
            bench.run_shutdown_matrix("cs", [4], 0.5, 1, 1, BUDGETS)
        )
        assert str(error) == CLOSE_FAILURE
        assert not pending

    run(scenario())
    assert not world.leaked()
    assert world.all_pools_closed()


def test_shutdown_cancel_during_connect_closes_borrow_and_pool(world):
    world.slow_after_first = True
    run(cancel_after_first_borrow(bench.run_shutdown_matrix("cs", [4], 0.5, 1, 1, BUDGETS), world))
    assert len(world.opened) == 1
    assert not world.leaked()
    assert world.all_pools_closed()


def test_shutdown_cancel_while_borrowers_return_closes_them_and_pool(world):
    world.close_delay = 0.05

    async def scenario():
        # Calls 1-2 are the idle returns before aclose(); 3-4 are the borrowers.
        pending = await cancel_when(
            bench.run_shutdown_matrix("cs", [4], 0.5, 10, 1, BUDGETS),
            lambda: world.close_calls >= 3,
        )
        assert not pending

    run(scenario())
    assert len(world.opened) == 4
    assert not world.leaked()
    assert world.all_pools_closed()


def test_shutdown_return_start_metric_applies_only_to_borrowed_rows(world):
    rows = run(bench.run_shutdown_matrix("cs", [2], 0.5, 1, 2, BUDGETS))
    by_mode = {row["mode"]: row for row in rows}
    assert by_mode["idle"]["return_start_to_aclose_end"] is None
    assert by_mode["borrowed"]["return_start_to_aclose_end"]["count"] == 2
    assert "after_last_return" not in json.dumps(rows)
    assert not world.leaked()
    assert all(pool.aclosed == 1 for pool in world.pools)


# saturation teardown and modeled waves


def test_saturation_holder_acquisition_failure_closes_siblings_and_pool(world):
    world.fail_connect_at = 3

    async def scenario():
        error, pending = await raises_and_joins(bench.run_saturation("cs", 4, [1], 1, 4, BUDGETS))
        assert str(error) == CONNECT_FAILURE
        assert not pending

    run(scenario())
    assert len(world.opened) == 3
    assert not world.leaked()
    assert world.all_pools_closed()


def test_saturation_holder_close_failure_joins_waiters_and_closes_pool(world):
    world.fail_close_at = 2

    async def scenario():
        error, pending = await raises_and_joins(bench.run_saturation("cs", 4, [2], 5, 4, BUDGETS))
        assert str(error) == CLOSE_FAILURE
        assert not pending

    run(scenario())
    assert len(world.opened) == 12  # 4 holders, then 8 waiters served after they return
    assert not world.leaked()
    assert world.all_pools_closed()


def test_saturation_cancel_during_connect_closes_borrow_and_pool(world):
    world.slow_after_first = True
    run(cancel_after_first_borrow(bench.run_saturation("cs", 4, [1], 1, 4, BUDGETS), world))
    assert len(world.opened) == 1
    assert not world.leaked()
    assert world.all_pools_closed()


def test_saturation_cancel_while_holders_return_joins_waiters_and_closes_pool(world):
    world.close_delay = 0.05

    async def scenario():
        pending = await cancel_when(
            bench.run_saturation("cs", 2, [2], 10, 2, BUDGETS), lambda: world.close_calls >= 1
        )
        assert not pending

    run(scenario())
    assert not world.leaked()
    assert world.all_pools_closed()


def test_saturation_cancel_while_waiters_run_joins_them_and_closes_pool(world):
    async def scenario():
        # Two holders, then a waiter has borrowed and is holding its connection.
        pending = await cancel_when(
            bench.run_saturation("cs", 2, [2], 50, 2, BUDGETS), lambda: len(world.opened) > 2
        )
        assert not pending

    run(scenario())
    assert len(world.opened) > 2
    assert not world.leaked()
    assert world.all_pools_closed()


def test_saturation_models_admissions_and_waves_for_bounded_queue(world):
    rows = run(bench.run_saturation("cs", 2, [3], 50, 2, BUDGETS))
    unlimited, bounded = rows
    assert unlimited["max_waiting"] is None
    assert unlimited["modeled_admitted_waiters"] == 6
    assert unlimited["expected_waves"] == 3
    assert unlimited["expected_last_wave_ms"] == 150
    assert unlimited["outcomes"] == {"done": 6, "other": 0}
    assert bounded["max_waiting"] == 2
    assert bounded["modeled_admitted_waiters"] == 2
    assert bounded["expected_waves"] == 1
    assert bounded["expected_last_wave_ms"] == 50
    assert bounded["outcomes"] == {"done": 2, "full": 4, "other": 0}
    assert 'admitted_waiters"' not in json.dumps(rows).replace("modeled_admitted_waiters", "")
    assert not world.leaked()


# cleanup matrix classification


def cleanup_rows(world):
    rows = run(bench.run_cleanup_matrix("cs", 2, [100], 10, BUDGETS))
    json.dumps(rows)  # the row must stay exportable
    assert not world.leaked()
    assert world.all_pools_closed()
    return {row["state"]: row for row in rows}


def classification(row):
    return (
        row["close"]["count"],
        row["reused"],
        row["reuse_unverified"],
        row["replaced"],
        row["reset_leaks"],
        row["stopped_early"],
    )


def test_cleanup_clean_reuse_is_verified(world):
    rows = cleanup_rows(world)
    assert len(rows) == 4
    assert {classification(row) for row in rows.values()} == {(2, 2, 0, 0, 0, None)}


def test_cleanup_verified_leak_is_reported_and_stops_the_cell(world):
    world.leak_on_reset = 2  # the first checked checkout, after cycle 1's timed close
    rows = cleanup_rows(world)
    stopped = {"cycle": 2, "reason": "reset leak"}
    assert classification(rows["open txn (10 rows)"]) == (1, 1, 0, 0, 1, stopped)
    assert classification(rows["session state"]) == (1, 1, 0, 0, 1, stopped)
    # States that create no temp table have nothing to leak.
    assert classification(rows["clean"]) == (2, 2, 0, 0, 0, None)
    assert classification(rows["unread 100 rows"]) == (2, 2, 0, 0, 0, None)


def test_cleanup_unknown_identity_is_unverified_and_leak_stops_the_cell(world):
    world.identity_available = False
    world.leak_on_reset = 2
    rows = cleanup_rows(world)
    stopped = {"cycle": 2, "reason": "identity unknown"}
    assert classification(rows["session state"]) == (1, 0, 1, 0, 0, stopped)
    assert classification(rows["clean"]) == (2, 0, 2, 0, 0, None)


def test_cleanup_clean_replacement_is_counted_not_stopped(world):
    world.replace_on_reset = 2
    rows = cleanup_rows(world)
    assert {classification(row) for row in rows.values()} == {(2, 1, 0, 1, 0, None)}


def test_cleanup_replacement_differing_from_baseline_stops_the_cell(world):
    world.replace_on_reset = 2
    world.replacement_dirty = True
    rows = cleanup_rows(world)
    stopped = {"cycle": 2, "reason": "replacement differs from baseline"}
    assert [classification(row) for row in rows.values()] == [(1, 0, 0, 1, 0, stopped)] * 4


# CLI validation


@pytest.fixture
def cli(monkeypatch, capsys):
    monkeypatch.setenv("DB_CONNECTION_STRING", "Server=unused")

    def no_database(connection_string):
        raise AssertionError("database work started before argument validation")

    monkeypatch.setattr(bench, "collect_environment", no_database)

    def invoke(*arguments):
        monkeypatch.setattr(sys, "argv", ["bench_async_pool.py", *arguments])
        with pytest.raises(SystemExit) as exited:
            bench.main()
        assert exited.value.code == 2
        return capsys.readouterr().err

    return invoke


@pytest.mark.parametrize(
    ("arguments", "message"),
    [
        (["--iterations", "0"], "must be positive"),
        (["--depths", "1,,2"], "expected comma-separated integers"),
        (["--unread-rows", "1e3"], "expected comma-separated integers"),
        (["--shutdown-connections", "a"], "expected comma-separated integers"),
        (["--saturation-levels", ""], "expected comma-separated integers"),
        (["--cancel-rates", "0,x"], "expected comma-separated numbers"),
        (["--cancel-rates", "1.5"], "cancel rates between 0 and 1"),
        (["--depths", "0"], "depths must be positive"),
        (["--unread-rows", "1000000001"], "at most 1000000000"),
        (["--cleanup-iterations", "0"], "must be positive"),
        (["--shutdown-borrowed", "0"], "shutdown-borrowed must be in (0, 1]"),
        (["--acquire-timeout", "nan"], "timeouts must be finite and positive"),
        (["--cleanup-timeout", "inf"], "timeouts must be finite and positive"),
        (["--hold-ms", "-1"], "hold durations must be finite and nonnegative"),
        (["--saturation-max-waiting", "0"], "saturation-max-waiting must be positive"),
    ],
)
def test_cli_rejects_bad_arguments_with_usage_error(cli, arguments, message):
    assert message in cli(*arguments)


def test_cli_requires_connection_string(cli, monkeypatch):
    monkeypatch.delenv("DB_CONNECTION_STRING")
    assert "DB_CONNECTION_STRING is required" in cli()


def test_cli_rejects_unwritable_json_before_database_work(cli, tmp_path):
    target = tmp_path / "no" / "such" / "dir" / "out.json"
    assert "cannot write --json" in cli("--json", str(target))
    assert not target.parent.exists()


def test_cli_json_check_neither_creates_nor_truncates(monkeypatch, tmp_path):
    monkeypatch.setenv("DB_CONNECTION_STRING", "Server=unused")

    def stop(connection_string):
        raise RuntimeError("stop after validation")

    monkeypatch.setattr(bench, "collect_environment", stop)
    existing = tmp_path / "existing.json"
    existing.write_text("previous results", encoding="utf-8")
    for target in (tmp_path / "new.json", existing):
        monkeypatch.setattr(sys, "argv", ["bench_async_pool.py", "--json", str(target)])
        with pytest.raises(RuntimeError, match="stop after validation"):
            bench.main()
    assert not (tmp_path / "new.json").exists()
    assert existing.read_text(encoding="utf-8") == "previous results"


def test_list_arguments_parse_valid_values():
    assert bench.int_list("1,2,10") == [1, 2, 10]
    assert bench.float_list("0,0.1,0.25") == [0.0, 0.1, 0.25]
