"""Reproducible async connection-pool acquisition benchmark."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import datetime
import importlib.metadata
import json
import math
import os
import platform
import random
import statistics
import subprocess  # nosec B404 - fixed git argv for the environment banner
import sys
import time
import warnings
from collections import Counter
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import asdict, dataclass
from typing import Any

from mssql_python import OperationalError, connect
from mssql_python.async_query import _AsyncConnection, _AsyncPool

# Generated rowset independent of catalog size: nine cross-joined 10-row
# VALUES lists give up to 10**9 rows, so TOP returns exactly the requested
# count. No CTE, so it nests as a derived table and after INSERT.
ROWSET_CAPACITY = 10**9
ROWSET_SQL = (
    "SELECT TOP ({rows}) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n, "
    "REPLICATE('x', 100) AS payload FROM "
    + " CROSS JOIN ".join(
        f"(VALUES (0),(0),(0),(0),(0),(0),(0),(0),(0),(0)) AS d{level}(x)" for level in range(1, 10)
    )
)
# Physical connection identity: the connection_id of the session's physical
# (non-MARS) connection. A replacement session can reuse a SPID, so SPID-based
# identity can count a replacement as reuse. Needs VIEW SERVER STATE; without
# it the identity is NULL and reuse is reported as unverified.
CONNECTION_ID_SQL = (
    "(SELECT TOP (1) CONVERT(VARCHAR(36), connection_id) FROM sys.dm_exec_connections "
    "WHERE session_id = @@SPID AND parent_connection_id IS NULL)"
)
# Physical connection identity, then every setting the session-state workload
# changes (LOCK_TIMEOUT, TEXTSIZE, ANSI_WARNINGS) and the temp tables the
# workloads create. Checkout reset must return all of these to a fresh
# session's values.
SESSION_SQL = (
    "SELECT {identity}, @@LOCK_TIMEOUT, @@TEXTSIZE, @@OPTIONS & 8, "
    "OBJECT_ID('tempdb..#bench_state'), OBJECT_ID('tempdb..#bench_pending')"
)
SESSION_STATE_SQL = (
    "SET LOCK_TIMEOUT 1000; SET TEXTSIZE 2048; SET ANSI_WARNINGS OFF; "
    "CREATE TABLE #bench_state (n INT PRIMARY KEY); "
    "INSERT INTO #bench_state SELECT n FROM ({rowset}) AS r"
)


@dataclass(frozen=True)
class Budgets:
    acquire: float
    cleanup: float
    shutdown: float


def percentile(samples: list[float], value: float) -> float:
    ordered = sorted(samples)
    index = min(len(ordered) - 1, max(0, round((len(ordered) - 1) * value)))
    return ordered[index]


def summarize(samples: list[float]) -> dict[str, float | int]:
    if not samples:
        return {"count": 0}
    return {
        "count": len(samples),
        "median_ms": statistics.median(samples),
        "p95_ms": percentile(samples, 0.95),
        "p99_ms": percentile(samples, 0.99),
        "max_ms": max(samples),
        "mean_ms": statistics.fmean(samples),
    }


def report(name: str, samples: list[float]) -> dict[str, float | int]:
    print(
        f"{name:32} count={len(samples):5d} "
        f"median={statistics.median(samples):8.3f} ms "
        f"p95={percentile(samples, 0.95):8.3f} ms "
        f"p99={percentile(samples, 0.99):8.3f} ms"
    )
    return summarize(samples)


def budget_share(milliseconds: float, seconds: float) -> float:
    return milliseconds / (seconds * 1000)


def stats_text(samples: list[float]) -> str:
    if not samples:
        return f"{'-':>8} {'-':>8} {'-':>8} {'-':>8}"
    return (
        f"{statistics.median(samples):8.3f} {percentile(samples, 0.95):8.3f} "
        f"{percentile(samples, 0.99):8.3f} {max(samples):8.3f}"
    )


def make_pool(budgets: Budgets, max_size: int, max_waiting: int | None = None) -> _AsyncPool:
    return _AsyncPool(
        acquire_timeout=budgets.acquire,
        cleanup_timeout=budgets.cleanup,
        shutdown_timeout=budgets.shutdown,
        max_size=max_size,
        max_waiting=max_waiting,
    )


def pool_reason(error: OperationalError) -> str:
    reason = getattr(error, "pool_reason", None)
    return {"AcquireTimeout": "timeout", "WaitQueueFull": "full"}.get(reason or "", "other")


async def measure(iterations: int, operation: Callable[[], Awaitable[None]]) -> list[float]:
    samples = []
    for _ in range(iterations):
        started = time.perf_counter()
        await operation()
        samples.append((time.perf_counter() - started) * 1000)
    return samples


async def run_async(
    connection_string: str, iterations: int, concurrency: int, max_size: int, budgets: Budgets
) -> dict[str, Any]:
    async def direct() -> None:
        connection = await _AsyncConnection.connect(connection_string, autocommit=True)
        await connection.close()

    pool = make_pool(budgets, max_size, max_waiting=concurrency)

    async def acquire() -> _AsyncConnection:
        return await _AsyncConnection.connect(
            connection_string,
            autocommit=True,
            pool=pool,
        )

    with warnings.catch_warnings():
        warnings.simplefilter("ignore", FutureWarning)
        direct_samples = await measure(iterations, direct)
        await (await acquire()).close()  # warm one physical connection before measuring hits
        checkout_samples: list[float] = []
        return_samples: list[float] = []
        pooled_samples: list[float] = []
        for _ in range(iterations):
            started = time.perf_counter()
            connection = await acquire()
            acquired = time.perf_counter()
            await connection.close()
            finished = time.perf_counter()
            checkout_samples.append((acquired - started) * 1000)
            return_samples.append((finished - acquired) * 1000)
            pooled_samples.append((finished - started) * 1000)

        ready = asyncio.Event()

        async def contended() -> float:
            await ready.wait()
            started = time.perf_counter()
            connection = await acquire()
            elapsed = (time.perf_counter() - started) * 1000
            await connection.close()
            return elapsed

        tasks = [asyncio.create_task(contended()) for _ in range(concurrency)]
        ready.set()
        contention_samples = await asyncio.gather(*tasks)
        await pool.aclose()

    return {
        "direct_connect_close": report("async direct connect/close", direct_samples),
        "pooled_hit_reset_return": report("async pooled hit/reset/return", pooled_samples),
        "pooled_checkout_reset": report("  checkout (connect, reset)", checkout_samples),
        "pooled_return_cleanup": report("  return (close, cleanup)", return_samples),
        "contended_acquire": report(f"async contended acquire max={max_size}", contention_samples),
    }


async def run_queue_matrix(
    connection_string: str,
    max_size: int,
    depths: list[int],
    cancel_rates: list[float],
    hold_ms: float,
    budgets: Budgets,
    seed: int,
) -> list[dict[str, Any]]:
    """Measure contended acquisition across queue depth and cancellation rate.

    Each cell starts ``depth * max_size`` callers against a warmed pool. A random
    ``cancel_rate`` share of callers is cancelled at a uniform time across the
    expected drain window, so cancellations land while queued, around
    assignment, and while holding a connection.
    """
    rng = random.Random(seed)  # DevSkim: ignore DS148264 - reproducible benchmark timing
    rows: list[dict[str, Any]] = []
    print(
        f"{'max_waiting':>11} {'callers':>7} {'cancel':>6} {'done':>5} {'cxl_wait':>8} "
        f"{'cxl_hold':>8} {'timeout':>7} {'full':>5} {'other':>5} {'conn/s':>8} "
        f"{'p50 ms':>8} {'p95 ms':>8} {'p99 ms':>8}"
    )
    for max_waiting in (None, 2 * max_size):
        for depth in depths:
            for rate in cancel_rates:
                pool = make_pool(budgets, max_size, max_waiting)
                warm = [
                    await _AsyncConnection.connect(connection_string, autocommit=True, pool=pool)
                    for _ in range(max_size)
                ]
                for connection in warm:
                    await connection.close()

                callers = depth * max_size
                outcomes: Counter[str] = Counter()
                waits: list[float] = []
                acquired: set[int] = set()
                ready = asyncio.Event()

                async def caller(index: int) -> None:
                    await ready.wait()
                    started = time.perf_counter()
                    try:
                        connection = await _AsyncConnection.connect(
                            connection_string, autocommit=True, pool=pool
                        )
                    except OperationalError as error:
                        outcomes[pool_reason(error)] += 1
                        return
                    waited = (time.perf_counter() - started) * 1000
                    acquired.add(index)
                    try:
                        await asyncio.sleep(hold_ms / 1000)
                    finally:
                        await connection.close()
                    waits.append(waited)
                    outcomes["done"] += 1

                tasks = [asyncio.create_task(caller(index)) for index in range(callers)]
                drain = callers / max_size * hold_ms / 1000
                cancelled = rng.sample(range(callers), round(rate * callers))
                loop = asyncio.get_running_loop()
                for index in cancelled:
                    loop.call_later(rng.uniform(0, drain), tasks[index].cancel)

                started = time.perf_counter()
                ready.set()
                results = await asyncio.gather(*tasks, return_exceptions=True)
                wall = time.perf_counter() - started
                for index, result in enumerate(results):
                    if isinstance(result, asyncio.CancelledError):
                        outcomes["cxl_hold" if index in acquired else "cxl_wait"] += 1
                    elif isinstance(result, BaseException):
                        outcomes["other"] += 1
                await pool.aclose()

                percentile_text = (
                    f"{statistics.median(waits):8.3f} {percentile(waits, 0.95):8.3f} "
                    f"{percentile(waits, 0.99):8.3f}"
                    if waits
                    else f"{'-':>8} {'-':>8} {'-':>8}"
                )
                print(
                    f"{str(max_waiting):>11} {callers:7d} {rate:6.2f} {outcomes['done']:5d} "
                    f"{outcomes['cxl_wait']:8d} {outcomes['cxl_hold']:8d} "
                    f"{outcomes['timeout']:7d} {outcomes['full']:5d} {outcomes['other']:5d} "
                    f"{outcomes['done'] / wall:8.1f} {percentile_text}"
                )
                rows.append(
                    {
                        "max_waiting": max_waiting,
                        "callers": callers,
                        "cancel_rate": rate,
                        "outcomes": dict(outcomes),
                        "throughput_per_s": outcomes["done"] / wall,
                        "acquire_wait": summarize(waits),
                    }
                )
    return rows


async def verify_rowset(connection: _AsyncConnection, rows: int) -> None:
    """Fail before timing unless the generated rowset has exactly ``rows`` rows."""
    cursor = connection.cursor()
    try:
        await cursor.execute(f"SELECT COUNT_BIG(*) FROM ({ROWSET_SQL.format(rows=rows)}) AS r")
        produced = (await cursor.fetchall())[0][0]
    finally:
        await cursor.close()
    if produced != rows:
        raise RuntimeError(f"generated rowset returned {produced} rows, expected {rows}")


def cleanup_states(unread_rows: list[int], txn_rows: int) -> list[tuple[str, bool, list[str]]]:
    """Return (name, autocommit, statements) for each borrowed-session state."""
    states = [
        ("clean", True, []),
        (
            f"open txn ({txn_rows} rows)",
            False,
            [
                "CREATE TABLE #bench_pending (n INT, payload VARCHAR(100)); "
                f"INSERT INTO #bench_pending {ROWSET_SQL.format(rows=txn_rows)}"
            ],
        ),
    ]
    states += [
        (f"unread {rows} rows", True, [ROWSET_SQL.format(rows=rows)]) for rows in unread_rows
    ]
    states.append(
        (
            "session state",
            True,
            [SESSION_STATE_SQL.format(rowset=ROWSET_SQL.format(rows=1000))],
        )
    )
    return states


async def run_cleanup_matrix(
    connection_string: str,
    iterations: int,
    unread_rows: list[int],
    txn_rows: int,
    budgets: Budgets,
) -> list[dict[str, Any]]:
    """Measure return cleanup (``close()``) by the borrowed session's state.

    A single-slot pool keeps one physical session. Each sample borrows it,
    records its identity, leaves it in the given state and times ``close()``.
    The following checkout is timed too, so it includes reset after that state,
    and reports whether the same physical connection (``connection_id``) came
    back, or that it could not be verified, and whether any setting or temp
    table checked by ``SESSION_SQL`` differs from the fresh session's baseline.
    An untimed warm-up cycle comes first and its return is not checked; a
    final verification-only checkout checks the last timed close, so every
    timed close has exactly one timed, checked checkout. Each checked checkout
    counts as reused, replaced or identity unknown. If its settings differ from
    the baseline the cell records why in ``stopped_early`` (reset leak,
    identity unknown or replacement differs from baseline), releases that
    connection untimed and stops, so the row still reports the completed
    samples; ``reset_leaks`` counts only the verified-reuse case.
    Setup failures release the connection untimed and re-raise.
    """
    rows: list[dict[str, Any]] = []
    print(
        f"{'state':>22} {'count':>5} {'close p50':>9} {'p95':>8} {'p99':>8} {'max':>8} "
        f"{'p99/bdg':>7} {'max/bdg':>7} {'reused':>6} {'unver':>5} {'repl':>4} {'leaks':>5} "
        f"{'errors':>6} "
        f"{'chk p50':>8} {'chk p99':>8}"
    )
    identity_sql = CONNECTION_ID_SQL
    connection = await _AsyncConnection.connect(connection_string, autocommit=True)
    try:
        for count in sorted({*unread_rows, txn_rows, 1000}):
            await verify_rowset(connection, count)
        cursor = connection.cursor()
        try:
            await cursor.execute(f"SELECT {CONNECTION_ID_SQL}")
            await cursor.fetchall()
        except Exception as error:  # pylint: disable=broad-exception-caught
            identity_sql = "NULL"
            print(
                f"warning: connection_id unavailable ({error}); reuse is reported as unverified",
                file=sys.stderr,
            )
        finally:
            await cursor.close()
    finally:
        await connection.close()
    session_sql = SESSION_SQL.format(identity=identity_sql)
    for name, autocommit, statements in cleanup_states(unread_rows, txn_rows):
        pool = make_pool(budgets, max_size=1)
        close_samples: list[float] = []
        checkout_samples: list[float] = []
        reused = unverified = replaced = leaks = 0
        errors: Counter[str] = Counter()
        previous: str | None = None
        baseline: tuple[Any, ...] | None = None
        stopped: dict[str, Any] | None = None
        try:
            # Cycle 0 is an untimed warm-up whose fresh session supplies the
            # baseline settings; its return is neither timed nor checked.
            # Cycles 1..iterations each time one close(), and the checkout of
            # the next cycle checks it, so a final verification-only cycle
            # checks the last timed close.
            for iteration in range(iterations + 2):
                measured_close = 0 < iteration <= iterations
                started = time.perf_counter()
                connection = await _AsyncConnection.connect(
                    connection_string, autocommit=autocommit, pool=pool
                )
                checkout_ms = (time.perf_counter() - started) * 1000
                try:
                    cursor = connection.cursor()
                    await cursor.execute(session_sql)
                    session = tuple((await cursor.fetchall())[0])
                    identity, settings = session[0], session[1:]
                    if baseline is None:
                        baseline = settings
                    if iteration > 1:
                        checkout_samples.append(checkout_ms)
                        if identity is None or previous is None:
                            unverified += 1
                            outcome = "identity unknown"
                        elif identity == previous:
                            reused += 1
                            outcome = "reset leak"
                        else:
                            replaced += 1
                            outcome = "replacement differs from baseline"
                        if settings != baseline:
                            # A leaked setting or temp table would make the
                            # next setup fail (CREATE TABLE) before the row is
                            # reported, so record it and stop this cell.
                            # reset_leaks counts only a verified reuse.
                            if outcome == "reset leak":
                                leaks += 1
                            stopped = {"cycle": iteration, "reason": outcome}
                    previous = identity
                    # The verification-only cycle leaves the session clean.
                    setup = statements if iteration <= iterations and stopped is None else []
                    for statement in setup:
                        # A plain batch: a prepared statement would scope SET
                        # options and temp tables to itself, leaving nothing
                        # for return cleanup or checkout reset to handle.
                        await cursor.execute(statement, use_prepare=False)
                    if iteration == 0 and name == "session state":
                        # The leak check is only meaningful if the workload
                        # changes every checked setting and creates its table.
                        await cursor.execute(session_sql)
                        applied = tuple((await cursor.fetchall())[0])[1:]
                        changed = [new != old for new, old in zip(applied, baseline)]
                        # LOCK_TIMEOUT, TEXTSIZE, ANSI_WARNINGS, #bench_state; not #bench_pending
                        if changed != [True, True, True, True, False]:
                            raise RuntimeError(
                                f"session state workload did not change the checked "
                                f"settings: baseline={baseline} applied={applied}"
                            )
                except BaseException:
                    with contextlib.suppress(Exception):
                        await connection.close()
                    raise
                if stopped is not None:
                    # Released outside the timer; not a cleanup sample.
                    with contextlib.suppress(Exception):
                        await connection.close()
                    break
                close_error: Exception | None = None
                started = time.perf_counter()
                try:
                    await connection.close()
                except Exception as error:  # pylint: disable=broad-exception-caught
                    close_error = error
                # Stop the timer before any error handling.
                close_ms = (time.perf_counter() - started) * 1000
                if measured_close:
                    close_samples.append(close_ms)
                    if close_error is not None:
                        errors[
                            f"{type(close_error).__name__}: "
                            f"{str(close_error).split('DDBC Error: ')[-1]}"
                        ] += 1
        finally:
            await pool.aclose()
        summary = summarize(close_samples)
        row = {
            "state": name,
            "autocommit": autocommit,
            "close": summary,
            "checkout_after": summarize(checkout_samples),
            "p99_budget_share": budget_share(summary["p99_ms"], budgets.cleanup),
            "max_budget_share": budget_share(summary["max_ms"], budgets.cleanup),
            "reused": reused,
            "reuse_unverified": unverified,
            "replaced": replaced,
            "reset_leaks": leaks,
            "stopped_early": stopped,
            "close_errors": dict(errors),
        }
        rows.append(row)
        print(
            f"{name:>22} {len(close_samples):5d} {stats_text(close_samples)} "
            f"{row['p99_budget_share']:7.4f} {row['max_budget_share']:7.4f} "
            f"{reused:6d} {unverified:5d} {replaced:4d} {leaks:5d} {sum(errors.values()):6d} "
            f"{statistics.median(checkout_samples):8.3f} {percentile(checkout_samples, 0.99):8.3f}"
        )
        if unverified:
            print(f"{'':>22} reuse unverified x{unverified}: physical connection_id unavailable")
        if stopped is not None:
            print(f"{'':>22} stopped at cycle {stopped['cycle']}: {stopped['reason']}")
        for message, count in errors.items():
            print(f"{'':>22} close error x{count}: {message}")
    return rows


async def settle(tasks: Iterable[asyncio.Task[Any]], cancel_on_interrupt: bool = False) -> None:
    """Wait until every task is done, even if this task is cancelled meanwhile.

    ``return_exceptions=True`` does not stop a cancelled ``gather()`` from
    abandoning its children, so teardown waits with ``asyncio.wait()``, which
    leaves them running. A cancellation that arrives while waiting is re-raised
    once everything has settled; with ``cancel_on_interrupt`` it also cancels
    the tasks still running (waiters), otherwise they run to completion
    (closes).
    """
    interrupted: asyncio.CancelledError | None = None
    pending = {task for task in tasks if not task.done()}
    while pending:
        try:
            await asyncio.wait(pending)
        except asyncio.CancelledError as error:
            interrupted = error
            if cancel_on_interrupt:
                for task in pending:
                    task.cancel()
        pending = {task for task in pending if not task.done()}
    if interrupted is not None:
        raise interrupted


def task_failures(tasks: Iterable[asyncio.Task[Any]]) -> list[BaseException]:
    """Return the exception of each finished task that failed or was cancelled."""
    failures: list[BaseException] = []
    for task in tasks:
        if task.cancelled():
            failures.append(asyncio.CancelledError())
        else:
            error = task.exception()
            if error is not None:
                failures.append(error)
    return failures


async def close_all(connections: list[_AsyncConnection]) -> list[BaseException]:
    """Close every connection and return the failures.

    Every close runs to completion even if this is cancelled, which is then
    re-raised.
    """
    tasks = [asyncio.create_task(connection.close()) for connection in connections]
    await settle(tasks)
    return task_failures(tasks)


async def connect_all(
    connection_string: str, pool: _AsyncPool, count: int
) -> list[_AsyncConnection]:
    """Borrow ``count`` connections; if any fails or this is cancelled, close the rest."""
    tasks = [
        asyncio.create_task(_AsyncConnection.connect(connection_string, autocommit=True, pool=pool))
        for _ in range(count)
    ]
    try:
        results = await asyncio.gather(*tasks, return_exceptions=True)
    except BaseException:
        # return_exceptions does not cover cancelling the gather itself; wait
        # for every borrow to settle and return the ones that succeeded.
        for task in tasks:
            task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await settle(tasks)
        borrowed = [task.result() for task in tasks if not task_failures([task])]
        with contextlib.suppress(asyncio.CancelledError):
            await close_all(borrowed)
        raise
    connections = [result for result in results if isinstance(result, _AsyncConnection)]
    for result in results:
        if isinstance(result, BaseException):
            await close_all(connections)
            raise result
    return connections


async def close_pool(pool: _AsyncPool) -> list[BaseException]:
    """Close the pool and return the failure instead of raising it.

    ``aclose()`` runs to completion even if this is cancelled, which is then
    re-raised.
    """
    task = asyncio.create_task(pool.aclose())
    await settle([task])
    return task_failures([task])


async def timed_aclose(pool: _AsyncPool) -> tuple[float, str | None]:
    """Return when ``aclose()`` finished and its pool_reason if it failed."""
    try:
        await pool.aclose()
    except OperationalError as error:
        return time.perf_counter(), getattr(error, "pool_reason", None) or "other"
    return time.perf_counter(), None


async def run_shutdown_matrix(
    connection_string: str,
    connection_counts: list[int],
    borrowed_share: float,
    hold_ms: float,
    repeats: int,
    budgets: Budgets,
) -> list[dict[str, Any]]:
    """Time ``aclose()`` with K pooled connections, idle or partly borrowed.

    ``max_size`` equals K. In the borrowed mode a share of the K connections is
    still checked out when ``aclose()`` starts and is returned after
    ``hold_ms``, so the elapsed time includes that wait and the return cleanup.
    ``from_ret`` (``return_start_to_aclose_end``) is the time from the
    borrowers starting to return to ``aclose()`` finishing, so it covers their
    return cleanup; it is negative when ``aclose()`` gave up first
    (ShutdownTimeout) and does not apply to idle rows. Teardown (closing any
    still-borrowed connections, joining ``aclose()`` and closing the pool)
    runs even if a step fails, and the original error is re-raised.
    """
    rows: list[dict[str, Any]] = []
    print(
        f"{'conns':>5} {'mode':>8} {'borrowed':>8} {'runs':>4} {'p50 ms':>9} {'max ms':>9} "
        f"{'max/bdg':>7} {'from_ret':>9} {'errors':>6}"
    )
    for count in connection_counts:
        for mode in ("idle", "borrowed"):
            borrowed = max(1, round(count * borrowed_share)) if mode == "borrowed" else 0
            samples: list[float] = []
            tails: list[float] = []
            errors: Counter[str] = Counter()
            for _ in range(repeats):
                pool = make_pool(budgets, max_size=count)
                held: list[_AsyncConnection] = []
                closing: asyncio.Task[tuple[float, str | None]] | None = None
                pool_closed = False
                teardown: list[BaseException] = []
                try:
                    connections = await connect_all(connection_string, pool, count)
                    held = connections[:borrowed]
                    failures = await close_all(connections[borrowed:])
                    if failures:
                        raise failures[0]
                    started = time.perf_counter()
                    closing = asyncio.create_task(timed_aclose(pool))
                    if borrowed:
                        await asyncio.sleep(hold_ms / 1000)
                    returned = time.perf_counter()
                    if borrowed:
                        returning, held = held, []
                        failed = len(await close_all(returning))
                        if failed:
                            errors["return"] += failed
                    finished, reason = await closing
                    if reason:
                        errors[reason] += 1
                        await pool.aclose()  # a later aclose() finishes a timed-out shutdown
                    pool_closed = True
                    samples.append((finished - started) * 1000)
                    if borrowed:
                        tails.append((finished - returned) * 1000)
                finally:
                    # Nested so an interruption at any step still reaches pool closure.
                    try:
                        try:
                            teardown += await close_all(held)
                        finally:
                            if closing is not None:
                                await settle([closing])
                    finally:
                        if not pool_closed:
                            teardown += await close_pool(pool)
                if teardown:
                    raise teardown[0]
            row = {
                "connections": count,
                "mode": mode,
                "borrowed": borrowed,
                "hold_ms": hold_ms if borrowed else 0,
                "aclose": summarize(samples),
                # Signed: negative when aclose() timed out before the returns.
                "return_start_to_aclose_end": summarize(tails) if borrowed else None,
                "max_budget_share": budget_share(max(samples), budgets.shutdown),
                "errors": dict(errors),
            }
            rows.append(row)
            tail_text = f"{statistics.median(tails):9.3f}" if tails else f"{'-':>9}"
            print(
                f"{count:5d} {mode:>8} {borrowed:8d} {repeats:4d} "
                f"{statistics.median(samples):9.3f} {max(samples):9.3f} "
                f"{row['max_budget_share']:7.4f} {tail_text} "
                f"{sum(errors.values()):6d}"
            )
            for reason, failures in errors.items():
                print(f"{'':>5} {mode:>8} error x{failures}: {reason}")
    return rows


async def run_saturation(
    connection_string: str,
    max_size: int,
    levels: list[int],
    hold_ms: float,
    bounded_waiting: int,
    budgets: Budgets,
) -> list[dict[str, Any]]:
    """Measure waiting acquirers while every pool slot is borrowed.

    All ``max_size`` slots are borrowed first. Then ``level * max_size``
    waiters start together; holders and waiters each keep a connection for
    ``hold_ms``. With unlimited ``max_waiting`` waiters are served in
    ``level`` waves; with ``max_waiting=bounded_waiting`` callers beyond that
    limit get WaitQueueFull at once, so only the admitted waiters form waves.
    The admitted count is modeled as ``min(waiters, max_waiting)``, assuming
    every caller reaches admission while all slots are held; it is not the
    observed count. The last admitted wave waits roughly ``waves * hold_ms``.
    Each level runs with unlimited ``max_waiting`` and with
    ``max_waiting=bounded_waiting``. Teardown (closing holders, joining
    waiters and closing the pool) runs even if a step fails, and the original
    error is re-raised; waiters are cancelled first if the run itself failed.
    """
    rows: list[dict[str, Any]] = []
    budget_ms = budgets.acquire * 1000
    print(
        f"{'max_waiting':>11} {'level':>5} {'waiters':>7} {'done':>5} {'timeout':>7} "
        f"{'full':>5} {'other':>5} {'>=50%':>5} {'>=80%':>5} "
        f"{'p50 ms':>8} {'p95 ms':>8} {'p99 ms':>8} {'max ms':>8} {'max/bdg':>7} "
        f"{'exp ms':>8}"
    )
    for max_waiting in (None, bounded_waiting):
        for level in levels:
            pool = make_pool(budgets, max_size, max_waiting)
            holders: list[_AsyncConnection] = []
            tasks: list[asyncio.Task[None]] = []
            outcomes: Counter[str] = Counter()
            waits: list[float] = []
            rejections: list[float] = []
            timeouts: list[float] = []
            ready = asyncio.Event()

            async def waiter() -> None:
                await ready.wait()
                started = time.perf_counter()
                try:
                    connection = await _AsyncConnection.connect(
                        connection_string, autocommit=True, pool=pool
                    )
                except OperationalError as error:
                    reason = pool_reason(error)
                    outcomes[reason] += 1
                    elapsed = (time.perf_counter() - started) * 1000
                    if reason == "full":
                        rejections.append(elapsed)
                    elif reason == "timeout":
                        timeouts.append(elapsed)
                    return
                waited = (time.perf_counter() - started) * 1000
                try:
                    await asyncio.sleep(hold_ms / 1000)
                finally:
                    await connection.close()
                waits.append(waited)
                outcomes["done"] += 1

            waiters = level * max_size
            modeled_admitted = waiters if max_waiting is None else min(waiters, max_waiting)
            waves = math.ceil(modeled_admitted / max_size)
            completed = False
            teardown: list[BaseException] = []
            try:
                holders = await connect_all(connection_string, pool, max_size)
                tasks = [asyncio.create_task(waiter()) for _ in range(waiters)]
                await asyncio.sleep(0)
                ready.set()
                await asyncio.sleep(hold_ms / 1000)
                completed = True
            finally:
                # Nested so an interruption while holders return or waiters
                # run still cancels and joins the waiters and closes the pool.
                try:
                    try:
                        if not completed:
                            for task in tasks:
                                task.cancel()
                        teardown += await close_all(holders)
                    except BaseException:
                        for task in tasks:
                            task.cancel()
                        raise
                    finally:
                        await settle(tasks, cancel_on_interrupt=True)
                finally:
                    teardown += await close_pool(pool)
            if teardown:
                raise teardown[0]
            outcomes["other"] += len(task_failures(tasks))

            near_half = sum(w >= 0.5 * budget_ms for w in waits)
            near_80 = sum(w >= 0.8 * budget_ms for w in waits)
            row = {
                "max_waiting": max_waiting,
                "level": level,
                "waiters": waiters,
                "outcomes": dict(outcomes),
                "waits_at_least_50pct_budget": near_half,
                "waits_at_least_80pct_budget": near_80,
                "acquire_wait": summarize(waits),
                "max_budget_share": budget_share(max(waits), budgets.acquire) if waits else None,
                "queue_full_rejection": summarize(rejections),
                "acquire_timeout_raised": summarize(timeouts),
                # Modeled as min(waiters, max_waiting), not observed admissions.
                "modeled_admitted_waiters": modeled_admitted,
                "expected_waves": waves,
                "expected_last_wave_ms": waves * hold_ms,
            }
            rows.append(row)
            share = f"{row['max_budget_share']:7.4f}" if waits else f"{'-':>7}"
            print(
                f"{str(max_waiting):>11} {level:5d} {waiters:7d} {outcomes['done']:5d} "
                f"{outcomes['timeout']:7d} {outcomes['full']:5d} {outcomes['other']:5d} "
                f"{near_half:5d} {near_80:5d} {stats_text(waits)} {share} "
                f"{row['expected_last_wave_ms']:8.0f}"
            )
            if timeouts:
                print(
                    f"{'':>11} AcquireTimeout raised after p50={statistics.median(timeouts):.3f} "
                    f"max={max(timeouts):.3f} ms"
                )
    return rows


def source_commit() -> str:
    try:
        completed = subprocess.run(  # nosec B603 B607 - fixed argv, no shell
            ["git", "describe", "--always", "--dirty", "--abbrev=12"],
            cwd=os.path.dirname(os.path.abspath(__file__)),
            capture_output=True,
            text=True,
            check=True,
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError):
        return "unknown"
    return completed.stdout.strip() or "unknown"


def collect_environment(connection_string: str) -> dict[str, Any]:
    def version(name: str) -> str:
        try:
            return importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            return "not installed"

    environment: dict[str, Any] = {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "cpu_count": os.cpu_count(),
        "python": platform.python_version(),
        "mssql_python": version("mssql-python"),
        "mssql_python_rs": version("mssql-python-rs"),
        "source_commit": source_commit(),
    }
    connection = connect(connection_string, autocommit=True)
    try:
        cursor = connection.cursor()
        cursor.execute("SELECT @@VERSION")
        environment["server"] = cursor.fetchone()[0].splitlines()[0]
        try:
            cursor.execute(
                "SELECT h.host_platform, h.host_distribution, h.host_release, "
                "s.cpu_count, s.physical_memory_kb / 1024 "
                "FROM sys.dm_os_host_info AS h CROSS JOIN sys.dm_os_sys_info AS s"
            )
            row = cursor.fetchone()
            environment["server_host"] = f"{row[0]} {row[1]} {row[2]}"
            environment["server_cpus"] = row[3]
            environment["server_memory_mb"] = row[4]
        except Exception as error:  # pylint: disable=broad-exception-caught
            environment["server_host"] = "unavailable"
            print(f"warning: server host metadata query failed: {error}", file=sys.stderr)
        try:
            # host_architecture is not in every documented sys.dm_os_host_info
            # schema, so read it only where this server exposes it.
            cursor.execute(
                "SELECT 1 FROM sys.all_columns WHERE object_id = "
                "OBJECT_ID('sys.dm_os_host_info') AND name = 'host_architecture'"
            )
            if cursor.fetchone():
                cursor.execute("SELECT host_architecture FROM sys.dm_os_host_info")
                environment["server_architecture"] = cursor.fetchone()[0]
            else:
                environment["server_architecture"] = "not reported"
        except Exception as error:  # pylint: disable=broad-exception-caught
            environment["server_architecture"] = "unavailable"
            print(f"warning: server architecture query failed: {error}", file=sys.stderr)
    finally:
        connection.close()
    return environment


def print_environment(environment: dict[str, Any]) -> None:
    print(f"platform={environment['platform']} python={environment['python']}")
    print(f"machine={environment['machine']} cpus={environment['cpu_count']}")
    print(
        f"mssql-python={environment['mssql_python']} "
        f"mssql-python-rs={environment['mssql_python_rs']} source={environment['source_commit']}"
    )
    print(f"server={environment['server']}")
    print(
        f"server_host={environment['server_host']} "
        f"server_architecture={environment.get('server_architecture')} "
        f"server_cpus={environment.get('server_cpus')} "
        f"server_memory_mb={environment.get('server_memory_mb')}"
    )


def run_sync(connection_string: str, iterations: int) -> dict[str, Any]:
    samples = []
    for _ in range(iterations):
        started = time.perf_counter()
        connection = connect(connection_string, autocommit=True)
        connection.close()
        samples.append((time.perf_counter() - started) * 1000)
    return report("sync pooled connect/close", samples)


def int_list(value: str) -> list[int]:
    """Parse a comma-separated integer list for argparse ``type=``."""
    try:
        return [int(item) for item in value.split(",")]
    except ValueError:
        raise argparse.ArgumentTypeError(f"expected comma-separated integers: {value!r}") from None


def float_list(value: str) -> list[float]:
    """Parse a comma-separated number list for argparse ``type=``."""
    try:
        return [float(item) for item in value.split(",")]
    except ValueError:
        raise argparse.ArgumentTypeError(f"expected comma-separated numbers: {value!r}") from None


def run_scenario(scenario: Awaitable[Any]) -> Any:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", FutureWarning)
        return asyncio.run(scenario)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iterations", type=int, default=100)
    parser.add_argument("--concurrency", type=int, default=100)
    parser.add_argument("--max-size", type=int, default=10)
    parser.add_argument("--acquire-timeout", type=float, default=30.0)
    parser.add_argument("--cleanup-timeout", type=float, default=5.0)
    parser.add_argument("--shutdown-timeout", type=float, default=30.0)
    parser.add_argument(
        "--queue-matrix",
        action="store_true",
        help="also run the queue depth x cancellation rate matrix",
    )
    parser.add_argument(
        "--depths", type=int_list, default="1,2,5,10", help="callers per max_size slot"
    )
    parser.add_argument("--cancel-rates", type=float_list, default="0,0.1,0.25")
    parser.add_argument("--hold-ms", type=float, default=5.0)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument(
        "--cleanup-matrix",
        action="store_true",
        help="also time return cleanup by borrowed session state",
    )
    parser.add_argument("--cleanup-iterations", type=int, default=20)
    parser.add_argument("--unread-rows", type=int_list, default="10000,100000")
    parser.add_argument("--txn-rows", type=int, default=1000)
    parser.add_argument(
        "--shutdown-matrix",
        action="store_true",
        help="also time pool aclose() with idle and borrowed connections",
    )
    parser.add_argument("--shutdown-connections", type=int_list, default="1,10,50,100")
    parser.add_argument("--shutdown-borrowed", type=float, default=0.5)
    parser.add_argument("--shutdown-hold-ms", type=float, default=100.0)
    parser.add_argument("--shutdown-repeats", type=int, default=3)
    parser.add_argument(
        "--saturation",
        action="store_true",
        help="also measure waiters while all max_size slots are borrowed",
    )
    parser.add_argument(
        "--saturation-levels", type=int_list, default="1,2,4", help="waiters per pool slot"
    )
    parser.add_argument("--saturation-hold-ms", type=float, default=500.0)
    parser.add_argument(
        "--saturation-max-waiting",
        type=int,
        default=None,
        help="bounded max_waiting for the second pass (default max-size)",
    )
    parser.add_argument("--json", metavar="PATH", help="write all results and environment here")
    args = parser.parse_args()
    if min(args.iterations, args.concurrency, args.max_size) <= 0:
        parser.error("iterations, concurrency and max-size must be positive")
    depths: list[int] = args.depths
    cancel_rates: list[float] = args.cancel_rates
    if min(depths) <= 0 or not all(0 <= rate <= 1 for rate in cancel_rates):
        parser.error("depths must be positive and cancel rates between 0 and 1")
    unread_rows: list[int] = args.unread_rows
    shutdown_connections: list[int] = args.shutdown_connections
    saturation_levels: list[int] = args.saturation_levels
    if min(*unread_rows, *shutdown_connections, *saturation_levels) <= 0:
        parser.error("unread rows, shutdown connections and saturation levels must be positive")
    if min(args.cleanup_iterations, args.txn_rows, args.shutdown_repeats) <= 0:
        parser.error("cleanup iterations, txn rows and shutdown repeats must be positive")
    if max(*unread_rows, args.txn_rows) > ROWSET_CAPACITY:
        parser.error(f"unread rows and txn rows must be at most {ROWSET_CAPACITY}")
    if not 0 < args.shutdown_borrowed <= 1:
        parser.error("shutdown-borrowed must be in (0, 1]")
    timeouts = (args.acquire_timeout, args.cleanup_timeout, args.shutdown_timeout)
    if not all(math.isfinite(timeout) and timeout > 0 for timeout in timeouts):
        parser.error("timeouts must be finite and positive")
    holds = (args.hold_ms, args.shutdown_hold_ms, args.saturation_hold_ms)
    if not all(math.isfinite(hold) and hold >= 0 for hold in holds):
        parser.error("hold durations must be finite and nonnegative")
    if args.saturation_max_waiting is not None and args.saturation_max_waiting <= 0:
        parser.error("saturation-max-waiting must be positive")
    bounded_waiting = (
        args.max_size if args.saturation_max_waiting is None else args.saturation_max_waiting
    )
    budgets = Budgets(args.acquire_timeout, args.cleanup_timeout, args.shutdown_timeout)
    if args.json:
        # Fail before any database work rather than after the whole run.
        existed = os.path.exists(args.json)
        try:
            with open(args.json, "a", encoding="utf-8"):
                pass
        except OSError as error:
            parser.error(f"cannot write --json {args.json}: {error}")
        if not existed:
            os.remove(args.json)

    connection_string = os.environ.get("DB_CONNECTION_STRING")
    if not connection_string:
        parser.error("DB_CONNECTION_STRING is required")

    environment = collect_environment(connection_string)
    print_environment(environment)
    print(
        f"iterations={args.iterations} concurrency={args.concurrency} "
        f"max_size={args.max_size} acquire_timeout={budgets.acquire} "
        f"cleanup_timeout={budgets.cleanup} shutdown_timeout={budgets.shutdown}"
    )
    results: dict[str, Any] = {
        "sync_pooled_connect_close": run_sync(connection_string, args.iterations)
    }
    results.update(
        run_scenario(
            run_async(connection_string, args.iterations, args.concurrency, args.max_size, budgets)
        )
    )
    if args.queue_matrix:
        print(
            f"queue matrix: max_size={args.max_size} hold_ms={args.hold_ms} "
            f"acquire_timeout={budgets.acquire} seed={args.seed}"
        )
        results["queue_matrix"] = run_scenario(
            run_queue_matrix(
                connection_string,
                args.max_size,
                depths,
                cancel_rates,
                args.hold_ms,
                budgets,
                args.seed,
            )
        )
    if args.cleanup_matrix:
        print(
            f"cleanup matrix: iterations={args.cleanup_iterations} "
            f"cleanup_timeout={budgets.cleanup} (bdg = share of cleanup_timeout)"
        )
        results["cleanup_matrix"] = run_scenario(
            run_cleanup_matrix(
                connection_string, args.cleanup_iterations, unread_rows, args.txn_rows, budgets
            )
        )
    if args.shutdown_matrix:
        print(
            f"shutdown matrix: repeats={args.shutdown_repeats} "
            f"borrowed_share={args.shutdown_borrowed} hold_ms={args.shutdown_hold_ms} "
            f"shutdown_timeout={budgets.shutdown}"
        )
        results["shutdown_matrix"] = run_scenario(
            run_shutdown_matrix(
                connection_string,
                shutdown_connections,
                args.shutdown_borrowed,
                args.shutdown_hold_ms,
                args.shutdown_repeats,
                budgets,
            )
        )
    if args.saturation:
        print(
            f"saturation: max_size={args.max_size} hold_ms={args.saturation_hold_ms} "
            f"bounded_max_waiting={bounded_waiting} acquire_timeout={budgets.acquire}"
        )
        results["saturation"] = run_scenario(
            run_saturation(
                connection_string,
                args.max_size,
                saturation_levels,
                args.saturation_hold_ms,
                bounded_waiting,
                budgets,
            )
        )
    if args.json:
        document = {
            "recorded_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "command": [os.path.basename(sys.executable), *sys.argv],
            "arguments": vars(args),
            "budgets_s": asdict(budgets),
            "environment": environment,
            "results": results,
        }
        with open(args.json, "w", encoding="utf-8") as handle:
            json.dump(document, handle, indent=2)
            handle.write("\n")
        print(f"wrote {args.json}")


if __name__ == "__main__":
    main()
