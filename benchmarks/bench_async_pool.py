"""Reproducible async connection-pool acquisition benchmark."""

from __future__ import annotations

import argparse
import asyncio
import importlib.metadata
import os
import platform
import random
import statistics
import time
import warnings
from collections import Counter
from collections.abc import Awaitable, Callable

from mssql_python import OperationalError, connect
from mssql_python.async_query import _AsyncConnection, _AsyncPool


def percentile(samples: list[float], value: float) -> float:
    ordered = sorted(samples)
    index = min(len(ordered) - 1, max(0, round((len(ordered) - 1) * value)))
    return ordered[index]


def report(name: str, samples: list[float]) -> None:
    print(
        f"{name:32} count={len(samples):5d} "
        f"median={statistics.median(samples):8.3f} ms "
        f"p95={percentile(samples, 0.95):8.3f} ms "
        f"p99={percentile(samples, 0.99):8.3f} ms"
    )


async def measure(iterations: int, operation: Callable[[], Awaitable[None]]) -> list[float]:
    samples = []
    for _ in range(iterations):
        started = time.perf_counter()
        await operation()
        samples.append((time.perf_counter() - started) * 1000)
    return samples


async def run_async(
    connection_string: str, iterations: int, concurrency: int, max_size: int
) -> None:
    async def direct() -> None:
        connection = await _AsyncConnection.connect(connection_string, autocommit=True)
        await connection.close()

    pool = _AsyncPool(
        acquire_timeout=30,
        cleanup_timeout=30,
        shutdown_timeout=30,
        max_size=max_size,
        max_waiting=concurrency,
    )

    async def acquire() -> _AsyncConnection:
        return await _AsyncConnection.connect(
            connection_string,
            autocommit=True,
            pool=pool,
        )

    async def pooled() -> None:
        await (await acquire()).close()

    with warnings.catch_warnings():
        warnings.simplefilter("ignore", FutureWarning)
        direct_samples = await measure(iterations, direct)
        await pooled()  # warm one physical connection before measuring hits
        pooled_samples = await measure(iterations, pooled)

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

    report("async direct connect/close", direct_samples)
    report("async pooled hit/reset/return", pooled_samples)
    report(f"async contended acquire max={max_size}", contention_samples)


async def run_queue_matrix(
    connection_string: str,
    max_size: int,
    depths: list[int],
    cancel_rates: list[float],
    hold_ms: float,
    acquire_timeout: float,
    seed: int,
) -> None:
    """Measure contended acquisition across queue depth and cancellation rate.

    Each cell starts ``depth * max_size`` callers against a warmed pool. A random
    ``cancel_rate`` share of callers is cancelled at a uniform time across the
    expected drain window, so cancellations land while queued, around
    assignment, and while holding a connection.
    """
    rng = random.Random(seed)  # DevSkim: ignore DS148264 - reproducible benchmark timing
    print(
        f"{'max_waiting':>11} {'callers':>7} {'cancel':>6} {'done':>5} {'cxl_wait':>8} "
        f"{'cxl_hold':>8} {'timeout':>7} {'full':>5} {'other':>5} {'conn/s':>8} "
        f"{'p50 ms':>8} {'p95 ms':>8} {'p99 ms':>8}"
    )
    for max_waiting in (None, 2 * max_size):
        for depth in depths:
            for rate in cancel_rates:
                pool = _AsyncPool(
                    acquire_timeout=acquire_timeout,
                    cleanup_timeout=30,
                    shutdown_timeout=30,
                    max_size=max_size,
                    max_waiting=max_waiting,
                )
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
                        reason = getattr(error, "pool_reason", None)
                        outcomes[
                            {"AcquireTimeout": "timeout", "WaitQueueFull": "full"}.get(
                                reason or "", "other"
                            )
                        ] += 1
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


def print_environment(connection_string: str) -> None:
    def version(name: str) -> str:
        try:
            return importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            return "not installed"

    connection = connect(connection_string, autocommit=True)
    try:
        cursor = connection.cursor()
        cursor.execute("SELECT @@VERSION")
        server = cursor.fetchone()[0].splitlines()[0]
    finally:
        connection.close()
    print(f"platform={platform.platform()} python={platform.python_version()}")
    print(f"mssql-python={version('mssql-python')} mssql-python-rs={version('mssql-python-rs')}")
    print(f"server={server}")


def run_sync(connection_string: str, iterations: int) -> None:
    samples = []
    for _ in range(iterations):
        started = time.perf_counter()
        connection = connect(connection_string, autocommit=True)
        connection.close()
        samples.append((time.perf_counter() - started) * 1000)
    report("sync pooled connect/close", samples)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iterations", type=int, default=100)
    parser.add_argument("--concurrency", type=int, default=100)
    parser.add_argument("--max-size", type=int, default=10)
    parser.add_argument(
        "--queue-matrix",
        action="store_true",
        help="also run the queue depth x cancellation rate matrix",
    )
    parser.add_argument("--depths", default="1,2,5,10", help="callers per max_size slot")
    parser.add_argument("--cancel-rates", default="0,0.1,0.25")
    parser.add_argument("--hold-ms", type=float, default=5.0)
    parser.add_argument("--acquire-timeout", type=float, default=30.0)
    parser.add_argument("--seed", type=int, default=1)
    args = parser.parse_args()
    if min(args.iterations, args.concurrency, args.max_size) <= 0:
        parser.error("iterations, concurrency and max-size must be positive")
    depths = [int(value) for value in args.depths.split(",")]
    cancel_rates = [float(value) for value in args.cancel_rates.split(",")]
    if min(depths) <= 0 or not all(0 <= rate <= 1 for rate in cancel_rates):
        parser.error("depths must be positive and cancel rates between 0 and 1")

    connection_string = os.environ.get("DB_CONNECTION_STRING")
    if not connection_string:
        parser.error("DB_CONNECTION_STRING is required")

    print_environment(connection_string)
    print(
        f"iterations={args.iterations} concurrency={args.concurrency} " f"max_size={args.max_size}"
    )
    run_sync(connection_string, args.iterations)
    asyncio.run(
        run_async(
            connection_string,
            args.iterations,
            args.concurrency,
            args.max_size,
        )
    )
    if args.queue_matrix:
        print(
            f"queue matrix: max_size={args.max_size} hold_ms={args.hold_ms} "
            f"acquire_timeout={args.acquire_timeout} seed={args.seed}"
        )
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", FutureWarning)
            asyncio.run(
                run_queue_matrix(
                    connection_string,
                    args.max_size,
                    depths,
                    cancel_rates,
                    args.hold_ms,
                    args.acquire_timeout,
                    args.seed,
                )
            )


if __name__ == "__main__":
    main()
