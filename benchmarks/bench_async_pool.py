"""Reproducible async connection-pool acquisition benchmark."""

from __future__ import annotations

import argparse
import asyncio
import os
import statistics
import time
import warnings
from collections.abc import Awaitable, Callable

from mssql_python import connect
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
    args = parser.parse_args()
    if min(args.iterations, args.concurrency, args.max_size) <= 0:
        parser.error("iterations, concurrency and max-size must be positive")

    connection_string = os.environ.get("DB_CONNECTION_STRING")
    if not connection_string:
        parser.error("DB_CONNECTION_STRING is required")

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


if __name__ == "__main__":
    main()
