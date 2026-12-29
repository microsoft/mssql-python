# Benchmarks

This directory contains benchmark scripts for testing the performance of various database operations using `pyodbc` and `mssql_python`. The goal is to evaluate and compare the performance of these libraries for common database operations.

## Benchmark Scripts

### 1. `bench_mssql.py` - Richbench Framework Benchmarks
Comprehensive benchmarks using the richbench framework for detailed performance analysis.

### 2. `perf-benchmarking.py` - Real-World Query Benchmarks

Direct `pyodbc` and `mssql_python` comparisons against AdventureWorks2022.

### 3. Profiler benchmark comparisons

Profiler benchmarks are engineering infrastructure, separate from these standalone
scripts and from the runtime profiler. See
[`eng/profiler_benchmarks/README.md`](../eng/profiler_benchmarks/README.md).
Their reviewer-facing output is the impact-first **PR Performance Report**.

### 4. `bench_async_pool.py` - Async Connection Pooling

Measures synchronous pooled connect/close, direct async connect/close, warmed
async pool hits (including reset and return cleanup), and contended acquisition
latency. Warmed hits are also split into checkout (pooled `connect()`, including
reset) and return (`close()`, including cleanup). Contended samples time the
pooled `connect()`, so they include queueing and checkout reset; the timer stops
before the borrower's own return cleanup.

Every pool is created with explicit `--acquire-timeout` (default 30),
`--cleanup-timeout` (default 5) and `--shutdown-timeout` (default 30) seconds,
the proposed defaults, so the opt-in scenarios below report against them.

```bash
DB_CONNECTION_STRING="Server=localhost;Database=master;UID=sa;PWD=YourStrongPassword123!;Encrypt=no" \
  python benchmarks/bench_async_pool.py \
  --iterations 100 --concurrency 100 --max-size 10
```

The output starts with the platform, machine, Python, `mssql-python`,
`mssql-python-rs`, source commit (`git describe`), SQL Server version and SQL
Server host (OS, architecture, CPUs, memory), then reports median, p95, and p99
wall-clock latency in milliseconds. Record the SQL Server topology and command
line alongside it whenever results are used as qualification evidence.

Add `--queue-matrix` to measure contended acquisition at a fixed `--max-size`
across queue depths (`--depths`, callers per pool slot) and cancellation rates
(`--cancel-rates`), once with unlimited `max_waiting` and once bounded at twice
`max_size`. Each borrower holds its connection for `--hold-ms`. Cancellations
are spread across the expected drain window, so they land while callers are
queued, around assignment and while holding. Each row reports completions,
cancellations while waiting or holding, acquisition timeouts, queue-full
rejections, throughput and p50/p95/p99 acquisition wait for completed callers.

```bash
python benchmarks/bench_async_pool.py --iterations 200 --concurrency 100 \
  --max-size 10 --queue-matrix --depths 1,2,5,10 --cancel-rates 0,0.1,0.25
```

This is a live SQL workload, so waits include checkout reset and return cleanup.
It does not isolate the native queue bookkeeping; use the Rust pool tests for
that.

The remaining scenarios are also opt-in:

- `--cleanup-matrix` times `close()` on a single-slot warmed pool when the
  borrowed session is clean, has an open transaction with autocommit off
  (`--txn-rows` pending inserts into a temp table), has an unread generated
  result set (`--unread-rows`, comma separated), or carries `LOCK_TIMEOUT`,
  `TEXTSIZE`, `ANSI_WARNINGS` and temp table changes. Setup runs as plain
  (unprepared) batches so that state persists on the borrowed session; the
  session-state workload is checked once to really change every setting.
  Generated rowsets do not depend on catalog size and their row counts are
  verified before timing. Each state runs `--cleanup-iterations` times and
  reports p50/p95/p99/max, the p99 and max share of `cleanup_timeout`, the
  checkout that follows each timed close (reset after that state; an untimed
  warm-up return is excluded and a final verification-only checkout checks
  the last timed close), how each checked checkout's physical connection
  compares with the previous one (`sys.dm_exec_connections.connection_id`
  with `parent_connection_id IS NULL`): `reused` (same ID), `replaced`
  (different ID) or `reuse_unverified` (without `VIEW SERVER STATE` the ID is
  unavailable), and any `close()` errors (a cleanup that overruns
  `cleanup_timeout` raises and discards the session; the close timer stops
  before the error is recorded). If any checked setting or temp table differs
  from a fresh session's values at a checked checkout, whatever the identity
  outcome, the state stops at that cycle and records why in `stopped_early`
  (`reset leak`, `identity unknown` or `replacement differs from baseline`),
  releasing that connection untimed so the next setup cannot fail on a
  leftover temp table. `reset_leaks` counts only the verified-reuse case, so
  check `stopped_early` as well as `reset_leaks`: a clean state has both
  `reset_leaks` 0 and `stopped_early` null.
- `--shutdown-matrix` times `aclose()` with K pooled connections
  (`--shutdown-connections`, `max_size` equals K), once all idle and once with
  a `--shutdown-borrowed` share still checked out and returned
  `--shutdown-hold-ms` after `aclose()` starts. Each cell repeats
  `--shutdown-repeats` times and reports the share of `shutdown_timeout` used,
  the time from the borrowers starting to return to `aclose()` finishing
  (`return_start_to_aclose_end`, signed so it is negative when `aclose()` gave
  up first, and `null` for idle rows), and any `ShutdownTimeout` (after which
  the scenario calls `aclose()` again).
- `--saturation` borrows all `--max-size` slots, then starts
  `--saturation-levels` waiters per slot. Holders and waiters keep their
  connection for `--saturation-hold-ms`, so the last admitted wave waits about
  `waves * hold`, where `waves` is `level` with unlimited `max_waiting` and
  covers only the admitted waiters when it is bounded. The admitted count
  (`modeled_admitted_waiters`) is modeled as `min(waiters, max_waiting)`,
  assuming every caller reaches admission while all slots are held; it is not
  observed. Rows report
  completions, `AcquireTimeout` and `WaitQueueFull` counts, waits at or above
  50% and 80% of `acquire_timeout`, the wait distribution and the expected
  last-wave wait, with unlimited `max_waiting` and then bounded at
  `--saturation-max-waiting` (a positive integer; default `--max-size`).

The shutdown and saturation scenarios always close still-borrowed connections,
join their waiters and close the pool, even when an acquisition or close fails,
and then re-raise the original error.

```bash
python benchmarks/bench_async_pool.py --iterations 200 --max-size 10 \
  --cleanup-matrix --unread-rows 10000,100000 \
  --shutdown-matrix --shutdown-connections 1,10,50,100 \
  --saturation --saturation-levels 1,2,4 --saturation-hold-ms 500 \
  --json async-pool.json
```

The environment banner includes the server host OS, CPU count and memory; if
that metadata query fails (for example without server state permission) the
benchmark prints a warning and records the host as `unavailable`.

`--json PATH` writes the environment banner fields, the command line, all
arguments and every scenario's summary to one file. The path is checked for
writing before any database work, so a bad path fails at once with a usage
error instead of after the run.

## Why Benchmarks?
- To measure the efficiency of `pyodbc` and `mssql_python` in handling database operations.
- To identify performance bottlenecks and optimize database interactions.
- To ensure the reliability and scalability of the libraries under different workloads.

## How to Run Benchmarks

### Running bench_mssql.py (Richbench Framework)

1. **Set Up the Environment Variable**:
   - Ensure you have a running SQL Server instance.
   - Set the `DB_CONNECTION_STRING` environment variable with the connection string to your database. For example:
     ```bash
     export DB_CONNECTION_STRING="Server=your_server;Database=AdventureWorks2022;UID=your_user;PWD=your_password;"
     ```

2. **Install Richbench - Benchmarking Tool**:
   ```bash
   pip install richbench
   ```

3. **Run the Benchmarks**:
   - Execute richbench from the parent folder (mssql-python):
     ```bash
     richbench benchmarks
     ```
   - Results will be displayed in the terminal with detailed performance metrics.

### Running perf-benchmarking.py (Real-World Queries)

This script tests performance with real-world queries from the AdventureWorks2022 database.

1. **Prerequisites**:
   - AdventureWorks2022 database must be available
   - Both `pyodbc` and `mssql-python` must be installed
   - Update the connection string in the script if needed

2. **Run from project root**:
   ```bash
   python benchmarks/perf-benchmarking.py
   ```

3. **Features**:
   - Runs each query multiple times (default: 5 iterations)
   - Calculates average, min, max, and standard deviation
   - Provides speedup comparisons between libraries
   - Tests various query patterns:
     - Complex joins with aggregations
     - Large dataset retrieval (10K+ rows)
     - Very large dataset (1.2M rows)
     - CTEs and subqueries
   - Detailed summary tables and conclusions

4. **Output**:
   The script provides:
   - Progress indicators during execution
   - Detailed results for each benchmark
   - Summary comparison table
   - Overall performance conclusion with speedup factors

## Key Features of `bench_mssql.py`
- **Comprehensive Benchmarks**: Includes SELECT, INSERT, UPDATE, DELETE, complex queries, stored procedures, and transaction handling.
- **Error Handling**: Each benchmark function is wrapped with error handling to ensure smooth execution.
- **Progress Messages**: Clear progress messages are printed during execution for better visibility.
- **Automated Setup and Cleanup**: The script automatically sets up and cleans up the database environment before and after the benchmarks.

## Key Features of `perf-benchmarking.py`
- **Statistical Analysis**: Multiple iterations with avg/min/max/stddev calculations
- **Real-World Queries**: Tests against AdventureWorks2022 with production-like queries
- **Automatic Import Resolution**: Correctly imports local `mssql_python` package
- **Comprehensive Reporting**: Detailed comparison tables and performance summaries
- **Speedup Calculations**: Clear indication of performance differences

## Notes
- Ensure the database user has the necessary permissions to create and drop tables and stored procedures.
- The `bench_mssql.py` script uses permanent tables prefixed with `perfbenchmark_` for benchmarking purposes.
- A stored procedure named `perfbenchmark_stored_procedure` is created and used during the benchmarks.
- The `perf-benchmarking.py` script connects to AdventureWorks2022 and requires read permissions only.