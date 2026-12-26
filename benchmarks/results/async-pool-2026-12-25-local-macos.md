# Async connection pool benchmark: 2026-12-25, local macOS

One local data point for AB#50053 (async connection pool evidence). It is not a
CI run and not a production topology: client and SQL Server share one laptop,
and SQL Server runs as an emulated x86_64 container. Use it to read relative
costs and timeout behavior, not absolute latency for deployed services.

Raw results for every run are in the JSON files next to this document
(`async-pool-2026-12-25-local-macos-run-<a..e>.json`), written by `--json`.

This replaces the 2026-12-24 recording first pushed in this PR. That version
generated rows from `sys.all_objects` (so the available count depended on the
catalog) and ran the session-state workload as a prepared statement, which
scopes SET options and temp tables to the statement: that state never reached
return cleanup or checkout reset, so its zero-leak result did not test reset.
The benchmark now generates rows independently of the catalog, verifies every
row count before timing, runs setup as plain batches, and checks once that the
session-state workload really changes every setting it compares.

## Environment

| Item | Value |
| --- | --- |
| Machine | Apple M3 Pro, 12 cores, 18 GB RAM; shared desktop with other apps running (load average 6 to 9 during the runs) |
| Client OS | macOS 27.3 (26C62), arm64 |
| Python | 3.13.16 (python.org build), fresh venv |
| mssql-python | source checkout via `PYTHONPATH=.` at `2a75672b` (branch with origin/main `474baf04` merged in). Runs B to E report `2a75672b5486-dirty` only because run A had already rewritten the tracked result JSON; `bench_async_pool.py` was unchanged |
| mssql-python-rs | 0.6.0 from PyPI (matches `eng/versions/mssql-python-rs.version`) |
| SQL Server | Microsoft SQL Server 2022 (RTM-CU18) (KB5050771) 16.0.4185.3 (X64), image `mcr.microsoft.com/mssql/server:2022-latest` |
| SQL Server host | Linux Ubuntu 22.04 X64 as seen by SQL Server; 12 CPUs, 6270 MB visible |
| Topology | Docker Desktop (Engine 28.3.3) on the same Mac (linuxkit VM, aarch64, 12 CPUs, 7.65 GiB), x86_64 image running under emulation, client over `localhost,1433`, `Encrypt=yes;TrustServerCertificate=yes`, SQL login (`sa`) |
| Pool timeouts | `acquire_timeout=30`, `cleanup_timeout=5`, `shutdown_timeout=30` passed explicitly (proposed defaults from draft PR #981) unless a run overrides one |

## Commands

```bash
python3 -m venv ../venv-bench
../venv-bench/bin/pip install mssql-python-rs==0.6.0 -r requirements.txt
# mssql_python/ddbc_bindings.cp313-universal2.so copied from a local build (sync baseline only)
export DB_CONNECTION_STRING="Server=localhost,1433;UID=sa;PWD=<redacted>;Encrypt=yes;TrustServerCertificate=yes"
export PYTHONPATH=.
R=benchmarks/results/async-pool-2026-12-25-local-macos

# Run A: split hit timings, cleanup, shutdown and saturation at proposed defaults
python benchmarks/bench_async_pool.py --iterations 200 --concurrency 100 --max-size 10 \
  --cleanup-matrix --cleanup-iterations 50 --unread-rows 10000,100000,1000000 \
  --shutdown-matrix --shutdown-connections 1,10,50,100 --shutdown-repeats 5 \
  --saturation --saturation-levels 1,2,4,8 --saturation-hold-ms 500 --json $R-run-a.json

# Run B: saturation with 8 s holds so the last wave needs more than acquire_timeout
python benchmarks/bench_async_pool.py --iterations 20 --concurrency 20 --max-size 10 \
  --saturation --saturation-levels 2,3,4 --saturation-hold-ms 8000 \
  --saturation-max-waiting 20 --json $R-run-b.json

# Run C: very large unread result sets against cleanup_timeout=5
python benchmarks/bench_async_pool.py --iterations 20 --concurrency 20 --max-size 10 \
  --cleanup-matrix --cleanup-iterations 5 --unread-rows 3000000,7000000 --json $R-run-c.json

# Run D: cleanup overrun path, cleanup_timeout lowered to 1 s
python benchmarks/bench_async_pool.py --iterations 20 --concurrency 20 --max-size 10 \
  --cleanup-timeout 1 --cleanup-matrix --cleanup-iterations 5 --unread-rows 3000000 \
  --json $R-run-d.json

# Run E: shutdown overrun path, shutdown_timeout lowered to 1 s, borrowers hold 2 s
python benchmarks/bench_async_pool.py --iterations 20 --concurrency 20 --max-size 10 \
  --shutdown-timeout 1 --shutdown-matrix --shutdown-connections 10 --shutdown-repeats 3 \
  --shutdown-hold-ms 2000 --json $R-run-e.json
```

The runs wrote to the earlier `async-pool-2026-12-24-local-macos-run-*.json`
names and the files were renamed afterwards, which is why the `command` and
`json` fields inside them still show those names. Runs A, C, D and E each took
under a minute; run B took about 2.7 minutes.
Percentiles are nearest rank, so with 50 samples p99 is close to the max. All
times are wall clock in milliseconds unless noted.

## Results

### Warmed pooled hits, split (run A, 200 iterations, max_size=10)

| Measurement | median | p95 | p99 | max |
| --- | ---: | ---: | ---: | ---: |
| sync pooled connect/close (baseline) | 1.120 | 1.395 | 1.517 | 2.624 |
| async direct connect/close (no pool) | 9.850 | 12.674 | 25.842 | 47.871 |
| async pooled hit, combined | 1.103 | 1.688 | 1.920 | 2.131 |
| checkout: pooled `connect()` incl. reset | 0.986 | 1.433 | 1.718 | 1.859 |
| return: `close()` incl. cleanup | 0.113 | 0.272 | 0.341 | 0.380 |
| contended acquire, 100 callers, cold pool | 21.648 | 25.298 | 25.612 | 26.711 |

Checkout (reset plus isolation reapply) is about 90% of a warmed hit; return
cleanup of a clean session is about 0.1 ms. Across the five runs the
warmed-hit median ranged from 0.92 to 1.76 ms and the p99 from 1.2 to 8.7 ms,
which reflects the busy shared desktop.

### Return cleanup by session state (run A, 50 samples each; run C, 5 samples)

`bdg` is the share of `cleanup_timeout=5` s. `chk` is the following checkout,
which includes reset after that state. `reused` counts timed checkouts that got
the same physical session (SPID and `connect_time`) back; `leaks` counts reused
sessions where `@@LOCK_TIMEOUT`, `@@TEXTSIZE`, `ANSI_WARNINGS` or either temp
table differed from a fresh session's values.

| State | close p50 | p95 | p99 | max | p99/bdg | max/bdg | reused | leaks | errors | chk p50 | chk p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| clean | 0.135 | 0.182 | 0.348 | 0.348 | 0.0001 | 0.0001 | 50/50 | 0 | 0 | 1.046 | 1.411 |
| open txn, autocommit off (1000 pending rows in a temp table) | 0.873 | 1.261 | 2.355 | 2.355 | 0.0005 | 0.0005 | 50/50 | 0 | 0 | 0.870 | 7.642 |
| unread 10,000 rows | 10.761 | 11.078 | 11.358 | 11.358 | 0.0023 | 0.0023 | 50/50 | 0 | 0 | 0.994 | 1.650 |
| unread 100,000 rows | 48.087 | 56.785 | 68.223 | 68.223 | 0.0136 | 0.0136 | 50/50 | 0 | 0 | 1.438 | 2.232 |
| unread 1,000,000 rows | 548.684 | 1119.965 | 1189.807 | 1189.807 | 0.2380 | 0.2380 | 50/50 | 0 | 0 | 1.466 | 2.381 |
| session state (LOCK_TIMEOUT, TEXTSIZE, ANSI_WARNINGS, 1000-row temp table) | 0.055 | 0.138 | 0.156 | 0.156 | 0.0000 | 0.0000 | 50/50 | 0 | 0 | 1.330 | 10.293 |
| unread 3,000,000 rows (run C) | 1771.856 | 2094.914 | 2094.914 | 2094.914 | 0.4190 | 0.4190 | 5/5 | 0 | 0 | 1.805 | 7.791 |
| unread 7,000,000 rows (run C) | 3884.699 | 4231.708 | 4231.708 | 4231.708 | 0.8463 | 0.8463 | 5/5 | 0 | 0 | 3.332 | 7.412 |

Rows are `(BIGINT, VARCHAR(100))`, about 110 bytes, generated from cross-joined
`VALUES` lists; each requested count was verified with `COUNT_BIG(*)` before
timing. Draining costs about 0.55 ms per 1,000 rows at the median from 1M to 7M
rows. Generating the rows on the server is a small part of that (about 0.11 ms
per 1,000 rows measured with `COUNT_BIG(*)` alone). The 1M row tail is noise
from the shared host: two back-to-back repeats of that cell had medians of
540 and 545 ms but p99 of 614 and 1371 ms.

The session-state workload was confirmed on the first borrow of its pool to
change all three settings and create its temp table; every later checkout of
the same session saw fresh-session values, so reset cleared them, and return
cleanup itself stayed under 0.2 ms because that state is left for reset.

Overrun path (run D, `cleanup_timeout=1`, 3,000,000 unread rows, 5 samples):
`close()` returned after 1000.7 ms (p50) and 1001.5 ms (max, budget share
1.0015), raised `OperationalError: Connection cleanup timed out; connection
discarded` every time, 0 of 5 sessions were reused, and the next checkout
opened a new login (p50 10.9 ms instead of about 1 ms). Clean, open
transaction and session state rows in the same run were unaffected.

### Shutdown (run A, 5 repeats per cell, `shutdown_timeout=30`)

`max_size` equals the connection count. In the borrowed rows half of the
connections are still checked out when `aclose()` starts and are returned 100 ms
later. `after returns start` is the time from the borrowers starting to return
to `aclose()` finishing, so it includes their return cleanup.

| Connections | Mode | Borrowed | aclose p50 | aclose max | max/bdg | after returns start p50 | errors |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | idle | 0 | 0.347 | 0.806 | 0.0000 | n/a | 0 |
| 1 | borrowed | 1 | 102.663 | 103.391 | 0.0034 | 1.035 | 0 |
| 10 | idle | 0 | 0.569 | 0.682 | 0.0000 | n/a | 0 |
| 10 | borrowed | 5 | 103.167 | 103.695 | 0.0035 | 1.402 | 0 |
| 50 | idle | 0 | 0.750 | 0.870 | 0.0000 | n/a | 0 |
| 50 | borrowed | 25 | 104.395 | 104.565 | 0.0035 | 2.181 | 0 |
| 100 | idle | 0 | 1.357 | 4.083 | 0.0001 | n/a | 0 |
| 100 | borrowed | 50 | 104.051 | 105.508 | 0.0035 | 2.444 | 0 |

Overrun path (run E, `shutdown_timeout=1`, 10 connections, 5 borrowed for 2 s,
3 repeats): `aclose()` raised `ShutdownTimeout` after 1002.2 ms (p50) and
1003.4 ms (max), the borrowed connections then returned without error, and a
second `aclose()` completed the shutdown. The idle row in the same run took
0.269 ms.

### Acquisition under saturation (`acquire_timeout=30`, max_size=10)

All 10 slots are borrowed first, then `level x 10` waiters start together.
Holders and waiters keep a connection for the hold time, so the last wave waits
about `level x hold`. `>=50%` and `>=80%` count successful waits at or above
that share of 30 s. A waiter counts as done only after its connection was
returned successfully.

Run A, 500 ms holds:

| max_waiting | Level | Waiters | Done | AcquireTimeout | WaitQueueFull | >=50% | >=80% | wait p50 | p95 | p99 | max | max/bdg |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| None | 1 | 10 | 10 | 0 | 0 | 0 | 0 | 517.129 | 517.411 | 517.411 | 517.411 | 0.0172 |
| None | 2 | 20 | 20 | 0 | 0 | 0 | 0 | 772.965 | 1026.345 | 1026.467 | 1026.467 | 0.0342 |
| None | 4 | 40 | 40 | 0 | 0 | 0 | 0 | 1291.145 | 2056.082 | 2056.343 | 2056.343 | 0.0685 |
| None | 8 | 80 | 80 | 0 | 0 | 0 | 0 | 2307.334 | 4087.937 | 4090.386 | 4090.640 | 0.1364 |
| 10 | 1 | 10 | 10 | 0 | 0 | 0 | 0 | 507.363 | 508.959 | 508.959 | 508.959 | 0.0170 |
| 10 | 2 | 20 | 10 | 0 | 10 | 0 | 0 | 509.998 | 511.211 | 511.211 | 511.211 | 0.0170 |
| 10 | 4 | 40 | 10 | 0 | 30 | 0 | 0 | 512.442 | 513.131 | 513.131 | 513.131 | 0.0171 |
| 10 | 8 | 80 | 10 | 0 | 70 | 0 | 0 | 510.608 | 510.950 | 510.950 | 510.950 | 0.0170 |

Run B, 8 s holds:

| max_waiting | Level | Waiters | Done | AcquireTimeout | WaitQueueFull | >=50% | >=80% | wait p50 | p95 | p99 | max | max/bdg |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| None | 2 | 20 | 20 | 0 | 0 | 10 | 0 | 12026.712 | 16029.884 | 16030.116 | 16030.116 | 0.5343 |
| None | 3 | 30 | 30 | 0 | 0 | 20 | 10 | 16028.592 | 24031.509 | 24031.593 | 24031.593 | 0.8011 |
| None | 4 | 40 | 30 | 10 | 0 | 20 | 10 | 16049.583 | 24065.191 | 24066.466 | 24066.466 | 0.8022 |
| 20 | 2 | 20 | 20 | 0 | 0 | 10 | 0 | 12032.319 | 16044.749 | 16045.731 | 16045.731 | 0.5349 |
| 20 | 3 | 30 | 20 | 0 | 10 | 10 | 0 | 12032.424 | 16045.572 | 16045.708 | 16045.708 | 0.5349 |
| 20 | 4 | 40 | 20 | 0 | 20 | 10 | 0 | 12019.336 | 16024.900 | 16025.927 | 16025.927 | 0.5342 |

In run B level 4 with unlimited `max_waiting`, the fourth wave (expected wait
about 32 s) failed with `AcquireTimeout` raised after 30002.2 ms (p50) and
30002.3 ms (max). With `max_waiting` bounded, overflow callers got
`WaitQueueFull` without waiting: median rejection latency was 1.3 to 2.7 ms in
run A and 2.7 to 2.9 ms in run B, and no admitted caller came near the
deadline.

## Assessment (this setup only)

- `acquire_timeout=30` looks adequate. Pool mechanics use a tiny share of it:
  a warmed checkout is about 1 ms (p99 1.7 ms) and a fresh login about 10 ms
  (p99 26 ms). It is only reached when queueing itself exceeds 30 s, which here
  required at least 4x oversubscription with 8 s holds, and it then fired within
  2.3 ms of the deadline. With 500 ms holds even 8x oversubscription used 14% of
  the budget. `max_waiting` turns excess demand into immediate `WaitQueueFull`
  instead of long waits. The right value is a queueing policy for the
  application rather than a latency limit, and these numbers do not argue for a
  different one.
- `cleanup_timeout=5` looks adequate for normal returns. Clean, open
  transaction rollback and session state returns used at most 2.4 ms (0.05% of
  the budget). Only abandoned large result sets approach it: 7M 110-byte rows
  used 78% at the median and 85% at the max, so on this setup the limit falls
  between about 8M and 9M such rows depending on host noise. Overruns are
  bounded at the budget, discard the session and raise `OperationalError` from
  `close()`, so callers see an error rather than a hang; whether `close()`
  should raise in that case is a behavior question for the pool design, not a
  timing one. Over a slower link the row threshold falls in proportion to
  drain throughput.
- `shutdown_timeout=30` looks adequate. The pool's own shutdown work took at
  most 4.1 ms for 100 idle connections and finished within 2.5 ms (p50) after
  the borrowers started returning, so shutdown time is set by how long
  borrowers keep connections. On expiry `ShutdownTimeout` fired within 3.4 ms
  of the budget and a later `aclose()` completed. 30 s leaves room for borrower
  work plus a full 5 s cleanup unless a borrower holds for more than about 25 s
  after shutdown starts.
- Reset worked in every reuse measured: all 300 timed checkouts in run A's
  cleanup matrix (250 of them after dirty states) reused the same physical
  session, and none showed a changed `LOCK_TIMEOUT`, `TEXTSIZE` or
  `ANSI_WARNINGS`, or a leftover temp table. Reset of session state is paid at
  the next checkout (p50 1.3 ms after the session-state workload versus 1.0 ms
  after a clean return).

## Limitations and still needed

- One machine, one run per command, loopback networking, an emulated x86_64
  SQL Server, and a busy shared desktop; absolute numbers and tails are not
  portable.
- Needed before treating 30/5/30 as qualified: the same commands on a Linux CI
  runner with native x86_64 SQL Server, against remote Azure SQL (network
  latency, TLS and Entra token acquisition on fresh logins, and drain
  throughput for the cleanup budget), on Windows, and with multiple client
  processes and higher `max_size`.
- Rerun without explicit timeouts once draft PR #981 lands so the defaults
  themselves are exercised, and add a longer soak covering `idle_timeout`
  pruning, which these scenarios do not touch.
