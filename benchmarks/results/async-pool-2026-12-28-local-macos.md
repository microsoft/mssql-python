# Async connection pool benchmark: 2026-12-28, local macOS

One local data point for AB#50053 (async connection pool evidence). It is not a
CI run and not a production topology: client and SQL Server share one laptop,
and SQL Server runs as an emulated x86_64 container. Use it to read relative
costs and timeout behavior, not absolute latency for deployed services.

Raw results for every run are in the JSON files next to this document
(`async-pool-2026-12-28-local-macos-run-<a..e>.json`), written by `--json`.

## What changed since the 2026-12-25 recording

All five runs were recorded again with the same commands at one clean commit,
`54afa790`, after a second round of review on the benchmark:

- Cleanup matrix checks. Previously the timed checkouts, `reused` and `leaks`
  covered the untimed warm-up return and only the first N-1 timed returns, so
  the last timed `close()` was never checked. Now the warm-up return is
  excluded and a final verification-only checkout checks the last timed
  close: every timed close has exactly one timed, checked checkout.
- Saturation expected wait. `expected_last_wave_ms` ignored callers rejected
  by a bounded `max_waiting`, so bounded rows reported waits that could not
  happen (run B, `max_waiting=20`, level 4: 32 s instead of 16 s). It is now
  derived from the admitted waiters; the JSON also records
  `admitted_waiters` and `expected_waves`, and the table below shows it.
- Environment banner. The host query no longer selects `host_architecture`,
  which is not in the documented `sys.dm_os_host_info` schema; it is read
  separately only where the view exposes it, and a failed metadata query now
  prints a warning instead of being dropped silently. This SQL Server 2022
  CU18 container does expose the column, so the 2026-12-25 JSONs already
  carried OS, CPU and memory; the new JSONs add `server_architecture` and
  drop the architecture suffix from `server_host`.
- `--saturation-max-waiting 0` (or any nonpositive value) is now rejected
  instead of silently becoming `--max-size`. No recorded run used it.
- The earlier claim that server-side row generation is a small part of the
  unread-row close cost was removed; see the cleanup section.

The numbers moved within the host noise seen before and no conclusion
changed. The 2026-12-24 recording first pushed in this PR generated rows from
`sys.all_objects` and ran the session-state workload as a prepared statement,
which scoped its state to the statement; the 2026-12-25 recording fixed that
and these runs keep those fixes.

## Environment

| Item | Value |
| --- | --- |
| Machine | Apple M3 Pro, 12 cores, 18 GB RAM; shared desktop with other apps running. It had booted about 15 minutes before the runs and the load average was 16 to 21 throughout, higher than the 6 to 9 of the 2026-12-25 runs |
| Client OS | macOS 27.3.1 (26C91), arm64 |
| Python | 3.13.16 (python.org build), fresh venv |
| mssql-python | source checkout via `PYTHONPATH=.` at `54afa790` (branch with origin/main `7f839991` merged in); `git describe` reported a clean tree for all five runs |
| mssql-python-rs | 0.6.0 from PyPI (matches `eng/versions/mssql-python-rs.version`) |
| SQL Server | Microsoft SQL Server 2022 (RTM-CU18) (KB5050771) 16.0.4185.3 (X64), image `mcr.microsoft.com/mssql/server:2022-latest` |
| SQL Server host | `server_host=Linux Ubuntu 22.04`, `server_architecture=X64`, 12 CPUs, 6270 MB visible, from the benchmark banner |
| Topology | Docker Desktop (Engine 28.3.3) on the same Mac (linuxkit VM, aarch64, 12 CPUs, 7.65 GiB), x86_64 image running under emulation, client over `localhost,1433`, `Encrypt=yes;TrustServerCertificate=yes`, SQL login (`sa`) |
| Pool timeouts | `acquire_timeout=30`, `cleanup_timeout=5`, `shutdown_timeout=30` passed explicitly (proposed defaults from draft PR #981) unless a run overrides one |

## Commands

```bash
python3 -m venv ../venv-bench
../venv-bench/bin/pip install mssql-python-rs==0.6.0 -r requirements.txt
# mssql_python/ddbc_bindings.cp313-universal2.so copied from a local build (sync baseline only)
export DB_CONNECTION_STRING="Server=localhost,1433;UID=sa;******;Encrypt=yes;TrustServerCertificate=yes"
export PYTHONPATH=.
R=benchmarks/results/async-pool-2026-12-28-local-macos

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

Runs A, C, D and E each took under a minute; run B took about 2.7 minutes.
Percentiles are nearest rank, so with 50 samples p99 is close to the max. All
times are wall clock in milliseconds unless noted.

## Results

### Warmed pooled hits, split (run A, 200 iterations, max_size=10)

| Measurement | median | p95 | p99 | max |
| --- | ---: | ---: | ---: | ---: |
| sync pooled connect/close (baseline) | 1.151 | 1.411 | 1.576 | 2.092 |
| async direct connect/close (no pool) | 9.419 | 11.691 | 12.981 | 27.714 |
| async pooled hit, combined | 0.778 | 1.158 | 1.240 | 1.371 |
| checkout: pooled `connect()` incl. reset | 0.710 | 1.026 | 1.118 | 1.314 |
| return: `close()` incl. cleanup | 0.059 | 0.138 | 0.152 | 0.173 |
| contended acquire, 100 callers, cold pool | 18.684 | 23.122 | 26.731 | 26.928 |

Checkout (reset plus isolation reapply) is about 90% of a warmed hit; return
cleanup of a clean session is under 0.1 ms. Across the five runs the
warmed-hit median ranged from 0.78 to 1.34 ms and the p99 from 1.2 to 2.0 ms;
fresh direct logins had medians of 9.4 to 12.5 ms and p99 of 13 to 33 ms.

### Return cleanup by session state (run A, 50 samples each; run C, 5 samples)

`bdg` is the share of `cleanup_timeout=5` s. `chk` is the checkout that
follows each timed close, which includes reset after that state; the warm-up
return is excluded and a final verification-only checkout checks the last
timed close, so there is one `chk` sample per timed close. `reused` counts
those checkouts that got the same physical session (SPID and `connect_time`)
back; `leaks` counts reused sessions where `@@LOCK_TIMEOUT`, `@@TEXTSIZE`,
`ANSI_WARNINGS` or either temp table differed from a fresh session's values.

| State | close p50 | p95 | p99 | max | p99/bdg | max/bdg | reused | leaks | errors | chk p50 | chk p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| clean | 0.063 | 0.113 | 0.164 | 0.164 | 0.0000 | 0.0000 | 50/50 | 0 | 0 | 0.716 | 1.171 |
| open txn, autocommit off (1000 pending rows in a temp table) | 0.867 | 1.079 | 1.451 | 1.451 | 0.0003 | 0.0003 | 50/50 | 0 | 0 | 0.981 | 2.720 |
| unread 10,000 rows | 4.775 | 9.914 | 10.541 | 10.541 | 0.0021 | 0.0021 | 50/50 | 0 | 0 | 1.114 | 1.405 |
| unread 100,000 rows | 45.767 | 50.370 | 50.509 | 50.509 | 0.0101 | 0.0101 | 50/50 | 0 | 0 | 1.374 | 1.785 |
| unread 1,000,000 rows | 551.955 | 910.157 | 1091.175 | 1091.175 | 0.2182 | 0.2182 | 50/50 | 0 | 0 | 1.380 | 2.924 |
| session state (LOCK_TIMEOUT, TEXTSIZE, ANSI_WARNINGS, 1000-row temp table) | 0.063 | 0.080 | 0.083 | 0.083 | 0.0000 | 0.0000 | 50/50 | 0 | 0 | 1.426 | 2.533 |
| unread 3,000,000 rows (run C) | 1798.788 | 2947.955 | 2947.955 | 2947.955 | 0.5896 | 0.5896 | 5/5 | 0 | 0 | 2.727 | 13.541 |
| unread 7,000,000 rows (run C) | 4027.004 | 4424.358 | 4424.358 | 4424.358 | 0.8849 | 0.8849 | 5/5 | 0 | 0 | 2.112 | 3.671 |

Rows are `(BIGINT, VARCHAR(100))`, about 110 bytes, generated from cross-joined
`VALUES` lists; each requested count was verified with a separate
`COUNT_BIG(*)` query before timing. Closing with unread rows costs about
0.58 ms per 1,000 rows at the median from 1M to 7M rows. These timings do not
separate server-side generation from transfer and client drain, and the
`COUNT_BIG(*)` validation query is not a matched measurement of generation:
the optimizer can drop the unused `ROW_NUMBER()` and payload projections that
the unread workload produces and transmits, so it was not timed or used to
attribute the cost. The 1M row tail (p99 about twice the median) and the 3M
row max are most likely noise from the loaded shared host; those cells were
not repeated for this recording.

The session-state workload was confirmed on the first borrow of its pool to
change all three settings and create its temp table; every checked checkout
of the same session saw fresh-session values, so reset cleared them, and
return cleanup itself stayed under 0.1 ms because that state is left for
reset.

Overrun path (run D, `cleanup_timeout=1`, 3,000,000 unread rows, 5 samples):
`close()` returned after 1001.1 ms (p50) and 1001.2 ms (max, budget share
1.0012), raised `OperationalError: Connection cleanup timed out; connection
discarded` every time, 0 of 5 sessions were reused, and the next checkout
opened a new login (p50 13.8 ms instead of about 1.6 ms in the same run).
Clean, open transaction and session state rows in the same run were
unaffected.

### Shutdown (run A, 5 repeats per cell, `shutdown_timeout=30`)

`max_size` equals the connection count. In the borrowed rows half of the
connections are still checked out when `aclose()` starts and are returned 100 ms
later. `after returns start` is the time from the borrowers starting to return
to `aclose()` finishing, so it includes their return cleanup.

| Connections | Mode | Borrowed | aclose p50 | aclose max | max/bdg | after returns start p50 | errors |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | idle | 0 | 0.124 | 0.135 | 0.0000 | n/a | 0 |
| 1 | borrowed | 1 | 101.354 | 101.724 | 0.0034 | 0.285 | 0 |
| 10 | idle | 0 | 0.387 | 0.506 | 0.0000 | n/a | 0 |
| 10 | borrowed | 5 | 101.624 | 102.202 | 0.0034 | 0.523 | 0 |
| 50 | idle | 0 | 0.682 | 0.954 | 0.0000 | n/a | 0 |
| 50 | borrowed | 25 | 102.448 | 107.730 | 0.0036 | 1.383 | 0 |
| 100 | idle | 0 | 2.119 | 12.625 | 0.0004 | n/a | 0 |
| 100 | borrowed | 50 | 103.765 | 104.164 | 0.0035 | 2.669 | 0 |

Overrun path (run E, `shutdown_timeout=1`, 10 connections, 5 borrowed for 2 s,
3 repeats): `aclose()` raised `ShutdownTimeout` after 1002.8 ms (p50) and
1002.9 ms (max), the borrowed connections then returned without error, and a
second `aclose()` completed the shutdown. The idle row in the same run took
0.285 ms.

### Acquisition under saturation (`acquire_timeout=30`, max_size=10)

All 10 slots are borrowed first, then `level x 10` waiters start together.
Holders and waiters keep a connection for the hold time. With unlimited
`max_waiting` the waiters are served in `level` waves; with a bounded
`max_waiting` callers beyond it get `WaitQueueFull` at once and only the
admitted waiters form waves. `exp last` is the expected wait of the last
admitted wave, `waves x hold`. `>=50%` and `>=80%` count successful waits at or
above that share of 30 s. A waiter counts as done only after its connection
was returned successfully.

Run A, 500 ms holds:

| max_waiting | Level | Waiters | Done | AcquireTimeout | WaitQueueFull | >=50% | >=80% | exp last | wait p50 | p95 | p99 | max | max/bdg |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| None | 1 | 10 | 10 | 0 | 0 | 0 | 0 | 500 | 513.167 | 514.287 | 514.287 | 514.287 | 0.0171 |
| None | 2 | 20 | 20 | 0 | 0 | 0 | 0 | 1000 | 762.163 | 1013.996 | 1016.043 | 1016.043 | 0.0339 |
| None | 4 | 40 | 40 | 0 | 0 | 0 | 0 | 2000 | 1272.026 | 2034.855 | 2034.945 | 2034.945 | 0.0678 |
| None | 8 | 80 | 80 | 0 | 0 | 0 | 0 | 4000 | 2297.742 | 4100.501 | 4100.825 | 4100.826 | 0.1367 |
| 10 | 1 | 10 | 10 | 0 | 0 | 0 | 0 | 500 | 507.338 | 507.599 | 507.599 | 507.599 | 0.0169 |
| 10 | 2 | 20 | 10 | 0 | 10 | 0 | 0 | 500 | 506.064 | 508.445 | 508.445 | 508.445 | 0.0169 |
| 10 | 4 | 40 | 10 | 0 | 30 | 0 | 0 | 500 | 518.709 | 521.404 | 521.404 | 521.404 | 0.0174 |
| 10 | 8 | 80 | 10 | 0 | 70 | 0 | 0 | 500 | 507.382 | 508.185 | 508.185 | 508.185 | 0.0169 |

Run B, 8 s holds:

| max_waiting | Level | Waiters | Done | AcquireTimeout | WaitQueueFull | >=50% | >=80% | exp last | wait p50 | p95 | p99 | max | max/bdg |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| None | 2 | 20 | 20 | 0 | 0 | 10 | 0 | 16000 | 12027.636 | 16040.573 | 16048.855 | 16048.855 | 0.5350 |
| None | 3 | 30 | 30 | 0 | 0 | 20 | 10 | 24000 | 16022.129 | 24027.864 | 24027.880 | 24027.880 | 0.8009 |
| None | 4 | 40 | 30 | 10 | 0 | 20 | 10 | 32000 | 16016.537 | 24024.233 | 24024.259 | 24024.259 | 0.8008 |
| 20 | 2 | 20 | 20 | 0 | 0 | 10 | 0 | 16000 | 12014.092 | 16016.163 | 16016.857 | 16016.857 | 0.5339 |
| 20 | 3 | 30 | 20 | 0 | 10 | 10 | 0 | 16000 | 12012.425 | 16014.217 | 16014.265 | 16014.265 | 0.5338 |
| 20 | 4 | 40 | 20 | 0 | 20 | 10 | 0 | 16000 | 12027.935 | 16032.992 | 16033.027 | 16033.027 | 0.5344 |

In run B level 4 with unlimited `max_waiting`, the fourth wave (expected wait
about 32 s) failed with `AcquireTimeout` raised after 30002.6 ms (p50) and
30002.8 ms (max). With `max_waiting` bounded, the admitted waiters matched
their expected waves and overflow callers got `WaitQueueFull` without
waiting: median rejection latency was 1.1 to 7.6 ms in run A (highest with 70
rejections at level 8) and 0.8 to 1.3 ms in run B, and no admitted caller
came near the deadline.

## Assessment (this setup only)

- `acquire_timeout=30` looks adequate. Pool mechanics use a tiny share of it:
  a warmed checkout is about 0.7 to 1.2 ms (p99 up to 1.9 ms) and a fresh
  login about 9 to 13 ms (p99 up to 33 ms). It is only reached when queueing
  itself exceeds 30 s, which here required at least 4x oversubscription with
  8 s holds, and it then fired within 2.8 ms of the deadline. With 500 ms
  holds even 8x oversubscription used 14% of the budget. `max_waiting` turns
  excess demand into immediate `WaitQueueFull` instead of long waits. The
  right value is a queueing policy for the application rather than a latency
  limit, and these numbers do not argue for a different one.
- `cleanup_timeout=5` looks adequate for normal returns. Clean, open
  transaction rollback and session state returns used at most 1.7 ms (0.03% of
  the budget). Only abandoned large result sets approach it: 7M 110-byte rows
  used 81% at the median and 88% at the max, so on this setup the limit falls
  between about 8M and 9M such rows depending on host noise. Overruns are
  bounded at the budget, discard the session and raise `OperationalError` from
  `close()`, so callers see an error rather than a hang; whether `close()`
  should raise in that case is a behavior question for the pool design, not a
  timing one. Over a slower link the row threshold falls in proportion to
  drain throughput.
- `shutdown_timeout=30` looks adequate. The pool's own shutdown work took at
  most 12.6 ms for 100 idle connections (p50 2.1 ms) and finished within
  2.7 ms (p50) after the borrowers started returning, so shutdown time is set
  by how long borrowers keep connections. On expiry `ShutdownTimeout` fired
  within 2.9 ms of the budget and a later `aclose()` completed. 30 s leaves
  room for borrower work plus a full 5 s cleanup unless a borrower holds for
  more than about 25 s after shutdown starts.
- Reset worked in every reuse measured: each of the 300 timed closes in run
  A's cleanup matrix (250 of them from dirty states) was followed by a checked
  checkout that reused the same physical session, and none showed a changed
  `LOCK_TIMEOUT`, `TEXTSIZE` or `ANSI_WARNINGS`, or a leftover temp table.
  Reset of session state is paid at the next checkout (p50 1.4 ms after the
  session-state workload versus 0.7 ms after a clean return).

## Limitations and still needed

- One machine, one run per command, loopback networking, an emulated x86_64
  SQL Server, and a busy shared desktop (load average 16 to 21 for these
  runs); absolute numbers and tails are not portable.
- Needed before treating 30/5/30 as qualified: the same commands on a Linux CI
  runner with native x86_64 SQL Server, against remote Azure SQL (network
  latency, TLS and Entra token acquisition on fresh logins, and drain
  throughput for the cleanup budget), on Windows, and with multiple client
  processes and higher `max_size`.
- Rerun without explicit timeouts once draft PR #981 lands so the defaults
  themselves are exercised, and add a longer soak covering `idle_timeout`
  pruning, which these scenarios do not touch.
