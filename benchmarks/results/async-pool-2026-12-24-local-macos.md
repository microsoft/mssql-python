# Async connection pool benchmark: 2026-12-24, local macOS

One local data point for AB#50053 (async connection pool evidence). It is not a
CI run and not a production topology: client and SQL Server share one laptop,
and SQL Server runs as an emulated x86_64 container. Use it to read relative
costs and timeout behavior, not absolute latency for deployed services.

Raw results for every run are in the JSON files next to this document
(`async-pool-2026-12-24-local-macos-run-<a..e>.json`), written by `--json`.

## Environment

| Item | Value |
| --- | --- |
| Machine | Apple M3 Pro, 12 cores, 18 GB RAM |
| Client OS | macOS 27.3 (26C62), arm64 |
| Python | 3.13.16 (python.org build), fresh venv |
| mssql-python | source checkout via `PYTHONPATH=.`, `git describe` `482645914e36` (benchmark commit on top of main `d57bbdc1`) |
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
R=benchmarks/results/async-pool-2026-12-24-local-macos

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
| sync pooled connect/close (baseline) | 1.112 | 1.468 | 2.134 | 2.595 |
| async direct connect/close (no pool) | 8.794 | 11.302 | 16.380 | 44.210 |
| async pooled hit, combined | 1.107 | 2.161 | 7.189 | 9.146 |
| checkout: pooled `connect()` incl. reset | 0.987 | 1.930 | 5.482 | 7.878 |
| return: `close()` incl. cleanup | 0.119 | 0.202 | 1.261 | 1.843 |
| contended acquire, 100 callers, cold pool | 34.499 | 37.487 | 37.790 | 38.456 |

Checkout (reset plus isolation reapply) is about 90% of a warmed hit; return
cleanup of a clean session is about 0.1 ms. Across the five runs the
warmed-hit median ranged from 0.88 to 1.20 ms and the p99 tail varied more
(1.0 to 7.2 ms), which is expected on a shared laptop.

### Return cleanup by session state (run A, 50 samples each; run C, 5 samples)

`bdg` is the share of `cleanup_timeout=5` s. `chk` is the following checkout,
which includes reset after that state. `reused` counts timed checkouts that got
the same physical session (SPID and `connect_time`) back; `leaks` counts reused
sessions where `@@LOCK_TIMEOUT` or a temp table survived reset.

| State | close p50 | p95 | p99 | max | p99/bdg | max/bdg | reused | leaks | errors | chk p50 | chk p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| clean | 0.132 | 0.192 | 0.203 | 0.203 | 0.0000 | 0.0000 | 50/50 | 0 | 0 | 1.011 | 10.266 |
| open txn, autocommit off (1000 pending rows) | 1.010 | 2.805 | 11.299 | 11.299 | 0.0023 | 0.0023 | 50/50 | 0 | 0 | 1.133 | 2.204 |
| unread 10,000 rows | 11.604 | 15.108 | 21.115 | 21.115 | 0.0042 | 0.0042 | 50/50 | 0 | 0 | 1.442 | 2.348 |
| unread 100,000 rows | 51.404 | 55.690 | 60.658 | 60.658 | 0.0121 | 0.0121 | 50/50 | 0 | 0 | 1.359 | 2.548 |
| unread 1,000,000 rows | 466.226 | 487.215 | 539.630 | 539.630 | 0.1079 | 0.1079 | 50/50 | 0 | 0 | 1.458 | 3.795 |
| session state (SET options, temp table) | 0.112 | 0.161 | 0.291 | 0.291 | 0.0001 | 0.0001 | 50/50 | 0 | 0 | 1.126 | 1.513 |
| unread 3,000,000 rows (run C) | 1381.019 | 1400.289 | 1400.289 | 1400.289 | 0.2801 | 0.2801 | 5/5 | 0 | 0 | 1.466 | 1.568 |
| unread 7,000,000 rows (run C) | 3201.258 | 3219.824 | 3219.824 | 3219.824 | 0.6440 | 0.6440 | 5/5 | 0 | 0 | 1.489 | 2.670 |

Rows are `(BIGINT, VARCHAR(100))`, about 110 bytes, from a generated rowset. Draining costs about
0.46 ms per 1,000 rows here and scales linearly from 100k to 7M rows.

Overrun path (run D, `cleanup_timeout=1`, 3,000,000 unread rows, 5 samples):
`close()` returned after 1001.1 ms (p50) and 1001.3 ms (max, budget share 1.0013),
raised `OperationalError: Connection cleanup timed out; connection discarded`
every time, 0 of 5 sessions were reused, and the next checkout opened a new
login (p50 9.8 ms instead of about 1 ms). Clean, open transaction and session
state rows in the same run were unaffected.

### Shutdown (run A, 5 repeats per cell, `shutdown_timeout=30`)

`max_size` equals the connection count. In the borrowed rows half of the
connections are still checked out when `aclose()` starts and are returned 100 ms
later. `after returns start` is the time from the borrowers starting to return
to `aclose()` finishing, so it includes their return cleanup.

| Connections | Mode | Borrowed | aclose p50 | aclose max | max/bdg | after returns start p50 | errors |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | idle | 0 | 0.211 | 0.217 | 0.0000 | n/a | 0 |
| 1 | borrowed | 1 | 103.136 | 103.469 | 0.0034 | 0.946 | 0 |
| 10 | idle | 0 | 0.624 | 0.698 | 0.0000 | n/a | 0 |
| 10 | borrowed | 5 | 103.140 | 103.499 | 0.0034 | 0.939 | 0 |
| 50 | idle | 0 | 0.875 | 2.560 | 0.0001 | n/a | 0 |
| 50 | borrowed | 25 | 103.465 | 104.201 | 0.0035 | 1.542 | 0 |
| 100 | idle | 0 | 1.295 | 2.536 | 0.0001 | n/a | 0 |
| 100 | borrowed | 50 | 105.156 | 105.643 | 0.0035 | 3.039 | 0 |

Overrun path (run E, `shutdown_timeout=1`, 10 connections, 5 borrowed for 2 s,
3 repeats): `aclose()` raised `ShutdownTimeout` after 1002.9 ms (p50) and
1004.8 ms (max), the borrowed connections then returned without error, and a
second `aclose()` completed the shutdown. The idle row in the same run took
0.436 ms.

### Acquisition under saturation (`acquire_timeout=30`, max_size=10)

All 10 slots are borrowed first, then `level x 10` waiters start together.
Holders and waiters keep a connection for the hold time, so the last wave waits
about `level x hold`. `>=50%` and `>=80%` count successful waits at or above
that share of 30 s.

Run A, 500 ms holds:

| max_waiting | Level | Waiters | Done | AcquireTimeout | WaitQueueFull | >=50% | >=80% | wait p50 | p95 | p99 | max | max/bdg |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| None | 1 | 10 | 10 | 0 | 0 | 0 | 0 | 511.885 | 512.659 | 512.659 | 512.659 | 0.0171 |
| None | 2 | 20 | 20 | 0 | 0 | 0 | 0 | 767.430 | 1023.052 | 1023.141 | 1023.141 | 0.0341 |
| None | 4 | 40 | 40 | 0 | 0 | 0 | 0 | 1281.338 | 2046.374 | 2047.541 | 2047.541 | 0.0683 |
| None | 8 | 80 | 80 | 0 | 0 | 0 | 0 | 2295.723 | 4083.199 | 4083.305 | 4083.398 | 0.1361 |
| 10 | 1 | 10 | 10 | 0 | 0 | 0 | 0 | 512.623 | 513.874 | 513.874 | 513.874 | 0.0171 |
| 10 | 2 | 20 | 10 | 0 | 10 | 0 | 0 | 510.718 | 511.731 | 511.731 | 511.731 | 0.0171 |
| 10 | 4 | 40 | 10 | 0 | 30 | 0 | 0 | 511.491 | 512.326 | 512.326 | 512.326 | 0.0171 |
| 10 | 8 | 80 | 10 | 0 | 70 | 0 | 0 | 514.665 | 515.693 | 515.693 | 515.693 | 0.0172 |

Run B, 8 s holds:

| max_waiting | Level | Waiters | Done | AcquireTimeout | WaitQueueFull | >=50% | >=80% | wait p50 | p95 | p99 | max | max/bdg |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| None | 2 | 20 | 20 | 0 | 0 | 10 | 0 | 12019.715 | 16027.893 | 16028.000 | 16028.000 | 0.5343 |
| None | 3 | 30 | 30 | 0 | 0 | 20 | 10 | 16034.806 | 24052.244 | 24052.711 | 24052.711 | 0.8018 |
| None | 4 | 40 | 30 | 10 | 0 | 20 | 10 | 16030.895 | 24046.310 | 24046.864 | 24046.864 | 0.8016 |
| 20 | 2 | 20 | 20 | 0 | 0 | 10 | 0 | 12019.173 | 16024.670 | 16024.687 | 16024.687 | 0.5342 |
| 20 | 3 | 30 | 20 | 0 | 10 | 10 | 0 | 12020.502 | 16028.278 | 16028.288 | 16028.288 | 0.5343 |
| 20 | 4 | 40 | 20 | 0 | 20 | 10 | 0 | 12016.897 | 16022.224 | 16022.862 | 16022.862 | 0.5341 |

In run B level 4 with unlimited `max_waiting`, the fourth wave (expected wait
about 32 s) failed with `AcquireTimeout` raised after 30002.8 ms (p50 and max
within 0.1 ms of each other). With `max_waiting` bounded, overflow callers got
`WaitQueueFull` without waiting: median rejection latency was 2.0 to 8.1 ms in
run A (growing with the number of callers started in the same event loop tick)
and 1.1 to 4.6 ms in run B, and no admitted caller came near the deadline.

## Assessment (this setup only)

- `acquire_timeout=30` looks adequate. Pool mechanics use a tiny share of it:
  a warmed checkout is about 1 ms (p99 5.5 ms) and a fresh login about 9 ms
  (p99 16 ms). It is only reached when queueing itself exceeds 30 s, which here
  required at least 4x oversubscription with 8 s holds, and it then fired within
  3 ms of the deadline. With 500 ms holds even 8x oversubscription used 14% of
  the budget. `max_waiting` turns excess demand into immediate `WaitQueueFull`
  instead of long waits. The right value is a queueing policy for the
  application rather than a latency limit, and these numbers do not argue for a
  different one.
- `cleanup_timeout=5` looks adequate for normal returns. Clean, open
  transaction rollback and session state returns used at most 11.3 ms (0.23%
  of the budget). Only abandoned large result sets approach it: about 7M
  110-byte rows used 64%, and linear extrapolation puts the local limit near
  11M such rows. Overruns are bounded at the budget, discard the session and
  raise `OperationalError` from `close()`, so callers see an error rather than
  a hang; whether `close()` should raise in that case is a behavior question
  for the pool design, not a timing one. Over a slower link the row threshold
  falls in proportion to drain throughput.
- `shutdown_timeout=30` looks adequate. The pool's own shutdown work took at
  most 2.6 ms for 100 idle connections and finished within 3.4 ms after the
  last borrowers started returning, so shutdown time is set by how long
  borrowers keep connections. On expiry `ShutdownTimeout` fired within 5 ms of
  the budget and a later `aclose()` completed. 30 s leaves room for borrower
  work plus a full 5 s cleanup unless a borrower holds for more than about 25 s
  after shutdown starts.
- Reset worked in every reuse measured: all 300 timed checkouts in run A's
  cleanup matrix (250 of them after dirty states) reused the same physical
  session, and none kept the SET option or temp tables checked.

## Limitations and still needed

- One machine, one run per command, loopback networking, and an emulated
  x86_64 SQL Server; absolute numbers are not portable.
- Needed before treating 30/5/30 as qualified: the same commands on a Linux CI
  runner with native x86_64 SQL Server, against remote Azure SQL (network
  latency, TLS and Entra token acquisition on fresh logins, and drain
  throughput for the cleanup budget), on Windows, and with multiple client
  processes and higher `max_size`.
- Rerun without explicit timeouts once draft PR #981 lands so the defaults
  themselves are exercised, and add a longer soak covering `idle_timeout`
  pruning, which these scenarios do not touch.
