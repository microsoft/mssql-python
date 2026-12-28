# Profiler Benchmarks

This source-only package powers the impact-first **PR Performance Report**. It is
separate from the runtime profiler in `profiler/` and standalone `benchmarks/`.

## Local use

```bash
# Requires build dependencies, pyarrow, and an AdventureWorks2022 connection.
python -m eng.profiler_benchmarks.controller --base main --candidate HEAD \
    --leg Linux-SQL2022 --output profiler-results
python -m eng.profiler_benchmarks.report profiler-results/report.json
```

The fixed registry has 41 tasks. `--scenarios` runs a local subset, but subset
reports remain incomplete and cannot produce a verdict.

`lob_varchar_256k_fetchall` fetches one 256 KiB `VARCHAR(MAX)` value to exercise
multi-chunk streaming. Query setup and exact payload validation are outside the
timed fetch window.

`scalar_fetchval` fetches 10,000 ordered, non-NULL integers from the existing test
table through `fetchval()`, followed by one EOF call. It requires debug logging to
be disabled without changing logger configuration. Query setup, exact-value/type
validation (including zero), EOF validation, and diagnostic checks are outside
the timed fetch window. Both revisions run the same workload; the report's
improvement thresholds are unchanged.

`fetchmany_one_text` collects 10,000 ordered INT/NVARCHAR rows from the existing
fixture using explicit `fetchmany(1)`, without output converters. It retains all
rows through the timer boundary and includes the terminal empty batch and list
accumulation. Query execution, expected-value construction, exact value/type/count
and order checks, diagnostics validation, and cursor cleanup are outside timing.
This single workload targets repeated text-fetch dispatch preparation; it uses
the fixture's `unicode_row_{i}` values, not the standalone study's fixed-width
text. Both revisions run the same profiling-enabled workload with the existing
report thresholds. It measures a fresh main-relative change, not a guaranteed
improvement or a comparison against pyodbc.

`output_converter_fetchall` and `output_converter_fetchmany1000` measure separate
fetch APIs over 10,000 ordered integer/NVARCHAR rows from the existing fixture.
An `SQL_WVARCHAR` converter decodes UTF-16LE bytes and uppercases the text.
Both retain all converted rows through the timer boundary; the batched case
includes the terminal empty `fetchmany(1000)` call and accumulating its batches.
Callback execution is included in the fetch timer; the callback only performs
UTF-16LE decode and uppercase conversion.
Exact output values/types, count/order, and diagnostics are checked after
collection; focused contract tests check callback bytes using a fake cursor.
Registration, query execution, expected-value construction, validation, cursor
cleanup, and restoring/removing the converter are outside the fetch timer.
Converter state is restored even if setup, fetching, or validation fails.

These CI workloads use the fixture's `unicode_row_{i}` text rather than the
separate profiling-OFF study's fixed-width text.
Reports calculate fresh paired changes from profiling-ON measurements;
they do not embed historical speedups or promise to reproduce production-latency
results. The two API rows use the existing comparison policy below.

`async_pool_checkout` measures 100 sequential pooled async checkouts, each an
`_AsyncConnection.connect(pool=...)` followed by `close()`, on a pool with
`max_size=1`. Pool construction, the warm-up connect that opens the single
physical session, and pool shutdown are outside timing, so every timed checkout
is a pool hit: acquisition, session reset and return cleanup. Pool internals run
in the installed mssql-py-core runtime, which is shared by both revisions, so the
paired comparison isolates changes to the Python async connect and pool wrappers.

`row_to_dict` measures **warm-only** conversion of 10,000 real cursor-fetched rows
with 32 unique integer columns and deterministic NULLs using `dict(row._mapping)`.
It uses the existing `#perf_test` fixture and selects the first 10,000 rows in `id`
order. All 32 output values are NULL when the source `int_col` is divisible by 7.
SQL and expected values are constructed, rows are fetched, and every row's
mapping is converted once before timing on both revisions. Only construction and
retention of the 10,000 output dictionaries is timed; fetch, cold metadata
preparation, key/order/value/type/NULL checks, row counts, cursor diagnostics,
and cleanup are excluded. This is one additional workload, not a cold/warm or
width matrix.

`text_conversion_{ascii,cp1252,utf8,nvarchar}_fetchall` adds four matched text-fetch
workloads: 5,000 rows, eight declared-wide columns, and 256-character payloads.
ASCII is a control; CP1252 includes accented text and the euro sign; UTF-8 VARCHAR
and NVARCHAR include BMP and supplementary characters. Each workload requires
UTF-16LE / SQL_WCHAR decoding. VARCHAR columns are declared as VARCHAR(8000);
NVARCHAR columns are NVARCHAR(4000). The UTF-8 case requires SQL Server 2019+
UTF-8 collation support; unsupported setup fails rather than reporting a speedup.

Connection-local temporary-table creation, population, stored-byte verification,
query execution, output validation, and cleanup are outside timing. Only public
`fetchall()` and retained row construction are timed. Stored-byte checks prevent
lossy insertion or an unintended source encoding from masquerading as conversion
coverage. All four run identically on base and candidate with the existing paired
report thresholds. Driver conversion is included in the fetch-call phase; Python
Unicode construction is included in row construction, not a separately isolated
decoder timer. Python strings use flexible-width storage, not uniformly UTF-32.
These are local/server-specific conversion workloads, not a WAN simulation.

The `_short_fetchall` and `_full_fetchall` variants use the same four storage
types. Short values have eight characters and 5,000 rows. Near-full values repeat
whole patterns up to the column's 8,000-byte stored-data limit and use 200 rows
to bound retained output memory. Supplementary characters therefore consume
different numbers of UTF-8 bytes and UTF-16 code units; the payload limit is not
calculated using Python code-point counts. The source Unicode literal is MAX
only during insertion; the measured result columns remain bounded types.

`narrow_varchar_fetchall` and `narrow_integer_fetchall` each fetch 200,000 rows
and eight columns. The first uses short VARCHAR(32) values; the second uses
ordered INT values. Both exclude query execution and validate every returned
value/type outside the fetch timer. These controls target initial rowset growth
and shared setup costs without large declared string allocations.

The row-to-dictionary and async pool workloads have no guaranteed instrumented
native phase (async work runs in mssql-py-core, outside the instrumented ODBC
layer), so **only** `row_to_dict` and `async_pool_checkout` permit an empty native
diagnostics dictionary. Skipped results, malformed counters, and missing native
samples from the other 39 tasks remain invalid in both the worker and report
validation. The row uses the existing
paired wall-time comparison and unchanged thresholds: it can demonstrate an
observed main-relative improvement, not assert a speedup in advance or establish
pyodbc superiority or broader performance qualification.

## Measurement contract

CI uses the PR merge's first parent as the exact base. It reuses the
profiling-enabled candidate build after pytest and builds the base separately.
Fresh processes run five measured pairs after one discarded warmup pair in alternating order.
Each worker also warms the short repeated tasks once before measuring them in that
same process. Connection opening and single-pass tasks remain cold.

Short read/query tasks use fixed blocks shared by both revisions: SELECT and
256 KiB LOB fetching repeat 100 times, row-by-row fetching 10 times, CTE queries
20 times, and positional/named query workloads 3 times. On the observed hosted
Unix controls these blocks target roughly 100 ms or more; they are not adaptive
duration gates. Other workloads remain single-pass. Setup and cleanup keep their
existing timing boundaries.

The reported wall time is the mean time per original workload within each block,
not the total block duration. Raw inner timings and aggregate counters are retained
in the artifacts; phase diagnostics and call counts are normalized per repetition.
Repetition and in-process warmup counts must match across all base/candidate pairs.
Retained single-pass reports remain readable. Repetitions do not increase the number
of independent paired comparisons, and the 1 ms floor remains per original workload.

Workers have six minutes each. CI allows 90 minutes inside a 100-minute step and
160-minute job; local runs receive 105 minutes because they build both revisions.
Partial results never produce a verdict.

## Publication

Two environments publish raw samples: Unix on Ubuntu with SQL Server 2022/2025.
Routine Windows and macOS profiling is intentionally excluded because neutral PRs
showed platform variance above the regression threshold, while both platforms
remain covered by functional CI. Same-repository PRs run their formatter directly;
fork PRs retain the trusted-base publisher. Both select the exact PR-head ADO build
and validate bounded artifacts as data. Publication begins as soon as both profiler
artifacts exist, without waiting for unrelated matrix legs. After build completion,
missing artifacts receive a two-minute propagation grace before a partial result
is published. A failed aggregate build can still publish usable profiler artifacts.
Exact-head reports may finalize after merge; stale heads are ignored. Missing,
malformed, canceled, incomplete, or invalid data remains unavailable.

The report highlights consistent slowdowns and improvements in two advisory tiers:

- Tentative small impact: more than 10% median paired movement.
- Large impact: more than 20% median paired movement.

Both tiers require at least 1 ms between median per-workload runtimes and at least
80% of pairs exceeding that tier's relative threshold in the same direction.
Large impact is evaluated first. A median above 20% with agreement only at 10%
can therefore remain tentative small impact. Inconsistent movement produces no
headline, badge, or signal fingerprint; its percentage and agreement remain in
the expanded timing table as no signal. Missing environments remain unavailable
and a clean partial assessment is labeled incomplete.

The publisher waits up to 220 minutes inside a 230-minute workflow. The first main
comparison after introduction may be incomplete because its parent lacks this
infrastructure. A fresh ADO-only retry also requires rerunning the GitHub publisher.
