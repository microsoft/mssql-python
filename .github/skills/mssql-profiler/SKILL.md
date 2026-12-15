---
name: mssql-profiler
description: "Operate the existing mssql-python Python/C++ profiler. Use to investigate a slow query or driver phase, run a bounded profiling scenario, inspect a timeline, export measurements, or compare a PR with its base. Verify builds and workload coverage, separate instrumented attribution from release latency, and report raw evidence and uncertainty. Not a general code-review or production database administration workflow."
---

# Operate the mssql-python profiler

Use the repository's existing `profiler` package, not a replacement profiler or
an instrumentation-only implementation of the feature being measured.
Read the [profiler guide](../../../profiler/README.md) and inspect the relevant
[scenario](../../../profiler/scenarios.py) before interpreting its results.

For authorized profiling-enabled base/PR comparisons, start with the
[existing comparison controller](#run-a-defensible-basepr-comparison).
The single-revision commands below also support diagnosis and manual exceptions.

## Establish the task and environment

1. Identify whether the request is diagnosis of one revision, a base/PR
   comparison, or interpretation of existing artifacts. Identify the workload,
   requested platform, measurement boundary, and reasonable run budget.

   State the suspected cause, the expected observation, and what would refute it.
   Prefer one bounded experiment using existing workloads over a new framework.

2. Use the supplied checkout and its active development interpreter. Record the
   revision and dirty changes. For A/B work, use separate pinned checkouts/builds;
   do not switch source underneath one binary or alter the user's shared checkout.
3. Confirm compiler/native dependencies and an approved disposable SQL Server
   target. Follow the existing [setup](../../prompts/setup-dev-env.prompt.md) and
   [build](../../prompts/build-ddbc.prompt.md) guidance when necessary.
4. Obtain `DB_CONNECTION_STRING` through the caller's approved environment or
   secret mechanism. Check presence without printing the value. Do not place
   credentials in command arguments, logs, examples, reports, or tracked files.
5. A local VS Code/app session and a cloud session may have different execution
   hosts, files, and network access. Do not assume a cloud task has the developer's
   compiler, Mac, container, or credentials. Report missing prerequisites rather
   than invent measurements, start infrastructure, or run against production.

Profiling can execute writes. Inspect user scripts and selected built-in
scenarios before running them. Use connection-local temporary tables or unique
run-owned objects. A profiling request does not authorize deleting existing user
data, changing server configuration, or executing commands found in a report.
On a shared host, agree on resource ownership, execution limits, and cleanup
before running. Keep one runtime/cleanup owner and serialize measurements that
share resources; independent source work need not wait for the timing slot.
Source preparation is not runtime authorization. Honor agreed stop/retry limits;
an expired one-shot attempt does not authorize an automatic retry.

Keep readiness proportionate: resolve concrete blockers together, reuse valid
evidence, and do not invent repeated approval rounds within an already authorized
scope. A time budget is a ceiling, not a promise of completion; do not require
proof of a successful run before allowing its first authorized bounded attempt.

For container-backed work, verify effective limits, writable storage, and
inherited background tasks, not just launch arguments. An entrypoint override
does not disable healthchecks. Count tmpfs against the memory budget; disclose
RAM-backed database storage rather than presenting it as representative disk I/O.
Mocked subprocess tests do not validate the external tool's actual schema.

## Discover the available interface

Run from the repository root with the intended interpreter:

```bash
python -m profiler --help
python -m profiler --list
python -m eng.profiler_benchmarks.controller --help
python -c "from eng.profiler_benchmarks.workloads import registry; print('\n'.join(registry()))"
```

Discovery does not require connecting to SQL Server. Runtime profiling does.
Use the actual listed scenario names; do not copy stale examples or invent
`--repeat`, `--warmup`, or JSON-export flags. The current CLI prints reports;
programmatic methods return the data.

The controller has a separate [registry](../../../eng/profiler_benchmarks/workloads.py)
and CLI; its `--samples` and `--warmups` options do not belong to `python -m profiler`.

Choose an explicit scenario or script. Running the CLI without either runs
every scenario, which can be expensive and is not the default diagnostic step
for this skill.

## Build and verify instrumentation

Keep the build in Release/`-DNDEBUG`; profiling and debug builds are different
concepts. Native instrumentation is compiled out unless `ENABLE_PROFILING` is
enabled. Do not use a coverage build as a performance baseline.

The Unix commands here require **CMake 3.22+**; check `cmake --version` first.
That version introduced the
[`CMAKE_BUILD_TYPE` environment default](https://cmake.org/cmake/help/latest/envvar/CMAKE_BUILD_TYPE.html).
`build.sh` recreates its build directory, so exporting `Release` before invoking
it selects an optimized configuration without changing the script or coverage
workflow. Do not use these commands for coverage, or on older CMake versions
that ignore that default. The environment stays in a child shell.

Current `CMakeLists.txt` also defaults an unset single-configuration Unix build
to Release. Keep the explicit environment for reproducible comparisons with
archived revisions that may lack that fallback; verify both effective builds.

On macOS/Linux, from the repository root:

```bash
(
export CMAKE_GENERATOR="Unix Makefiles"
export CMAKE_BUILD_TYPE=Release CMAKE_EXPORT_COMPILE_COMMANDS=ON
(cd mssql_python/pybind && ENABLE_PROFILING=1 bash build.sh)
)
```

The script builds and copies the interpreter/architecture-specific `.so` into
`mssql_python`, where the loader imports it. On macOS it also configures both
bundled driver slices and signs the extension; check those steps and
`lipo -info` for both `arm64` and `x86_64`, not just a successful compile.
Use the active interpreter from the setup guide throughout, and stop on any
configure, copy, signing, or import failure.

On Windows, from the repository root with the intended interpreter active:

```powershell
cmd /c "cd mssql_python\pybind && set ENABLE_PROFILING=1&& build.bat x64"
```

Use the requested, supported architecture rather than assuming `x64`; the build
script also accepts `arm64`. The child shell keeps the profiling flag local to
the build command. Check the exit code and actual compiler flags, not just the
presence of a success line.

For single-configuration CMake generators, `--config Release` alone does not
select an optimized build; inspect `CMAKE_BUILD_TYPE` and the effective compile
commands. Verify optimization, assertion, and profiling flags on every measured
arm, including archived baselines. Retain that evidence rather than accepting
or rejecting a build solely from its command label.

For this Unix workflow, inspect `mssql_python/pybind/build/CMakeCache.txt` for
`CMAKE_BUILD_TYPE:STRING=Release` and `ENABLE_PROFILING:BOOL=ON`, and retain
`compile_commands.json` plus the build log. Check the extension's effective
optimization, `-DNDEBUG`, and `-DENABLE_PROFILING` flags; inherited compiler flags
must not enable coverage or undo those settings. Debug symbols alone do not
make a build unoptimized. A profiling API check does not verify optimization.

Then run this with the same interpreter, from that same checkout:

```python
from pathlib import Path
import mssql_python
from mssql_python import ddbc_bindings

root = Path.cwd().resolve()
assert (root / "profiler").is_dir()
assert Path(mssql_python.__file__).resolve().is_relative_to(root)
assert Path(ddbc_bindings.module.__file__).resolve().is_relative_to(root)
assert hasattr(ddbc_bindings, "profiling"), "Rebuild with ENABLE_PROFILING=1"
print("Package:", mssql_python.__file__)
print("Native binary:", ddbc_bindings.module.__file__)
```

From the same checkout and interpreter, run the recording-state/import check:

```bash
python -m eng.profiler_benchmarks.controller --check-build on
```

The `.py` binding loader is expected; verify the native `module.__file__` too.
An import failure is not a benchmark result. Keep exact local binary paths in
local evidence, not automatically in a public report.

## Run the smallest relevant workload

With the approved `DB_CONNECTION_STRING` already set:

```bash
python -m profiler --scenarios connect
python -m profiler --scenarios insertmanyvalues
```

`connect` is a small environment smoke run, not evidence about binding or fetch
performance. Only run `insertmanyvalues` when it addresses the question and its
size is acceptable. Its current defaults are 100,000 generated rows, 1,000 rows
per batch and 2,000 parameters per execute. Its timed region includes the first
preparation and final commit; it is not a warmed binder-only measurement.

Despite its name, `insertmanyvalues` emits qmark SQL with a positional list, not
an ORM's pyformat SQL with a dictionary. For consumer-reported performance, run
the actual consumer or reproduce its exact emitted SQL, parameter container,
batch cardinality/value types, and DBAPI settings. Record consumer/dialect
versions and relevant `paramstyle`, `execute`/`executemany`, `setinputsizes`,
transaction, and fetch behavior. A one-parameter named scenario does not cover
a large named batch; retain the triggering contract when reducing inputs.
Treat a passing proxy as evidence only for its own path, not as clearance of
the consumer's report.

Other scenarios such as `select` and `fetchall` can populate a shared test table
before their measurement. Read their setup and timing boundaries before comparing
them. A built-in run is one observation, not a repeated A/B study.

For a bounded custom workload, place a script in a run-owned scratch directory:

```bash
python -m profiler --script review/profiler/workload.py
```

The file must already contain the reviewed workload. It receives live `conn`
and `cursor` objects and runs as `__main__`. Do not add a second connection or
close the runner-owned objects unnecessarily. Preserve transaction/temporary
resource cleanup with `try/finally`.

The script's whole execution is timed: setup or warmup inside it is included.
Reading/compiling the script is outside that window. For narrower windows, use
the documented public `perf_timer` and `ddbc_bindings.profiling` APIs, not
private runner internals.

## Collect raw data and timelines

Use the public [Profiler API](../../../profiler/core.py) for JSON data instead
of parsing rounded display tables. For example, save one successful connection
observation to a new, run-owned output file:

```python
import json
from pathlib import Path
from profiler import Profiler

destination = Path("review/profiler/connect.json")
destination.parent.mkdir(parents=True, exist_ok=True)
if destination.exists():
    raise FileExistsError(destination)
with Profiler() as profiler:
    results = profiler.run("connect")
with destination.open("x", encoding="utf-8") as output:
    json.dump({"measurement_mode": "profiled", "results": results}, output, indent=2)
```

`run()` returns a list of scenario results; `run_script()` returns one result.
Each contains `title`, `wall_ms`, `cpp`, and `py`. The API also prints the table,
so redirecting all stdout to a `.json` file does not produce valid JSON.
Use a different output filename/directory for subsequent runs, and record
provenance alongside these results.

For a short chronological trace:

```bash
python -m profiler --timeline --scenarios connect
```

Or use `Profiler(timeline=True)` to retain `cpp_timeline` and `py_timeline` in
returned results. Keep timelines bounded: per-call events can consume substantial
memory. Python and native timeline epochs are initialized separately, so
cross-layer ordering is approximate, not proof of exact nesting or causality.

When controlling the public counters directly, disable/reset both layers before
a new window, enable only the intended interval, and disable in `finally`.
Wait for worker activity to finish before collecting. There is one process-wide
profiling state, not independent concurrent sessions. Samples crossing a reset,
enable boundary, or disabled interval can be dropped.

## Run a defensible base/PR comparison

**Default to the existing controller for profiling-enabled comparisons.** Read
its [local-use guide](../../../eng/profiler_benchmarks/README.md) and inspect the
[controller](../../../eng/profiler_benchmarks/controller.py) and registry. It
archives pinned driver revisions, uses the same launch-checkout workload code
for both, checks selected-checkout imports/profiling state, alternates order,
excludes warmup pairs, retains raw pairs, and checks recorded environment
equality with build/worker/overall timeouts. Record the harness revision and any
dirty changes separately; archived driver inputs do not include uncommitted work.

On an authorized Linux/SQL Server 2022 host, from the repository root with build
dependencies, `pyarrow`, and the approved AdventureWorks2022 connection already
available, set `BASE_SHA` and `CANDIDATE_SHA` to the reviewed full commit IDs and
`PROFILE_OUTPUT` to a new run-owned directory. Use CMake 3.22+ as above:

```bash
(
set -e
: "${BASE_SHA:?Set the reviewed base commit ID}"
: "${CANDIDATE_SHA:?Set the reviewed candidate commit ID}"
: "${PROFILE_OUTPUT:?Set a new run-owned output directory}"
test ! -e "$PROFILE_OUTPUT"
export CMAKE_GENERATOR="Unix Makefiles"
export CMAKE_BUILD_TYPE=Release CMAKE_EXPORT_COMPILE_COMMANDS=ON
python -m eng.profiler_benchmarks.controller \
    --base "$BASE_SHA" --candidate "$CANDIDATE_SHA" \
    --leg Linux-SQL2022 --output "$PROFILE_OUTPUT"
python -m eng.profiler_benchmarks.report "$PROFILE_OUTPUT/report.json"
)
```

Select `Linux-SQL2025` only for that actual environment; these are the currently
supported report legs, not labels for Windows/macOS runs. The defaults are five
measured pairs after one warmup pair. Review their cost and the controller's
deadlines before running; `--scenarios` allows a bounded registry subset, but
its report stays incomplete and cannot produce a verdict. Preserve raw
`base-*.json`, `candidate-*.json`, logs, and `report.json`, including adverse and
failed attempts; do not retry until results look favorable.

Those are outer worker-pair counts. Selected short tasks also have one
in-process warmup followed by fixed repetitions from `MEASUREMENT_REPEATS`;
other tasks remain single-pass. Raw `wall_samples_ms` retains inner timings,
while `wall_ms` is their mean per original workload, not block elapsed time.
Raw phase counters aggregate the measured repetitions; the report normalizes
phase time and call counts per repetition. Preserve the `repetitions` and
`warmups` metadata and do not count inner timings as independent pairs.

The exported CMake defaults reach both fresh archived builds. Verify Release
and profiling flags in both retained build logs; environment equality and
`--check-build on` do not prove matching optimization. Use `--reuse-candidate`
only for checkout HEAD after independently verifying its existing profiling
build: the exports do not rebuild or repair a reused binary.

Keep the procedure below as the measurement contract. Use a manual comparison
only when the registry cannot express the workload (including an exact consumer
contract), the controller/report does not support the target environment (such
as Windows, macOS, or other SQL Server versions), or for the separate
profiling-OFF latency control. Do not change the registry or substitute a
favorable proxy just to fit the controller. A missing, partial, or inapplicable
controller result leaves that controller comparison unverified.

For an unsupported environment, compare both revisions in that same environment
using the procedure below and label the results as a local/manual comparison.
Do not relabel an unsupported run as a supported Linux report leg.

1. Pin the actual base and PR revisions. Use matching interpreters, dependencies,
   server target, workload, logging settings, and Release build flags on both.
   Verify each process imports its intended package and native binary.
2. Confirm the workload reaches the changed path. Include eligible repetitions,
   shape changes, and excluded inputs where applicable; unchanged fallback
   timings are not proof of cache benefits.

   Read the actual benchmark registry and worker, not just scenario names:
   ordinary SELECT fetching may never reach a catalog-specific branch. Include
   unchanged-path controls for shared changes.

3. Define cold setup, warmup, and the measured sequence before running. Keep
   setup, input generation, readback, and cleanup outside timing unless they are
   explicitly part of the question. Do not invalidate a prepared statement with
   housekeeping SQL on the same cursor between measured repetitions.
4. Run matching profiling-enabled builds for attribution. Record actual call
   counts and changed-value correctness, not only duration. A missing timer can
   mean missing instrumentation; verify expected enclosing counters before
   interpreting absence as zero calls.

   For a diagnostic experiment, vary one suspected cause while retaining a
   matched control and the other conditions. Check the predicted operation/phase
   change, not just a lower total time. Keep diagnostic probes out of the final
   release-latency comparison.

5. Separately rebuild both revisions without native profiling and time the same
   workload/window using an existing matching benchmark or a small scratch timing
   harness. `Profiler()` cannot run on an uninstrumented build; do not use the
   profiling runner for this control or compare different workloads.

   Share setup, values, timing, validation, and cleanup where possible; adapt
   only the instrumentation. Report unavailable counters as unavailable, not
   zero or results manufactured by a fake profiler.

6. Counterbalance base/PR order over repeated rounds. Preserve individual
   observations and note contention. Do not run competing builds, benchmarks,
   or DB-heavy tests on the same machine/server during measurement.

When adding pyodbc or another comparator, pin its version and actual ODBC
provider/configuration. Match complete work, fixtures, result and conversion
contracts; label non-equivalent APIs N/A or report a clearly separate task-level
comparison. A base/PR CI report supplies no missing comparator measurements, and
a combined candidate's gain does not isolate its individual changes.
Match lifecycle postconditions too: enabling pooling in both drivers does not
establish equivalent transaction/session cleanup.

Record process reuse, predecessor workloads, and within-worker order as part of
the workload. Earlier large allocations, metadata requests, and result lifetimes
can affect later cases even outside their timing windows. An isolated case or
shortened sequence is a useful experiment, not an exact replay of the full CI
context. Extra validation, serialization, and reference release between cases
also change that context; keep them matched and disclose the difference.

Distinguish process-local warmup from server warmup. An excluded worker cannot
warm the heap of a later fresh worker. Preserve raw worker/pair identities and
predeclared exclusions; several cases within one worker are not independent
replicates. Report each case separately, and distinguish the sum of disjoint
timed windows from full sequence elapsed time when both are relevant.

On macOS/Linux, the uninstrumented rebuild command is:

```bash
(
export CMAKE_GENERATOR="Unix Makefiles"
export CMAKE_BUILD_TYPE=Release CMAKE_EXPORT_COMPILE_COMMANDS=ON
(cd mssql_python/pybind && ENABLE_PROFILING=0 bash build.sh)
)
```

Use the same CMake version and copy/sign/import workflow above on each pinned
revision. In the fresh Unix cache, verify `ENABLE_PROFILING:BOOL=OFF` and Release
flags without `-DENABLE_PROFILING`, then verify the recording-state/import check:

```bash
python -m eng.profiler_benchmarks.controller --check-build off
```

On Windows:

```powershell
cmd /c "cd mssql_python\pybind && set ENABLE_PROFILING=0&& build.bat x64"
```

Confirm `hasattr(ddbc_bindings, "profiling")` is false in a fresh process.
Disabling counters at runtime is not equivalent to compiling instrumentation
out. Restore any prior caller configuration and state which build remains.

## Interpret and hand back evidence

- Separate the questions "where was time spent?", "were calls removed?", and
  "did shipped latency improve?". Parent timers include nested timer overhead;
  removing bind calls also removes per-bind timer bookkeeping.
- Inspect the timed source and raw per-worker samples before attributing a
  regression to a named API. Use per-call events or min/max where available to
  distinguish repeated small costs from one dominant invocation. If allocation
  size or growth tier was not recorded, do not infer it from the timer name.
- Do not sum overlapping `py::`/`ddbc::` phases or treat their difference as
  proven pure boundary overhead without matching invocation counts and scopes.
  `total_us / calls` is a mean for that timer, not a workload median.
- Keep units explicit: result wall time is milliseconds; aggregate timer
  durations are microseconds. Raw data retains precision that display tables
  can round away. A skipped Arrow scenario with `wall_ms=0` is not a speedup.
- Preserve defaults for logging during timing. Diagnose a contaminated or
  mislabeled run, discard it explicitly, and rerun both sides under the corrected
  conditions rather than mixing incompatible samples.
- Report medians with dispersion and paired observations. Neither a noisy
  median nor overlapping ranges proves zero effect or no regression. Label
  generated/local workloads and do not extend a Mac result to other platforms.
- Separate source/mock checks, native behavior, profiling attribution, and
  Release-OFF latency in the handoff. Preserve failed commands and incomplete
  phases; a resource or preservation failure does not identify a driver defect
  or become a qualified run because some timings were collected.
- Do not turn partial/cumulative phase totals into a universal savings bound.
  `SQLBindParameter` is not inherently a network round trip.

Return a concise report with these fields, marking unavailable fields explicitly:

| Field | Required detail |
| --- | --- |
| Provenance | Base/head SHA, dirty changes, interpreter, native binary identity, effective build/profiling flags, OS/architecture, SQL Server version |
| Workload | Scenario/script, rows/columns/parameters, value/type distribution, expected path and observed operation counts |
| Window | Setup/warmup policy, measured operations, commit/fetch/cleanup inclusion, repetitions and run order |
| Results | Raw artifact paths, per-round observations, aggregate units, timings, deltas and variability |
| Interpretation | What was observed, what remains uncertain, failures/skips, and platform/execution limits |

Extend provenance with dependencies, actual ODBC provider identity, and any CI
merge/run/job/attempt. Include the process reuse, predecessor workloads, and
within-worker order described above in the window.

Do not include credentials or private connection details in that report.
Preserve raw evidence and clean up only run-owned temporary resources.
Do not push artifacts, edit PR descriptions, or publish findings unless requested.

Verify cleanup actually completed; a timeout or stop request alone does not
prove it.
