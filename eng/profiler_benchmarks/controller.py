"""Build and measure base/candidate in isolated directories on the same CI agent."""

import argparse
import contextlib
import faulthandler
import importlib.util
import io
import json
import os
from pathlib import Path, PurePosixPath
import platform
import re
import signal
import statistics
import subprocess
import sys
import tarfile
import tempfile
import time

from .report import LEGS, NO_NATIVE_PHASES, validate_phases
from . import workloads

ROOT = Path(__file__).resolve().parents[2]
SHA = re.compile(r"[0-9a-f]{40}")
# Twelve six-minute passes plus a 15-minute base build and preflight need 88
# minutes. Local runs build both revisions and receive another 15 minutes.
BENCHMARK_TIMEOUT = 90 * 60
LOCAL_BENCHMARK_TIMEOUT = 105 * 60
WORKER_TIMEOUT = 6 * 60
WINDOWS = os.name == "nt"


def git(*args):
    return subprocess.check_output(["git", "-C", str(ROOT), *args], text=True).strip()


def resolve_revisions(base, candidate):
    candidate = git("rev-parse", "--verify", "--end-of-options", f"{candidate}^{{commit}}")
    # ADO validates refs/pull/N/merge. Its first parent is the exact target snapshot,
    # not whichever main build happened to finish most recently.
    base = git(
        "rev-parse", "--verify", "--end-of-options", f"{base or candidate + '^1'}^{{commit}}"
    )
    return base, candidate


def checkout(revision, path):
    with tempfile.TemporaryFile() as archive:
        subprocess.run(["git", "-C", str(ROOT), "archive", revision], stdout=archive, check=True)
        archive.seek(0)
        with tarfile.open(fileobj=archive) as tar:
            if sys.version_info >= (3, 12):
                tar.extractall(path, filter="data")
                return
            members = tar.getmembers()
            for member in members:
                member_path = PurePosixPath(member.name)
                if (
                    not member.name
                    or member_path.is_absolute()
                    or ".." in member_path.parts
                    or "\\" in member.name
                    or re.match(r"^[A-Za-z]:", member.name)
                    or not (member.isfile() or member.isdir())
                ):
                    raise ValueError("Unsafe git archive member")
            tar.extractall(path, members=members)


def terminate_process_tree(process):
    if WINDOWS:
        result = subprocess.run(
            ["taskkill", "/PID", str(process.pid), "/T", "/F"],
            capture_output=True,
            text=True,
        )
        if result.returncode:
            if process.poll() is not None:
                return
            process.kill()
            process.wait()
            raise RuntimeError(f"Failed to terminate build process tree: {result.stdout.strip()}")
        process.wait(timeout=5)
        return

    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    process.wait(timeout=5)


def build(path, log, timeout=900):
    env = dict(os.environ, ENABLE_PROFILING="1")
    # build scripts find Python via PATH; keep the controller's interpreter.
    env["PATH"] = str(Path(sys.executable).parent) + os.pathsep + env["PATH"]
    command = ["cmd", "/c", "build.bat"] if os.name == "nt" else ["bash", "build.sh"]
    with log.open("w", encoding="utf-8") as output:
        process = subprocess.Popen(
            command,
            cwd=path / "mssql_python/pybind",
            env=env,
            stdout=output,
            stderr=subprocess.STDOUT,
            start_new_session=not WINDOWS,
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if WINDOWS else 0,
        )
        try:
            returncode = process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            terminate_process_tree(process)
            raise
        if returncode:
            raise subprocess.CalledProcessError(returncode, command)


def check_build(source_root, profiling):
    sys.path.insert(0, str(source_root))
    import mssql_python
    import mssql_python_odbc
    from mssql_python import ddbc_bindings, perf_timer

    for module in (mssql_python, ddbc_bindings, mssql_python_odbc):
        if not Path(module.__file__).resolve().is_relative_to(source_root.resolve()):
            raise RuntimeError("Imported driver outside the selected checkout")
    if hasattr(ddbc_bindings, "profiling") != profiling:
        raise RuntimeError("Native profiling build configuration mismatch")
    if perf_timer.is_enabled() or (profiling and ddbc_bindings.profiling.is_enabled()):
        raise RuntimeError("Profiling must default to recording OFF")


def load_suite():
    # Load only the common profiler package by path. Keep the revision checkout
    # first on sys.path so lazy provider imports cannot select candidate binaries.
    spec = importlib.util.spec_from_file_location(
        "profiler",
        ROOT / "profiler/__init__.py",
        submodule_search_locations=[str(ROOT / "profiler")],
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules["profiler"] = module
    spec.loader.exec_module(module)
    import profiler.core as core

    return core, workloads


def measure_scenario(profiler, name):
    repetitions = workloads.MEASUREMENT_REPEATS.get(name, 1)
    warmups = int(name in workloads.MEASUREMENT_REPEATS)
    results = []
    identity = None
    for index in range(warmups + repetitions):
        with contextlib.redirect_stdout(io.StringIO()):
            result = profiler.run(name)[0]
        if result["cpp"] is None or result["py"] is None:
            raise RuntimeError(f"Scenario {name} was skipped")
        if not result["cpp"] and name not in NO_NATIVE_PHASES:
            raise RuntimeError(f"Scenario {name} has no native samples")
        for layer in ("cpp", "py"):
            validate_phases(name, layer, result[layer])
        work = result.get("detail", "Connection: 1").split(" (")[0]
        if identity is not None and work != identity:
            raise RuntimeError(f"Workload changed within scenario {name}")
        identity = work
        if index >= warmups:
            results.append(result)

    times = [result["wall_ms"] for result in results]
    output = dict(
        wall_ms=statistics.mean(times),
        wall_samples_ms=times,
        repetitions=repetitions,
        warmups=warmups,
        work=identity,
    )
    for layer in ("cpp", "py"):
        stats = {}
        for result in results:
            for label, counter in result[layer].items():
                if label not in stats:
                    stats[label] = dict(counter)
                else:
                    total = stats[label]
                    total["calls"] += counter["calls"]
                    total["total_us"] += counter["total_us"]
                    total["min_us"] = min(total["min_us"], counter["min_us"])
                    total["max_us"] = max(total["max_us"], counter["max_us"])
        output[layer] = stats
    return output


def worker(args):
    # Import the chosen driver FIRST, then the SAME workload/controller for both
    # revisions. Never mix two native extensions into one interpreter.
    check_build(args.source_root, profiling=True)
    core, workloads = load_suite()

    cases = workloads.registry()
    chosen = args.scenarios or list(cases)
    if set(chosen) - set(cases):
        raise ValueError("Unknown benchmark scenario")
    core.SCENARIOS = cases
    # The runner owns enable/disable/cleanup, just as in the documented CLI.
    with core.Profiler() as profiler:
        output = {}
        for name in chosen:
            print(f"Starting scenario: {name}", flush=True)
            args.output.write_text(
                json.dumps(dict(status="running", active_scenario=name, scenarios=output)),
                encoding="utf-8",
            )
            output[name] = measure_scenario(profiler, name)
            args.output.write_text(
                json.dumps(
                    dict(status="running", active_scenario=None, scenarios=output), allow_nan=False
                ),
                encoding="utf-8",
            )
            print(f"Completed scenario: {name} ({output[name]['wall_ms']:.3f} ms)", flush=True)
        print("Collecting server metadata", flush=True)
        profiler._ensure_connection()
        with profiler._conn.cursor() as cursor:
            cursor.execute("SELECT CAST(SERVERPROPERTY('ProductVersion') AS VARCHAR(80))")
            sql_version = cursor.fetchone()[0]
        environment = dict(
            os=platform.system(),
            architecture=platform.machine().lower(),
            python=platform.python_version(),
            sql_version=sql_version,
        )
        args.output.write_text(
            json.dumps(dict(environment=environment, scenarios=output), allow_nan=False),
            encoding="utf-8",
        )


def measure(path, output, scenarios, timeout=WORKER_TIMEOUT):
    command = [
        sys.executable,
        "-u",
        "-m",
        "eng.profiler_benchmarks.controller",
        "--worker",
        "--source-root",
        str(path),
        "--output",
        str(output),
    ]
    if scenarios:
        command += ["--scenarios", *scenarios]
    output.unlink(missing_ok=True)
    with output.with_suffix(".log").open("w", encoding="utf-8") as log:
        subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, timeout=timeout, check=True)
    return json.loads(output.read_text(encoding="utf-8"))


def remaining(deadline, limit):
    seconds = deadline - time.monotonic()
    if seconds <= 0:
        raise TimeoutError("Profiler benchmarks exhausted their overall build/measurement budget")
    return min(seconds, limit)


def run(args):
    base, candidate = resolve_revisions(args.base, args.candidate)
    args.output.mkdir(parents=True, exist_ok=True)
    report_path = args.output / "report.json"
    report_path.unlink(missing_ok=True)
    head = os.environ.get("SYSTEM_PULLREQUEST_SOURCECOMMITID", candidate)
    if not SHA.fullmatch(head):
        head = candidate
    report = dict(
        schema_version=1,
        status="incomplete",
        leg=args.leg,
        base_commit=base,
        source_commit=candidate,
        head_commit=head,
        build_id=int(os.environ.get("BUILD_BUILDID", "0")),
        samples=args.samples,
        warmups=args.warmups,
        pairs=[],
    )
    report_path.write_text(json.dumps(report), encoding="utf-8")
    timeout = BENCHMARK_TIMEOUT if args.reuse_candidate else LOCAL_BENCHMARK_TIMEOUT
    deadline = time.monotonic() + timeout
    # CI reuses the profiling build already exercised by pytest. The base always
    # has its own checkout and process. Local runs can build both sides instead.
    with tempfile.TemporaryDirectory(prefix="profiler-ci-") as directory:
        paths = {side: Path(directory) / side for side in ("base", "candidate")}
        for side, revision in (("base", base), ("candidate", candidate)):
            if side == "candidate" and args.reuse_candidate:
                if candidate != git("rev-parse", "HEAD"):
                    raise ValueError("--reuse-candidate requires candidate to be checkout HEAD")
                paths[side] = ROOT
                subprocess.run(
                    [
                        sys.executable,
                        "-m",
                        "eng.profiler_benchmarks.controller",
                        "--check-build",
                        "on",
                    ],
                    check=True,
                    timeout=remaining(deadline, 60),
                )
                continue
            checkout(revision, paths[side])
            print(f"Building profiling {side}: {revision}", flush=True)
            build(paths[side], args.output / f"build-{side}.log", remaining(deadline, 900))
        for sample in range(args.warmups + args.samples):
            pair = {}
            order = ("base", "candidate") if sample % 2 == 0 else ("candidate", "base")
            for side in order:
                print(f"Measuring pair {sample + 1}: {side}", flush=True)
                pair[side] = measure(
                    paths[side],
                    args.output / f"{side}-{sample}.json",
                    args.scenarios,
                    remaining(deadline, WORKER_TIMEOUT),
                )
            if pair["base"]["environment"] != pair["candidate"]["environment"]:
                raise RuntimeError("Base and candidate environments differ")
            if sample >= args.warmups:
                report["pairs"].append(pair)
                report_path.write_text(json.dumps(report, allow_nan=False), encoding="utf-8")
    if args.scenarios is None:
        report["status"] = "complete"
    report_path.write_text(json.dumps(report, allow_nan=False), encoding="utf-8")
    print(f"Paired profiler report: {report_path}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", help="Exact base revision; defaults to candidate first parent")
    parser.add_argument("--candidate", default="HEAD")
    parser.add_argument("--leg", choices=LEGS)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--samples", type=int, default=5)
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--scenarios", nargs="+", help="Local subset; CI runs the full registry")
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--source-root", type=Path, help=argparse.SUPPRESS)
    parser.add_argument(
        "--reuse-candidate",
        action="store_true",
        help="Reuse checkout HEAD's profiling build after pytest",
    )
    parser.add_argument(
        "--check-build",
        choices=("on", "off"),
        help="Verify native compile configuration and recording OFF, then exit",
    )
    args = parser.parse_args()
    if args.check_build:
        check_build(ROOT, profiling=args.check_build == "on")
    elif args.worker:
        if args.source_root is None or args.output is None:
            parser.error("--worker requires --source-root and --output")
        # Dumps contain stack locations, not locals or connection strings. The
        # parent still kills/reaps the worker at its deadline if it cannot finish.
        faulthandler.enable()
        faulthandler.dump_traceback_later(60, repeat=True)
        try:
            worker(args)
        finally:
            faulthandler.cancel_dump_traceback_later()
    else:
        if (
            not args.output
            or not args.leg
            or not 3 <= args.samples <= 15
            or not 1 <= args.warmups <= 3
        ):
            parser.error("Choose a leg, 3-15 measured pairs and 1-3 warmup pairs")
        run(args)


if __name__ == "__main__":
    main()
