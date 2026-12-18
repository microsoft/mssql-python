"""Read-only, subprocess-isolated probes for issues 668, 679, 685, and 826."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import ctypes
import faulthandler
import hashlib
import itertools
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import threading
import time

CASES = ("openssl", "fetchall", "fetchmany", "shutdown", "active-exit")


def loaded_openssl():
    if sys.platform != "darwin":
        return []
    dyld = ctypes.CDLL(None)
    dyld._dyld_image_count.restype = ctypes.c_uint32
    dyld._dyld_get_image_name.argtypes = [ctypes.c_uint32]
    dyld._dyld_get_image_name.restype = ctypes.c_char_p
    return [
        name
        for index in range(dyld._dyld_image_count())
        if (raw := dyld._dyld_get_image_name(index))
        and ("libssl" in (name := os.fsdecode(raw)) or "libcrypto" in name)
    ]


def child(case, expected_version, openssl_major):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    import mssql_python
    from mssql_python import SQL_DRIVER_VER

    connection_string = os.environ["DB_CONNECTION_STRING"]
    with mssql_python.connect(connection_string, encrypt="yes", autocommit=True) as connection:
        version = connection.getinfo(SQL_DRIVER_VER)
        if version != expected_version:
            raise AssertionError(f"Unexpected SQL_DRIVER_VER: {version}")
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT encrypt_option FROM sys.dm_exec_connections WHERE session_id=@@SPID"
            )
            if cursor.fetchone()[0].upper() != "TRUE":
                raise AssertionError("Server reports an unencrypted connection")
    ssl_paths = loaded_openssl()
    if openssl_major and not any(f"libssl.{openssl_major}.dylib" in p for p in ssl_paths):
        raise AssertionError(f"OpenSSL {openssl_major} was not loaded: {ssl_paths}")
    provider = mssql_python.get_native_provider_info()
    if provider["id"] != "msodbcsql18":
        raise AssertionError(f"Unexpected provider: {provider['id']}")
    print(
        json.dumps(
            {
                "event": "driver",
                "version": version,
                "provider": provider,
                "driver_sha256": hashlib.sha256(
                    Path(provider["driver_path"]).read_bytes()
                ).hexdigest(),
                "openssl": ssl_paths,
                "machine": platform.machine(),
                "python": platform.python_version(),
            }
        ),
        flush=True,
    )
    if case == "openssl":
        return
    workers = 2 if case == "fetchall" else (8 if case == "fetchmany" else 4)
    barrier = threading.Barrier(workers, timeout=30)
    ready = [threading.Event() for _ in range(workers)]
    stopping = threading.Event()

    def worker(index):
        with (
            mssql_python.connect(
                connection_string,
                encrypt="yes",
                enable_pooling=case in {"shutdown", "active-exit"},
                autocommit=case in {"shutdown", "active-exit"},
            ) as connection,
            connection.cursor() as cursor,
        ):
            if case in {"shutdown", "active-exit"}:
                cursor.execute("SET TRANSACTION ISOLATION LEVEL SNAPSHOT")
                connection.autocommit = False
                level = cursor.execute(
                    "SELECT transaction_isolation_level FROM sys.dm_exec_sessions "
                    "WHERE session_id=@@SPID"
                ).fetchone()[0]
                if level != 5:
                    raise AssertionError(f"Expected SNAPSHOT isolation, got {level}")
            barrier.wait()
            lob = case == "fetchall"
            size, count = (50000, 200) if lob else (4000, 4096)
            if case in {"shutdown", "active-exit"}:
                count = 512
            sql_type = "nvarchar(max)" if lob else "nvarchar(4000)"
            query = (
                f"SELECT TOP ({count}) REPLICATE(CAST('A' AS {sql_type}), {size}) "
                "FROM sys.all_objects a CROSS JOIN sys.all_objects b"
            )
            iterations = (
                itertools.count()
                if case == "active-exit"
                else range(2 if case == "shutdown" else 5)
            )
            for iteration in iterations:
                if stopping.is_set():
                    break
                cursor.execute(query)
                seen = 0
                while True:
                    rows = cursor.fetchall() if lob else cursor.fetchmany(64)
                    if not rows:
                        break
                    for row in rows:
                        if row[0] != "A" * size:
                            raise AssertionError(
                                f"Corrupt data: worker={index}, iteration={iteration}, row={seen}"
                            )
                        seen += 1
                    if case == "active-exit":
                        ready[index].set()
                if seen != count:
                    raise AssertionError(f"Wrong row count: {seen}, expected {count}")

    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = [executor.submit(worker, index) for index in range(workers)]
        if case == "active-exit":
            try:
                for event in ready:
                    if not event.wait(60):
                        raise AssertionError("Workers did not complete their first encrypted read")
                for future in futures:
                    if future.done():
                        future.result()
                if all(future.done() for future in futures):
                    raise AssertionError("All workers finished before the active-exit probe")
                print(json.dumps({"event": "exiting-with-pool"}), flush=True)
                # Unlike os._exit(), libc exit runs the driver's static destructors.
                libc = ctypes.CDLL(None)
                libc.exit.argtypes = [ctypes.c_int]
                libc.exit(0)
                raise AssertionError("libc exit unexpectedly returned")
            finally:
                stopping.set()
        for future in futures:
            future.result()
    print(json.dumps({"event": "validated", "case": case}), flush=True)


def classify(returncode, stdout, timed_out=False, case=None):
    if timed_out:
        return "timeout"
    if returncode:
        return "signal" if returncode < 0 or returncode in (134, 139) else "error"
    events = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
    expected_event = (
        "driver"
        if case == "openssl"
        else "exiting-with-pool" if case == "active-exit" else "validated"
    )
    return "clean" if any(item.get("event") == expected_event for item in events) else "incomplete"


def run(args):
    if args.require_arm64 and (sys.platform != "darwin" or platform.machine() != "arm64"):
        raise RuntimeError("Issue qualification requires a native macOS ARM64 Python")
    if not os.environ.get("DB_CONNECTION_STRING"):
        raise RuntimeError("DB_CONNECTION_STRING must identify an approved read-only test target")
    report = {
        "label": args.label,
        "version": args.expected_version,
        "machine": platform.machine(),
        "python": platform.python_version(),
        "revision": os.getenv("GITHUB_SHA"),
        "timeout_seconds": args.timeout,
        "repetitions": args.repetitions,
        "cases": {},
        "complete": False,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    for case in args.cases:
        records = []
        report["cases"][case] = records
        repetitions = 1 if case == "openssl" else args.repetitions
        for repetition in range(repetitions):
            command = [
                sys.executable,
                "-X",
                "faulthandler",
                str(Path(__file__).resolve()),
                "--child",
                case,
                "--expected-version",
                args.expected_version,
                "--openssl-major",
                args.openssl_major or "",
                "--timeout",
                str(args.timeout),
                "--output",
                str(args.output.parent / f"{args.label}-{case}-{repetition + 1}.sample.txt"),
            ]
            started = time.monotonic()
            try:
                result = subprocess.run(
                    command, capture_output=True, text=True, timeout=args.timeout
                )
                code, stdout, stderr = result.returncode, result.stdout, result.stderr
                status = classify(code, stdout, case=case)
            except subprocess.TimeoutExpired as error:
                code, status = None, "timeout"
                stdout, stderr = (
                    (
                        value.decode("utf-8", errors="replace")
                        if isinstance(value, bytes)
                        else value or ""
                    )
                    for value in (error.stdout, error.stderr)
                )
            for name in ("DB_CONNECTION_STRING", "DB_PASSWORD"):
                secret = os.environ.get(name)
                if secret:
                    stdout, stderr = stdout.replace(secret, "***"), stderr.replace(secret, "***")
            records.append(
                {
                    "attempt": repetition + 1,
                    "status": status,
                    "exit": code,
                    "elapsed_seconds": time.monotonic() - started,
                    "stdout": stdout,
                    "stderr": stderr,
                }
            )
            args.output.write_text(json.dumps(report, indent=2), encoding="utf-8")
            print(f"{args.label}: {case} {repetition + 1}/{repetitions}: {status}", flush=True)
            if status != "clean" and not args.baseline:
                raise SystemExit(f"Candidate {case} probe failed: {status}; see {args.output}")
            if status == "timeout":
                break
    report["complete"] = True
    args.output.write_text(json.dumps(report, indent=2), encoding="utf-8")
    failures = sum(row["status"] != "clean" for rows in report["cases"].values() for row in rows)
    if failures and not args.baseline:
        raise SystemExit(f"{failures} candidate probes failed; see {args.output}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--child", choices=CASES)
    parser.add_argument("--expected-version", required=True)
    parser.add_argument("--openssl-major", choices=("", "3", "4"), default="")
    parser.add_argument("--label", default="candidate")
    parser.add_argument("--cases", nargs="+", choices=CASES, default=list(CASES))
    parser.add_argument("--repetitions", type=int, default=20)
    parser.add_argument("--timeout", type=int, default=120)
    parser.add_argument("--require-arm64", action="store_true")
    parser.add_argument("--baseline", action="store_true")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.child:
        faulthandler.dump_traceback_later(max(1, args.timeout * 0.8))
        if sys.platform == "darwin" and args.child == "active-exit" and args.output:
            sampler = threading.Timer(
                max(1, args.timeout * 0.6),
                subprocess.run,
                args=(["/usr/bin/sample", str(os.getpid()), "3", "1", "-file", str(args.output)],),
                kwargs={"check": True, "timeout": 15},
            )
            sampler.daemon = True
            sampler.start()
        child(args.child, args.expected_version, args.openssl_major)
    else:
        if args.output is None or args.repetitions < 1 or args.timeout < 1:
            parser.error("--output and positive repetitions/timeout are required")
        run(args)
