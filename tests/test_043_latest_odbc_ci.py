import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
from types import SimpleNamespace

import pytest
import yaml


@pytest.fixture
def staging():
    path = Path(__file__).resolve().parents[1] / "eng" / "scripts" / "prepare_latest_odbc.py"
    spec = importlib.util.spec_from_file_location("latest_odbc_staging", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def issue_probe():
    path = Path(__file__).resolve().parents[1] / "eng" / "scripts" / "qualify_odbc_issues.py"
    spec = importlib.util.spec_from_file_location("odbc_issue_probe", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def sdk():
    path = Path(__file__).resolve().parents[1] / "eng" / "scripts" / "prepare_odbc_sdk.py"
    spec = importlib.util.spec_from_file_location("odbc_sdk_staging", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_sdk_package_hash_is_checked_before_extracting(sdk, monkeypatch, tmp_path):
    package = tmp_path / "package"
    package.write_bytes(b"corrupt")
    output = tmp_path / "private-build"
    with pytest.raises(ValueError, match="Official SDK package SHA256 mismatch"):
        sdk.prepare(output, package, system="darwin")
    assert not output.exists()


@pytest.mark.parametrize("valid_cache", [False, True])
def test_sdk_reuses_only_verified_header_bytes(sdk, monkeypatch, tmp_path, valid_cache):
    content = b"official synthetic SDK header"
    package = tmp_path / "package"
    with tarfile.open(package, "w:gz") as archive:
        member = tarfile.TarInfo("include/msodbcsql.h")
        member.size = len(content)
        archive.addfile(member, io.BytesIO(content))
    digest = hashlib.sha256(content).hexdigest()
    monkeypatch.setitem(
        sdk.SDK_PACKAGES,
        "darwin",
        ("unused", hashlib.sha256(package.read_bytes()).hexdigest(), digest),
    )
    output = tmp_path / "private-build"
    output.mkdir()
    header = output / "msodbcsql.h"
    header.write_bytes(content if valid_cache else b"stale header")
    if valid_cache:
        package.unlink()
    assert sdk.prepare(output, package, system="darwin").read_bytes() == content


@pytest.mark.parametrize("wrong_architecture", [False, True])
def test_windows_runtime_refresh_checks_all_dll_architectures(
    staging, tmp_path, wrong_architecture
):
    def pe(machine):
        blob = bytearray(80)
        blob[:2] = b"MZ"
        blob[0x3C:0x40] = (64).to_bytes(4, "little")
        blob[64:68] = b"PE\0\0"
        blob[68:70] = machine.to_bytes(2, "little")
        return blob

    for folder, machine in (("System", 0x14C), ("System64", 0x8664)):
        target = tmp_path / folder
        target.mkdir()
        (target / "msvcp140.dll").write_bytes(pe(machine))
        (target / "vcruntime140.dll").write_bytes(pe(machine))
    if wrong_architecture:
        (tmp_path / "System64" / "vcruntime140_threads.dll").write_bytes(pe(0x14C))
        with pytest.raises(ValueError, match="wrong architecture"):
            staging.windows_runtime_files(tmp_path, "x64")
    else:
        assert {file.parent.name for file in staging.windows_runtime_files(tmp_path, "x64")} == {
            "System64"
        }


@pytest.mark.parametrize(
    "returncode,stdout,timed_out,case,expected",
    [
        (-11, '{"event":"driver"}', False, "fetchall", "signal"),
        (0, '{"event":"driver"}', True, "fetchall", "timeout"),
        (0, '{"event":"driver"}', False, "fetchmany", "incomplete"),
        (1, '{"event":"validated"}', False, "fetchall", "error"),
        (0, '{"event":"validated"}', False, "fetchmany", "clean"),
        (0, '{"event":"driver"}', False, "openssl", "clean"),
        (0, '{"event":"driver"}', False, "active-exit", "incomplete"),
        (0, '{"event":"exiting-with-pool"}', False, "active-exit", "clean"),
    ],
)
def test_issue_probe_requires_completed_work_and_clean_process_exit(
    issue_probe, returncode, stdout, timed_out, case, expected
):
    assert issue_probe.classify(returncode, stdout, timed_out, case) == expected


@pytest.mark.parametrize("baseline", [False, True])
def test_issue_probe_stops_repeated_timeouts_and_retains_failure_evidence(
    issue_probe, monkeypatch, tmp_path, baseline
):
    calls = []

    def timeout(command, **kwargs):
        calls.append(command)
        raise subprocess.TimeoutExpired(
            command,
            kwargs["timeout"],
            output=b'{"event":"driver"}\napproved-test-target',
            stderr=b"Thread waiting in SQLFetchScroll",
        )

    monkeypatch.setenv("DB_CONNECTION_STRING", "approved-test-target")
    monkeypatch.setattr(issue_probe.subprocess, "run", timeout)
    args = SimpleNamespace(
        require_arm64=False,
        label="test",
        expected_version="18.07.0002",
        cases=["fetchall"],
        repetitions=25,
        timeout=1,
        openssl_major="",
        baseline=baseline,
        output=tmp_path / "evidence.json",
    )
    if baseline:
        issue_probe.run(args)
    else:
        with pytest.raises(SystemExit, match="Candidate fetchall probe failed: timeout"):
            issue_probe.run(args)
    assert len(calls) == 1
    report = json.loads(args.output.read_text(encoding="utf-8"))
    assert report["cases"]["fetchall"][0]["status"] == "timeout"
    assert report["cases"]["fetchall"][0]["stdout"] == '{"event":"driver"}\n***'
    assert report["cases"]["fetchall"][0]["stderr"] == "Thread waiting in SQLFetchScroll"
    assert report["cases"]["fetchall"][0]["elapsed_seconds"] >= 0
    assert calls[0][calls[0].index("--timeout") + 1] == "1"
    assert Path(calls[0][-1]).parent == args.output.parent
    assert report["complete"] is baseline


def test_issue_probe_child_imports_built_checkout_outside_repository(issue_probe, tmp_path):
    env = os.environ.copy()
    env.pop("DB_CONNECTION_STRING", None)
    result = subprocess.run(
        [
            sys.executable,
            "-I",
            issue_probe.__file__,
            "--child",
            "openssl",
            "--expected-version",
            "18.06.0002",
        ],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 1
    assert "KeyError: 'DB_CONNECTION_STRING'" in result.stderr, result.stderr


def test_download_rejects_corrupt_archive(staging, monkeypatch, tmp_path):
    monkeypatch.setattr(
        staging.urllib.request, "urlopen", lambda *args, **kwargs: io.BytesIO(b"bad")
    )
    with pytest.raises(ValueError, match="SHA256 mismatch"):
        staging.download("https://packages.microsoft.com/test", tmp_path / "archive", "0" * 64)
    assert not (tmp_path / "archive").exists()


def test_apply_rejects_missing_artifact_without_changing_version(staging, monkeypatch, tmp_path):
    monkeypatch.setattr(staging, "ROOT", tmp_path)
    with pytest.raises(ValueError, match="Missing prepared ODBC package"):
        staging.apply(tmp_path / "missing")
    assert not (tmp_path / "mssql_python_odbc").exists()


def test_apply_checks_receipt_before_touching_checkout(staging, monkeypatch, tmp_path):
    monkeypatch.setattr(staging, "ROOT", tmp_path / "checkout")
    provider = tmp_path / "artifact" / "mssql_python_odbc"
    (provider / "libs").mkdir(parents=True)
    (provider / "libs" / "payload").write_bytes(b"changed")
    (provider.parent / "receipt.json").write_text(
        json.dumps({"files": {"libs/payload": hashlib.sha256(b"original").hexdigest()}})
    )
    with pytest.raises(ValueError, match="artifact hash mismatch"):
        staging.apply(provider)
    assert not (tmp_path / "checkout").exists()


def test_receipt_file_names_are_portable_between_windows_and_unix(staging, tmp_path):
    provider = tmp_path / "mssql_python_odbc"
    target = provider / "libs" / "windows" / "x64"
    target.mkdir(parents=True)
    (target / "payload").write_bytes(b"driver bytes")
    assert staging.receipt_files(provider) == {
        "libs/windows/x64/payload": hashlib.sha256(b"driver bytes").hexdigest()
    }


@pytest.mark.parametrize("receipt_separator", ["/", "\\"])
def test_apply_preserves_other_platforms_and_support_libraries(
    staging, monkeypatch, tmp_path, receipt_separator
):
    checkout = tmp_path / "checkout"
    monkeypatch.setattr(staging, "ROOT", checkout)
    package = checkout / "mssql_python_odbc"
    target = package / "libs" / "linux" / "debian_ubuntu" / "x86_64" / "lib"
    target.mkdir(parents=True)
    (package / "__init__.py").write_text('__version__ = "18.6.2.2"\n')
    (target / "libmsodbcsql-18.6.so.2.1").write_bytes(b"old synthetic driver")
    (target / "libodbcinst.so.2").write_bytes(b"support library")
    windows = package / "libs" / "windows"
    windows.mkdir()
    (windows / "sentinel").write_bytes(b"untouched")
    provider = tmp_path / "artifact" / "mssql_python_odbc"
    incoming = provider / "libs" / "linux" / "debian_ubuntu" / "x86_64" / "lib"
    incoming.mkdir(parents=True)
    (incoming / "libmsodbcsql-18.7.so.2.1").write_bytes(b"new synthetic driver")
    (provider.parent / "receipt.json").write_text(
        json.dumps(
            {
                "files": {
                    relative.replace("/", receipt_separator): digest
                    for relative, digest in staging.receipt_files(provider).items()
                }
            }
        )
    )
    staging.apply(provider)
    assert not (target / "libmsodbcsql-18.6.so.2.1").exists()
    assert (target / "libmsodbcsql-18.7.so.2.1").read_bytes() == b"new synthetic driver"
    assert (target / "libodbcinst.so.2").read_bytes() == b"support library"
    assert (windows / "sentinel").read_bytes() == b"untouched"
    assert (package / "__init__.py").read_text() == '__version__ = "18.7.2.1"\n'


def test_driver_inputs_are_ready_before_every_pr_validation_build():
    root = Path(__file__).resolve().parents[1]
    pipeline = yaml.safe_load(
        (root / "eng" / "pipelines" / "pr-validation-pipeline.yml").read_text(encoding="utf-8")
    )
    selector = next(job for job in pipeline["jobs"] if job.get("job") == "SelectRsRuntime")
    assert set(selector["dependsOn"]) == {
        "LatestODBC_windows",
        "LatestODBC_linux",
        "LatestODBC_macos",
    }
    for job in (job for job in pipeline["jobs"] if "job" in job):
        steps = job["steps"]
        staging_index = next(
            index
            for index, step in enumerate(steps)
            if step.get("template") == "steps/apply-latest-odbc.yml"
        )
        assert staging_index <= 1, job["job"]
        for index, step in enumerate(steps):
            command = step.get("script", "") + step.get("bash", "")
            if "build.sh" in command or "build.bat" in command:
                assert staging_index < index, job["job"]
