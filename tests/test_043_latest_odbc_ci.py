import hashlib
import importlib.util
import io
import json
from pathlib import Path

import pytest
import yaml


@pytest.fixture
def staging():
    path = Path(__file__).resolve().parents[1] / "eng" / "scripts" / "prepare_latest_odbc.py"
    spec = importlib.util.spec_from_file_location("latest_odbc_staging", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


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
