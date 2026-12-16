"""Offline regression tests for private, hash-verified SDK preparation."""

import hashlib
import importlib.util
import io
from pathlib import Path
import tarfile

import pytest


@pytest.fixture
def sdk():
    path = Path(__file__).resolve().parents[1] / "eng" / "scripts" / "prepare_odbc_sdk.py"
    spec = importlib.util.spec_from_file_location("prepare_odbc_sdk", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _archive(entries):
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        for name, content in entries:
            entry = tarfile.TarInfo(name)
            entry.size = len(content)
            archive.addfile(entry, io.BytesIO(content))
    return buffer.getvalue()


@pytest.mark.parametrize("corrupt", ["package", "header", None])
def test_prepare_verifies_package_and_header_before_writing(sdk, tmp_path, monkeypatch, corrupt):
    header = b"synthetic SDK header"
    package = _archive([("sdk/include/msodbcsql.h", header)])
    package_path = tmp_path / "sdk.tar.gz"
    package_path.write_bytes(package)
    package_hash = hashlib.sha256(package).hexdigest()
    header_hash = hashlib.sha256(header).hexdigest()
    monkeypatch.setitem(
        sdk.SDK_PACKAGES,
        "darwin",
        (
            "https://example.invalid/sdk",
            "0" * 64 if corrupt == "package" else package_hash,
            "0" * 64 if corrupt == "header" else header_hash,
        ),
    )
    output = tmp_path / "private-build" / "odbc-sdk"
    if corrupt:
        with pytest.raises(ValueError, match="SHA256 mismatch"):
            sdk.prepare(output, package_path, "darwin")
        assert not output.exists()
    else:
        target = sdk.prepare(output, package_path, "darwin")
        assert target.read_bytes() == header
        # A verified cached header must work even when the package is unavailable.
        package_path.unlink()
        assert sdk.prepare(output, package_path, "darwin") == target
        target.write_bytes(b"corrupt cache")
        package_path.write_bytes(package)
        assert sdk.prepare(output, package_path, "darwin").read_bytes() == header


@pytest.mark.parametrize(
    "names",
    [[], ["one/msodbcsql.h", "two/msodbcsql.h"]],
)
def test_archive_rejects_missing_or_ambiguous_header(sdk, names):
    with pytest.raises(ValueError, match="exactly one regular SDK header"):
        sdk.archive_header(_archive([(name, b"synthetic header") for name in names]))


def test_archive_rejects_header_symlink(sdk):
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as archive:
        entry = tarfile.TarInfo("sdk/msodbcsql.h")
        entry.type = tarfile.SYMTYPE
        entry.linkname = "/outside/header"
        archive.addfile(entry)
    with pytest.raises(ValueError, match="exactly one regular SDK header"):
        sdk.archive_header(buffer.getvalue())
