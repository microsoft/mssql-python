"""Offline regression tests for private, hash-verified SDK preparation."""

import hashlib
import importlib.util
import io
from pathlib import Path
import shutil
import subprocess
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


@pytest.mark.parametrize("existing_macros", [False, True])
def test_wrapper_uses_verified_header_despite_normal_include_path(tmp_path, existing_macros):
    wrapper = (
        Path(__file__).resolve().parents[1] / "mssql_python" / "pybind" / "sql_server_odbc.hpp"
    )
    if not wrapper.is_file():
        pytest.skip("Native source headers are not included in isolated wheel-test fixtures")
    compiler = shutil.which("clang++") or shutil.which("g++")
    if not compiler:
        pytest.skip("This source-build regression requires Clang or GCC")

    installed = tmp_path / "installed"
    verified = tmp_path / "verified SDK"
    installed.mkdir()
    verified.mkdir()
    for name in ("sql.h", "sqlext.h"):
        (installed / name).write_text("", encoding="utf-8")
    (installed / "msodbcsql.h").write_text(
        '#error "Unverified installed header was selected"\n', encoding="utf-8"
    )
    header = verified / "msodbcsql.h"
    header.write_text(
        "static int vendor_function(int unused) { return 18; }\n"
        "#define VERIFIED_SDK_SELECTED 1\n"
        "#define SUCCEED 1\n#define FAIL 0\n"
        "#define SUCCEED_ABORT 2\n#define SUCCEED_ASYNC 3\n",
        encoding="utf-8",
    )
    macros = ("SUCCEED", "FAIL", "SUCCEED_ABORT", "SUCCEED_ASYNC")
    before = ""
    after = ""
    for index, name in enumerate(macros, start=10):
        if existing_macros:
            before += f"#define {name} {index}\n"
            after += f'static_assert({name} == {index}, "Original macro must be restored");\n'
        else:
            after += f'#ifdef {name}\n#error "SDK macro leaked"\n#endif\n'
            after += f"int {name} = {index};\n"
    source = tmp_path / "probe.cpp"
    source.write_text(
        before
        + f'#include "{wrapper.as_posix()}"\n'
        + 'static_assert(VERIFIED_SDK_SELECTED == 1, "Expected verified SDK");\n'
        + after,
        encoding="utf-8",
    )
    result = subprocess.run(
        [
            compiler,
            "-fsyntax-only",
            "-Werror",
            "-Wunused-parameter",
            "-I",
            str(installed),
            "-isystem",
            str(verified),
            f'-DMSSQL_PYTHON_ODBC_SDK_HEADER="{header.as_posix()}"',
            str(source),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
