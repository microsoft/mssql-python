"""Arch-slice tests for eng.conda_tools macho (the macOS twin of test_030).

The osx-arm64 conda package is CROSS-built on an Intel agent where the arm64 slice cannot
run, so the build-time runtime import is skipped and the package's arch is otherwise trusted
from the universal2 wheel tag. This asserts the static Mach-O check catches a mislabeled/thin
(x86_64-only) binding inside an osx-arm64 package -- the exact gap for the osx legs -- while
accepting the real wheel layout with separate thin arm64 and x86_64 driver directories.
"""

import io
import json
import os
import shlex
import shutil
import struct
import subprocess
import sys
import sysconfig
import tarfile
import zipfile
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parent.parent
_TOOLS_DIR = _ROOT / "eng" / "conda_tools"

if not _TOOLS_DIR.is_dir():
    pytest.skip(
        f"Conda tooling source not present ({_TOOLS_DIR}); skipping source-only audit tests",
        allow_module_level=True,
    )

from eng.conda_tools import audit
from eng.conda_tools.formats import macho

_X86_64 = 0x01000007
_ARM64 = 0x0100000C


def _fake_macho_thin(cputype: int) -> bytes:
    """A minimal 64-bit little-endian Mach-O with one complete LC_UUID command."""
    header = struct.pack("<IIIIIIII", 0xFEEDFACF, cputype, 0, 2, 1, 24, 0, 0)
    load_command = struct.pack("<II", 0x1B, 24) + b"\x00" * 16
    return header + load_command


def _fake_macho_fat(cputypes) -> bytes:
    """A minimal valid universal binary with a thin Mach-O body for every declared slice."""
    slices = [_fake_macho_thin(cputype) for cputype in cputypes]
    table_size = 8 + 20 * len(slices)
    entries = bytearray()
    bodies = bytearray()
    offset = table_size
    for cputype, body in zip(cputypes, slices):
        # fat_arch: cputype, cpusubtype, offset, size, align (all big-endian, 20 bytes).
        entries += struct.pack(">IIIII", cputype, 0, offset, len(body), 0)
        bodies += body
        offset += len(body)
    return struct.pack(">II", 0xCAFEBABE, len(slices)) + bytes(entries) + bytes(bodies)


def test_macho_arches_thin():
    assert macho.macho_arches(_fake_macho_thin(_ARM64)) == {"arm64"}
    assert macho.macho_arches(_fake_macho_thin(_X86_64)) == {"x86_64"}


def test_macho_arches_fat_universal2():
    assert macho.macho_arches(_fake_macho_fat([_X86_64, _ARM64])) == {"x86_64", "arm64"}


def test_macho_arches_rejects_non_macho():
    assert macho.macho_arches(b"not a mach-o binary at all") is None
    assert macho.macho_arches(b"\xcf\xfa") is None  # too short


def test_macho_arches_rejects_header_only_thin_binary():
    header_only = struct.pack("<IIIIIIII", 0xFEEDFACF, _ARM64, 0, 2, 1, 24, 0, 0)
    assert macho.macho_arches(header_only) is None


def test_macho_arches_rejects_truncated_fat_table():
    # Claims two slices but contains only one cputype word from the first table entry.
    truncated = struct.pack(">III", 0xCAFEBABE, 2, _ARM64)
    assert macho.macho_arches(truncated) is None


def test_macho_arches_rejects_invalid_fat_slice_range():
    # Complete table, but its slice points beyond the end of the file.
    invalid_range = struct.pack(">IIIIIII", 0xCAFEBABE, 1, _ARM64, 0, 28, 64, 0)
    assert macho.macho_arches(invalid_range) is None


def test_macho_arches_rejects_slice_that_disagrees_with_table():
    data = bytearray(_fake_macho_fat([_ARM64]))
    data[8:12] = struct.pack(">I", _X86_64)
    assert macho.macho_arches(bytes(data)) is None


def _zstd_available():
    try:
        from compression import zstd  # noqa: F401  # py3.14+

        return True
    except Exception:
        try:
            import zstandard  # noqa: F401

            return True
        except Exception:
            return False


def _zstd_compress(raw: bytes) -> bytes:
    try:
        from compression import zstd  # py3.14+

        return zstd.compress(raw)
    except Exception:
        import zstandard

        return zstandard.ZstdCompressor().compress(raw)


def _make_conda(tmp_path, subdir, payload, depends=("python_abi 3.12.* *_cp312",)):
    """Build a minimal .conda (info-*.tar.zst + pkg-*.tar.zst) with the given payload files."""
    name = "mssql-python-1.13.0-py312_0"
    payload = dict(payload)
    root = "lib/python3.12/site-packages/"
    prefix = root + "mssql_python-1.13.0.dist-info/"
    payload[prefix + "METADATA"] = b"Name: mssql-python\nVersion: 1.13.0\n"
    payload[prefix + "RECORD"] = "".join(
        f"{member.removeprefix(root)},,\n" for member in [*payload, prefix + "RECORD"]
    ).encode()

    pkg_buf = io.BytesIO()
    with tarfile.open(fileobj=pkg_buf, mode="w") as tf:
        for arc, data in payload.items():
            ti = tarfile.TarInfo(arc)
            ti.size = len(data)
            tf.addfile(ti, io.BytesIO(data))

    index = {"name": "mssql-python", "version": "1.13.0", "build": "py312_0", "subdir": subdir}
    index["depends"] = depends
    idx = json.dumps(index).encode()
    info_buf = io.BytesIO()
    with tarfile.open(fileobj=info_buf, mode="w") as tf:
        ti = tarfile.TarInfo("info/index.json")
        ti.size = len(idx)
        tf.addfile(ti, io.BytesIO(idx))

    conda_path = tmp_path / f"{name}.conda"
    with zipfile.ZipFile(conda_path, "w") as zf:
        zf.writestr(f"pkg-{name}.tar.zst", _zstd_compress(pkg_buf.getvalue()))
        zf.writestr(f"info-{name}.tar.zst", _zstd_compress(info_buf.getvalue()))
    return str(conda_path)


@pytest.mark.skipif(not _zstd_available(), reason="no zstandard backend available")
def test_malformed_dependencies_are_reported(tmp_path):
    errors = audit.audit_package(
        _make_conda(tmp_path, "osx-arm64", {}, depends=None), "macho"
    ).violations
    assert any("malformed" in error and "depends" in error for error in errors)


_BINDING = "lib/python3.12/site-packages/mssql_python/ddbc_bindings.cp312-darwin.so"
_CORE = "lib/python3.12/site-packages/mssql_py_core/mssql_py_core.cpython-312-darwin.so"
_CORE_INIT = "lib/python3.12/site-packages/mssql_py_core/__init__.py"
_DRIVER_ROOT = "lib/python3.12/site-packages/mssql_python_odbc/libs/macos"
_DRIVER_LIBRARIES = (
    "libltdl.7.dylib",
    "libmsodbcsql.18.dylib",
    "libodbc.2.dylib",
    "libodbcinst.2.dylib",
)


def _realistic_payload(binding, arm64=None, x86_64=None):
    """Mirror the wheel's two architecture-specific four-library driver directories."""
    arm64 = arm64 or _fake_macho_thin(_ARM64)
    x86_64 = x86_64 or _fake_macho_thin(_X86_64)
    payload = {
        _BINDING: binding,
        _CORE: _fake_macho_fat([_X86_64, _ARM64]),
        _CORE_INIT: b"from .mssql_py_core import *\n",
    }
    for library in _DRIVER_LIBRARIES:
        payload[f"{_DRIVER_ROOT}/arm64/lib/{library}"] = arm64
        payload[f"{_DRIVER_ROOT}/x86_64/lib/{library}"] = x86_64
    return payload


@pytest.mark.parametrize(
    ("target", "subdir"),
    [("linux-64", ""), ("linux-aarch64", ""), ("", "linux-aarch64")],
)
def test_unix_recipe_rejects_failed_linux_python_before_wheel_extraction(tmp_path, target, subdir):
    bash = shutil.which("bash")
    if not bash:
        pytest.skip("Direct Unix recipe execution requires bash")
    wheels = tmp_path / "wheels"
    wheels.mkdir()
    arch = "aarch64" if "aarch64" in (target or subdir) else "x86_64"
    (wheels / f"mssql_python-1.18.0-cp312-cp312-manylinux_2_28_{arch}.whl").touch()
    site_packages = tmp_path / "site-packages"
    result = subprocess.run(
        [bash, (_ROOT / "conda/mssql-python/build.sh").as_posix()],
        env=dict(
            os.environ,
            PYTHON=(tmp_path / "nonexecutable-python").as_posix(),
            PKG_NAME="mssql-python",
            PKG_VERSION="1.18.0",
            CONDA_PY="312",
            WHEELS_DIR=wheels.as_posix(),
            SP_DIR=site_packages.as_posix(),
            MSSQL_ODBC_VERSION="18.6.2.2",
            MSSQL_RS_VERSION="",
            target_platform=target,
            CONDA_SUBDIR=subdir,
        ),
        capture_output=True,
        text=True,
        timeout=15,
    )
    output = result.stdout + result.stderr
    assert result.returncode != 0
    assert f"cannot execute for '{target or subdir}'" in output
    assert "QEMU binfmt" in output and "QEMU_LD_PREFIX" in output
    assert "no mssql-python==" not in output
    assert "extracting both wheels" not in output
    assert not site_packages.exists()


@pytest.mark.parametrize("cross_build", [False, True])
@pytest.mark.parametrize(
    ("rs_owned", "state"),
    [
        (rs_owned, state)
        for rs_owned in (False, True)
        for state in ("valid", "missing", "missing-init", "wrong-tag", "abi3")
    ]
    + [(True, "missing-private-library")],
)
def test_unix_recipe_requires_core_on_both_install_paths(tmp_path, cross_build, rs_owned, state):
    bash = shutil.which("bash")
    if not bash:
        pytest.skip("Direct Unix recipe execution requires bash")
    tools = subprocess.run([bash, "-c", "command -v unzip"], capture_output=True, timeout=10)
    if tools.returncode:
        pytest.skip("Direct Unix recipe execution requires unzip")
    payload = _realistic_payload(_fake_macho_fat([_X86_64, _ARM64]))
    core = _CORE
    if not cross_build:
        core = _CORE.rsplit("/", 1)[0] + "/mssql_py_core" + sysconfig.get_config_var("EXT_SUFFIX")
        payload[core] = payload.pop(_CORE)
    if state == "missing":
        del payload[core]
    elif state == "missing-init":
        del payload[_CORE_INIT]
    elif state == "wrong-tag":
        payload[core + ".wrong-tag"] = payload.pop(core)
    elif state == "abi3":
        payload[_CORE.replace("cpython-312-darwin", "abi3")] = payload.pop(core)
    wheels = tmp_path / "wheels"
    wheels.mkdir()
    code_tag = "cp312-cp312-macosx_15_0_universal2" if cross_build else "py3-none-any"
    odbc_tag = "py3-none-macosx_15_0_universal2" if cross_build else "py3-none-any"
    with zipfile.ZipFile(wheels / f"mssql_python-1.13.0-{code_tag}.whl", "w") as wheel:
        for name, data in payload.items():
            if "/mssql_python_odbc/" not in name and not (rs_owned and "/mssql_py_core/" in name):
                wheel.writestr(name.removeprefix("lib/python3.12/site-packages/"), data)
        wheel.writestr(
            "mssql_python-1.13.0.dist-info/METADATA",
            "Metadata-Version: 2.1\nName: mssql-python\nVersion: 1.13.0\n"
            + ("Requires-Dist: mssql-python-rs==0.1.0\n" if rs_owned else ""),
        )
        wheel.writestr(
            "mssql_python-1.13.0.dist-info/WHEEL",
            f"Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: {code_tag}\n",
        )
        wheel.writestr("mssql_python-1.13.0.dist-info/RECORD", "")
    if rs_owned:
        rs_name = f"mssql_python_rs-0.1.0-{code_tag}.whl"
        with zipfile.ZipFile(wheels / rs_name, "w") as wheel:
            for name, data in payload.items():
                if "/mssql_py_core/" in name:
                    wheel.writestr(name.removeprefix("lib/python3.12/site-packages/"), data)
            for arch, machine in (("arm64", _ARM64), ("x86_64", _X86_64)):
                if state != "missing-private-library":
                    wheel.writestr(
                        f"mssql_py_core/libs/macos/{arch}/lib/mssqlodbc.dylib",
                        _fake_macho_thin(machine),
                    )
            wheel.writestr(
                "mssql_python_rs-0.1.0.dist-info/METADATA",
                "Name: mssql-python-rs\nVersion: 0.1.0\n",
            )
            wheel.writestr(
                "mssql_python_rs-0.1.0.dist-info/WHEEL",
                f"Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: {code_tag}\n",
            )
            wheel.writestr("mssql_python_rs-0.1.0.dist-info/RECORD", "")
        (wheels / "rs-wheel-cp312.txt").write_text(rs_name + "\n", newline="\n")
    with zipfile.ZipFile(wheels / f"mssql_python_odbc-18.6.2.1-{odbc_tag}.whl", "w") as wheel:
        wheel.writestr("mssql_python_odbc/__init__.py", "")
        wheel.writestr(
            "mssql_python_odbc-18.6.2.1.dist-info/METADATA",
            "Metadata-Version: 2.1\nName: mssql-python-odbc\nVersion: 18.6.2.1\n",
        )
        wheel.writestr(
            "mssql_python_odbc-18.6.2.1.dist-info/WHEEL",
            f"Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: {odbc_tag}\n",
        )
        wheel.writestr("mssql_python_odbc-18.6.2.1.dist-info/RECORD", "")
    site_packages = tmp_path / "site-packages"
    pip_calls = tmp_path / "pip-calls"
    python = tmp_path / "nonexecutable-python"
    if not cross_build:
        python = tmp_path / "native-python"
        python.write_text(
            "#!/bin/sh\n"
            'if [ "${1-}" = "-m" ] && [ "${2-}" = "pip" ]; then\n'
            f"  printf 'pip\\n' >> {shlex.quote(pip_calls.as_posix())}\n"
            "fi\n"
            f'exec {shlex.quote(Path(sys.executable).as_posix())} "$@"\n',
            newline="\n",
        )
        python.chmod(0o755)
    result = subprocess.run(
        [bash, (_ROOT / "conda/mssql-python/build.sh").as_posix()],
        env=dict(
            os.environ,
            PYTHON=python.as_posix(),
            PKG_NAME="mssql-python",
            PKG_VERSION="1.13.0",
            CONDA_PY="312",
            WHEELS_DIR=wheels.as_posix(),
            SP_DIR=site_packages.as_posix(),
            PREFIX=(tmp_path / "prefix").as_posix(),
            MSSQL_ODBC_VERSION="18.6.2.1",
            MSSQL_RS_VERSION="0.1.0" if rs_owned else "",
            target_platform="osx-arm64" if cross_build else "osx-64",
            PIP_TARGET=str(site_packages),
            PIP_CONFIG_FILE=os.devnull,
            PIP_USER="0",
        ),
        capture_output=True,
        text=True,
        timeout=30,
    )
    output = result.stdout + result.stderr
    if cross_build:
        assert not pip_calls.exists()
    else:
        assert pip_calls.read_text().splitlines() == ["pip"], output
    if state in ("valid", "abi3"):
        assert result.returncode == 0, output
        assert (site_packages / "mssql_python_odbc/__init__.py").is_file()
        if rs_owned:
            assert (site_packages / "mssql_python_rs-0.1.0.dist-info/RECORD").is_file()
            assert (
                site_packages / "mssql_python_rs-0.1.0.dist-info/conda-wheel-source.txt"
            ).read_text().strip() == rs_name
    else:
        assert result.returncode != 0, output
        assert (
            "ERROR: required RS private"
            if state == "missing-private-library"
            else "ERROR: required mssql_py_core"
        ) in output


@pytest.mark.skipif(not _zstd_available(), reason="no zstandard backend available")
@pytest.mark.parametrize("subdir", ["osx-arm64", "osx-64"])
def test_osx_packages_accept_real_split_driver_layout(tmp_path, subdir):
    # Real shipped case: universal2 binding plus thin arm64 AND x86_64 driver trees.
    p = _make_conda(
        tmp_path,
        subdir,
        _realistic_payload(_fake_macho_fat([_X86_64, _ARM64])),
    )
    assert audit.audit_package(p, "macho").violations == []


@pytest.mark.skipif(not _zstd_available(), reason="no zstandard backend available")
@pytest.mark.parametrize("state", ["missing", "missing-init", "wrong-arch", "wrong-tag", "abi3"])
def test_required_core_contract(tmp_path, state):
    payload = _realistic_payload(_fake_macho_fat([_X86_64, _ARM64]))
    if state == "missing":
        del payload[_CORE]
    elif state == "missing-init":
        del payload[_CORE_INIT]
    elif state == "wrong-arch":
        payload[_CORE] = _fake_macho_thin(_X86_64)
    elif state == "wrong-tag":
        payload[_CORE.replace("312", "311")] = payload.pop(_CORE)
    else:
        payload[_CORE.replace("cpython-312-darwin", "abi3")] = payload.pop(_CORE)
    errors = audit.audit_package(_make_conda(tmp_path, "osx-arm64", payload), "macho").violations
    if state == "abi3":
        assert errors == []
    else:
        assert any("mssql_py_core" in error for error in errors)


@pytest.mark.skipif(not _zstd_available(), reason="no zstandard backend available")
@pytest.mark.parametrize("missing_library", _DRIVER_LIBRARIES)
def test_target_driver_runtime_requires_every_library(tmp_path, missing_library):
    payload = _realistic_payload(_fake_macho_fat([_X86_64, _ARM64]))
    del payload[f"{_DRIVER_ROOT}/arm64/lib/{missing_library}"]

    errors = audit.audit_package(_make_conda(tmp_path, "osx-arm64", payload), "macho").violations

    assert any(missing_library in error for error in errors)


@pytest.mark.skipif(not _zstd_available(), reason="no zstandard backend available")
def test_osx_arm64_accepts_thin_arm64_binding(tmp_path):
    p = _make_conda(
        tmp_path,
        "osx-arm64",
        _realistic_payload(_fake_macho_thin(_ARM64)),
    )
    assert audit.audit_package(p, "macho").violations == []


@pytest.mark.skipif(not _zstd_available(), reason="no zstandard backend available")
def test_osx_arm64_x86_64_only_binding_fails(tmp_path):
    # The exact binding bug this guard exists for: x86_64-only inside an osx-arm64 package.
    p = _make_conda(
        tmp_path,
        "osx-arm64",
        _realistic_payload(_fake_macho_thin(_X86_64)),
    )
    errors = audit.audit_package(p, "macho").violations
    assert any("x86_64" in e and "arm64" in e for e in errors)


@pytest.mark.skipif(not _zstd_available(), reason="no zstandard backend available")
def test_driver_binary_must_match_its_arch_directory(tmp_path):
    p = _make_conda(
        tmp_path,
        "osx-arm64",
        _realistic_payload(
            _fake_macho_fat([_X86_64, _ARM64]),
            arm64=_fake_macho_thin(_X86_64),
        ),
    )
    errors = audit.audit_package(p, "macho").violations
    assert len([error for error in errors if "required 'arm64' slice" in error]) == 4


@pytest.mark.skipif(not _zstd_available(), reason="no zstandard backend available")
def test_osx_arm64_missing_driver_fails(tmp_path):
    # The other driver tree does not satisfy the target-tree presence gate.
    payload = {_BINDING: _fake_macho_fat([_X86_64, _ARM64])}
    for library in _DRIVER_LIBRARIES:
        payload[f"{_DRIVER_ROOT}/x86_64/lib/{library}"] = _fake_macho_thin(_X86_64)
    p = _make_conda(tmp_path, "osx-arm64", payload)
    errors = audit.audit_package(p, "macho").violations
    assert any("no vendored ODBC driver for 'arm64'" in error for error in errors)


@pytest.mark.skipif(not _zstd_available(), reason="no zstandard backend available")
def test_osx_arm64_driver_outside_runtime_lib_directory_fails(tmp_path):
    payload = _realistic_payload(_fake_macho_fat([_X86_64, _ARM64]))
    driver = payload.pop(f"{_DRIVER_ROOT}/arm64/lib/libmsodbcsql.18.dylib")
    payload[f"{_DRIVER_ROOT}/arm64/libmsodbcsql.18.dylib"] = driver

    errors = audit.audit_package(_make_conda(tmp_path, "osx-arm64", payload), "macho").violations

    assert any("no vendored ODBC driver for 'arm64'" in error for error in errors)


@pytest.mark.skipif(not _zstd_available(), reason="no zstandard backend available")
def test_package_rejects_truncated_fat_binding(tmp_path):
    truncated = struct.pack(">III", 0xCAFEBABE, 2, _ARM64)
    p = _make_conda(
        tmp_path,
        "osx-arm64",
        _realistic_payload(truncated),
    )
    errors = audit.audit_package(p, "macho").violations
    assert any(_BINDING in error and "not a valid, complete Mach-O" in error for error in errors)


@pytest.mark.skipif(not _zstd_available(), reason="no zstandard backend available")
def test_non_osx_subdir_is_skipped(tmp_path):
    # A win-64 package has no _SUBDIR_ARCH entry -> skipped, not failed.
    p = _make_conda(tmp_path, "win-64", {_BINDING: _fake_macho_thin(_ARM64)})
    assert audit.audit_package(p, "macho").violations == []
