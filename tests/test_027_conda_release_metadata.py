"""Unit tests for the metadata-based conda release gate.

``eng.conda_tools.release`` reads each package's authoritative
``info/index.json`` and enforces: real-subdir == folder, allowed subdirs, the
full (subdir x Python) matrix, and exact versions for the self-contained
``mssql-python`` package (which vendors the ODBC payload -- no companion). These
tests exercise the pure ``validate()`` logic with synthetic package records (no
real ``.conda`` needed) plus one optional round-trip through the metadata reader.
"""

import argparse
import ast
import importlib.util
import io
import json
import re
import sys
import tarfile
import types
import warnings
import zipfile
from fnmatch import fnmatchcase
from pathlib import Path

import pytest

pytestmark = pytest.mark.conda_contract

_ROOT = Path(__file__).resolve().parent.parent
_MODULE_PATH = _ROOT / "eng" / "conda_tools" / "release.py"
if not _MODULE_PATH.is_file():
    pytest.skip(
        f"conda source not present ({_MODULE_PATH}); skipping conda release metadata tests",
        allow_module_level=True,
    )

from eng.conda_tools import archive, publication as promoter, release as vcr
from eng.conda_tools import __main__ as cli


def _metadata_main(argv):
    return cli.main(["validate", *argv])


def _promoter_main(argv):
    return promoter.execute(cli.parser().parse_args(["promote", *argv]))


def _promoter_cli(argv):
    return cli.main(["promote", *argv])


_REQUIRED = ["win-64", "osx-64", "osx-arm64", "linux-64", "linux-aarch64"]
_ALLOWED = ["win-64", "win-arm64", "osx-64", "osx-arm64", "linux-64", "linux-aarch64"]
_PYTHONS = ["3.10", "3.11", "3.12", "3.13", "3.14"]
_MP_VER = "1.13.0"


@pytest.mark.skipif(sys.platform != "linux", reason="QEMU provisioning runs on Linux")
@pytest.mark.parametrize(
    "state",
    [
        "ready",
        "symlinked-interpreter",
        "broken-symlink",
        "missing-handler",
        "disabled",
        "wrong-interpreter",
        "missing-loader",
    ],
)
def test_linux_qemu_setup_requires_supported_packages_and_enabled_handler(tmp_path, state):
    import os
    import shutil
    import subprocess
    import textwrap

    bash = shutil.which("bash")
    if not bash:
        pytest.skip("QEMU setup regression requires bash")
    if subprocess.run(
        [bash, "-c", 'readlink -e "$1" >/dev/null 2>&1', "bash", tmp_path.as_posix()],
        capture_output=True,
        timeout=15,
    ).returncode:
        pytest.skip("QEMU setup regression requires readlink -e")
    source = (_ROOT / "OneBranchPipelines/conda-build-pipeline.yml").read_text()
    setup = source.split(
        "                displayName: 'Install libc6-arm64-cross + register QEMU binfmt (aarch64)'",
        1,
    )[0].rsplit("              - bash: |\n", 1)[1]
    handler = tmp_path / "handler"
    emulator = tmp_path / "qemu-aarch64"
    emulator.touch()
    interpreter = emulator
    if state in {"symlinked-interpreter", "broken-symlink"}:
        interpreter = tmp_path / "aarch64-binfmt-P"
        try:
            interpreter.symlink_to(
                emulator if state == "symlinked-interpreter" else tmp_path / "missing-emulator"
            )
        except OSError as error:
            pytest.skip(f"Symlink regression requires symlink support: {error}")
    elif state == "wrong-interpreter":
        interpreter = tmp_path / "other-emulator"
        interpreter.touch()
    if state != "missing-handler":
        handler.write_text(
            ("disabled" if state == "disabled" else "enabled")
            + "\ninterpreter "
            + interpreter.as_posix()
            + "\n",
            newline="\n",
        )
    setup = setup.replace("/proc/sys/fs/binfmt_misc/qemu-aarch64", handler.as_posix())
    setup = setup.replace("/usr/bin/qemu-aarch64", emulator.as_posix())
    mocks = r"""
sudo() {
  case "$*" in
    "apt-get update"|"apt-get install -y qemu-user qemu-user-binfmt libc6-arm64-cross"|\
    "systemctl restart systemd-binfmt.service") printf '%s\n' "$*" ;;
    *) echo "Unexpected privileged command: $*" >&2; return 1 ;;
  esac
}
qemu-aarch64() { echo "QEMU_VERSION_CHECK"; }
test() {
  if [[ "$*" == "-x /usr/aarch64-linux-gnu/lib/ld-linux-aarch64.so.1" ]]; then
    [[ "$TEST_STATE" != missing-loader ]]
  else
    builtin test "$@"
  fi
}
"""
    result = subprocess.run(
        [bash, "-c", mocks + textwrap.dedent(setup)],
        env=dict(os.environ, TEST_STATE=state),
        capture_output=True,
        text=True,
        timeout=15,
    )
    output = result.stdout + result.stderr
    if state in {"ready", "symlinked-interpreter"}:
        assert result.returncode == 0, output
        assert (
            output.splitlines().count(
                "apt-get install -y qemu-user qemu-user-binfmt libc6-arm64-cross"
            )
            == 1
        ), output
        assert "systemctl restart systemd-binfmt.service" in output
        assert "QEMU_VERSION_CHECK" in output
        assert "##vso[task.setvariable variable=ready;isOutput=true]true" in output
    else:
        assert result.returncode != 0, output
        assert "ERROR:" in output
        assert ("ARM64 glibc loader" if state == "missing-loader" else "aarch64 binfmt") in output
        assert "##vso[task.setvariable variable=ready;isOutput=true]true" not in output


def test_linux_qemu_setup_gates_arm64_build_only():
    source = (_ROOT / "OneBranchPipelines/conda-build-pipeline.yml").read_text()
    linux = source.split("- stage: CondaLinux\n", 1)[1].split("- stage: ConsolidateConda\n", 1)[0]
    steps = re.split(r"^              - ", linux, flags=re.MULTILINE)[1:]
    setup = next(step for step in steps if "register QEMU binfmt (aarch64)" in step)
    arm64 = next(step for step in steps if "condaSubdir: 'linux-aarch64'" in step)
    native = next(step for step in steps if "condaSubdir: 'linux-64'" in step)
    publish = next(step for step in steps if "displayName: 'Publish Linux conda artifact'" in step)
    assert "                name: setupArm64Qemu\n" in setup
    assert "                continueOnError: true\n" in setup
    assert "                  continueOnError: true\n" in arm64
    assert re.findall(r"^                  condition: (.+)$", arm64, re.MULTILINE) == [
        "and(succeeded(), eq(variables['setupArm64Qemu.ready'], 'true'))"
    ]
    for step in (native, publish):
        assert re.findall(r"^\s+condition: (.+)$", step, re.MULTILINE) in ([], ["succeeded()"])

    template = (_ROOT / "OneBranchPipelines/steps/conda-build-validate-step-posix.yml").read_text()
    parameters, build = template.split("\nsteps:\n", 1)
    assert re.search(r"- name: condition\n    type: string\n    default: succeeded\(\)", parameters)
    assert re.search(r"^    condition: \$\{\{ parameters\.condition \}\}$", build, re.MULTILINE)


def test_conda_build_completion_trigger_only_main():
    source = (_ROOT / "OneBranchPipelines/conda-build-pipeline.yml").read_text()
    assert "\ntrigger: none\npr: none\n" in source
    resource = source.split("\n  pipelines:\n", 1)[1].split("\nextends:\n", 1)[0]
    assert resource.count("- pipeline: buildPipeline") == 1
    assert "      source: '\\OneBranch\\Build-Release-Package-Pipeline'\n" in resource
    assert "      branch: main\n" in resource
    assert resource.split("      trigger:\n", 1)[1].strip() == (
        "branches:\n          include:\n            - refs/heads/main"
    )
    assert "$(resources.pipeline.buildPipeline.runID)" in source


def test_automatic_conda_builds_use_official_template():
    source = (_ROOT / "OneBranchPipelines/conda-build-pipeline.yml").read_text()
    assert (
        "  - name: effectiveOneBranchType\n"
        "    ${{ if or(eq(variables['Build.Reason'], 'Schedule'), "
        "eq(variables['Build.Reason'], 'ResourceTrigger')) }}:\n"
        "      value: 'Official'\n"
        "    ${{ else }}:\n"
        "      value: '${{ parameters.oneBranchType }}'\n"
    ) in source
    assert "template: 'v2/OneBranch.${{ variables.effectiveOneBranchType }}.CrossPlat.yml" in source


def test_conda_release_remains_manual():
    source = (_ROOT / "OneBranchPipelines/conda-release-pipeline.yml").read_text()
    assert "\ntrigger: none\npr: none\n" in source
    resource = source.split("\n  pipelines:\n", 1)[1].split("\nextends:\n", 1)[0]
    assert re.findall(r"^      trigger: (.+)$", resource, re.MULTILINE) == ["none"]
    assert "      trigger:\n" not in resource
    assert "PUBLISH_TO_CONDA: '${{ parameters.publishToConda }}'" in source
    assert ("      ${{ if eq(parameters.publishToConda, true) }}:\n" "        binskim:\n") in source


@pytest.mark.parametrize(
    "source_present", [False, True], ids=["wheel-tests-only", "source-checkout"]
)
def test_collection_does_not_require_pyyaml(source_present, tmp_path, monkeypatch):
    original_import = __import__
    yaml_imports = []

    def without_yaml(name, *args, **kwargs):
        if name == "yaml" or name.startswith("yaml."):
            yaml_imports.append(name)
            raise ModuleNotFoundError("No module named 'yaml'", name=name)
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr("builtins.__import__", without_yaml)
    spec = importlib.util.spec_from_file_location("conda_metadata_without_yaml", __file__)
    module = importlib.util.module_from_spec(spec)
    if not source_present:
        module.__file__ = str(tmp_path / "tests" / Path(__file__).name)

    if source_present:
        spec.loader.exec_module(module)
    else:
        with pytest.raises(pytest.skip.Exception, match="conda source not present"):
            spec.loader.exec_module(module)
    assert yaml_imports == []


@pytest.fixture
def conda_audit_paths():
    workflow = (_ROOT / ".github" / "workflows" / "conda-audit.yml").read_text(encoding="utf-8")
    block = workflow.split("on:\n  pull_request:\n    paths:\n", 1)[1].split("\n\n", 1)[0]
    # This workflow uses a quoted scalar list; keep these source-only tests independent of YAML.
    return [ast.literal_eval(line.removeprefix("      - ")) for line in block.splitlines()]


def test_conda_audit_path_allowlist(conda_audit_paths):
    assert set(conda_audit_paths) == {
        "conda/**",
        "eng/conda_tools/**",
        "OneBranchPipelines/conda-build-pipeline.yml",
        "OneBranchPipelines/steps/conda-build-validate-step*.yml",
        "OneBranchPipelines/jobs/consolidate-conda-artifacts-job.yml",
        "OneBranchPipelines/conda-release-pipeline.yml",
        "OneBranchPipelines/steps/conda-release-step.yml",
        "OneBranchPipelines/steps/conda-publish-step.yml",
        "tests/test_027_conda_release_metadata.py",
        "tests/test_029_bundled_binary_audit.py",
        "tests/test_030_pe_machine_assert.py",
        "tests/test_033_driver_load_probe.py",
        "tests/test_034_conda_verify_cwd.py",
        "tests/test_035_conda_macho_assert.py",
        "tests/test_036_conda_provenance.py",
        "tests/test_038_conda_archive_limits.py",
        ".github/workflows/conda-audit.yml",
    }


@pytest.mark.parametrize(
    "changed_path",
    [
        "conda/mssql-python/meta.yaml",
        "conda/mssql-python/build.sh",
        "conda/mssql-python/bld.bat",
        "conda/requirements-audit.txt",
        "conda/README.md",
        "eng/conda_tools/inputs.py",
        "eng/conda_tools/formats/elf.py",
        "OneBranchPipelines/conda-build-pipeline.yml",
        "OneBranchPipelines/steps/conda-build-validate-step.yml",
        "OneBranchPipelines/steps/conda-build-validate-step-posix.yml",
        "OneBranchPipelines/jobs/consolidate-conda-artifacts-job.yml",
        "OneBranchPipelines/conda-release-pipeline.yml",
        "OneBranchPipelines/steps/conda-release-step.yml",
        "OneBranchPipelines/steps/conda-publish-step.yml",
        "tests/test_027_conda_release_metadata.py",
        "tests/test_029_bundled_binary_audit.py",
        "tests/test_030_pe_machine_assert.py",
        "tests/test_033_driver_load_probe.py",
        "tests/test_034_conda_verify_cwd.py",
        "tests/test_035_conda_macho_assert.py",
        "tests/test_036_conda_provenance.py",
        "tests/test_038_conda_archive_limits.py",
        ".github/workflows/conda-audit.yml",
    ],
)
def test_conda_audit_triggers_for_conda_changes(conda_audit_paths, changed_path):
    assert any(fnmatchcase(changed_path, pattern) for pattern in conda_audit_paths)


@pytest.mark.parametrize(
    "changed_path",
    [
        "README.md",
        "requirements.txt",
        "setup.py",
        "pyproject.toml",
        "mssql_python/__init__.py",
        "mssql_python_odbc/__init__.py",
        "tests/test_026_odbc_provider.py",
        "eng/scripts/download_mssql_python_rs_wheels.py",
        "eng/scripts/resolve_nuget_feed.py",
        "eng/scripts/mssql_python_build_safety.py",
        "eng/versions/mssql-python-rs.version",
        "eng/versions/mssql-python-rs-nuget.version",
        "OneBranchPipelines/jobs/consolidate-artifacts-job.yml",
        "OneBranchPipelines/variables/build-variables.yml",
        "OneBranchPipelines/variables/common-variables.yml",
        "OneBranchPipelines/variables/onebranch-variables.yml",
        "OneBranchPipelines/variables/signing-variables.yml",
        "OneBranchPipelines/variables/symbol-variables.yml",
        "tests/test_037_rs_wheel_download.py",
    ],
)
def test_conda_audit_ignores_general_changes(conda_audit_paths, changed_path):
    assert not any(fnmatchcase(changed_path, pattern) for pattern in conda_audit_paths)


@pytest.mark.parametrize("conda_change", [False, True], ids=["version-only", "mixed"])
def test_conda_audit_release_change_sets(conda_audit_paths, conda_change):
    changed_paths = [
        "README.md",
        "mssql_python_odbc/__init__.py",
        "tests/test_026_odbc_provider.py",
    ]
    if conda_change:
        changed_paths.append("conda/mssql-python/meta.yaml")
    assert (
        any(fnmatchcase(path, pattern) for path in changed_paths for pattern in conda_audit_paths)
        == conda_change
    )


@pytest.mark.parametrize(
    "command", ["validate", "provenance", "promote", "fetch-wheels", "probe-driver"]
)
def test_release_module_help_and_unknown_arguments(command):
    import subprocess

    for argument, expected in (("--help", 0), ("--unknown-option", 2)):
        result = subprocess.run(
            [sys.executable, "-m", "eng.conda_tools", command, argument],
            cwd=_ROOT,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == expected, result.stdout + result.stderr
        assert "python -m eng.conda_tools" in result.stdout + result.stderr
        if argument == "--help":
            assert f"python -m eng.conda_tools {command}" in result.stdout
        assert "Traceback" not in result.stderr


@pytest.mark.parametrize("failed", [False, True])
def test_probe_driver_route_preserves_leaf_reporting_and_exit(monkeypatch, capsys, failed):
    from eng.conda_tools import driver_load_probe
    from eng.conda_tools.__main__ import main

    before = Path.cwd()
    calls = []

    def probe():
        calls.append(Path.cwd())
        if failed:
            raise SystemExit("controlled probe failure")
        print("DRIVER_LOADED (controlled probe)")

    monkeypatch.setattr(driver_load_probe, "main", probe)
    if failed:
        with pytest.raises(SystemExit, match="controlled probe failure"):
            main(["probe-driver"])
    else:
        assert main(["probe-driver"]) == 0
        assert capsys.readouterr().out == "DRIVER_LOADED (controlled probe)\n"
    assert calls == [before]
    assert Path.cwd() == before


def test_release_imports_do_not_read_inputs_or_load_runtime_clients():
    import subprocess

    code = """
import os, pathlib, subprocess, sys, urllib.request
before = dict(os.environ), os.getcwd()
def forbidden(*args, **kwargs):
    raise AssertionError("import performed an external operation")
pathlib.Path.read_text = forbidden
subprocess.run = subprocess.Popen = forbidden
urllib.request.urlopen = urllib.request.build_opener = forbidden
from eng.conda_tools import __main__, archive, inputs, provenance, publication, release
assert before == (dict(os.environ), os.getcwd())
assert not any(name.split('.')[0] in {'mssql_python', 'mssql_python_odbc', 'mssql_py_core',
    'binstar_client'} for name in sys.modules)
print("INERT_RELEASE_IMPORTS")
"""
    result = subprocess.run(
        [sys.executable, "-c", code], cwd=_ROOT, capture_output=True, text=True, timeout=30
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert result.stdout.strip() == "INERT_RELEASE_IMPORTS"


def test_present_broken_release_source_is_not_skipped(tmp_path):
    import os
    import subprocess

    tools = tmp_path / "eng" / "conda_tools"
    tools.mkdir(parents=True)
    for name in ("archive", "publication"):
        (tools / f"{name}.py").write_text("", encoding="utf-8")
    (tools / "release.py").write_text(
        'raise RuntimeError("BROKEN_RELEASE_SOURCE")\n', encoding="utf-8"
    )
    tests = tmp_path / "tests"
    tests.mkdir()
    target = tests / Path(__file__).name
    target.write_bytes(Path(__file__).read_bytes())
    env = {key: value for key, value in os.environ.items() if key != "PYTHONPATH"}
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "--noconftest", "--collect-only", "-q", str(target)],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 2, result.stdout + result.stderr
    assert "BROKEN_RELEASE_SOURCE" in result.stdout + result.stderr
    assert "skipped" not in result.stdout


def _binding(subdir, py, folder=None, version=_MP_VER):
    return {
        "folder": folder or subdir,
        "subdir": subdir,
        "name": "mssql-python",
        "version": version,
        "build": f"py{py.replace('.', '')}_0",
        "python": py,
    }


def _healthy_set():
    """A complete release: the self-contained mssql-python package for every
    (required subdir x Python)."""
    pkgs = []
    for sub in _REQUIRED:
        for py in _PYTHONS:
            pkgs.append(_binding(sub, py))
    return pkgs


def _run(pkgs, expected_versions=None):
    return vcr.validate(
        pkgs,
        required_subdirs=_REQUIRED,
        allowed_subdirs=_ALLOWED,
        expected_pythons=_PYTHONS,
        expected_versions=(
            expected_versions if expected_versions is not None else {"mssql-python": _MP_VER}
        ),
    )


def test_healthy_set_passes():
    assert _run(_healthy_set()) == []


def test_mislabeled_subdir_fails():
    pkgs = _healthy_set()
    # An osx-64 package physically staged into the osx-arm64 folder.
    pkgs.append(_binding("osx-64", "3.12", folder="osx-arm64"))
    errors = _run(pkgs)
    assert any("MISLABELED" in e for e in errors)


def test_missing_python_variant_on_win64_fails():
    # This is the exact 8e7f217f regression: drop a win-64 binding; presence-pairing
    # against the single companion used to pass, metadata matrix must now fail.
    pkgs = [p for p in _healthy_set() if not (p["subdir"] == "win-64" and p["python"] == "3.12")]
    errors = _run(pkgs)
    assert any("win-64" in e and "INCOMPLETE" in e and "3.12" in e for e in errors)


def test_stray_companion_package_fails():
    # The self-contained model ships ONLY mssql-python; a stray companion package
    # (the old separate mssql-python-odbc) must now be rejected as unexpected.
    pkgs = _healthy_set()
    pkgs.append(
        {
            "folder": "linux-64",
            "subdir": "linux-64",
            "name": "mssql-python-odbc",
            "version": "18.6.2.1",
            "build": "0",
            "python": "",
        }
    )
    errors = _run(pkgs)
    assert any("unexpected package name" in e and "mssql-python-odbc" in e for e in errors)


def test_unexpected_subdir_fails():
    pkgs = _healthy_set()
    pkgs.append(_binding("linux-ppc64le", "3.12"))
    errors = _run(pkgs)
    assert any("linux-ppc64le" in e and "allowed" in e for e in errors)


def test_version_mismatch_fails():
    pkgs = _healthy_set()
    pkgs.append(_binding("linux-64", "3.14", version="9.9.9"))  # stray wrong-version binding
    # remove the correct 3.14 to avoid duplicate-python noise masking the version check
    pkgs = [
        p
        for p in pkgs
        if not (p["subdir"] == "linux-64" and p["python"] == "3.14" and p["version"] == _MP_VER)
    ]
    errors = _run(pkgs)
    assert any("version" in e.lower() for e in errors)


def test_missing_package_version_fails_without_expected_version():
    packages = _healthy_set()
    packages[0]["version"] = ""

    errors = _run(packages, expected_versions={})

    assert any("package version is missing" in error for error in errors)


def test_multiple_versions_same_package_fails():
    pkgs = _healthy_set()
    pkgs.append(_binding("linux-64", "3.10", version="1.12.0", folder="linux-64"))
    errors = _run(pkgs, expected_versions={})  # no expected -> consistency check must still fail
    assert any("multiple versions" in e for e in errors)


def test_missing_required_subdir_fails():
    pkgs = [p for p in _healthy_set() if p["subdir"] != "linux-aarch64"]
    errors = _run(pkgs)
    assert any("linux-aarch64" in e and "MISSING" in e for e in errors)


def test_duplicate_package_fails():
    # The identical package staged twice (same name/version/subdir/python) -- e.g. a
    # leg's package collected twice from a shared output dir. A set-based matrix
    # check would silently absorb it; the gate must reject the duplicate outright so
    # it can never mask a genuinely missing variant.
    pkgs = _healthy_set()
    pkgs.append(_binding("linux-64", "3.12"))  # exact duplicate of an existing entry
    errors = _run(pkgs)
    assert any("DUPLICATE" in e and "linux-64" in e and "3.12" in e for e in errors)


def test_present_allowed_subdir_partial_matrix_fails():
    # win-arm64 is ALLOWED but not REQUIRED. If it shows up only partially built it
    # must still fail the gate, else a half-finished allowed subdir slips to publish
    # simply because it is not in the required set.
    pkgs = _healthy_set()
    pkgs.append(_binding("win-arm64", "3.10"))  # only one of five Pythons
    errors = _run(pkgs)
    assert any("win-arm64" in e and "INCOMPLETE" in e for e in errors)


def test_win_arm64_reduced_matrix_passes_with_override():
    # win-arm64 legitimately ships only 3.12-3.14 (Anaconda `defaults` has no
    # cryptography/pyodbc for 3.10/3.11). With the per-subdir override it must PASS.
    pkgs = _healthy_set()
    for py in ["3.12", "3.13", "3.14"]:
        pkgs.append(_binding("win-arm64", py))
    errors = vcr.validate(
        pkgs,
        required_subdirs=_REQUIRED,
        allowed_subdirs=_ALLOWED,
        expected_pythons=_PYTHONS,
        expected_versions={"mssql-python": _MP_VER},
        subdir_pythons={"win-arm64": ["3.12", "3.13", "3.14"]},
    )
    assert errors == []


def test_win_arm64_reduced_matrix_still_fails_when_incomplete():
    # Even with the reduced expectation, a missing 3.13 must still fail.
    pkgs = _healthy_set()
    for py in ["3.12", "3.14"]:
        pkgs.append(_binding("win-arm64", py))
    errors = vcr.validate(
        pkgs,
        required_subdirs=_REQUIRED,
        allowed_subdirs=_ALLOWED,
        expected_pythons=_PYTHONS,
        expected_versions={"mssql-python": _MP_VER},
        subdir_pythons={"win-arm64": ["3.12", "3.13", "3.14"]},
    )
    assert any("win-arm64" in e and "INCOMPLETE" in e and "3.13" in e for e in errors)


def test_extra_unsupported_python_fails():
    # got == expected (not just expected subset of got): an EXTRA python beyond the expected
    # set (e.g. a win-arm64 3.10 that slipped in) must fail even though the expected 3.12-3.14
    # are all present.
    pkgs = _healthy_set()
    for py in ["3.12", "3.13", "3.14"]:
        pkgs.append(_binding("win-arm64", py))
    pkgs.append(_binding("win-arm64", "3.10"))  # unsupported extra
    errors = vcr.validate(
        pkgs,
        required_subdirs=_REQUIRED,
        allowed_subdirs=_ALLOWED,
        expected_pythons=_PYTHONS,
        expected_versions={"mssql-python": _MP_VER},
        subdir_pythons={"win-arm64": ["3.12", "3.13", "3.14"]},
    )
    assert any("win-arm64" in e and "UNSUPPORTED" in e and "3.10" in e for e in errors)


def test_v1_required_includes_win_arm64_passes():
    # v1 parity: win-arm64 is REQUIRED. A complete set (win-arm64 at 3.12-3.14 via the
    # per-subdir override) passes.
    required = ["win-64", "win-arm64", "osx-64", "osx-arm64", "linux-64", "linux-aarch64"]
    pkgs = _healthy_set()
    for py in ["3.12", "3.13", "3.14"]:
        pkgs.append(_binding("win-arm64", py))
    errors = vcr.validate(
        pkgs,
        required_subdirs=required,
        allowed_subdirs=_ALLOWED,
        expected_pythons=_PYTHONS,
        expected_versions={"mssql-python": _MP_VER},
        subdir_pythons={"win-arm64": ["3.12", "3.13", "3.14"]},
    )
    assert errors == []


def test_v1_missing_win_arm64_now_fails():
    # With win-arm64 REQUIRED, a set that omits it must now fail (it silently passed before).
    required = ["win-64", "win-arm64", "osx-64", "osx-arm64", "linux-64", "linux-aarch64"]
    errors = vcr.validate(
        _healthy_set(),  # the original required parity, MINUS win-arm64
        required_subdirs=required,
        allowed_subdirs=_ALLOWED,
        expected_pythons=_PYTHONS,
        expected_versions={"mssql-python": _MP_VER},
        subdir_pythons={"win-arm64": ["3.12", "3.13", "3.14"]},
    )
    assert any("win-arm64" in e and "MISSING" in e for e in errors)


def test_default_subdir_pythons_reduces_win_arm64():
    # The shipped CLI default carries the win-arm64 reduction so the pipeline needs
    # no extra flag; parsing it yields the expected mapping.
    assert vcr._parse_subdir_pythons(vcr._DEFAULT_SUBDIR_PYTHONS) == {
        "win-arm64": ["3.12", "3.13", "3.14", "3.15"]
    }


def test_conda_python_defaults_are_synchronized():
    args = cli.parser().parse_args(["validate", "--root", "unused"])
    assert args.pythons == "3.10,3.11,3.12,3.13,3.14,3.15"
    assert args.subdir_pythons == "win-arm64=3.12,3.13,3.14,3.15"
    for path in (
        "OneBranchPipelines/conda-build-pipeline.yml",
        "OneBranchPipelines/steps/conda-release-step.yml",
        "OneBranchPipelines/steps/conda-publish-step.yml",
    ):
        source = (_ROOT / path).read_text(encoding="utf-8")
        parameter = source.split("- name: pythonVersions\n", 1)[1].split("\n  - name:", 1)[0]
        assert f"default: '{args.pythons}'" in parameter, path
    build_source = (_ROOT / "OneBranchPipelines/conda-build-pipeline.yml").read_text(
        encoding="utf-8"
    )
    assert (
        f"pythonVersion: '{args.subdir_pythons.split('=')[1]}'\n"
        "                  condaSubdir: 'win-arm64'"
    ) in build_source


@pytest.mark.parametrize("selected", ["3.10,3.11,3.12,3.13,3.14,3.15", "3.12,3.15", ""])
def test_posix_python_selection_survives_public_pipeline_variables(selected):
    source = (_ROOT / "OneBranchPipelines/steps/conda-build-validate-step-posix.yml").read_text(
        encoding="utf-8"
    )
    parameters = {"pythonVersions": selected, "condaTargetSubdir": ""}
    step_env = {
        name: parameters[parameter]
        for name, parameter in re.findall(
            r"^      (\w+): \$\{\{ parameters\.(\w+) \}\}$", source, re.MULTILINE
        )
    }
    # The agent overlays public pipeline variables after the explicit step environment.
    step_env.update(PYTHON_VERSIONS="3.10,3.11,3.12,3.13,3.14")
    argument = re.search(r'--python-versions "\$\{(\w+):-\}"', source)
    assert argument is not None
    assert step_env.get(argument[1], "") == selected


def _run_conda_powershell(script, env=None):
    import shutil
    import subprocess

    shell = shutil.which("powershell") or shutil.which("pwsh")
    assert shell is not None, "The Windows Conda tasks require PowerShell"
    return subprocess.run(
        [
            shell,
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            "$ErrorActionPreference = 'Stop'\n" + script,
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )


@pytest.fixture(params=["release", "publish"])
def conda_matrix_step(request):
    source = (_ROOT / f"OneBranchPipelines/steps/conda-{request.param}-step.yml").read_text(
        encoding="utf-8"
    )
    parameters = dict(
        re.findall(r"- name: (\w+)\n    type: string\n    default: '([^']*)'", source)
    )
    step = source.rsplit("  - task: PowerShell@2\n", 1)[1]
    environment = dict(
        re.findall(r"^      (\w+): '\$\{\{ parameters\.(\w+) \}\}'$", step, re.MULTILINE)
    )
    return request.param, step, parameters, environment


@pytest.mark.skipif(sys.platform != "win32", reason="Release tasks run on Windows")
@pytest.mark.parametrize("selected", [None, "3.12,3.15", "", " \t "])
def test_release_matrix_powershell_arguments(conda_matrix_step, selected):
    import os
    import textwrap

    kind, step, parameters, environment = conda_matrix_step
    if selected is not None:
        parameters["pythonVersions"] = selected
    env = dict(os.environ)
    env.update({name: parameters[parameter] for name, parameter in environment.items()})
    env["PYTHON_VERSIONS"] = "3.10,3.11,3.12,3.13,3.14"
    if kind == "release":
        start = step.index("        foreach ($policy in @(")
        script = step[start:]
    else:
        start = step.index("        & $pythonExecutable -m eng.conda_tools validate `")
        script = step[start : step.index("        $promoter =")]
    # Execute the production guard/argument construction, but never publish or contact a service.
    result = _run_conda_powershell(
        """
$root = 'unused'
$pythonExecutable = 'python'
function python {
    Write-Output ('GATE_ARGS:' + (ConvertTo-Json -InputObject @($args) -Compress))
    $global:LASTEXITCODE = 0
}
""" + textwrap.dedent(script),
        env=env,
    )
    expected = parameters["pythonVersions"]
    if kind == "release" and not expected.strip():
        assert result.returncode != 0
        assert "is empty. Refusing to weaken the release matrix." in result.stderr
        assert "GATE_ARGS:" not in result.stdout
    else:
        assert result.returncode == 0, result.stdout + result.stderr
        calls = [
            json.loads(line.removeprefix("GATE_ARGS:"))
            for line in result.stdout.splitlines()
            if line.startswith("GATE_ARGS:")
        ]
        assert len(calls) == 1
        assert calls[0][:3] == ["-m", "eng.conda_tools", "validate"]
        arguments = cli.parser().parse_args(calls[0][2:])
        assert arguments.pythons == expected
        assert arguments.required_subdirs == parameters["requiredSubdirs"]
        assert arguments.allowed_subdirs == parameters["allowedSubdirs"]
        assert "--release-versions" in calls[0]


def test_parse_subdir_pythons():
    assert vcr._parse_subdir_pythons("") == {}
    assert vcr._parse_subdir_pythons("a=3.10;b=3.11,3.12") == {
        "a": ["3.10"],
        "b": ["3.11", "3.12"],
    }


@pytest.mark.parametrize(
    "value",
    [
        "win-arm64",
        "=3.12",
        "win-arm64=",
        "win-arm64=3.12;win-arm64=3.13",
        "win-arm64=3.12; win-arm64 =3.12",
        "win-arm64=3.12,",
        "win-arm64=3.12,3.12",
        "win-arm64=3.12;",
    ],
)
def test_parse_subdir_pythons_rejects_malformed_policy(value):
    with pytest.raises(ValueError, match="invalid subdir Python override"):
        vcr._parse_subdir_pythons(value)


@pytest.mark.parametrize(
    "policy, message",
    [
        ({"required_subdirs": []}, "required_subdirs"),
        ({"allowed_subdirs": []}, "allowed_subdirs"),
        ({"expected_pythons": []}, "expected_pythons"),
        ({"allowed_subdirs": ["win-64"]}, "absent from allowed"),
        ({"required_subdirs": _REQUIRED * 2}, "duplicates"),
        ({"allowed_subdirs": _ALLOWED * 2}, "duplicates"),
        ({"expected_pythons": _PYTHONS * 2}, "duplicates"),
        ({"subdir_pythons": {"win-64": []}}, "must not be empty"),
        ({"required_subdirs": [*_REQUIRED, ""]}, "must not be empty"),
        ({"allowed_subdirs": [*_ALLOWED, ""]}, "must not be empty"),
        ({"expected_pythons": [*_PYTHONS, ""]}, "must not be empty"),
        ({"subdir_pythons": {"win-64": ["3.12", ""]}}, "must not be empty"),
        ({"subdir_pythons": {"win-64": ["3.12", "3.12"]}}, "duplicates"),
    ],
)
def test_release_policy_cannot_disable_required_matrix(policy, message):
    arguments = dict(
        required_subdirs=_REQUIRED, allowed_subdirs=_ALLOWED, expected_pythons=_PYTHONS
    )
    assert any(message in error for error in vcr.validate(_healthy_set(), **(arguments | policy)))


@pytest.mark.parametrize(
    "index, expected",
    [
        ({"build": "py311_0"}, "3.11"),
        ({"build": "py310h1a2b3c_0"}, "3.10"),
        ({"build": "0", "depends": ["python 3.12.* *_cpython"]}, "3.12"),
        ({"build": "0", "depends": ["python >=3.12,<3.13.0a0"]}, "3.12"),
        ({"depends": ["python >=3.12.1, <3.13"]}, "3.12"),
        ({"depends": ["python ==3.12.*"]}, "3.12"),
        ({"depends": ["python >=3.12"]}, ""),
        ({"depends": ["python >=3.12,<3.14.0a0"]}, ""),
        ({"depends": ["python 3.12,<3.14"]}, ""),
        ({"depends": ["python <3.12"]}, ""),
        ({"depends": ["python >=3.12,<3.13|>=3.13"]}, ""),
        ({"depends": ["python_abi 3.12.* *_cp312"]}, ""),
        ({"build": "0"}, ""),
    ],
)
def test_python_tag_from_index(index, expected):
    assert vcr.python_tag_from_index(index) == expected


_PYTHON_REQUIREMENT_CASES = [
    ("python >=3.13", False),
    ("python <3.12", False),
    ("python >3.12", True),
    ("python <=3.12", True),
    ("python <=3.11.99", False),
    ("python !=3.12", True),
    ("python !=3.12.*", False),
    ("python ==3.12.*", True),
    ("python ==3.12.*,!=3.12", False),
    ("python =3.12", True),
    ("python =3.12.2", True),
    ("python 3.12.*", True),
    ("python 3.12", True),
    ("python 3.11.*|3.12.* *_cpython", True),
    ("python ~=3.12", True),
    ("python ~=3.12.2", True),
    ("python ~=3.13", False),
    ("python >=3.13|<3.12", False),
    ("python >=3.13|>=3.12.2,<3.13", True),
    ("python >=3.12.2,<3.12.3", True),
    ("python >3.12.2,<3.12.3", False),
    ("python >=3.12.2,!=3.12.2,<3.12.3", False),
    ("python >=3.12.1000000,<3.13", True),
    ("python >=3.12.2,<3.13", True),
    ("python >=3.12,<3.13.0a0", True),
    ("python >=3.12.0a0,<3.13.0a0", True),
    ("python >=3.13.0a0", False),
    ("python =3.12.0a0", False),
    ("python <3.12.0a0", False),
    ("python <3.12.1a0,>3.12", False),
    ("python >=3.12.1a0,<3.12.2", True),
    ("python >=3.10", True),
    ("python *", True),
    ("python", True),
]


@pytest.mark.parametrize("requirement,allowed", _PYTHON_REQUIREMENT_CASES)
def test_python_requirements_admit_a_stable_patch(requirement, allowed):
    index = {"build": "py312_0", "depends": [requirement]}
    if allowed:
        assert vcr.python_tag_from_index(index) == "3.12"
    else:
        with pytest.raises(ValueError, match="Conflicting"):
            vcr.python_tag_from_index(index)


@pytest.mark.parametrize(
    "requirements,allowed",
    [
        (["python >=3.12.2", "python <=3.12.1"], False),
        (["python 3.12.*", "python !=3.12.*"], False),
        (["python =3.12", "python !=3.12"], True),
        (["python >=3.12.2,<3.12.5", "python !=3.12.2,!=3.12.3,!=3.12.4"], False),
        (["python <3.12.3|>=3.13", "python >=3.12.3,<3.13"], False),
    ],
)
def test_repeated_python_requirements_are_satisfied_jointly(requirements, allowed):
    index = {"build": "py312_0", "depends": requirements}
    if allowed:
        assert vcr.python_tag_from_index(index) == "3.12"
    else:
        with pytest.raises(ValueError, match="Conflicting"):
            vcr.python_tag_from_index(index)


@pytest.mark.parametrize(
    "requirement",
    [
        "python >=3.12,",
        "python >=3.12||<3.13",
        "python (>=3.12,<3.13)|3.14.*",
        "python ^3[.]12.*$",
        "python >=1!3.12",
        "python ==3.12.0+local",
        "python >=3.12.0dev0",
        "python >=3.12.0post1",
        "python 3.*.2",
        "python~=3.12",
        "python[version='3.12.*']",
    ],
)
def test_unsupported_python_requirements_fail_closed(requirement):
    with pytest.raises(ValueError, match="Unsupported Python requirement syntax"):
        vcr.python_tag_from_index({"build": "py312_0", "depends": [requirement]})


@pytest.mark.parametrize("dependencies", ["python >=3.13", {"python": ">=3.13"}, [None]])
def test_malformed_dependencies_cannot_bypass_python_requirements(dependencies):
    with pytest.raises(ValueError, match="'depends' must be a list"):
        vcr.python_tag_from_index({"build": "py312_0", "depends": dependencies})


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


def _compress_zstd(data):
    try:
        from compression import zstd
    except ImportError:
        import zstandard

        return zstandard.ZstdCompressor().compress(data)
    return zstd.compress(data)


@pytest.mark.skipif(not _zstd_available(), reason="no zstandard backend available")
def test_read_index_json_roundtrip(tmp_path):
    got = archive.read_release_index(str(_write_release_archive(tmp_path, extension=".conda")))
    assert got["subdir"] == "win-64"
    assert vcr.python_tag_from_index(got) == "3.12"


@pytest.mark.skipif(not _zstd_available(), reason="no zstandard backend available")
def test_read_index_json_rejects_multiple_info_payloads(tmp_path):
    import zipfile

    conda_path = tmp_path / "ambiguous.conda"
    with zipfile.ZipFile(conda_path, "w") as container:
        container.writestr("info-first.tar.zst", b"first")
        container.writestr("info-second.tar.zst", b"second")

    with pytest.raises(ValueError, match="exactly one info-.*found 2"):
        archive.read_release_index(str(conda_path))


def test_index_json_must_be_an_object():
    with pytest.raises(ValueError, match="must contain a JSON object"):
        archive._require_index_object([], "package.conda")


@pytest.mark.parametrize("value", [None, 123, "", " 1.13.0", "1.13.0 "])
def test_required_index_fields_must_be_trimmed_strings(value):
    with pytest.raises(ValueError, match="must be a non-empty, trimmed string"):
        archive._required_index_string({"version": value}, "version", "package.conda")


def test_stdlib_zstd_data_error_does_not_fall_back(monkeypatch):
    class CorruptFrameError(Exception):
        pass

    compression = types.ModuleType("compression")
    compression.zstd = types.SimpleNamespace(
        ZstdFile=lambda *_args, **_kwargs: (_ for _ in ()).throw(
            CorruptFrameError("corrupt frame")
        ),
        DecompressionParameter=types.SimpleNamespace(window_log_max=100),
        ZstdError=CorruptFrameError,
    )
    fallback = types.ModuleType("zstandard")
    fallback.ZstdDecompressor = lambda: (_ for _ in ()).throw(
        AssertionError("third-party fallback must not run after a data error")
    )
    monkeypatch.setitem(sys.modules, "compression", compression)
    monkeypatch.setitem(sys.modules, "zstandard", fallback)

    with pytest.raises(ValueError, match="corrupt frame") as caught:
        archive.decompress_index(b"not zstd")
    assert isinstance(caught.value.__cause__, CorruptFrameError)


def test_zstd_missing_backends_raise_clear_error(monkeypatch):
    real_import = __import__

    def _missing_backends(name, *args, **kwargs):
        if name in {"compression", "zstandard"}:
            raise ImportError(f"blocked {name}")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr("builtins.__import__", _missing_backends)

    with pytest.raises(RuntimeError, match="reading .conda.*requires"):
        archive.decompress_index(b"data")


class _FakeAnacondaApi:
    def __init__(self, distributions):
        self.distributions = distributions
        self.calls = []
        self.fail_add_after_apply = None
        self.fail_remove_after_apply = None

    def distribution(self, owner, package, version, basename):
        self.calls.append(("distribution", owner, package, version, basename))
        metadata = self.distributions[basename]
        return {**metadata, "labels": list(metadata["labels"])}

    def add_channel(self, label, owner, *, package, version, filename):
        self.calls.append(("add", label, owner, package, version, filename))
        labels = self.distributions[filename]["labels"]
        if label not in labels:
            labels.append(label)
        if filename == self.fail_add_after_apply:
            raise RuntimeError("simulated add failure after server update")

    def remove_channel(self, label, owner, *, package, version, filename):
        self.calls.append(("remove", label, owner, package, version, filename))
        labels = self.distributions[filename]["labels"]
        if label in labels:
            labels.remove(label)
        if (label, filename) == self.fail_remove_after_apply:
            raise RuntimeError("simulated remove failure after server update")


def _distribution(subdir, filename, version="1.13.0"):
    return promoter.Distribution(
        path=Path(filename),
        package="mssql-python",
        version=version,
        basename=f"{subdir}/{filename}",
        sha256=(filename.encode().hex() + "0" * 64)[:64],
    )


_STAGING = "main_staging_123"


def _api_for(distributions, labels=(_STAGING,)):
    return _FakeAnacondaApi(
        {
            distribution.basename: {
                "basename": distribution.basename,
                "sha256": distribution.sha256,
                "labels": list(labels),
            }
            for distribution in distributions
        }
    )


def _promote(api, distributions, *, staging=_STAGING, version="1.13.0"):
    return promoter.promote(
        api,
        "microsoft",
        staging,
        "main",
        version,
        distributions,
        verify_attempts=1,
        delay_seconds=0,
    )


def test_verify_distribution_uses_full_subdir_basename_and_requires_sha_and_label():
    distribution = _distribution("win-64", "mssql-python-1.13.0-py312_0.conda")
    api = _api_for([distribution])

    labels = promoter.verify_distribution(api, "microsoft", distribution, required_label=_STAGING)

    assert labels == {_STAGING}
    assert api.calls[-1][-1] == distribution.basename

    api.distributions[distribution.basename]["sha256"] = "bad"
    with pytest.raises(RuntimeError, match="no valid SHA-256"):
        promoter.verify_distribution(api, "microsoft", distribution)


def test_promote_verifies_all_files_then_cleans_staging_label():
    distributions = [
        _distribution("win-64", "mssql-python-1.13.0-py312_0.conda"),
        _distribution("linux-64", "mssql-python-1.13.0-py313_0.conda"),
    ]
    api = _api_for(distributions)

    _promote(api, distributions)

    assert all(api.distributions[item.basename]["labels"] == ["main"] for item in distributions)
    assert [call[0] for call in api.calls].count("add") == 2
    assert [call[0] for call in api.calls].count("remove") == 2


def test_promote_is_idempotent_after_partial_staging_cleanup():
    first = _distribution("win-64", "mssql-python-1.13.0-py312_0.conda")
    second = _distribution("linux-64", "mssql-python-1.13.0-py313_0.conda")
    api = _api_for([first, second], labels=(_STAGING, "main"))
    api.distributions[first.basename]["labels"] = ["main"]

    _promote(api, [first, second])

    assert api.distributions[first.basename]["labels"] == ["main"]
    assert api.distributions[second.basename]["labels"] == ["main"]
    assert not any(call[0] == "add" for call in api.calls)


def test_promote_recovers_matching_file_left_on_old_staging_label():
    distribution = _distribution("linux-64", "mssql-python-1.13.0-py313_0.conda")
    api = _api_for([distribution], labels=("main_staging_old",))

    _promote(api, [distribution], staging=_STAGING)

    assert api.distributions[distribution.basename]["labels"] == ["main_staging_old", "main"]
    add_labels = [call[1] for call in api.calls if call[0] == "add"]
    assert add_labels == [_STAGING, "main"]


def test_promote_accepts_ambiguous_add_failure_when_label_landed():
    first = _distribution("win-64", "mssql-python-1.13.0-py312_0.conda")
    second = _distribution("linux-64", "mssql-python-1.13.0-py313_0.conda")
    api = _api_for([first, second])
    api.fail_add_after_apply = second.basename

    _promote(api, [first, second])

    assert all(api.distributions[item.basename]["labels"] == ["main"] for item in (first, second))


def test_promote_accepts_ambiguous_staging_cleanup_when_label_was_removed():
    distribution = _distribution("linux-64", "mssql-python-1.13.0-py313_0.conda")
    api = _api_for([distribution])
    api.fail_remove_after_apply = (_STAGING, distribution.basename)

    _promote(api, [distribution])

    assert api.distributions[distribution.basename]["labels"] == ["main"]


@pytest.mark.parametrize("rollback_reply_lost", [False, True])
def test_promote_rolls_back_partial_label_promotion(rollback_reply_lost):
    first = _distribution("win-64", "mssql-python-1.13.0-py312_0.conda")
    second = _distribution("linux-64", "mssql-python-1.13.0-py313_0.conda")
    api = _api_for([first, second])
    api.fail_add_after_apply = second.basename
    if rollback_reply_lost:
        api.fail_remove_after_apply = ("main", second.basename)

    original_distribution = api.distribution
    hide_target_once = {second.basename}

    def fail_second_target_verification(owner, package, version, basename):
        metadata = original_distribution(owner, package, version, basename)
        if basename in hide_target_once and "main" in metadata["labels"]:
            hide_target_once.remove(basename)
            metadata["labels"].remove("main")
        return metadata

    api.distribution = fail_second_target_verification

    with pytest.raises(RuntimeError, match="rollback of newly added target labels was attempted"):
        _promote(api, [first, second])

    assert all(api.distributions[item.basename]["labels"] == [_STAGING] for item in (first, second))


def test_rollback_never_removes_unattempted_or_preexisting_target_labels():
    previous = _distribution("win-64", "previous.conda")
    failed = _distribution("linux-64", "failed.conda")
    untouched = _distribution("osx-64", "untouched.conda")
    api = _api_for([previous, failed, untouched])
    api.distributions[previous.basename]["labels"].append("main")
    original_distribution = api.distribution
    hide_target_once = {failed.basename}

    def hide_failed_add(owner, package, version, basename):
        metadata = original_distribution(owner, package, version, basename)
        if basename in hide_target_once and "main" in metadata["labels"]:
            hide_target_once.remove(basename)
            metadata["labels"].remove("main")
        return metadata

    api.distribution = hide_failed_add
    with pytest.raises(RuntimeError, match="rollback"):
        _promote(api, [previous, failed, untouched])

    removed = [call[-1] for call in api.calls if call[:2] == ("remove", "main")]
    assert removed == [failed.basename]
    assert api.distributions[previous.basename]["labels"] == [_STAGING, "main"]
    assert api.distributions[untouched.basename]["labels"] == [_STAGING]


@pytest.mark.parametrize("next_version", ["1.13.0", "1.14.0"])
def test_retry_after_rollback_preserves_other_staging_labels(next_version):
    distribution = _distribution("win-64", "package.conda")
    api = _api_for([distribution], labels=(_STAGING, "main_staging_124"))
    original_read = api.distribution
    fail_a_once = [True]

    def fail_target_verification_once(owner, package, version, basename):
        metadata = original_read(owner, package, version, basename)
        if fail_a_once[0] and "main" in metadata["labels"]:
            fail_a_once[0] = False
            metadata["labels"].remove("main")
        return metadata

    api.distribution = fail_target_verification_once
    with pytest.raises(RuntimeError, match="rollback"):
        _promote(api, [distribution], staging=_STAGING)
    assert "main" not in api.distributions[distribution.basename]["labels"]
    next_distribution = distribution
    if next_version != "1.13.0":
        next_distribution = _distribution("win-64", "next.conda", version=next_version)
        api.distributions.update(
            _api_for([next_distribution], labels=("main_staging_124",)).distributions
        )
    _promote(api, [next_distribution], staging="main_staging_124", version=next_version)
    expected = [_STAGING, "main"] if next_distribution is distribution else ["main"]
    assert api.distributions[next_distribution.basename]["labels"] == expected


def test_promote_rejects_wrong_release_version_before_api_mutation():
    distribution = _distribution("linux-64", "mssql-python-9.9.9-py313_0.conda", version="9.9.9")
    api = _api_for([distribution])

    with pytest.raises(ValueError, match="do not match expected"):
        _promote(api, [distribution])

    assert api.calls == []


@pytest.mark.parametrize(
    "field,value,message",
    [
        ("sha256", None, "no valid SHA-256"),
        ("sha256", "0" * 64, "SHA-256 mismatch"),
        ("basename", "same.conda", "basename"),
        ("basename", "../win-64/same.conda", "basename"),
        ("labels", None, "labels list"),
        ("labels", "main", "labels list"),
        ("labels", [123], "labels list"),
        ("labels", ["main_staging_1"], "missing required label"),
    ],
)
def test_remote_identity_checksum_and_labels_fail_closed(field, value, message):
    distribution = _distribution("win-64", "same.conda")
    api = _api_for([distribution])
    metadata = api.distributions[distribution.basename]
    metadata[field] = value
    api.distribution = lambda *_args: metadata
    with pytest.raises(RuntimeError, match=message):
        promoter.verify_distribution(api, "microsoft", distribution, required_label="main")


def test_same_filename_on_different_platforms_is_not_a_duplicate():
    distributions = [
        _distribution("win-64", "same.conda"),
        _distribution("linux-64", "same.conda"),
    ]
    api = _api_for(distributions)
    _promote(api, distributions)
    assert {call[-1] for call in api.calls} == {"win-64/same.conda", "linux-64/same.conda"}


_INVALID_PUBLICATION_SCOPES = [
    ("../org", _STAGING, "main"),
    ("microsoft", "", "main"),
    ("microsoft", _STAGING, "../main"),
    ("microsoft", "main", "main"),
    ("microsoft", "main", "stable"),
    ("microsoft", "stable", "main"),
    ("microsoft", "main", _STAGING),
    ("microsoft", _STAGING, "stable"),
    ("microsoft", "main_staging_", "main"),
    ("microsoft", "main_staging_old", "main"),
    ("microsoft", "main_staging_123_extra", "main"),
    ("microsoft", "main_staging_123\n", "main"),
    ("microsoft", "releaseX1_staging_123", "release.1"),
    ("microsoft", f"{_STAGING}_staging_456", _STAGING),
]


@pytest.mark.parametrize("owner,staging,target", _INVALID_PUBLICATION_SCOPES)
@pytest.mark.parametrize("operation", [promoter.promote, promoter.cleanup_staging])
def test_invalid_publication_scope_fails_before_any_remote_read(owner, staging, target, operation):
    distribution = _distribution("win-64", "package.conda")
    api = _api_for([distribution])
    with pytest.raises(ValueError):
        operation(api, owner, staging, target, "1.13.0", [distribution])
    assert api.calls == []


def test_empty_and_duplicate_promotion_inputs_are_rejected():
    distribution = _distribution("win-64", "package.conda")
    with pytest.raises(ValueError, match="No Conda distributions"):
        promoter.validate_release_input("1.13.0", [])
    with pytest.raises(ValueError, match="Duplicate distribution"):
        promoter.validate_release_input("1.13.0", [distribution, distribution])


def test_partial_upload_cannot_start_public_label_promotion():
    first = _distribution("win-64", "first.conda")
    absent = _distribution("linux-64", "absent.conda")
    api = _api_for([first])
    with pytest.raises(KeyError):
        _promote(api, [first, absent])
    assert not any(call[0] == "add" for call in api.calls)


@pytest.fixture
def cleanup_not_found(monkeypatch):
    class NotFound(Exception):
        pass

    errors = types.ModuleType("binstar_client.errors")
    errors.NotFound = NotFound
    monkeypatch.setitem(sys.modules, "binstar_client.errors", errors)
    return NotFound


@pytest.mark.parametrize("reply_lost", [False, True])
def test_failed_upload_cleanup_preserves_public_and_other_staging_labels(
    cleanup_not_found, reply_lost
):
    first = _distribution("win-64", "same.conda")
    absent = _distribution("linux-64", "same.conda")
    api = _api_for([first], labels=(_STAGING, "main", "another_build"))
    if reply_lost:
        api.fail_remove_after_apply = (_STAGING, first.basename)
    original_read = api.distribution

    def read(owner, package, version, basename):
        if basename == absent.basename:
            raise cleanup_not_found("upload never landed")
        return original_read(owner, package, version, basename)

    api.distribution = read
    promoter.cleanup_staging(
        api, "microsoft", _STAGING, "main", "1.13.0", [first, absent], verify_attempts=1
    )
    assert api.distributions[first.basename]["labels"] == ["main", "another_build"]
    assert [call for call in api.calls if call[0] != "distribution"] == [
        ("remove", _STAGING, "microsoft", first.package, first.version, first.basename)
    ]


@pytest.mark.parametrize("failure", ["checksum", "identity", "timeout", "remove"])
def test_cleanup_reports_failures_but_continues_other_verified_files(cleanup_not_found, failure):
    failed = _distribution("win-64", "failed.conda")
    good = _distribution("linux-64", "good.conda")
    api = _api_for([failed, good], labels=(_STAGING, "main"))
    if failure == "checksum":
        api.distributions[failed.basename]["sha256"] = "0" * 64
    elif failure == "identity":
        api.distributions[failed.basename]["basename"] = "wrong/failed.conda"
    elif failure == "timeout":
        original_read = api.distribution

        def read(owner, package, version, basename):
            if basename == failed.basename:
                raise TimeoutError("metadata unavailable")
            return original_read(owner, package, version, basename)

        api.distribution = read
    else:
        original_remove = api.remove_channel

        def remove(*args, **kwargs):
            if kwargs["filename"] == failed.basename:
                raise TimeoutError("remove did not reach server")
            original_remove(*args, **kwargs)

        api.remove_channel = remove
    with pytest.raises(RuntimeError, match="Staging cleanup incomplete.*failed.conda") as caught:
        promoter.cleanup_staging(
            api, "microsoft", _STAGING, "main", "1.13.0", [failed, good], verify_attempts=1
        )
    assert "(1 files)" in caught.value._cli_message and _STAGING in caught.value._cli_message
    assert "--cleanup-staging" in caught.value._cli_message
    assert api.distributions[failed.basename]["labels"] == [_STAGING, "main"]
    assert api.distributions[good.basename]["labels"] == ["main"]
    assert not any(call[0] == "add" or call[:2] == ("remove", "main") for call in api.calls)


@pytest.mark.parametrize("target", ["main", "stable", "release.1"])
@pytest.mark.parametrize("operation", [promoter.promote, promoter.cleanup_staging])
def test_generated_staging_scope_recovers_idempotently(cleanup_not_found, target, operation):
    distribution = _distribution("win-64", "package.conda")
    staging = f"{target}_staging_900"
    retained = {"main", "stable", target, f"{target}_staging_901"}
    api = _api_for([distribution], labels=[staging, *sorted(retained)])
    for _ in range(2):
        operation(api, "microsoft", staging, target, "1.13.0", [distribution], verify_attempts=1)
        assert set(api.distributions[distribution.basename]["labels"]) == retained
    assert [call for call in api.calls if call[0] != "distribution"] == [
        (
            "remove",
            staging,
            "microsoft",
            distribution.package,
            distribution.version,
            distribution.basename,
        )
    ]


@pytest.mark.parametrize("success_on_last_attempt", [True, False])
def test_eventual_consistency_retry_count_and_delay_are_bounded(
    monkeypatch, success_on_last_attempt
):
    attempts, delays = [], []
    monkeypatch.setattr(promoter.time, "sleep", delays.append)

    def verify():
        attempts.append(1)
        if success_on_last_attempt and len(attempts) == 3:
            return {"main"}
        raise TimeoutError("metadata request timed out")

    if success_on_last_attempt:
        assert promoter._verify_with_retry(verify, "metadata", attempts=3, delay_seconds=5) == {
            "main"
        }
    else:
        with pytest.raises(TimeoutError):
            promoter._verify_with_retry(verify, "metadata", attempts=3, delay_seconds=5)
    assert len(attempts) == 3
    assert delays == [5, 5]


def test_rollback_failure_is_reported_and_does_not_erase_prior_good_membership():
    previous = _distribution("win-64", "previous.conda")
    failed = _distribution("linux-64", "failed.conda")
    api = _api_for([previous, failed])
    api.distributions[previous.basename]["labels"].append("main")
    original_read = api.distribution
    hide_target_once = {failed.basename}

    def fail_verification(owner, package, version, basename):
        metadata = original_read(owner, package, version, basename)
        if basename in hide_target_once and "main" in metadata["labels"]:
            hide_target_once.remove(basename)
            metadata["labels"].remove("main")
        return metadata

    def fail_remove(*_args, **_kwargs):
        raise TimeoutError("rollback did not reach server")

    api.distribution = fail_verification
    api.remove_channel = fail_remove
    with pytest.raises(
        RuntimeError, match="Rollback errors.*rollback did not reach server"
    ) as caught:
        _promote(api, [previous, failed])
    assert "(1 rollback errors)" in caught.value._cli_message
    assert _STAGING in caught.value._cli_message
    assert "rollback did not reach server" not in caught.value._cli_message
    assert "main" in api.distributions[previous.basename]["labels"]
    assert "main" in api.distributions[failed.basename]["labels"]


def test_interrupted_promotion_is_recoverable_but_not_atomic():
    first = _distribution("win-64", "first.conda")
    second = _distribution("linux-64", "second.conda")
    api = _api_for([first, second])
    original_add = api.add_channel

    def interrupt_after_add(*args, **kwargs):
        original_add(*args, **kwargs)
        raise KeyboardInterrupt("simulated process interruption")

    api.add_channel = interrupt_after_add
    with pytest.raises(KeyboardInterrupt):
        _promote(api, [first, second])
    assert "main" in api.distributions[first.basename]["labels"]
    assert "main" not in api.distributions[second.basename]["labels"]
    api.add_channel = original_add
    _promote(api, [first, second])
    assert all(api.distributions[item.basename]["labels"] == ["main"] for item in (first, second))


def _write_release_archive(
    tmp_path, *, folder="win-64", extension=".tar.bz2", payload=b"canonical payload", **overrides
):
    directory = tmp_path / folder
    directory.mkdir(exist_ok=True)
    index = {
        "name": "mssql-python",
        "version": "1.13.0",
        "build": "py312_0",
        "subdir": folder,
        "depends": ["python >=3.12,<3.13.0a0"],
        **overrides,
    }
    path = directory / f"{index['name']}-{index['version']}-{index['build']}{extension}"
    data = json.dumps(index).encode()
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w" if extension == ".conda" else "w:bz2") as contents:
        member = tarfile.TarInfo("info/index.json")
        member.size = len(data)
        contents.addfile(member, io.BytesIO(data))
    if extension == ".conda":
        compress = _compress_zstd
        payload_tar = io.BytesIO()
        with tarfile.open(fileobj=payload_tar, mode="w") as archive:
            member = tarfile.TarInfo("payload-marker.txt")
            member.size = len(payload)
            archive.addfile(member, io.BytesIO(payload))
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr("metadata.json", json.dumps({"conda_pkg_format_version": 2}))
            archive.writestr(f"info-{path.stem}.tar.zst", compress(buffer.getvalue()))
            archive.writestr(f"pkg-{path.stem}.tar.zst", compress(payload_tar.getvalue()))
    else:
        path.write_bytes(buffer.getvalue())
    return path


@pytest.mark.parametrize(
    "metadata",
    [{"name": "unexpected"}, {"version": ""}, {"subdir": "../win-64"}],
)
def test_untrusted_local_metadata_is_rejected(tmp_path, metadata):
    path = _write_release_archive(tmp_path, **metadata)
    with pytest.raises(ValueError):
        promoter.distribution_from_path(path)


@pytest.mark.parametrize("field", ["name", "version", "subdir"])
@pytest.mark.parametrize("value", [None, True, 123, "", " {value}", "{value} "])
def test_promoter_rejects_normalized_metadata_before_client(tmp_path, monkeypatch, field, value):
    canonical = {"name": "mssql-python", "version": _MP_VER, "subdir": "win-64"}
    malformed = value.format(value=canonical[field]) if isinstance(value, str) else value
    path = _write_release_archive(tmp_path, **{field: malformed})
    normalized = {**canonical, field: str(malformed).strip()}
    directory = tmp_path / normalized["subdir"]
    directory.mkdir(exist_ok=True)
    path = path.rename(directory / f"{normalized['name']}-{normalized['version']}-py312_0.tar.bz2")
    monkeypatch.setitem(sys.modules, "binstar_client.utils", None)
    for mode in ([], ["--check-local-only"], ["--cleanup-staging"]):
        with pytest.raises(ValueError, match=f"field '{field}'.*trimmed string"):
            _promoter_main(
                [
                    "--owner",
                    "microsoft",
                    "--staging-label",
                    _STAGING,
                    "--target-label",
                    "main",
                    "--expected-version",
                    normalized["version"],
                    *mode,
                    str(path),
                ]
            )


@pytest.mark.parametrize("extension", [".tar.bz2", ".conda"])
@pytest.mark.parametrize("renamed", [False, True])
def test_local_preflight_requires_canonical_archive_basename(
    tmp_path, monkeypatch, extension, renamed
):
    if extension == ".conda" and not _zstd_available():
        pytest.skip("no zstandard backend available")
    paths = [
        _write_release_archive(tmp_path, folder=subdir, extension=extension)
        for subdir in ("win-64", "linux-64")
    ]
    if renamed:
        paths[1] = paths[1].rename(paths[1].with_name("renamed" + extension))
        if extension == ".conda":
            with zipfile.ZipFile(paths[1]) as archive:
                entries = [(info.filename, archive.read(info)) for info in archive.infolist()]
            with zipfile.ZipFile(paths[1], "w") as archive:
                for name, data in entries:
                    if name.startswith(("info-", "pkg-")):
                        name = f"{name.split('-', 1)[0]}-{paths[1].stem}.tar.zst"
                    archive.writestr(name, data)
        with pytest.raises(ValueError, match="canonical"):
            vcr.collect_packages(str(tmp_path))
        assert _metadata_main(["--root", str(tmp_path)]) == 1
    else:
        assert len(vcr.collect_packages(str(tmp_path))) == 2
    monkeypatch.setattr(
        promoter, "promote", lambda *_args: pytest.fail("local preflight must not publish")
    )
    args = [
        "--owner",
        "microsoft",
        "--staging-label",
        _STAGING,
        "--target-label",
        "main",
        "--expected-version",
        _MP_VER,
        "--check-local-only",
        *map(str, paths),
    ]
    if renamed:
        with pytest.raises(ValueError, match="canonical"):
            _promoter_main(args)
    else:
        assert _promoter_main(args) == 0
        assert {promoter.distribution_from_path(p).basename for p in paths} == {
            f"{subdir}/mssql-python-1.13.0-py312_0{extension}" for subdir in ("win-64", "linux-64")
        }


@pytest.mark.skipif(not _zstd_available(), reason="no zstandard backend available")
@pytest.mark.parametrize(
    "mutation",
    [
        "missing-pkg",
        "decoy-first-pkg",
        "duplicate-pkg",
        "noncanonical-pkg",
        "noncanonical-info",
        "duplicate-metadata",
        "missing-metadata",
        "extra-member",
        "unsupported-version",
        "boolean-version",
        "non-object-metadata",
    ],
)
def test_conda_container_shape_rejects_before_publication(tmp_path, monkeypatch, mutation):
    path = _write_release_archive(tmp_path, extension=".conda")
    with zipfile.ZipFile(path) as archive:
        entries = [(info.filename, archive.read(info)) for info in archive.infolist()]
    pkg = next(entry for entry in entries if entry[0].startswith("pkg-"))
    if mutation == "missing-pkg":
        entries.remove(pkg)
    elif mutation == "decoy-first-pkg":
        decoy_path = _write_release_archive(
            tmp_path, extension=".conda", payload=b"different audit decoy"
        )
        with zipfile.ZipFile(decoy_path) as archive:
            decoy = archive.read(pkg[0])
        assert decoy != pkg[1]
        entries.insert(0, ("pkg-audit-decoy.tar.zst", decoy))
    elif mutation == "duplicate-pkg":
        entries.append(pkg)
    elif mutation.startswith("noncanonical-"):
        component = mutation.split("-")[1]
        entries = [
            (f"{component}-wrong.tar.zst" if name.startswith(component + "-") else name, data)
            for name, data in entries
        ]
    elif mutation == "duplicate-metadata":
        entries.append(entries[0])
    elif mutation == "missing-metadata":
        entries = [entry for entry in entries if entry[0] != "metadata.json"]
    elif mutation == "extra-member":
        entries.append(("unexpected.txt", b"unexpected"))
    else:
        metadata = {
            "unsupported-version": {"conda_pkg_format_version": 3},
            "boolean-version": {"conda_pkg_format_version": True},
            "non-object-metadata": [],
        }[mutation]
        entries[0] = ("metadata.json", json.dumps(metadata).encode())
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message="Duplicate name", category=UserWarning)
        with zipfile.ZipFile(path, "w") as archive:
            for name, data in entries:
                archive.writestr(name, data)
    assert (
        _metadata_main(
            [
                "--root",
                str(tmp_path),
                "--required-subdirs",
                "win-64",
                "--allowed-subdirs",
                "win-64",
                "--pythons",
                "3.12",
                "--mssql-python-version",
                _MP_VER,
            ]
        )
        == 1
    )
    monkeypatch.setattr(
        promoter, "promote", lambda *_args: pytest.fail("invalid archive must not publish")
    )
    with pytest.raises(ValueError):
        _promoter_main(
            [
                "--owner",
                "microsoft",
                "--staging-label",
                _STAGING,
                "--target-label",
                "main",
                "--expected-version",
                _MP_VER,
                "--check-local-only",
                str(path),
            ]
        )


@pytest.mark.parametrize(
    "build, depends, error",
    [
        ("0", ["python >=3.12,<3.13.0a0", "python >=3.13,<3.14.0a0"], "Conflicting"),
        ("0", ["python >=3.13,<3.14.0a0", "python >=3.12,<3.13.0a0"], "Conflicting"),
        ("py312_0", ["python >=3.13,<3.14.0a0"], "Conflicting"),
        ("py312_0", ["python >=3.12,<3.13.0a0", "python >=3.13,<3.14.0a0"], "Conflicting"),
        ("py312_0", ["python >=3.12", "python_abi 3.13.* *_cp313"], "Conflicting"),
        ("py312_0", ["python_abi 3.12.* *_cp313"], "Conflicting"),
        ("0", ["python ==3.12.*", "python ==3.13.*"], "Conflicting"),
        ("py312_py313_0", ["python 3.12.*"], "Conflicting"),
        ("py313_py312_0", ["python 3.13.*"], "Conflicting"),
        ("py312_py312h123_0", ["python 3.12.*"], ""),
        ("0", ["python 3.12.* *_cpython", "python >=3.12,<3.13.0a0"], ""),
        ("py312_0", ["python >=3.10", "python"], ""),
        ("py312_0", ["python >=3.12,<3.13.0a0", "python_abi 3.12.* *_cp312"], ""),
        ("0", ["python >=3.12", "python"], "no detectable Python tag"),
        ("py312_0", ["python >=3.13"], "Conflicting"),
        ("py312_0", ["python <3.12"], "Conflicting"),
        ("py312_0", ["python >3.12"], ""),
        ("py312_0", ["python >=3.12.2,<3.13"], ""),
        ("py312_0", ["python >=3.13|<3.12"], "Conflicting"),
        ("py312_0", ["python >=3.13|>=3.12.2,<3.13"], ""),
        ("py312_0", ["python >=3.12.2", "python <=3.12.1"], "Conflicting"),
        ("py312_0", ["python !=3.12.*"], "Conflicting"),
        ("py312_0", ["python (>=3.12,<3.13)"], "Unsupported"),
    ],
)
def test_metadata_agreement_across_full_archive_matrix(tmp_path, capsys, build, depends, error):
    for subdir in _ALLOWED:
        for py in _PYTHONS[2:] if subdir == "win-arm64" else _PYTHONS:
            minor = int(py.split(".")[1])
            index = {
                "build": f"py{py.replace('.', '')}_0",
                "depends": [f"python >={py},<3.{minor + 1}.0a0"],
            }
            if (subdir, py) == ("win-64", "3.12"):
                index.update(build=build, depends=depends)
            _write_release_archive(tmp_path, folder=subdir, **index)
    assert len(list(tmp_path.rglob("*.tar.bz2"))) == 28
    assert _metadata_main(
        [
            "--root",
            str(tmp_path),
            "--mssql-python-version",
            _MP_VER,
            "--pythons",
            ",".join(_PYTHONS),
            "--subdir-pythons",
            "win-arm64=3.12,3.13,3.14",
        ]
    ) == bool(error)
    output = capsys.readouterr()
    assert error in output.err if error else "metadata-validated" in output.out


@pytest.mark.parametrize("requirement,allowed", _PYTHON_REQUIREMENT_CASES)
def test_promoter_checks_python_constraints_before_client(
    tmp_path, monkeypatch, requirement, allowed
):
    path = _write_release_archive(tmp_path, depends=[requirement])
    monkeypatch.setitem(sys.modules, "binstar_client.utils", None)
    args = [
        "--owner",
        "microsoft",
        "--staging-label",
        _STAGING,
        "--target-label",
        "main",
        "--expected-version",
        _MP_VER,
        str(path),
    ]
    if allowed:
        assert _promoter_main(["--check-local-only", *args]) == 0
    else:
        for mode in ([], ["--check-local-only"], ["--cleanup-staging"]):
            with pytest.raises(ValueError, match="Conflicting"):
                _promoter_main([*mode, *args])


def test_local_only_cli_needs_no_token_or_api_client(tmp_path, monkeypatch, capsys):
    path = _write_release_archive(tmp_path)
    monkeypatch.delenv("ANACONDA_API_TOKEN", raising=False)
    monkeypatch.setenv("BINSTAR_API_TOKEN", "synthetic-other-token")
    monkeypatch.delenv("SYSTEM_ACCESSTOKEN", raising=False)
    monkeypatch.setitem(sys.modules, "binstar_client.utils", None)
    assert (
        _promoter_main(
            [
                "--owner",
                "microsoft",
                "--staging-label",
                _STAGING,
                "--target-label",
                "main",
                "--expected-version",
                "1.13.0",
                "--check-local-only",
                str(path),
            ]
        )
        == 0
    )
    assert "LOCAL_RELEASE_INPUT_OK" in capsys.readouterr().out


@pytest.mark.parametrize("owner,staging,target", _INVALID_PUBLICATION_SCOPES)
@pytest.mark.parametrize("mode", [[], ["--cleanup-staging"], ["--check-local-only"]])
def test_cli_rejects_invalid_scope_before_client_creation(
    tmp_path, monkeypatch, owner, staging, target, mode
):
    path = _write_release_archive(tmp_path)
    monkeypatch.setitem(sys.modules, "binstar_client.utils", None)
    with pytest.raises(ValueError):
        _promoter_main(
            [
                "--owner",
                owner,
                "--staging-label",
                staging,
                "--target-label",
                target,
                "--expected-version",
                "1.13.0",
                *mode,
                str(path),
            ]
        )


@pytest.mark.parametrize("cleanup", [False, True])
@pytest.mark.parametrize("other_token", [None, "", "synthetic-other-token"])
def test_promotion_cli_uses_bounded_api_requests(tmp_path, monkeypatch, cleanup, other_token):
    path = _write_release_archive(tmp_path)
    requests = []
    clients = []
    monkeypatch.setenv("ANACONDA_API_TOKEN", "synthetic-reviewed-token")
    if other_token is None:
        monkeypatch.delenv("BINSTAR_API_TOKEN", raising=False)
    else:
        monkeypatch.setenv("BINSTAR_API_TOKEN", other_token)
    api = types.SimpleNamespace(
        session=types.SimpleNamespace(request=lambda *args, **kwargs: requests.append(kwargs))
    )
    client = types.ModuleType("binstar_client")
    utils = types.ModuleType("binstar_client.utils")

    def get_server_api(**kwargs):
        clients.append(kwargs)
        return api

    utils.get_server_api = get_server_api
    monkeypatch.setitem(sys.modules, "binstar_client", client)
    monkeypatch.setitem(sys.modules, "binstar_client.utils", utils)
    monkeypatch.setattr(
        promoter,
        "cleanup_staging" if cleanup else "promote",
        lambda api, *_args: api.session.request("GET", "https://api.anaconda.org/example"),
    )
    assert (
        _promoter_main(
            [
                "--owner",
                "microsoft",
                "--staging-label",
                _STAGING,
                "--target-label",
                "main",
                "--expected-version",
                "1.13.0",
                *(["--cleanup-staging"] if cleanup else []),
                str(path),
            ]
        )
        == 0
    )
    assert requests == [{"timeout": (15, 60)}]
    assert clients == [
        {
            "token": "synthetic-reviewed-token",
            "config": {"url": "https://api.anaconda.org", "ssl_verify": True},
        }
    ]


@pytest.mark.parametrize("cleanup", [False, True])
@pytest.mark.parametrize("token", [None, "", " \t "])
def test_publisher_requires_explicit_token_before_client_import(
    tmp_path, monkeypatch, capsys, cleanup, token
):
    path = _write_release_archive(tmp_path)
    if token is None:
        monkeypatch.delenv("ANACONDA_API_TOKEN", raising=False)
    else:
        monkeypatch.setenv("ANACONDA_API_TOKEN", token)
    monkeypatch.setenv("BINSTAR_API_TOKEN", "synthetic-other-token")
    monkeypatch.setitem(sys.modules, "binstar_client.utils", None)
    assert (
        _promoter_cli(
            [
                "--owner",
                "microsoft",
                "--staging-label",
                _STAGING,
                "--target-label",
                "main",
                "--expected-version",
                _MP_VER,
                *(["--cleanup-staging"] if cleanup else []),
                str(path),
            ]
        )
        == 1
    )
    output = capsys.readouterr()
    assert output.out == ""
    assert output.err == (
        "ERROR: ValueError: ANACONDA_API_TOKEN is required for publication or staging recovery.\n"
    )


def test_publication_lock_covers_the_complete_release_stage():
    pipeline = (_ROOT / "OneBranchPipelines" / "conda-release-pipeline.yml").read_text()
    stage = pipeline.split("      - stage: CondaRelease\n", 1)[1]
    configuration, jobs = stage.split("        jobs:\n", 1)
    assert (
        "        ${{ if eq(parameters.publishToConda, true) }}:\n"
        "          lockBehavior: sequential\n"
        "          variables:\n"
        "            - group: 'Anaconda Publishing'\n"
    ) in configuration
    assert pipeline.count("lockBehavior:") == 1
    assert pipeline.count("- group: 'Anaconda Publishing'") == 1
    assert "- job: ValidateConda" in jobs
    assert "- job: PublishConda" in jobs


def test_dry_release_shares_the_official_publisher_without_credentials():
    pipeline = (_ROOT / "OneBranchPipelines" / "conda-release-pipeline.yml").read_text()
    assert "default: false  # Safety: default to a secretless" in pipeline
    assert "OneBranch.NonOfficial" not in pipeline
    guarded_job = pipeline.split("          - job: PublishConda\n", 1)[1]
    assert "            dependsOn: ValidateConda\n" in guarded_job
    assert (
        "              type: releaseJob\n"
        "              isProduction: ${{ parameters.publishToConda }}\n"
    ) in guarded_job
    template = "/OneBranchPipelines/steps/conda-publish-step.yml@self"
    assert pipeline.count(template) == 1
    assert template in guarded_job
    assert "                  publishToConda: ${{ parameters.publishToConda }}" in guarded_job
    assert "path: s" in guarded_job
    assert (
        "WindowsContainerImage: 'onebranch.azurecr.io/windows/ltsc2022/vse2022"
        "@sha256:d627cfbe15f21c34cfde8db6131c39adcc6577fc3b9d504cb4b43bfcef5de87a'"
        in guarded_job.split("            steps:\n", 1)[0]
    )
    assert pipeline.count("task: UsePythonVersion@0") == 1
    publisher = (_ROOT / "OneBranchPipelines" / "steps" / "conda-publish-step.yml").read_text()
    assert (
        "      ${{ if eq(parameters.publishToConda, true) }}:\n"
        "        ANACONDA_API_TOKEN: $(ANACONDA_API_TOKEN)\n"
        "      ${{ else }}:\n"
        "        ANACONDA_API_TOKEN: ''\n"
    ) in publisher
    assert publisher.index("foreach ($audit") < publisher.index("rehearse_auth()")
    assert publisher.index("rehearse_auth()") < publisher.index("Invoke-Anaconda @('upload'")
    assert "Invoke-Anaconda @('upload'" in publisher
    assert "& $pythonExecutable -m eng.conda_tools promote `" in publisher
    assert "--cleanup-staging `" in publisher
    assert "\nstages:" not in publisher and "\njobs:" not in publisher


def test_publisher_runtime_lock_does_not_change_validation_runtime():
    pipeline = (_ROOT / "OneBranchPipelines/conda-release-pipeline.yml").read_text()
    inputs = (_ROOT / "conda/requirements-publish.in").read_text()
    assert "CPython 3.13, Windows x64" in inputs
    assert "'--python-version', '3.13'" in inputs
    assert "versionSpec: '3.12'" in pipeline
    assert "Inspect image Python locations" not in pipeline


def test_publisher_reuses_verified_image_python_without_fallback():
    source = (_ROOT / "OneBranchPipelines/steps/conda-publish-step.yml").read_text(encoding="utf-8")
    bootstrap, publisher = source.split("  - task: PowerShell@2\n")[1:]
    assert "container: windows_build_container\n      commands: restricted" in bootstrap
    assert '\'@ | & $basePython -I - "$baseDirectory"' in bootstrap
    assert "'Programs\\Python\\Python313'" in bootstrap
    assert "sys.version_info[:2] == (3, 13)" in bootstrap
    assert "Publisher lock requires CPython 3.13 Windows x64" in bootstrap
    assert 'sysconfig.get_platform() == "win-amd64"' in bootstrap
    assert "for m in (ssl, venv, encodings, _ssl, ensurepip, et)" in bootstrap
    assert bootstrap.index("PUBLISHER_BASE_STDLIB_OK") < bootstrap.index("-I -m venv")
    assert bootstrap.index("PUBLISHER_VENV_OK") < bootstrap.index("-m pip --isolated install")
    assert "variable=pythonExecutable;isOutput=true;isReadOnly=true" in bootstrap
    assert "MSSQL_CONDA_PUBLISHER_PYTHON: '$(PublisherBootstrap.pythonExecutable)'" in publisher
    assert not re.search(r"^\s+python ", publisher, re.MULTILINE)
    assert "UsePythonVersion" not in source


@pytest.mark.skipif(sys.platform != "win32", reason="Publisher preparation runs on Windows")
@pytest.mark.parametrize("outcome", ["success", "missing", "invalid-runtime"])
def test_publisher_checks_image_before_creating_environment(outcome):
    import os
    import textwrap

    source = (_ROOT / "OneBranchPipelines/steps/conda-publish-step.yml").read_text()
    bootstrap = source.split("  - task: PowerShell@2\n")[1]
    script = textwrap.dedent(bootstrap.split("      script: |\n", 1)[1]).split("$lock =", 1)[0]
    health = script.split("@'\n", 1)[1].split("\n'@ |", 1)[0]
    compile(health, "<publisher-image-check>", "exec")
    result = _run_conda_powershell(
        """
Import-Module Microsoft.PowerShell.Management
function Join-Path {
    param($Path, $ChildPath)
    if ($ChildPath -eq 'python.exe') { return 'mock-python' }
    Microsoft.PowerShell.Management\\Join-Path $Path $ChildPath
}
function Test-Path {
    param($LiteralPath, $PathType)
    if ($PathType -ne 'Leaf') { throw 'Wrong image executable check' }
    return $env:TEST_OUTCOME -ne 'missing'
}
function mock-python {
    $input | Out-Null
    if ($args[0] -ne '-I' -or $args[1] -ne '-' -or
        -not $args[2].EndsWith('\\Programs\\Python\\Python313')) { throw 'Wrong image interpreter arguments' }
    Write-Host 'IMAGE_HEALTH_CHECK'
    $global:LASTEXITCODE = [int]($env:TEST_OUTCOME -eq 'invalid-runtime')
}
""" + script + "\nWrite-Host 'RUNTIME_BOUNDARY'",
        env=dict(os.environ, TEST_OUTCOME=outcome),
    )
    assert ("IMAGE_HEALTH_CHECK" in result.stdout) == (outcome != "missing"), result.stderr
    assert ("RUNTIME_BOUNDARY" in result.stdout) == (outcome == "success")
    assert (result.returncode == 0) == (outcome == "success"), result.stderr
    if outcome != "success":
        assert "No installation or fallback is permitted" in result.stderr


@pytest.mark.skipif(sys.platform != "win32", reason="Publisher interpreter handoff runs on Windows")
@pytest.mark.parametrize("outcome", ["valid", "blank", "outside", "directory"])
def test_publisher_interpreter_output_is_job_owned(tmp_path, outcome):
    import os
    import textwrap

    source = (_ROOT / "OneBranchPipelines/steps/conda-publish-step.yml").read_text()
    start = source.index("        $pythonExecutable = $env:MSSQL_CONDA_PUBLISHER_PYTHON")
    end = source.index("        foreach ($variable in @('PYTHONHOME', 'PYTHONPATH'))")
    script = textwrap.dedent(source[start:end]).replace("$(Agent.TempDirectory)", str(tmp_path))
    path = tmp_path / ("conda-publisher-" + "a" * 32) / "venv" / "Scripts" / "python.exe"
    if outcome == "outside":
        path = tmp_path / "unexpected.exe"
    path.parent.mkdir(parents=True, exist_ok=True)
    if outcome == "directory":
        path.mkdir()
    else:
        path.write_bytes(b"")
    result = _run_conda_powershell(
        script + "\nWrite-Host 'INTERPRETER_ACCEPTED'",
        env=dict(os.environ, MSSQL_CONDA_PUBLISHER_PYTHON="" if outcome == "blank" else str(path)),
    )
    assert (result.returncode == 0) == (outcome == "valid"), result.stdout + result.stderr
    assert ("INTERPRETER_ACCEPTED" in result.stdout) == (outcome == "valid")


@pytest.mark.parametrize("outcome", [401, 403, 500, "network", "accepted"])
def test_rehearsal_auth_rejects_only_401_without_writes(monkeypatch, capsys, outcome):
    import os

    class Unauthorized(Exception):
        pass

    requests = []
    clients = []

    def request(*args, **kwargs):
        requests.append((args, kwargs))
        if outcome == "network":
            raise OSError("network unavailable")
        if outcome != "accepted":
            raise Unauthorized("test response", outcome)
        return {"login": "unexpected"}

    api = types.SimpleNamespace(session=types.SimpleNamespace(request=request))
    # Requests Session.get supplies this default at call time.
    api.user = lambda: api.session.request(
        "GET", "https://api.anaconda.org/user", allow_redirects=True
    )

    def get_server_api(**kwargs):
        clients.append(kwargs)
        return api

    monkeypatch.setitem(sys.modules, "binstar_client", types.ModuleType("binstar_client"))
    monkeypatch.setitem(
        sys.modules, "binstar_client.errors", types.SimpleNamespace(Unauthorized=Unauthorized)
    )
    monkeypatch.setitem(
        sys.modules, "binstar_client.utils", types.SimpleNamespace(get_server_api=get_server_api)
    )
    monkeypatch.setenv("ANACONDA_API_TOKEN", "ambient-must-not-be-used")
    monkeypatch.setenv("BINSTAR_API_TOKEN", "competing-must-not-be-used")
    expected = {
        401: SystemExit,
        403: Unauthorized,
        500: Unauthorized,
        "network": OSError,
        "accepted": RuntimeError,
    }[outcome]
    with pytest.raises(expected) as error:
        promoter.rehearse_auth()
    if outcome == 401:
        assert error.value.code == 1
    assert ("EXPECTED_REHEARSAL_AUTH_REJECTION:" in capsys.readouterr().out) == (outcome == 401)
    assert len(clients) == 1
    token = clients[0]["token"]
    assert re.fullmatch(r"mssql-python-invalid-rehearsal-[0-9a-f]{32}", token)
    assert os.environ["ANACONDA_API_TOKEN"] == token
    assert "BINSTAR_API_TOKEN" not in os.environ
    assert clients[0]["config"] == {"url": "https://api.anaconda.org", "ssl_verify": True}
    assert requests == [
        (("GET", "https://api.anaconda.org/user"), {"timeout": (15, 60), "allow_redirects": False})
    ]


@pytest.mark.skipif(sys.platform != "win32", reason="Publishing task runs on Windows")
@pytest.mark.parametrize(
    "publish,auth_exit", [("True", 0), ("False", 0), ("False", 1), ("False", 7)]
)
def test_rehearsal_never_falls_through_to_publication(publish, auth_exit):
    import textwrap

    source = (_ROOT / "OneBranchPipelines/steps/conda-publish-step.yml").read_text()
    script = source[
        source.index(
            "        if ('${{ parameters.publishToConda }}' -eq 'False')",
            source.index("foreach ($audit"),
        ) : source.index("        # Staged-then-promoted publish:")
    ]
    script = textwrap.dedent(script).replace("${{ parameters.publishToConda }}", publish)
    result = _run_conda_powershell(
        "$pythonExecutable = 'python'\n"
        f"function python {{ Write-Output 'AUTH_PROBE'; $global:LASTEXITCODE = {auth_exit} }}\n"
        + script
        + "\nWrite-Output 'PUBLICATION_BOUNDARY'",
    )
    assert ("AUTH_PROBE" in result.stdout) == (publish == "False")
    assert ("PUBLICATION_BOUNDARY" in result.stdout) == (publish == "True")
    assert (result.returncode == 0) == (publish == "True")


@pytest.mark.skipif(sys.platform != "win32", reason="Publishing task runs on Windows")
@pytest.mark.parametrize("failed_audit", ["", "elf", "pe", "macho"])
def test_publisher_native_audits_fail_closed_before_upload(failed_audit):
    import os
    import textwrap

    source = (_ROOT / "OneBranchPipelines/steps/conda-publish-step.yml").read_text()
    start = source.index("        foreach ($audit in @('elf', 'pe', 'macho'))")
    end = source.index("        # Staged-then-promoted publish:")
    assert source.index("--check-local-only") < start < end < source.index("Invoke-Anaconda @(")
    result = _run_conda_powershell(
        """
$root = 'artifact path with spaces'
$pythonExecutable = 'python'
function python {
    Write-Output ('AUDIT_ARGS:' + (ConvertTo-Json -InputObject @($args) -Compress))
    $global:LASTEXITCODE = [int]($args[2] -eq $env:TEST_FAILED_AUDIT)
}
""" + textwrap.dedent(source[start:end]),
        env=dict(os.environ, TEST_FAILED_AUDIT=failed_audit),
    )
    calls = [
        json.loads(line.removeprefix("AUDIT_ARGS:"))
        for line in result.stdout.splitlines()
        if line.startswith("AUDIT_ARGS:")
    ]
    audits = ["elf", "pe", "macho"]
    expected = audits[: audits.index(failed_audit) + 1] if failed_audit else audits
    assert calls == [
        ["-m", "eng.conda_tools", audit, "--root", "artifact path with spaces"]
        for audit in expected
    ]
    assert (result.returncode != 0) == bool(failed_audit), result.stdout + result.stderr
    if failed_audit:
        assert "native artifact audit failed before upload" in result.stderr


@pytest.mark.skipif(sys.platform != "win32", reason="Publishing task runs on Windows")
@pytest.mark.parametrize(
    "publish,token,other_token",
    [
        ("True", None, "synthetic-other-token"),
        ("True", "", None),
        ("True", " \t ", ""),
        ("True", "synthetic-reviewed-token", None),
        ("True", "synthetic-reviewed-token", "synthetic-other-token"),
        ("False", None, None),
        ("False", "synthetic-reviewed-token", "synthetic-other-token"),
    ],
)
def test_upload_task_uses_only_reviewed_token(tmp_path, token, other_token, publish):
    import os
    import textwrap

    template = (_ROOT / "OneBranchPipelines" / "steps" / "conda-publish-step.yml").read_text()
    start = template.index("        if ('${{ parameters.publishToConda }}' -eq 'False')")
    end = template.index("        if ([string]::IsNullOrWhiteSpace($env:BINSTAR_CONFIG_DIR))")
    guard = textwrap.dedent(template[start:end]).replace(
        "${{ parameters.publishToConda }}", publish
    )
    probe = tmp_path / "inspect_environment.py"
    expected_token = "synthetic-reviewed-token" if publish == "True" else None
    probe.write_text(
        "import os\n"
        'assert "BINSTAR_API_TOKEN" not in os.environ\n'
        f'assert os.environ.get("ANACONDA_API_TOKEN") == {expected_token!r}\n'
        'print("PUBLISHER_TOKEN_OK")\n',
        encoding="utf-8",
    )
    env = dict(os.environ, TEST_PUBLISHER_PYTHON=sys.executable, TEST_PUBLISHER_PROBE=str(probe))
    for name, value in (("ANACONDA_API_TOKEN", token), ("BINSTAR_API_TOKEN", other_token)):
        if value is None:
            env.pop(name, None)
        else:
            env[name] = value
    result = _run_conda_powershell(
        guard + """
$process = Start-Process -FilePath $env:TEST_PUBLISHER_PYTHON `
    -ArgumentList ('"' + $env:TEST_PUBLISHER_PROBE + '"') -NoNewWindow -PassThru
$null = $process.Handle
$process.WaitForExit()
exit $process.ExitCode
""",
        env=env,
    )
    accepted = publish == "False" or bool(token and token.strip())
    assert result.returncode == (0 if accepted else 1), result.stderr
    if accepted:
        assert result.stdout.strip() == "PUBLISHER_TOKEN_OK"
    else:
        assert "ANACONDA_API_TOKEN is not set" in result.stderr
        assert "PUBLISHER_TOKEN_OK" not in result.stdout


@pytest.mark.parametrize("build", ["py312_0", "0"])
def test_metadata_cli_reads_real_archive_and_enforces_requested_matrix(tmp_path, capsys, build):
    _write_release_archive(tmp_path, build=build)
    assert _metadata_main(["--root", str(tmp_path), "--mssql-python-version", "1.13.0"]) == 1
    assert "MISSING" in capsys.readouterr().err
    assert (
        _metadata_main(
            [
                "--root",
                str(tmp_path),
                "--required-subdirs",
                "win-64",
                "--allowed-subdirs",
                "win-64",
                "--pythons",
                "3.12",
                "--mssql-python-version",
                "1.13.0",
            ]
        )
        == 0
    )
    assert "metadata-validated" in capsys.readouterr().out


@pytest.mark.parametrize("corruption", ["zip", "bzip2", "info-zstd"])
def test_metadata_cli_reports_corrupt_archives_without_tracebacks(tmp_path, corruption):
    import subprocess

    if corruption == "info-zstd":
        path = _write_release_archive(tmp_path, extension=".conda")
        with zipfile.ZipFile(path) as package:
            members = [(member.filename, package.read(member)) for member in package.infolist()]
        with zipfile.ZipFile(path, "w") as package:
            for name, data in members:
                package.writestr(
                    name, b"invalid zstandard frame" if name.startswith("info-") else data
                )
    else:
        extension = ".conda" if corruption == "zip" else ".tar.bz2"
        (tmp_path / f"broken{extension}").write_bytes(b"invalid archive")
    with pytest.raises(archive.READ_ERRORS):
        vcr.collect_packages(str(tmp_path))
    result = subprocess.run(
        [sys.executable, "-m", "eng.conda_tools", "validate", "--root", str(tmp_path)],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 1
    assert result.stderr.startswith("ERROR:")
    assert len(result.stderr.splitlines()) == 1
    assert "Traceback" not in result.stderr
    assert "release-ready" not in result.stdout


@pytest.mark.parametrize("boundary", ["collection", "receipt", "installed-inputs"])
@pytest.mark.parametrize(
    "error_type", [*archive.READ_ERRORS, PermissionError, TypeError, AssertionError]
)
def test_metadata_cli_read_errors_are_controlled_without_hiding_bugs(
    tmp_path, monkeypatch, capsys, boundary, error_type
):
    _write_release_archive(tmp_path)
    error = error_type("archive read failed")
    calls = []

    def fail(*_args, **_kwargs):
        calls.append(boundary)
        raise error

    if boundary == "collection":
        monkeypatch.setattr(vcr, "collect_packages", fail)
    elif boundary == "receipt":
        receipt = tmp_path / "rs-transport.json"
        receipt.write_text("{}")
        original = Path.read_text

        def read(path, *args, **kwargs):
            if path == receipt:
                fail()
            return original(path, *args, **kwargs)

        monkeypatch.setattr(Path, "read_text", read)
    else:
        monkeypatch.setattr(vcr.inputs, "validate_installed_inputs", fail)
    args = [
        "--root",
        str(tmp_path),
        "--required-subdirs",
        "win-64",
        "--allowed-subdirs",
        "win-64",
        "--pythons",
        "3.12",
        "--mssql-python-version",
        _MP_VER,
        "--release-versions",
        json.dumps({"mssql-python": _MP_VER, "mssql-python-odbc": "18.6.2.1"}),
    ]
    if error_type in (TypeError, AssertionError):
        with pytest.raises(error_type, match="archive read failed"):
            _metadata_main(args)
    else:
        assert _metadata_main(args) == 1
        output = capsys.readouterr()
        assert output.err == f"ERROR: {error}\n"
        assert "COMPONENT_INPUT_OK" not in output.out and "release-ready" not in output.out
    assert calls == [boundary]


@pytest.mark.parametrize(
    "count, policy, message",
    [
        (0, [], "no conda packages"),
        (33, [], "INCOMPLETE"),
        (34, [], ""),
        (34, ["--mssql-python-version", "wrong"], "!= expected"),
        (34, ["--required-subdirs", ""], "must not be empty"),
        (34, ["--required-subdirs", " , "], "must not be empty"),
        (34, ["--allowed-subdirs", ""], "must not be empty"),
        (34, ["--allowed-subdirs", " , "], "must not be empty"),
        (34, ["--pythons", ""], "must not be empty"),
        (34, ["--pythons", " , "], "must not be empty"),
        (34, ["--allowed-subdirs", "invalid"], "not in allowed set"),
    ],
)
def test_metadata_cli_enforces_full_default_release_policy(
    tmp_path, monkeypatch, capsys, count, policy, message
):
    packages = (
        _healthy_set()
        + [_binding("win-arm64", py) for py in _PYTHONS[2:]]
        + [_binding(subdir, "3.15") for subdir in _ALLOWED]
    )
    assert len(packages) == 34
    monkeypatch.setattr(vcr, "collect_packages", lambda _root: packages[:count])
    assert _metadata_main(["--root", str(tmp_path), *policy]) == (1 if message else 0)
    output = capsys.readouterr()
    assert message in output.err if message else "metadata-validated" in output.out


@pytest.mark.parametrize(
    "option,value",
    [
        ("--required-subdirs", ",".join(_REQUIRED)),
        ("--allowed-subdirs", ",".join(_ALLOWED)),
        ("--pythons", ",".join(_PYTHONS)),
        ("--subdir-pythons", "win-arm64=3.12,3.13,3.14"),
    ],
)
@pytest.mark.parametrize("empty_entry", ["{value},", "{value}, ,3.14"])
def test_metadata_cli_rejects_empty_policy_entries(
    tmp_path, monkeypatch, capsys, option, value, empty_entry
):
    packages = _healthy_set() + [_binding("win-arm64", py) for py in _PYTHONS[2:]]
    monkeypatch.setattr(vcr, "collect_packages", lambda _root: packages)
    assert _metadata_main(["--root", str(tmp_path), option, empty_entry.format(value=value)]) == 1
    assert "must not be empty" in capsys.readouterr().err


def test_metadata_cli_rejects_distinct_builds_in_one_matrix_cell(tmp_path, capsys):
    for subdir in _ALLOWED:
        for py in _PYTHONS[2:] if subdir == "win-arm64" else _PYTHONS:
            _write_release_archive(
                tmp_path,
                folder=subdir,
                build=f"py{py.replace('.', '')}_0",
                depends=[f"python {py}.*"],
            )
    policy = [
        "--root",
        str(tmp_path),
        "--pythons",
        ",".join(_PYTHONS),
        "--subdir-pythons",
        "win-arm64=3.12,3.13,3.14",
    ]
    assert _metadata_main(policy) == 0
    _write_release_archive(tmp_path, build="py312_1")
    assert len(list(tmp_path.rglob("*.tar.bz2"))) == 29
    assert _metadata_main(policy) == 1
    assert "DUPLICATE" in capsys.readouterr().err


def test_staging_recovery_accepts_reply_lost_after_server_mutation():
    distribution = _distribution("win-64", "package.conda")
    api = _api_for([distribution], labels=("old_staging",))
    api.fail_add_after_apply = distribution.basename
    _promote(api, [distribution], staging=_STAGING)
    assert api.distributions[distribution.basename]["labels"] == ["old_staging", "main"]


def test_failed_staging_cleanup_preserves_successful_publication():
    distribution = _distribution("win-64", "package.conda")
    api = _api_for([distribution])

    def timeout_before_remove(*_args, **_kwargs):
        raise TimeoutError("cleanup did not reach server")

    api.remove_channel = timeout_before_remove
    with pytest.raises(RuntimeError, match="Failed to remove staging label") as caught:
        _promote(api, [distribution])
    assert (
        _STAGING in caught.value._cli_message and "'main' must remain" in caught.value._cli_message
    )
    assert api.distributions[distribution.basename]["labels"] == [_STAGING, "main"]


def test_missing_local_archive_and_version_are_rejected(tmp_path):
    with pytest.raises(ValueError, match="does not exist"):
        promoter.distribution_from_path(tmp_path / "missing.conda")
    with pytest.raises(ValueError, match="Expected mssql-python version"):
        promoter.validate_release_input("", [])


@pytest.mark.parametrize("extension", [".conda", ".tar.bz2"])
@pytest.mark.parametrize("index_kind", ["missing", "duplicate", "symlink"])
def test_index_member_must_be_unique_regular_file(tmp_path, monkeypatch, extension, index_kind):
    import zipfile

    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w" if extension == ".conda" else "w:bz2") as contents:
        for _ in range(2 if index_kind == "duplicate" else 1):
            member = tarfile.TarInfo("other.json" if index_kind == "missing" else "info/index.json")
            if index_kind == "symlink":
                member.type = tarfile.SYMTYPE
                member.linkname = "../../outside.json"
            contents.addfile(member)
    path = tmp_path / ("package" + extension)
    if extension == ".conda":
        with zipfile.ZipFile(path, "w") as container:
            container.writestr("metadata.json", json.dumps({"conda_pkg_format_version": 2}))
            container.writestr("info-package.tar.zst", _compress_zstd(buffer.getvalue()))
            container.writestr("pkg-package.tar.zst", b"not read by the metadata reader")
    else:
        path.write_bytes(buffer.getvalue())
    with pytest.raises(ValueError, match="exactly one regular info/index.json"):
        archive.read_release_index(str(path))


@pytest.mark.parametrize("problem", ["success", "missing", "policy"])
def test_promoter_cli_local_preflight(tmp_path, monkeypatch, capsys, problem):
    path = _write_release_archive(tmp_path)
    if problem == "missing":
        path.unlink()
    monkeypatch.setitem(sys.modules, "binstar_client.utils", None)
    args = [
        "--owner",
        "microsoft",
        "--staging-label",
        _STAGING,
        "--target-label",
        "main",
        "--expected-version",
        "9.9.9" if problem == "policy" else _MP_VER,
        "--check-local-only",
        str(path),
    ]
    assert _promoter_cli(args) == (0 if problem == "success" else 1)
    output = capsys.readouterr()
    if problem == "success":
        assert output.out.startswith("LOCAL_RELEASE_INPUT_OK:") and output.err == ""
    else:
        assert output.out == ""
        assert output.err.startswith("ERROR: ValueError:") and len(output.err.splitlines()) == 1


@pytest.mark.parametrize(
    "error_type",
    [
        ValueError,
        RuntimeError,
        ImportError,
        PermissionError,
        TimeoutError,
        tarfile.ReadError,
        zipfile.BadZipFile,
        EOFError,
        KeyError,
        TypeError,
        AssertionError,
        "chained-bug",
    ],
)
def test_promoter_cli_error_boundary(monkeypatch, capsys, error_type):
    error = (
        RuntimeError("outer failure")
        if error_type == "chained-bug"
        else error_type("failure\nsynthetic-secret")
    )
    if error_type == "chained-bug":
        error.__cause__ = TypeError("unexpected bug")

    def fail(_argv):
        raise error

    monkeypatch.setenv("ANACONDA_API_TOKEN", "synthetic-secret")
    monkeypatch.setattr(promoter, "execute", fail)
    with pytest.raises(type(error)):
        promoter.execute(argparse.Namespace())
    if error_type in (KeyError, TypeError, AssertionError, "chained-bug"):
        with pytest.raises(type(error)):
            promoter.cli(argparse.Namespace())
    else:
        assert promoter.cli(argparse.Namespace()) == 1
        output = capsys.readouterr()
        assert output.err.startswith(f"ERROR: {error_type.__name__}:")
        assert len(output.err.splitlines()) == 1 and "synthetic-secret" not in output.err
