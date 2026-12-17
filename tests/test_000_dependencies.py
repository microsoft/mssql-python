"""
Test file for platform-specific dependencies in mssql-python package.
This file tests that all required dependencies are present for the current platform and architecture.
"""

import pytest
import ast
import platform
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

from mssql_python.ddbc_bindings import (
    find_module_path,
    get_interpreter_architecture,
    get_module_architecture,
    normalize_architecture,
)


def test_default_import_does_not_load_optional_feature_dependencies():
    program = """
import builtins
import sys

sys.path.insert(0, sys.argv[1])
original_import = builtins.__import__
optional = {"logging.handlers", "hashlib", "random"}
if sys.platform == "win32":
    optional.add("platform")
requests = []

def observe(name, globals=None, *args, **kwargs):
    if name in optional and globals and globals.get("__name__", "").startswith("mssql_python."):
        requests.append(name)
    return original_import(name, globals, *args, **kwargs)

builtins.__import__ = observe
try:
    import mssql_python
finally:
    builtins.__import__ = original_import
assert not requests, requests
"""
    subprocess.run(
        [sys.executable, "-I", "-c", program, str(Path(__file__).resolve().parents[1])],
        check=True,
    )


def test_native_typing_exports_match_extension() -> None:
    from mssql_python import ddbc_bindings

    declarations = Path(ddbc_bindings.__file__).with_name("_ddbc_types.pyi")
    tree = ast.parse(declarations.read_text(encoding="utf-8"))
    exports = next(
        node.value
        for node in tree.body
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "__all__" for target in node.targets)
    )
    names = ast.literal_eval(exports) + ["_set_odbc_provider", "_get_odbc_driver_path"]
    missing = [name for name in names if not hasattr(ddbc_bindings, name)]
    assert not missing, f"Native declarations missing at runtime: {missing}"


def test_dir_lists_lazy_exports_without_loading_them(monkeypatch):
    import mssql_python

    exports = {"Json", "Vector", "OutputParameter", "InputOutputParameter"}
    for name in exports:
        monkeypatch.delitem(vars(mssql_python), name, raising=False)
    assert exports <= set(dir(mssql_python))
    assert exports.isdisjoint(vars(mssql_python))


@pytest.mark.parametrize("first", ["Json", "Vector", "JsonTVP"])
def test_optional_value_types_load_independently_on_first_use(first):
    program = """
import sys
from types import SimpleNamespace
sys.path.insert(0, sys.argv[1])
import mssql_python as db
from mssql_python import ddbc_bindings as bindings

features = {"mssql_python.json", "mssql_python.vector"}
assert {"Json", "Vector", "OutputParameter", "InputOutputParameter"} <= set(dir(db))
bindings._detect_param_types([None, 42, "plain", b"data"])
plain_table = db.TableValuedParameter("Items", [("id", db.SQL_INTEGER)], [(1,)])
assert plain_table._validate_row((1,), 0) == (1,)
assert features.isdisjoint(sys.modules)
cursor = db.Cursor.__new__(db.Cursor)
cursor.closed = True
if sys.argv[2] == "Json":
    cursor._connection = SimpleNamespace(_converters_generation=0, get_output_converter={}.get)
    cursor._execution_json_output = "objects"
    cursor._column_sql_types = [db.SQL_JSON]
    cursor.description = [("doc", str, None, None, None, None, True)]
    cursor._build_converter_map()
    values = ['{"cold": true}']
    cursor._decode_json_row(values)
    assert values == [{"cold": True}]
    Json = db.json.Json
    assert bindings._detect_param_types([Json("{}")])[0].paramSQLType == db.SQL_JSON
    assert "mssql_python.vector" not in sys.modules
elif sys.argv[2] == "JsonTVP":
    table = db.TableValuedParameter("Documents", [("doc", db.SQL_JSON)], [(None,)])
    assert "mssql_python.json" in sys.modules
    assert "mssql_python.vector" not in sys.modules
    assert table._validate_row((None,), 0) == (None,)
    Json = db.json.Json
    snapshot = Json("{}")
    assert table._validate_row((snapshot,), 1)[0] is snapshot
    another = db.TableValuedParameter("Documents", [("doc", db.SQL_JSON)], [(snapshot,)])
    assert another._validate_row((snapshot,), 0)[0] is snapshot
    assert bindings._detect_param_types([snapshot])[0].paramSQLType == db.SQL_JSON
else:
    Vector = cursor._map_data_type(db.SQL_SS_VECTOR)
    assert Vector is db.vector.Vector
    assert bindings._detect_param_types([Vector([1, 2])])[0].paramSQLType == db.SQL_SS_VECTOR
    assert "mssql_python.json" not in sys.modules
from mssql_python import *
from mssql_python.json import Json as json_type
from mssql_python.vector import Vector as vector_type
assert Json is db.Json is json_type and Vector is db.Vector is vector_type
assert InputOutputParameter(Vector([1])).dimensions == 1
"""
    subprocess.run(
        [sys.executable, "-I", "-c", program, str(Path(__file__).resolve().parents[1]), first],
        check=True,
    )


def test_constant_typing_exports_match_runtime() -> None:
    from mssql_python import constants

    tree = ast.parse(Path(constants.__file__).read_text(encoding="utf-8"))
    declarations = {
        node.target.id
        for block in tree.body
        if isinstance(block, ast.If)
        and isinstance(block.test, ast.Name)
        and block.test.id == "TYPE_CHECKING"
        for node in block.body
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name)
    }
    expected = {
        name
        for name in constants.__all__
        if isinstance(getattr(constants, name), int) and name != "SQL_WMETADATA"
    }
    assert declarations == expected


class DependencyTester:
    """Helper class to test platform-specific dependencies."""

    def __init__(self):
        self.platform_name = platform.system().lower()
        self.raw_architecture = get_interpreter_architecture(self.platform_name)
        self.module_dir = self._get_module_directory()
        self.libs_base_dir = self._get_libs_base_dir()
        self.normalized_arch = self._normalize_architecture()

    def _get_module_directory(self):
        """Get the mssql_python module directory."""
        try:
            import mssql_python

            module_file = mssql_python.__file__
            return Path(module_file).parent
        except ImportError:
            # Fallback to relative path from tests directory
            return Path(__file__).parent.parent / "mssql_python"

    def _get_libs_base_dir(self):
        """Check the required provider, never a stale bundled/source fallback.

        ``GetOdbcLibsBaseDir`` requires this package even when its payload is
        incomplete. Leave missing-file reporting to the dependency assertions.
        """
        import mssql_python_odbc

        return Path(mssql_python_odbc.__file__).parent

    def _normalize_architecture(self):
        """Normalize architecture names for the given platform."""
        arch_lower = self.raw_architecture.lower()

        if self.platform_name == "windows":
            arch_map = {
                "win64": "x64",
                "amd64": "x64",
                "x64": "x64",
                "win32": "x86",
                "x86": "x86",
                "arm64": "arm64",
            }
            return arch_map.get(arch_lower, arch_lower)

        elif self.platform_name == "darwin":
            # For macOS, we use universal2 for distribution
            return "universal2"

        elif self.platform_name == "linux":
            arch_map = {
                "x64": "x86_64",
                "amd64": "x86_64",
                "x86_64": "x86_64",
                "arm64": "arm64",
                "aarch64": "arm64",
            }
            return arch_map.get(arch_lower, arch_lower)

        return arch_lower

    def _detect_linux_distro(self):
        """Detect Linux distribution for driver path selection.

        Mirrors the ``/etc/*-release`` probing in the native ``GetDriverPathCpp``
        so the expected paths agree with what the C++ resolver looks for.
        """
        distro_name = "debian_ubuntu"  # default
        try:
            if Path("/etc/alpine-release").exists():
                distro_name = "alpine"
            elif Path("/etc/redhat-release").exists() or Path("/etc/centos-release").exists():
                distro_name = "rhel"
            elif Path("/etc/SuSE-release").exists() or Path("/etc/SUSE-brand").exists():
                distro_name = "suse"
            else:
                distro_name = "debian_ubuntu"
        except Exception:
            pass  # use default

        return distro_name

    def _driver_version_parts(self):
        """Return ``(major, minor)`` of the bundled msodbcsql driver.

        Derived from ``mssql_python_odbc.__version__`` -- the single source of
        truth for the driver version. If that package is not installed, fall
        back to the native resolver's own filename so the expected paths still
        track whatever the compiled extension actually looks for (rather than a
        hardcoded literal that could silently drift on a version bump).

        Only a missing package triggers the fallback: an installed-but-malformed
        ``__version__`` is surfaced (not swallowed) so a corrupt package fails
        loudly instead of silently masking behind the native resolver.
        """
        try:
            import mssql_python_odbc
        except ImportError:
            import mssql_python.ddbc_bindings as ddbc

            name = os.path.basename(ddbc.GetDriverPathCpp("base"))
            match = re.search(r"(\d+)(?:\.(\d+))?", name)
            if match is None:
                raise AssertionError(
                    f"Could not derive driver version from resolved filename {name!r}"
                )
            return match.group(1), (match.group(2) or "")

        parts = mssql_python_odbc.__version__.split(".")
        if len(parts) < 2:
            raise AssertionError(
                "mssql_python_odbc.__version__ is malformed "
                f"(expected 'major.minor[.patch]', got {mssql_python_odbc.__version__!r})"
            )
        return parts[0], parts[1]

    def _driver_filename(self):
        """Return the msodbcsql driver filename for the current platform.

        Built from the version parts (see :meth:`_driver_version_parts`) so it
        stays in lockstep with the native resolver's ``GetDriverPathCpp``.
        """
        major, minor = self._driver_version_parts()
        if self.platform_name == "windows":
            return f"msodbcsql{major}.dll"
        if self.platform_name == "darwin":
            return f"libmsodbcsql.{major}.dylib"
        if not minor:
            raise AssertionError(
                f"Linux driver filename needs a minor version but none was derived (major={major!r})"
            )
        # Linux embeds the major.minor plus the ELF soname suffix.
        return f"libmsodbcsql-{major}.{minor}.so.2.1"

    def get_expected_dependencies(self):
        """Get expected dependencies for the current platform and architecture."""
        if self.platform_name == "windows":
            dependencies = self._get_windows_dependencies()
        elif self.platform_name == "darwin":
            dependencies = self._get_macos_dependencies()
        elif self.platform_name == "linux":
            dependencies = self._get_linux_dependencies()
        else:
            raise RuntimeError(f"Unsupported platform: {self.platform_name}")

        return [self.libs_base_dir / "libs" / "LICENSING", *dependencies]

    def _get_windows_runtime_dependencies(self):
        """App-local driver CRTs; ARM64 retains its existing vcredist layout."""
        base_path = self.libs_base_dir / "libs" / "windows" / self.normalized_arch
        if self.normalized_arch == "arm64":
            return [base_path / "vcredist" / "msvcp140.dll"]
        names = ["msvcp140.dll", "vcruntime140.dll"]
        if self.normalized_arch == "x64":
            names.append("vcruntime140_1.dll")
        return [base_path / name for name in names]

    def _get_windows_dependencies(self):
        """Get Windows dependencies based on architecture."""
        base_path = self.libs_base_dir / "libs" / "windows" / self.normalized_arch

        dependencies = [
            base_path / self._driver_filename(),
            base_path / "msodbcdiag18.dll",
            base_path / "mssql-auth.dll",
            base_path / "1033" / "msodbcsqlr18.rll",
            base_path / "MICROSOFT_ODBC_DRIVER_FOR_SQL_SERVER_LICENSE.txt",
            *self._get_windows_runtime_dependencies(),
        ]

        return dependencies

    def _get_macos_dependencies(self):
        """Get macOS dependencies for both architectures."""
        dependencies = []

        # macOS uses universal2 binaries, but we need to check both arch directories
        for arch in ["arm64", "x86_64"]:
            base_path = self.libs_base_dir / "libs" / "macos" / arch / "lib"
            dependencies.extend(
                [
                    base_path / self._driver_filename(),
                    base_path / "libodbcinst.2.dylib",
                    base_path / "libltdl.7.dylib",
                    base_path / "MICROSOFT_ODBC_DRIVER_FOR_SQL_SERVER_LICENSE.txt",
                    base_path.parent
                    / "share"
                    / "msodbcsql18"
                    / "resources"
                    / "en_US"
                    / "msodbcsqlr18.rll",
                ]
            )

        return dependencies

    def _get_linux_dependencies(self):
        """Get Linux dependencies based on distribution and architecture."""
        distro_name = self._detect_linux_distro()

        # For Linux, we need to handle the actual runtime architecture
        runtime_arch = self.raw_architecture.lower()
        if runtime_arch in ["x64", "amd64"]:
            runtime_arch = "x86_64"
        elif runtime_arch in ["aarch64"]:
            runtime_arch = "arm64"

        base_path = self.libs_base_dir / "libs" / "linux" / distro_name / runtime_arch / "lib"

        dependencies = [
            base_path / self._driver_filename(),
            base_path / "libodbcinst.so.2",
            base_path / "MICROSOFT_ODBC_DRIVER_FOR_SQL_SERVER_LICENSE.txt",
            base_path.parent / "share" / "resources" / "en_US" / "msodbcsqlr18.rll",
        ]

        return dependencies

    def get_expected_python_extension(self):
        """Get expected Python extension module filename."""
        python_version = f"{sys.version_info.major}{sys.version_info.minor}"

        if self.platform_name == "windows":
            # Windows architecture mapping for wheel names
            if self.normalized_arch == "x64":
                wheel_arch = "amd64"
            elif self.normalized_arch == "x86":
                wheel_arch = "win32"
            elif self.normalized_arch == "arm64":
                wheel_arch = "arm64"
            else:
                wheel_arch = self.normalized_arch

            extension_name = f"ddbc_bindings.cp{python_version}-{wheel_arch}.pyd"
        else:
            # macOS and Linux use .so
            if self.platform_name == "darwin":
                wheel_arch = "universal2"
            else:
                wheel_arch = self.normalized_arch

            extension_name = f"ddbc_bindings.cp{python_version}-{wheel_arch}.so"

        return self.module_dir / extension_name

    def get_expected_driver_path(self):
        platform_name = platform.system().lower()
        normalized_arch = normalize_architecture(platform_name, self.normalized_arch)

        if platform_name == "windows":
            driver_path = (
                Path(self.libs_base_dir)
                / "libs"
                / "windows"
                / normalized_arch
                / self._driver_filename()
            )

        elif platform_name == "darwin":
            driver_path = (
                Path(self.libs_base_dir)
                / "libs"
                / "macos"
                / normalized_arch
                / "lib"
                / self._driver_filename()
            )

        elif platform_name == "linux":
            distro_name = self._detect_linux_distro()
            driver_path = (
                Path(self.libs_base_dir)
                / "libs"
                / "linux"
                / distro_name
                / normalized_arch
                / "lib"
                / self._driver_filename()
            )

        else:
            raise RuntimeError(f"Unsupported platform: {platform_name}")

        driver_path_str = str(driver_path)

        # Check if file exists
        if not driver_path.exists():
            raise RuntimeError(f"ODBC driver not found at: {driver_path_str}")

        return driver_path_str


# Create global instance for use in tests
dependency_tester = DependencyTester()


class TestPlatformDetection:
    """Test platform and architecture detection."""

    def test_platform_detection(self):
        """Test that platform detection works correctly."""
        assert dependency_tester.platform_name in [
            "windows",
            "darwin",
            "linux",
        ], f"Unsupported platform: {dependency_tester.platform_name}"

    def test_architecture_detection(self):
        """Test that architecture detection works correctly."""
        if dependency_tester.platform_name == "windows":
            assert dependency_tester.normalized_arch in [
                "x64",
                "x86",
                "arm64",
            ], f"Unsupported Windows architecture: {dependency_tester.normalized_arch}"
        elif dependency_tester.platform_name == "darwin":
            assert (
                dependency_tester.normalized_arch == "universal2"
            ), f"macOS should use universal2, got: {dependency_tester.normalized_arch}"
        elif dependency_tester.platform_name == "linux":
            assert dependency_tester.normalized_arch in [
                "x86_64",
                "arm64",
            ], f"Unsupported Linux architecture: {dependency_tester.normalized_arch}"

    def test_module_directory_exists(self):
        """Test that the mssql_python module directory exists."""
        assert (
            dependency_tester.module_dir.exists()
        ), f"Module directory not found: {dependency_tester.module_dir}"


class TestDependencyFiles:
    """Test that required dependency files exist."""

    def test_platform_specific_dependencies(self):
        """Test that all platform-specific dependencies exist."""
        dependencies = dependency_tester.get_expected_dependencies()

        missing_dependencies = []
        for dep_path in dependencies:
            if not dep_path.exists():
                missing_dependencies.append(str(dep_path))

        assert not missing_dependencies, (
            f"Missing dependencies for {dependency_tester.platform_name} {dependency_tester.normalized_arch}:\n"
            + "\n".join(missing_dependencies)
        )

    def test_python_extension_exists(self):
        """Test that the Python extension module exists."""
        extension_path = dependency_tester.get_expected_python_extension()

        assert extension_path.exists(), f"Python extension module not found: {extension_path}"

    def test_python_extension_loadable(self):
        """Test that the Python extension module can be loaded."""
        try:
            import mssql_python.ddbc_bindings

            # Test that we can access a basic function
            assert hasattr(mssql_python.ddbc_bindings, "normalize_architecture")
        except ImportError as e:
            pytest.fail(f"Failed to import ddbc_bindings: {e}")


class TestArchitectureSpecificDependencies:
    """Test architecture-specific dependency requirements."""

    @pytest.mark.skipif(
        dependency_tester.platform_name != "windows", reason="Windows-specific test"
    )
    def test_windows_vcredist_dependency(self):
        """Check driver CRTs in the packaged runtime layout, not build inputs."""
        for path in dependency_tester._get_windows_runtime_dependencies():
            assert path.is_file(), f"Windows driver runtime dependency not found: {path}"

    @pytest.mark.skipif(
        dependency_tester.platform_name != "windows", reason="Windows-specific test"
    )
    def test_windows_extension_vcredist_dependency(self):
        """build.bat copies this CRT beside the separate Python extension."""
        path = dependency_tester.module_dir / "msvcp140.dll"
        assert path.is_file(), f"Windows Python extension runtime dependency not found: {path}"

    @pytest.mark.skipif(
        dependency_tester.platform_name != "windows", reason="Windows-specific test"
    )
    def test_windows_auth_dependency(self):
        """Test that Windows builds include authentication library."""
        auth_path = (
            dependency_tester.libs_base_dir
            / "libs"
            / "windows"
            / dependency_tester.normalized_arch
            / "mssql-auth.dll"
        )

        assert auth_path.exists(), f"Windows authentication library not found: {auth_path}"

    @pytest.mark.skipif(dependency_tester.platform_name != "darwin", reason="macOS-specific test")
    def test_macos_universal_dependencies(self):
        """Test that macOS builds include dependencies for both architectures."""
        for arch in ["arm64", "x86_64"]:
            base_path = dependency_tester.libs_base_dir / "libs" / "macos" / arch / "lib"

            msodbcsql_path = base_path / dependency_tester._driver_filename()
            libodbcinst_path = base_path / "libodbcinst.2.dylib"

            assert msodbcsql_path.exists(), f"macOS {arch} ODBC driver not found: {msodbcsql_path}"
            assert (
                libodbcinst_path.exists()
            ), f"macOS {arch} ODBC installer library not found: {libodbcinst_path}"

    @pytest.mark.skipif(dependency_tester.platform_name != "darwin", reason="macOS-specific test")
    def test_macos_driver_load_chain_is_relocatable(self):
        """Ensure the macOS driver's bundled load chain contains no absolute paths.

        Guards against GitHub issue #656. On a fresh Apple Silicon Mac (without
        ``brew install unixodbc``) importing mssql_python fails because the arm64
        ``libmsodbcsql.18.dylib`` shipped in the wheel still hardcodes
        ``/opt/homebrew/lib/libodbcinst.2.dylib`` instead of
        ``@loader_path/libodbcinst.2.dylib``.

        Root cause: ``pybind/configure_dylibs.sh`` only rewrites the dylibs for
        the *build host* architecture (``ARCH=$(uname -m)``). macOS wheels are
        universal2 but built on an x86_64 runner, so only the x86_64 driver gets
        relocated; the arm64 driver ships with Homebrew-absolute dependencies.

        At runtime ``ddbc_bindings`` ``dlopen``s ``libmsodbcsql.18.dylib``
        DIRECTLY (it does not go through the unixODBC driver manager), so this
        test walks exactly that load graph: starting from the driver and
        following only its *bundled* sibling dependencies. Any bundled sibling
        reached via an absolute path would fail to load on a machine without
        Homebrew.

        ``otool -L`` reads Mach-O load commands of any architecture regardless of
        the host, so inspecting BOTH the arm64 and x86_64 drivers lets a single
        x86_64 CI runner catch the arm64-only packaging bug. Non-bundled
        dependencies (system libs under /usr/lib or /System, and the documented
        external openssl prerequisite) are intentionally ignored.
        """
        otool = shutil.which("otool")
        if otool is None:
            pytest.skip("otool not available on this system")

        def direct_bundled_deps(dylib_path, bundled_names):
            """Return (absolute_hits, relocatable_hits) for bundled sibling deps.

            The first line of ``otool -L`` output is the file being inspected and
            the second is the library's own install id (LC_ID_DYLIB); both are
            self-references and are skipped by ignoring deps whose basename equals
            the file's own name.
            """
            result = subprocess.run([otool, "-L", str(dylib_path)], capture_output=True, text=True)
            if result.returncode != 0:
                return None, None

            absolute_hits, relocatable_hits = [], []
            for line in result.stdout.splitlines()[1:]:
                dep = line.strip().split(" (compatibility")[0].strip()
                if not dep:
                    continue
                base = os.path.basename(dep)
                if base == dylib_path.name or base not in bundled_names:
                    continue  # self-reference or a non-bundled/external dependency
                if dep.startswith("/"):
                    absolute_hits.append((base, dep))
                else:
                    relocatable_hits.append(base)
            return absolute_hits, relocatable_hits

        problems = []
        checked_arches = []
        for arch in ["arm64", "x86_64"]:
            lib_dir = dependency_tester.libs_base_dir / "libs" / "macos" / arch / "lib"
            driver = lib_dir / "libmsodbcsql.18.dylib"
            if not driver.exists():
                continue
            checked_arches.append(arch)

            bundled = {p.name: p for p in lib_dir.glob("*.dylib")}

            # Depth-first walk of the driver's bundled load chain (queue.pop() is
            # LIFO). Order does not matter here: we visit every reachable bundled
            # dylib and collect all absolute-path problems regardless of traversal.
            visited, queue = set(), [driver]
            while queue:
                current = queue.pop()
                if current.name in visited:
                    continue
                visited.add(current.name)

                absolute_hits, relocatable_hits = direct_bundled_deps(current, bundled)
                if absolute_hits is None or relocatable_hits is None:
                    problems.append(f"{arch}/{current.name}: otool failed to inspect the library")
                    continue

                for base, dep in absolute_hits:
                    problems.append(
                        f"{arch}/{current.name} loads bundled '{base}' via absolute "
                        f"path '{dep}' (expected @loader_path); this breaks on "
                        f"machines without Homebrew"
                    )
                for base in relocatable_hits:
                    queue.append(bundled[base])

        # Fail loudly instead of passing vacuously if no bundled driver was found
        # to validate (e.g. the packaging layout changed).
        assert checked_arches, (
            "no bundled macOS driver found to validate under "
            "libs/macos/{arm64,x86_64}/lib/libmsodbcsql.18.dylib "
            "(packaging layout may have changed)"
        )

        assert not problems, (
            "macOS driver load chain contains hardcoded absolute dependency paths "
            "that break on machines without Homebrew (see GitHub issue #656):\n  "
            + "\n  ".join(problems)
        )

    @pytest.mark.skipif(dependency_tester.platform_name != "linux", reason="Linux-specific test")
    def test_linux_distribution_dependencies(self):
        """Test that Linux builds include distribution-specific dependencies."""
        distro_name = dependency_tester._detect_linux_distro()

        # Test that the distribution directory exists
        distro_path = dependency_tester.libs_base_dir / "libs" / "linux" / distro_name

        assert distro_path.exists(), f"Linux distribution directory not found: {distro_path}"


class TestDependencyContent:
    """Test that dependency files have expected content/properties."""

    def test_dependency_file_sizes(self):
        """Test that dependency files are not empty."""
        dependencies = dependency_tester.get_expected_dependencies()

        for dep_path in dependencies:
            if dep_path.exists():
                file_size = dep_path.stat().st_size
                assert file_size > 0, f"Dependency file is empty: {dep_path}"

    def test_python_extension_file_size(self):
        """Test that the Python extension module is not empty."""
        extension_path = dependency_tester.get_expected_python_extension()

        if extension_path.exists():
            file_size = extension_path.stat().st_size
            assert file_size > 0, f"Python extension module is empty: {extension_path}"


class TestRuntimeCompatibility:
    """Test runtime compatibility of dependencies."""

    def test_python_extension_imports(self):
        """Test that the Python extension can be imported without errors."""
        try:
            # Test basic import
            import mssql_python.ddbc_bindings

            # Test that we can access the normalize_architecture function
            from mssql_python.ddbc_bindings import normalize_architecture

            # Test that the function works
            result = normalize_architecture("windows", "x64")
            assert result == "x64"

        except Exception as e:
            pytest.fail(f"Failed to import or use ddbc_bindings: {e}")


# Print platform information when tests are collected
def pytest_runtest_setup(item):
    """Print platform information before running tests."""
    if item.name == "test_platform_detection":
        print(f"\nRunning dependency tests on:")
        print(f"  Platform: {dependency_tester.platform_name}")
        print(f"  Architecture: {dependency_tester.normalized_arch}")
        print(f"  Raw Architecture: {dependency_tester.raw_architecture}")
        print(f"  Module Directory: {dependency_tester.module_dir}")
        if dependency_tester.platform_name == "linux":
            print(f"  Linux Distribution: {dependency_tester._detect_linux_distro()}")


# Test if ddbc_bindings can be imported (the compiled file is present or not)
def test_ddbc_bindings_import():
    """Test if ddbc_bindings can be imported."""
    try:
        import mssql_python.ddbc_bindings

        assert True, "ddbc_bindings module imported successfully."
    except ImportError as e:
        pytest.fail(f"Failed to import ddbc_bindings: {e}")


def test_get_driver_path_from_ddbc_bindings():
    """Test the GetDriverPathCpp function from ddbc_bindings."""
    try:
        import mssql_python.ddbc_bindings as ddbc

        libs_base = dependency_tester.libs_base_dir

        driver_path = ddbc.GetDriverPathCpp(str(libs_base))

        # The driver path should be same as one returned by the Python function
        expected_path = dependency_tester.get_expected_driver_path()
        assert driver_path == str(
            expected_path
        ), f"Driver path mismatch: expected {expected_path}, got {driver_path}"
    except Exception as e:
        pytest.fail(f"Failed to call GetDriverPathCpp: {e}")


def test_normalize_architecture_windows_unsupported():
    """Test normalize_architecture with unsupported Windows architecture (Lines 33-41)."""

    # Test unsupported architecture on Windows (should raise ImportError)
    with pytest.raises(ImportError, match="Unsupported architecture.*for platform.*windows"):
        normalize_architecture("windows", "unsupported_arch")

    # Test another invalid architecture
    with pytest.raises(ImportError, match="Unsupported architecture.*for platform.*windows"):
        normalize_architecture("windows", "invalid123")


def test_normalize_architecture_linux_unsupported():
    """Test normalize_architecture with unsupported Linux architecture (Lines 53-61)."""

    # Test unsupported architecture on Linux (should raise ImportError)
    with pytest.raises(ImportError, match="Unsupported architecture.*for platform.*linux"):
        normalize_architecture("linux", "unsupported_arch")

    # Test another invalid architecture
    with pytest.raises(ImportError, match="Unsupported architecture.*for platform.*linux"):
        normalize_architecture("linux", "sparc")


def test_normalize_architecture_unsupported_platform():
    """Test normalize_architecture with unsupported platform (Lines 59-67)."""

    # Test completely unsupported platform (should raise OSError)
    with pytest.raises(OSError, match="Unsupported platform.*freebsd.*expected one of"):
        normalize_architecture("freebsd", "x86_64")

    # Test another unsupported platform
    with pytest.raises(OSError, match="Unsupported platform.*solaris.*expected one of"):
        normalize_architecture("solaris", "sparc")


def test_normalize_architecture_valid_cases():
    """Test normalize_architecture with valid cases for coverage."""

    # Test valid Windows architectures
    assert normalize_architecture("windows", "amd64") == "x64"
    assert normalize_architecture("windows", "win64") == "x64"
    assert normalize_architecture("windows", "x86") == "x86"
    assert normalize_architecture("windows", "arm64") == "arm64"

    # Test valid Linux architectures
    assert normalize_architecture("linux", "amd64") == "x86_64"
    assert normalize_architecture("linux", "x64") == "x86_64"
    assert normalize_architecture("linux", "arm64") == "arm64"
    assert normalize_architecture("linux", "aarch64") == "arm64"


def test_ddbc_bindings_platform_validation():
    """Test platform validation logic in ddbc_bindings module (Lines 82-91)."""

    # This test verifies the platform validation code paths
    # We can't easily mock sys.platform, but we can test the normalize_architecture function
    # which contains similar validation logic

    # The actual platform validation happens during module import
    # Since we're running tests, the module has already been imported successfully
    # So we test the related validation functions instead

    import platform

    current_platform = platform.system().lower()

    # Verify current platform is supported
    assert current_platform in [
        "windows",
        "darwin",
        "linux",
    ], f"Current platform {current_platform} should be supported"


def test_ddbc_bindings_extension_detection():
    """Test extension detection logic (Lines 89-97)."""

    import platform

    current_platform = platform.system().lower()

    if current_platform == "windows":
        expected_extension = ".pyd"
    else:  # macOS or Linux
        expected_extension = ".so"

    # We can verify this by checking what the module import system expects
    # The extension detection logic is used during import
    import os
    import mssql_python

    # Get the actual installed module directory
    module_dir = os.path.dirname(mssql_python.__file__)

    # Check that some ddbc_bindings file exists with the expected extension
    ddbc_files = [
        f
        for f in os.listdir(module_dir)
        if f.startswith("ddbc_bindings.") and f.endswith(expected_extension)
    ]

    assert (
        len(ddbc_files) > 0
    ), f"Should find ddbc_bindings files with {expected_extension} extension"


def test_ddbc_bindings_fallback_search_logic():
    """Test the fallback module search logic conceptually (Lines 100-118)."""

    import os
    import tempfile
    import shutil

    # Create a temporary directory structure to test the fallback logic
    with tempfile.TemporaryDirectory() as temp_dir:
        # Create some mock module files
        mock_files = [
            "ddbc_bindings.cp39-win_amd64.pyd",
            "ddbc_bindings.cp310-linux_x86_64.so",
            "other_file.txt",
        ]

        for filename in mock_files:
            with open(os.path.join(temp_dir, filename), "w") as f:
                f.write("mock content")

        # Test the file filtering logic that would be used in fallback
        extension = ".pyd" if os.name == "nt" else ".so"
        found_files = [
            f
            for f in os.listdir(temp_dir)
            if f.startswith("ddbc_bindings.") and f.endswith(extension)
        ]

        if extension == ".pyd":
            assert "ddbc_bindings.cp39-win_amd64.pyd" in found_files
        else:
            assert "ddbc_bindings.cp310-linux_x86_64.so" in found_files

        assert "other_file.txt" not in found_files
        assert len(found_files) >= 1


def test_ddbc_bindings_module_loading_success():
    """Test that ddbc_bindings module loads successfully with expected attributes."""

    # Test that the module has been loaded and has expected functions/classes
    import mssql_python.ddbc_bindings as ddbc

    # Verify some expected attributes exist (these would be defined in the C++ extension)
    # The exact attributes depend on what's compiled into the module
    expected_functions = [
        "normalize_architecture",  # This is defined in the Python code
    ]

    for func_name in expected_functions:
        assert hasattr(ddbc, func_name), f"ddbc_bindings should have {func_name}"


def test_ddbc_bindings_import_error_scenarios():
    """Test scenarios that would trigger ImportError in ddbc_bindings."""

    # Test the normalize_architecture function which has similar error patterns
    # to the main module loading logic

    # This exercises the error handling patterns without breaking the actual import
    test_cases = [
        ("windows", "unsupported_architecture"),
        ("linux", "unknown_arch"),
        ("invalid_platform", "x86_64"),
    ]

    for platform_name, arch in test_cases:
        with pytest.raises((ImportError, OSError)):
            normalize_architecture(platform_name, arch)


@pytest.mark.parametrize("missing_spec", [True, False])
def test_ddbc_bindings_missing_loader(monkeypatch: pytest.MonkeyPatch, missing_spec: bool) -> None:
    import importlib.machinery
    import importlib.util
    import runpy
    import mssql_python

    spec = None if missing_spec else importlib.machinery.ModuleSpec("ddbc_bindings", None)
    monkeypatch.setattr(importlib.util, "spec_from_file_location", lambda *args, **kwargs: spec)
    loader_path = Path(mssql_python.__file__).with_name("ddbc_bindings.py")
    with pytest.raises(ImportError, match="Cannot create a loader for ddbc_bindings"):
        runpy.run_path(str(loader_path))


def test_ddbc_bindings_exact_module_match_is_silent(tmp_path, capsys):
    """find_module_path returns the exact match without any warning or stdout output."""

    expected_module = "ddbc_bindings.cp310-amd64.pyd"
    (tmp_path / expected_module).write_bytes(b"")
    (tmp_path / "ddbc_bindings.cp39-amd64.pyd").write_bytes(b"")

    import warnings

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        module_path = find_module_path(str(tmp_path), "cp310", "amd64", ".pyd")

    assert module_path == str(tmp_path / expected_module)
    assert capsys.readouterr().out == ""


def test_ddbc_bindings_warning_fallback_scenario(tmp_path, capsys):
    """The fallback module pick is reported through warnings, not printed to stdout (GH-726)."""

    expected_module = "ddbc_bindings.cp310-amd64.pyd"
    fallback_module = "ddbc_bindings.cp310-arm64.pyd"
    (tmp_path / fallback_module).write_bytes(b"")
    (tmp_path / "other_file.txt").write_bytes(b"")

    with pytest.warns(RuntimeWarning, match="Using fallback module file") as record:
        module_path = find_module_path(str(tmp_path), "cp310", "amd64", ".pyd")

    assert module_path == str(tmp_path / fallback_module)
    message = str(record[0].message)
    assert fallback_module in message
    assert expected_module in message
    # Nothing may be written to stdout: callers that pipe script output must not
    # receive a stray warning line prepended to their data.
    assert capsys.readouterr().out == ""


def test_fallback_never_returns_wrong_python_version(tmp_path):
    """A binary for another Python version must not be selected (GH-726).

    The cpXY tags are version specific, so a cp39 build cannot load under
    cp310; picking it turns a clean ImportError into a DLL load failure
    from deeper inside importlib.
    """
    (tmp_path / "ddbc_bindings.cp39-amd64.pyd").write_bytes(b"")

    with pytest.raises(ImportError):
        find_module_path(str(tmp_path), "cp310", "amd64", ".pyd")


def test_fallback_pick_is_deterministic(tmp_path):
    """With several same version candidates the lexically first is chosen."""
    (tmp_path / "ddbc_bindings.cp310-win32.pyd").write_bytes(b"")
    (tmp_path / "ddbc_bindings.cp310-arm64.pyd").write_bytes(b"")

    with pytest.warns(RuntimeWarning):
        module_path = find_module_path(str(tmp_path), "cp310", "amd64", ".pyd")

    assert module_path == str(tmp_path / "ddbc_bindings.cp310-arm64.pyd")


def test_ddbc_bindings_no_module_found_error(tmp_path):
    """Test error when no ddbc_bindings module is found."""

    python_version = "cp310"
    architecture = "x64"
    extension = ".pyd"

    # Files with the wrong extension or the wrong prefix must not be picked up
    (tmp_path / "ddbc_bindings.cp310-x64.so").write_bytes(b"")
    (tmp_path / "other_file.pyd").write_bytes(b"")

    with pytest.raises(ImportError) as exc_info:
        find_module_path(str(tmp_path), python_version, architecture, extension)

    expected_error = str(exc_info.value)
    assert "No ddbc_bindings module found for" in expected_error
    assert python_version in expected_error
    assert architecture in expected_error
    assert extension in expected_error


@pytest.mark.parametrize(
    "interpreter_platform, host_machine, expected_raw_arch, expected_module_arch",
    [
        # x64 interpreter on a Windows ARM64 host: platform.machine() reports the
        # host CPU, but the installed wheel is win_amd64 (GH-726)
        ("win-amd64", "ARM64", "amd64", "amd64"),
        # native x64 interpreter on an x64 host
        ("win-amd64", "AMD64", "amd64", "amd64"),
        # native ARM64 interpreter
        ("win-arm64", "ARM64", "arm64", "arm64"),
        # 32 bit interpreter on a 64 bit host; the build names that artifact
        # with the win32 token (pybind/build.bat, pybind/CMakeLists.txt)
        ("win32", "AMD64", "win32", "win32"),
    ],
)
def test_windows_architecture_follows_interpreter_not_host(
    monkeypatch, interpreter_platform, host_machine, expected_raw_arch, expected_module_arch
):
    """On Windows the loader must derive the architecture from the interpreter build."""

    import sysconfig

    monkeypatch.setattr(sysconfig, "get_platform", lambda: interpreter_platform)
    monkeypatch.setattr(platform, "machine", lambda: host_machine)
    monkeypatch.setattr(platform, "system", lambda: "Windows")

    assert get_interpreter_architecture("windows") == expected_raw_arch
    assert get_module_architecture("windows") == expected_module_arch


def test_expected_extension_matches_loader_on_windows_arm64_host(monkeypatch):
    """The test helper and the loader agree on an x64 interpreter on an ARM64 host (GH-726)."""

    import sysconfig

    monkeypatch.setattr(sysconfig, "get_platform", lambda: "win-amd64")
    monkeypatch.setattr(platform, "machine", lambda: "ARM64")
    monkeypatch.setattr(platform, "system", lambda: "Windows")

    python_version = f"cp{sys.version_info.major}{sys.version_info.minor}"
    expected_name = f"ddbc_bindings.{python_version}-{get_module_architecture('windows')}.pyd"

    assert expected_name == f"ddbc_bindings.{python_version}-amd64.pyd"
    assert DependencyTester().get_expected_python_extension().name == expected_name


def test_non_windows_architecture_uses_platform_machine(monkeypatch):
    """Linux keeps using platform.machine(); macOS always resolves to universal2."""

    import sysconfig

    # A misleading sysconfig value must be ignored outside Windows
    monkeypatch.setattr(sysconfig, "get_platform", lambda: "win-amd64")
    monkeypatch.setattr(platform, "machine", lambda: "aarch64")

    assert get_interpreter_architecture("linux") == "aarch64"
    assert get_module_architecture("linux") == "arm64"

    monkeypatch.setattr(platform, "machine", lambda: "x86_64")
    assert get_interpreter_architecture("linux") == "x86_64"
    assert get_module_architecture("linux") == "x86_64"
    assert normalize_architecture("darwin", "universal2") == "x86_64"
    assert get_module_architecture("darwin") == "universal2"


def test_loader_platform_does_not_probe_windows_host(monkeypatch):
    from mssql_python.ddbc_bindings import _get_platform_name

    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setattr(platform, "system", lambda: pytest.fail("unexpected Windows host probe"))
    assert _get_platform_name() == "windows"
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setattr(platform, "system", lambda: "Darwin")
    assert _get_platform_name() == "darwin"


class TestOdbcPackageSplit:
    """Coverage for the standalone ``mssql-python-odbc`` driver package.

    The ODBC driver binaries are being split out of ``mssql-python`` into the
    ``mssql-python-odbc`` package. Driver-path resolution has a single owner --
    the native C++ resolver (``GetDriverPathCpp``); the Python package only
    ships the binaries and exposes ``__version__``. These tests therefore use
    the native resolver rather than a duplicate Python path builder.
    """

    def test_odbc_package_ships_driver_for_platform(self):
        """The odbc package (if installed) ships this platform's driver binary.

        Skips cleanly when ``mssql-python-odbc`` is not installed or its
        ``libs/`` tree has not been synced (fresh source checkout / CI before
        the binaries are placed). When ``libs/`` is present it MUST contain this
        platform's driver, otherwise the package is broken.
        """
        odbc = pytest.importorskip("mssql_python_odbc")

        libs_dir = odbc.get_libs_dir()
        if not os.path.isdir(libs_dir):
            pytest.skip(
                "mssql_python_odbc/libs not present (fresh checkout or binaries "
                "not built/synced for this platform)"
            )

        import mssql_python.ddbc_bindings as ddbc

        package_dir = os.path.dirname(os.path.abspath(odbc.__file__))
        driver_path = ddbc.GetDriverPathCpp(package_dir)

        assert os.path.isfile(driver_path), (
            "mssql-python-odbc ships a libs/ tree but no driver for this "
            f"platform at: {driver_path}"
        )

    def test_cpp_driver_filename_matches_odbc_version(self):
        """Guard against C++/Python version drift.

        The driver version in ``GetDriverPathCpp``'s resolved filename (e.g.
        ``libmsodbcsql-18.6.so.2.1`` on Linux) is injected at build time from
        ``mssql_python_odbc.__version__`` -- the single source of truth -- via
        the ``MSODBCSQL_VERSION_*`` macros in ``CMakeLists.txt``, so a fresh
        build cannot drift. This test additionally catches a *stale* compiled
        extension being tested against updated sources (the filename baked into
        the binary would then disagree with the current ``__version__``). Each
        platform's CI validates its own compiled filename.
        """
        odbc = pytest.importorskip("mssql_python_odbc")

        import mssql_python.ddbc_bindings as ddbc

        # GetDriverPathCpp only builds a path string; the base dir need not
        # exist. It resolves for the host platform via compile-time #ifdefs.
        filename = os.path.basename(ddbc.GetDriverPathCpp("base"))
        major, minor = odbc.__version__.split(".")[:2]

        if platform.system().lower() == "linux":
            # e.g. __version__ "18.6.2" -> "libmsodbcsql-18.6.so..."
            assert (
                f"-{major}.{minor}.so" in filename
            ), f"Linux driver filename {filename!r} disagrees with odbc __version__ {odbc.__version__!r}"
        else:
            # Windows (msodbcsql18.dll) / macOS (libmsodbcsql.18.dylib) key off
            # the major version only. Match the exact digit run (word boundary)
            # so e.g. major "18" does not spuriously match "msodbcsql182.dll".
            assert re.search(
                rf"(?<!\d){re.escape(major)}(?!\d)", filename
            ), f"Driver filename {filename!r} disagrees with odbc __version__ major {major!r}"


@pytest.fixture(scope="module")
def odbc_wheel_source(tmp_path_factory):
    root = Path(__file__).resolve().parents[1]
    if not (root / "setup_odbc.py").is_file():
        pytest.skip("Provider wheel builds require the source checkout, not a wheel-test fixture")
    source = tmp_path_factory.mktemp("odbc-wheel-source")
    for name in ("setup_odbc.py", "PyPI_Description_ODBC.md"):
        shutil.copy2(root / name, source / name)
    shutil.copytree(
        root / "mssql_python_odbc",
        source / "mssql_python_odbc",
        ignore=shutil.ignore_patterns("__pycache__"),
    )
    return source


@pytest.mark.parametrize(
    "tag,arch,platform_name,roots",
    [
        ("win_amd64", "x64", "windows", ("windows/x64",)),
        ("win_arm64", "arm64", "windows", ("windows/arm64",)),
        ("win32", "x86", "windows", ("windows/x86",)),
        ("macosx_15_0_universal2", "universal2", "darwin", ("macos/arm64", "macos/x86_64")),
        (
            "manylinux_2_28_x86_64",
            "x86_64",
            "linux",
            ("linux/debian_ubuntu/x86_64", "linux/rhel/x86_64", "linux/suse/x86_64"),
        ),
        (
            "manylinux_2_28_aarch64",
            "arm64",
            "linux",
            ("linux/debian_ubuntu/arm64", "linux/rhel/arm64"),
        ),
        ("musllinux_1_2_x86_64", "x86_64", "linux", ("linux/alpine/x86_64",)),
        ("musllinux_1_2_aarch64", "arm64", "linux", ("linux/alpine/arm64",)),
    ],
)
def test_built_odbc_wheel_matches_dependency_contract(
    odbc_wheel_source, tmp_path, monkeypatch, tag, arch, platform_name, roots
):
    """Source-only build inputs must not mask missing files in installed wheels."""
    import hashlib
    import zipfile
    import mssql_python_odbc

    result = subprocess.run(
        [
            sys.executable,
            "setup_odbc.py",
            "build",
            "--build-base",
            str(tmp_path / "build"),
            "bdist_wheel",
            "--bdist-dir",
            str(tmp_path / "bdist"),
            "--dist-dir",
            str(tmp_path / "dist"),
        ],
        cwd=odbc_wheel_source,
        env=dict(os.environ, ODBC_TARGET_PLATFORM_TAG=tag, ODBC_TARGET_ARCH=arch),
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    wheels = list((tmp_path / "dist").glob("*.whl"))
    assert len(wheels) == 1
    assert wheels[0].name.endswith(f"-py3-none-{tag}.whl")
    installed = tmp_path / "installed"
    with zipfile.ZipFile(wheels[0]) as wheel:
        wheel.extractall(installed)
    package = installed / "mssql_python_odbc"
    source = odbc_wheel_source / "mssql_python_odbc"
    expected = {"LICENSING"}
    for root in roots:
        for path in (source / "libs" / root).rglob("*"):
            if not path.is_file():
                continue
            relative = path.relative_to(source / "libs").as_posix()
            if platform_name == "windows" and arch in ("x64", "x86") and "/vcredist/" in relative:
                continue
            expected.add(relative)
    actual = {
        p.relative_to(package / "libs").as_posix()
        for p in (package / "libs").rglob("*")
        if p.is_file()
    }
    assert actual == expected
    for relative in expected:
        assert (
            hashlib.sha256((package / "libs" / relative).read_bytes()).digest()
            == hashlib.sha256((source / "libs" / relative).read_bytes()).digest()
        ), relative
    assert (package / "__init__.py").read_bytes() == (source / "__init__.py").read_bytes()

    license_files = list((source / "licenses").glob("*.txt"))
    assert license_files, f"No license files found under {(source / 'licenses')!s}"
    for license_path in license_files:
        copies = list(installed.glob(f"*.dist-info/licenses/**/{license_path.name}"))
        assert len(copies) == 1, license_path.name
        assert copies[0].read_bytes() == license_path.read_bytes()

    monkeypatch.setattr(mssql_python_odbc, "__file__", str(package / "__init__.py"))
    tester = DependencyTester.__new__(DependencyTester)
    tester.module_dir = installed / "mssql_python"
    tester.platform_name = platform_name
    tester.raw_architecture = arch
    tester.normalized_arch = arch
    tester.libs_base_dir = tester._get_libs_base_dir()
    assert tester.libs_base_dir == package
    monkeypatch.setattr(sys.modules[__name__], "dependency_tester", tester)
    for root in roots:
        if platform_name == "linux":
            monkeypatch.setattr(tester, "_detect_linux_distro", lambda: root.split("/")[1])
        TestDependencyFiles().test_platform_specific_dependencies()


@pytest.mark.parametrize(
    "relative",
    [
        "msvcp140.dll",
        "vcruntime140.dll",
        "vcruntime140_1.dll",
        "1033/msodbcsqlr18.rll",
        "MICROSOFT_ODBC_DRIVER_FOR_SQL_SERVER_LICENSE.txt",
    ],
)
def test_dependency_checks_require_windows_runtime_not_build_input(tmp_path, monkeypatch, relative):
    tester = DependencyTester.__new__(DependencyTester)
    tester.platform_name = "windows"
    tester.normalized_arch = "x64"
    tester.libs_base_dir = tmp_path
    base = tmp_path / "libs" / "windows" / "x64"
    for name in [
        "msodbcsql18.dll",
        "msodbcdiag18.dll",
        "mssql-auth.dll",
        "msvcp140.dll",
        "vcruntime140.dll",
        "vcruntime140_1.dll",
        "1033/msodbcsqlr18.rll",
        "MICROSOFT_ODBC_DRIVER_FOR_SQL_SERVER_LICENSE.txt",
        "vcredist/msvcp140.dll",
    ]:
        path = base / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"synthetic payload")
    (tmp_path / "libs" / "LICENSING").write_bytes(b"synthetic license notice")
    (base / relative).unlink()
    monkeypatch.setattr(sys.modules[__name__], "dependency_tester", tester)
    with pytest.raises(AssertionError, match=re.escape(str(base / relative))):
        TestDependencyFiles().test_platform_specific_dependencies()


def test_incomplete_provider_never_uses_bundled_fallback(tmp_path, monkeypatch):
    import mssql_python_odbc

    package = tmp_path / "mssql_python_odbc"
    monkeypatch.setattr(mssql_python_odbc, "__file__", str(package / "__init__.py"))
    tester = DependencyTester.__new__(DependencyTester)
    tester.module_dir = tmp_path / "mssql_python"
    assert tester._get_libs_base_dir() == package
