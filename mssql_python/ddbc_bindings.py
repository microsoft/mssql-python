"""
Dynamic loading of platform-specific DDBC bindings for mssql-python.

This module handles the runtime loading of the appropriate compiled extension
module based on the current platform, architecture, and Python version.
"""

import os
import importlib.util
import sys
import warnings
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ._ddbc_types import *
    from ._ddbc_types import (
        _ArrowReaderState as _ArrowReaderState,
        _StatementOperation as _StatementOperation,
        _QueryAdmission as _QueryAdmission,
        _QueryOperationSlot as _QueryOperationSlot,
        _QueryPolicyCache as _QueryPolicyCache,
        _query_policy_eligible as _query_policy_eligible,
        _run_query_operation as _run_query_operation,
        _watch_query_policy as _watch_query_policy,
        _abort_native_fetch_install as _abort_native_fetch_install,
        _activate_native_fetch_install as _activate_native_fetch_install,
        _begin_native_fetch_install as _begin_native_fetch_install,
        _batch_text_metadata as _batch_text_metadata,
        _disable_native_fetch_install as _disable_native_fetch_install,
        _fetch_conversion_ineligible as _fetch_conversion_ineligible,
        _fetch_observer as _fetch_observer,
        _detect_param_types as _detect_param_types,
        _get_odbc_driver_path as _get_odbc_driver_path,
        _invalidate_native_fetch as _invalidate_native_fetch,
        _make_row_mapping_base as _make_row_mapping_base,
        _native_fetch_context as _native_fetch_context,
        _native_fetch_methods as _native_fetch_methods,
        _register_json_type as _register_json_type,
        _register_vector_type as _register_vector_type,
        _set_odbc_provider as _set_odbc_provider,
        _watch_fetch_dependencies as _watch_fetch_dependencies,
        _vector_buffer_size as _vector_buffer_size,
    )


def normalize_architecture(platform_name_param: str, architecture_param: str) -> str:
    """
    Normalize architecture names for the given platform.

    Args:
        platform_name_param (str): Platform name ('windows', 'darwin', 'linux')
        architecture_param (str): Architecture string to normalize

    Returns:
        str: Normalized architecture name

    Raises:
        ImportError: If architecture is not supported for the given platform
        OSError: If platform is not supported
    """
    arch_lower = architecture_param.lower()

    if platform_name_param == "windows":
        arch_map = {
            "win64": "x64",
            "amd64": "x64",
            "x64": "x64",
            "win32": "x86",
            "x86": "x86",
            "arm64": "arm64",
        }
        if arch_lower in arch_map:
            return arch_map[arch_lower]
        supported = list(set(arch_map.keys()))
        raise ImportError(
            f"Unsupported architecture '{architecture_param}' for platform "
            f"'{platform_name_param}'; expected one of {supported}"
        )

    if platform_name_param == "darwin":
        # For macOS, return runtime architecture
        return get_interpreter_architecture(platform_name_param)

    if platform_name_param == "linux":
        arch_map = {
            "x64": "x86_64",
            "amd64": "x86_64",
            "x86_64": "x86_64",
            "arm64": "arm64",
            "aarch64": "arm64",
        }
        if arch_lower in arch_map:
            return arch_map[arch_lower]
        supported = list(set(arch_map.keys()))
        raise ImportError(
            f"Unsupported architecture '{architecture_param}' for platform "
            f"'{platform_name_param}'; expected one of {supported}"
        )

    supported_platforms_list = ["windows", "darwin", "linux"]
    raise OSError(
        f"Unsupported platform '{platform_name_param}'; expected one of "
        f"{supported_platforms_list}"
    )


def get_interpreter_architecture(platform_name_param: str) -> str:
    """
    Get the raw architecture string of the running interpreter.

    On Windows, ``platform.machine()`` reports the host CPU rather than the
    architecture the interpreter was built for. The two differ when an x64
    interpreter runs emulated on a Windows ARM64 machine (the python.org
    "64-bit" installer is x64), so the loader would look for an arm64 binary
    that the installed win_amd64 wheel never shipped. ``sysconfig.get_platform()``
    is derived from the interpreter build and matches the wheel tag, so it is
    the source of truth on Windows.

    Args:
        platform_name_param (str): Platform name ('windows', 'darwin', 'linux')

    Returns:
        str: Lower case architecture string accepted by normalize_architecture()
    """
    if platform_name_param == "windows":
        import sysconfig

        # 'win-amd64' -> 'amd64', 'win-arm64' -> 'arm64', 'win32' -> 'win32'
        return sysconfig.get_platform().lower().removeprefix("win-")
    import platform

    return platform.machine().lower()


def get_module_architecture(platform_name_param: str) -> str:
    """
    Get the architecture token used in the compiled ddbc_bindings filename.

    Args:
        platform_name_param (str): Platform name ('windows', 'darwin', 'linux')

    Returns:
        str: 'universal2' on macOS, otherwise the normalized architecture with
        the Windows x64 build renamed to 'amd64' and the Windows x86 build
        renamed to 'win32', matching the file names the build produces
    """
    # Special handling for macOS universal2 binaries
    if platform_name_param == "darwin":
        return "universal2"

    architecture_name = normalize_architecture(
        platform_name_param, get_interpreter_architecture(platform_name_param)
    )

    # Handle Windows-specific naming for binary files. The build names the
    # x64 artifact 'amd64' and the x86 artifact 'win32' (see pybind/build.bat
    # and pybind/CMakeLists.txt), so the loader has to look for those tokens.
    if platform_name_param == "windows" and architecture_name == "x64":
        architecture_name = "amd64"
    elif platform_name_param == "windows" and architecture_name == "x86":
        architecture_name = "win32"
    return architecture_name


def find_module_path(
    module_dir_param: str,
    python_version_param: str,
    architecture_param: str,
    extension_param: str,
) -> str:
    """
    Find the compiled ddbc_bindings module file for the running interpreter.

    Args:
        module_dir_param (str): Directory that contains the compiled module
        python_version_param (str): Python version tag such as 'cp312'
        architecture_param (str): Architecture token from get_module_architecture()
        extension_param (str): File extension, '.pyd' on Windows and '.so' elsewhere

    Returns:
        str: Path of the exactly matching module file. If it does not exist, the
        first ddbc_bindings file built for this interpreter's version tag is
        returned instead and a RuntimeWarning is emitted.

    Raises:
        ImportError: If no ddbc_bindings file for this interpreter's version
        tag exists with the right extension
    """
    expected_module = f"ddbc_bindings.{python_version_param}-{architecture_param}{extension_param}"
    module_path_found = os.path.join(module_dir_param, expected_module)

    if os.path.exists(module_path_found):
        return module_path_found

    # Fallback: only binaries built for this interpreter's version tag are
    # loadable, since the cpXY tags are version specific rather than abi3. A
    # different architecture may still work (for example a universal2 build),
    # but a different Python version fails later inside importlib with a
    # confusing DLL or symbol error, so it is excluded here. Sorted so the
    # pick is deterministic when several candidates remain.
    module_files = sorted(
        f
        for f in os.listdir(module_dir_param)
        if f.startswith(f"ddbc_bindings.{python_version_param}-") and f.endswith(extension_param)
    )
    if not module_files:
        raise ImportError(
            f"No ddbc_bindings module found for {python_version_param}-{architecture_param} "
            f"with extension {extension_param}"
        )
    warnings.warn(
        f"Using fallback module file {module_files[0]} instead of {expected_module}",
        RuntimeWarning,
        stacklevel=2,
    )
    return os.path.join(module_dir_param, module_files[0])


def _get_platform_name() -> str:
    # The interpreter already identifies Windows; platform.system() also probes the host.
    if sys.platform == "win32":
        return "windows"
    import platform

    return platform.system().lower()


def get_python_tag() -> str:
    """
    Get the Python version tag used in the compiled ddbc_bindings filename.

    Returns:
        str: 'cp314' for example, or 'cp314t' on a free-threaded interpreter,
        whose ABI differs from the regular build of the same version
    """
    # sys.version rather than sysconfig, whose first lookup adds about 5 ms to the import
    free_threaded = "t" if "free-threading" in sys.version else ""
    return f"cp{sys.version_info.major}{sys.version_info.minor}{free_threaded}"


# Get current Python version and architecture
python_version = get_python_tag()
platform_name = _get_platform_name()
architecture = get_module_architecture(platform_name)

# Validate supported platforms
if platform_name not in ["windows", "darwin", "linux"]:
    supported_platforms = ["windows", "darwin", "linux"]
    raise ImportError(
        f"Unsupported platform '{platform_name}' for mssql-python; expected one "
        f"of {supported_platforms}"
    )

# Determine extension based on platform
if platform_name == "windows":
    extension = ".pyd"
else:  # macOS or Linux
    extension = ".so"

# Find the specifically matching module file
module_dir = os.path.dirname(__file__)
module_path = find_module_path(module_dir, python_version, architecture, extension)


# Use the original module name 'ddbc_bindings' that the C extension was compiled with
module_name = "ddbc_bindings"
spec = importlib.util.spec_from_file_location(module_name, module_path)
if spec is None or spec.loader is None:
    raise ImportError(f"Cannot create a loader for ddbc_bindings at {module_path}")
module = importlib.util.module_from_spec(spec)
sys.modules[module_name] = module
spec.loader.exec_module(module)

# Copy all attributes from the loaded module to this module
for attr in dir(module):
    if not attr.startswith("__"):
        globals()[attr] = getattr(module, attr)
