"""Native mssql-py-core dependency boundary for asynchronous queries."""

from importlib import import_module
from collections.abc import Callable, Iterable, Sequence
from typing import TYPE_CHECKING, cast

from ..exceptions import NotSupportedError

if TYPE_CHECKING:
    from .._pycore_types import PyCoreModule


def load_py_core() -> "PyCoreModule":
    """Load the PyO3 extension that owns asynchronous TDS operations."""
    try:
        # Upgrading from a bundled core can remove the package's __init__.py.
        py_core = import_module("mssql_py_core.mssql_py_core")
    except ImportError as exc:
        raise ImportError(
            "Async query support requires the mssql-python-rs dependency "
            "that provides mssql_py_core."
        ) from exc

    required_types = ("PyAsyncConnection", "PyAsyncCursor")
    missing_types = [name for name in required_types if not hasattr(py_core, name)]
    if missing_types:
        missing = ", ".join(missing_types)
        raise ImportError(f"mssql_py_core does not provide the required async types: {missing}")

    return cast("PyCoreModule", py_core)


def json_snapshot_factory() -> Callable[[str], object]:
    """Require the owned scalar/batch snapshot contract, not just a carrier."""
    message = (
        "Json parameters require an async mssql-python-rs runtime supporting "
        "JSON snapshot bridge version 1"
    )
    try:
        py_core = load_py_core()
    except ImportError as error:
        raise NotSupportedError(message, "") from error
    version = getattr(py_core, "_ASYNC_JSON_SNAPSHOT_VERSION", None)
    if (
        type(version) is not int
        or version != 1
        or not callable(getattr(py_core, "_JsonSnapshot", None))
    ):
        raise NotSupportedError(message, "")
    return py_core._JsonSnapshot


def require_json_result_support() -> None:
    """Require native column identity before opting into object decoding."""
    message = (
        "Async JSON object results require an mssql-python-rs runtime supporting "
        "JSON result metadata version 1"
    )
    try:
        py_core = load_py_core()
    except ImportError as error:
        raise NotSupportedError(message, "") from error
    version = getattr(py_core, "_ASYNC_JSON_RESULT_VERSION", None)
    if type(version) is not int or version != 1:
        raise NotSupportedError(message, "")


def streaming_tvp_factory() -> (
    Callable[[str, Sequence[tuple[int, int, int]], Iterable[tuple[object, ...]]], object]
):
    """Require the lazy ownership and error-recovery contract."""
    message = (
        "Public async TVPs require an mssql-python-rs runtime supporting "
        "streaming TVP bridge version 1"
    )
    try:
        py_core = load_py_core()
    except ImportError as error:
        raise NotSupportedError(message, "") from error
    version = getattr(py_core, "_ASYNC_STREAMING_TVP_VERSION", None)
    if (
        type(version) is not int
        or version != 1
        or not callable(getattr(py_core, "_StreamingTableValuedParameter", None))
    ):
        raise NotSupportedError(message, "")
    return py_core._StreamingTableValuedParameter
