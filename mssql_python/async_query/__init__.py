"""Asynchronous query support backed directly by mssql-py-core.

The preview public entry points are ``AsyncConnection``, ``AsyncCursor``, and
``AsyncPool``. The original internal names ``_AsyncConnection``,
``_AsyncCursor``, and ``_AsyncPool`` remain importable as aliases of the same
classes. Methods retain DB-API names; the API is a documented preview, not a
stable compatibility guarantee.
``_TableValuedParameter`` lazily exposes the native TVP constructor. The
``SQL_*`` tokens are native setinputsizes() hints; server support is required
for the corresponding SQL types, particularly JSON and VECTOR.

Warning:
    Async query execution APIs are under active development and are not intended
    for production use. Their signatures, behavior, error handling, and compatibility
    may change without notice.
"""

from typing import Any

from ._native import load_py_core
from .async_connection import AsyncTokenProvider as AsyncTokenProvider
from .async_connection import AsyncConnection as AsyncConnection
from .async_connection import _AsyncConnection as _AsyncConnection
from .async_cursor import AsyncCursor as AsyncCursor
from .async_cursor import _AsyncCursor as _AsyncCursor
from .async_pool import AsyncPool as AsyncPool
from .async_pool import _AsyncPool as _AsyncPool
from .exception_translator import (
    DataError,
    DatabaseError,
    Error,
    IntegrityError,
    InterfaceError,
    InternalError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    Warning,
)

SQL_MONEY: int
SQL_SMALLMONEY: int
SQL_XML: int
SQL_JSON: int
SQL_VECTOR: int

_NATIVE_EXPORTS = {
    "_TableValuedParameter": "TableValuedParameter",
    "SQL_MONEY": "SQL_MONEY",
    "SQL_SMALLMONEY": "SQL_SMALLMONEY",
    "SQL_XML": "SQL_XML",
    "SQL_JSON": "SQL_JSON",
    "SQL_VECTOR": "SQL_VECTOR",
}


def __getattr__(name: str) -> Any:
    native_name = _NATIVE_EXPORTS.get(name)
    if native_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    py_core = load_py_core()
    try:
        return getattr(py_core, native_name)
    except AttributeError as error:
        raise ImportError(
            f"The installed mssql-python-rs dependency does not provide {native_name}; "
            "install a version with this async feature."
        ) from error


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(_NATIVE_EXPORTS))


__all__ = [
    "AsyncConnection",
    "AsyncCursor",
    "AsyncPool",
    "AsyncTokenProvider",
    "DataError",
    "DatabaseError",
    "Error",
    "IntegrityError",
    "InterfaceError",
    "InternalError",
    "NotSupportedError",
    "OperationalError",
    "ProgrammingError",
    "SQL_MONEY",
    "SQL_SMALLMONEY",
    "SQL_XML",
    "SQL_JSON",
    "SQL_VECTOR",
    "Warning",
    "load_py_core",
]
