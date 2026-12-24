import datetime
from decimal import Decimal

import sys
import subprocess
from importlib.machinery import ModuleSpec
from pathlib import Path
from types import ModuleType

import pytest

import mssql_python.async_query as async_query
import mssql_python.async_query._native as native
from mssql_python.constants import ConstantsDDBC
from mssql_python import NotSupportedError


def test_async_json_adaptation_preserves_lazy_value_loading():
    program = """
import sys
sys.path.insert(0, sys.argv[1])
from mssql_python.async_query import async_execute

assert "mssql_python.json" not in sys.modules
parameters = (None, 42, "plain")
assert async_execute._adapt_json_parameters(parameters) is parameters
assert "mssql_python.json" not in sys.modules

from mssql_python import Json
snapshot = Json(' {"items":[null]} ')
async_execute.json_snapshot_factory = lambda: lambda text: ("snapshot", text)
assert async_execute._adapt_json_parameters((snapshot, None)) == (
    ("snapshot", ' {"items":[null]} '), None
)
assert async_execute._adapt_json_parameters({"doc": snapshot}) == {
    "doc": ("snapshot", ' {"items":[null]} ')
}
assert "mssql_python.vector" not in sys.modules
"""
    subprocess.run(
        [sys.executable, "-I", "-c", program, str(Path(__file__).resolve().parents[2])],
        check=True,
    )


def test_async_entry_points_keep_internal_names():
    from mssql_python.async_query import _AsyncConnection  # pyright: ignore[reportPrivateUsage]
    from mssql_python.async_query import _AsyncCursor  # pyright: ignore[reportPrivateUsage]
    from mssql_python.async_query import _AsyncPool  # pyright: ignore[reportPrivateUsage]

    # The draft public names alias these classes (see test_010_async_public_api),
    # so the existing class names, reprs and private imports stay unchanged.
    assert _AsyncConnection.__name__ == "_AsyncConnection"
    assert _AsyncCursor.__name__ == "_AsyncCursor"
    assert _AsyncPool.__name__ == "_AsyncPool"
    for name in ("AsyncConnection", "AsyncCursor", "AsyncPool"):
        assert getattr(async_query, name) is getattr(async_query, f"_{name}")
        assert name in async_query.__all__
        assert f"_{name}" not in async_query.__all__


def test_load_py_core_uses_direct_native_dependency():
    expected = pytest.importorskip("mssql_py_core.mssql_py_core", exc_type=ImportError)

    py_core = native.load_py_core()
    assert py_core is expected
    assert py_core.PyAsyncConnection.__name__ == "PyAsyncConnection"
    assert py_core.PyAsyncCursor.__name__ == "PyAsyncCursor"
    assert getattr(py_core, "PyAsyncCursor").__name__ == "PyAsyncCursor"


def test_load_py_core_without_package_initializer(monkeypatch):
    package = ModuleType("mssql_py_core")
    package.__path__ = []
    package.__spec__ = ModuleSpec("mssql_py_core", loader=None, is_package=True)
    py_core = ModuleType("mssql_py_core.mssql_py_core")
    py_core.PyAsyncConnection = type("PyAsyncConnection", (), {})
    py_core.PyAsyncCursor = type("PyAsyncCursor", (), {})
    monkeypatch.setitem(sys.modules, "mssql_py_core", package)
    monkeypatch.setitem(sys.modules, "mssql_py_core.mssql_py_core", py_core)

    assert not hasattr(package, "PyAsyncConnection")
    assert native.load_py_core() is py_core


def test_load_py_core_reports_missing_dependency(monkeypatch):
    def raise_import_error(name):
        raise ImportError(f"No module named {name}")

    monkeypatch.setattr(native, "import_module", raise_import_error)

    with pytest.raises(ImportError, match="mssql-python-rs dependency") as exc_info:
        native.load_py_core()

    assert isinstance(exc_info.value.__cause__, ImportError)


def test_load_py_core_reports_missing_async_types(monkeypatch):
    py_core = ModuleType("mssql_py_core.mssql_py_core")
    monkeypatch.setattr(native, "import_module", lambda name: py_core)

    with pytest.raises(ImportError, match="PyAsyncConnection, PyAsyncCursor"):
        native.load_py_core()


@pytest.mark.parametrize("version", (None, 0, 2, True, "1"))
def test_json_snapshot_requires_explicit_dispatch_capability(monkeypatch, version):
    py_core = ModuleType("mssql_py_core.mssql_py_core")
    py_core._JsonSnapshot = lambda text: pytest.fail("Unsupported bridge was called")
    py_core._ASYNC_JSON_SNAPSHOT_VERSION = version
    monkeypatch.setattr(native, "load_py_core", lambda: py_core)
    with pytest.raises(NotSupportedError, match="JSON snapshot bridge version 1"):
        native.json_snapshot_factory()


def test_json_snapshot_factory_returns_version_one_constructor(monkeypatch):
    py_core = ModuleType("mssql_py_core.mssql_py_core")
    py_core._ASYNC_JSON_SNAPSHOT_VERSION = 1

    def snapshot(text):
        pytest.fail("Resolving the factory must not construct a snapshot")

    py_core._JsonSnapshot = snapshot
    monkeypatch.setattr(native, "load_py_core", lambda: py_core)

    assert native.json_snapshot_factory() is snapshot


def test_json_snapshot_requires_carrier_and_reports_missing_core(monkeypatch):
    py_core = ModuleType("mssql_py_core.mssql_py_core")
    py_core._ASYNC_JSON_SNAPSHOT_VERSION = 1
    monkeypatch.setattr(native, "load_py_core", lambda: py_core)
    with pytest.raises(NotSupportedError, match="JSON snapshot bridge"):
        native.json_snapshot_factory()

    failure = ImportError("missing core")

    def missing():
        raise failure

    monkeypatch.setattr(native, "load_py_core", missing)
    with pytest.raises(NotSupportedError) as caught:
        native.json_snapshot_factory()
    assert caught.value.__cause__ is failure


def test_native_json_snapshot_constructor_is_strict_and_private():
    pytest.importorskip("mssql_py_core.mssql_py_core", exc_type=ImportError)
    py_core = native.load_py_core()
    if not hasattr(py_core, "_ASYNC_JSON_SNAPSHOT_VERSION"):
        pytest.skip("Installed core predates the async snapshot bridge")
    snapshot = native.json_snapshot_factory()
    value = snapshot(' {"astral":"\U0001f600","escaped":"\\u0000"} ')
    assert type(value) is py_core._JsonSnapshot
    with pytest.raises(UnicodeError):
        snapshot("\ud800")
    with pytest.raises(TypeError):
        snapshot(b"{}")
    assert "_JsonSnapshot" not in async_query.__all__
    assert not hasattr(async_query, "_JsonSnapshot")


@pytest.mark.parametrize("version", (None, 0, 2, True, "1"))
@pytest.mark.parametrize(
    "factory,marker",
    (
        (native.streaming_tvp_factory, "_ASYNC_STREAMING_TVP_VERSION"),
        (native.require_json_result_support, "_ASYNC_JSON_RESULT_VERSION"),
    ),
)
def test_async_json_extension_capabilities_require_version_one(
    monkeypatch, version, factory, marker
):
    py_core = ModuleType("mssql_py_core.mssql_py_core")
    setattr(py_core, marker, version)
    py_core._StreamingTableValuedParameter = lambda *_args: None
    monkeypatch.setattr(native, "load_py_core", lambda: py_core)
    with pytest.raises(NotSupportedError, match="version 1"):
        factory()


def test_streaming_tvp_factory_returns_version_one_constructor(monkeypatch):
    py_core = ModuleType("mssql_py_core.mssql_py_core")
    py_core._ASYNC_STREAMING_TVP_VERSION = 1

    def stream(*args):
        pytest.fail("Resolving the factory must not construct a TVP")

    py_core._StreamingTableValuedParameter = stream
    monkeypatch.setattr(native, "load_py_core", lambda: py_core)
    assert native.streaming_tvp_factory() is stream


def test_streaming_tvp_capability_requires_carrier(monkeypatch):
    py_core = ModuleType("mssql_py_core.mssql_py_core")
    py_core._ASYNC_STREAMING_TVP_VERSION = 1
    monkeypatch.setattr(native, "load_py_core", lambda: py_core)
    with pytest.raises(NotSupportedError, match="streaming TVP bridge"):
        native.streaming_tvp_factory()


@pytest.mark.parametrize(
    "factory", (native.streaming_tvp_factory, native.require_json_result_support)
)
def test_async_json_extension_missing_runtime_reports_cause(monkeypatch, factory):
    missing = ImportError("missing native runtime")

    def load():
        raise missing

    monkeypatch.setattr(native, "load_py_core", load)
    with pytest.raises(NotSupportedError) as caught:
        factory()
    assert caught.value.__cause__ is missing


@pytest.mark.parametrize(
    "name", ("SQL_MONEY", "SQL_SMALLMONEY", "SQL_XML", "SQL_JSON", "SQL_VECTOR")
)
def test_async_type_hints_match_native_exports(name):
    py_core = pytest.importorskip("mssql_py_core.mssql_py_core", exc_type=ImportError)
    assert getattr(async_query, name) == getattr(py_core, name)
    assert isinstance(getattr(async_query, name), int)
    assert name in async_query.__all__
    assert name in dir(async_query)


def test_async_tvp_is_internal_native_constructor():
    pytest.importorskip("mssql_py_core.mssql_py_core", exc_type=ImportError)
    from mssql_python.async_query import _TableValuedParameter

    assert _TableValuedParameter is native.load_py_core().TableValuedParameter
    assert "_TableValuedParameter" not in async_query.__all__
    assert "_TableValuedParameter" in dir(async_query)
    assert not hasattr(async_query, "TableValuedParameter")
    value = _TableValuedParameter("TestType", [(4, 0, 0)], [(1,)], schema="dbo")
    assert (value.type_name, value.schema) == ("TestType", "dbo")
    assert (value.column_count, value.row_count, value.is_null) == (1, 1, False)
    assert _TableValuedParameter("dbo.TestType").is_null is True
    with pytest.raises(ValueError, match="requires column definitions"):
        _TableValuedParameter("dbo.TestType", rows=[(1,)])


def test_async_tvp_accepts_numeric_and_temporal_column_metadata():
    pytest.importorskip("mssql_py_core.mssql_py_core", exc_type=ImportError)
    from mssql_python.async_query import _TableValuedParameter

    columns = [
        (ConstantsDDBC.SQL_DECIMAL.value, 12, 2),
        (ConstantsDDBC.SQL_NUMERIC.value, 38, 10),
        (ConstantsDDBC.SQL_TYPE_TIME.value, 0, 3),
        (ConstantsDDBC.SQL_TYPE_TIMESTAMP.value, 0, 3),
        (ConstantsDDBC.SQL_DATETIMEOFFSET.value, 0, 3),
    ]
    populated_row = (
        Decimal("123.45"),
        Decimal("123.4500000000"),
        datetime.time(12, 34, 56, 123000),
        datetime.datetime(2024, 1, 2, 12, 34, 56, 123000),
        datetime.datetime(
            2024,
            1,
            2,
            12,
            34,
            56,
            123000,
            tzinfo=datetime.timezone(datetime.timedelta(hours=-5, minutes=-30)),
        ),
    )

    populated = _TableValuedParameter("dbo.MetadataType", columns, [populated_row])
    null_cells = _TableValuedParameter("dbo.MetadataType", columns, [(None,) * len(columns)])
    empty = _TableValuedParameter("dbo.MetadataType", columns, [])

    assert (populated.column_count, populated.row_count) == (len(columns), 1)
    assert (null_cells.column_count, null_cells.row_count) == (len(columns), 1)
    assert (empty.column_count, empty.row_count) == (len(columns), 0)


def test_async_native_exports_load_only_when_requested(monkeypatch):
    calls = []
    py_core = ModuleType("mssql_py_core")
    setattr(py_core, "SQL_JSON", 244)

    def load():
        calls.append(True)
        return py_core

    monkeypatch.setattr(async_query, "load_py_core", load)
    assert "SQL_JSON" in dir(async_query)
    assert not hasattr(async_query, "unknown_export")
    assert calls == []
    assert async_query.SQL_JSON == 244
    assert calls == [True]


@pytest.mark.parametrize("name", ("_TableValuedParameter", "SQL_VECTOR"))
def test_async_native_exports_report_missing_feature(monkeypatch, name):
    monkeypatch.setattr(async_query, "load_py_core", lambda: ModuleType("mssql_py_core"))
    with pytest.raises(ImportError, match="installed mssql-python-rs dependency"):
        getattr(async_query, name)
