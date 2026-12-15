import asyncio
import json
import threading
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
import pytest
from uuid import UUID, uuid4

from mssql_python.constants import ConstantsDDBC

mssql_py_core = pytest.importorskip("mssql_py_core", exc_type=ImportError)

import mssql_python
import mssql_python.async_query as async_query
from mssql_python.async_query import _AsyncConnection  # pyright: ignore[reportPrivateUsage]
from mssql_python.async_query import _AsyncCursor  # pyright: ignore[reportPrivateUsage]
from mssql_python.async_query import async_execute
from mssql_python import (
    DataError,
    DatabaseError,
    Json,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    SQL_INTEGER,
    SQL_JSON,
    SQL_WVARCHAR,
    TableValuedParameter,
)
from mssql_python.row import Row
from mssql_python.async_query import _native


@pytest.mark.asyncio
@pytest.mark.parametrize("mapped", (False, True))
async def test_public_tvp_adapter_is_lazy_and_preserves_json_snapshot(monkeypatch, mapped):
    consumed = []
    original = [1, Json(' {"items":[null]} '), "wide"]

    def rows():
        consumed.append(1)
        yield original
        consumed.append(2)
        original[:] = [2, None, "next"]
        yield original

    tvp = TableValuedParameter(
        "dbo.Documents", [("id", SQL_INTEGER), ("doc", SQL_JSON), ("text", SQL_WVARCHAR, 0)], rows()
    )

    class Snapshot:
        def __init__(self, text):
            self.text = text

    class Stream:
        def __init__(self, name, columns, rows):
            assert consumed == []
            assert name == "dbo.Documents"
            assert columns == [(4, 10, 0), (244, 0, 0), (-9, 2147483647, 0)]
            self.rows = rows

    monkeypatch.setattr(async_execute, "streaming_tvp_factory", lambda: Stream)
    monkeypatch.setattr(async_execute, "json_snapshot_factory", lambda: Snapshot)
    received = []

    class NativeCursor:
        description = None
        rowcount = 0

        async def execute(self, _operation, *args, **_kwargs):
            assert consumed == []
            stream = args[0]["docs"] if mapped else args[0]
            assert (args[0]["scalar"] if mapped else args[1]) == 42
            iterator = iter(stream.rows)
            received.append(next(iterator))
            assert consumed == [1]
            assert type(original[1]) is Json
            await asyncio.sleep(0)
            received.append(next(iterator))
            with pytest.raises(StopIteration):
                next(iterator)

    cursor = _AsyncCursor(NativeCursor())
    await cursor.execute("unused", {"docs": tvp, "scalar": 42} if mapped else (tvp, 42))
    assert received[0][0] == 1
    assert received[0][1].text == ' {"items":[null]} '
    assert received[1] == (2, None, "next")
    assert consumed == [1, 2]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    (
        TypeError("producer failed"),
        KeyError("source key"),
        KeyboardInterrupt(),
        asyncio.CancelledError(),
    ),
)
async def test_public_tvp_source_failure_preserved_and_metadata_reconciled(monkeypatch, failure):
    consumed = []

    def rows():
        consumed.append(1)
        yield (1,)
        consumed.append(2)
        raise failure

    tvp = TableValuedParameter("dbo.Ids", [("id", SQL_INTEGER)], rows())
    monkeypatch.setattr(
        async_execute, "streaming_tvp_factory", lambda: lambda name, columns, rows: rows
    )

    class NativeCursor:
        description = [("old", int, None, None, None, None, True)]
        rowcount = -1

        async def execute(self, _operation, values, **_kwargs):
            self.description = None
            try:
                list(values)
            except BaseException:
                # The adapter must preserve even exceptions translated by a core.
                raise RuntimeError("native source failed")

    cursor = _AsyncCursor(NativeCursor())
    cursor._initialize_result_metadata()
    with pytest.raises(type(failure)) as caught:
        await cursor.execute("unused", tvp)
    assert caught.value is failure
    assert consumed == [1, 2]
    assert cursor.description is None
    assert cursor._result_ready.is_set()


@pytest.mark.parametrize("cell", ({}, [], "{}"))
def test_public_tvp_json_cells_require_explicit_snapshots(monkeypatch, cell):
    monkeypatch.setattr(
        async_execute, "streaming_tvp_factory", lambda: lambda name, columns, rows: rows
    )
    monkeypatch.setattr(async_execute, "json_snapshot_factory", lambda: lambda text: text)
    row = [cell]
    value = TableValuedParameter("dbo.Docs", [("document", SQL_JSON)], [row])
    state = async_execute._TVPExecutionState()
    adapted = async_execute._adapt_tvp_parameters((value,), state)
    with pytest.raises(TypeError, match="TVP row 0, column document"):
        next(adapted[0])
    assert isinstance(state.error, TypeError)
    assert row[0] is cell


@pytest.mark.asyncio
@pytest.mark.parametrize("consume", (False, True))
async def test_public_tvp_type_error_reconciles_only_after_source_start(monkeypatch, consume):
    value = TableValuedParameter("dbo.Ids", [("id", SQL_INTEGER)], [(1,)])
    monkeypatch.setattr(
        async_execute, "streaming_tvp_factory", lambda: lambda name, columns, rows: rows
    )

    class NativeCursor:
        description = [("old", int, None, None, None, None, True)]

        async def execute(self, _operation, rows, **_kwargs):
            if consume:
                self.description = None
                assert next(rows) == (1,)
            raise TypeError("native conversion failed")

    cursor = _AsyncCursor(NativeCursor())
    cursor._initialize_result_metadata()
    before = cursor.description
    with pytest.raises(TypeError, match="native conversion failed"):
        await cursor.execute("unused", value)
    assert cursor.description is (None if consume else before)


def test_public_tvp_duplicate_binding_rejected_without_iteration(monkeypatch):
    calls = []

    def rows():
        calls.append(True)
        yield (1,)

    value = TableValuedParameter("dbo.Ids", [("id", SQL_INTEGER)], rows())
    monkeypatch.setattr(
        async_execute, "streaming_tvp_factory", lambda: lambda name, columns, rows: rows
    )
    with pytest.raises(ValueError, match="more than once"):
        async_execute._adapt_tvp_parameters((value, value), async_execute._TVPExecutionState())
    assert not calls


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "hook,expected_error,message",
    (
        ("missing", NotSupportedError, "lacks cancellation settlement"),
        ("cancelled", OperationalError, "settlement was cancelled"),
    ),
)
async def test_public_tvp_cancellation_reports_unverified_settlement(
    monkeypatch, hook, expected_error, message
):
    value = TableValuedParameter("dbo.Ids", [("id", SQL_INTEGER)], [(1,)])
    monkeypatch.setattr(
        async_execute, "streaming_tvp_factory", lambda: lambda name, columns, rows: rows
    )

    class NativeCursor:
        description = None

        def execute(self, *_args, **_kwargs):
            operation = asyncio.get_running_loop().create_future()
            operation.cancel()
            if hook == "cancelled":
                settlement = asyncio.get_running_loop().create_future()
                settlement.cancel()
                operation._cancel_and_settle = lambda: settlement
            return operation

    cursor = _AsyncCursor(NativeCursor())
    with pytest.raises(asyncio.CancelledError) as caught:
        await cursor.execute("unused", value)
    assert isinstance(caught.value.__cause__, expected_error)
    assert message in str(caught.value.__cause__)
    assert cursor._result_ready.is_set()


@pytest.mark.asyncio
@pytest.mark.parametrize("cleanup_fails", (False, True))
async def test_public_tvp_cancellation_waits_for_settlement_despite_repeated_cancel(
    monkeypatch, cleanup_fails
):
    entered, settling, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    value = TableValuedParameter("dbo.Ids", [("id", SQL_INTEGER)], [(1,)])
    monkeypatch.setattr(
        async_execute, "streaming_tvp_factory", lambda: lambda name, columns, rows: rows
    )
    failure = RuntimeError("Connection is broken after interrupted TVP")

    class NativeCursor:
        description = [("old", int, None, None, None, None, True)]

        def execute(self, *_args, **_kwargs):
            future = asyncio.get_running_loop().create_future()
            self.description = None

            async def settle():
                settling.set()
                await release.wait()
                if cleanup_fails:
                    raise failure

            future._cancel_and_settle = settle
            entered.set()
            return future

    cursor = _AsyncCursor(NativeCursor())
    cursor._initialize_result_metadata()

    async def execute():
        try:
            await cursor.execute("unused", value)
        except asyncio.CancelledError as error:
            # Inspect the driver's exception before asyncio can replace it at the task boundary.
            if cleanup_fails:
                assert isinstance(error.__cause__, OperationalError)
                assert error.__cause__.__cause__ is failure
            raise

    task = asyncio.create_task(execute())
    await entered.wait()
    task.cancel()
    await settling.wait()
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    assert not cursor._result_ready.is_set()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert task.cancelled()
    assert cursor._result_ready.is_set()
    assert cursor.description is None


@pytest.mark.asyncio
@pytest.mark.parametrize("batch", (False, True))
async def test_public_tvp_preflight_failure_does_not_consume_rows(monkeypatch, batch):
    def rows():
        pytest.fail("Preflight must not consume the public TVP")
        yield

    value = TableValuedParameter("dbo.Ids", [("id", SQL_INTEGER)], rows())
    monkeypatch.setattr(_native, "load_py_core", lambda: object())

    class NativeCursor:
        description = [("old", int, None, None, None, None, True)]

        def execute(self, *_args, **_kwargs):
            pytest.fail("Missing bridge must fail before native execute")

        async def executemany(self, _operation, rows, **_kwargs):
            list(rows)

    cursor = _AsyncCursor(NativeCursor())
    cursor._initialize_result_metadata()
    before = cursor.description
    with pytest.raises(NotSupportedError, match="executemany" if batch else "streaming TVP bridge"):
        if batch:
            await cursor.executemany("unused", [(value,)])
        else:
            await cursor.execute("unused", value)
    assert cursor.description is before


@pytest.mark.asyncio
@pytest.mark.parametrize("use_prepare", (False, True))
@pytest.mark.parametrize("mapped", (False, True))
@pytest.mark.parametrize("objects", (False, True))
async def test_public_tvp_json_native_roundtrip(
    async_json_cursor, async_connection, use_prepare, mapped, objects
):
    cursor = async_json_cursor
    type_name = f"dbo.JsonDocuments_{uuid4().hex}"
    await cursor.execute(f"CREATE TYPE {type_name} AS TABLE (id INT, doc JSON)", use_prepare=False)
    await async_connection.commit()
    consumed = []
    expected = [
        (1, {"items": [None, "\U0001f600", "\x00"]}),
        (2, None),
        (3, {"large": "\u4e2d" * 20000}),
        (4, [1, None, {"nested": True}]),
    ]

    def rows():
        for index, value in expected:
            consumed.append(index)
            yield (index, None if value is None else Json(value))

    try:
        assert cursor.json_output == "text"
        if objects:
            cursor.json_output = "objects"
        value = TableValuedParameter(type_name, [("id", SQL_INTEGER), ("doc", SQL_JSON)], rows())
        assert consumed == []
        operation = (
            "SELECT id, doc, %(extra)s AS extra FROM %(docs)s ORDER BY id"
            if mapped
            else "SELECT id, doc, ? AS extra FROM ? ORDER BY id"
        )
        parameters = {"docs": value, "extra": 7} if mapped else (7, value)
        await cursor.execute(operation, parameters, use_prepare=use_prepare)
        actual = await cursor.fetchall()
        if objects:
            assert [(row.id, row.doc) for row in actual] == expected
        else:
            assert all(row.doc is None or type(row.doc) is str for row in actual)
            assert [
                (row.id, None if row.doc is None else json.loads(row.doc)) for row in actual
            ] == expected
        assert all(row.extra == 7 for row in actual)
        assert consumed == [1, 2, 3, 4]
        empty = TableValuedParameter(type_name, value.columns, [])
        await cursor.execute("SELECT COUNT(*) FROM ?", empty, use_prepare=use_prepare)
        assert (await cursor.fetchone())[0] == 0
        nulls = TableValuedParameter(type_name, value.columns, [(None, None)])
        await cursor.execute("SELECT * FROM ?", nulls, use_prepare=use_prepare)
        assert (await cursor.fetchone()) == [None, None]
    finally:
        await cursor.execute(f"DROP TYPE {type_name}", use_prepare=False)
        await async_connection.commit()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure_type", (TypeError, KeyError, KeyboardInterrupt, asyncio.CancelledError)
)
async def test_public_tvp_json_native_source_failure_no_replay(
    async_json_cursor, async_connection, async_connection_string, failure_type
):
    cursor = async_json_cursor
    type_name = f"dbo.JsonFailure_{uuid4().hex}"
    await cursor.execute(f"CREATE TYPE {type_name} AS TABLE (doc JSON)", use_prepare=False)
    await async_connection.commit()
    pulled = []
    failure = failure_type("deliberate public TVP producer failure")

    def rows():
        pulled.append(1)
        yield (Json({"large": "x" * 20000}),)
        pulled.append(2)
        raise failure

    value = TableValuedParameter(type_name, [("doc", SQL_JSON)], rows())
    try:
        with pytest.raises(failure_type) as caught:
            await cursor.execute("SELECT * FROM ?", value, use_prepare=False)
        assert caught.value is failure
        assert pulled == [1, 2]
        assert cursor.description is None
        # A safely retired connection is also permitted; never silently reconnect.
        try:
            await cursor.execute("SELECT 42", use_prepare=False)
        except OperationalError as error:
            assert "broken" in str(error).lower()
        else:
            assert (await cursor.fetchone())[0] == 42
    finally:
        async with await _AsyncConnection.connect(
            async_connection_string, autocommit=True
        ) as cleanup:
            await cleanup.cursor().execute(f"DROP TYPE IF EXISTS {type_name}", use_prepare=False)


@pytest.mark.asyncio
async def test_public_tvp_native_procedure_is_single_invocation_and_cooperative(
    async_json_cursor, async_connection
):
    cursor = async_json_cursor
    suffix = uuid4().hex
    type_name, procedure = f"dbo.JsonRows_{suffix}", f"dbo.JsonProc_{suffix}"
    await cursor.execute(f"CREATE TYPE {type_name} AS TABLE (id INT, doc JSON)", use_prepare=False)
    await cursor.execute("CREATE TABLE #public_tvp_calls (id INT)", use_prepare=False)
    await cursor.execute(
        f"CREATE PROCEDURE {procedure} @rows {type_name} READONLY AS "
        "BEGIN SET NOCOUNT ON; INSERT INTO #public_tvp_calls VALUES (1); "
        "SELECT id, doc FROM @rows ORDER BY id; END",
        use_prepare=False,
    )
    await async_connection.commit()
    loop, thread = asyncio.get_running_loop(), threading.get_ident()
    ticks = []

    def rows():
        for index in range(1000):
            assert asyncio.get_running_loop() is loop
            assert threading.get_ident() == thread
            if index:
                assert ticks[-1] == index - 1
            loop.call_soon(ticks.append, index)
            yield (index, Json({"index": index}))

    try:
        cursor.json_output = "objects"
        value = TableValuedParameter(type_name, [("id", SQL_INTEGER), ("doc", SQL_JSON)], rows())
        await cursor.execute(f"EXEC {procedure} ?", value, use_prepare=False)
        actual = await cursor.fetchall()
        assert [(row.id, row.doc) for row in actual] == [
            (index, {"index": index}) for index in range(1000)
        ]
        assert ticks == list(range(1000))
        await cursor.execute("SELECT COUNT(*) FROM #public_tvp_calls", use_prepare=False)
        assert (await cursor.fetchone())[0] == 1
    finally:
        await cursor.execute(f"DROP PROCEDURE {procedure}", use_prepare=False)
        await cursor.execute(f"DROP TYPE {type_name}", use_prepare=False)
        await async_connection.commit()


@pytest.mark.asyncio
@pytest.mark.parametrize("text", ("{broken", '"scalar"', "null"))
async def test_public_tvp_json_native_server_validates_snapshot(
    async_json_cursor, async_connection, text
):
    cursor = async_json_cursor
    type_name = f"dbo.JsonInvalid_{uuid4().hex}"
    await cursor.execute(f"CREATE TYPE {type_name} AS TABLE (doc JSON)", use_prepare=False)
    await async_connection.commit()
    value = TableValuedParameter(type_name, [("doc", SQL_JSON)], [(Json(text),)])
    try:
        with pytest.raises(DatabaseError) as caught:
            await cursor.execute("SELECT * FROM ?", value, use_prepare=False)
        assert caught.value.__cause__ is not None
        assert getattr(caught.value, "sql_errors", None)
        await cursor.execute("SELECT 42", use_prepare=False)
        assert (await cursor.fetchone())[0] == 42
    finally:
        await cursor.execute(f"DROP TYPE {type_name}", use_prepare=False)
        await async_connection.commit()


@pytest.mark.asyncio
async def test_public_tvp_native_cancellation_stops_producer_and_settles(
    async_json_cursor, async_connection, async_connection_string
):
    cursor = async_json_cursor
    type_name = f"dbo.JsonCancel_{uuid4().hex}"
    await cursor.execute(f"CREATE TYPE {type_name} AS TABLE (doc JSON)", use_prepare=False)
    await async_connection.commit()
    pulled = []
    loop = asyncio.get_running_loop()

    def rows():
        for index in range(1000):
            pulled.append(index)
            if index == 3:
                loop.call_soon(task.cancel)
            yield (Json({"large": "\u4e2d" * 20000}),)

    value = TableValuedParameter(type_name, [("doc", SQL_JSON)], rows())
    task = asyncio.create_task(cursor.execute("SELECT * FROM ?", value, use_prepare=False))
    try:
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=15)
        count = len(pulled)
        assert 4 <= count < 1000
        await asyncio.sleep(0)
        assert len(pulled) == count
        assert cursor.description is None
        try:
            await cursor.execute("SELECT 42", use_prepare=False)
        except OperationalError as error:
            assert "broken" in str(error).lower()
        else:
            assert (await cursor.fetchone())[0] == 42
    finally:
        if not task.done():
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        async with await _AsyncConnection.connect(
            async_connection_string, autocommit=True
        ) as cleanup:
            await cleanup.cursor().execute(f"DROP TYPE IF EXISTS {type_name}", use_prepare=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("nulls", (False, True))
@pytest.mark.usefixtures("async_streaming_tvp_runtime")
async def test_public_tvp_native_variable_numeric_temporal_metadata(
    async_cursor, async_connection, nulls
):
    cursor = async_cursor
    type_name = f"dbo.PublicMetadata_{uuid4().hex}"
    await cursor.execute(
        f"CREATE TYPE {type_name} AS TABLE (wide NVARCHAR(MAX), narrow VARCHAR(MAX), "
        "binary_value VARBINARY(MAX), amount DECIMAL(12,2), clock TIME(3), stamp DATETIME2(3))",
        use_prepare=False,
    )
    await async_connection.commit()
    columns = [
        ("wide", ConstantsDDBC.SQL_WLONGVARCHAR.value, 0),
        ("narrow", ConstantsDDBC.SQL_LONGVARCHAR.value, 0),
        ("binary_value", ConstantsDDBC.SQL_LONGVARBINARY.value, 0),
        ("amount", ConstantsDDBC.SQL_DECIMAL.value, 12, 2),
        ("clock", ConstantsDDBC.SQL_TYPE_TIME.value, 0, 3),
        ("stamp", ConstantsDDBC.SQL_TYPE_TIMESTAMP.value, 0, 3),
    ]
    row = (
        "\U0001f600" * 5000,
        "x" * 9000,
        b"\x00\xff" * 5000,
        Decimal("123.45"),
        time(12, 34, 56, 123000),
        datetime(2026, 1, 2, 12, 34, 56, 123000),
    )
    if nulls:
        row = (None,) * len(row)
    try:
        value = TableValuedParameter(type_name, columns, [row])
        await cursor.execute("SELECT * FROM ?", value, use_prepare=False)
        assert tuple(await cursor.fetchone()) == row
        assert cursor.description[3][4:6] == (12, 2)
        assert [column[5] for column in cursor.description[4:]] == [3, 3]
    finally:
        await cursor.execute(f"DROP TYPE {type_name}", use_prepare=False)
        await async_connection.commit()


@pytest.mark.asyncio
@pytest.mark.usefixtures("async_streaming_tvp_runtime")
async def test_public_tvp_native_busy_connection_does_not_pull_rejected_source(
    async_cursor, async_connection
):
    cursor = async_cursor
    type_name = f"dbo.PublicBusy_{uuid4().hex}"
    await cursor.execute(f"CREATE TYPE {type_name} AS TABLE (id INT)", use_prepare=False)
    await async_connection.commit()
    other = async_connection.cursor()
    pulled = []
    attempts = []
    loop = asyncio.get_running_loop()

    def rejected_rows():
        pulled.append(True)
        yield (42,)

    rejected = TableValuedParameter(type_name, [("id", SQL_INTEGER)], rejected_rows())

    async def attempt():
        with pytest.raises(OperationalError, match="Connection is busy"):
            await other.execute("SELECT * FROM ?", rejected, use_prepare=False)

    def rows():
        for index in range(1000):
            if not index:
                attempts.append(loop.create_task(attempt()))
            yield (index,)

    value = TableValuedParameter(type_name, [("id", SQL_INTEGER)], rows())
    try:
        await cursor.execute("SELECT SUM(id) FROM ?", value, use_prepare=False)
        assert (await cursor.fetchone())[0] == sum(range(1000))
        assert not await cursor.nextset()
        assert len(attempts) == 1
        await attempts[0]
        assert not pulled
    finally:
        if attempts:
            await asyncio.gather(*attempts, return_exceptions=True)
        await other.close()
        await cursor.execute(f"DROP TYPE {type_name}", use_prepare=False)
        await async_connection.commit()


@pytest.mark.asyncio
@pytest.mark.usefixtures("async_streaming_tvp_runtime")
async def test_public_tvp_native_conflicting_hint_preserves_source_and_result(async_cursor):
    cursor = async_cursor
    await cursor.execute("SELECT 7 AS previous", use_prepare=False)
    before = cursor.description
    pulled = []

    def rows():
        pulled.append(True)
        yield (1,)

    value = TableValuedParameter("dbo.NotNeededForPreflight", [("id", SQL_INTEGER)], rows())
    cursor.setinputsizes([SQL_INTEGER])
    try:
        with pytest.raises(TypeError, match="setinputsizes hints"):
            await cursor.execute("SELECT * FROM ?", value, use_prepare=False)
        assert not pulled
        assert cursor.description is before
        assert (await cursor.fetchone()).previous == 7
    finally:
        cursor.setinputsizes(None)


@pytest.mark.asyncio
@pytest.mark.parametrize("batch", (False, True))
@pytest.mark.parametrize("shape", ("positional", "tuple", "list", "row", "named"))
@pytest.mark.parametrize("kind", ("dict", "list", "text"))
async def test_json_snapshot_adaptation_preserves_owned_text(monkeypatch, batch, shape, kind):
    source = {"items": [None, "\U0001f600", "\x00"]}
    text = ' \n{"key":1,"key":2,"escaped":"\\u0000","astral":"\U0001f600"}\t'
    dumps = []
    real_dumps = json.dumps

    def counted_dumps(*args, **kwargs):
        dumps.append(True)
        return real_dumps(*args, **kwargs)

    monkeypatch.setattr(json, "dumps", counted_dumps)
    value = Json(source if kind == "dict" else source["items"] if kind == "list" else text)
    expected = value._text
    assert len(dumps) == (kind != "text")
    source["items"].append("changed after snapshot")

    def forbidden(*_args, **_kwargs):
        pytest.fail("A snapshot must not be parsed or serialized again")

    monkeypatch.setattr(json, "dumps", forbidden)
    monkeypatch.setattr(json, "loads", forbidden)

    class Snapshot:
        def __init__(self, text):
            self.text = text

    monkeypatch.setattr(async_execute, "json_snapshot_factory", lambda: Snapshot)
    plain = object()
    values = (value, None, plain)
    if shape == "list":
        parameters = list(values)
    elif shape == "row":
        parameters = Row(values, {"doc": 0, "null": 1, "plain": 2})
    elif shape == "named":
        parameters = dict(zip(("doc", "null", "plain"), values))
    else:
        parameters = values

    received = []

    class NativeCursor:
        description = None
        rowcount = 0

        async def execute(self, _operation, *args, **_kwargs):
            received.append(args[0] if shape == "named" else args)
            await asyncio.sleep(0)

        async def executemany(self, _operation, rows, **_kwargs):
            received.extend(rows)
            await asyncio.sleep(0)

    cursor = _AsyncCursor(NativeCursor())
    if batch:
        await cursor.executemany("unused", iter([parameters, parameters]))
    elif shape == "positional":
        await cursor.execute("unused", *parameters)
    else:
        await cursor.execute("unused", parameters)
    assert len(received) == (2 if batch else 1)
    for row in received:
        actual = list(row.values()) if shape == "named" else row
        assert isinstance(actual[0], Snapshot)
        assert actual[0].text == expected
        assert actual[1] is None
        assert actual[2] is plain
    assert (parameters["doc"] if shape == "named" else parameters[0]) is value


@pytest.mark.asyncio
@pytest.mark.parametrize("batch", (False, True))
async def test_json_missing_bridge_preserves_previous_result(monkeypatch, batch):
    monkeypatch.setattr(_native, "load_py_core", lambda: object())
    consumed = []

    def rows():
        consumed.append(1)
        yield (Json({}),)
        consumed.append(2)
        yield (Json([]),)

    class NativeCursor:
        description = [("value", int, None, None, None, None, True)]
        rowcount = -1

        def execute(self, *_args, **_kwargs):
            pytest.fail("Missing bridge must reject before execute")

        async def executemany(self, _operation, parameters, **_kwargs):
            list(parameters)
            pytest.fail("Missing bridge must reject before dispatch")

        async def fetchone(self):
            return (42,)

    cursor = _AsyncCursor(NativeCursor())
    cursor._initialize_result_metadata()
    description = cursor.description
    generation = cursor._result_generation
    with pytest.raises(NotSupportedError, match="JSON snapshot bridge"):
        if batch:
            await cursor.executemany("SELECT ?", rows())
        else:
            await cursor.execute("SELECT ?", Json({}))
    assert consumed == ([1] if batch else [])
    assert cursor.description is description
    assert cursor._result_generation == generation
    assert cursor._result_ready.is_set()
    assert (await cursor.fetchone()).value == 42


def test_json_adapter_does_not_infer_or_walk_nested_values(monkeypatch):
    def forbidden():
        pytest.fail("Ordinary values must not load a snapshot bridge")

    monkeypatch.setattr(async_execute, "json_snapshot_factory", forbidden)
    for parameters in (
        (None, "{}", {"nested": Json({})}),
        {"doc": {"nested": Json([])}},
        (type("Pretender", (), {"_text": "{}"})(),),
    ):
        assert async_execute._adapt_json_parameters(parameters) is parameters


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", (TypeError("bad snapshot"), StopIteration("bad snapshot")))
async def test_json_batch_conversion_failure_does_not_truncate_to_success(monkeypatch, failure):
    consumed = []

    def rows():
        consumed.append(1)
        yield (Json({}),)
        consumed.append(2)
        yield (Json([]),)

    def factory():
        raise failure

    monkeypatch.setattr(async_execute, "json_snapshot_factory", factory)

    class NativeCursor:
        async def executemany(self, _operation, parameters, **_kwargs):
            list(parameters)
            pytest.fail("Conversion failure must prevent dispatch")

    cursor = _AsyncCursor(NativeCursor())
    with pytest.raises(RuntimeError if isinstance(failure, StopIteration) else TypeError) as caught:
        await cursor.executemany("SELECT ?", rows())
    if isinstance(failure, StopIteration):
        assert caught.value.__cause__ is failure  # Coroutine StopIteration follows PEP 479.
    else:
        assert caught.value is failure
    assert consumed == [1]


@pytest.mark.asyncio
@pytest.mark.parametrize("use_prepare", (False, True))
@pytest.mark.parametrize("mapped", (False, True))
@pytest.mark.parametrize(
    "value",
    (
        {"items": [None, True, "\u03bb\U0001f600", "\x00"]},
        [None, 42, {"v": "\u4e2d"}],
        ' \n{"key":1,"key":2,"escaped":"\\u0000","number":1.00}\t',
        {"large": "\u4e2d\U0001f600" * 20000},
    ),
)
async def test_json_native_snapshot_roundtrip(async_json_cursor, use_prepare, mapped, value):
    cursor = async_json_cursor
    snapshot = Json(value)
    expected = json.loads(snapshot._text)
    if isinstance(value, str):
        # Compare server normalization separately from exact adapter snapshot tests.
        await cursor.execute("SELECT CAST(? AS JSON)", value)
        expected = json.loads((await cursor.fetchone())[0])
    for reset in (True, False):
        parameters = {"doc": snapshot} if mapped else (snapshot,)
        await cursor.execute(
            "SELECT %(doc)s AS doc" if mapped else "SELECT ? AS doc",
            parameters,
            use_prepare=use_prepare,
            reset_cursor=reset,
        )
        row = await cursor.fetchone()
        assert type(row.doc) is str
        assert json.loads(row.doc) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("use_prepare", (False, True))
@pytest.mark.parametrize("mapped", (False, True))
async def test_json_native_batches_and_nulls(async_json_cursor, use_prepare, mapped):
    cursor = async_json_cursor
    await cursor.execute("CREATE TABLE #async_json (id INT, doc JSON)", use_prepare=False)
    try:
        rows = [(1, None), (2, Json({"v": None})), (3, Json([1, None])), (4, Json(' {"v":4} '))]
        parameters = ({"id": index, "doc": doc} for index, doc in rows) if mapped else iter(rows)
        operation = (
            "INSERT INTO #async_json VALUES (%(id)s, %(doc)s)"
            if mapped
            else ("INSERT INTO #async_json VALUES (?, ?)")
        )
        await cursor.executemany(operation, parameters, use_prepare=use_prepare)
        cursor.setinputsizes([4, async_query.SQL_JSON])
        null_rows = (
            [{"id": 5, "doc": None}, {"id": 6, "doc": None}] if mapped else ((5, None), (6, None))
        )
        await cursor.executemany(operation, null_rows, use_prepare=use_prepare)
        cursor.setinputsizes(None)
        await cursor.execute("SELECT id, doc FROM #async_json ORDER BY id")
        fetched = await cursor.fetchall()
        assert [(row.id, None if row.doc is None else json.loads(row.doc)) for row in fetched] == [
            (1, None),
            (2, {"v": None}),
            (3, [1, None]),
            (4, {"v": 4}),
            (5, None),
            (6, None),
        ]
    finally:
        cursor.setinputsizes(None)
        await cursor.execute("DROP TABLE IF EXISTS #async_json", use_prepare=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("use_prepare", (False, True))
@pytest.mark.parametrize("batch", (False, True))
async def test_json_native_hint_conflicts_and_legacy_hint(async_json_cursor, use_prepare, batch):
    cursor = async_json_cursor
    snapshot = Json(' {"value":[1,null]} ')
    await cursor.execute("SELECT 1 AS value UNION ALL SELECT 2 ORDER BY value")
    assert await cursor.fetchone() == [1]
    description = cursor.description
    generation = cursor._result_generation
    for hint in (12, (244, 1, 0), (244, 0, 1)):
        cursor.setinputsizes([hint])
        with pytest.raises(TypeError):
            if batch:
                await cursor.executemany("SELECT ?", [(snapshot,)], use_prepare=use_prepare)
            else:
                await cursor.execute("SELECT ?", snapshot, use_prepare=use_prepare)
        assert cursor.description is description
        assert cursor._result_generation == generation
    assert await cursor.fetchone() == [2]
    try:
        for value in (snapshot, {"value": [1, None]}, [1, None], None):
            cursor.setinputsizes([244])
            if batch:
                await cursor.executemany(
                    "SELECT %(doc)s", [{"doc": value}], use_prepare=use_prepare
                )
            else:
                await cursor.execute("SELECT %(doc)s", {"doc": value}, use_prepare=use_prepare)
            row = await cursor.fetchone()
            expected = {"value": [1, None]} if isinstance(value, Json) else value
            assert (None if row[0] is None else json.loads(row[0])) == expected
    finally:
        cursor.setinputsizes(None)


@pytest.mark.asyncio
@pytest.mark.parametrize("use_prepare", (False, True))
@pytest.mark.parametrize("failure", (RuntimeError("source stopped"), asyncio.CancelledError()))
async def test_json_native_producer_failure_is_eager_and_recoverable(
    async_json_cursor, use_prepare, failure
):
    cursor = async_json_cursor
    await cursor.execute("CREATE TABLE #async_json_failure (doc JSON)", use_prepare=False)
    consumed = []

    def rows():
        consumed.append(1)
        yield (Json({"v": 1}),)
        consumed.append(2)
        raise failure

    try:
        await cursor.execute("SELECT 1 AS value UNION ALL SELECT 2 ORDER BY value")
        assert await cursor.fetchone() == [1]
        description = cursor.description
        with pytest.raises(type(failure)) as caught:
            await cursor.executemany(
                "INSERT INTO #async_json_failure VALUES (?)", rows(), use_prepare=use_prepare
            )
        assert caught.value is failure
        assert consumed == [1, 2]
        assert cursor.description is description
        assert await cursor.fetchone() == [2]
        await cursor.execute("SELECT COUNT(*) FROM #async_json_failure")
        assert await cursor.fetchone() == [0]
        await cursor.execute(
            "INSERT INTO #async_json_failure VALUES (?)", Json({"recovered": True})
        )
    finally:
        await cursor.execute("DROP TABLE IF EXISTS #async_json_failure", use_prepare=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("text", ("", "{", "null", '"scalar"'))
@pytest.mark.parametrize("use_prepare", (False, True))
@pytest.mark.parametrize("batch", (False, True))
async def test_json_native_invalid_text_and_cursor_recovery(
    async_json_cursor, text, use_prepare, batch
):
    cursor = async_json_cursor
    operation = "SELECT ? AS doc, ? AS following"
    with pytest.raises(DatabaseError, match="JSON"):
        if batch:
            await cursor.executemany(operation, [(Json(text), 42)], use_prepare=use_prepare)
        else:
            await cursor.execute(operation, Json(text), 42, use_prepare=use_prepare)
        await cursor.fetchall()
    await cursor.execute(operation, Json({"recovered": True}), 42, use_prepare=use_prepare)
    row = await cursor.fetchone()
    assert json.loads(row.doc) == {"recovered": True}
    assert row.following == 42


@pytest.mark.asyncio
@pytest.mark.parametrize("batch", (False, True))
async def test_json_native_cancelled_operation_drains_or_retires(
    async_json_cursor, async_connection_string, batch, record_property
):
    cursor = async_json_cursor
    await cursor.execute("SELECT @@SPID")
    session_id = (await cursor.fetchone())[0]
    observer_connection = await _AsyncConnection.connect(async_connection_string, autocommit=True)
    observer = observer_connection.cursor()
    operation = "WAITFOR DELAY '00:00:10'; SELECT ? AS doc"
    value = Json({"large": "\U0001f600" * 20000})
    task = asyncio.create_task(
        cursor.executemany(operation, [(value,)], use_prepare=False)
        if batch
        else cursor.execute(operation, value, use_prepare=False)
    )
    try:

        async def wait_for_request(present):
            deadline = asyncio.get_running_loop().time() + 15
            while True:
                await observer.execute(
                    "SELECT COUNT(*) FROM sys.dm_exec_requests "
                    "WHERE session_id = ? AND wait_type = 'WAITFOR'",
                    session_id,
                )
                waiting = (await observer.fetchone())[0] != 0
                if waiting is present:
                    return
                assert asyncio.get_running_loop().time() < deadline
                await asyncio.sleep(0.02)

        await wait_for_request(True)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await wait_for_request(False)
        if await _wait_for_json_recovery(cursor):
            assert json.loads((await cursor.fetchone())[0]) == {"recovered": True}
            record_property("cancellation_outcome", "connection reusable")
        else:
            record_property("cancellation_outcome", "connection retired")
    finally:
        if not task.done():
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        await observer.close()
        await observer_connection.close()


async def _wait_for_json_recovery(cursor, timeout=5):
    async def probe():
        while True:
            try:
                await cursor.execute("SELECT ?", Json({"recovered": True}))
            except OperationalError as error:
                cause = str(error.__cause__)
                if cause.startswith("Connection is broken"):
                    return False
                if not cause.startswith("Connection is busy"):
                    raise
                # ATTENTION settlement can outlive the server's visible request.
                await asyncio.sleep(0.02)
            else:
                return True

    return await asyncio.wait_for(probe(), timeout)


@pytest.mark.asyncio
@pytest.mark.parametrize("retired", (False, True))
async def test_json_recovery_retries_busy_until_reusable_or_retired(retired):
    busy = OperationalError("Async operation failed", "")
    busy.__cause__ = RuntimeError("Connection is busy with another cursor operation")
    broken = OperationalError("Async operation failed", "")
    broken.__cause__ = RuntimeError("Connection is broken after cancellation")
    cursor = SimpleNamespace(
        execute=AsyncMock(side_effect=[busy, busy, broken if retired else None])
    )

    assert await _wait_for_json_recovery(cursor) is (not retired)
    assert cursor.execute.await_count == 3


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    (OperationalError("Unexpected network error", ""), RuntimeError("Unexpected failure")),
)
async def test_json_recovery_does_not_retry_other_errors(failure):
    cursor = SimpleNamespace(execute=AsyncMock(side_effect=failure))

    with pytest.raises(type(failure)) as caught:
        await _wait_for_json_recovery(cursor)

    assert caught.value is failure
    cursor.execute.assert_awaited_once()


@pytest.mark.asyncio
async def test_json_recovery_busy_has_a_bounded_deadline():
    busy = OperationalError("Async operation failed", "")
    busy.__cause__ = RuntimeError("Connection is busy with another cursor operation")
    cursor = SimpleNamespace(execute=AsyncMock(side_effect=busy))

    with pytest.raises(asyncio.TimeoutError):
        await _wait_for_json_recovery(cursor, timeout=0.01)

    assert cursor.execute.await_count >= 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("method", "error", "public_error"),
    (
        (
            "execute",
            TypeError("The SQL contains 2 parameter markers, but 1 parameters were supplied"),
            ProgrammingError,
        ),
        (
            "executemany",
            TypeError("Parameter style mismatch: expected positional parameters"),
            ProgrammingError,
        ),
        (
            "execute",
            RuntimeError("Connection is busy with another cursor operation"),
            OperationalError,
        ),
    ),
)
async def test_rejected_execution_preserves_pending_result_state(method, error, public_error):
    class RejectingNativeCursor:
        description = [("value", int, None, None, None, None, True)]
        rowcount = 1
        arraysize = 1

        async def execute(self, *_args, **_kwargs):
            raise error

        async def executemany(self, *_args, **_kwargs):
            raise error

        async def fetchone(self):
            self.rowcount = 2
            return (2,)

    class StatefulAsyncCursor(_AsyncCursor):
        def seed_result_state(self):
            self._description = [("value", int, None, None, None, None, True)]
            self._column_map = {"value": 0}
            self._fetched_row_count = 1
            self._fetch_rowcount = 1

    cursor = StatefulAsyncCursor(RejectingNativeCursor())
    cursor.seed_result_state()

    with pytest.raises(public_error):
        if method == "execute":
            await cursor.execute("SELECT ?, ?", 1)
        else:
            await cursor.executemany("SELECT ?", [(1,)])

    row = await cursor.fetchone()
    assert row is not None
    assert row == [2]
    assert row.value == 2
    assert cursor.rowcount == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("consume_on_call", (False, True))
@pytest.mark.parametrize("yield_before_failure", (False, True))
@pytest.mark.parametrize(
    "failure",
    (
        RuntimeError("Connection is closed"),
        TypeError("Parameter style mismatch: iterator failure"),
        asyncio.CancelledError("iterator failure"),
    ),
)
async def test_executemany_preserves_iterator_exception_identity(
    consume_on_call, yield_before_failure, failure
):
    def rows():
        if yield_before_failure:
            yield (3,)
        raise failure

    class ConsumingNativeCursor:
        description = [("value", int, None, None, None, None, True)]
        rowcount = 1
        arraysize = 1

        def executemany(self, _operation, parameters, **_kwargs):
            if consume_on_call:
                list(parameters)

            async def complete():
                if not consume_on_call:
                    list(parameters)

            return complete()

        async def fetchone(self):
            self.rowcount = 2
            return (2,)

    class StatefulAsyncCursor(_AsyncCursor):
        def seed_result_state(self):
            self._description = [("value", int, None, None, None, None, True)]
            self._column_map = {"value": 0}
            self._fetched_row_count = 1
            self._fetch_rowcount = 1

    cursor = StatefulAsyncCursor(ConsumingNativeCursor())
    cursor.seed_result_state()
    description = cursor.description
    generation = getattr(cursor, "_result_generation")

    with pytest.raises(type(failure)) as caught:
        await cursor.executemany("SELECT ?", rows())

    assert caught.value is failure
    assert cursor.description is description
    assert getattr(cursor, "_result_generation") == generation
    assert cursor.rowcount == 1
    row = await cursor.fetchone()
    assert row is not None
    assert row.value == 2
    assert cursor.rowcount == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ("execute", "executemany"))
async def test_missing_named_parameter_preserves_result_snapshot(async_cursor, monkeypatch, method):
    monkeypatch.setattr(mssql_python, "lowercase", False)
    monkeypatch.setattr(mssql_python, "native_uuid", False)
    await async_cursor.execute(
        "SELECT CAST('6F9619FF-8B86-D011-B42D-00C04FC964FF' AS UNIQUEIDENTIFIER) "
        "AS MixedGuid FROM (VALUES (1), (2)) AS numbered(ordinal) ORDER BY ordinal"
    )
    first = await async_cursor.fetchone()
    assert first is not None
    assert isinstance(first.MixedGuid, str)
    assert async_cursor.rowcount == 1
    previous_description = async_cursor.description
    previous_generation = getattr(async_cursor, "_result_generation")

    monkeypatch.setattr(mssql_python, "lowercase", True)
    monkeypatch.setattr(mssql_python, "native_uuid", True)
    with pytest.raises(KeyError, match="missing"):
        if method == "execute":
            await async_cursor.execute("SELECT %(missing)s", {"other": 1})
        else:
            await async_cursor.executemany("SELECT %(missing)s", [{"other": 1}])

    assert async_cursor.description is previous_description
    assert getattr(async_cursor, "_result_generation") == previous_generation
    assert async_cursor.rowcount == 1
    second = await async_cursor.fetchone()
    assert second is not None
    assert second.MixedGuid == first.MixedGuid
    assert isinstance(second.MixedGuid, str)
    assert list(second._mapping) == ["MixedGuid"]
    assert async_cursor.rowcount == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ("execute", "executemany"))
async def test_failed_execution_clears_wrapper_state_when_native_discards_result(method):
    class FailingNativeCursor:
        description = [("value", int, None, None, None, None, True)]
        rowcount = 1

        async def execute(self, *_args, **_kwargs):
            self.description = None
            self.rowcount = -1
            raise RuntimeError("execution failed")

        async def executemany(self, *_args, **_kwargs):
            self.description = None
            self.rowcount = -1
            raise RuntimeError("execution failed")

    class StatefulAsyncCursor(_AsyncCursor):
        def seed_result_state(self):
            self._description = [("value", int, None, None, None, None, True)]
            self._column_map = {"value": 0}
            self._fetched_row_count = 1
            self._fetch_rowcount = 1

    cursor = StatefulAsyncCursor(FailingNativeCursor())
    cursor.seed_result_state()

    with pytest.raises(RuntimeError, match="execution failed"):
        if method == "execute":
            await cursor.execute("SELECT 1")
        else:
            await cursor.executemany("SELECT ?", [(1,)])

    assert cursor.description is None
    assert cursor.rowcount == -1


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ("execute", "executemany"))
async def test_cancelled_execution_with_same_state_starts_new_result_generation(method):
    execution_started = asyncio.Event()

    class CancelledNativeCursor:
        description = [("id", int, None, None, None, None, True)]
        rowcount = -1
        value = 1

        async def _execute(self):
            self.description = [("id", int, None, None, None, None, True)]
            self.rowcount = -1
            self.value = 2
            execution_started.set()
            await asyncio.Event().wait()

        async def execute(self, *_args, **_kwargs):
            return await self._execute()

        async def executemany(self, *_args, **_kwargs):
            return await self._execute()

        async def fetchone(self):
            return (self.value,)

    class StatefulAsyncCursor(_AsyncCursor):
        def seed_result_state(self):
            self._description = [("id", int, None, None, None, None, True)]
            self._column_map = {"id": 0}
            self._column_names = ("id",)
            self._fetched_row_count = 1
            self._fetch_rowcount = 1

    cursor = StatefulAsyncCursor(CancelledNativeCursor())
    cursor.seed_result_state()

    execution = (
        cursor.execute("SELECT id")
        if method == "execute"
        else cursor.executemany("SELECT id", [()])
    )
    execution_task = asyncio.create_task(execution)
    await execution_started.wait()

    execution_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await execution_task

    row = await cursor.fetchone()
    assert row is not None
    assert row.id == 2
    assert cursor.rowcount == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ("execute", "executemany"))
async def test_failed_execution_with_same_state_starts_new_result_generation(method):
    class FailingNativeCursor:
        description = [("id", int, None, None, None, None, True)]
        rowcount = -1
        value = 1

        async def _execute(self):
            self.description = [("id", int, None, None, None, None, True)]
            self.rowcount = -1
            self.value = 2
            raise RuntimeError("execution failed")

        async def execute(self, *_args, **_kwargs):
            return await self._execute()

        async def executemany(self, *_args, **_kwargs):
            return await self._execute()

        async def fetchone(self):
            return (self.value,)

    class StatefulAsyncCursor(_AsyncCursor):
        def seed_result_state(self):
            self._description = [("id", int, None, None, None, None, True)]
            self._column_map = {"id": 0}
            self._column_names = ("id",)
            self._fetched_row_count = 1
            self._fetch_rowcount = 1

    cursor = StatefulAsyncCursor(FailingNativeCursor())
    cursor.seed_result_state()

    with pytest.raises(RuntimeError, match="execution failed"):
        if method == "execute":
            await cursor.execute("SELECT id")
        else:
            await cursor.executemany("SELECT id", [()])

    row = await cursor.fetchone()
    assert row is not None
    assert row.id == 2
    assert cursor.rowcount == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ("execute", "executemany"))
async def test_reconciliation_failure_preserves_original_execution_error(method):
    native_error = mssql_py_core.DatabaseError("query failed")
    native_error.sql_errors = [{"number": 50001}]

    class BrokenNativeCursor:
        broken = False

        @property
        def description(self):
            if self.broken:
                raise RuntimeError("Connection is broken")
            return [("value", int, None, None, None, None, True)]

        @property
        def rowcount(self):
            return -1 if self.broken else 1

        async def execute(self, *_args, **_kwargs):
            self.broken = True
            raise native_error

        async def executemany(self, *_args, **_kwargs):
            self.broken = True
            raise native_error

    cursor = _AsyncCursor(BrokenNativeCursor())

    with pytest.raises(DatabaseError) as caught:
        if method == "execute":
            await cursor.execute("SELECT 1")
        else:
            await cursor.executemany("SELECT ?", [(1,)])

    assert caught.value.__cause__ is native_error
    assert getattr(caught.value, "sql_errors") == native_error.sql_errors
    assert cursor.description is None


@pytest.mark.asyncio
@pytest.mark.parametrize("use_prepare", (True, False))
async def test_execute_returns_public_cursor_and_binds_parameters(
    async_connection,
    use_prepare,
):
    assert isinstance(async_connection, _AsyncConnection)

    cursor = async_connection.cursor()
    try:
        assert isinstance(cursor, _AsyncCursor)

        result = await cursor.execute(
            "IF CAST(? AS INT) <> 7 THROW 50000, 'Unexpected parameter value', 1",
            7,
            use_prepare=use_prepare,
            reset_cursor=False,
        )

        assert result is cursor
    finally:
        await cursor.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("parameters", ((1, 2), [1, 2]))
@pytest.mark.parametrize("use_prepare", (True, False))
async def test_execute_accepts_single_parameter_sequence(
    async_cursor,
    parameters,
    use_prepare,
):
    await async_cursor.execute(
        "IF CAST(? AS INT) <> 1 OR CAST(? AS INT) <> 2 "
        "THROW 50000, 'Unexpected parameter values', 1",
        parameters,
        use_prepare=use_prepare,
    )


@pytest.mark.asyncio
async def test_execute_accepts_named_parameters(async_cursor):
    result = await async_cursor.execute(
        "IF CAST(%(first)s AS INT) <> 1 OR CAST(%(second)s AS INT) <> 2 "
        "THROW 50000, 'Unexpected parameter values', 1",
        {"first": 1, "second": 2},
    )

    assert result is async_cursor


@pytest.mark.asyncio
async def test_execute_accepts_dbapi_row(async_cursor, monkeypatch):
    row = Row([1, 2], {"first": 0, "second": 1})
    log_calls = []
    monkeypatch.setattr(
        async_execute.logger,
        "debug",
        lambda message, *args: log_calls.append((message, args)),
    )

    result = await async_cursor.execute(
        "IF CAST(? AS INT) <> 1 OR CAST(? AS INT) <> 2 "
        "THROW 50000, 'Unexpected parameter values', 1",
        row,
    )

    assert result is async_cursor
    assert log_calls[0][1][0] == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("use_prepare", (True, False))
@pytest.mark.parametrize(
    "operation, rows",
    (
        ("INSERT INTO {table} (id, value) VALUES (?, ?)", [(1, "one"), (2, "two")]),
        (
            "INSERT INTO {table} (id, value) VALUES (%(id)s, %(value)s)",
            [{"id": 1, "value": "one"}, {"id": 2, "value": "two"}],
        ),
    ),
)
async def test_executemany_matches_sync_contract(
    async_connection,
    operation,
    rows,
    use_prepare,
):
    cursor = async_connection.cursor()
    table_name = f"async_execute_test_{uuid4().hex}"
    try:
        await cursor.execute(
            f"CREATE TABLE {table_name} (id INT NOT NULL, value NVARCHAR(20) NOT NULL)"
        )
        result = await cursor.executemany(
            operation.format(table=table_name),
            rows,
            use_prepare=use_prepare,
        )
        assert result is None
        assert cursor.rowcount == 2
        await cursor.execute(f"SELECT id, value FROM {table_name} ORDER BY id")
        assert [tuple(row) for row in await cursor.fetchall()] == [(1, "one"), (2, "two")]
    finally:
        await cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        await cursor.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("parameters", (None, 42))
async def test_executemany_rejects_non_iterable(async_cursor, parameters):
    with pytest.raises(TypeError):
        await async_cursor.executemany("SELECT CAST(? AS INT)", parameters)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "value, sql_type",
    (
        (True, "BIT"),
        (-(2**63), "BIGINT"),
        (2**63 - 1, "BIGINT"),
        (3.25, "FLOAT"),
        ("hello\x00world", "NVARCHAR(20)"),
        (b"\x00\x01\xff", "VARBINARY(20)"),
        (Decimal("123.45"), "DECIMAL(10, 2)"),
        (date(2024, 1, 2), "DATE"),
        (time(12, 34, 56, 123456), "TIME(6)"),
        (datetime(2024, 1, 2, 12, 34, 56, 123456), "DATETIME2(6)"),
        (UUID("6f9619ff-8b86-d011-b42d-00c04fc964ff"), "UNIQUEIDENTIFIER"),
    ),
)
async def test_execute_binds_representative_sync_parameter_types(async_cursor, value, sql_type):
    result = await async_cursor.execute(
        f"SELECT CAST(? AS {sql_type}) AS value",
        value,
    )
    row = await async_cursor.fetchone()

    assert result is async_cursor
    assert row is not None
    assert tuple(row) == (value,)


@pytest.mark.asyncio
async def test_execute_does_not_mutate_caller_parameter_list(async_cursor):
    parameters = ["hello", 42, Decimal("3.14"), date(2024, 1, 1)]
    snapshot = list(parameters)

    await async_cursor.execute(
        "IF CAST(? AS NVARCHAR(10)) <> 'hello' OR CAST(? AS INT) <> 42 "
        "OR CAST(? AS DECIMAL(4, 2)) <> 3.14 OR CAST(? AS DATE) <> '2024-01-01' "
        "THROW 50000, 'Unexpected parameter values', 1",
        parameters,
    )

    assert parameters == snapshot


@pytest.mark.asyncio
@pytest.mark.parametrize("value", ({1, 2, 3}, Decimal("NaN"), Decimal("Infinity")))
async def test_execute_rejects_unsupported_or_non_finite_parameters(async_cursor, value):
    with pytest.raises((TypeError, ValueError)):
        await async_cursor.execute("SELECT ?", value)


@pytest.mark.asyncio
async def test_execute_reset_cursor_false_supports_repeated_execution(async_cursor):
    for value in range(5):
        result = await async_cursor.execute(
            "IF CAST(? AS INT) < 0 THROW 50000, 'Unexpected parameter value', 1",
            value,
            reset_cursor=value == 0,
        )

        assert result is async_cursor


@pytest.mark.asyncio
@pytest.mark.parametrize("use_prepare", (False, True))
@pytest.mark.parametrize("reset_cursor", (False, True))
async def test_string_execution_reuse_preserves_values_and_lengths(
    async_cursor, use_prepare, reset_cursor
):
    values = ["", None, "a\x00b", "caf\u00e9", "\u4e2d\u6587", "e\u0301"]
    values.extend("x" * size for size in (3999, 4000, 4001, 7999, 8000, 8001))
    values.extend(
        (
            "\U0001f600" * 1999 + "x",
            "\U0001f600" * 2000,
            "\U0001f600" * 2000 + "x",
            "short again  ",
            None,
            "",
        )
    )
    for value in values:
        await async_cursor.execute(
            "SELECT CAST(? AS NVARCHAR(MAX)) AS value, "
            "DATALENGTH(CAST(? AS NVARCHAR(MAX))) AS byte_length",
            value,
            value,
            use_prepare=use_prepare,
            reset_cursor=reset_cursor,
        )
        row = await async_cursor.fetchone()
        assert row is not None
        assert row[0] == value
        assert row[1] == (None if value is None else len(value.encode("utf-16-le")))
        assert async_cursor.description is not None
        assert async_cursor.description[0][1] is str


@pytest.mark.asyncio
@pytest.mark.parametrize("use_prepare", (False, True))
@pytest.mark.parametrize("mapped", (False, True))
async def test_string_batches_match_individual_execution(async_cursor, use_prepare, mapped):
    values = [
        None,
        "",
        " ",
        "\t\n",
        "a\x00b",
        "caf\u00e9",
        "\u4e2d\u6587",
        "\U0001f600",
        "\u03a9" * 4001,
        "x" * 8001,
        "end  ",
    ]
    operation = (
        "SELECT CAST(%(value)s AS NVARCHAR(MAX)) AS value"
        if mapped
        else "SELECT CAST(? AS NVARCHAR(MAX)) AS value"
    )
    individual = []
    for value in values:
        parameters = {"value": value} if mapped else (value,)
        await async_cursor.execute(operation, parameters, use_prepare=use_prepare)
        individual.append(tuple(await async_cursor.fetchone()))

    rows = ({"value": value} if mapped else (value,) for value in values)
    assert await async_cursor.executemany(operation, rows, use_prepare=use_prepare) is None
    for index, value in enumerate(values):
        assert async_cursor.rowcount == -1
        assert [tuple(row) for row in await async_cursor.fetchall()] == [(value,)]
        assert individual[index] == (value,)
        assert async_cursor.rowcount == 1
        assert await async_cursor.nextset() is (index + 1 < len(values))


@pytest.mark.asyncio
@pytest.mark.parametrize("use_prepare", (False, True))
@pytest.mark.parametrize(
    ("hint", "expected_type", "values"),
    (
        ((-9, 100, 0), "nvarchar", (None, "", "\u4e2d\u6587\U0001f600  ")),
        ((12, 100, 0), "varchar", (None, "", "caf\u00e9  ")),
        ((-8, 100, 0), "nchar", (None, "", "\u4e2d\u6587\U0001f600  ")),
        ((1, 100, 0), "char", (None, "", "caf\u00e9  ")),
    ),
)
async def test_string_setinputsizes_type_null_and_consumption(
    async_cursor, use_prepare, hint, expected_type, values
):
    for value in values:
        async_cursor.setinputsizes([hint, hint])
        await async_cursor.execute(
            "SELECT ?, CONVERT(VARCHAR(30), SQL_VARIANT_PROPERTY(?, 'BaseType'))",
            value,
            value,
            use_prepare=use_prepare,
        )
        row = await async_cursor.fetchone()
        expected_value = value
        if value is not None and expected_type in ("char", "nchar"):
            units = len(value.encode("utf-16-le")) // 2 if expected_type == "nchar" else len(value)
            expected_value = value + " " * (100 - units)
        assert tuple(row) == (expected_value, None if value is None else expected_type)
        assert async_cursor.description[0][1] is str
    await async_cursor.execute(
        "SELECT CONVERT(VARCHAR(30), SQL_VARIANT_PROPERTY(?, 'BaseType'))",
        42,
        use_prepare=use_prepare,
    )
    assert (await async_cursor.fetchone())[0] == "tinyint"


@pytest.mark.asyncio
@pytest.mark.parametrize("use_prepare", (False, True))
async def test_string_setinputsizes_preserved_after_local_rejection(async_cursor, use_prepare):
    async_cursor.setinputsizes([(12, 100, 0)])
    with pytest.raises(TypeError, match="Failed to convert parameter to string"):
        await async_cursor.execute("SELECT ?", object(), use_prepare=use_prepare)
    await async_cursor.execute(
        "SELECT CONVERT(VARCHAR(30), SQL_VARIANT_PROPERTY(?, 'BaseType'))",
        "retained",
        use_prepare=use_prepare,
    )
    assert (await async_cursor.fetchone())[0] == "varchar"


@pytest.mark.asyncio
@pytest.mark.parametrize("use_prepare", (False, True))
@pytest.mark.parametrize("batch", (False, True))
@pytest.mark.parametrize("value_kind", ("null", "empty", "large"))
@pytest.mark.parametrize(
    ("hint", "sql_type", "encoding"),
    (
        (-1, "VARCHAR(MAX)", "ascii"),
        (-10, "NVARCHAR(MAX)", "utf-16-le"),
    ),
)
async def test_string_long_hints_preserve_null_and_payload(
    async_cursor, use_prepare, batch, value_kind, hint, sql_type, encoding
):
    value = None if value_kind == "null" else ""
    if value_kind == "large":
        value = "x" * 8001 + "  " if encoding == "ascii" else "\U0001f600" * 2001 + "  "
    await async_cursor.execute(
        f"CREATE TABLE #async_long_hint (id INT, value {sql_type})", use_prepare=False
    )
    try:
        async_cursor.setinputsizes([4, hint])
        try:
            if batch:
                await async_cursor.executemany(
                    "INSERT INTO #async_long_hint VALUES (?, ?)",
                    [(1, value)],
                    use_prepare=use_prepare,
                )
            else:
                await async_cursor.execute(
                    "INSERT INTO #async_long_hint VALUES (?, ?)",
                    1,
                    value,
                    use_prepare=use_prepare,
                )
        except DatabaseError as error:
            if not (
                hint == -10
                and isinstance(error.__cause__, mssql_py_core.DatabaseError)
                and [item["number"] for item in getattr(error, "sql_errors", [])] == [4002]
            ):
                raise
            async_cursor.setinputsizes(None)
            await async_cursor.execute("SELECT 1")
            assert tuple(await async_cursor.fetchone()) == (1,)
            pytest.xfail("py-core SQL_WLONGVARCHAR emits invalid TDS (SQL 4002)")
        assert async_cursor.rowcount == 1
        await async_cursor.execute(
            "SELECT value, DATALENGTH(value) FROM #async_long_hint ORDER BY id"
        )
        assert [tuple(row) for row in await async_cursor.fetchall()] == [
            (value, None if value is None else len(value.encode(encoding))),
        ]
    finally:
        async_cursor.setinputsizes(None)
        await async_cursor.execute("DROP TABLE IF EXISTS #async_long_hint", use_prepare=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("use_prepare", (False, True))
@pytest.mark.parametrize(
    ("sql_type", "capacity", "encoding"),
    (("VARCHAR(8000)", 8000, "ascii"), ("NVARCHAR(4000)", 4000, "utf-16-le")),
)
async def test_string_column_capacity_and_overflow(
    async_cursor, use_prepare, sql_type, capacity, encoding
):
    values = ["x" * (capacity - 1), "x" * capacity]
    if encoding == "utf-16-le":
        values.append("\U0001f600" * (capacity // 2))
    await async_cursor.execute(
        f"CREATE TABLE #async_capacity (id INT, value {sql_type})", use_prepare=False
    )
    try:
        await async_cursor.executemany(
            "INSERT INTO #async_capacity VALUES (?, ?)", enumerate(values), use_prepare=use_prepare
        )
        with pytest.raises(DataError):
            await async_cursor.execute(
                "INSERT INTO #async_capacity VALUES (?, ?)",
                len(values),
                "x" * (capacity + 1),
                use_prepare=use_prepare,
            )
        await async_cursor.execute(
            "SELECT value, DATALENGTH(value) FROM #async_capacity ORDER BY id"
        )
        assert [tuple(row) for row in await async_cursor.fetchall()] == [
            (value, len(value.encode(encoding))) for value in values
        ]
    finally:
        await async_cursor.execute("DROP TABLE IF EXISTS #async_capacity", use_prepare=False)


@pytest.mark.asyncio
async def test_execute_updates_rowcount_and_description(async_cursor):
    table_name = f"async_execute_state_{uuid4().hex}"
    try:
        await async_cursor.execute(f"CREATE TABLE {table_name} (value INT)")
        await async_cursor.execute(f"INSERT INTO {table_name} VALUES (1), (2), (3)")
        assert async_cursor.rowcount == 3
        assert async_cursor.description is None

        await async_cursor.execute(f"SELECT value AS named_value FROM {table_name}")
        assert async_cursor.rowcount == -1
        description = async_cursor.description
        assert description is not None
        assert description[0][0] == "named_value"
    finally:
        await async_cursor.execute(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.asyncio
async def test_execute_repeated_null_parameters(async_cursor):
    table_name = f"async_execute_nulls_{uuid4().hex}"
    try:
        await async_cursor.execute(f"CREATE TABLE {table_name} (id INT, value VARCHAR(20))")
        for identifier in range(1, 4):
            await async_cursor.execute(
                f"INSERT INTO {table_name} VALUES (?, ?)",
                identifier,
                None,
                reset_cursor=identifier == 1,
            )

        assert async_cursor.rowcount == 1
        await async_cursor.execute(
            f"IF (SELECT COUNT(*) FROM {table_name} WHERE value IS NULL) <> 3 "
            "THROW 50000, 'Unexpected NULL count', 1"
        )
    finally:
        await async_cursor.execute(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.asyncio
async def test_executemany_empty_sequence_sets_rowcount_zero(async_cursor):
    result = await async_cursor.executemany("SELECT CAST(? AS INT)", [])

    assert result is None
    assert async_cursor.rowcount == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("mapped", (False, True))
@pytest.mark.parametrize("use_prepare", (False, True))
async def test_executemany_consumes_iterable_once(async_cursor, mapped, use_prepare):
    consumed = []

    class ParameterRows:
        def __iter__(self):
            assert not consumed
            for value in (1, 2):
                consumed.append(value)
                yield {"value": value} if mapped else (value,)

        def __len__(self):
            raise AssertionError("Parameter iterable must not require a length")

    operation = "SELECT CAST(%(value)s AS INT)" if mapped else "SELECT CAST(? AS INT)"
    assert (
        await async_cursor.executemany(operation, ParameterRows(), use_prepare=use_prepare) is None
    )
    assert consumed == [1, 2]
    assert await async_cursor.fetchall() == [[1]]
    assert await async_cursor.nextset() is True
    assert await async_cursor.fetchall() == [[2]]
    assert await async_cursor.nextset() is False


@pytest.mark.asyncio
async def test_executemany_empty_generator(async_cursor):
    assert await async_cursor.executemany("SELECT ?", (row for row in ())) is None
    assert async_cursor.rowcount == 0
    assert async_cursor.description is None


@pytest.mark.asyncio
@pytest.mark.parametrize("use_prepare", (False, True))
@pytest.mark.parametrize("yield_before_failure", (False, True))
@pytest.mark.parametrize(
    "failure",
    (
        ValueError("iteration failed"),
        RuntimeError("iteration failed"),
        RuntimeError("Connection is closed"),
    ),
)
async def test_executemany_iterator_failure_preserves_result(
    async_cursor, failure, yield_before_failure, use_prepare
):
    def rows():
        if yield_before_failure:
            yield (3,)
        raise failure

    await async_cursor.execute(
        "CREATE TABLE #async_iterator_failure (value INT)", use_prepare=False
    )
    try:
        await async_cursor.execute("SELECT 1 AS value UNION ALL SELECT 2 ORDER BY value")
        assert await async_cursor.fetchone() == [1]
        description = async_cursor.description

        with pytest.raises(type(failure)) as caught:
            await async_cursor.executemany(
                "INSERT INTO #async_iterator_failure VALUES (?)",
                rows(),
                use_prepare=use_prepare,
            )
        assert caught.value is failure
        assert async_cursor.description is description
        assert async_cursor.rowcount == 1
        assert await async_cursor.fetchone() == [2]
        assert async_cursor.rowcount == 2
        await async_cursor.execute("SELECT COUNT(*) FROM #async_iterator_failure")
        assert await async_cursor.fetchone() == [0]
    finally:
        await async_cursor.execute(
            "DROP TABLE IF EXISTS #async_iterator_failure", use_prepare=False
        )


@pytest.mark.asyncio
async def test_executemany_handles_sync_edge_value_batches(async_cursor):
    table_name = f"async_many_values_{uuid4().hex}"
    try:
        await async_cursor.execute(
            f"CREATE TABLE {table_name} ("
            "id INT, text_value NVARCHAR(50), binary_value VARBINARY(20), "
            "integer_value BIGINT, decimal_value DECIMAL(18, 10), date_value DATE)"
        )
        rows = [
            (1, "", b"", -(2**63), Decimal("-1.25"), date(2024, 1, 1)),
            (2, None, None, 0, None, None),
            (
                3,
                "unicode-\u03bb",
                b"\x00\xff",
                2**63 - 1,
                Decimal("999.99"),
                date(2024, 1, 3),
            ),
        ]
        async_cursor.setinputsizes(
            [
                ConstantsDDBC.SQL_INTEGER.value,
                (ConstantsDDBC.SQL_WVARCHAR.value, 50, 0),
                (ConstantsDDBC.SQL_VARBINARY.value, 20, 0),
                ConstantsDDBC.SQL_BIGINT.value,
                (ConstantsDDBC.SQL_DECIMAL.value, 18, 10),
                ConstantsDDBC.SQL_TYPE_DATE.value,
            ]
        )

        result = await async_cursor.executemany(
            f"INSERT INTO {table_name} VALUES (?, ?, ?, ?, ?, ?)",
            rows,
        )

        assert result is None
        assert async_cursor.rowcount == len(rows)
        await async_cursor.execute(
            f"SELECT id, text_value, binary_value, integer_value, decimal_value, date_value "
            f"FROM {table_name} ORDER BY id"
        )
        assert [tuple(row) for row in await async_cursor.fetchall()] == rows
    finally:
        async_cursor.setinputsizes(None)
        await async_cursor.execute(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.asyncio
@pytest.mark.parametrize("use_prepare", (False, True))
@pytest.mark.parametrize("batch", (False, True))
@pytest.mark.parametrize(
    "rows",
    (
        [(1, "first"), (2, None)],
        [],
        None,
        [(1, ""), (2, "\u4e2d\u6587  "), (3, "\U0001f600" * 25), (4, "a\x00b")],
    ),
)
async def test_async_tvp_execute_and_executemany(
    async_cursor, async_connection, use_prepare, batch, rows
):
    type_name = f"dbo.AsyncTvp_{uuid4().hex}"
    await async_cursor.execute(f"CREATE TYPE {type_name} AS TABLE (id INT, value NVARCHAR(50))")
    try:
        await async_connection.commit()
        value = async_query._TableValuedParameter(
            type_name,
            [(4, 0, 0), (-9, 50, 0)] if rows is not None else None,
            rows,
        )
        operation = "SELECT id, value FROM ? ORDER BY id"
        if batch:
            assert (
                await async_cursor.executemany(
                    operation, ((value,) for _ in range(2)), use_prepare=use_prepare
                )
                is None
            )
        else:
            assert (
                await async_cursor.execute(operation, value, use_prepare=use_prepare)
                is async_cursor
            )
        assert [tuple(row) for row in await async_cursor.fetchall()] == (rows or [])
        if batch:
            assert await async_cursor.nextset() is True
            assert [tuple(row) for row in await async_cursor.fetchall()] == (rows or [])
        assert await async_cursor.nextset() is False
    finally:
        await async_cursor.execute(f"DROP TYPE IF EXISTS {type_name}")
        await async_connection.commit()


@pytest.mark.asyncio
@pytest.mark.parametrize("use_prepare", (False, True))
@pytest.mark.parametrize("batch", (False, True))
@pytest.mark.parametrize("row_kind", ("populated", "null_cells", "empty"))
async def test_async_tvp_preserves_numeric_and_temporal_metadata(
    async_cursor, async_connection, use_prepare, batch, row_kind
):
    columns = [(3, 12, 2), (2, 38, 10), (92, 0, 3), (93, 0, 3), (-155, 0, 3)]
    offset = timedelta(hours=-5, minutes=-30)
    populated_row = (
        Decimal("123.45"),
        Decimal("1234567890123456789012345678.1234567890"),
        time(12, 34, 56, 123000),
        datetime(2024, 1, 2, 12, 34, 56, 123000),
        datetime(2024, 1, 2, 12, 34, 56, 123000, tzinfo=timezone(offset)),
    )
    rows = {"populated": [populated_row], "null_cells": [(None,) * 5], "empty": []}[row_kind]
    type_name = f"dbo.AsyncTvpMetadata_{uuid4().hex}"
    await async_cursor.execute(
        f"CREATE TYPE {type_name} AS TABLE ("
        "decimal_value DECIMAL(12, 2), numeric_value NUMERIC(38, 10), "
        "time_value TIME(3), datetime_value DATETIME2(3), offset_value DATETIMEOFFSET(3))"
    )
    try:
        await async_connection.commit()
        value = async_query._TableValuedParameter(type_name, columns, rows)
        assert value.column_count == len(columns)
        assert value.row_count == len(rows)
        assert value.is_null is False
        if batch:
            assert (
                await async_cursor.executemany(
                    "SELECT * FROM ?", [(value,), (value,)], use_prepare=use_prepare
                )
                is None
            )
        else:
            assert (
                await async_cursor.execute("SELECT * FROM ?", value, use_prepare=use_prepare)
                is async_cursor
            )

        for result_index in range(2 if batch else 1):
            description = async_cursor.description
            assert description is not None
            assert [column[5] for column in description] == [2, 10, 3, 3, 3]
            assert [column[4] for column in description[:2]] == [12, 38]
            fetched = await async_cursor.fetchall()
            assert [tuple(row) for row in fetched] == rows
            if row_kind == "populated":
                assert fetched[0][0].as_tuple().exponent == -2
                assert fetched[0][1].as_tuple().exponent == -10
                assert fetched[0][4].utcoffset() == offset
            assert await async_cursor.nextset() is (batch and result_index == 0)
    finally:
        await async_cursor.execute(f"DROP TYPE IF EXISTS {type_name}")
        await async_connection.commit()


@pytest.mark.asyncio
@pytest.mark.parametrize("use_prepare", (False, True))
@pytest.mark.parametrize(
    ("token", "sql_type", "value", "operation", "expected"),
    (
        (
            "SQL_MONEY",
            "money",
            Decimal("123.45"),
            "SELECT SQL_VARIANT_PROPERTY(CAST(? AS sql_variant), 'BaseType')",
            "money",
        ),
        (
            "SQL_SMALLMONEY",
            "smallmoney",
            Decimal("123.45"),
            "SELECT SQL_VARIANT_PROPERTY(CAST(? AS sql_variant), 'BaseType')",
            "smallmoney",
        ),
        (
            "SQL_XML",
            "xml",
            "<root />",
            "DECLARE @value xml = ?; SELECT @value.exist('/root')",
            1,
        ),
        (
            "SQL_JSON",
            "json",
            {"answer": 42},
            "SELECT JSON_VALUE(%(payload)s, '$.answer')",
            "42",
        ),
        (
            "SQL_VECTOR",
            "vector",
            [1.0, 2.0, 3.0],
            "SELECT VECTOR_DISTANCE('euclidean', ?, CAST('[1,2,3]' AS VECTOR(3)))",
            0.0,
        ),
    ),
)
async def test_async_exported_type_hints(
    async_cursor, use_prepare, token, sql_type, value, operation, expected
):
    if sql_type in ("json", "vector"):
        await async_cursor.execute(f"SELECT TYPE_ID('{sql_type}')")
        row = await async_cursor.fetchone()
        assert row is not None
        if row[0] is None:
            pytest.skip(f"SQL Server does not expose the {sql_type} type")
    hint = getattr(async_query, token)
    async_cursor.setinputsizes([(hint, 3, 0)] if sql_type == "vector" else [hint])
    try:
        parameters = {"payload": value} if sql_type == "json" else (value,)
        await async_cursor.execute(operation, parameters, use_prepare=use_prepare)
        row = await async_cursor.fetchone()
        assert row is not None
        assert row[0] == expected
    finally:
        async_cursor.setinputsizes(None)


@pytest.mark.asyncio
async def test_executemany_handles_multiple_all_null_columns(async_cursor):
    table_name = f"async_many_nulls_{uuid4().hex}"
    try:
        await async_cursor.execute(
            f"CREATE TABLE {table_name} (id INT, text_value VARCHAR(20), number_value INT)"
        )
        rows = [(1, None, None), (2, None, None), (3, None, None)]

        await async_cursor.executemany(f"INSERT INTO {table_name} VALUES (?, ?, ?)", rows)

        assert async_cursor.rowcount == len(rows)
        await async_cursor.execute(
            f"IF (SELECT COUNT(*) FROM {table_name} "
            "WHERE text_value IS NULL AND number_value IS NULL) <> 3 "
            "THROW 50000, 'Unexpected NULL values', 1"
        )
    finally:
        await async_cursor.execute(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.asyncio
@pytest.mark.parametrize("use_prepare", (False, True))
@pytest.mark.parametrize("batch", (False, True))
@pytest.mark.parametrize("named", (False, True))
@pytest.mark.parametrize(
    ("sql_type", "unicode_values"),
    (
        ("VARCHAR(128)", False),
        ("NVARCHAR(128)", True),
        ("VARCHAR(MAX)", False),
        ("NVARCHAR(MAX)", True),
        ("TEXT", False),
        ("NTEXT", True),
    ),
)
async def test_string_roundtrip_matrix(
    async_cursor, use_prepare, batch, named, sql_type, unicode_values
):
    class StringValue(str):
        pass

    values = [None, "", " ", "\t\r\n", "a\x00b", "trailing  ", StringValue("subclass")]
    if unicode_values:
        values.extend(["caf\u00e9", "\u4e2d\u6587", "\U0001f600\U0001f680", "e\u0301"])
    rows = list(enumerate(values))
    parameters = (
        [{"id": identifier, "value": value} for identifier, value in rows] if named else rows
    )
    markers = "%(id)s, %(value)s" if named else "?, ?"
    await async_cursor.execute(
        f"CREATE TABLE #async_strings (id INT, value {sql_type})", use_prepare=False
    )
    try:
        operation = f"INSERT INTO #async_strings VALUES ({markers})"
        if batch:
            assert (
                await async_cursor.executemany(operation, iter(parameters), use_prepare=use_prepare)
                is None
            )
            assert async_cursor.rowcount == len(rows)
        else:
            for parameter in parameters:
                await async_cursor.execute(operation, parameter, use_prepare=use_prepare)
                assert async_cursor.rowcount == 1
        await async_cursor.execute(
            "SELECT id, value, DATALENGTH(value) FROM #async_strings ORDER BY id"
        )
        fetched = await async_cursor.fetchall()
        assert [tuple(row)[:2] for row in fetched] == rows
        encoding = "utf-16-le" if unicode_values else "ascii"
        assert [row[2] for row in fetched] == [
            None if value is None else len(value.encode(encoding)) for value in values
        ]
        assert all(row[1] is None or isinstance(row[1], str) for row in fetched)
    finally:
        await async_cursor.execute("DROP TABLE IF EXISTS #async_strings", use_prepare=False)
