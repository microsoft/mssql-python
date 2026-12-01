"""Source contracts for recovering SQL startup crashes without waiting for a dump."""

from pathlib import Path
from types import SimpleNamespace

import pytest

if not (Path(__file__).resolve().parents[1] / "eng/scripts/setup_sql_container.py").is_file():
    pytest.skip("SQL setup helper requires a source checkout", allow_module_level=True)

from eng.scripts import setup_sql_container as sql_setup


def _setup(colima=True):
    return sql_setup.SqlSetup(
        SimpleNamespace(colima=colima, cleanup=False, name="startup-test", owner="test"),
        "dummy-local-password",
    )


@pytest.mark.parametrize("crashes", [1, 2])
def test_running_crash_collector_uses_bounded_sql_retry(monkeypatch, crashes):
    setup = _setup()
    attempts = []
    removed = []
    queries = []
    container = sql_setup.Container("a" * 64, "running", "0", "false", "image")
    monkeypatch.setattr(setup, "prepare_runtime", lambda: None)
    monkeypatch.setattr(setup, "find_owned", lambda **kwargs: container)
    monkeypatch.setattr(sql_setup.time, "sleep", lambda seconds: None)

    def docker(*args, **kwargs):
        assert args == ("logs", "--tail", "5000", container.identifier)
        assert kwargs["deadline"] == setup.phase_deadline
        output = (
            "This program has encountered a fatal error and cannot continue running"
            if len(attempts) <= crashes
            else "SQL Server is now ready for client connections"
        )
        return sql_setup.Result(0, output)

    def query(*args, **kwargs):
        queries.append(args)
        return sql_setup.Result(0, "1")

    def attempt():
        attempts.append(True)
        setup.container = container
        setup.creation_requested = True
        setup.readiness_probe(setup.phase_deadline)

    monkeypatch.setattr(setup, "docker_command", docker)
    monkeypatch.setattr(setup, "sql", query)
    monkeypatch.setattr(setup, "attempt", attempt)
    monkeypatch.setattr(setup, "cleanup", lambda: removed.append(container.identifier))
    if crashes == 2:
        with pytest.raises(sql_setup.SetupFailure, match="no further attempts"):
            setup.setup()
    else:
        setup.setup()
    assert len(attempts) == 2
    assert len(removed) == crashes
    assert queries == ([] if crashes == 2 else [("SELECT 1",)])


def test_linux_readiness_does_not_add_log_polling(monkeypatch):
    setup = _setup(colima=False)
    setup.container = sql_setup.Container("a" * 64, "running", "0", "false", "image")
    monkeypatch.setattr(setup, "find_owned", lambda **kwargs: setup.container)
    monkeypatch.setattr(
        setup,
        "docker_command",
        lambda *args, **kwargs: pytest.fail("Linux readiness must not poll logs"),
    )
    ready = sql_setup.Result(0, "1")
    monkeypatch.setattr(setup, "sql", lambda *args, **kwargs: ready)
    assert setup.readiness_probe(setup.deadline) is ready


def test_startup_logs_are_not_read_after_container_replacement(monkeypatch):
    setup = _setup()
    setup.container = sql_setup.Container("a" * 64, "running", "0", "false", "image")
    replacement = sql_setup.Container("b" * 64, "running", "0", "false", "image")
    monkeypatch.setattr(setup, "find_owned", lambda **kwargs: replacement)
    monkeypatch.setattr(
        setup, "docker_command", lambda *args, **kwargs: pytest.fail("Wrong container")
    )
    with pytest.raises(sql_setup.SetupFailure, match="disappeared or was replaced") as error:
        setup.readiness_probe(setup.deadline)
    assert error.value.retryable is False
