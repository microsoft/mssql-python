from pathlib import Path

import pytest

if not (Path(__file__).resolve().parents[1] / "eng/scripts/validation_timing.py").is_file():
    pytest.skip("Timing contracts require a source checkout", allow_module_level=True)

from eng.scripts.validation_timing import durations, report


def interval(name, start, end, **extra):
    return dict(
        name=name,
        startTime=f"2026-01-01T00:00:{start:02}Z",
        finishTime=f"2026-01-01T00:00:{end:02}Z",
        result="succeeded",
        **extra,
    )


def test_partitions_overlap_and_gaps():
    job = interval("Linux", 0, 40)
    tasks = [
        interval("Start SQL Server container", 1, 10),
        interval("Build pybind bindings", 5, 15),
        interval("Run pytest with coverage", 15, 35),
        interval("Prepare CMake, Docker and Colima", 35, 38),
    ]
    assert durations(job, tasks) == {
        "Other": 3,
        "Database": 4,
        "Mixed": 5,
        "Build": 5,
        "Test steps": 20,
        "Setup": 3,
    }


def test_failed_and_incomplete_legs_have_no_measurement():
    failed = dict(interval("Windows", 0, 30, id="w", type="Job"), result="failed")
    incomplete = interval("macOS", 0, 30, id="m", type="Job")
    summary = report([failed, incomplete])
    assert "| Windows | 1 | failed | - |" in summary
    assert "| macOS | 1 | succeeded (timing unavailable) | - |" in summary
