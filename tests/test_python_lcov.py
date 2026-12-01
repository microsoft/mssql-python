"""LCOV function-location compatibility without altering measured coverage."""

import pytest

from eng.scripts.normalize_python_lcov import normalize_function_starts


def test_docstring_function_starts_use_executable_lines():
    report = (
        "SF:example.py\nDA:1,1\nDA:3,1\nDA:5,1\nDA:7,0\n"
        "FN:2,3,covered\nFNDA:1,covered\nFN:6,7,uncovered\nFNDA:0,uncovered\n"
        "FNF:2\nFNH:1\nLF:4\nLH:3\nend_of_record\n"
        "SF:other.py\nDA:10,1\nFN:10,10,other\nFNDA:1,other\nend_of_record\n"
    )
    normalized = normalize_function_starts(report)
    assert "FN:3,3,covered\n" in normalized
    assert "FN:7,7,uncovered\n" in normalized
    assert "FN:10,10,other\n" in normalized
    assert [line for line in report.splitlines() if not line.startswith("FN:")] == [
        line for line in normalized.splitlines() if not line.startswith("FN:")
    ]
    assert normalize_function_starts(normalized) == normalized


@pytest.mark.parametrize(
    "report",
    ["SF:example.py\nDA:1,1\n", "SF:example.py\nDA:1,1\nFN:2,3,missing\nend_of_record\n"],
)
def test_invalid_function_reports_fail_explicitly(report):
    with pytest.raises(ValueError):
        normalize_function_starts(report)
