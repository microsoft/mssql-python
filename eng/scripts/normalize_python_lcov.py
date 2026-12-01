"""Move LCOV function starts off non-executable docstrings without changing hit counts."""

import argparse
from bisect import bisect_left
from pathlib import Path


def normalize_function_starts(report: str) -> str:
    records = report.split("end_of_record")
    if records[-1].strip():
        raise ValueError("Incomplete LCOV record")
    normalized = []
    for record in records[:-1]:
        lines = record.strip().splitlines()
        executable = sorted(int(line[3:].split(",", 1)[0]) for line in lines if line.startswith("DA:"))
        for index, line in enumerate(lines):
            if not line.startswith("FN:"):
                continue
            start, end, name = line[3:].split(",", 2)
            position = bisect_left(executable, int(start))
            if position == len(executable) or executable[position] > int(end):
                raise ValueError(f"Function {name!r} has no executable line in its LCOV range")
            lines[index] = f"FN:{executable[position]},{end},{name}"
        normalized.append("\n".join([*lines, "end_of_record"]))
    return "\n".join(normalized) + "\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    args = parser.parse_args()
    content = normalize_function_starts(args.report.read_text(encoding="utf-8"))
    args.report.write_text(content, encoding="utf-8", newline="\n")
