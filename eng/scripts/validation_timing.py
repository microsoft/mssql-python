"""Render per-leg wall time from a PR-validation ADO timeline (no log access)."""

import json
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path


PHASES = ("Setup", "Build", "Database", "Test steps", "Mixed", "Other")


def phase(name):
    if name.startswith(("Build + start SQL", "Build and run ", "Compare profiling builds",
                        "Generate unified coverage")):
        return "Mixed"
    if name.startswith(("Start SQL Server", "Start LocalDB", "Install SQL Server",
                        "Setup database", "Download and restore AdventureWorks")):
        return "Database"
    if name.startswith("Build "):
        return "Build"
    if name.startswith(("Run pytest", "Run tests with coverage", "Run native pool",
                        "Gate native FedAuth", "Gate Windows async", "Gate mssql_python")):
        return "Test steps"
    if name.startswith(("Install ", "Uninstall ", "Use Python", "UsePythonVersion", "Create ",
                        "Cache pip", "Setup Docker", "Verify and configure compilers",
                        "Verify native configuration", "Prepare CMake, Docker and Colima",
                        "Resolve nightly", "Checkout ")):
        return "Setup"
    return "Other"


def timestamp(record, key):
    return datetime.fromisoformat(record[key].replace("Z", "+00:00"))


def durations(job, tasks):
    """Partition the job wall clock; never add concurrent intervals together."""
    start, end = timestamp(job, "startTime"), timestamp(job, "finishTime")
    if start >= end or not tasks:
        raise ValueError("missing job interval or tasks")
    intervals = []
    boundaries = {start, end}
    for task in tasks:
        if task.get("result") == "skipped":
            continue
        if task.get("result") != "succeeded":
            raise ValueError("incomplete or unsuccessful task")
        a, b = timestamp(task, "startTime"), timestamp(task, "finishTime")
        if b < a:
            raise ValueError("negative task interval")
        a, b = max(a, start), min(b, end)
        if a < b:
            boundaries.update((a, b))
            intervals.append((a, b, phase(task["name"])))
    if not intervals:
        raise ValueError("no measured tasks")
    totals = defaultdict(float)
    points = sorted(boundaries)
    for a, b in zip(points, points[1:]):
        active = {label for left, right, label in intervals if left <= a < right}
        label = "Mixed" if len(active) > 1 else next(iter(active), "Other")
        totals[label] += (b - a).total_seconds()
    return totals


def report(records):
    jobs = []
    tasks = defaultdict(list)
    for record in records:
        if record["type"] == "Task":
            tasks[record["parentId"]].append(record)
        elif record["type"] == "Job" and record["name"] != "Validation timing report":
            jobs.append(record)
    if not jobs:
        raise ValueError("timeline contains no validation jobs")
    lines = [
        "## Validation wall time (minutes per job attempt)",
        "",
        "Test steps include their runtime verification and coverage collection. "
        "Mixed includes combined build/database, build/test and profiling/coverage steps, "
        "and overlap between categories. Other includes gaps, publishing, policy and cleanup. "
        "Queue time is excluded. Parallel legs are not additive. "
        "Only successful legs with usable task timings have numbers; dashes are not zero.",
        "",
        "| Leg | Attempt | Result | " + " | ".join(PHASES) + " | Wall |",
        "|" + "---|" * (len(PHASES) + 4),
    ]
    for job in sorted(jobs, key=lambda j: (j["name"], j.get("attempt", 1))):
        result = job.get("result") or "unfinished"
        values = ["-"] * (len(PHASES) + 1)
        if result == "succeeded":
            try:
                totals = durations(job, tasks[job["id"]])
            except (KeyError, ValueError, TypeError, AttributeError):
                result += " (timing unavailable)"
            else:
                values = [f"{totals[p] / 60:.2f}" for p in PHASES]
                values.append(f"{sum(totals.values()) / 60:.2f}")
        name = job["name"].replace("|", r"\|")
        lines.append("| " + " | ".join([name, str(job.get("attempt", 1)), result, *values]) + " |")
    return "\n".join(lines)


if __name__ == "__main__":
    print(report(json.loads(Path(sys.argv[1]).read_bytes())["records"]))
