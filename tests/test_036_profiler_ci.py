"""Contract tests for paired performance comparisons and data-only PR reporting."""

import copy
from http.client import IncompleteRead
import importlib.util
import io
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tarfile
import time
from types import SimpleNamespace
from unittest.mock import MagicMock
from urllib.error import URLError
import weakref
import zipfile
import zlib

import pytest

ROOT = Path(__file__).resolve().parents[1]
if (
    not (ROOT / "eng/profiler_benchmarks").is_dir()
    or not (ROOT / ".github/scripts/post_profiler_comment.py").is_file()
):
    pytest.skip("CI reporting tools are not installed in driver wheels", allow_module_level=True)

from eng.profiler_benchmarks import controller
from eng.profiler_benchmarks import report as reporting
from eng.profiler_benchmarks import workloads as benchmark_workloads


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


publisher = load("post_profiler_comment", ".github/scripts/post_profiler_comment.py")
extractor = load("extract_coverage_artifact", ".github/scripts/extract_coverage_artifact.py")


def test_coverage_log_join_preserves_source_locations():
    from eng.scripts.join_logs_for_coverage import join_log_statements

    source = 'LOG("first %s",\n    label);\nif (failed)\n    throw Error();\n'
    joined = join_log_statements(source).splitlines()
    assert joined[0] == 'LOG("first %s", label);'
    assert joined[2:] == source.splitlines()[2:]


def ado_build(**values):
    build = dict(
        id=42,
        status="completed",
        result="failed",
        definition={"id": 2128},
        repository={"id": "microsoft/mssql-python"},
        sourceBranch="refs/pull/123/merge",
        sourceVersion="b" * 40,
        triggerInfo={"pr.number": "123", "pr.sourceSha": "c" * 40},
    )
    build.update(values)
    return build


def pr_topology(head="c" * 40, base="a" * 40, merge_base=None, state="open", merged=False):
    def response(path):
        if path.startswith("pulls/"):
            return {
                "state": state,
                "merged": merged,
                "head": {"sha": head},
                "base": {"sha": base},
            }
        if path.startswith("git/commits/"):
            commit_sha = path.removeprefix("git/commits/")
            source = commit_sha == "b" * 40
            return {
                "sha": commit_sha,
                "parents": [{"sha": merge_base or base}, {"sha": head}] if source else [],
                "tree": {"sha": ("d" if source else "e") * 40},
            }
        raise AssertionError(f"Unexpected GitHub path: {path}")

    return response


@pytest.fixture
def report():
    def sample(scale):
        counter = dict(calls=1, total_us=1000, min_us=1000, max_us=1000)
        return dict(
            environment=dict(
                os="Linux", architecture="x86_64", python="3.13.7", sql_version="16.0"
            ),
            scenarios={
                name: dict(
                    wall_ms=10 * scale,
                    work="Rows: 100",
                    cpp={} if name in reporting.NO_NATIVE_PHASES else {"ddbc::query": counter},
                    py={},
                )
                for name in reporting.CASES
            },
        )

    return dict(
        schema_version=1,
        status="complete",
        leg="Linux-SQL2022",
        base_commit="a" * 40,
        source_commit="b" * 40,
        head_commit="c" * 40,
        build_id=42,
        samples=5,
        warmups=1,
        pairs=[dict(base=sample(1), candidate=sample(1.3)) for _ in range(5)],
    )


def test_consistent_slowdown_is_advisory_regression(report):
    reporting.validate(report, 42, "c" * 40, "b" * 40, "a" * 40)
    rows = reporting.comparisons(report)
    assert all(
        row["status"] == "regression" and row["change_pct"] == pytest.approx(30) for row in rows
    )
    body = reporting.render([report], "c" * 40, 42)
    assert "### ⚠️ Large performance regression detected" in body
    assert f"{len(reporting.CASES)} database tasks consistently slowed down" in body
    assert "| Unix / SQL Server 2022 | Connection opening |" in body
    assert "Unavailable: Unix / SQL Server 2025 (incomplete benchmark)." in body
    assert body.index("consistently slowed down") < body.index(
        "<summary><b>Build and measurement details</b></summary>"
    )


def test_noisy_slowdown_and_submillisecond_change_are_not_regressions(report):
    for pair in report["pairs"][:2]:
        pair["candidate"]["scenarios"]["select"]["wall_ms"] = 8
    report["pairs"][0]["candidate"]["scenarios"]["connect"]["wall_ms"] = 1000
    assert reporting.comparisons(report)[1]["status"] == "ok"
    for pair in report["pairs"]:
        pair["base"]["scenarios"]["insert"]["wall_ms"] = 0.1
        pair["candidate"]["scenarios"]["insert"]["wall_ms"] = 0.2
    assert reporting.comparisons(report)[2]["status"] == "ok"


def test_phase_call_changes_are_reported_without_summing_nested_totals(report):
    for pair in report["pairs"]:
        pair["candidate"]["scenarios"]["select"]["cpp"] = {
            "ddbc::query": dict(calls=2, total_us=5000, min_us=2000, max_us=3000),
        }
    row = reporting.comparisons(report)[1]
    assert row["counts"] == ["ddbc::query (1 -> 2 calls)"]
    assert row["phases"] == [(4.0, "ddbc::query")]
    reporting.validate(report)
    conversion = reporting.comparisons(report)[-1]
    assert conversion["name"] == "row_to_dict"
    assert conversion["counts"] == conversion["phases"] == []
    sample = report["pairs"][0]["candidate"]["scenarios"]
    for invalid in (
        None,
        [],
        {"ddbc::query": {"calls": 0}},
        {"ddbc::query": dict(calls=1, total_us=2, min_us=2, max_us=1)},
        {"ddbc::query": dict(calls=1, total_us=1, min_us=1, max_us=2)},
    ):
        sample["row_to_dict"]["cpp"] = invalid
        with pytest.raises(ValueError):
            reporting.validate(report)
    sample["row_to_dict"]["cpp"] = {}
    sample["row_to_dict"]["py"] = None
    with pytest.raises(ValueError):
        reporting.validate(report)
    sample["row_to_dict"]["py"] = {}
    sample["select"]["cpp"] = {}
    with pytest.raises(ValueError, match="Missing or oversized profiling data"):
        reporting.validate(report)


@pytest.mark.parametrize(
    "case", ["nan", "missing", "environment", "work", "few", "prefix", "zero", "empty-native"]
)
def test_reject_invalid_or_incomparable_data(report, case):
    sample = report["pairs"][0]["candidate"]
    if case == "nan":
        sample["scenarios"]["select"]["wall_ms"] = float("nan")
    elif case == "missing":
        del sample["scenarios"]["select"]
    elif case == "environment":
        sample["environment"]["sql_version"] = "other"
    elif case == "work":
        sample["scenarios"]["select"]["work"] = "Rows: 200"
    elif case == "few":
        report["pairs"].pop()
    elif case == "zero":
        sample["scenarios"]["select"]["wall_ms"] = 0
    elif case == "prefix":
        sample["scenarios"]["select"]["cpp"] = {
            "not-native": sample["scenarios"]["select"]["cpp"]["ddbc::query"]
        }
    elif case == "empty-native":
        sample["scenarios"]["output_converter_fetchall"]["cpp"] = {}
    with pytest.raises(ValueError):
        reporting.validate(report)


@pytest.mark.parametrize("field", ["environment", "scenarios", "cpp", "calls"])
def test_missing_report_fields_are_normalized_to_value_error(report, field):
    sample = report["pairs"][0]["base"]
    if field in ("environment", "scenarios"):
        del sample[field]
    elif field == "cpp":
        del sample["scenarios"]["select"][field]
    else:
        del sample["scenarios"]["select"]["cpp"]["ddbc::query"][field]
    with pytest.raises(ValueError, match="Missing performance report field"):
        reporting.validate(report)


def test_reject_wrong_commit_and_preserve_incomplete_status(report):
    with pytest.raises(ValueError, match="provenance"):
        reporting.validate(report, head="e" * 40)
    report["status"] = "incomplete"
    report["pairs"] = []
    reporting.validate(report)
    assert "Performance could not be assessed" in reporting.render([report], "c" * 40, 42)


@pytest.mark.parametrize("build_id", [None, True, -1])
def test_reject_invalid_build_id(report, build_id):
    report["build_id"] = build_id
    with pytest.raises(ValueError, match="build_id"):
        reporting.validate(report)


def set_leg(report, leg):
    report = copy.deepcopy(report)
    report["leg"] = leg
    operating_system, sql = leg.split("-")
    for pair in report["pairs"]:
        for sample in pair.values():
            sample["environment"]["os"] = operating_system
            sample["environment"]["sql_version"] = "16.0" if sql == "SQL2022" else "17.0"
    return report


@pytest.mark.parametrize(
    "key,value",
    [
        ("build_id", 43),
        ("head_commit", "e" * 40),
        ("source_commit", "e" * 40),
        ("base_commit", "e" * 40),
    ],
)
def test_standalone_report_rejects_mixed_provenance(report, tmp_path, monkeypatch, key, value):
    first = tmp_path / "linux.json"
    second = tmp_path / "linux-2025.json"
    first.write_text(json.dumps(report), encoding="utf-8")
    other = set_leg(report, "Linux-SQL2025")
    other[key] = value
    second.write_text(json.dumps(other), encoding="utf-8")
    monkeypatch.setattr(sys, "argv", ["report", str(first), str(second)])
    with pytest.raises(ValueError, match=key):
        reporting.main()


def test_render_rejects_duplicate_legs(report):
    with pytest.raises(ValueError, match="Duplicate"):
        reporting.render([report, copy.deepcopy(report)], "c" * 40, 42)


def test_render_bounds_schema_valid_diagnostics(report):
    reports = [set_leg(copy.deepcopy(report), leg) for leg in reporting.LEGS]
    labels = ["ddbc::" + str(index) + "_" * 152 for index in range(3)]
    for item in reports:
        for pair in item["pairs"]:
            for name in reporting.CASES:
                for side, calls in (("base", 1), ("candidate", 2)):
                    pair[side]["scenarios"][name]["cpp"] = {
                        label: dict(calls=calls, total_us=2000, min_us=1000, max_us=1000)
                        for label in labels
                    }
        reporting.validate(item)
    body = reporting.render(reports, "c" * 40, 42)
    assert len(body) <= 60000
    extra = len(reporting.CASES) * len(reporting.LEGS) - reporting.MAX_DIAGNOSTIC_ROWS
    total = len(reporting.CASES) * len(reporting.LEGS)
    assert (
        f"{extra} additional diagnostic rows are available in the raw ADO artifacts" in body
        or f"{total} diagnostic rows are available in the raw ADO artifacts" in body
    )
    assert "<summary><b>All database tasks and timings</b></summary>" in body
    assert "<summary><b>Build and measurement details</b></summary>" in body


@pytest.mark.parametrize("invalid", ["source commit", "base commit"])
def test_assessment_binds_all_evidence_to_authenticated_commits(invalid):
    evidence = reporting.AssessmentEvidence(
        build=ado_build(),
        head="c" * 40,
        base="a" * 40,
        merge_commit={
            "sha": "b" * 40,
            "parents": [{"sha": "a" * 40}, {"sha": "c" * 40}],
            "tree": {"sha": "d" * 40},
        },
        base_commit={"sha": "a" * 40, "tree": {"sha": "e" * 40}},
    )
    if invalid == "source commit":
        evidence.merge_commit["sha"] = "f" * 40
    elif invalid == "base commit":
        evidence.base_commit["sha"] = "f" * 40
    body = reporting.assess(evidence, {}, lambda url: pytest.fail("must not download"))
    assert "Performance could not be assessed" in body
    assert "Build provenance validation failed" in body


def clear_slowdowns(report):
    for pair in report["pairs"]:
        for name in reporting.CASES:
            pair["candidate"]["scenarios"][name]["wall_ms"] = pair["base"]["scenarios"][name][
                "wall_ms"
            ]
    return report


@pytest.mark.parametrize(
    "scale,status,impact",
    [
        (1.10, "ok", None),
        (1.11, "regression", "small"),
        (1.20, "regression", "small"),
        (1.21, "regression", "large"),
        (0.90, "ok", None),
        (0.89, "improvement", "small"),
        (0.80, "improvement", "small"),
        (0.79, "improvement", "large"),
    ],
)
def test_impact_tiers_use_strict_boundaries(report, scale, status, impact):
    for pair in report["pairs"]:
        pair["base"]["scenarios"]["fetchall"]["wall_ms"] = 100
        pair["candidate"]["scenarios"]["fetchall"]["wall_ms"] = 100 * scale
    row = reporting.comparisons(report)[4]
    assert (row["status"], row["impact"]) == (status, impact)


@pytest.mark.parametrize("scales", [(1.3, 1.3, 1.3, 1.15, 1), (0.7, 0.7, 0.7, 0.85, 1)])
def test_large_median_with_only_small_tier_agreement_is_small_impact(report, scales):
    for pair, scale in zip(report["pairs"], scales):
        pair["candidate"]["scenarios"]["fetchall"]["wall_ms"] = 10 * scale
    row = reporting.comparisons(report)[4]
    assert row["impact"] == "small"
    assert row["agreement"] == 4 and row["threshold_pct"] == 10


@pytest.mark.parametrize("scale", [1.15, 0.85])
def test_small_impact_is_advisory_and_visible(report, scale):
    clean = clear_slowdowns(report)
    for pair in clean["pairs"]:
        pair["candidate"]["scenarios"]["fetchall"]["wall_ms"] *= scale
    body = reporting.render([clean], "c" * 40, 42)
    direction = "regression" if scale > 1 else "improvement"
    assert f"Tentative small performance {direction}" in body
    assert "5/5 beyond 10%" in body
    assert "tentative small" in body
    assert "Advisory result; does not block merging." in body


def test_submillisecond_changes_remain_unconfirmed_in_both_tiers(report):
    for pair in report["pairs"]:
        for name, scale in (("select", 1.15), ("fetchone", 1.3)):
            pair["base"]["scenarios"][name]["wall_ms"] = 1
            pair["candidate"]["scenarios"][name]["wall_ms"] = scale
    assert all(row["status"] == "ok" for row in reporting.comparisons(report)[1:2])
    assert reporting.comparisons(report)[5]["status"] == "ok"


def test_neutral_pr_835_outlier_does_not_produce_an_improvement(report):
    clear_slowdowns(report)
    for pair, old, new in zip(
        report["pairs"],
        (35.691, 44.641, 104.950, 36.531, 60.489),
        (36.599, 35.560, 36.926, 36.407, 36.442),
    ):
        pair["base"]["scenarios"]["prepared_named"]["wall_ms"] = old
        pair["candidate"]["scenarios"]["prepared_named"]["wall_ms"] = new
    row = next(row for row in reporting.comparisons(report) if row["name"] == "prepared_named")
    assert row["change_pct"] == pytest.approx(-20.3, abs=0.1)
    assert row["status"] == "ok" and row["agreement"] == 3
    body = reporting.render([report], "c" * 40, 42)
    assert "Signal fingerprint" not in body
    assert "-20.3% | 3/5 beyond 10% | no signal" in body


def repeated_report(report):
    for pair in report["pairs"]:
        for sample in pair.values():
            scenario = sample["scenarios"]["select"]
            scenario.update(repetitions=2, warmups=1, wall_samples_ms=[scenario["wall_ms"]] * 2)
            scenario["cpp"] = {
                "ddbc::query": dict(calls=2, total_us=2000, min_us=1000, max_us=1000)
            }
    return report


@pytest.mark.parametrize(
    "field,value",
    [
        ("repetitions", True),
        ("repetitions", 0),
        ("repetitions", 101),
        ("warmups", -1),
        ("wall_samples_ms", [13]),
        ("wall_samples_ms", [13, float("nan")]),
        ("wall_samples_ms", [13, -13]),
        ("wall_samples_ms", [12, 12]),
    ],
)
def test_repeated_samples_are_bounded_and_consistent(report, field, value):
    repeated_report(report)["pairs"][0]["candidate"]["scenarios"]["select"][field] = value
    with pytest.raises(ValueError):
        reporting.validate(report)


@pytest.mark.parametrize("field", ["repetitions", "warmups"])
def test_repetition_contract_must_match_between_revisions(report, field):
    repeated_report(report)
    scenario = report["pairs"][0]["candidate"]["scenarios"]["select"]
    scenario[field] = 3
    if field == "repetitions":
        scenario["wall_samples_ms"] = [scenario["wall_ms"]] * 3
    with pytest.raises(ValueError, match="Workload changed"):
        reporting.validate(report)


def test_phase_diagnostics_are_normalized_per_repetition(report):
    repeated_report(report)
    for pair in report["pairs"]:
        pair["candidate"]["scenarios"]["select"]["cpp"]["ddbc::query"] = dict(
            calls=4, total_us=6000, min_us=1500, max_us=1500
        )
    reporting.validate(report)
    row = reporting.comparisons(report)[1]
    assert row["base_ms"] == 10 and row["candidate_ms"] == 13
    assert row["phases"] == [(2.0, "ddbc::query")]
    assert row["counts"] == ["ddbc::query (1 -> 2 calls)"]
    assert row["pairs"] == 5


def test_repetition_does_not_inflate_absolute_impact_floor(report):
    for pair in report["pairs"]:
        for side, wall in (("base", 1), ("candidate", 1.3)):
            pair[side]["scenarios"]["select"].update(
                wall_ms=wall,
                wall_samples_ms=[wall] * 100,
                repetitions=100,
                warmups=1,
                cpp={"ddbc::query": dict(calls=100, total_us=100000, min_us=1000, max_us=1000)},
            )
    reporting.validate(report)
    row = reporting.comparisons(report)[1]
    assert row["agreement"] == 5 and row["pairs"] == 5
    assert row["status"] == "ok" and row["impact"] is None


def test_inconsistent_movement_stays_out_of_summary_and_signals(report):
    clean = clear_slowdowns(copy.deepcopy(report))
    for pair, scale in zip(clean["pairs"], (1.3, 1.3, 1.3, 0.8, 0.8)):
        pair["candidate"]["scenarios"]["fetchone"]["wall_ms"] *= scale
    noisy = reporting.render([clean], "c" * 40, 42)
    assert "### ⚠️ Performance assessment incomplete" in noisy
    assert "INCONSISTENT" not in noisy
    assert "Signal fingerprint" not in noisy
    assert "+30.0% | 3/5 beyond 10% | no signal" in noisy

    complete = [set_leg(clear_slowdowns(copy.deepcopy(report)), leg) for leg in reporting.LEGS]
    clean_body = reporting.render(complete, "c" * 40, 42)
    assert "### ✅ No regression detected" in clean_body
    assert "**No consistent slowdowns detected across all 2 environments.**" in clean_body
    assert "**Coverage:** 2 of 2 environments completed." in clean_body


def test_impact_summary_handles_single_regression_partial_and_no_results(report):
    single = clear_slowdowns(copy.deepcopy(report))
    for pair in single["pairs"]:
        pair["candidate"]["scenarios"]["fetchone"]["wall_ms"] *= 1.3
    body = reporting.render([single], "c" * 40, 42)
    assert "### ⚠️ Large performance regression detected" in body
    assert "**1 database task consistently slowed down across 1 measured environment.**" in body
    assert "<summary><b>Performance diagnostics</b></summary>" in body
    assert "<summary><b>All database tasks and timings</b></summary>" in body
    assert "<summary><b>Build and measurement details</b></summary>" in body
    assert "median of paired before-and-after ratios" in body

    partial = reporting.render(
        [clear_slowdowns(copy.deepcopy(report))],
        "c" * 40,
        42,
        ["Linux-SQL2025 (missing)"],
    )
    assert "No consistent slowdowns in the 1 completed environment." in partial
    assert "No result is available for 1 environment." in partial
    assert "Unavailable: Unix / SQL Server 2025 (missing)." in partial
    assert "pending" not in partial.lower()

    unavailable = reporting.render([], "c" * 40, 42, ["Linux-SQL2022 (invalid artifact)"])
    assert "Performance could not be assessed" in unavailable
    assert "No consistent slowdowns" not in unavailable


def test_impact_summary_reports_consistent_improvements(report):
    reports = [set_leg(clear_slowdowns(copy.deepcopy(report)), leg) for leg in reporting.LEGS]
    for item, scales in zip(reports, ((0.7, 0.6), (0.72, 0.61))):
        for pair in item["pairs"]:
            pair["candidate"]["scenarios"]["fetchall"]["wall_ms"] *= scales[0]
            pair["candidate"]["scenarios"]["setinputsizes"]["wall_ms"] *= scales[1]
            pair["candidate"]["scenarios"]["fetchall"]["cpp"]["ddbc::query"] = dict(
                calls=1, total_us=500, min_us=500, max_us=500
            )
    rows = reporting.comparisons(reports[0])
    assert rows[4]["status"] == "improvement"
    assert rows[4]["phases"] == [(-0.5, "ddbc::query")]
    body = reporting.render(reports, "c" * 40, 42)
    assert "### ✅ Large performance improvement detected" in body
    assert (
        "**2 database tasks consistently improved across 2 measured environments. "
        "No consistent slowdowns were detected.**"
    ) in body
    assert "<kbd>2 LARGE IMPROVEMENTS</kbd> <kbd>0 LARGE SLOWDOWNS</kbd>" in body
    assert "<kbd>2/2 ENVIRONMENTS</kbd>" in body
    assert "| Fetch-all queries | **30.0% faster (large)** | **28.0% faster (large)** |" in body
    assert (
        "| Insertion with explicit input sizes | **40.0% faster (large)** | "
        "**39.0% faster (large)** |"
    ) in body
    assert "Spread" not in body
    assert "<summary><b>Measured timings</b></summary>" in body
    assert "| Fetch-all queries |" in body and "| large improvement |" in body
    assert "ddbc::query -0.500 ms" in body


def test_regression_headline_keeps_precedence_over_improvement(report):
    mixed = clear_slowdowns(copy.deepcopy(report))
    for pair in mixed["pairs"]:
        pair["candidate"]["scenarios"]["fetchall"]["wall_ms"] *= 0.7
        pair["candidate"]["scenarios"]["fetchone"]["wall_ms"] *= 1.3
    body = reporting.render([mixed], "c" * 40, 42)
    assert "### ⚠️ Large performance regression detected" in body
    assert "<kbd>1 LARGE IMPROVEMENT</kbd> <kbd>1 LARGE SLOWDOWN</kbd>" in body


def test_inconsistent_slowdown_does_not_override_consistent_improvement(report):
    mixed = clear_slowdowns(copy.deepcopy(report))
    for pair in mixed["pairs"]:
        pair["candidate"]["scenarios"]["fetchall"]["wall_ms"] *= 0.7
    for pair, scale in zip(mixed["pairs"], (1.3, 1.3, 1.3, 0.8, 0.8)):
        pair["candidate"]["scenarios"]["fetchone"]["wall_ms"] *= scale
    body = reporting.render([mixed], "c" * 40, 42)
    assert "### ✅ Large performance improvement detected" in body
    assert "<kbd>1 LARGE IMPROVEMENT</kbd> <kbd>0 LARGE SLOWDOWNS</kbd>" in body
    assert "INCONSISTENT" not in body
    assert "+30.0% | 3/5 beyond 10% | no signal" in body


@pytest.mark.parametrize(
    "path",
    [
        ("pairs", 0, "candidate"),
        ("pairs", 0, "candidate", "environment"),
        ("pairs", 0, "candidate", "scenarios"),
        ("pairs", 0, "candidate", "scenarios", "select"),
        ("pairs", 0, "candidate", "scenarios", "select", "cpp"),
        ("pairs", 0, "candidate", "scenarios", "select", "cpp", "ddbc::query"),
    ],
)
@pytest.mark.parametrize("as_list", [False, True])
def test_reject_non_object_sample_containers(report, path, as_list):
    parent = report
    for key in path[:-1]:
        parent = parent[key]
    key = path[-1]
    parent[key] = list(parent[key]) if as_list else None
    with pytest.raises(ValueError):
        reporting.validate(report)


def zip_data(entries):
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as archive:
        for name, data in entries:
            archive.writestr(name, data)
    return out.getvalue()


@pytest.mark.parametrize(
    "kind,member,data",
    [
        ("html", "Code Coverage Report_1/index.html", b"<html>coverage</html>"),
        ("xml", "unified-coverage/coverage.xml", b"<coverage />"),
    ],
)
def test_coverage_artifact_reader_copies_only_expected_report(tmp_path, kind, member, data):
    archive = tmp_path / "coverage.zip"
    archive.write_bytes(
        zip_data(
            [
                (".github/actions/post-coverage-comment/action.yml", "malicious"),
                ("../outside.txt", "escape"),
                (member, data),
            ]
        )
    )
    output = tmp_path / f"report.{kind}"
    extractor.copy_report(archive, output, kind)
    assert output.read_bytes() == data
    assert not (tmp_path.parent / "outside.txt").exists()
    assert not (tmp_path / ".github").exists()


@pytest.mark.parametrize("second,valid", [("<coverage />", True), ("<different />", False)])
def test_coverage_artifact_reader_accepts_only_identical_duplicate_reports(tmp_path, second, valid):
    archive = tmp_path / "coverage.zip"
    output = tmp_path / "coverage.xml"
    archive.write_bytes(
        zip_data(
            [
                ("first/coverage.xml", "<coverage />"),
                ("second/coverage.xml", second),
            ]
        )
    )
    if valid:
        extractor.copy_report(archive, output, "xml")
        assert output.read_text() == "<coverage />"
    else:
        with pytest.raises(ValueError, match="Conflicting"):
            extractor.copy_report(archive, output, "xml")


def test_coverage_artifact_reader_rejects_oversized_or_unrelated_archives(tmp_path):
    archive = tmp_path / "coverage.zip"
    archive.write_bytes(zip_data([("test-results.xml", "<tests />")]))
    with pytest.raises(ValueError, match="No coverage xml"):
        extractor.copy_report(archive, tmp_path / "coverage.xml", "xml")
    with archive.open("wb") as stream:
        stream.seek(extractor.MAX_ARCHIVE_BYTES)
        stream.write(b"x")
    with pytest.raises(ValueError, match="archive exceeds"):
        extractor.copy_report(archive, tmp_path / "coverage.xml", "xml")
    archive.write_bytes(zip_data([("coverage.xml/", b"")]))
    with pytest.raises(ValueError, match="No coverage xml"):
        extractor.copy_report(archive, tmp_path / "coverage.xml", "xml")
    directory = zipfile.ZipInfo("coverage.xml")
    directory.create_system = 3
    directory.external_attr = 0o40755 << 16
    archive.write_bytes(zip_data([(directory, b"")]))
    with pytest.raises(ValueError, match="No coverage xml"):
        extractor.copy_report(archive, tmp_path / "coverage.xml", "xml")


def test_artifact_read_never_extracts_paths(report):
    raw = json.dumps(report)
    assert (
        reporting.artifact_report(zip_data([("profiler-Linux-SQL2022/report.json", raw)])) == report
    )
    for entries in [
        [("../report.json", raw)],
        [("/report.json", raw)],
        [("a/report.json", raw), ("b/report.json", raw)],
        [("logs.txt", "no report")],
    ]:
        with pytest.raises(ValueError):
            reporting.artifact_report(zip_data(entries))


def test_untrusted_labels_cannot_inject_links_mentions_or_markdown():
    assert reporting.escape("[click](https://example.com) @everyone | `code`") == (
        "&#91;click&#93;&#40;https://example.com&#41; &#64;everyone &#124; &#96;code&#96;"
    )
    assert not publisher.allowed_url("https://example.com/artifact")
    assert not publisher.allowed_url("http://dev.azure.com/artifact")
    assert not publisher.allowed_url("https://dev.azure.com@evil.example/artifact")
    assert publisher.allowed_url("https://dev.azure.com/sqlclientdrivers/public/")
    assert publisher.allowed_url(
        "https://artprodcus3.artifacts.visualstudio.com/A1/_apis/artifact/"
    )
    assert not publisher.allowed_url("https://artifacts.visualstudio.com.evil.example/artifact")


@pytest.mark.parametrize("error", [IncompleteRead(b"partial"), ConnectionResetError("reset")])
def test_incomplete_http_response_is_normalized_for_terminal_fallback(monkeypatch, error):
    opener = MagicMock()
    opener.open.return_value.__enter__.return_value.read.side_effect = error
    monkeypatch.setattr(publisher, "build_opener", lambda *args: opener)
    with pytest.raises(URLError, match="Incomplete HTTP response"):
        publisher.fetch("https://api.github.com/repos/microsoft/mssql-python")


def test_build_selection_requires_exact_pr_head():
    build = ado_build()
    assert publisher.find_build([build], 123, "c" * 40) is build
    for key in ("pr.number", "pr.sourceSha"):
        bad = copy.deepcopy(build)
        bad["triggerInfo"][key] = "different"
        assert publisher.find_build([bad], 123, "c" * 40) is None


def test_publisher_does_not_post_stale_head(monkeypatch):
    calls = []

    def api(path, **kwargs):
        calls.append((path, kwargs))
        if path.startswith("pulls/"):
            return {"state": "open", "head": {"sha": "new-head"}}
        return []

    monkeypatch.setattr(publisher, "github", api)
    publisher.publish(123, "old-head", "anything")
    assert all(not kwargs for _, kwargs in calls)
    assert not any(path == "issues/123/comments" and kwargs for path, kwargs in calls)


def test_publisher_can_finalize_exact_head_after_merge(monkeypatch):
    calls = []

    def api(path, **kwargs):
        calls.append((path, kwargs))
        if path.startswith("pulls/"):
            return {
                "state": "closed",
                "merged": True,
                "head": {"sha": "head"},
                "base": {"sha": "base"},
            }
        if path.startswith("issues/") and "comments" in path:
            return [
                {
                    "id": 42,
                    "user": {"login": "github-actions[bot]"},
                    "body": publisher.pending_message("head"),
                }
            ]
        return {}

    monkeypatch.setattr(publisher, "github", api)
    publisher.publish(123, "head", "final", "base")
    assert ("issues/comments/42", {"method": "PATCH", "data": {"body": "final"}}) in calls


def test_pending_rerun_preserves_completed_report_for_same_head(monkeypatch):
    calls = []
    completed = reporting.MARKER + "\nfinal\n\nPR head: `head`"

    def api(path, **kwargs):
        calls.append((path, kwargs))
        if path.startswith("pulls/"):
            return {
                "state": "open",
                "head": {"sha": "head"},
                "base": {"sha": "base"},
            }
        if path.startswith("issues/") and "comments" in path:
            return [
                {
                    "id": 42,
                    "user": {"login": "github-actions[bot]"},
                    "body": completed,
                }
            ]
        return {}

    monkeypatch.setattr(publisher, "github", api)
    publisher.publish(1, "head", publisher.pending_message("head"), "base")
    assert not any(kwargs for path, kwargs in calls if path == "issues/comments/42")


def test_publisher_finalizes_pending_comment_when_pr_is_abandoned(monkeypatch):
    posted = []
    monkeypatch.setattr(
        publisher, "publish", lambda number, head, body, base=None: posted.append(body)
    )
    monkeypatch.setattr(publisher, "github", pr_topology(state="closed"))
    publisher.run(123, "c" * 40, 1)
    assert len(posted) == 2
    assert "Pull request closed before assessment completed" in posted[-1]


def test_publisher_preserves_completed_report_when_pr_is_abandoned(monkeypatch):
    calls = []

    def api(path, **kwargs):
        calls.append((path, kwargs))
        if path.startswith("pulls/"):
            return {
                "state": "closed",
                "merged": False,
                "head": {"sha": "head"},
                "base": {"sha": "base"},
            }
        if path.startswith("issues/") and "comments" in path:
            return [
                {
                    "id": 42,
                    "user": {"login": "github-actions[bot]"},
                    "body": "final report",
                }
            ]
        return {}

    monkeypatch.setattr(publisher, "github", api)
    publisher.publish(1, "head", "new report", "base")
    assert not any(kwargs for path, kwargs in calls if path == "issues/comments/42")


def test_publisher_retries_transient_comment_failures(monkeypatch):
    publish = MagicMock(side_effect=[URLError("temporary"), None])
    sleeps = []
    monkeypatch.setattr(publisher, "publish", publish)
    monkeypatch.setattr(publisher.time, "sleep", sleeps.append)
    publisher.publish_with_retry(123, "a" * 40, "body")
    assert publish.call_count == 2
    assert sleeps == [5]


def test_revisions_use_exact_first_parent(monkeypatch):
    calls = []

    def git(*args):
        calls.append(args)
        return "b" * 40 if len(calls) == 1 else "a" * 40

    monkeypatch.setattr(controller, "git", git)
    assert controller.resolve_revisions(None, "HEAD") == ("a" * 40, "b" * 40)
    assert calls[1][-1] == "b" * 40 + "^1^{commit}"


@pytest.mark.parametrize("name", ["safe.txt", "../outside.txt", "C:/outside.txt"])
def test_checkout_is_safe_and_compatible_with_python_310(tmp_path, monkeypatch, name):
    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode="w") as tar:
        member = tarfile.TarInfo(name)
        member.size = 4
        tar.addfile(member, io.BytesIO(b"data"))
    archive.seek(0)

    class Archive:
        def __enter__(self):
            return archive

        def __exit__(self, *args):
            return None

    monkeypatch.setattr(controller.sys, "version_info", (3, 10))
    monkeypatch.setattr(controller.tempfile, "TemporaryFile", Archive)
    monkeypatch.setattr(controller.subprocess, "run", lambda *a, **kw: None)
    if name == "safe.txt":
        controller.checkout("a" * 40, tmp_path)
        assert (tmp_path / name).read_bytes() == b"data"
    else:
        with pytest.raises(ValueError, match="Unsafe"):
            controller.checkout("a" * 40, tmp_path)
        assert not (tmp_path.parent / "outside.txt").exists()


def test_report_cases_match_the_executed_workload_registry():
    _, workloads = controller.load_suite()
    assert tuple(workloads.registry()) == reporting.CASES
    assert len(reporting.CASES) == 41
    assert reporting.CASES[-1] == "row_to_dict"
    assert workloads.registry()["row_to_dict"] == (workloads.row_to_dict, True)
    assert workloads.registry()["async_pool_checkout"] == (
        workloads.async_pool_checkout,
        False,
    )
    assert workloads.registry()["scalar_fetchval"] == (workloads.scalar_fetchval, True)
    assert workloads.registry()["fetchmany_one_text"] == (workloads.fetchmany_one_text, True)
    assert workloads.registry()["output_converter_fetchall"] == (
        workloads.output_converter_fetch,
        True,
    )
    batch, needs_table = workloads.registry()["output_converter_fetchmany1000"]
    assert needs_table and batch.func is workloads.output_converter_fetch
    assert batch.keywords == {"batched": True}
    assert [name for name in reporting.CASES if name.startswith("lob_")] == [
        "lob_varchar_256k_fetchall",
    ]


def test_fetchmany_one_text_workload_boundaries_and_report(monkeypatch, report):
    cursor = MagicMock()
    cursor.messages = []
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    context = MagicMock()
    counters = {"ddbc::FetchSingleRow": dict(calls=10001, total_us=10001, min_us=1, max_us=1)}
    context.collect.return_value = (counters, {})
    references = []

    class RetainedRow(list):
        def __iter__(self):
            context.collect.assert_called_once()
            return super().__iter__()

    def fetch(size):
        assert size == 1 and clock.call_count == 1
        context.collect.assert_not_called()
        index = len(references)
        if index == 10_000:
            return []
        row = RetainedRow((index, f"unicode_row_{index}"))
        references.append(weakref.ref(row))
        return [row]

    cursor.fetchmany.side_effect = fetch

    def tick():
        cursor.execute.assert_called_once_with(
            "SELECT TOP (10000) int_col, nvarchar_col FROM #perf_test ORDER BY id"
        )
        context.enable.assert_called_once()
        context.collect.assert_not_called()
        if clock.call_count == 1:
            cursor.fetchmany.assert_not_called()
        else:
            assert cursor.fetchmany.call_count == 10_001
            assert len(references) == 10_000 and all(ref() is not None for ref in references)
        return 1.0 if clock.call_count == 1 else 1.1

    clock = MagicMock(side_effect=tick)
    monkeypatch.setattr(benchmark_workloads.time, "perf_counter", clock)
    result = benchmark_workloads.fetchmany_one_text(connection, "#perf_test", context)
    assert clock.call_count == 2
    assert result["wall_ms"] == pytest.approx(100)
    assert result["cpp"] is counters
    assert result["detail"] == "Rows: 10000; types: int,nvarchar; API: fetchmany(1)"
    cursor.fetchone.assert_not_called()
    cursor.fetchall.assert_not_called()
    context.collect.assert_called_once()
    context.disable.assert_called_once()
    connection.cursor.return_value.__exit__.assert_called_once()

    # Equal-valued floats must not pass the INT contract.
    cursor.fetchmany.side_effect = iter(
        [[(float(index), f"unicode_row_{index}")] for index in range(10_000)] + [[]]
    )
    context.reset_mock()
    connection.cursor.return_value.__exit__.reset_mock()
    clock.side_effect = (1.0, 1.1)
    with pytest.raises(AssertionError):
        benchmark_workloads.fetchmany_one_text(connection, "#perf_test", context)
    context.collect.assert_called_once()
    context.disable.assert_called_once()
    connection.cursor.return_value.__exit__.assert_called_once()

    context.reset_mock()
    connection.cursor.return_value.__exit__.reset_mock()
    cursor.fetchmany.side_effect = RuntimeError("fetch failed")
    clock.side_effect = (1.0,)
    with pytest.raises(RuntimeError, match="fetch failed"):
        benchmark_workloads.fetchmany_one_text(connection, "#perf_test", context)
    context.disable.assert_called_once()
    connection.cursor.return_value.__exit__.assert_called_once()

    clear_slowdowns(report)
    for pair in report["pairs"]:
        pair["candidate"]["scenarios"]["fetchmany_one_text"]["wall_ms"] = 7
    reporting.validate(report)
    row = next(row for row in reporting.comparisons(report) if row["name"] == "fetchmany_one_text")
    assert row["status"] == "improvement" and row["change_pct"] == pytest.approx(-30)
    assert (
        f"| {reporting.TASK_NAMES['fetchmany_one_text']} | 10.000 ms | 7.000 ms | "
        "-30.0% | 5/5 beyond 20% | large improvement |" in reporting.render([report], "c" * 40, 42)
    )


@pytest.mark.parametrize("batched", (False, True), ids=("fetchall", "fetchmany1000"))
def test_output_converter_workload_boundaries_and_report(monkeypatch, report, batched):
    from mssql_python import SQL_WVARCHAR

    cursor = MagicMock()
    cursor.messages = []
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    previous = (lambda raw: raw) if batched else None
    connection.get_output_converter.return_value = previous
    context = MagicMock()
    counters = {"ddbc::FetchBatchData": dict(calls=1, total_us=1000, min_us=1000, max_us=1000)}
    context.collect.return_value = (counters, {})
    references = []
    callback_inputs = []
    index = 0

    class RetainedRow(list):
        def __iter__(self):
            context.collect.assert_called_once()
            return super().__iter__()

    def fetch(size=10_000):
        nonlocal index
        assert clock.call_count == 1
        context.collect.assert_not_called()
        converter = connection.add_output_converter.call_args.args[1]
        rows = []
        for i in range(index, min(index + size, 10_000)):
            raw = f"unicode_row_{i}".encode("utf-16le")
            callback_inputs.append(raw)
            rows.append(RetainedRow((i, converter(raw))))
        index += len(rows)
        references.extend(weakref.ref(row) for row in rows)
        return rows

    cursor.fetchall.side_effect = fetch
    cursor.fetchmany.side_effect = fetch

    def tick():
        cursor.execute.assert_called_once_with(
            "SELECT TOP (10000) int_col, nvarchar_col FROM #perf_test ORDER BY id"
        )
        connection.get_output_converter.assert_called_once_with(SQL_WVARCHAR)
        assert connection.add_output_converter.call_count == 1
        assert connection.add_output_converter.call_args.args[0] == SQL_WVARCHAR
        connection.remove_output_converter.assert_not_called()
        context.enable.assert_called_once()
        context.collect.assert_not_called()
        if clock.call_count == 1:
            assert not references
        else:
            assert len(references) == 10_000 and all(ref() is not None for ref in references)
        return 1.0 if clock.call_count == 1 else 1.1

    clock = MagicMock(side_effect=tick)
    monkeypatch.setattr(benchmark_workloads.time, "perf_counter", clock)
    result = benchmark_workloads.output_converter_fetch(
        connection, "#perf_test", context, batched=batched
    )
    assert clock.call_count == 2
    assert result["wall_ms"] == pytest.approx(100)
    assert result["cpp"] is counters
    assert callback_inputs == [f"unicode_row_{i}".encode("utf-16le") for i in range(10_000)]
    api = "fetchmany(1000)" if batched else "fetchall()"
    assert result["detail"] == (
        f"Rows: 10000; types: int,nvarchar; converter: UTF-16LE upper; API: {api}"
    )
    if batched:
        assert [call.args for call in cursor.fetchmany.call_args_list] == [(1000,)] * 11
        cursor.fetchall.assert_not_called()
        connection.add_output_converter.assert_called_with(SQL_WVARCHAR, previous)
        assert connection.add_output_converter.call_count == 2
        connection.remove_output_converter.assert_not_called()
    else:
        cursor.fetchall.assert_called_once_with()
        cursor.fetchmany.assert_not_called()
        connection.remove_output_converter.assert_called_once_with(SQL_WVARCHAR)
    cursor.fetchone.assert_not_called()
    connection.clear_output_converters.assert_not_called()
    context.collect.assert_called_once()
    context.disable.assert_called_once()
    connection.cursor.return_value.__exit__.assert_called_once()

    clear_slowdowns(report)
    name = "output_converter_fetchmany1000" if batched else "output_converter_fetchall"
    for pair in report["pairs"]:
        pair["candidate"]["scenarios"][name]["wall_ms"] = 7
    reporting.validate(report)
    row = next(row for row in reporting.comparisons(report) if row["name"] == name)
    assert row["status"] == "improvement" and row["change_pct"] == pytest.approx(-30)
    assert (
        f"| {reporting.TASK_NAMES[name]} | 10.000 ms | 7.000 ms | "
        "-30.0% | 5/5 beyond 20% | large improvement |" in reporting.render([report], "c" * 40, 42)
    )


def test_async_pool_checkout_times_only_warm_pool_hits(monkeypatch):
    events = []
    context = MagicMock()
    context.enable.side_effect = lambda: events.append("enable")
    context.collect.side_effect = lambda: events.append("collect") or ({}, {})
    context.disable.side_effect = lambda: events.append("disable")
    readings = iter((1.0, 1.25))

    class Pool:
        def __init__(self, **config):
            events.append(("pool", config))

        async def aclose(self):
            events.append("aclose")

    class Connection:
        @classmethod
        async def connect(cls, connection_string, *, autocommit, pool):
            assert connection_string == "Server=test-server.example.invalid"
            assert autocommit is True and isinstance(pool, Pool)
            events.append("connect")
            return cls()

        async def close(self):
            events.append("close")

    def clock():
        events.append("clock")
        return next(readings)

    monkeypatch.setenv("DB_CONNECTION_STRING", "Server=test-server.example.invalid")
    monkeypatch.setattr("mssql_python.async_query._AsyncPool", Pool)
    monkeypatch.setattr("mssql_python.async_query._AsyncConnection", Connection)
    monkeypatch.setattr(benchmark_workloads.time, "perf_counter", clock)

    result = benchmark_workloads.async_pool_checkout(None, context)

    pool_config = dict(acquire_timeout=30, cleanup_timeout=30, shutdown_timeout=30, max_size=1)
    assert events == [
        ("pool", pool_config),
        "connect",
        "close",
        "enable",
        "clock",
        *["connect", "close"] * 100,
        "clock",
        "collect",
        "disable",
        "aclose",
    ]
    assert result["wall_ms"] == pytest.approx(250)
    assert result["detail"] == "Checkouts: 100; max_size: 1; mode: warm"
    assert result["cpp"] == result["py"] == {}


def test_row_to_dict_workload_times_only_warm_conversion(monkeypatch, report):
    from mssql_python.row import Row

    names = tuple(f"c{column}" for column in range(32))
    columns = dict(zip(names, range(32)))
    visits = [0] * 10_000
    context = MagicMock()
    context.collect.return_value = ({}, {})
    clock = MagicMock()

    class ObservedRow:
        def __init__(self, index):
            self.index = index
            self.row = Row(
                [None if index % 7 == 0 else index + column for column in range(32)],
                columns,
                column_names=names,
            )

        @property
        def _mapping(self):
            if visits[self.index] == 0:
                context.enable.assert_not_called()
                clock.assert_not_called()
            else:
                context.enable.assert_called_once()
                assert clock.call_count == 1
            context.collect.assert_not_called()
            visits[self.index] += 1
            return self.row._mapping

    rows = [ObservedRow(index) for index in range(10_000)]
    cursor = MagicMock()
    cursor.fetchall.return_value = rows
    cursor.messages = []
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    sql = "SELECT TOP (10000) " + ", ".join(
        f"CASE WHEN int_col % 7 = 0 THEN CAST(NULL AS INT) "
        f"ELSE int_col + {column} END AS {name}"
        for column, name in enumerate(names)
    )
    sql += " FROM #perf_test ORDER BY id"

    def tick():
        cursor.execute.assert_called_once_with(sql)
        cursor.fetchall.assert_called_once_with()
        context.enable.assert_called_once()
        context.collect.assert_not_called()
        assert visits == [clock.call_count] * 10_000
        return 1.0 if clock.call_count == 1 else 1.1

    clock.side_effect = tick
    monkeypatch.setattr(benchmark_workloads.time, "perf_counter", clock)
    result = benchmark_workloads.row_to_dict(connection, "#perf_test", context)
    assert result["wall_ms"] == pytest.approx(100)
    assert result["detail"] == (
        "Rows: 10000; columns: 32; types: int/NULL; API: dict(row._mapping); mode: warm"
    )
    assert result["cpp"] == result["py"] == {}
    assert clock.call_count == 2
    assert visits == [2] * 10_000
    cursor.fetchone.assert_not_called()
    cursor.fetchmany.assert_not_called()
    context.collect.assert_called_once()
    context.disable.assert_called_once()
    connection.cursor.return_value.__exit__.assert_called_once()
    assert reporting.TASK_NAMES["row_to_dict"] in reporting.render([report], "c" * 40, 42)

    # Equality alone would accept True as the expected integer 1.
    rows[1].row._values[0] = True
    visits[:] = [0] * 10_000
    clock.reset_mock()
    context.reset_mock()
    cursor.reset_mock()
    connection.cursor.return_value.__exit__.reset_mock()
    with pytest.raises(AssertionError):
        benchmark_workloads.row_to_dict(connection, "#perf_test", context)
    assert clock.call_count == 2
    context.collect.assert_called_once()
    context.disable.assert_called_once()
    connection.cursor.return_value.__exit__.assert_called_once()

    context.reset_mock()
    connection.cursor.return_value.__exit__.reset_mock()
    cursor.fetchall.side_effect = RuntimeError("fetch failed")
    with pytest.raises(RuntimeError, match="fetch failed"):
        benchmark_workloads.row_to_dict(connection, "#perf_test", context)
    context.enable.assert_not_called()
    context.disable.assert_called_once()
    connection.cursor.return_value.__exit__.assert_called_once()


@pytest.mark.parametrize(
    ("batched", "problem"),
    (
        (False, "setup"),
        (True, "fetch"),
        (False, "output"),
        (True, "output-type"),
        (True, "missing"),
        (False, "warning"),
        (True, "collect"),
    ),
)
def test_output_converter_workload_rejects_invalid_results_and_restores(batched, problem):
    from mssql_python import SQL_WVARCHAR

    cursor = MagicMock()
    cursor.messages = [("01000", "unexpected")] if problem == "warning" else []
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    previous = lambda raw: raw
    connection.get_output_converter.return_value = previous
    context = MagicMock()
    context.collect.return_value = ({}, {})
    if problem == "setup":
        cursor.execute.side_effect = RuntimeError("setup failed")
    if problem == "collect":
        context.collect.side_effect = RuntimeError("collect failed")
    index = 0

    def fetch(size=10_000):
        nonlocal index
        if problem == "fetch":
            raise RuntimeError("fetch failed")
        converter = connection.add_output_converter.call_args.args[1]
        rows = []
        for i in range(index, min(index + size, 10_000)):
            raw = f"unicode_row_{i}".encode("utf-16le")
            converted = converter(raw)
            rows.append(
                (
                    float(i) if problem == "output-type" else i,
                    "wrong" if problem == "output" else converted,
                )
            )
        index += len(rows)
        return rows[1:] if problem == "missing" else rows

    cursor.fetchall.side_effect = fetch
    cursor.fetchmany.side_effect = fetch
    expected_error = RuntimeError if problem in ("setup", "fetch", "collect") else AssertionError
    with pytest.raises(expected_error):
        benchmark_workloads.output_converter_fetch(
            connection, "#perf_test", context, batched=batched
        )
    context.disable.assert_called_once()
    connection.add_output_converter.assert_called_with(SQL_WVARCHAR, previous)
    assert connection.add_output_converter.call_count == 2
    connection.remove_output_converter.assert_not_called()
    connection.clear_output_converters.assert_not_called()
    connection.cursor.return_value.__exit__.assert_called_once()


def test_scalar_fetchval_workload_times_only_fetch_and_reaches_eof(monkeypatch, report):
    monkeypatch.setattr("mssql_python.logging.logger", SimpleNamespace(is_debug_enabled=False))
    cursor = MagicMock()
    cursor.fetchval.side_effect = [*range(10_000), None]
    cursor.messages = []
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    context = MagicMock()
    context.collect.return_value = ({}, {})

    def clock():
        cursor.execute.assert_called_once_with(
            "SELECT TOP (10000) int_col FROM #perf_test ORDER BY id"
        )
        context.enable.assert_called_once()
        context.collect.assert_not_called()
        assert cursor.fetchval.call_count in (0, 10_001)
        return 1.1 if cursor.fetchval.call_count else 1.0

    monkeypatch.setattr(benchmark_workloads.time, "perf_counter", clock)
    result = benchmark_workloads.scalar_fetchval(connection, "#perf_test", context)
    assert result["wall_ms"] == pytest.approx(100)
    assert result["detail"] == "Rows: 10000; type: int; API: fetchval; debug: disabled"
    assert cursor.fetchval.call_count == 10_001
    cursor.fetchone.assert_not_called()
    cursor.fetchall.assert_not_called()
    cursor.fetchmany.assert_not_called()
    context.collect.assert_called_once()
    context.disable.assert_called_once()
    connection.cursor.return_value.__exit__.assert_called_once()
    assert reporting.TASK_NAMES["scalar_fetchval"] in reporting.render([report], "c" * 40, 42)


@pytest.mark.parametrize(
    "problem", ("wrong-value", "wrong-type", "missing", "extra", "warning", "error", "debug")
)
def test_scalar_fetchval_workload_rejects_invalid_measurements(monkeypatch, problem):
    monkeypatch.setattr(
        "mssql_python.logging.logger", SimpleNamespace(is_debug_enabled=problem == "debug")
    )
    values = [*range(10_000), None]
    cursor = MagicMock()
    cursor.messages = []
    if problem == "wrong-value":
        values[0] = -1
    elif problem == "wrong-type":
        values[0] = 0.0
    elif problem == "missing":
        values[0] = None
    elif problem == "extra":
        values[-1] = 10_000
    elif problem == "warning":
        cursor.messages = [("01000", "unexpected")]
    cursor.fetchval.side_effect = RuntimeError("fetch failed") if problem == "error" else values
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    context = MagicMock()
    context.collect.return_value = ({}, {})
    error = {"debug": ValueError, "error": RuntimeError}.get(problem, AssertionError)
    with pytest.raises(error):
        benchmark_workloads.scalar_fetchval(connection, "#perf_test", context)
    if problem == "debug":
        connection.cursor.assert_not_called()
        context.enable.assert_not_called()
    else:
        context.disable.assert_called_once()
        connection.cursor.return_value.__exit__.assert_called_once()


@pytest.mark.parametrize(
    "storage,encoding,text",
    [
        ("ascii", "ascii", "Abcd1234"),
        ("cp1252", "cp1252", "caf\u00e9 \u20ac\u00df!"),
        ("utf8", "utf-8", "A\u00e9\u4e2d\U0001f642Z\u6f22\u03a9!"),
        ("nvarchar", "utf-16le", "A\u00e9\u4e2d\U0001f642Z\u6f22\u03a9!"),
    ],
)
def test_text_conversion_workload_excludes_setup_and_validates_bytes(
    monkeypatch, report, storage, encoding, text
):
    from mssql_python import SQL_WCHAR

    expected = text * 32
    raw = expected.encode(encoding)
    cursor = MagicMock()
    cursor.fetchone.return_value = (len(raw), raw)
    cursor.fetchall.return_value = [(expected,) * 8] * 5000
    cursor.messages = []
    connection = MagicMock()
    connection.getdecoding.return_value = {"encoding": "utf-16le", "ctype": SQL_WCHAR}
    connection.cursor.return_value.__enter__.return_value = cursor
    context = MagicMock()
    context.collect.return_value = ({}, {})

    def clock():
        assert cursor.execute.call_count == 4
        cursor.fetchone.assert_called_once_with()
        context.enable.assert_called_once()
        context.collect.assert_not_called()
        return 1.1 if cursor.fetchall.called else 1.0

    monkeypatch.setattr(benchmark_workloads.time, "perf_counter", clock)
    result = benchmark_workloads.text_conversion_fetchall(connection, context, storage)
    assert result["wall_ms"] == pytest.approx(100)
    assert "payload chars: 256; fetch: UTF-16LE" in result["detail"]
    cursor.execute.assert_called_with("DROP TABLE #ci_text_conversion")
    context.disable.assert_called_once()
    context.collect.assert_called_once()
    name = f"text_conversion_{storage}_fetchall"
    assert reporting.TASK_NAMES[name] in reporting.render([report], "c" * 40, 42)


@pytest.mark.parametrize(
    "storage,encoding,text,size",
    [
        ("ascii", "ascii", "Abcd1234", "short"),
        ("cp1252", "cp1252", "caf\u00e9 \u20ac\u00df!", "full"),
        ("utf8", "utf-8", "A\u00e9\u4e2d\U0001f642Z\u6f22\u03a9!", "full"),
        ("nvarchar", "utf-16le", "A\u00e9\u4e2d\U0001f642Z\u6f22\u03a9!", "full"),
    ],
)
def test_text_payload_sweep_uses_stored_byte_limits(storage, encoding, text, size):
    from mssql_python import SQL_WCHAR

    expected = text * (1 if size == "short" else 8000 // len(text.encode(encoding)))
    raw = expected.encode(encoding)
    count = 5000 if size == "short" else 200
    cursor = MagicMock()
    cursor.fetchone.return_value = (len(raw), raw)
    cursor.fetchall.return_value = [(expected,) * 8] * count
    cursor.messages = []
    connection = MagicMock()
    connection.getdecoding.return_value = {"encoding": "utf-16le", "ctype": SQL_WCHAR}
    connection.cursor.return_value.__enter__.return_value = cursor
    context = MagicMock()
    context.collect.return_value = ({}, {})
    result = benchmark_workloads.text_conversion_fetchall(
        connection, context, storage, payload_size=size
    )
    assert f"Rows: {count};" in result["detail"]
    assert f"payload chars: {len(expected)};" in result["detail"]
    assert "AS nvarchar(max)" in cursor.execute.call_args_list[1].args[0]
    cursor.execute.assert_called_with("DROP TABLE #ci_text_conversion")


@pytest.mark.parametrize("sql_type", ["SQL_CHAR", "SQL_WCHAR"])
def test_text_conversion_rejects_mislabeled_fetch_encoding(sql_type):
    import mssql_python as ms

    connection = MagicMock()
    connection.getdecoding.side_effect = lambda value: (
        {"encoding": "utf-8", "ctype": ms.SQL_CHAR}
        if value == getattr(ms, sql_type)
        else {"encoding": "utf-16le", "ctype": ms.SQL_WCHAR}
    )
    with pytest.raises(ValueError, match="require UTF-16LE"):
        benchmark_workloads.text_conversion_fetchall(connection, MagicMock(), "utf8")
    connection.cursor.assert_not_called()


@pytest.mark.parametrize("integers", [False, True])
def test_narrow_controls_validate_all_rows_and_exclude_query(monkeypatch, integers):
    cursor = MagicMock()
    rows = [(index,) * 8 for index in range(200_000)] if integers else [("control",) * 8] * 200_000
    cursor.fetchall.return_value = rows
    cursor.messages = []
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    context = MagicMock()
    context.collect.return_value = ({}, {})

    def clock():
        cursor.execute.assert_called_once()
        context.enable.assert_called_once()
        context.collect.assert_not_called()
        return 1.1 if cursor.fetchall.called else 1.0

    monkeypatch.setattr(benchmark_workloads.time, "perf_counter", clock)
    result = benchmark_workloads.narrow_fetchall_control(connection, context, integers=integers)
    assert result["wall_ms"] == pytest.approx(100)
    assert "Rows: 200000; columns: 8;" in result["detail"]
    rows[-1] = ("wrong",) * 8
    cursor.execute.reset_mock()
    cursor.fetchall.reset_mock()
    context.reset_mock()
    with pytest.raises(AssertionError):
        benchmark_workloads.narrow_fetchall_control(connection, context, integers=integers)


@pytest.mark.parametrize("problem", ("stored-bytes", "truncated", "wrong-type", "count", "error"))
def test_text_conversion_workload_rejects_invalid_conversion_and_cleans_up(problem):
    from mssql_python import SQL_WCHAR

    expected = "A\u00e9\u4e2d\U0001f642Z\u6f22\u03a9!" * 32
    raw = expected.encode("utf-8")
    cursor = MagicMock()
    cursor.fetchone.return_value = (len(raw), raw)
    cursor.fetchall.return_value = [(expected,) * 8] * 5000
    cursor.messages = []
    if problem == "stored-bytes":
        cursor.fetchone.return_value = (len(raw), b"wrong")
    elif problem == "truncated":
        cursor.fetchall.return_value[-1] = (expected[:-1],) * 8
    elif problem == "wrong-type":
        cursor.fetchall.return_value[-1] = (raw,) * 8
    elif problem == "count":
        cursor.fetchall.return_value.pop()
    else:
        cursor.fetchall.side_effect = RuntimeError("fetch failed")
    connection = MagicMock()
    connection.getdecoding.return_value = {"encoding": "utf-16le", "ctype": SQL_WCHAR}
    connection.cursor.return_value.__enter__.return_value = cursor
    context = MagicMock()
    context.collect.return_value = ({}, {})
    with pytest.raises(RuntimeError if problem == "error" else AssertionError):
        benchmark_workloads.text_conversion_fetchall(connection, context, "utf8")
    cursor.execute.assert_called_with("DROP TABLE #ci_text_conversion")
    context.disable.assert_called_once()
    if problem == "stored-bytes":
        context.enable.assert_not_called()


def test_lob_workload_validates_payload_and_times_only_fetch(monkeypatch):
    size = 256 * 1024
    expected = "x" * size
    cursor = MagicMock()
    cursor.fetchall.return_value = [(expected,)]
    cursor.messages = []
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    context = MagicMock()
    context.collect.return_value = ({}, {})

    def enable():
        cursor.execute.assert_called_once()
        cursor.fetchall.assert_not_called()

    context.enable.side_effect = enable
    monkeypatch.setattr(benchmark_workloads.time, "perf_counter", MagicMock(side_effect=[1, 1.1]))
    result = benchmark_workloads.lob_fetch(connection, context)
    assert "(MAX)" in cursor.execute.call_args.args[0]
    assert result["wall_ms"] == pytest.approx(100)
    assert result["detail"] == f"Rows: 1; type: varchar; payload bytes: {size}; API: fetchall"
    cursor.fetchall.assert_called_once_with()
    cursor.fetchone.assert_not_called()
    cursor.fetchmany.assert_not_called()
    context.collect.assert_called_once()
    context.disable.assert_called_once()


@pytest.mark.parametrize(
    "problem", ("truncated", "wrong-type", "missing", "extra", "warning", "error")
)
def test_lob_workload_rejects_invalid_results_and_always_disables(problem):
    cursor = MagicMock()
    cursor.fetchall.return_value = [("x" * 262144,)]
    cursor.messages = []
    if problem == "truncated":
        cursor.fetchall.return_value = [("x" * 262143,)]
    elif problem == "wrong-type":
        cursor.fetchall.return_value = [(b"x" * 262144,)]
    elif problem == "missing":
        cursor.fetchall.return_value = []
    elif problem == "extra":
        cursor.fetchall.return_value *= 2
    elif problem == "warning":
        cursor.messages = [("01000", "unexpected")]
    else:
        cursor.fetchall.side_effect = RuntimeError("fetch failed")
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    context = MagicMock()
    context.collect.return_value = ({}, {})
    with pytest.raises(RuntimeError if problem == "error" else AssertionError):
        benchmark_workloads.lob_fetch(connection, context)
    context.disable.assert_called_once()


def test_query_workload_executes_and_collects(monkeypatch):
    cursor = MagicMock()
    cursor.fetchall.return_value = [(1,), (2,)]
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    context = MagicMock()
    context.collect.return_value = ({"cpp": {}}, {"py": {}})
    monkeypatch.setattr(benchmark_workloads.time, "perf_counter", MagicMock(side_effect=[1, 1.1]))
    result = benchmark_workloads.query(connection, context, "SELECT 1")
    cursor.execute.assert_called_once_with("SELECT 1")
    assert result["detail"] == "Rows: 2"
    context.enable.assert_called_once()
    context.disable.assert_called_once()


@pytest.mark.parametrize("named", [False, True])
def test_parameter_workload_executes_both_binding_forms(named):
    cursor = MagicMock()
    cursor.fetchone.side_effect = [(value,) for value in range(100)]
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    context = MagicMock()
    context.collect.return_value = ({}, {})
    result = benchmark_workloads.parameter_execution(connection, context, named=named)
    expected = ("SELECT %(value)s", {"value": 0}) if named else ("SELECT ?", (0,))
    assert cursor.execute.call_args_list[0].args == expected
    assert cursor.execute.call_count == 100
    assert result["detail"] == "Rows: 100"
    context.disable.assert_called_once()


@pytest.mark.parametrize("input_sizes", [False, True])
def test_legacy_insert_workload_executes_both_variants(input_sizes):
    cursor = MagicMock()
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    context = MagicMock()
    context.collect.return_value = ({}, {})
    result = benchmark_workloads.legacy_insertmany(connection, context, input_sizes=input_sizes)
    assert cursor.execute.call_count == 101
    assert cursor.setinputsizes.call_count == (100 if input_sizes else 0)
    assert result["detail"] == "Rows: 100000"
    connection.rollback.assert_called_once()
    context.disable.assert_called_once()


def test_short_measurements_warm_inside_worker_and_retain_raw_repetitions(monkeypatch):
    monkeypatch.setitem(benchmark_workloads.MEASUREMENT_REPEATS, "select", 2)

    def sample(wall, calls, total):
        return dict(
            wall_ms=wall,
            cpp={"ddbc::query": dict(calls=calls, total_us=total, min_us=100, max_us=200)},
            py={},
            detail="Rows: 100",
        )

    profiler = MagicMock()
    profiler.run.side_effect = [
        [sample(1000, 1000, 100000)],
        [sample(4, 2, 400)],
        [sample(8, 3, 600)],
    ]
    result = controller.measure_scenario(profiler, "select")
    assert profiler.run.call_count == 3
    assert result["warmups"] == 1 and result["repetitions"] == 2
    assert result["wall_samples_ms"] == [4, 8] and result["wall_ms"] == 6
    assert result["cpp"]["ddbc::query"] == dict(calls=5, total_us=1000, min_us=100, max_us=200)
    assert result["work"] == "Rows: 100"


def test_connection_measurement_remains_cold_and_single_pass():
    profiler = MagicMock()
    profiler.run.return_value = [
        dict(
            wall_ms=10,
            cpp={"ddbc::connect": dict(calls=1, total_us=1, min_us=1, max_us=1)},
            py={},
        )
    ]
    result = controller.measure_scenario(profiler, "connect")
    profiler.run.assert_called_once_with("connect")
    assert result["warmups"] == 0 and result["repetitions"] == 1
    assert result["work"] == "Connection: 1"


def test_long_task_remains_single_pass():
    profiler = MagicMock()
    profiler.run.return_value = [
        dict(
            wall_ms=3000,
            cpp={"ddbc::fetch": dict(calls=1, total_us=1, min_us=1, max_us=1)},
            py={},
            detail="Rows: 1200000",
        )
    ]
    result = controller.measure_scenario(profiler, "fetch_1_2m")
    profiler.run.assert_called_once_with("fetch_1_2m")
    assert result["warmups"] == 0 and result["repetitions"] == 1
    assert result["wall_ms"] == 3000 and result["wall_samples_ms"] == [3000]


def test_in_process_warmup_failure_is_not_hidden():
    profiler = MagicMock()
    profiler.run.side_effect = RuntimeError("warmup failed")
    with pytest.raises(RuntimeError, match="warmup failed"):
        controller.measure_scenario(profiler, "select")
    profiler.run.assert_called_once()


def test_repeated_workload_cannot_change_after_warmup(monkeypatch):
    monkeypatch.setitem(benchmark_workloads.MEASUREMENT_REPEATS, "select", 2)
    profiler = MagicMock()
    profiler.run.side_effect = [
        [
            dict(
                wall_ms=1,
                cpp={"ddbc::query": dict(calls=1, total_us=1, min_us=1, max_us=1)},
                py={},
                detail=f"Rows: {rows}",
            )
        ]
        for rows in (100, 200)
    ]
    with pytest.raises(RuntimeError, match="Workload changed"):
        controller.measure_scenario(profiler, "select")


@pytest.mark.parametrize("fail", [False, True])
def test_worker_checkpoints_completed_and_active_scenarios(tmp_path, monkeypatch, capsys, fail):
    output = tmp_path / "base-0.json"
    result = dict(
        wall_ms=10.0,
        cpp={"ddbc::run": dict(calls=1, total_us=1, min_us=1, max_us=1)},
        py={},
        detail="Rows: 10",
    )
    profiler = MagicMock()
    profiler.__enter__.return_value = profiler
    profiler._conn.cursor.return_value.__enter__.return_value.fetchone.return_value = ("16.0",)

    def run(name):
        partial = json.loads(output.read_text())
        assert partial["active_scenario"] == name
        if name == "second":
            assert set(partial["scenarios"]) == {"row_to_dict"}
            if fail:
                raise RuntimeError("workload failure")
        return [dict(result, cpp={}) if name == "row_to_dict" else result]

    profiler.run.side_effect = run
    core = SimpleNamespace(Profiler=lambda: profiler)
    workloads = SimpleNamespace(registry=lambda: {"row_to_dict": None, "second": None})
    monkeypatch.setattr(controller, "check_build", lambda *a, **kw: None)
    monkeypatch.setattr(controller, "load_suite", lambda: (core, workloads))
    args = SimpleNamespace(source_root=tmp_path, scenarios=None, output=output)
    if fail:
        with pytest.raises(RuntimeError, match="workload failure"):
            controller.worker(args)
        assert json.loads(output.read_text())["active_scenario"] == "second"
    else:
        controller.worker(args)
        final = json.loads(output.read_text())
        assert final["environment"]["sql_version"] == "16.0"
        assert set(final["scenarios"]) == {"row_to_dict", "second"}
        assert final["scenarios"]["row_to_dict"]["cpp"] == {}
        assert "active_scenario" not in final
    assert "Starting scenario: second" in capsys.readouterr().out
    profiler.__exit__.assert_called_once()
    if not fail:
        profiler.run.side_effect = None
        for name, cpp, error in (
            ("second", {}, RuntimeError),
            ("row_to_dict", None, RuntimeError),
            ("row_to_dict", [], ValueError),
            ("row_to_dict", {"ddbc::run": {"calls": 0}}, ValueError),
        ):
            args.scenarios = [name]
            profiler.run.return_value = [dict(result, cpp=cpp)]
            with pytest.raises(error):
                controller.worker(args)
            partial = json.loads(output.read_text())
            assert partial["active_scenario"] == name
            assert partial["scenarios"] == {}
        args.scenarios = ["row_to_dict"]
        profiler.run.return_value = [dict(result, cpp={}, py=None)]
        with pytest.raises(RuntimeError, match="was skipped"):
            controller.worker(args)


def test_measure_timeout_retains_partial_results_and_log(tmp_path, monkeypatch):
    output = tmp_path / "base-0.json"
    output.write_text('{"stale": true}')

    def timeout(command, **kwargs):
        assert not output.exists()
        assert command[1] == "-u"
        assert kwargs["timeout"] == 3
        output.write_text('{"status":"running","active_scenario":"fetchone"}')
        kwargs["stdout"].write("Starting scenario: fetchone\n")
        raise subprocess.TimeoutExpired(command, 3)

    monkeypatch.setattr(controller.subprocess, "run", timeout)
    with pytest.raises(subprocess.TimeoutExpired):
        controller.measure(tmp_path, output, ["fetchone"], timeout=3)
    assert json.loads(output.read_text())["active_scenario"] == "fetchone"
    assert "Starting scenario: fetchone" in output.with_suffix(".log").read_text()


@pytest.mark.skipif(os.name == "nt", reason="exercises POSIX process groups")
def test_build_timeout_terminates_descendants(tmp_path, monkeypatch):
    pybind = tmp_path / "mssql_python/pybind"
    pybind.mkdir(parents=True)
    pid_file = tmp_path / "descendant.pid"
    monkeypatch.setenv("DESCENDANT_PID", str(pid_file))
    (pybind / "build.sh").write_text(
        "#!/usr/bin/env bash\n"
        f'"{sys.executable}" -c "import time; time.sleep(60)" &\n'
        'echo "$!" > "$DESCENDANT_PID"\n'
        "wait\n",
        encoding="utf-8",
    )

    descendant = None
    try:
        with pytest.raises(subprocess.TimeoutExpired):
            controller.build(tmp_path, tmp_path / "build.log", timeout=1)
        descendant = int(pid_file.read_text(encoding="utf-8"))
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            try:
                os.kill(descendant, 0)
            except ProcessLookupError:
                break
            stat = Path(f"/proc/{descendant}/stat")
            if stat.is_file() and stat.read_text(encoding="utf-8").split()[2] == "Z":
                break
            time.sleep(0.05)
        else:
            pytest.fail("build descendant survived timeout cleanup")
    finally:
        if descendant is not None:
            try:
                os.kill(descendant, signal.SIGKILL)
            except ProcessLookupError:
                pass


def test_windows_process_tree_cleanup_uses_taskkill(monkeypatch):
    process = MagicMock(pid=123)
    taskkill = MagicMock(return_value=subprocess.CompletedProcess([], 0, ""))
    monkeypatch.setattr(controller, "WINDOWS", True)
    monkeypatch.setattr(controller.subprocess, "run", taskkill)
    controller.terminate_process_tree(process)
    taskkill.assert_called_once_with(
        ["taskkill", "/PID", "123", "/T", "/F"],
        capture_output=True,
        text=True,
    )
    process.wait.assert_called_once_with(timeout=5)


def test_windows_process_tree_cleanup_accepts_already_exited_process(monkeypatch):
    process = MagicMock(pid=123)
    process.poll.return_value = 0
    monkeypatch.setattr(controller, "WINDOWS", True)
    monkeypatch.setattr(
        controller.subprocess,
        "run",
        MagicMock(return_value=subprocess.CompletedProcess([], 128, "", "not found")),
    )
    controller.terminate_process_tree(process)
    process.kill.assert_not_called()


def test_overall_budget_caps_build_and_worker_time(monkeypatch):
    monkeypatch.setattr(controller.time, "monotonic", lambda: 100)
    assert controller.remaining(110, controller.WORKER_TIMEOUT) == 10
    assert controller.remaining(1000, 60) == 60
    with pytest.raises(TimeoutError, match="overall"):
        controller.remaining(100, controller.WORKER_TIMEOUT)


@pytest.mark.parametrize("scenarios,status", [(None, "complete"), (["select"], "incomplete")])
def test_full_sample_budget_fits_slow_hosted_workers(
    report, tmp_path, monkeypatch, scenarios, status
):
    # Run 174385 completed workers in 169-285s. Budget twelve five-minute
    # passes plus the full base-build/preflight allowance, not just measured pairs.
    clock = [0]
    measured = []
    monkeypatch.setattr(controller.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(controller, "resolve_revisions", lambda *a: ("a" * 40, "b" * 40))
    monkeypatch.setattr(controller, "git", lambda *a: "b" * 40)
    monkeypatch.setattr(controller, "checkout", lambda *a: None)
    monkeypatch.setenv("BUILD_BUILDID", "42")
    monkeypatch.setenv("SYSTEM_PULLREQUEST_SOURCECOMMITID", "c" * 40)

    def build(path, log, timeout):
        assert timeout >= 900
        clock[0] += 900

    def preflight(command, **kwargs):
        assert command[1:3] == ["-m", "eng.profiler_benchmarks.controller"]
        assert "--check-build" in command and kwargs["timeout"] == 60
        clock[0] += 60

    def measure(path, output, scenarios, timeout):
        assert scenarios == args.scenarios
        if timeout < 300:
            raise subprocess.TimeoutExpired("hosted worker replay", timeout)
        clock[0] += 300
        measured.append(output.name)
        return copy.deepcopy(report["pairs"][0]["base"])

    monkeypatch.setattr(controller, "build", build)
    monkeypatch.setattr(controller.subprocess, "run", preflight)
    monkeypatch.setattr(controller, "measure", measure)
    args = SimpleNamespace(
        base=None,
        candidate="HEAD",
        output=tmp_path,
        leg=report["leg"],
        samples=5,
        warmups=1,
        reuse_candidate=True,
        scenarios=scenarios,
    )
    controller.run(args)
    result = reporting.validate(json.loads((tmp_path / "report.json").read_text()))
    assert result["status"] == status and len(result["pairs"]) == 5
    assert measured == [
        f"{side}-{index}.json"
        for index in range(6)
        for side in (("base", "candidate") if index % 2 == 0 else ("candidate", "base"))
    ]
    assert clock[0] == 76 * 60
    assert clock[0] < controller.BENCHMARK_TIMEOUT


def test_ci_deadlines_include_setup_queueing_and_publication():
    pipeline = (ROOT / "eng/pipelines/pr-validation-pipeline.yml").read_text(encoding="utf-8")
    for job in ("PytestOnLinux",):
        section = pipeline.split(f"- job: {job}\n", 1)[1].split("\n- job:", 1)[0]
        job_minutes = int(re.search(r"^  timeoutInMinutes: (\d+)$", section, re.M)[1])
        benchmark_step = section.split(
            "python -m eng.profiler_benchmarks.controller --reuse-candidate", 1
        )[1]
        step_minutes = int(re.search(r"^    timeoutInMinutes: (\d+)$", benchmark_step, re.M)[1])
        assert step_minutes * 60 >= controller.BENCHMARK_TIMEOUT + 10 * 60
        assert job_minutes >= step_minutes + 60
        assert publisher.WAIT_MINUTES >= job_minutes + 60
    workflow = (ROOT / ".github/workflows/pr-profiler-report.yml").read_text(encoding="utf-8")
    workflow_minutes = int(re.search(r"timeout-minutes: (\d+)", workflow)[1])
    assert workflow_minutes >= publisher.WAIT_MINUTES + 10
    assert controller.LOCAL_BENCHMARK_TIMEOUT >= (
        2 * 15 * 60 + 2 * (5 + 1) * controller.WORKER_TIMEOUT
    )


def test_unix_profiler_step_does_not_put_database_password_on_command_line():
    pipeline = (ROOT / "eng/pipelines/pr-validation-pipeline.yml").read_text(encoding="utf-8")
    benchmark = pipeline.split("# Run Unix performance benchmarks on Ubuntu", 1)[1]
    benchmark = benchmark.split("displayName: 'Compare profiling builds", 1)[0]
    assert "-e DB_PASSWORD \\" in benchmark
    assert "Pwd=$(DB_PASSWORD)" not in benchmark
    assert "Pwd=$DB_PASSWORD" in benchmark


def test_build_check_rejects_foreign_provider_and_enabled_recording(tmp_path, monkeypatch):
    native = SimpleNamespace(
        __file__=str(tmp_path / "binding.so"), profiling=SimpleNamespace(is_enabled=lambda: False)
    )
    timer = SimpleNamespace(is_enabled=lambda: False)
    package = SimpleNamespace(
        __file__=str(tmp_path / "mssql_python/__init__.py"), ddbc_bindings=native, perf_timer=timer
    )
    provider = SimpleNamespace(__file__=str(tmp_path / "mssql_python_odbc/__init__.py"))
    monkeypatch.setitem(sys.modules, "mssql_python", package)
    monkeypatch.setitem(sys.modules, "mssql_python_odbc", provider)
    monkeypatch.setattr(sys, "path", sys.path[:])
    controller.check_build(tmp_path, True)
    provider.__file__ = str(tmp_path.parent / "candidate-provider/__init__.py")
    with pytest.raises(RuntimeError, match="outside"):
        controller.check_build(tmp_path, True)
    provider.__file__ = str(tmp_path / "provider/__init__.py")
    timer.is_enabled = lambda: True
    with pytest.raises(RuntimeError, match="recording OFF"):
        controller.check_build(tmp_path, True)


def test_head_moving_while_listing_comments_prevents_publish(monkeypatch):
    calls = []
    reads = 0

    def api(path, **kwargs):
        nonlocal reads
        calls.append((path, kwargs))
        assert not kwargs, "No write allowed after head moved"
        if path.startswith("pulls/"):
            reads += 1
            return {"state": "open", "head": {"sha": "old" if reads == 1 else "new"}}
        return []

    monkeypatch.setattr(publisher, "github", api)
    publisher.publish(1, "old", "data")
    assert reads == 2 and len(calls) == 3


def test_head_moving_before_write_supersedes_unchanged_pending_comment(monkeypatch):
    calls = []
    reads = 0

    def api(path, **kwargs):
        nonlocal reads
        calls.append((path, kwargs))
        if path.startswith("pulls/"):
            reads += 1
            return {
                "state": "open",
                "head": {"sha": "head" if reads == 1 else "new-head"},
                "base": {"sha": "base"},
            }
        if path == "issues/comments/42" and not kwargs:
            return {"id": 42, "body": publisher.pending_message("head")}
        if path.startswith("issues/") and "comments" in path:
            return [
                {
                    "id": 42,
                    "user": {"login": "github-actions[bot]"},
                    "body": publisher.pending_message("head"),
                }
            ]
        return {}

    monkeypatch.setattr(publisher, "github", api)
    publisher.publish(1, "head", "normal report", "base")
    writes = [
        kwargs["data"]["body"] for path, kwargs in calls if path == "issues/comments/42" and kwargs
    ]
    assert len(writes) == 1 and "Performance assessment superseded" in writes[0]


def test_base_moving_while_listing_comments_prevents_publish(monkeypatch):
    calls = []
    reads = 0

    def api(path, **kwargs):
        nonlocal reads
        calls.append((path, kwargs))
        assert not kwargs, "No write allowed after base moved"
        if path.startswith("pulls/"):
            reads += 1
            return {
                "state": "open",
                "head": {"sha": "head"},
                "base": {"sha": "base" if reads == 1 else "new-base"},
            }
        return []

    monkeypatch.setattr(publisher, "github", api)
    publisher.publish(1, "head", "data", "base")
    assert reads == 2 and len(calls) == 3


def test_abandoned_while_listing_comments_replaces_pending_with_terminal_state(monkeypatch):
    calls = []
    reads = 0

    def api(path, **kwargs):
        nonlocal reads
        calls.append((path, kwargs))
        if path.startswith("pulls/"):
            reads += 1
            return {
                "state": "open" if reads == 1 else "closed",
                "merged": False,
                "head": {"sha": "head"},
                "base": {"sha": "base"},
            }
        if path == "issues/comments/42" and not kwargs:
            return {"id": 42, "body": publisher.pending_message("head")}
        if path.startswith("issues/") and "comments" in path:
            return [
                {
                    "id": 42,
                    "user": {"login": "github-actions[bot]"},
                    "body": publisher.pending_message("head"),
                }
            ]
        return {}

    monkeypatch.setattr(publisher, "github", api)
    publisher.publish(1, "head", "normal report", "base")
    writes = [
        kwargs["data"]["body"] for path, kwargs in calls if path == "issues/comments/42" and kwargs
    ]
    assert len(writes) == 1 and "Pull request closed before assessment completed" in writes[0]


def test_abandoned_after_comment_write_is_immediately_terminalized(monkeypatch):
    calls = []
    reads = 0

    def api(path, **kwargs):
        nonlocal reads
        calls.append((path, kwargs))
        if path.startswith("pulls/"):
            reads += 1
            return {
                "state": "open" if reads < 3 else "closed",
                "merged": False,
                "head": {"sha": "head"},
                "base": {"sha": "base"},
            }
        if path.startswith("issues/") and "comments" in path:
            return [
                {
                    "id": 42,
                    "user": {"login": "github-actions[bot]"},
                    "body": publisher.pending_message("head"),
                }
            ]
        return {}

    monkeypatch.setattr(publisher, "github", api)
    publisher.publish(1, "head", "normal report", "base")
    writes = [kwargs["data"]["body"] for path, kwargs in calls if path == "issues/comments/42"]
    assert writes[0] == "normal report"
    assert "Pull request closed before assessment completed" in writes[1]


def test_head_change_after_comment_write_supersedes_only_unchanged_body(monkeypatch):
    calls = []
    reads = 0

    def api(path, **kwargs):
        nonlocal reads
        calls.append((path, kwargs))
        if path.startswith("pulls/"):
            reads += 1
            return {
                "state": "open",
                "head": {"sha": "head" if reads < 3 else "new-head"},
                "base": {"sha": "base"},
            }
        if path == "issues/comments/42" and not kwargs:
            return {"id": 42, "body": "normal report"}
        if path.startswith("issues/") and "comments" in path:
            return [
                {
                    "id": 42,
                    "user": {"login": "github-actions[bot]"},
                    "body": publisher.pending_message("head"),
                }
            ]
        return {}

    monkeypatch.setattr(publisher, "github", api)
    publisher.publish(1, "head", "normal report", "base")
    writes = [
        kwargs["data"]["body"] for path, kwargs in calls if path == "issues/comments/42" and kwargs
    ]
    assert writes[0] == "normal report"
    assert "Performance assessment superseded" in writes[1]


@pytest.mark.parametrize(
    "corrupt",
    [
        None,
        "zip",
        "timeout",
        "scenarios",
        "base",
        "provenance",
        "recursion",
        "deflate",
        "delayed",
    ],
)
def test_publisher_renders_validated_artifact_and_marks_missing_legs(report, monkeypatch, corrupt):
    posted = []
    linux_2025 = set_leg(report, "Linux-SQL2025")
    if corrupt == "scenarios":
        report["pairs"][0]["candidate"]["scenarios"] = list(reporting.CASES)
    data = {
        "Linux-SQL2025": zip_data([("report.json", json.dumps(linux_2025))]),
        "Linux-SQL2022": (
            b"invalid ZIP"
            if corrupt == "zip"
            else zip_data(
                [
                    (
                        "report.json",
                        (
                            "[" * 2000 + "0" + "]" * 2000
                            if corrupt == "recursion"
                            else json.dumps(report)
                        ),
                    )
                ]
            )
        ),
    }
    build = ado_build()
    if corrupt == "provenance":
        del build["sourceVersion"]
    artifacts = [
        {
            "name": "profiler-" + leg,
            "resource": {"downloadUrl": "https://dev.azure.com/" + leg},
        }
        for leg in data
    ]
    artifact_responses = [[], artifacts] if corrupt == "delayed" else [artifacts]
    clock = [0]

    def api(url):
        if "/artifacts?" not in url:
            return {"value": [build]}
        response = (
            artifact_responses.pop(0) if len(artifact_responses) > 1 else artifact_responses[0]
        )
        return {"value": response}

    monkeypatch.setattr(
        publisher, "publish", lambda number, head, body, base=None: posted.append(body)
    )
    monkeypatch.setattr(
        publisher,
        "github",
        pr_topology(base="e" * 40, merge_base="a" * 40) if corrupt == "base" else pr_topology(),
    )
    monkeypatch.setattr(publisher, "api", api)

    def fetch(url, **kwargs):
        leg = url.rsplit("/", 1)[-1]
        if corrupt == "timeout" and leg == "Linux-SQL2022":
            raise TimeoutError("timed out")
        return data[leg]

    monkeypatch.setattr(publisher, "fetch", fetch)
    if corrupt == "deflate":
        artifact_report = reporting.artifact_report

        def corrupt_deflate(raw):
            if raw == data["Linux-SQL2022"]:
                raise zlib.error("corrupt deflate stream")
            return artifact_report(raw)

        monkeypatch.setattr(reporting, "artifact_report", corrupt_deflate)
    monkeypatch.setattr(publisher.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        publisher.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds)
    )
    publisher.run(123, "c" * 40, 4)
    assert len(posted) == 2
    assert posted[0].startswith(reporting.MARKER)
    if corrupt in ("base", "provenance"):
        assert "Build provenance validation failed" in posted[1]
        return
    if corrupt in ("zip", "timeout", "scenarios", "recursion", "deflate"):
        assert "### Unix / SQL Server 2025" in posted[1]
        assert reporting.escape("Linux-SQL2022 (invalid artifact)") in posted[1]
        assert "Unavailable: Unix / SQL Server 2022 (invalid artifact)." in posted[1]
        assert (
            posted[1].count(f"{len(reporting.CASES)} database tasks consistently slowed down") == 1
        )
    else:
        assert "**Coverage:** 2 of 2 environments completed." in posted[1]
        assert "### Unix / SQL Server 2022" in posted[1]
        assert "### Unix / SQL Server 2025" in posted[1]
        assert (
            posted[1].count(f"{len(reporting.CASES)} database tasks consistently slowed down") == 1
        )


def test_publisher_waits_for_newer_run_after_exact_head_build_is_canceled(report, monkeypatch):
    canceled = ado_build(id=41, result="canceled")
    replacement = {**canceled, "id": 42, "result": "failed"}
    builds = [[canceled], [replacement]]
    posted = []
    clock = [0]

    def api(url):
        if "/builds?" in url:
            return {"value": builds.pop(0) if len(builds) > 1 else builds[0]}
        return {"value": []}

    monkeypatch.setattr(publisher, "api", api)
    monkeypatch.setattr(publisher, "github", pr_topology())
    monkeypatch.setattr(
        publisher, "publish", lambda number, head, body, base=None: posted.append(body)
    )
    monkeypatch.setattr(publisher.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        publisher.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds)
    )
    publisher.run(123, "c" * 40, 4)
    assert clock[0] == 150
    assert len(posted) == 2
    assert "buildId=42" in posted[1]


def test_publisher_ignores_cancelling_build_artifacts_and_uses_replacement(monkeypatch):
    posted = []
    clock = [0]
    cancelling = ado_build(id=41, status="cancelling", result=None)
    replacement = ado_build(id=42, status="inProgress", result=None)
    builds = [[cancelling], [replacement]]
    artifacts = [
        {"name": "profiler-" + leg, "resource": {"downloadUrl": "https://dev.azure.com/" + leg}}
        for leg in reporting.LEGS
    ]

    def api(url):
        if "/builds?" in url:
            return {"value": builds.pop(0) if len(builds) > 1 else builds[0]}
        return {"value": artifacts}

    monkeypatch.setattr(publisher, "api", api)
    monkeypatch.setattr(publisher, "github", pr_topology())
    monkeypatch.setattr(
        publisher, "publish", lambda number, head, body, base=None: posted.append(body)
    )
    monkeypatch.setattr(
        reporting, "assess", lambda evidence, *args: f"buildId={evidence.build['id']}"
    )
    monkeypatch.setattr(publisher.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        publisher.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds)
    )
    publisher.run(123, "c" * 40, 4)
    assert clock[0] == 30
    assert posted[-1] == "buildId=42"


def test_publisher_restarts_artifact_grace_when_completed_build_resumes(monkeypatch):
    posted = []
    clock = [0]
    builds = [
        ado_build(),
        ado_build(status="inProgress", result=None),
        ado_build(),
    ]
    artifacts = [
        {
            "name": "profiler-Linux-SQL2022",
            "resource": {"downloadUrl": "https://dev.azure.com/Linux-SQL2022"},
        }
    ]

    def api(url):
        if "/builds?" in url:
            return {"value": [builds.pop(0) if len(builds) > 1 else builds[0]]}
        return {"value": artifacts}

    monkeypatch.setattr(publisher, "api", api)
    monkeypatch.setattr(publisher, "github", pr_topology())
    monkeypatch.setattr(
        publisher, "publish", lambda number, head, body, base=None: posted.append(body)
    )
    monkeypatch.setattr(reporting, "assess", lambda *args: "partial report")
    monkeypatch.setattr(publisher.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        publisher.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds)
    )
    publisher.run(123, "c" * 40, 2)
    assert clock[0] == 180
    assert posted[-1] == "partial report"


@pytest.mark.parametrize("result", [None, "unknown"])
def test_publisher_rejects_unsupported_completed_results(monkeypatch, result):
    posted = []
    build = ado_build(result=result)

    def api(url):
        assert "/builds?" in url, "Unsupported builds must not query artifacts"
        return {"value": [build]}

    monkeypatch.setattr(publisher, "api", api)
    monkeypatch.setattr(publisher, "github", pr_topology())
    monkeypatch.setattr(
        publisher, "publish", lambda number, head, body, base=None: posted.append(body)
    )
    publisher.run(123, "c" * 40, 1)
    assert len(posted) == 2
    assert "unsupported result" in posted[1]


@pytest.mark.parametrize("status", [None, "notStarted", "inProgress"])
def test_publisher_deadline_finishes_with_terminal_comment(monkeypatch, status):
    posted = []
    clock = [0]
    build = ado_build(status=status, result=None)

    def github(path):
        return pr_topology()(path)

    def api(url):
        if "/builds?" in url:
            return {"value": [] if status is None else [build]}
        return {"value": []}

    def sleep(seconds):
        clock[0] += seconds

    monkeypatch.setattr(publisher.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(publisher.time, "sleep", sleep)
    monkeypatch.setattr(publisher, "github", github)
    monkeypatch.setattr(publisher, "api", api)
    monkeypatch.setattr(
        publisher, "publish", lambda number, head, body, base=None: posted.append(body)
    )
    publisher.run(123, "c" * 40, 1)
    assert clock[0] == 60 and len(posted) == 2
    assert "Performance assessment pending" in posted[0]
    assert "Performance assessment pending" not in posted[1]
    assert "Performance could not be assessed" in posted[1]


def test_publisher_retries_transient_polling_failures_before_finalizing(monkeypatch):
    posted = []
    clock = [0]
    responses = iter((URLError("temporary"), ValueError("bad JSON"), {"value": []}))
    monkeypatch.setattr(
        publisher, "publish", lambda number, head, body, base=None: posted.append(body)
    )
    monkeypatch.setattr(publisher, "github", pr_topology())
    monkeypatch.setattr(publisher, "api", lambda url: next(responses))
    monkeypatch.setattr(publisher.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        publisher.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds)
    )
    publisher.run(123, "c" * 40, 1)
    assert clock[0] == 60
    assert len(posted) == 2
    assert "Performance could not be assessed" in posted[1]


def test_publisher_bounds_consecutive_artifact_service_failures(monkeypatch):
    posted = []
    clock = [0]

    def api(url):
        if "/artifacts?" in url:
            raise URLError("temporary")
        return {"value": [ado_build(status="inProgress", result=None)]}

    monkeypatch.setattr(publisher, "api", api)
    monkeypatch.setattr(publisher, "github", pr_topology())
    monkeypatch.setattr(
        publisher, "publish", lambda number, head, body, base=None: posted.append(body)
    )
    monkeypatch.setattr(publisher.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        publisher.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds)
    )
    publisher.run(123, "c" * 40, 10)
    assert clock[0] == 120
    assert "Performance data services failed repeatedly" in posted[-1]


def test_publisher_retries_malformed_pr_and_artifact_responses(monkeypatch):
    posted = []
    clock = [0]
    prs = iter(({}, pr_topology()("pulls/123")))
    monkeypatch.setattr(
        publisher, "publish", lambda number, head, body, base=None: posted.append(body)
    )
    monkeypatch.setattr(publisher, "github", lambda path: next(prs))
    monkeypatch.setattr(publisher, "api", lambda url: {"value": []})
    monkeypatch.setattr(publisher.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        publisher.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds)
    )
    publisher.run(123, "c" * 40, 1)
    assert len(posted) == 2 and "Performance could not be assessed" in posted[1]
    with pytest.raises(ValueError, match="artifact list"):
        publisher.artifact_items({"value": [None]})
    with pytest.raises(ValueError, match="build list"):
        publisher.build_items({"value": [{}]})
    malformed = ado_build()
    malformed["repository"]["id"] = None
    with pytest.raises(ValueError, match="build list"):
        publisher.build_items({"value": [malformed]})


def test_artifact_polling_uses_remaining_publication_budget(monkeypatch):
    posted = []
    clock = [0]
    build = ado_build(status="inProgress", result=None)
    artifacts = [
        {"name": "profiler-" + leg, "resource": {"downloadUrl": "https://dev.azure.com/" + leg}}
        for leg in reporting.LEGS
    ]
    artifact_responses = iter([[]] * 5 + [artifacts])

    def api(url):
        return {"value": next(artifact_responses)} if "/artifacts?" in url else {"value": [build]}

    monkeypatch.setattr(publisher, "api", api)
    monkeypatch.setattr(publisher, "github", pr_topology())
    monkeypatch.setattr(
        publisher, "publish", lambda number, head, body, base=None: posted.append(body)
    )
    monkeypatch.setattr(reporting, "assess", lambda *args: "final report")
    monkeypatch.setattr(publisher.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        publisher.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds)
    )
    publisher.run(123, "c" * 40, 4)
    assert clock[0] == 150
    assert posted == [
        publisher.pending_message("c" * 40),
        "final report",
    ]


def test_publisher_finishes_after_merge_before_aggregate_build(monkeypatch):
    posted = []
    build = ado_build(status="inProgress", result=None)
    artifacts = [
        {"name": "profiler-" + leg, "resource": {"downloadUrl": "https://dev.azure.com/" + leg}}
        for leg in reporting.LEGS
    ]

    def api(url):
        return {"value": artifacts} if "/artifacts?" in url else {"value": [build]}

    monkeypatch.setattr(publisher, "api", api)
    monkeypatch.setattr(publisher, "github", pr_topology(state="closed", merged=True))
    monkeypatch.setattr(
        publisher, "publish", lambda number, head, body, base=None: posted.append(body)
    )
    monkeypatch.setattr(reporting, "assess", lambda *args: "final report")
    sleeps = []
    monkeypatch.setattr(publisher.time, "sleep", sleeps.append)
    publisher.run(123, "c" * 40, 4)
    assert sleeps == []
    assert posted[-1] == "final report"


def test_publisher_waits_for_usable_artifact_urls(monkeypatch):
    posted = []
    build = ado_build(status="inProgress", result=None)
    valid = [
        {"name": "profiler-" + leg, "resource": {"downloadUrl": "https://dev.azure.com/" + leg}}
        for leg in reporting.LEGS
    ]
    invalid = copy.deepcopy(valid)
    invalid[0]["resource"]["downloadUrl"] = ""
    responses = [invalid, valid]

    def api(url):
        if "/artifacts?" in url:
            return {"value": responses.pop(0)}
        return {"value": [build]}

    monkeypatch.setattr(publisher, "api", api)
    monkeypatch.setattr(publisher, "github", pr_topology())
    monkeypatch.setattr(
        publisher, "publish", lambda number, head, body, base=None: posted.append(body)
    )
    monkeypatch.setattr(reporting, "assess", lambda *args: "final report")
    sleeps = []
    monkeypatch.setattr(publisher.time, "sleep", sleeps.append)
    publisher.run(123, "c" * 40, 4)
    assert sleeps == [30]
    assert posted[-1] == "final report"


def test_completed_build_publishes_partial_result_after_artifact_grace(monkeypatch):
    posted = []
    clock = [0]
    build = ado_build()
    artifacts = [
        {
            "name": "profiler-Linux-SQL2022",
            "resource": {"downloadUrl": "https://dev.azure.com/Linux-SQL2022"},
        }
    ]

    def api(url):
        return {"value": artifacts} if "/artifacts?" in url else {"value": [build]}

    monkeypatch.setattr(publisher, "api", api)
    monkeypatch.setattr(publisher, "github", pr_topology())
    monkeypatch.setattr(
        publisher, "publish", lambda number, head, body, base=None: posted.append(body)
    )
    monkeypatch.setattr(reporting, "assess", lambda *args: "partial report")
    monkeypatch.setattr(publisher.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        publisher.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds)
    )
    publisher.run(123, "c" * 40, 1)
    assert clock[0] == publisher.ARTIFACT_GRACE_SECONDS
    assert posted[-1] == "partial report"


def test_deadline_does_not_assess_partial_running_build(monkeypatch):
    posted = []
    clock = [0]
    build = ado_build(status="inProgress", result=None)
    artifacts = [
        {
            "name": "profiler-Linux-SQL2022",
            "resource": {"downloadUrl": "https://dev.azure.com/Linux-SQL2022"},
        }
    ]

    def api(url):
        return {"value": artifacts} if "/artifacts?" in url else {"value": [build]}

    monkeypatch.setattr(publisher, "api", api)
    monkeypatch.setattr(publisher, "github", pr_topology())
    monkeypatch.setattr(
        publisher, "publish", lambda number, head, body, base=None: posted.append(body)
    )
    monkeypatch.setattr(
        reporting, "assess", lambda *args: pytest.fail("running partial build must not assess")
    )
    monkeypatch.setattr(publisher.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        publisher.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds)
    )
    publisher.run(123, "c" * 40, 1)
    assert "did not become ready within the 1-minute wait" in posted[-1]


def test_artifact_symlink_and_oversized_json_are_rejected():
    symlink = zipfile.ZipInfo("report.json")
    symlink.create_system = 3
    symlink.external_attr = 0o120777 << 16
    with pytest.raises(ValueError, match="Invalid report"):
        reporting.artifact_report(zip_data([(symlink, "{}")]))
    with pytest.raises(ValueError, match="Invalid report"):
        reporting.artifact_report(zip_data([("report.json", " " * (reporting.MAX_BYTES + 1))]))


@pytest.mark.parametrize("environment", [{"os": "Windows"}, {"sql_version": "17.0"}])
def test_report_leg_must_match_measured_environment(report, environment):
    for pair in report["pairs"]:
        for sample in pair.values():
            sample["environment"].update(environment)
    with pytest.raises(ValueError, match="leg"):
        reporting.validate(report)


def test_ci_reuses_profiling_builds_without_changing_release_defaults():
    pipeline = (ROOT / "eng/pipelines/pr-validation-pipeline.yml").read_text(encoding="utf-8")
    assert "benchmarks/perf-benchmarking.py" not in pipeline
    assert pipeline.count("python -m eng.profiler_benchmarks.controller --reuse-candidate") == 2
    profiler_conditions = re.findall(
        r"displayName: '(?:Compare profiling builds[^']*|Publish paired profiler measurements)'\n"
        r"    condition: ([^\n]+)",
        pipeline,
    )
    assert len(profiler_conditions) == 4
    assert profiler_conditions.count("false") == 2
    assert all(
        "eq(variables['Build.Reason'], 'PullRequest')" in condition
        for condition in profiler_conditions
        if condition != "false"
    )
    for release in (ROOT / "OneBranchPipelines").rglob("*.yml"):
        assert "ENABLE_PROFILING" not in release.read_text(encoding="utf-8")
    windows = pipeline.split("- job: pytestonwindows\n", 1)[1].split("\n- job:", 1)[0]
    assignments = re.findall(r"\x23\x23vso\[task\.setvariable([^\]\r\n]*)", windows)
    assert set(assignments) <= {" variable=sqlEndpoint"}
    assert windows.count("condition: false") >= 5
    assert "ArtifactName: 'ddbc_bindings'" in windows
    assert "Hosted Windows timings varied more than the regression threshold" in windows
    macos = pipeline.split("- job: PytestOnMacOS\n", 1)[1].split("\n- job:", 1)[0]
    assert "timeoutInMinutes: 120" in macos
    assert "ENABLE_PROFILING" not in macos
    assert "--reuse-candidate" not in macos
    assert "AdventureWorks2022" not in macos
    assert "profiler-macOS" not in macos
    assert "Routine PR profiling excludes hosted macOS" in macos
    linux = pipeline.split("- job: PytestOnLinux\n", 1)[1].split("\n- job:", 1)[0]
    assert 'if [ "$(Build.Reason)" = "PullRequest" ] &&' in linux
    assert '[[ "$(distroName)" =~ ^Ubuntu(-SQL2025)?$ ]]' in linux
    assert 'if [ "$PROFILER_BUILD" = "1" ]; then' in linux
    assert "python -m eng.profiler_benchmarks.controller --check-build on" in linux
    assert "profilerLeg: 'Linux-SQL2022'" in linux
    assert "profilerLeg: 'Linux-SQL2025'" in linux
    assert '--leg "$(profilerLeg)"' in linux
    assert "artifact: profiler-$(profilerLeg)" in linux
    benchmark = linux.split("# Run Unix performance benchmarks on Ubuntu with", 1)[1]
    assert "-e BUILD_BUILDID \\" in benchmark
    assert "BUILD_BUILDID: $(Build.BuildId)" in benchmark
    assert "git config --global --add safe.directory /workspace" in benchmark
    assert "apt-get install -y --reinstall libodbcinst2" in benchmark
    assert benchmark.index("apt-get install -y --reinstall libodbcinst2") < benchmark.index(
        "ACCEPT_EULA=Y apt-get install"
    )
    assert "libodbc1 " not in benchmark and "odbcinst1debian2" not in benchmark


def test_profiler_documentation_preserves_standalone_benchmarks_and_failed_build_contract():
    benchmarks = (ROOT / "benchmarks/README.md").read_text(encoding="utf-8")
    assert "perf-benchmarking.py" in benchmarks
    assert "Profiler benchmark comparisons" in benchmarks
    contract = (ROOT / "eng/profiler_benchmarks/README.md").read_text(encoding="utf-8")
    assert "failed aggregate build can still publish" in contract


def test_comment_workflow_separates_same_repo_and_fork_trust():
    workflow = (ROOT / ".github/workflows/pr-profiler-report.yml").read_text(encoding="utf-8")
    assert "pull_request:" in workflow
    assert "pull_request_target:" in workflow
    assert (
        "profiler-report-${{ github.event.pull_request.number }}-${{ github.event_name }}"
        in workflow
    )
    assert "github.event.pull_request.head.repo.full_name == github.repository" in workflow
    assert "github.event.pull_request.head.repo.full_name != github.repository" in workflow
    assert (
        "github.event_name == 'pull_request' && github.event.pull_request.head.sha || "
        "github.event.pull_request.base.sha"
    ) in workflow
    assert "persist-credentials: false" in workflow
    assert "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1" in workflow
    assert "actions/setup-python@6d4fd22b20465ccc0f7354476588e8df7c9ca0e0" in workflow
    coverage = (ROOT / ".github/workflows/pr-code-coverage.yml").read_text(encoding="utf-8")
    assert coverage.count("extract_coverage_artifact.py") == 2
    assert coverage.count("--max-filesize 268435456") == 2
    assert "unzip -o" not in coverage
    assert '-o "$COVERAGE_ARCHIVE"' in coverage
    assert '-o "$COVERAGE_XML_ARCHIVE"' in coverage
    assert "-o coverage-report.zip" not in coverage
    assert "-o coverage-artifacts.zip" not in coverage
    assert coverage.count("._links.web.href") == 1
    assert (
        'ADO_URL="https://dev.azure.com/sqlclientdrivers/public/_build/results?buildId=$BUILD_ID"'
        in coverage
    )
    assert 'cp "$COVERAGE_XML"' not in coverage
    assert 'diff-cover "$COVERAGE_XML"' in coverage
    assert "COVERAGE_XML: ${{ runner.temp }}/coverage.xml" in coverage
    assert (
        "head.ref" not in workflow
        and "head.sha }}" not in workflow.split("ref:", 1)[1].split("persist", 1)[0]
    )
