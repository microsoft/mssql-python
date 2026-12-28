"""Validate bounded profiler data and render an advisory, per-platform comparison."""

import argparse
from dataclasses import dataclass
import html
import io
import json
import math
from pathlib import Path, PurePosixPath
import re
import stat
import statistics
import zipfile
import zlib

# Hosted macOS plus Colima produced false regressions on a documentation-only
# control PR. Routine reports use stable Ubuntu measurements as the Unix signal.
LEGS = ("Linux-SQL2022", "Linux-SQL2025")
TASK_NAMES = {
    "connect": "Connection opening",
    "select": "SELECT queries",
    "insert": "Row insertion",
    "executemany": "Executemany inserts",
    "fetchall": "Fetch-all queries",
    "fetchone": "Row-by-row fetching",
    "fetchmany": "Batched row fetching",
    "commit_rollback": "Transaction commit and rollback",
    "arrow": "Arrow row fetching",
    "insertmanyvalues": "100,000-row insertion",
    "fetchmany_100": "Row fetching in batches of 100",
    "fetchmany_10000": "Row fetching in batches of 10,000",
    "prepared_qmark": "Repeated positional queries",
    "prepared_named": "Repeated named-parameter queries",
    "legacy_insertmany": "Legacy 100,000-row insertion",
    "setinputsizes": "Insertion with explicit input sizes",
    "join_aggregation": "Joined aggregation queries",
    "large_fetch": "Large joined-result fetching",
    "fetch_1_2m": "1.2-million-row fetching",
    "cte": "Common table expression queries",
    "lob_varchar_256k_fetchall": "256 KiB VARCHAR(MAX) / fetchall()",
    "scalar_fetchval": "10,000 scalar values / fetchval() (debug disabled)",
    "output_converter_fetchall": "10,000 output-converted rows / fetchall()",
    "output_converter_fetchmany1000": "10,000 output-converted rows / fetchmany(1000)",
    "fetchmany_one_text": "10,000 INT/NVARCHAR rows / fetchmany(1)",
    "text_conversion_ascii_fetchall": "5,000 x 8 VARCHAR(8000) / ASCII to UTF-16",
    "text_conversion_cp1252_fetchall": "5,000 x 8 VARCHAR(8000) / CP1252 to UTF-16",
    "text_conversion_utf8_fetchall": "5,000 x 8 VARCHAR(8000) / UTF-8 to UTF-16 (astral)",
    "text_conversion_nvarchar_fetchall": "5,000 x 8 NVARCHAR(4000) / UTF-16 (astral)",
    "text_conversion_ascii_short_fetchall": "5,000 x 8 VARCHAR(8000) / short ASCII",
    "text_conversion_ascii_full_fetchall": "200 x 8 VARCHAR(8000) / full-width ASCII",
    "text_conversion_cp1252_short_fetchall": "5,000 x 8 VARCHAR(8000) / short CP1252",
    "text_conversion_cp1252_full_fetchall": "200 x 8 VARCHAR(8000) / full-width CP1252",
    "text_conversion_utf8_short_fetchall": "5,000 x 8 VARCHAR(8000) / short UTF-8 (astral)",
    "text_conversion_utf8_full_fetchall": "200 x 8 VARCHAR(8000) / full-width UTF-8 (astral)",
    "text_conversion_nvarchar_short_fetchall": "5,000 x 8 NVARCHAR(4000) / short UTF-16 (astral)",
    "text_conversion_nvarchar_full_fetchall": "200 x 8 NVARCHAR(4000) / full-width UTF-16 (astral)",
    "narrow_varchar_fetchall": "200,000 x 8 VARCHAR(32) / fetchall control",
    "narrow_integer_fetchall": "200,000 x 8 INT / fetchall control",
    "async_pool_checkout": "100 async pool checkouts / connect + close (warm, max_size 1)",
    "row_to_dict": "10,000 rows x 32 columns / dict(row._mapping) (warm)",
}
CASES = tuple(TASK_NAMES)
# Tasks whose timed work never reaches the instrumented ODBC layer.
NO_NATIVE_PHASES = frozenset({"async_pool_checkout", "row_to_dict"})
MAX_BYTES = 8 * 1024 * 1024
MAX_COMMENT_CHARS = 60000
MAX_DIAGNOSTIC_ROWS = 20
MAX_FINGERPRINT_TASKS = 4
MARKER = "<!-- mssql-python-profiler-ci -->"
SMALL_THRESHOLD = 0.10
LARGE_THRESHOLD = 0.20
MIN_DELTA_MS = 1.0


@dataclass(frozen=True)
class AssessmentEvidence:
    build: dict
    head: str
    base: str
    merge_commit: dict
    base_commit: dict


def artifact_report(raw):
    """Read exactly one bounded JSON member; never extract or execute artifact files."""
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        members = archive.infolist()
        if len(members) > 200 or sum(member.file_size for member in members) > 64 * 1024 * 1024:
            raise ValueError("Oversized artifact")
        reports = [
            member for member in members if PurePosixPath(member.filename).name == "report.json"
        ]
        if len(reports) != 1:
            raise ValueError("Expected exactly one report.json")
        member = reports[0]
        path = PurePosixPath(member.filename)
        if (
            path.is_absolute()
            or ".." in path.parts
            or "\\" in member.filename
            or stat.S_ISLNK(member.external_attr >> 16)
            or member.file_size > MAX_BYTES
        ):
            raise ValueError("Invalid report member")
        if member.flag_bits & 1:
            raise ValueError("Encrypted performance artifacts are unsupported")
        return json.loads(archive.read(member).decode("utf-8"))


def unavailable(reason):
    return (
        f"{MARKER}\n## PR Performance Report\n\n"
        f"**Performance could not be assessed.**\n\n{reason} No result is available."
    )


def number(value, maximum=1e12):
    if type(value) not in (float, int) or not 0 <= value <= maximum:
        raise ValueError("Invalid performance measurement")
    return value


def text(value, limit=160):
    if not isinstance(value, str) or not value or len(value) > limit:
        raise ValueError("Invalid performance label")
    if any(ord(char) < 32 or ord(char) == 127 for char in value):
        raise ValueError("Control character in performance label")
    return value


def validate_phases(name, layer, stats):
    """Only NO_NATIVE_PHASES tasks may have no native instrumentation."""
    if (
        not isinstance(stats, dict)
        or len(stats) > 300
        or (layer == "cpp" and not stats and name not in NO_NATIVE_PHASES)
    ):
        raise ValueError("Missing or oversized profiling data")
    for label, counter in stats.items():
        text(label)
        if not label.startswith("ddbc::" if layer == "cpp" else "py::"):
            raise ValueError("Invalid phase prefix")
        if not isinstance(counter, dict):
            raise ValueError("Invalid phase counter")
        calls = counter["calls"]
        if type(calls) is not int or not 1 <= calls <= 100_000_000:
            raise ValueError("Invalid call count")
        for field in ("total_us", "min_us", "max_us"):
            number(counter[field])
        if not counter["min_us"] <= counter["max_us"] <= counter["total_us"]:
            raise ValueError("Inconsistent phase totals")


def validate(report, build_id=None, head=None, source=None, base=None):
    try:
        return _validate(report, build_id, head, source, base)
    except KeyError as error:
        raise ValueError(f"Missing performance report field: {error.args[0]}") from error


def _validate(report, build_id=None, head=None, source=None, base=None):
    if not isinstance(report, dict) or report.get("schema_version") != 1:
        raise ValueError("Unsupported report schema")
    if report.get("leg") not in LEGS or report.get("status") not in ("complete", "incomplete"):
        raise ValueError("Invalid report status or leg")
    if type(report.get("build_id")) is not int or report["build_id"] < 0:
        raise ValueError("Invalid build_id")
    for key, expected in (
        ("build_id", build_id),
        ("head_commit", head),
        ("source_commit", source),
        ("base_commit", base),
    ):
        if expected is not None and report.get(key) != expected:
            raise ValueError(f"Report provenance mismatch: {key}")
    for key in ("head_commit", "source_commit", "base_commit"):
        if not re.fullmatch(r"[0-9a-f]{40}", report.get(key, "")):
            raise ValueError("Invalid commit identity")
    samples = report.get("samples")
    if type(samples) is not int or not 3 <= samples <= 15:
        raise ValueError("Insufficient or excessive samples")
    if type(report.get("warmups")) is not int or not 1 <= report["warmups"] <= 3:
        raise ValueError("Invalid warmup count")
    pairs = report.get("pairs")
    if not isinstance(pairs, list) or len(pairs) > samples:
        raise ValueError("Invalid sample pairs")
    if report["status"] == "incomplete":
        return report
    if len(pairs) != samples:
        raise ValueError("Incomplete sample pairs")
    environment = None
    work = {}
    for pair in pairs:
        if not isinstance(pair, dict) or set(pair) != {"base", "candidate"}:
            raise ValueError("Invalid paired sample")
        for side in ("base", "candidate"):
            sample = pair[side]
            if not isinstance(sample, dict):
                raise ValueError("Invalid sample")
            env = sample["environment"]
            if not isinstance(env, dict) or set(env) != {
                "os",
                "architecture",
                "python",
                "sql_version",
            }:
                raise ValueError("Invalid environment")
            for value in env.values():
                text(value)
            expected_os, sql = report["leg"].split("-")
            if env["os"] != expected_os:
                raise ValueError("Artifact platform does not match its leg")
            if not env["sql_version"].startswith({"SQL2022": "16.", "SQL2025": "17."}[sql]):
                raise ValueError("Artifact SQL version does not match its leg")
            if environment is not None and environment != env:
                raise ValueError("Environment changed between measurements")
            environment = env
            scenarios = sample["scenarios"]
            if not isinstance(scenarios, dict):
                raise ValueError("Invalid scenarios object")
            if set(scenarios) != set(CASES):
                raise ValueError("Scenario set incomplete or changed")
            for name, scenario in scenarios.items():
                if not isinstance(scenario, dict):
                    raise ValueError("Invalid scenario")
                number(scenario["wall_ms"])
                if scenario["wall_ms"] <= 0:
                    raise ValueError("Zero workload time")
                repetitions = scenario.get("repetitions", 1)
                warmups = scenario.get("warmups", 0)
                if type(repetitions) is not int or not 1 <= repetitions <= 100:
                    raise ValueError("Invalid measurement repetitions")
                if type(warmups) is not int or not 0 <= warmups <= 3:
                    raise ValueError("Invalid scenario warmup count")
                if "repetitions" in scenario:
                    times = scenario["wall_samples_ms"]
                    if not isinstance(times, list) or len(times) != repetitions:
                        raise ValueError("Invalid inner timing samples")
                    if any(number(value) <= 0 for value in times) or not math.isclose(
                        statistics.mean(times), scenario["wall_ms"], rel_tol=1e-9
                    ):
                        raise ValueError("Inconsistent per-workload time")
                identity = (text(scenario["work"]), repetitions, warmups)
                if name in work and work[name] != identity:
                    raise ValueError(f"Workload changed for {name}")
                work[name] = identity
                for layer in ("cpp", "py"):
                    validate_phases(name, layer, scenario[layer])
    return report


def assess(evidence, artifact_urls, load_artifact, issues=()):
    issues = list(issues)
    try:
        if (
            not isinstance(evidence.build, dict)
            or not isinstance(evidence.merge_commit, dict)
            or not isinstance(evidence.base_commit, dict)
        ):
            raise ValueError
        build_id = evidence.build.get("id")
        source = evidence.build.get("sourceVersion")
        if (
            type(build_id) is not int
            or build_id <= 0
            or not re.fullmatch(r"[0-9a-f]{40}", source or "")
            or not re.fullmatch(r"[0-9a-f]{40}", evidence.head)
            or not re.fullmatch(r"[0-9a-f]{40}", evidence.base)
            or evidence.merge_commit.get("sha") != source
            or evidence.base_commit.get("sha") != evidence.base
            or [parent["sha"] for parent in evidence.merge_commit["parents"]]
            != [evidence.base, evidence.head]
        ):
            raise ValueError
    except (KeyError, TypeError, ValueError):
        return unavailable("Build provenance validation failed.")

    # Match coverage's trust boundary: select the exact PR-head build and treat
    # its bounded artifacts as data without requiring an identical producer tree.
    reports = []
    for leg, url in artifact_urls.items():
        try:
            report = validate(
                artifact_report(load_artifact(url)),
                build_id,
                evidence.head,
                source,
                evidence.base,
            )
            if report["leg"] != leg:
                raise ValueError("Artifact leg mismatch")
            reports.append(report)
        except (
            KeyError,
            RecursionError,
            TypeError,
            ValueError,
            zipfile.BadZipFile,
            zlib.error,
        ):
            issues.append(leg + " (invalid artifact)")

    try:
        return render(reports, evidence.head, build_id, issues)
    except ValueError:
        return unavailable("Performance report rendering failed.")


def comparisons(report):
    """Do not add inclusive phase totals together or treat them as wall-clock time."""
    output = []
    for name in CASES:
        base = [pair["base"]["scenarios"][name] for pair in report["pairs"]]
        candidate = [pair["candidate"]["scenarios"][name] for pair in report["pairs"]]
        ratios = [new["wall_ms"] / old["wall_ms"] for old, new in zip(base, candidate)]
        old = statistics.median(s["wall_ms"] for s in base)
        new = statistics.median(s["wall_ms"] for s in candidate)
        ratio = statistics.median(ratios)
        status, impact = "ok", None
        threshold = SMALL_THRESHOLD
        direction = 1 if ratio > 1 else -1
        agreement = sum(r > 1 + threshold if direction == 1 else r < 1 - threshold for r in ratios)
        for tier, limit in (("large", LARGE_THRESHOLD), ("small", SMALL_THRESHOLD)):
            pairs = sum(r > 1 + limit if direction == 1 else r < 1 - limit for r in ratios)
            if (
                (ratio > 1 + limit if direction == 1 else ratio < 1 - limit)
                and direction * (new - old) >= MIN_DELTA_MS
                and pairs >= math.ceil(len(ratios) * 0.8)
            ):
                status = "regression" if direction == 1 else "improvement"
                impact, threshold, agreement = tier, limit, pairs
                break
        phase_deltas = []
        changed_counts = []
        for layer in ("cpp", "py"):
            labels = set().union(*(s[layer] for s in base + candidate))
            for label in labels:
                before = [s[layer].get(label) for s in base]
                after = [s[layer].get(label) for s in candidate]
                if not all(before) or not all(after):
                    changed_counts.append(f"{label} (added, removed, or intermittent)")
                    continue
                before_calls = statistics.median(
                    s["calls"] / sample.get("repetitions", 1) for s, sample in zip(before, base)
                )
                after_calls = statistics.median(
                    s["calls"] / sample.get("repetitions", 1) for s, sample in zip(after, candidate)
                )
                if before_calls != after_calls:
                    changed_counts.append(f"{label} ({before_calls:g} -> {after_calls:g} calls)")
                delta = (
                    statistics.median(
                        s["total_us"] / sample.get("repetitions", 1)
                        for s, sample in zip(after, candidate)
                    )
                    - statistics.median(
                        s["total_us"] / sample.get("repetitions", 1)
                        for s, sample in zip(before, base)
                    )
                ) / 1000
                if delta:
                    phase_deltas.append((delta, label))
        phases = (
            sorted((item for item in phase_deltas if item[0] < 0))[:3]
            if status == "improvement"
            else sorted((item for item in phase_deltas if item[0] > 0), reverse=True)[:3]
        )
        output.append(
            dict(
                name=name,
                base_ms=old,
                candidate_ms=new,
                change_pct=(ratio - 1) * 100,
                status=status,
                impact=impact,
                agreement=agreement,
                pairs=len(ratios),
                threshold_pct=round(threshold * 100),
                phases=phases,
                counts=sorted(changed_counts)[:3],
            )
        )
    return output


def escape(value):
    value = html.escape(value, quote=True)
    for char in "\\|`[]()*_~@":
        value = value.replace(char, f"&#{ord(char)};")
    return value


def environment_name(leg):
    operating_system, sql = leg.split("-")
    operating_system = {"Linux": "Unix"}.get(operating_system, operating_system)
    return f"{operating_system} / SQL Server {sql.removeprefix('SQL')}"


def issue_reason(leg, issues):
    prefix = leg + " ("
    for issue in issues:
        if issue.startswith(prefix) and issue.endswith(")"):
            return issue[len(prefix) : -1]
    global_issues = [issue for issue in issues if not any(issue.startswith(x + " (") for x in LEGS)]
    return global_issues[0] if global_issues else "incomplete benchmark"


def render(reports, head, build_id, issues=()):
    url = f"https://dev.azure.com/sqlclientdrivers/public/_build/results?buildId={build_id}"
    by_leg = {r["leg"]: r for r in reports}
    if len(by_leg) != len(reports):
        raise ValueError("Duplicate performance report leg")
    completed = {
        leg: (report, comparisons(report))
        for leg in LEGS
        if (report := by_leg.get(leg)) is not None and report["status"] == "complete"
    }
    regressions = [
        (leg, row)
        for leg, (_, rows) in completed.items()
        for row in rows
        if row["status"] == "regression"
    ]
    improvements = [
        (leg, row)
        for leg, (_, rows) in completed.items()
        for row in rows
        if row["status"] == "improvement"
    ]
    large_regressions = [(leg, row) for leg, row in regressions if row["impact"] == "large"]
    missing = len(LEGS) - len(completed)

    highlighted = [
        (leg, row) for leg, (_, rows) in completed.items() for row in rows if row["status"] != "ok"
    ]
    if regressions:
        tasks = len({row["name"] for _, row in regressions})
        environments = len({leg for leg, _ in regressions})
        opening = (
            f"{tasks} database task{'s' if tasks != 1 else ''} consistently slowed down across "
            f"{environments} measured environment{'s' if environments != 1 else ''}."
        )
        verdict = (
            "⚠️ Large performance regression detected"
            if large_regressions
            else "🔍 Tentative small performance regression"
        )
        if not large_regressions:
            opening += " No large-impact slowdowns were detected."
    elif improvements:
        tasks = len({row["name"] for _, row in improvements})
        environments = len({leg for leg, _ in improvements})
        opening = (
            f"{tasks} database task{'s' if tasks != 1 else ''} consistently improved across "
            f"{environments} measured environment{'s' if environments != 1 else ''}. "
            "No consistent slowdowns were detected."
        )
        verdict = (
            "✅ Large performance improvement detected"
            if any(row["impact"] == "large" for _, row in improvements)
            else "✅ Tentative small performance improvement"
        )
    elif not completed:
        opening = (
            "Performance could not be assessed because no environment produced a complete result."
        )
        verdict = "⛔ Performance unavailable"
    elif not missing:
        opening = f"No consistent slowdowns detected across all {len(LEGS)} environments."
        verdict = "✅ No regression detected"
    else:
        completed_label = "environment" if len(completed) == 1 else "environments"
        missing_label = "environment" if missing == 1 else "environments"
        opening = (
            f"No consistent slowdowns in the {len(completed)} completed {completed_label}. "
            f"No result is available for {missing} {missing_label}."
        )
        verdict = "⚠️ Performance assessment incomplete"

    badges = []
    for tier in ("small", "large"):
        for entries, label in ((improvements, "IMPROVEMENT"), (regressions, "SLOWDOWN")):
            tasks = len({row["name"] for _, row in entries if row["impact"] == tier})
            badges.append(f"<kbd>{tasks} {tier.upper()} {label}{'S' if tasks != 1 else ''}</kbd>")
    lines = [
        MARKER,
        "## PR Performance Report",
        "",
        f"### {verdict}",
        "",
        f"**{opening}**",
        "",
        " ".join(badges) + f" <kbd>{len(completed)}/{len(LEGS)} ENVIRONMENTS</kbd>",
        "",
    ]
    affected_tasks = [name for name in CASES if any(row["name"] == name for _, row in highlighted)]
    if highlighted and len(affected_tasks) <= MAX_FINGERPRINT_TASKS:
        affected_legs = [leg for leg in LEGS if any(item_leg == leg for item_leg, _ in highlighted)]
        by_signal = {(leg, row["name"]): row for leg, row in highlighted}
        lines += [
            "### Signal fingerprint",
            "",
            "| Database task | "
            + " | ".join(environment_name(leg) for leg in affected_legs)
            + " |",
            "|---|" + "|".join("---:" for _ in affected_legs) + "|",
        ]
        for name in affected_tasks:
            cells = []
            for leg in affected_legs:
                row = by_signal.get((leg, name))
                if row is None:
                    cells.append("No signal")
                else:
                    direction = "faster" if row["status"] == "improvement" else "slower"
                    tier = "large" if row["impact"] == "large" else "tentative small"
                    cells.append(f"**{abs(row['change_pct']):.1f}% {direction} ({tier})**")
            lines.append(f"| {escape(TASK_NAMES[name])} | " + " | ".join(cells) + " |")
        lines.append("")
    if regressions:
        lines.append(
            "The largest recorded phase increases for these tasks are shown below. "
            "Phase timings are supporting evidence, not root-cause proof."
        )
        lines.append("")

    lines += [
        f"**Coverage:** {len(completed)} of {len(LEGS)} environments completed. "
        "Advisory result; does not block merging.",
    ]
    unavailable_legs = [
        f"{environment_name(leg)} ({escape(issue_reason(leg, issues))})"
        for leg in LEGS
        if leg not in completed
    ]
    if unavailable_legs:
        lines += ["", "Unavailable: " + "; ".join(unavailable_legs) + "."]

    if highlighted:
        lines += [
            "",
            "<details>",
            "<summary><b>Measured timings</b></summary>",
            "",
            "| Environment | Database task | Before | After | Change |",
            "|---|---|---:|---:|---:|",
        ]
        for leg, row in highlighted:
            lines.append(
                f"| {environment_name(leg)} | {TASK_NAMES[row['name']]} | "
                f"{row['base_ms']:.3f} ms | {row['candidate_ms']:.3f} ms | "
                f"**{row['change_pct']:+.1f}%** |"
            )
        lines += ["", "</details>"]

    diagnostics_start = len(lines)
    lines += [
        "",
        "<details>",
        "<summary><b>Performance diagnostics</b></summary>",
        "",
        "Phase times are inclusive diagnostics and must not be added together. "
        "They identify where measured time changed, not why it changed.",
    ]
    diagnostics = 0
    total_diagnostics = 0
    for leg, (_, rows) in completed.items():
        relevant = [row for row in rows if row["status"] != "ok" or row["counts"]]
        total_diagnostics += len(relevant)
        visible = relevant[: max(0, MAX_DIAGNOSTIC_ROWS - diagnostics)]
        if not visible:
            continue
        lines += ["", f"### {environment_name(leg)}"]
        for row in visible:
            diagnostics += 1
            phases = "; ".join(f"{escape(label)} {delta:+.3f} ms" for delta, label in row["phases"])
            counts = "; ".join(escape(label) for label in row["counts"])
            detail = phases or "no measured phase delta"
            if counts:
                detail += f". Call changes: {counts}"
            lines.append(f"**{TASK_NAMES[row['name']]}:** {detail}.")
    if not diagnostics:
        lines += ["", "No affected phases or call-count changes were recorded."]
    elif total_diagnostics > diagnostics:
        lines += [
            "",
            f"{total_diagnostics - diagnostics} additional diagnostic rows are available "
            "in the raw ADO artifacts.",
        ]
    lines += [
        "",
        "</details>",
    ]
    diagnostics_end = len(lines)
    lines += [
        "",
        "<details>",
        "<summary><b>All database tasks and timings</b></summary>",
    ]

    for leg, (report, rows) in completed.items():
        lines += [
            "",
            f"### {environment_name(leg)}",
            "| Database task | Before | After | Paired change | Agreement | Result |",
            "|---|---:|---:|---:|---|---|",
        ]
        for row in rows:
            result = "no signal"
            if row["impact"]:
                tier = "large" if row["impact"] == "large" else "tentative small"
                direction = "slowdown" if row["status"] == "regression" else "improvement"
                result = f"{tier} {direction}"
            lines.append(
                f"| {TASK_NAMES[row['name']]} | {row['base_ms']:.3f} ms | "
                f"{row['candidate_ms']:.3f} ms | {row['change_pct']:+.1f}% | "
                f"{row['agreement']}/{row['pairs']} beyond {row['threshold_pct']}% | {result} |"
            )
    lines += [
        "",
        "</details>",
        "",
        "<details>",
        "<summary><b>Build and measurement details</b></summary>",
        "",
    ]
    lines += [
        f"[ADO build {build_id}]({url})",
        "",
        f"PR head: `{head}`",
    ]
    if completed:
        first = next(iter(completed.values()))[0]
        lines += [
            f"Base: `{first['base_commit']}`",
            f"Measured merge: `{first['source_commit']}`",
            "",
        ]
        for leg, (report, _) in completed.items():
            env = report["pairs"][0]["base"]["environment"]
            lines.append(
                f"- {environment_name(leg)}: Python {escape(env['python'])}, "
                f"{escape(env['architecture'])}, SQL {escape(env['sql_version'])}; "
                f"{report['samples']} paired comparisons and {report['warmups']} discarded warmup pair."
            )
            repeated = [
                f"{TASK_NAMES[name]}: {scenario['repetitions']} repetitions"
                for name, scenario in report["pairs"][0]["base"]["scenarios"].items()
                if scenario.get("repetitions", 1) > 1
            ]
            if repeated:
                lines.append(
                    "  Steady-state tasks warm up once inside each worker; connection opening "
                    "remains cold. Short-task blocks: " + "; ".join(repeated) + "."
                )
    lines += [
        "",
        "Tentative small impact requires more than 10% median paired movement; large impact "
        "requires more than 20%. Both require at least 1 ms between the median per-workload "
        "runtimes and at least 80% of pairs exceeding that tier's threshold in the same "
        "direction. Large impact is evaluated first. Unconfirmed movement remains no signal.",
        "",
        "The displayed change is the median of paired before-and-after ratios. It is not "
        "recalculated from the two displayed median runtimes. Repeated blocks use the mean "
        "time per original workload; phase timings and call counts are normalized per "
        "repetition. Inner repetitions are not additional independent pairs.",
    ]
    if issues:
        lines += ["", "Unavailable or rejected data: " + ", ".join(escape(x) for x in issues)]
    lines += [
        "",
        "Both revisions use profiling-enabled builds on the same agent and database, "
        "with alternating order and discarded warmups. Results are diagnostic and do "
        "not represent production-wheel latency.",
        "",
        "Raw samples and logs are attached to the ADO run as `profiler-*` artifacts.",
        "",
        "</details>",
    ]
    body = "\n".join(lines)
    if len(body) > MAX_COMMENT_CHARS:
        lines[diagnostics_start:diagnostics_end] = [
            "",
            "<details>",
            "<summary><b>Performance diagnostics</b></summary>",
            "",
            f"{total_diagnostics} diagnostic rows are available in the raw ADO artifacts.",
            "",
            "</details>",
        ]
        body = "\n".join(lines)
    if len(body) > MAX_COMMENT_CHARS:
        raise ValueError("Performance comment exceeds its size budget")
    return body


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reports", nargs="+", type=Path)
    args = parser.parse_args()
    reports = [validate(json.loads(path.read_text(encoding="utf-8"))) for path in args.reports]
    first = reports[0]
    for report in reports[1:]:
        validate(
            report,
            build_id=first["build_id"],
            head=first["head_commit"],
            source=first["source_commit"],
            base=first["base_commit"],
        )
    print(render(reports, first["head_commit"], first["build_id"]))


if __name__ == "__main__":
    main()
