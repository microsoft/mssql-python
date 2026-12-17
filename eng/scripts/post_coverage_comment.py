"""Render the PR coverage comment and post it as a sticky comment through a GitHub App.

Used by the CoverageComment job in eng/pipelines/pr-validation-pipeline.yml. The job loads
this file from the PR's target branch and runs "render" (no secrets) and "post" (GitHub App
secrets) in separate steps. Coverage reporting is informational: every failure is logged as
an ADO warning and the script exits 0, so a comment problem never fails PR validation.
"""

import argparse
import base64
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET

MARKER = "<!-- ado-coverage-report -->"
MARKER_BUILD = re.compile(r"<!-- ado-coverage-build: (\d+) sha: ")
API = "https://api.github.com"
TIMEOUT_SECONDS = 20
MAX_COMMENT_CHARS = 60000
LOW_COVERAGE_FILE_COUNT = 10


def safe(text):
    # The agent runs any output line containing "##vso[" as a command, and the PR controls
    # coverage data and file names, so separate every "#" (pairs alone leave odd runs live)
    # and keep each message on one line.
    return " ".join(str(text).split()).replace("#", "# ")


def log(message):
    print(safe(message))


def warn(message):
    print(f"##vso[task.logissue type=warning]{safe(message)}")


def overall_coverage(coverage_xml):
    root = ET.parse(coverage_xml).getroot()
    covered = int(root.get("lines-covered", 0))
    total = int(root.get("lines-valid", 0))
    files = {}
    for cls in root.iter("class"):
        hits = [int(line.get("hits", 0)) for line in cls.iter("line")]
        if not hits:
            continue
        name = cls.get("filename")
        seen, valid = files.get(name, (0, 0))
        files[name] = (seen + sum(1 for h in hits if h > 0), valid + len(hits))
    lowest = sorted(files.items(), key=lambda item: (item[1][0] / item[1][1], item[0]))
    return covered, total, lowest[:LOW_COVERAGE_FILE_COUNT]


def percent(value):
    return f"{value:.1f}%"


def render_comment(coverage_xml, diff_json, diff_markdown, build_url, project, build_id, head_sha):
    covered, total, lowest = overall_coverage(coverage_xml)
    overall = percent(100 * covered / total) if total else "N/A"

    with open(diff_json, encoding="utf-8") as stream:
        diff = json.load(stream)
    if diff.get("total_num_lines"):
        diff_pct = f"{diff['total_percent_covered']}%"
    else:
        diff_pct = "N/A"
    # diff-cover writes no Markdown report when no coverable lines changed.
    summary = ""
    if os.path.exists(diff_markdown):
        with open(diff_markdown, encoding="utf-8") as stream:
            summary = stream.read().strip()
    if not diff.get("total_num_lines"):
        summary = (summary + "\n\nNo coverable lines changed in this PR.").strip()

    low_files = "\n".join(
        f"{name}: {percent(100 * hit / valid)}" for name, (hit, valid) in lowest
    ) or "No file data available"

    footer = f"""
---
### 📋 Files Needing Attention

<details>
<summary>📉 <strong>Files with overall lowest coverage</strong> (click to expand)</summary>
<br>

```diff
{low_files}
```

</details>

---
### 🔗 Quick Links

<table>
<tr>
<td align="left" width="200">
<b>⚙️ Build Summary</b>
</td>
<td align="left">
<b>📋 Coverage Details</b>
</td>
</tr>
<tr>
<td align="left" width="200">

[View Azure DevOps Build]({build_url})

</td>
<td align="left">

[Browse Full Coverage Report]({build_url}&view=codecoverage-tab)

</td>
</tr>
</table>
"""
    header = f"""{MARKER}
<!-- ado-coverage-build: {build_id} sha: {head_sha} -->
# 📊 Code Coverage Report

<table>
<tr>
<td align="center" width="200">

### 🔥 Diff Coverage
### **{diff_pct}**
<br>
</td>
<td align="center" width="200">

### 🎯 Overall Coverage
### **{overall}**
<br>
</td>
<td>

**📈 Total Lines Covered:** `{covered}` out of `{total}`<br>
**📁 Project:** `{project}`

</td>
</tr>
</table>

---

"""
    budget = MAX_COMMENT_CHARS - len(header) - len(footer)
    if len(summary) > budget:
        note = "\n\n_Diff coverage details truncated; see the Azure DevOps build for the full report._"
        summary = summary[: budget - len(note)] + note
    return header + summary + "\n" + footer


def load_private_key(raw):
    key = raw.strip().replace("\\n", "\n")
    if key.startswith("-----BEGIN"):
        return key + "\n"
    # ADO secret fields are single-line, so also accept base64 of the PEM file.
    try:
        decoded = base64.b64decode("".join(key.split()), validate=True).decode("ascii").strip()
    except (ValueError, UnicodeDecodeError):
        decoded = ""
    if not decoded.startswith("-----BEGIN"):
        raise ValueError("GITHUB_APP_PRIVATE_KEY is not a PEM key or a base64-encoded PEM file")
    return decoded + "\n"


def b64url(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def app_jwt(app_id, private_key):
    now = int(time.time())
    header = b64url(json.dumps({"alg": "RS256", "typ": "JWT"}).encode())
    claims = b64url(json.dumps({"iat": now - 60, "exp": now + 540, "iss": app_id}).encode())
    signing_input = f"{header}.{claims}".encode("ascii")
    with tempfile.NamedTemporaryFile("w", delete=False) as key_file:
        key_path = key_file.name
        os.chmod(key_path, 0o600)
        key_file.write(private_key)
    try:
        signature = subprocess.run(
            ["openssl", "dgst", "-sha256", "-sign", key_path],
            input=signing_input,
            capture_output=True,
            check=True,
            timeout=TIMEOUT_SECONDS,
        ).stdout
    finally:
        os.remove(key_path)
    return f"{header}.{claims}.{b64url(signature)}"


def github(method, path, auth, body=None):
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(
        API + path,
        data=data,
        method=method,
        headers={
            "Accept": "application/vnd.github+json",
            "Authorization": auth,
            "User-Agent": "mssql-python-ado-coverage-comment",
            "X-GitHub-Api-Version": "2022-11-28",
        },
    )
    with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
        payload = response.read()
    return json.loads(payload) if payload else None


def comment_build_id(comment):
    match = MARKER_BUILD.search(comment.get("body") or "")
    return int(match.group(1)) if match else 0


def post_sticky_comment(repo, pr_number, body, build_id, app_id, private_key):
    owner, name = repo.split("/", 1)
    jwt_auth = "Bearer " + app_jwt(app_id, private_key)
    bot_login = github("GET", "/app", jwt_auth)["slug"] + "[bot]"
    installation = github("GET", f"/repos/{owner}/{name}/installation", jwt_auth)["id"]
    token = github(
        "POST",
        f"/app/installations/{installation}/access_tokens",
        jwt_auth,
        {"repositories": [name], "permissions": {"pull_requests": "write"}},
    )["token"]
    auth = "token " + token
    try:
        matches = []
        page = 1
        while True:
            comments = github(
                "GET", f"/repos/{repo}/issues/{pr_number}/comments?per_page=100&page={page}", auth
            )
            matches += [
                c
                for c in comments
                if MARKER in (c.get("body") or "")
                and (c.get("user") or {}).get("login") == bot_login
            ]
            if len(comments) < 100:
                break
            page += 1
        if not matches:
            created = github(
                "POST", f"/repos/{repo}/issues/{pr_number}/comments", auth, {"body": body}
            )
            log(f"Created coverage comment {created['html_url']}")
            return
        matches.sort(key=lambda c: (c["created_at"], c["id"]))
        newest_build = max(comment_build_id(c) for c in matches)
        if newest_build > build_id:
            log(f"Coverage comment is from newer build {newest_build}; not updating for {build_id}.")
            return
        keep, duplicates = matches[0], matches[1:]
        github("PATCH", f"/repos/{repo}/issues/comments/{keep['id']}", auth, {"body": body})
        log(f"Updated coverage comment {keep['html_url']}")
        for duplicate in duplicates:
            github("DELETE", f"/repos/{repo}/issues/comments/{duplicate['id']}", auth)
            log(f"Deleted duplicate coverage comment {duplicate['id']}")
    finally:
        try:
            github("DELETE", "/installation/token", auth)
        except (urllib.error.URLError, OSError):
            pass


def configured(value):
    # An undefined ADO variable reaches env as its literal macro text, such as $(NAME).
    return bool(value) and not value.startswith("$(")


def render(args):
    try:
        body = render_comment(
            args.coverage_xml,
            args.diff_json,
            args.diff_markdown,
            args.build_url,
            args.project,
            args.build_id,
            args.head_sha,
        )
    except (OSError, ValueError, KeyError, ET.ParseError) as error:
        warn(f"Could not render the coverage comment: {error}")
        return 0
    with open(args.output, "w", encoding="utf-8") as stream:
        stream.write(body)
    log(f"Rendered coverage comment to {args.output}")
    return 0


def post(args):
    app_id = os.environ.get("GITHUB_APP_ID", "")
    raw_key = os.environ.get("GITHUB_APP_PRIVATE_KEY", "")
    if not configured(app_id) or not configured(raw_key):
        warn("GITHUB_APP_ID or GITHUB_APP_PRIVATE_KEY is not configured; skipping coverage comment.")
        return 0
    try:
        with open(args.body_file, encoding="utf-8") as stream:
            body = stream.read()
        post_sticky_comment(
            args.repo, args.pr, body, args.build_id, app_id, load_private_key(raw_key)
        )
    except urllib.error.HTTPError as error:
        warn(f"GitHub API {error.code} for {error.url}; coverage comment not posted.")
    except (urllib.error.URLError, OSError, ValueError, KeyError, TypeError) as error:
        warn(f"Coverage comment not posted: {type(error).__name__}: {error}")
    except subprocess.SubprocessError:
        warn("Could not sign the GitHub App JWT; check GITHUB_APP_PRIVATE_KEY.")
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    render_cmd = commands.add_parser("render", help="Build the comment body; needs no secrets")
    render_cmd.add_argument("--coverage-xml", required=True)
    render_cmd.add_argument("--diff-json", required=True)
    render_cmd.add_argument("--diff-markdown", required=True)
    render_cmd.add_argument("--build-url", required=True)
    render_cmd.add_argument("--project", default="mssql-python")
    render_cmd.add_argument("--build-id", type=int, required=True)
    render_cmd.add_argument("--head-sha", required=True, help="PR head commit")
    render_cmd.add_argument("--output", required=True)
    render_cmd.set_defaults(handler=render)

    post_cmd = commands.add_parser("post", help="Create or update the sticky PR comment")
    post_cmd.add_argument("--body-file", required=True)
    post_cmd.add_argument("--repo", required=True, help="owner/name")
    post_cmd.add_argument("--pr", type=int, required=True)
    post_cmd.add_argument("--build-id", type=int, required=True)
    post_cmd.set_defaults(handler=post)

    args = parser.parse_args()
    return args.handler(args)


if __name__ == "__main__":
    sys.exit(main())