# Contributing to mssql-python

This project welcomes contributions and suggestions. Most contributions require you to
agree to a Contributor License Agreement (CLA) declaring that you have the right to,
and actually do, grant us the rights to use your contribution. For details, visit
https://cla.microsoft.com.

When you submit a pull request, a CLA-bot will automatically determine whether you need
to provide a CLA and decorate the PR appropriately (e.g., label, comment). Simply follow the
instructions provided by the bot. You will only need to do this once across all repositories using our CLA.

This project has adopted the [Microsoft Open Source Code of Conduct](https://opensource.microsoft.com/codeofconduct/).
For more information see the [Code of Conduct FAQ](https://opensource.microsoft.com/codeofconduct/faq/)
or contact [opencode@microsoft.com](mailto:opencode@microsoft.com) with any additional questions or comments.

## Before Contributing

### Selecting the Rust Runtime

Local builds and official/release pipelines install the exact released
`mssql-python-rs` version in
[`eng/versions/mssql-python-rs.version`](eng/versions/mssql-python-rs.version)
from public PyPI. The runtime is a separate dependency, not embedded in the
`mssql-python` wheel. No NuGet transport package is needed.

To test a Python feature against merged but unreleased Rust changes, select the
exact version from a successful `mssql-rs` dev or nightly publishing run:

```powershell
# Windows, with the development environment activated
$env:MSSQL_PYTHON_RS_VERSION = "0.4.0.dev20261028187000"  # Replace with a published build
.\eng\scripts\install-mssql-py-core.ps1
```

```bash
# Linux or macOS, with the development environment activated
export MSSQL_PYTHON_RS_VERSION=0.4.0.dev20261028187000  # Replace with a published build
bash eng/scripts/install-mssql-py-core.sh
```

Keep the environment variable set while building/installing `mssql-python` and
running tests. Its generated dependency metadata then uses the same selected
version. Development versions come from the anonymous Azure Artifacts PyPI
index; clean releases come from public PyPI. A missing requested wheel fails;
the installer never falls back to another version. Cross-architecture Windows
builds validate the target wheel without installing it into the host Python.

The GitHub PR-validation checks run in Azure DevOps using
`eng/pipelines/pr-validation-pipeline.yml`. This validation pipeline (including
its main-branch CI runs) defaults to the latest published nightly from the Azure
Python feed, not the stable PyPI pin. It resolves the version once before the
matrix and passes that exact version to every build/test job. The
`rs-runtime-selection` artifact records the version, source index and nightly
wheel hashes.

Nightlies use `X.Y.Z.devYYYYMMDD`; per-merge development builds append a build ID
and are not selected automatically. Selection requires all nine platform wheels
for the newest nightly, with valid SHA-256 links and no yanked files. Missing or
incomplete publication fails validation rather than falling back to an older
nightly or a stable release. Feed contents establish wheel publication, not
the overall status or source commit of the producer's Azure build.

Azure build/test pipelines expose the explicit selection as `rsVersionOverride`.
For PR validation, leave it empty for the nightly, or provide an exact version
to reproduce a run or test newer per-merge Rust changes. Official/release builds
retain the committed stable PyPI pin and reject overrides. Other test pipelines
retain their existing stable default unless explicitly overridden. Record the
exact dev version in the feature's PR so another developer can reproduce the
tests. Before running tests after other package installations, verify the runtime
has not changed:

```console
python eng/scripts/mssql_python_rs.py --verify
```

Feature-test artifacts are not eligible for public release, even if an override
selects a stable version. Once the required Rust runtime is released on PyPI,
update the committed pin and validate with no override before releasing Python.
Unset `MSSQL_PYTHON_RS_VERSION` to return to the committed release pin and rerun
the installer.

### CI test retries

During PR validation and release-wheel testing, pytest retries only the failing test
case, up to three times after the initial attempt. Look for `RERUN` in the
pytest log to distinguish a first-pass success from a recovered failure.
Collection errors are not retried, and a case that fails all four attempts
still fails the run. Local pytest runs do not retry by default.

Test dependencies use Python's built-in `compression.zstd` on Windows and macOS
with Python 3.14 and later. Older interpreters and all Linux environments install
`zstandard` as the fallback: some Linux Python builds omit the optional stdlib
module. Keep both decompression paths covered when changing archive tests.

The XML test-report dependency pins `lxml` to a release with Windows and musllinux
wheels for Python 3.14/3.15. Coverage stays below 7.18 because that release's LCOV
function locations fail rendering with `genhtml` 2.4. Verify wheel availability
and unified HTML/XML report generation before lifting these bounds; do not
suppress coverage-rendering errors.

Timing assertions for queries must include consuming the result, since executing
a statement can return before the result is ready. Logging tests that need a
connection failure use a local unresponsive socket with a short login timeout
rather than waiting for DNS or the default connection timeout.

Emulated ARM64 PR-validation jobs cache pip downloads/built wheels and C++
compiler objects by distro/Python flavor. `ccache` still validates compiler
contents, source, headers, and compiler flags before reusing an object; native
builds use at most two concurrent compile tasks and report cache hit statistics.
The mounted pip-cache directory must be owned by the container user; otherwise
pip disables the cache even when that user can write to it.
After container cleanup, restore the cache tree to the host agent's ownership
before publication: pip writes private files that the host otherwise cannot archive.
Cold caches still require a full build. No test files, matrix legs, retries,
or coverage are removed. Compare cold and warm pipeline runs before claiming
a runtime improvement.

macOS PR-validation jobs also persist compiler objects per Python version.
Compiler-content and header checks remain enabled, and builds still produce both
universal2 slices and run dylib configuration and codesigning. Warm-cache gains
must be measured separately from cold builds and Colima/SQL startup time.
All current macOS validation interpreters support `sys.monitoring`, so these
jobs explicitly select that lower-overhead coverage engine without changing
measured sources or reports.
During macOS SQL readiness, a fatal startup banner triggers the existing bounded
container recreation even if the crash collector keeps the container running.
This shortens crash recovery; it does not fix the upstream SQL Server crash.

ARM64 test runs use `-n 2 --dist loadgroup --validation-groups`: reviewed
source/synthetic-fixture contracts run in one worker while all database and
native tests remain serial in the other. Every test runs, both groups must
pass, and pytest-cov combines worker coverage into the existing report. New
modules default to the serial runtime group. Local and release test runs are
unchanged unless this option is explicitly requested; do not use unrestricted
xdist scheduling for the database suite.

Emulated ARM64 jobs also use `--assert=plain` to avoid pytest's assertion-AST
rewriting during collection. Python assertions still execute normally, and
JUnit results, retries, and combined worker coverage remain mandatory. Failure
tracebacks retain the assertion expression and explicit message but do not
expand its intermediate values. Do not substitute Python's `-O` option, which
would disable the checks.

On ARM64 Python 3.12 and later, coverage uses the lower-overhead `sys.monitoring`
engine (`COVERAGE_CORE=sysmon`), with the same measured source and XML report.
The Python 3.10/3.11 legs retain the C tracer. Worker contracts verify the active
engine, both groups' measured lines, and failures in either group.

The Unix Conda recipe installs the binding, ODBC wheel, and optional selected
Rust wheel in one offline pip invocation. Recipe tests still exercise both native
installation and cross-platform extraction, enforce the same 30-second timeout,
and verify that native installation uses one pip invocation.

### Install Local Formatting Hooks

From the repository root, with your Python 3.10+ development virtual environment
activated, run this once per clone (including existing clones):

```console
python -m pip install -r requirements-lint.txt
python -m pre_commit install --install-hooks
```

This installs both **pre-commit** and **pre-push** hooks on Windows, macOS, and
Linux. Devcontainers install them automatically. Git does not install hooks when
cloning, and installing Python dependencies alone does not activate them. Rerun
the commands if you recreate your virtual environment.

Copilot setup guidance lives in
[local-formatting.instructions.md](.github/instructions/local-formatting.instructions.md).
It directs Copilot to perform missing setup when starting a local editing task,
subject to tool permissions. Pulling `main` alone does not run setup.

- **On commit:** Black formats staged `.py` and `.pyi` files under `mssql_python`
  and `tests`. If it changes a file, the commit stops; review and stage the fixes,
  then commit again. Unstaged changes are temporarily saved and restored by
  pre-commit.
- **On push:** Black checks both directories in full, without modifying files,
  and blocks the push on formatting errors. This also catches formatting errors
  outside the files changed in your latest commit.
- **In CI:** the same full-directory hook, pinned Black version, and
  `pyproject.toml` settings are used. Flake8, Pylint, mypy, clang-format, and
  cpplint remain informational, matching the existing CI policy.

Run the CI formatting check before opening a PR:

```console
python -m pre_commit run black-check --all-files --hook-stage pre-push
```

To fix formatting, run the pinned formatter, review the changes, and stage the
affected files before retrying your commit or push:

```console
python -m pre_commit run black --all-files
```

The formatter returns a nonzero status when it changes files; rerun after
reviewing the fixes. Hook environments need network access on first installation
and when the pinned version changes. The checks do not need a native build or a
SQL Server.

**Repository enforcement:** local hooks can be bypassed and cannot prevent
someone from opening a GitHub PR. Maintainers must require the **Linting Summary**
status check in the `main` branch ruleset/branch protection, with bypasses
restricted, to prevent merging a PR with failing formatting. The lint workflow
runs for every PR, including documentation-only changes, so a required check is
not left pending by path filters. Hook installation is a contributor setup step,
not a repository-wide setting.

When upgrading Black, update its revision in `.pre-commit-config.yaml` and run
both commands above; local hooks and CI then use the new version together.

### For External Contributors

If you are an external contributor (not a Microsoft organization member), please follow these steps:

1. **Create a GitHub Issue First**: Before submitting a pull request, create a GitHub issue describing the bug, feature request, or improvement you want to contribute.
2. **Link the Issue in Your PR**: When you submit your pull request, please use the PR template and include a link to the GitHub issue in the PR description using the format: `https://github.com/microsoft/mssql-python/issues/XXX`
3. **Follow PR Guidelines**: Ensure your PR title follows the required prefix format (FEAT:, FIX:, DOC:, etc.) and includes a meaningful summary.

### For Microsoft Organization Members

If you are a Microsoft organization member (internal contributor):

1. **Create an ADO Work Item**: Follow your internal process to create an Azure DevOps (ADO) work item.
2. **Link the ADO Work Item**: Include the ADO work item link in your PR description using the format: `https://sqlclientdrivers.visualstudio.com/.../workitems/edit/ID`
3. **Follow PR Guidelines**: Ensure your PR title follows the required prefix format and includes a meaningful summary.

## Pull Request Requirements

All pull requests must include:

- **Valid Title Prefix**: Your PR title must start with one of: `FEAT:`, `CHORE:`, `FIX:`, `DOC:`, `STYLE:`, `REFACTOR:`, `PERF:`, `RELEASE:`, or `AI:`
- **Meaningful Summary**: Include a clear description of your changes under the "### Summary" section in the PR description (minimum 10 characters)
- **Issue/Work Item Link** (only one required): 
  - External contributors: Link to a GitHub issue
  - Microsoft org members: Link to an ADO work item

Use `AI:` for changes to AI tooling, agents, skills, prompts, or AI-assisted
development workflows. It describes the subject of the change, not whether
AI helped write it; ordinary driver fixes and features keep their usual prefixes.

## Type Checking

The typing harness checks Python source (`.py`) and stub (`.pyi`) files recursively
under `mssql_python` only, excluding generated `build` directories and their
downloaded third-party sources. `tests` and `mssql_python_odbc` are not targets of
this typing gate. Focused consumer fixtures also check supported input-size resets,
positional tuple/list batches, and pyformat dictionary batches against the package
exports and public stub. It does not execute the checked code or require a live
database; the existing runtime test jobs are unchanged.

After installing `requirements.txt` and building the native extension using
`.github/prompts/build-ddbc.prompt.md`, run:

```console
python -m pytest tests/test_typing.py -m typing -v
```

The harness runs mypy in strict mode, including checks inside unannotated function
bodies. It reports source, stub, and import errors without suppressing errors in
the driver. Explicit package bases resolve module names from the repository root.
Keep the mypy version pinned in `requirements.txt` aligned
with the existing locked development dependencies.

To run the same package check directly:

```console
python -m mypy --config-file= --strict --explicit-package-bases --exclude "(^|/)build/" --no-incremental mssql_python
```

Private `_ddbc_types.pyi` and `_pycore_types.pyi` declarations describe the native
boundaries; they do not replace or hide the Python implementations from mypy.
Keep these declarations aligned with the C++/Rust APIs, and keep the static
constant declarations aligned with the dynamically exported integer aliases.
The dependency tests check the native export names and constant declaration parity.

The existing required `MSSQL-Python-PR-Validation` pipeline runs the harness once,
in the Ubuntu CodeQL job immediately after its native build. Typing failures fail
the pipeline and block PR merging; no separate GitHub workflow or required check
is needed. The `typing` marker is excluded from default pytest runs so the same
static checks are not repeated across the database/OS matrix.
