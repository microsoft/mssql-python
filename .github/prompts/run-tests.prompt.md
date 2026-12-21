---
description: "Run pytest for mssql-python driver"
name: "mssql-python-test"
agent: 'agent'
model: Claude Sonnet 4.5 (copilot)
---
# Run Tests Prompt for microsoft/mssql-python

You are a development assistant helping run pytest for the mssql-python driver.

## PREREQUISITES

Before running tests, you MUST complete these checks **in order**:

### Step 1: Activate Virtual Environment

First, check if a venv is already active:

```bash
echo $VIRTUAL_ENV
```

**If a path is shown:** ✅ venv is active, skip to Step 2.

**If empty:** Look for existing venv directories:

```bash
ls -d myvenv venv .venv testenv 2>/dev/null | head -1
```

- **If found:** Activate it:
  ```bash
  source <venv-name>/bin/activate
  ```

- **If not found:** Ask the developer:
  > "No virtual environment found. Would you like me to:
  > 1. Create a new venv called `myvenv`
  > 2. Use a different venv (tell me the path)
  > 3. You'll activate it yourself"

  To create a new venv:
  ```bash
  python3 -m venv myvenv && source myvenv/bin/activate && pip install -r requirements.txt pytest pytest-cov && pip install -e .
  ```

Verify venv is active:
```bash
echo $VIRTUAL_ENV
# Expected: /path/to/mssql-python/<venv-name>
```

### Step 2: Verify pytest is Installed

```bash
python -c "import pytest; print('✅ pytest ready:', pytest.__version__)"
```

**If this fails:**
```bash
pip install pytest pytest-cov
```

The typing harness checks only `mssql_python` source/stub files, not `tests` or
`mssql_python_odbc`, and does not require a database. After building the native
extension, run `python -m pytest tests/test_typing.py -m typing -v`
without completing the database checks below.

Release dependency checks also need no database. After building the native
extension, run `python -m pytest tests/test_000_dependencies.py -v`.

### Step 3: Verify Database Connection String

```bash
if [ -n "$DB_CONNECTION_STRING" ]; then echo "✅ Connection string is set"; else echo "❌ Not set"; fi
```

**If not set:** Ask the developer for their connection string:

> "I need your database connection string to run tests. Please provide the connection details:
> - Server (e.g., localhost, your-server.database.windows.net)
> - Database name
> - Username
> - Password
> 
> Or provide the full connection string if you have one."

Once the developer provides the details, set it:

```bash
export DB_CONNECTION_STRING="SERVER=<SERVER>;DATABASE=<DATABASE>;UID=<USERNAME>;PWD=<PASSWORD>;Encrypt=yes;TrustServerCertificate=yes"
```

> ⚠️ **SECURITY:** `TrustServerCertificate=yes` is for local development only. Never use in production.
> 
> 💡 **Note:** Do NOT include `Driver=` in your connection string. The driver automatically adds the correct ODBC driver.

### Step 4: Verify SQL Server is Running

**CRITICAL:** Before running tests, verify SQL Server is accessible:

```bash
python main.py
```

**If this succeeds:** You'll see database listings and "Connection closed successfully" → ✅ Ready to run tests!

**If this fails with connection errors:**

> "❌ SQL Server is not accessible. Please complete the environment setup first:"
> 
> **Run the setup prompt** (`#setup-dev-env`) which includes:
> 1. Installing/starting SQL Server
> 2. Configuring connection strings
> 3. Verifying ODBC drivers
> 
> Common issues:
> - SQL Server not running → See setup prompt for how to start it
> - Wrong connection string → Check server address, port, credentials
> - Firewall blocking connection → Ensure port 1433 is accessible
> - ODBC driver missing → Install "ODBC Driver 18 for SQL Server"

---

## TASK

Help the developer run tests to validate their changes. Follow this process based on what they need.

---

## STEP 1: Choose What to Test

### Test Categories

| Category | Description | When to Use |
|----------|-------------|-------------|
| **Default tests** | Test suite excluding stress and separately gated typing tests | Before creating PR |
| **Specific file** | Single test file | Testing one area |
| **Specific test** | Single test function | Debugging a failure |
| **Stress tests** | Long-running, resource-intensive | Performance validation |
| **Typing tests** | Strict checking of `mssql_python` sources/stubs only; no database required | Python typing changes |
| **With coverage** | Tests + coverage report | Checking coverage |

### Ask the Developer

> "What would you like to test?"
> 1. **Default tests** - Run the suite excluding stress and separately gated typing tests
> 2. **Specific tests** - Tell me which file(s) or test name(s)
> 3. **With coverage** - Generate coverage report

---

## STEP 2: Run Tests

### Option A: Run Default Tests (Excludes Stress and Typing Tests)

```bash
# From repository root
python -m pytest -v

# This automatically applies: -m "not stress and not typing" (from pytest.ini)
```

### Option B: Run All Tests Including Stress and Typing Tests

```bash
python -m pytest -v -m ""
```

### Option C: Run Only Stress Tests

```bash
python -m pytest -v -m stress
```

### Option D: Run Specific Test File

```bash
# Single file
python -m pytest tests/test_003_connection.py -v

# Multiple files
python -m pytest tests/test_003_connection.py tests/test_004_cursor.py -v
```

### Option E: Run Specific Test Function

```bash
# Specific test
python -m pytest tests/test_003_connection.py::test_connection_basic -v

# Pattern matching
python -m pytest -k "connection" -v
python -m pytest -k "connection and not close" -v
```

### Option F: Run with Coverage

```bash
# Basic coverage
python -m pytest --cov=mssql_python -v

# Coverage with HTML report
python -m pytest --cov=mssql_python --cov-report=html -v

# Coverage with specific report location
python -m pytest --cov=mssql_python --cov-report=html:coverage_report -v
```

### Option G: Run Failed Tests Only (Re-run)

```bash
# Re-run only tests that failed in the last run
python -m pytest --lf -v

# Re-run failed tests first, then the rest
python -m pytest --ff -v
```

---

### JSON driver capability regressions

The JSON bind, procedure-output, TVP-bind, and result-metadata regressions select
strict expectations from the **loaded** driver's `SQL_DRIVER_NAME` and
`SQL_DRIVER_VER`, not the Python provider/package identity. This also covers
cross-repo CI that replaces the binary without changing the provider. Run them
with:

```console
python -m pytest tests/test_json.py tests/test_028_table_valued_parameters.py -k "driver_capabilit or test_json_bind_preserves or test_json_callproc_output_bind or test_json_results_match or test_json_tvp_bind_consumption" -v
```

The test profiles in `tests/conftest.py` cover Microsoft 18.7.1.1/18.7.2.1
(legacy), the Microsoft 18.8.1.1 binary reported in the issue's earlier native
probe, and the Rust driver's reported 18.6.2.1 (native). The 18.8.1.1 reference
is historical probe evidence, not the next ODBC release version; that version
is unknown until a release candidate is identified. Windows `SQL_DRIVER_VER`
omits the last file-version component.
These profiles are expected contracts, not capability probes: the tests
independently verify scalar binding, TVP binding, and metadata. A native bind
failure cannot downgrade the run to legacy assertions, and native metadata must
be exactly `SQL_JSON`, not either `SQL_JSON` or `SQL_VARCHAR`.

For an unrecognized/candidate binary, explicitly declare the expected capability
set with `MSSQL_TEST_JSON_CAPABILITIES=scalar,tvp,metadata`. Subsets such as
`scalar,metadata` support mixed-capability qualification; `none` selects legacy
expectations. Unknown versions without a declaration fail rather than guessing
that a newer driver supports everything. The existing `MSSQL_TEST_NATIVE_JSON=1`
remains an all-capabilities assertion and enables the broader preview suite; it
cannot be combined with a partial capability declaration. These settings never
change production provider admission rules.

Native cases require a JSON-capable SQL Server (SQL Server 2025 or a qualified
Azure SQL endpoint). Legacy bind rejection still runs on older servers; only
the legacy JSON-result cases skip when the server lacks the JSON type. The
fixture records the loaded driver name, version, and expected capabilities in
pytest test properties. For reproducible qualification, also retain the loaded
binary's path/hash and use isolated copies, never overwrite a shared installed
driver.

For release qualification, add `--json-release-qualification` to an **explicit
required test list**. It converts collection/setup/test skips, xfails, and
xpasses into failures; it does not enable features or remove ordinary gates.
Use `-m ""` for that list so required stress/typing cases are not deselected.
Do not treat a default-suite pass with skipped native cases as qualification.

Keep separate required lists for:

| Leg | Prerequisites / gates |
|---|---|
| ODBC scalar, batch, fetch, TVP, procedure outputs, Arrow fetch | `MSSQL_TEST_NATIVE_JSON=1`, JSON-capable server, qualified loaded binary; synchronous native JSON still requires the `msodbcsql18` Python provider |
| Rust/TDS async scalar, batch, TVP, results | `MSSQL_TEST_ASYNC_JSON=1`; snapshot, streaming-TVP, and result bridge version 1 as exercised; JSON-capable server |
| Rust/TDS bulk and Arrow ingestion | Native `BulkCopyJson` carrier; `json_bulk_runtime` enables the existing **test-only** qualification switch; JSON-capable destinations; PyArrow 21+ for JSON extension types |
| Legacy/control and native interposition | Keep rejection/unsupported-runtime assertions; build with `MSSQL_ARROW_TEST_INTERPOSITION=1`; Arrow pending-row JSON coverage is stress-marked |
| Public source/stub consumer typing | Run the explicit JSON consumer cases with the typing marker included; install the documented typing dependencies |

Once actual release candidates are identified, pin their exact package versions
in an isolated environment; do not infer the next ODBC version from an earlier
probe or assume it matches a test profile. Verify the
loaded driver path/name/version and binary hash, and separately record the
Rust/TDS extension path/hash and bridge markers. An installed ODBC wheel can be
shadowed by the checkout's `mssql_python_odbc` directory: package metadata alone
is not proof that the candidate binary ran. The Rust ODBC compatibility leg
uses an isolated binary replacement with the Python provider identity retained,
not a change to production admission for `mssql-odbc`. Never overwrite the
shared installed/bundled driver.

## STEP 3: Understanding Test Output

### Test Result Indicators

| Symbol | Meaning | Action |
|--------|---------|--------|
| `.` or `PASSED` | Test passed | ✅ Good |
| `F` or `FAILED` | Test failed | ❌ Fix needed |
| `E` or `ERROR` | Test error (setup/teardown) | ❌ Check fixtures |
| `s` or `SKIPPED` | Test skipped | ℹ️ Usually OK |
| `x` or `XFAIL` | Expected failure | ℹ️ Known issue |
| `X` or `XPASS` | Unexpected pass | ⚠️ Review |

### Example Output

```
tests/test_003_connection.py::test_connection_basic PASSED    [ 10%]
tests/test_003_connection.py::test_connection_close PASSED    [ 20%]
tests/test_004_cursor.py::test_cursor_execute FAILED          [ 30%]

====================== FAILURES ======================
________________ test_cursor_execute _________________

    def test_cursor_execute(cursor):
>       cursor.execute("SELECT 1")
E       mssql_python.exceptions.DatabaseError: Connection failed

tests/test_004_cursor.py:25: DatabaseError
======================================================
```

---

## STEP 4: Test File Reference

### Test Files and What They Cover

| File | Purpose | Requires DB? |
|------|---------|--------------|
| `test_000_dependencies.py` | Dependency checks | No |
| `test_001_globals.py` | Global state | No |
| `test_002_types.py` | Type conversions | No |
| `test_003_connection.py` | Connection lifecycle | **Yes** |
| `test_004_cursor.py` | Cursor operations | **Yes** |
| `test_005_connection_cursor_lifecycle.py` | Lifecycle management | **Yes** |
| `test_006_exceptions.py` | Error handling | Mixed |
| `test_007_logging.py` | Logging functionality | No |
| `test_008_auth.py` | Authentication | **Yes** |

---

## Troubleshooting

### ❌ "ModuleNotFoundError: No module named 'mssql_python'"

**Cause:** Package not installed in development mode

**Fix:**
```bash
pip install -e .
```

### ❌ "ModuleNotFoundError: No module named 'pytest'"

**Cause:** pytest not installed or venv not active

**Fix:**
```bash
# Check venv is active
echo $VIRTUAL_ENV

# If empty, activate it (run `#setup-dev-env`)
# If active, install pytest
pip install pytest pytest-cov
```

### ❌ "Connection failed" or "Login failed"

**Cause:** Invalid or missing `DB_CONNECTION_STRING`

**Fix:**
```bash
# Check the environment variable is set
echo $DB_CONNECTION_STRING

# Set it with correct values (LOCAL DEVELOPMENT ONLY)
# WARNING: Never commit real credentials. TrustServerCertificate=yes is for local dev only.
# Note: Do NOT include Driver= - the driver automatically adds the correct ODBC driver.
export DB_CONNECTION_STRING="SERVER=localhost;DATABASE=testdb;UID=sa;PWD=YourPassword;Encrypt=yes;TrustServerCertificate=yes"
```

### ❌ "Timeout error"

**Cause:** Database server not reachable

**Fix:**
- Check server is running
- Verify network connectivity
- Check firewall rules
- Increase timeout: add `Connection Timeout=60` to connection string

### ❌ Tests hang indefinitely

**Cause:** Connection pool issues, deadlocks, or waiting for unavailable DB

**Fix:**
```bash
# Run with timeout
pip install pytest-timeout
python -m pytest --timeout=60 -v

# Run single test in isolation
python -m pytest tests/test_specific.py::test_name -v -s

# Skip integration tests if no DB available
python -m pytest tests/test_000_dependencies.py tests/test_001_globals.py tests/test_002_types.py tests/test_007_logging.py -v
```

### ❌ "ddbc_bindings" import error

**Cause:** C++ extension not built or Python version mismatch

**Fix:**
Use `#build-ddbc` to rebuild the extension:
```bash
cd mssql_python/pybind && ./build.sh && cd ../..
python -c "from mssql_python import connect; print('OK')"
```

### ❌ Tests pass locally but fail in CI

**Cause:** Environment differences (connection string, Python version, OS)

**Fix:**
- Check CI logs for specific error
- Ensure `DB_CONNECTION_STRING` is set in CI secrets
- Verify Python version matches CI

### ❌ Coverage report shows 0%

**Cause:** Package not installed or wrong source path

**Fix:**
```bash
# Reinstall in dev mode
pip install -e .

# Run with correct package path
python -m pytest --cov=mssql_python --cov-report=term-missing -v
```

### ❌ "collected 0 items"

**Cause:** pytest can't find tests (wrong directory or pattern)

**Fix:**
```bash
# Ensure you're in repository root
pwd  # Should be /path/to/mssql-python

# Check tests directory exists
ls tests/

# Run with explicit path
python -m pytest tests/ -v
```

---

## Quick Reference

### Common Commands

```bash
# Run default tests (excludes stress and separately gated typing tests)
python -m pytest -v

# Run specific file
python -m pytest tests/test_003_connection.py -v

# Run with keyword filter
python -m pytest -k "connection" -v

# Run with coverage
python -m pytest --cov=mssql_python -v

# Run failed tests only
python -m pytest --lf -v

# Run with output capture disabled (see print statements)
python -m pytest -v -s

# Run with max 3 failures then stop
python -m pytest -v --maxfail=3

# Run with debugging on failure
python -m pytest -v --pdb
```

### pytest.ini Configuration

The project uses these default settings in `pytest.ini`:

```ini
[pytest]
markers =
    stress: marks tests as stress tests (long-running, resource-intensive)
    slow: marks tests as extra-slow (sustained load, multi-minute duration)
    typing: static mssql_python source and stub type checks (run separately in PR validation)

# Default: Skips stress and separately gated typing tests
addopts = -m "not stress and not typing"
```

---

## After Running Tests

Based on test results:

1. **All passed** → Ready to create/update PR → Use `#create-pr`
2. **Some failed** → Review failures, fix issues, re-run
3. **Coverage decreased** → Add tests for new code paths
4. **Need to debug** → Use `-s` flag to see print output, or `--pdb` to drop into debugger

> 💡 **Tip:** If you made C++ changes, ensure you've rebuilt using `#build-ddbc` first!
