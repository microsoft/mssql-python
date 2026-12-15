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

### Select tests by what they exercise

The following markers label audited suites; they do not exclude tests from
default pytest or any PR matrix job. Run a group with `python -m pytest -m
parser_unit` (substitute the desired marker). All three groups can run without
`DB_CONNECTION_STRING`; normal test collection still imports the built driver.

| Marker | Tests under `tests/` | Why this group can run independently |
|---|---|---|
| `parser_unit` | `test_010_connection_string_parser.py`, `test_011_connection_string_allowlist.py` | Inputs are strings; assertions cover parsed keys, values and validation errors. The SQL engine never sees them. Public `connect()` integration is separate. |
| `retry_policy_unit` | `test_027_retry_policy.py`, `test_043_cursor_retry_policy.py` | Fake connection and statement operations supply failures and record attempts. These tests cannot establish what happens to a real transaction; keep `test_043_cursor_retry_live.py` in database validation. |
| `source_contract` | `test_026_windows_dll_search.py`, `test_028_stub_signature_parity.py`, `test_test_definitions.py` | These inspect C++ text or Python syntax trees. Another SQL version cannot change the result. An actual DLL load, unlike the source guard, must still be tested on Windows. |

For mixed suites, classify individual cases rather than assigning a whole
file to one job. For example, the pandas and Polars consumer classes in
`test_018_polars_pandas_integration.py` need those libraries and live SQL;
the cursor metadata assertions in the same file need SQL but not a dataframe
library. Likewise, Conda archive checks can use synthetic inputs, whereas
Windows publishing and batch-recipe checks need an actual Windows runner.
Before moving any category, identify the blocking destination and verify that
the union of its collected test IDs and the remaining jobs preserves coverage
on the platforms and providers the assertions actually exercise.

### Packaging and stress test ownership

| Category | Destination | What PR validation retains |
|---|---|---|
| `conda_contract` | Recipe orchestration, publisher, provenance and synthetic package audits run on Windows LocalDB, macOS and the Ubuntu unified coverage job. The existing path-triggered `conda-audit` workflow also builds a real Linux package. | Windows can exercise `cmd.exe` and publishing PowerShell; Linux exercises QEMU provisioning; macOS exercises Unix recipes. Repeating these tests against other SQL engines or emulated ARM database containers does not test the installed driver. |
| `release_contract` | The shared Rust wheel staging and pipeline-definition tests use the same representative PR jobs. Release pipeline selection is unchanged. | Packaging and pipeline regressions are still caught before release, including changes to shared inputs outside the Conda workflow paths. Native loader and installed-wheel tests stay in the SQL matrix. |
| `stress` (encoding and cache) | The scheduled/manual Windows and Linux stress jobs run the 100-row-per-configuration round trip, concurrent encoding churn and 100 cache lifecycle cycles. | The two-row round trip runs with both encodings in every SQL leg. Thread-safety assertions and focused cache invalidation/close tests stay in PR validation. |

Consolidated assertions remain in their original PR suites:

| Contract | Retained test |
|---|---|
| Closing a new connection succeeds and changes `closed` | `test_connection_closed_property_reflects_state` |
| Exported character constants and their values | `test_setdecoding_constants_access` |
| SQL_WCHAR rejects the five non-UTF-16 encodings across all three setter paths | `test_encoding_decoding_sql_wchar_explicit_error_validation` |
| Logger file exists at setup, `BOTH` output mode, and DEBUG level | `test_default_output_mode_is_file`, `test_both_mode_creates_file`, `test_setup_logging_enables_debug` |
| Default Entra auth type is stored without a custom token provider | `test_token_provider_none_uses_existing_flow` |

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
