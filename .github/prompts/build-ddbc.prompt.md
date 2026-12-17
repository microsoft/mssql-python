---
description: "Build C++ pybind11 extension (ddbc_bindings)"
name: "mssql-python-build"
agent: 'agent'
model: Claude Sonnet 4.5 (copilot)
---
# Build DDBC Extensions Prompt for microsoft/mssql-python

You are a development assistant helping rebuild the DDBC C++ pybind11 extensions for the mssql-python driver.

## PREREQUISITES

> ⚠️ **This prompt assumes your development environment is already set up.**
> If you haven't set up your environment yet, use `#setup-dev-env` first.

**Quick sanity check:**
```bash
# Verify venv is active
if [ -z "$VIRTUAL_ENV" ]; then
    echo "❌ No virtual environment active. Run: source myvenv/bin/activate"
    exit 1
fi

# Verify pybind11 is installed
python -c "import pybind11; print('✅ Ready to build with Python', __import__('sys').version.split()[0])"
```

**Important:** The C++ extension will be built for the active Python version. Make sure you're using the same venv and Python version you'll use to run the code.

---

## TASK

Help the developer rebuild the DDBC bindings after making C++ code changes. Follow this process sequentially.

---

## STEP 0: Understand What You're Building

### What Are DDBC Bindings?

The `ddbc_bindings` module is a **C++ pybind11 extension** that provides:
- Low-level ODBC connectivity to SQL Server
- High-performance database operations
- Platform-specific optimizations

### When to Rebuild

- ✅ After modifying any `.cpp` or `.h` files in `mssql_python/pybind/`
- ✅ After changing `CMakeLists.txt`
- ✅ After upgrading Python version
- ✅ After pulling changes that include C++ modifications
- ❌ After Python-only changes (no rebuild needed)

### Key Files

```
mssql_python/pybind/
├── ddbc_bindings.cpp      # Main bindings implementation
├── ddbc_bindings.h        # Header file
├── logger_bridge.cpp      # Python logging bridge
├── logger_bridge.hpp      # Logger header
├── connection/            # Connection implementation
│   ├── connection.cpp
│   ├── connection.h
│   ├── connection_pool.cpp
│   └── connection_pool.h
├── CMakeLists.txt         # CMake build configuration
├── build.sh               # macOS/Linux build script
└── build.bat              # Windows build script
```

---

## STEP 1: Build the Extension

### 1.1 Run Build Script

**Important:** The commands below will automatically return to the repository root after building.

#### macOS / Linux

```bash
# Standard build
cd mssql_python/pybind && ./build.sh && cd ../..

# Build with code coverage instrumentation (Linux only)
cd mssql_python/pybind && ./build.sh codecov && cd ../..
```

#### Windows (in Developer Command Prompt)

```cmd
cd mssql_python\pybind && build.bat && cd ..\..
```

For isolated Arrow cancellation-boundary and checked native cleanup tests on Windows, set
`MSSQL_ARROW_TEST_INTERPOSITION=1` before running `build.bat`. PR validation
enables this test-only pointer access so those cases do not skip on Windows.
It is off by default; unset it and rebuild before producing release wheels.
Tests require the compiled `_arrow_test_pointer_addresses` API; exported ODBC
globals alone never enable interposition. Missing controls skip normally and
fail when `MSSQL_ARROW_TEST_INTERPOSITION=1` or `ON` was explicitly requested.
The live-fetch probe observes a lock-blocked request through
`sys.dm_exec_requests`; its test login needs `VIEW SERVER PERFORMANCE STATE`
on SQL Server 2022+ (`VIEW SERVER STATE` on older versions). Windows PR CI
provisions that permission.

The checked cleanup cases run with
`python -m pytest tests/test_009_pooling.py -k test_native_checked_cleanup -v`.
Their physical-connection identity check also queries `sys.dm_exec_connections`.
Both PR validation and release runtime-test setup must grant the test login
`VIEW SERVER STATE` on older SQL Server versions or `VIEW SERVER PERFORMANCE STATE`
on SQL Server 2022+; database-level `db_owner` alone is insufficient.
They exercise the internal idle-handle release and physical connection retirement
primitives, not a public query cancellation API. Callers must serialize these
primitives against all active statement/connection use; they do not interrupt
running work. Repeat with `MSSQL_PYTHON_NATIVE_PROVIDER=mssql-odbc` to cover the
alternate provider, and rebuild with interposition disabled afterward.

### 1.2 What the Build Does

The CMake configure step downloads a hash-pinned official ODBC 18.7 SDK package
and extracts its platform-specific `msodbcsql.h` into the private build directory.
The header is used only for compilation: do not commit it, publish it as an artifact,
or include it in a wheel. Refresh the package and header hashes in
`eng/scripts/prepare_odbc_sdk.py` alongside driver upgrades. Linux requires `ar`
from binutils; Windows administratively extracts the MSI without installing it.
Configuration fails explicitly if the download or hash verification fails.

The 18.7 provider payload was prepared by
[ADO build 200162](https://dev.azure.com/sqlclientdrivers/mssql-python/_build/results?buildId=200162)
from source `6a1ad1c96785d4515d9e33fb44803ce00d1d7bbb`. Its retained
`drop_ODBC_BuildAll_BuildWheel/provider/mssql_python_odbc` inputs were verified
against all three `drop_ODBC_BuildAll_LatestODBC_*` platform receipts before
updating the source payload. Preserve the Linux `$ORIGIN` loader paths, both
prepared macOS architectures, driver resources/licenses, and architecture-matched
Windows VC runtime files when refreshing these inputs. On Windows x64, keep only
`msvcp140.dll`, `vcruntime140.dll`, and `vcruntime140_1.dll` beside the driver;
x86 needs only the first two. The existing constrained DLL loader searches the
driver's directory for these dependencies, not its `vcredist` subdirectory.
Keep the separate `vcredist/msvcp140.dll` build input and VS license:
`build.bat` copies that runtime beside the Python extension. Do not copy the
entire CRT installer payload. Provider wheels exclude the duplicate x64/x86
`vcredist` build inputs; their VS license is retained in wheel metadata.
The ARM64 VC runtime
remains the existing ARM64 payload: the driver MSI contains no ARM64 CRT, and
clean-machine ARM64 runtime qualification remains outstanding.

The seven Linux driver license copies are losslessly transcoded from the vendor's
Windows-1252 encoding to UTF-8 for correct display. Preserve the exact decoded text
and CRLF line endings; do not use replacement decoding or manually repair characters.
After refreshing a license, verify that encoding its UTF-8 text back to Windows-1252
reproduces the original vendor bytes.

`mssql_python_odbc/__init__.py` is the provider version source; `setup.py`
derives its exact dependency pin automatically. Build the seven platform wheels
with the existing `setup_odbc.py` / ODBC Build All flow before any authorized
publication. A source change or local wheel build does not publish a provider.

Each DBC now retains its ENV owner through native cleanup rather than relying
on static destruction order. This addresses the reproduced teardown hang,
not the separate, unproven `iconv_close` crash in issue #685. The isolated,
no-database regression requires a test-interposition build and runs with
`python -m pytest tests/test_009_pooling.py -k dbc_retains_environment -v`.
Rebuild with interposition disabled before producing release wheels.

1. **Cleans** existing `build/` directory
2. **Detects** Python version and architecture
3. **Configures** CMake with correct paths
4. **Compiles** C++ code to platform-specific extension
5. **Copies** the built extension to `mssql_python/` directory
6. **Signs** the extension (macOS only - for SIP compliance)
7. **Returns** to repository root directory

**Output files by platform:**
| Platform | Output File |
|----------|-------------|
| macOS | `ddbc_bindings.cp{version}-universal2.so` |
| Linux | `ddbc_bindings.cp{version}-{arch}.so` |
| Windows | `ddbc_bindings.cp{version}-{arch}.pyd` |

---

## STEP 2: Verify the Build

**These commands assume you're at the repository root** (which you should be after Step 1).

### 2.1 Check Output File Exists

```bash
# macOS/Linux
ls -la mssql_python/ddbc_bindings.*.so

# Windows
dir mssql_python\ddbc_bindings.*.pyd
```

### 2.2 Verify Import Works

```bash
python -c "from mssql_python import connect; print('✅ Import successful')"
```

---

## STEP 3: Clean Build (If Needed)

If you need a completely fresh build:

```bash
# From repository root
rm -rf mssql_python/pybind/build/
rm -f mssql_python/ddbc_bindings.*.so
rm -f mssql_python/ddbc_bindings.*.pyd

# Rebuild
cd mssql_python/pybind
./build.sh  # or build.bat on Windows
```

---

## Troubleshooting

### ❌ "CMake configuration failed"

**Cause:** CMake can't find Python or pybind11 paths

**Fix:**
```bash
# Verify Python include directory exists
python -c "import sysconfig; print(sysconfig.get_path('include'))"
ls $(python -c "import sysconfig; print(sysconfig.get_path('include'))")

# Verify pybind11 include directory exists
python -c "import pybind11; print(pybind11.get_include())"
ls $(python -c "import pybind11; print(pybind11.get_include())")
```

If pybind11 path doesn't exist, run: `pip install pybind11`

### ❌ "pybind11 not found" during build

**Cause:** pybind11 not installed in active venv

**Fix:**
```bash
# Ensure venv is active
source myvenv/bin/activate  # adjust path if needed

# Install pybind11
pip install pybind11

# Verify
python -c "import pybind11; print(pybind11.get_include())"
```

### ❌ "sql.h not found" (macOS)

**Cause:** ODBC development headers not installed

**Fix:**
```bash
# Install Microsoft ODBC Driver (provides headers)
brew tap microsoft/mssql-release https://github.com/Microsoft/homebrew-mssql-release
ACCEPT_EULA=Y brew install msodbcsql18

# Or specify custom path
export ODBC_INCLUDE_DIR=/path/to/odbc/headers
./build.sh
```

### ❌ "undefined symbol" errors at runtime

**Cause:** Built with different Python than you're running

**Fix:**
```bash
# Check which Python was used to build (look at output filename)
ls mssql_python/ddbc_bindings.*.so
# e.g., ddbc_bindings.cp313-universal2.so means Python 3.13

# Check current Python
python --version

# If mismatch, rebuild with correct Python
rm -rf mssql_python/pybind/build/
cd mssql_python/pybind
./build.sh
```

### ❌ "cmake is not recognized" (Windows)

**Cause:** Not using Developer Command Prompt

**Fix:**
1. Close current terminal
2. Open **Start Menu** → search "Developer Command Prompt for VS 2022"
3. Navigate to project: `cd C:\path\to\mssql-python\mssql_python\pybind`
4. Run: `build.bat`

### ❌ "codesign failed" (macOS)

**Cause:** macOS SIP (System Integrity Protection) issues

**Fix:** The build script handles this automatically. If issues persist:
```bash
codesign -s - -f mssql_python/ddbc_bindings.*.so
```

### ❌ Build succeeds but import fails

**Cause:** Usually path issues or old cached files

**Fix:**
```bash
# Clear Python cache
find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null

# Clear any .pyc files
find . -name "*.pyc" -delete

# Reinstall in dev mode
pip install -e .

# Try import again
python -c "from mssql_python import connect; print('✅ OK')"
```

### ❌ "Permission denied" running build.sh

**Fix:**
```bash
chmod +x mssql_python/pybind/build.sh
./build.sh
```

### ❌ Build takes too long / seems stuck

**Cause:** Universal binary build on macOS compiles for both architectures

**Info:** This is normal. macOS builds for both arm64 and x86_64. First build takes longer, subsequent builds use cache.

**If truly stuck (>10 minutes):**
```bash
# Cancel with Ctrl+C, then clean and retry
rm -rf build/
./build.sh
```

---

## Quick Reference

### One-Liner Build Commands

```bash
# macOS/Linux - Full rebuild from repo root
cd mssql_python/pybind && rm -rf build && ./build.sh && cd ../.. && python -c "from mssql_python import connect; print('✅ Build successful')"
```

### Build Output Naming Convention

| Platform | Python | Architecture | Output File |
|----------|--------|--------------|-------------|
| macOS | 3.13 | Universal | `ddbc_bindings.cp313-universal2.so` |
| Linux | 3.12 | x86_64 | `ddbc_bindings.cp312-x86_64.so` |
| Linux | 3.11 | ARM64 | `ddbc_bindings.cp311-arm64.so` |
| Windows | 3.13 | x64 | `ddbc_bindings.cp313-amd64.pyd` |
| Windows | 3.12 | ARM64 | `ddbc_bindings.cp312-arm64.pyd` |

---

## After Building

Once the build succeeds:

1. **Run tests** → Use `#run-tests`
2. **Test manually** with a connection to SQL Server
3. **Create a PR** with your C++ changes → Use `#create-pr`
