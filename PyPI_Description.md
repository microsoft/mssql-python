# General Availability Release
 
mssql‑python is now Generally Available (GA) as Microsoft’s official Python driver for SQL Server, Azure SQL, and SQL databases in Fabric. This release delivers a production‑ready, high‑performance, and developer‑friendly experience.
 
## What makes mssql-python different?
 
### Powered by DDBC – Direct Database Connectivity
 
Most Python SQL Server drivers, including pyodbc, route calls through the Driver Manager, which has slightly different implementations across Windows, macOS, and Linux. This results in inconsistent behavior and capabilities across platforms. Additionally, the Driver Manager must be installed separately, creating friction for both new developers and when deploying applications to servers.
 
At the heart of the mssql-python driver is DDBC (Direct Database Connectivity) — a lightweight, high-performance C++ layer that replaces the platform’s Driver Manager.
 
Key Advantages:
 
- Provides a consistent, cross-platform backend that handles connections, statements, and memory directly.
- Interfaces directly with the native SQL Server drivers.
- Integrates with the same TDS core library that powers the ODBC driver.
 
### Why is this architecture important?
 
By simplifying the architecture, DDBC delivers:
 
- Consistency across platforms
- Lower function call overhead
- Zero external dependencies on Windows (`pip install mssql-python` is all you need)
- Full control over connections, memory, and statement handling
 
### Built with PyBind11 + Modern C++ for Performance and Safety
 
To expose the DDBC engine to Python, mssql-python uses PyBind11 – a modern C++ binding library.

PyBind11 provides:
 
- Native-speed execution with automatic type conversions
- Memory-safe bindings
- Clean and Pythonic API, while performance-critical logic remains in robust, maintainable C++.
 
## What's new in v1.20.0

### Enhancements

- **ODBC Provider Upgrade** - Upgrade `mssql-python-odbc` from 18.6.2.2 to 18.7.2.1, bundling Windows ODBC 18.7.1.1 and Linux/macOS ODBC 18.7.2.1 (#955).
- **Rust Runtime Upgrade** - Upgrade `mssql-python-rs` from 0.5.0 to 0.6.0, including vector bulk-copy bridges and conversion reliability improvements *(via `mssql-python-rs`)* (#960).
- **Statement Retry Policy** - Add explicit cursor-level and per-execution `RetryPolicy` support for eligible transient failures, with transaction, cancellation, and result-advancement guardrails; statement retries remain opt-in (#908).
- **Azure SQL Connection Retries** - Recognize selected structured Azure SQL transient and throttling error numbers during opt-in connection retries. Live cursors are not transparently reconnected or replayed (#954).
- **Multi-Statement Result Navigation** - Add `skip_non_query_results=True` to synchronous connection and cursor `execute()`, with consumed completion counts in `cursor.skipped_rowcounts`; default navigation and subsequent `nextset()` behavior remain unchanged (#944).
- **Lower Fetch Memory Usage** - Reduce resident memory for wide bounded text buffers in `fetchall()` and defer optional initialization. The existing fetch buffer budget is also included in this release's source; virtual capacity and LOB behavior are unchanged (#933, #919).
- **Repeated Parameter Binding Reuse** - Reuse compatible statement-owned native buffers and bindings across repeated `execute()` calls, including mixed scalar and NULL parameters, while preserving per-execution validation and fallback paths (#952, #956).
- **Native vector support (FLOAT32 and FLOAT16)** - mssql-python now supports SQL Server's VECTOR data type, with both FLOAT32 and FLOAT16 base types. It is opt-in: set `VectorTypeSupport="v1"` (FLOAT32 only) or `"v2"` (FLOAT32 and FLOAT16) on the connection. The default stays off, so existing apps behave exactly as before (#903).

### Bug Fixes

- **Access-Token Buffer Validation** - Reject malformed access-token buffers before ODBC calls or pool checkout, preventing native crashes and validation bypass through warmed pools (#923).
- **Native Buffer Safety** - Validate caller-controlled row counts, allocation arithmetic, parameter metadata cardinality, and binary/wide-character input before crossing native boundaries (#802).
- **Connection Pool Capacity** - Preserve in-flight capacity reservations and reject stale reuse when pool close/reset races a failed connection open, preventing pool-size drift (#797).
- **macOS Driver Reliability** - Include the newer provider's fixes for encrypted connections in tested OpenSSL configurations and concurrent ARM64 fetch/TLS failures (#955).
- **Native Shutdown Ownership** - Retain the shared ODBC environment owner until connection-handle cleanup to prevent a shutdown-ordering hang (#955).
- **Rust Conversion Reliability** - Include bulk-copy decimal rounding and source-failure handling improvements, plus strict UTF-8 decoding errors *(via `mssql-python-rs`)* (#960).

For more information, please visit the project link on Github: https://github.com/microsoft/mssql-python
 
If you have any feedback, questions or need support please mail us at mssql-python@microsoft.com.
 
## What's Next
 
As we continue to refine the driver and add new features, you can expect regular updates, optimizations, and bug fixes. We encourage you to contribute, provide feedback and report any issues you encounter, as this will help us improve the driver.
