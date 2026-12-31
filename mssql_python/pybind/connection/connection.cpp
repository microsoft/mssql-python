// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

#include "connection/connection.h"
#include "connection/connection_pool.h"
#include "utf_utils.h"
#include <algorithm>
#include <cstdio>
#include <limits>
#include <memory>
#include <pybind11/pybind11.h>
#include <regex>
#include <string>
#include <utility>
#include <vector>

#define SQL_MAX_SMALL_INT 32767        // Maximum value for SQLSMALLINT
#define ACCESS_TOKEN_LENGTH_HEADER_SIZE 4
static constexpr SQLINTEGER kRegisteredApplicationAttribute = 1406;

// Logging uses LOG() macro for all diagnostic output
#include "logger_bridge.hpp"
#include "performance_counter.hpp"

static void validateAccessTokenStructure(const py::object& value) {
    const bool isBytes = py::isinstance<py::bytes>(value);
    if (!isBytes && !py::isinstance<py::bytearray>(value)) {
        ThrowStdException("SQL_COPT_SS_ACCESS_TOKEN must be supplied as bytes or bytearray.");
    }
    const Py_ssize_t bufferSize =
        isBytes ? PyBytes_GET_SIZE(value.ptr()) : PyByteArray_GET_SIZE(value.ptr());
    if (bufferSize < ACCESS_TOKEN_LENGTH_HEADER_SIZE ||
        bufferSize > std::numeric_limits<SQLINTEGER>::max()) {
        ThrowStdException(
            "Invalid SQL_COPT_SS_ACCESS_TOKEN structure: expected a 4-byte length "
            "header and a payload that fits SQLINTEGER.");
    }
    const char* data =
        isBytes ? PyBytes_AS_STRING(value.ptr()) : PyByteArray_AS_STRING(value.ptr());
    SQLUINTEGER payloadLength = 0;
    for (int i = 0; i < ACCESS_TOKEN_LENGTH_HEADER_SIZE; ++i) {
        payloadLength |=
            static_cast<SQLUINTEGER>(static_cast<unsigned char>(data[i])) << (8 * i);
    }
    if (payloadLength == 0 || payloadLength % 2 != 0 ||
        static_cast<size_t>(payloadLength) !=
            static_cast<size_t>(bufferSize - ACCESS_TOKEN_LENGTH_HEADER_SIZE)) {
        ThrowStdException(
            "Invalid SQL_COPT_SS_ACCESS_TOKEN structure: the length header must "
            "match a non-empty, even-length token payload.");
    }
}

static void validateAccessTokenAttributes(const py::dict& attrs) {
    // Match applyAttrsBefore's key conversion rather than Python dictionary equality.
    for (const auto& item : attrs) {
        int key;
        try {
            key = py::cast<int>(item.first);
        } catch (const py::cast_error&) {
            continue;
        } catch (const py::error_already_set&) {
            continue;
        }
        if (key == SQL_COPT_SS_ACCESS_TOKEN) {
            validateAccessTokenStructure(py::reinterpret_borrow<py::object>(item.second));
        }
    }
}

static bool isPythonFinalizing() {
    if (Py_IsInitialized() == 0) {
        return true;
    }
#if PY_VERSION_HEX >= 0x030D0000
    return Py_IsFinalizing() != 0;
#else
    return _Py_IsFinalizing() != 0;
#endif
}

static SqlHandlePtr getEnvHandle() {
    static SqlHandlePtr envHandle = []() -> SqlHandlePtr {
        LOG("Allocating ODBC environment handle");
        if (!SQLAllocHandle_ptr) {
            LOG("Function pointers not initialized, loading driver");
            DriverLoader::getInstance().loadDriver();
        }
        SQLHANDLE env = nullptr;
        SQLRETURN ret = SQLAllocHandle_ptr(SQL_HANDLE_ENV, SQL_NULL_HANDLE, &env);
        if (!SQL_SUCCEEDED(ret)) {
            ThrowStdException("Failed to allocate environment handle");
        }
        ret = SQLSetEnvAttr_ptr(env, SQL_ATTR_ODBC_VERSION,
                                reinterpret_cast<void*>(SQL_OV_ODBC3_80), 0);
        if (!SQL_SUCCEEDED(ret)) {
            ThrowStdException("Failed to set environment attributes");
        }
        return std::make_shared<SqlHandle>(static_cast<SQLSMALLINT>(SQL_HANDLE_ENV), env);
    }();

    return envHandle;
}

//-------------------------------------------------------------------------------------------------
// Implements the Connection class declared in connection.h.
// This class wraps low-level ODBC operations like connect/disconnect,
// transaction control, and autocommit configuration.
//-------------------------------------------------------------------------------------------------
Connection::Connection(const std::u16string& conn_str, bool use_pool)
    : _connStr(conn_str),
      _autocommit(false),
      _fromPool(use_pool),
      _lastUsed(std::chrono::steady_clock::now()) {
    PERF_TIMER("Connection::Connection");
    // An allocated DBC needs only a free until it has successfully connected.
    _cleanupState->disconnected = true;
    allocateDbcHandle();
}

Connection::~Connection() noexcept {
    disconnectNoThrow();
}

// Allocates connection handle
void Connection::allocateDbcHandle() {
    PERF_TIMER("Connection::allocateDbcHandle");
    // Fetch/initialize the shared env handle without holding the GIL (#671):
    // its first-time initialization runs under a C++ static-init guard and
    // emits log records; a thread waiting on that guard while holding the GIL
    // would deadlock the initializing thread that needs the GIL to log.
    auto envHandle = [&] {
        py::gil_scoped_release gil_release;
        return getEnvHandle();
    }();
    SQLHANDLE dbc = nullptr;
    LOG("Allocating SQL Connection Handle");
    SQLRETURN ret = SQLAllocHandle_ptr(SQL_HANDLE_DBC, envHandle->get(), &dbc);
    checkError(ret);
    _dbcHandle = std::make_shared<SqlHandle>(static_cast<SQLSMALLINT>(SQL_HANDLE_DBC), dbc,
                                            nullptr, std::move(envHandle));
}

void Connection::connect(const py::dict& attrs_before) {
    PERF_TIMER("Connection::connect");
    LOG("Connecting to database");
    // Apply access token before connect
    if (!attrs_before.is_none() && py::len(attrs_before) > 0) {
        LOG("Apply attributes before connect");
        applyAttrsBefore(attrs_before);
        if (_autocommit) {
            setAutocommit(_autocommit);
        }
    }
    SQLWCHAR* connStrPtr = reinterpretU16stringAsSqlWChar(_connStr);
    SQLRETURN ret;
    {
        // Release the GIL during the blocking ODBC connect call.
        // SQLDriverConnect involves DNS resolution, TCP handshake, TLS negotiation,
        // and SQL Server authentication — all pure I/O that doesn't need the GIL.
        // This allows other Python threads to run concurrently.
        py::gil_scoped_release release;
        PERF_TIMER("Connection::connect::SQLDriverConnect_call");
        ret = SQLDriverConnect_ptr(_dbcHandle->get(), nullptr, connStrPtr, SQL_NTS, nullptr,
                                   0, nullptr, SQL_DRIVER_NOPROMPT);
    }
    checkError(ret);
    _cleanupState->disconnected = false;
    updateLastUsed();
}

void Connection::disconnect(bool rollbackBeforeDisconnect) {
    PERF_TIMER("Connection::disconnect");
    clearResultMetadata(true);
    // Determine GIL state once, up front. disconnect() runs both from
    // pybind11-bound methods (GIL held) and from GIL-less destructor / shutdown
    // paths: Connection::~Connection() dropping the last shared_ptr, or teardown
    // running after the interpreter has been finalized. Every LOG()/LOG_ERROR()
    // below is gated on hasGil because LOG() acquires the GIL internally via
    // py::gil_scoped_acquire, which is unsafe when the GIL is not held — it can
    // hang or std::terminate during interpreter shutdown / stack unwinding.
    // Py_IsInitialized() is checked first: after Py_Finalize() the interpreter is
    // gone and PyGILState_Check() is unreliable, so treat "not initialized" as
    // "no GIL" and skip all Python calls. (#671 follow-up)
    bool hasGil = !isPythonFinalizing() && PyGILState_Check() != 0;
    if (_dbcHandle) {
        if (hasGil) {
            LOG("Disconnecting from database");
        }

        std::vector<SqlHandlePtr> childHandles;
        size_t originalSize = 0, afterCompactSize = 0, badHandleCount = 0;
        auto disconnectNative = [&]() {
            // Serialize explicit child free() calls as well as destruction.
            // This lock must be released before reacquiring the GIL or logging.
            std::lock_guard<std::mutex> cleanupLock(_cleanupState->mutex);
            // A previous teardown may have disconnected successfully but failed to free the DBC.
            if (_cleanupState->disconnected) {
                return static_cast<SQLRETURN>(SQL_SUCCESS);
            }
            {
                std::lock_guard<std::mutex> lock(_childHandlesMutex);
                originalSize = _childStatementHandles.size();
                _childStatementHandles.erase(
                    std::remove_if(_childStatementHandles.begin(), _childStatementHandles.end(),
                                   [](const std::weak_ptr<SqlHandle>& wp) { return wp.expired(); }),
                    _childStatementHandles.end());
                afterCompactSize = _childStatementHandles.size();
                childHandles.reserve(afterCompactSize);
                for (auto& weakHandle : _childStatementHandles) {
                    if (auto handle = weakHandle.lock()) {
                        if (handle->type() != SQL_HANDLE_STMT) {
                            ++badHandleCount;
                            continue;
                        }
                        childHandles.push_back(std::move(handle));
                    }
                }
            }
            if (rollbackBeforeDisconnect) {
                // Explicit SQL transactions need manual mode for SQLEndTran.
                // Never turn autocommit on here: that could commit abandoned work.
                SQLSetConnectAttr_ptr(_dbcHandle->get(), SQL_ATTR_AUTOCOMMIT,
                                     reinterpret_cast<SQLPOINTER>(SQL_AUTOCOMMIT_OFF), 0);
                SQLEndTran_ptr(SQL_HANDLE_DBC, _dbcHandle->get(), SQL_ROLLBACK);
            }
            SQLRETURN result = SQLDisconnect_ptr(_dbcHandle->get());
            if (SQL_SUCCEEDED(result)) {
                // Also cover children whose weak_ptr expired as their destructor
                // began waiting for this gate: they cannot appear in the snapshot.
                _cleanupState->disconnected = true;
                std::lock_guard<std::mutex> lock(_childHandlesMutex);
                for (const auto& handle : childHandles) {
                    handle->markImplicitlyFreed();
                }
                for (const auto& buffers : _cleanupState->failedBindingBuffers) {
                    buffers->release();
                }
                _cleanupState->failedBindingBuffers.clear();
                _childStatementHandles.clear();
                _allocationsSinceCompaction = 0;
            }
            return result;
        };

        SQLRETURN ret;
        if (hasGil) {
            py::gil_scoped_release release;
            ret = disconnectNative();
        } else {
            ret = disconnectNative();
        }
        if (!SQL_SUCCEEDED(ret)) {
            if (hasGil) {
                checkError(ret);
            } else {
                std::fputs("mssql-python: native disconnect failed\n", stderr);
            }
            // Keep ownership and child-handle tracking intact for a cleanup retry.
            return;
        }
        // Log after releasing _childHandlesMutex (#671): LOG()/LOG_ERROR() acquire
        // the GIL and must not run while a native mutex is held. Also gated on
        // hasGil so the GIL-less destructor / shutdown path never tries to log.
        if (hasGil) {
            LOG("Compacted child handles: %zu -> %zu (removed %zu expired)",
                originalSize, afterCompactSize, originalSize - afterCompactSize);
            LOG("Marking %zu child statement handles as implicitly freed", afterCompactSize);
            if (badHandleCount > 0) {
                LOG_ERROR("CRITICAL: %zu non-STMT handle(s) found in _childStatementHandles. "
                          "This will cause a handle leak!", badHandleCount);
            }
        }

        // Keep the native handle (and any pool reservation) until its release succeeds.
        ret = _dbcHandle->freeHandle();
        if (!SQL_SUCCEEDED(ret)) {
            if (hasGil) {
                checkError(ret);
            } else {
                std::fputs("mssql-python: native connection handle release failed\n", stderr);
            }
            return;
        }
        _dbcHandle.reset();
    } else if (hasGil) {
        LOG("No connection handle to disconnect");
    }
}

void Connection::disconnectNoThrow() noexcept {
    try {
        if (isPythonFinalizing()) {
            abandonDuringFinalization();
            return;
        }
        if (!_dbcHandle) {
            return;
        }
        // disconnect() already supports GIL-less cleanup. Drop the GIL once so
        // neither its diagnostics nor handle destruction can enter Python.
        if (PyGILState_Check()) {
            py::gil_scoped_release release;
            disconnect(true);
        } else {
            disconnect(true);
        }
    } catch (...) {
        std::fputs("mssql-python: unexpected failure during native connection cleanup\n", stderr);
    }
}

bool Connection::abortActiveArrayBindings() const {
    std::vector<SqlHandlePtr> handles;
    {
        std::lock_guard<std::mutex> lock(_childHandlesMutex);
        for (const auto& weakHandle : _childStatementHandles) {
            if (auto handle = weakHandle.lock()) {
                handles.push_back(std::move(handle));
            }
        }
    }
    // Releasing the last handle can acquire the cleanup gate; do it outside the list lock.
    bool aborted = false;
    for (const auto& handle : handles) {
        if (handle->bindingParameterArray) {
            // Fail the binding closed even if the following disconnect fails.
            handle->arrayBindingAborted = true;
            aborted = true;
        }
    }
    return aborted;
}

void Connection::abandonDuringFinalization() noexcept {
    {
        std::lock_guard<std::mutex> lock(_childHandlesMutex);
        _childStatementHandles.clear();
        _allocationsSinceCompaction = 0;
    }
    // SqlHandle::free() already suppresses SQLFreeHandle during finalization.
    // Clearing the shared pointer leaves process teardown to the operating system.
    _dbcHandle.reset();
}

void Connection::checkError(SQLRETURN ret) const {
    if (!SQL_SUCCEEDED(ret)) {
        ErrorInfo err = SQLCheckError_Wrap(SQL_HANDLE_DBC, _dbcHandle, ret);
        throw NativeDatabaseError(err);
    }
}

void Connection::clearResultMetadata(bool discardPendingRows,
                                     std::optional<int64_t> requestedAutocommit) {
    std::vector<SqlHandlePtr> handles;
    {
        std::lock_guard<std::mutex> lock(_childHandlesMutex);
        handles.reserve(_childStatementHandles.size());
        for (const auto& weakHandle : _childStatementHandles) {
            if (auto handle = weakHandle.lock()) {
                handles.push_back(std::move(handle));
            }
        }
    }
    // Pool checkout and setters without pending rows need no extra ODBC probe.
    if (requestedAutocommit &&
        std::any_of(handles.begin(), handles.end(),
                    [](const auto& handle) { return bool(handle->pendingArrowRows()); })) {
        const SQLINTEGER currentMode = getAutocommit() ? SQL_AUTOCOMMIT_ON : SQL_AUTOCOMMIT_OFF;
        discardPendingRows = *requestedAutocommit != currentMode;
    }
    // Releasing the last handle can acquire the connection cleanup gate.
    // Keep that destruction outside the child-list lock.
    for (const auto& handle : handles) {
        if (discardPendingRows) {
            handle->clearResult();
        } else {
            handle->resultMetadata.clear();
        }
    }
}

void Connection::commit() {
    PERF_TIMER("Connection::commit");
    _poolClean = false;
    _poolSessionReset = false;
    if (!_dbcHandle) {
        ThrowStdException("Connection handle not allocated");
    }
    updateLastUsed();
    LOG("Committing transaction");
    clearResultMetadata(true);
    SQLRETURN ret;
    {
        // Release the GIL during the blocking SQLEndTran network round-trip.
        py::gil_scoped_release release;
        ret = SQLEndTran_ptr(SQL_HANDLE_DBC, _dbcHandle->get(), SQL_COMMIT);
    }
    checkError(ret);
}

void Connection::rollback() {
    PERF_TIMER("Connection::rollback");
    _poolClean = false;
    _poolSessionReset = false;
    if (!_dbcHandle) {
        ThrowStdException("Connection handle not allocated");
    }
    updateLastUsed();
    LOG("Rolling back transaction");
    clearResultMetadata(true);
    SQLRETURN ret;
    {
        // Release the GIL during the blocking SQLEndTran network round-trip.
        py::gil_scoped_release release;
        ret = SQLEndTran_ptr(SQL_HANDLE_DBC, _dbcHandle->get(), SQL_ROLLBACK);
    }
    checkError(ret);
}

void Connection::setAutocommit(bool enable, bool force) {
    PERF_TIMER("Connection::setAutocommit");
    if (!enable) {
        _poolClean = false;
        _poolSessionReset = false;
    }
    if (!_dbcHandle) {
        ThrowStdException("Connection handle not allocated");
    }
    // Only successful native sanitation with no retained statement/raw handle
    // aliases proves ON. A new login or _autocommit alone is not proof.
    if (!force && enable && _dbcHandle->get() && _poolClean && !_poolProofDisabled) {
        clearResultMetadata();
        _autocommit = true;
        return;
    }
    SQLINTEGER value = enable ? SQL_AUTOCOMMIT_ON : SQL_AUTOCOMMIT_OFF;
    clearResultMetadata(true, value);
    LOG("Setting autocommit=%d", enable);
    SQLRETURN ret;
    {
        // Release the GIL during the blocking ODBC call. Holding the GIL
        // here can deadlock when the network path goes through another
        // Python thread (e.g. an in-process SSH tunnel via paramiko +
        // sshtunnel), since that thread also needs the GIL to run.
        py::gil_scoped_release release;
        ret = SQLSetConnectAttr_ptr(_dbcHandle->get(), SQL_ATTR_AUTOCOMMIT,
                                    reinterpret_cast<SQLPOINTER>(static_cast<SQLULEN>(value)), 0);
    }
    if (!SQL_SUCCEEDED(ret)) {
        _poolClean = false;
        checkError(ret);
    }
    if (value == SQL_AUTOCOMMIT_ON) {
        LOG("Autocommit enabled");
    } else {
        LOG("Autocommit disabled");
    }
    _autocommit = enable;
}

bool Connection::getAutocommit() const {
    if (!_dbcHandle) {
        ThrowStdException("Connection handle not allocated");
    }
    LOG("Getting autocommit attribute");
    SQLINTEGER value;
    SQLINTEGER string_length;
    SQLRETURN ret = SQLGetConnectAttr_ptr(_dbcHandle->get(), SQL_ATTR_AUTOCOMMIT, &value,
                                          sizeof(value), &string_length);
    if (!SQL_SUCCEEDED(ret)) {
        _poolClean = false;
        checkError(ret);
    }
    return value == SQL_AUTOCOMMIT_ON;
}

SqlHandlePtr Connection::allocStatementHandle() {
    PERF_TIMER("Connection::allocStatementHandle");
    // Invalidate before allocation (including failures), not by parsing SQL.
    // Every execution/catalog/fetch path, including direct native calls, needs
    // a statement handle. Retained handles also prevent re-establishing proof.
    _poolClean = false;
    _poolSessionReset = false;
    LOG("Allocating statement handle");
    // Keep the wrapper outside the lock scope: unwinding a failed registration
    // frees the statement through the same cleanup gate.
    SqlHandlePtr stmtHandle;
    bool compacted = false;
    size_t compactBefore = 0, compactAfter = 0;
    {
        py::gil_scoped_release release;
        std::lock_guard<std::mutex> cleanupLock(_cleanupState->mutex);
        if (_cleanupState->disconnected || !_dbcHandle) {
            ThrowStdException("Connection handle not allocated");
        }
        updateLastUsed();
        SQLHANDLE stmt = nullptr;
        SQLRETURN ret = SQLAllocHandle_ptr(SQL_HANDLE_STMT, _dbcHandle->get(), &stmt);
        if (!SQL_SUCCEEDED(ret)) {
            // Snapshot diagnostics before disconnect can overwrite/free the DBC.
            ErrorInfo err = SQLReadError(SQL_HANDLE_DBC, _dbcHandle->get(), ret);
            throw NativeDatabaseError(err);
        }
        stmtHandle = std::make_shared<SqlHandle>(static_cast<SQLSMALLINT>(SQL_HANDLE_STMT),
                                                stmt, _cleanupState);
        std::lock_guard<std::mutex> lock(_childHandlesMutex);
        
        // Track this child handle so we can mark it as implicitly freed when connection closes
        // Use weak_ptr to avoid circular references and allow normal cleanup
        _childStatementHandles.push_back(stmtHandle);
        _allocationsSinceCompaction++;

        // Compact expired weak_ptrs only periodically to avoid O(n²) overhead
        // This keeps allocation fast (O(1) amortized) while preventing unbounded growth
        // disconnect() also compacts, so this is just for long-lived connections with many cursors
        if (_allocationsSinceCompaction >= COMPACTION_INTERVAL) {
            compactBefore = _childStatementHandles.size();
            _childStatementHandles.erase(
                std::remove_if(_childStatementHandles.begin(), _childStatementHandles.end(),
                               [](const std::weak_ptr<SqlHandle>& wp) { return wp.expired(); }),
                _childStatementHandles.end());
            compactAfter = _childStatementHandles.size();
            _allocationsSinceCompaction = 0;
            compacted = true;
        }
    }  // Release lock

    // Log after releasing _childHandlesMutex (#671): LOG() acquires the GIL and
    // must not run while a native mutex is held.
    if (compacted) {
        LOG("Periodic compaction: %zu -> %zu handles (removed %zu expired)",
            compactBefore, compactAfter, compactBefore - compactAfter);
    }

    return stmtHandle;
}

SQLRETURN Connection::setAttribute(SQLINTEGER attribute, py::object value, bool& odbcCalled) {
    odbcCalled = false;
    _poolClean = false;
    _poolSessionReset = false;
    // A scalar login timeout only bounds connection establishment; it cannot
    // execute user work or retain a deferred buffer. Keep all other attributes
    // conservative, and never clear an earlier permanent invalidation.
    const bool scalarLoginTimeout =
        attribute == SQL_ATTR_LOGIN_TIMEOUT && PyLong_CheckExact(value.ptr());
    if (!scalarLoginTimeout) {
        _poolProofDisabled = true;
    }
    clearResultMetadata(attribute == SQL_ATTR_RESET_CONNECTION);
    LOG("Setting SQL attribute=%d", attribute);
    // SQLPOINTER ptr = nullptr;
    // SQLINTEGER length = 0;

    // Fail closed on a non-binary access token. SQL_COPT_SS_ACCESS_TOKEN (1256)
    // MUST be the raw [DWORD byte-length][UTF-16LE token] struct passed as
    // bytes/bytearray. If a caller supplies it as a py::str, the str->UTF-16
    // cast in the string branch below would mangle that struct; worse, the
    // Python identity-aware pool-key logic only hashes bytes/bytearray tokens,
    // so a str token slips through with the bare connection-string pool key and
    // two callers passing different str tokens against the same server could
    // share a pooled, authenticated connection. Reject any non-binary token at
    // this native boundary so the cross-identity invariant ("a token is present
    // => the pool key is never the bare connStr") holds regardless of how the
    // Connection was constructed.
    if (attribute == SQL_COPT_SS_ACCESS_TOKEN && !py::isinstance<py::bytes>(value) &&
        !py::isinstance<py::bytearray>(value)) {
        LOG("Rejecting non-binary SQL_COPT_SS_ACCESS_TOKEN (attribute=%d): access token "
            "must be bytes/bytearray",
            attribute);
        return SQL_ERROR;
    }

    if (attribute == SQL_COPT_SS_ACCESS_TOKEN) {
        validateAccessTokenStructure(value);
    }

    if (py::isinstance<py::int_>(value)) {
        // Get the integer value
        int64_t longValue;
        try {
            longValue = value.cast<int64_t>();
        } catch (const py::cast_error&) {
            _poolProofDisabled = true;
            throw;
        } catch (const py::error_already_set&) {
            _poolProofDisabled = true;
            throw;
        }
        if (scalarLoginTimeout &&
            (longValue < 0 ||
             static_cast<uint64_t>(longValue) > std::numeric_limits<SQLUINTEGER>::max())) {
            _poolProofDisabled = true;
        }
        if (attribute == SQL_ATTR_AUTOCOMMIT) {
            clearResultMetadata(true, longValue);
        }

        SQLRETURN ret;
        {
            // Release the GIL around the ODBC call for consistency with the
            // other connection-attribute paths; some attributes can block.
            py::gil_scoped_release release;
            odbcCalled = true;
            ret = SQLSetConnectAttr_ptr(
                _dbcHandle->get(), attribute,
                reinterpret_cast<SQLPOINTER>(static_cast<SQLULEN>(longValue)), SQL_IS_INTEGER);
        }

        if (!SQL_SUCCEEDED(ret)) {
            _poolProofDisabled = true;
            LOG("Failed to set integer attribute=%d, ret=%d", attribute, ret);
        } else {
            LOG("Set integer attribute=%d successfully", attribute);
        }
        return ret;
    } else if (py::isinstance<py::str>(value)) {
        try {
            // Store the value in a Connection-owned, per-attribute member
            // buffer so the memory remains valid for the lifetime of the
            // Connection object. Some ODBC connect attributes (notably
            // SQL_COPT_SS_ACCESS_TOKEN, 1256) are "deferred": the MS driver
            // stores the caller's pointer at SQLSetConnectAttr time and
            // dereferences it later during SQLDriverConnect to build the
            // FedAuth login packet. A stack-local buffer freed when this
            // function returns would cause a use-after-free during connect
            // (issue #594). Keying by attribute id also prevents a second
            // deferred attribute from invalidating the pointer stored for
            // the first.
            //
            // Lifetime: the buffer MUST outlive every potential dereference
            // of the deferred-attribute pointer by the driver, which
            // includes paths beyond the initial connect (Idle Connection
            // Resiliency re-auth on a dropped socket, transparent pool
            // checkout re-handshake). SQL_ATTR_RESET_CONNECTION (see
            // Connection::reset()) only wipes per-session state and does
            // NOT tear down the driver-side authentication context, so the
            // per-attribute buffers are NOT cleared on reset()/checkin;
            // they are released only when the Connection object itself is
            // destroyed.
            //
            // Note: attrs_before is applied once, sequentially, during
            // connect(); the Connection's attribute setters are not designed
            // for concurrent mutation from multiple threads.
            auto& buf = this->_attrStringBuffers[attribute];
            buf = value.cast<std::u16string>();

            SQLPOINTER ptr = reinterpretU16stringAsSqlWChar(buf);
            SQLINTEGER length =
                static_cast<SQLINTEGER>(buf.length() * sizeof(SQLWCHAR));

            SQLRETURN ret;
            {
                py::gil_scoped_release release;
                odbcCalled = true;
                ret = SQLSetConnectAttr_ptr(_dbcHandle->get(), attribute, ptr, length);
            }
            if (!SQL_SUCCEEDED(ret)) {
                LOG("Failed to set string attribute=%d, ret=%d", attribute, ret);
            } else {
                LOG("Set string attribute=%d successfully", attribute);
            }
            return ret;
        } catch (const std::exception& e) {
            LOG("Exception during string attribute=%d setting: %s", attribute, e.what());
            return SQL_ERROR;
        }
    } else if (py::isinstance<py::bytes>(value) || py::isinstance<py::bytearray>(value)) {
        try {
            // Store the value in a Connection-owned, per-attribute member
            // buffer so the memory remains valid for the lifetime of the
            // Connection object. SQL_COPT_SS_ACCESS_TOKEN (1256) is a
            // deferred attribute: the driver stores this pointer at
            // SQLSetConnectAttr time and dereferences it later during
            // SQLDriverConnect. A stack-local buffer freed when this
            // function returns would cause a use-after-free during connect
            // (issue #594, symptoms: SIGBUS on macOS, "Authentication
            // token is missing in the federated authentication message"
            // on Windows, TCP reset 0x2746 against Azure SQL). Keying by
            // attribute id also prevents a second deferred attribute from
            // invalidating the pointer stored for the first.
            //
            // Lifetime: the buffer MUST outlive every potential dereference
            // of the deferred-attribute pointer by the driver, which
            // includes paths beyond the initial connect:
            //   * Idle Connection Resiliency (ICR): if the underlying TCP
            //     connection drops while the connection sits idle in the
            //     pool, the driver transparently re-establishes it on the
            //     next use and re-runs the Login7 / FedAuth handshake,
            //     dereferencing the same stashed token pointer.
            //   * SQL_ATTR_RESET_CONNECTION pool checkin (see
            //     Connection::reset()) only wipes per-session state; the
            //     driver-side authentication context and the stashed
            //     deferred-attribute pointer are intentionally retained.
            // For these reasons the per-attribute buffers are NOT cleared
            // on reset()/checkin; they are released only when the
            // Connection object itself is destroyed.
            //
            // Note: attrs_before is applied once, sequentially, during
            // connect(); concurrent setAttribute() on the same Connection
            // from different threads is not a supported pattern.
            auto& buf = this->_attrBytesBuffers[attribute];
            buf = value.cast<std::string>();
            SQLPOINTER ptr = const_cast<char*>(buf.data());
            SQLINTEGER length = static_cast<SQLINTEGER>(buf.size());

            SQLRETURN ret;
            {
                py::gil_scoped_release release;
                odbcCalled = true;
                ret = SQLSetConnectAttr_ptr(_dbcHandle->get(), attribute, ptr, length);
            }
            if (!SQL_SUCCEEDED(ret)) {
                LOG("Failed to set binary attribute=%d, ret=%d", attribute, ret);
            } else {
                LOG("Set binary attribute=%d successfully (length=%d)", attribute, length);
            }
            return ret;
        } catch (const std::exception& e) {
            LOG("Exception during binary attribute=%d setting: %s", attribute, e.what());
            return SQL_ERROR;
        }
    } else {
        LOG("Unsupported attribute value type for attribute=%d", attribute);
        return SQL_ERROR;
    }
}

void Connection::applyAttrsBefore(const py::dict& attrs) {
    for (const auto& item : attrs) {
        int key;
        try {
            key = py::cast<int>(item.first);
        } catch (...) {
            continue;
        }

        // These pre-connect scalars cannot retain buffers or execute user work.
        // Registered identity is immutable after login and partitions Python pools.
        const bool preservePoolProof =
            (key == SQL_ATTR_AUTOCOMMIT || key == kRegisteredApplicationAttribute) &&
            PyLong_CheckExact(item.second.ptr());
        const bool poolProofDisabled = _poolProofDisabled;
        bool odbcCalled;
        SQLRETURN ret = setAttribute(key, py::reinterpret_borrow<py::object>(item.second),
                                    odbcCalled);
        if (preservePoolProof) {
            _poolProofDisabled = poolProofDisabled;
        }
        if (!SQL_SUCCEEDED(ret)) {
            std::string attrName = std::to_string(key);
            std::string errorMsg = "Failed to set attribute " + attrName + " before connect";
            ErrorInfo error;
            // Local validation/conversion failures leave previous DBC diagnostics intact.
            if (odbcCalled) {
                error = SQLCheckError_Wrap(SQL_HANDLE_DBC, _dbcHandle, ret);
            }
            throw NativeDatabaseError(error, errorMsg);
        }
    }
}

bool Connection::isAlive() const {
    if (!_dbcHandle) {
        ThrowStdException("Connection handle not allocated");
    }
    SQLUINTEGER status;
    SQLRETURN ret =
        SQLGetConnectAttr_ptr(_dbcHandle->get(), SQL_ATTR_CONNECTION_DEAD, &status, 0, nullptr);
    return SQL_SUCCEEDED(ret) && status == SQL_CD_FALSE;
}

bool Connection::reset(unsigned int timeoutSeconds, bool autocommit) {
    if (!_dbcHandle) {
        ThrowStdException("Connection handle not allocated");
    }
    if (_cleanupState->childFreeFailed) {
        _poolClean = false;
        _poolSessionReset = false;
        LOG("Cannot reuse connection after a statement handle failed to free");
        return false;
    }
    const bool sessionClean = _poolClean && _poolSessionReset && !_poolProofDisabled;
    clearResultMetadata(true);
    // Login and statement timeouts do not bound connection-attribute calls.
    // Keep a finite connection timeout through reset and lease configuration;
    // retain it on failure so discarding the candidate is bounded too (#854).
    SQLULEN originalTimeout = 0;
    SQLRETURN ret = SQLGetConnectAttr_ptr(_dbcHandle->get(), SQL_ATTR_CONNECTION_TIMEOUT,
                                         &originalTimeout, 0, nullptr);
    if (!SQL_SUCCEEDED(ret)) {
        LOG("Failed to read pooled connection timeout (ret=%d). Marking as dead.", ret);
        return false;
    }
    const SQLULEN validationTimeout = originalTimeout > 0
        ? std::min(originalTimeout, static_cast<SQLULEN>(timeoutSeconds))
        : static_cast<SQLULEN>(timeoutSeconds);
    {
        py::gil_scoped_release release;
        ret = SQLSetConnectAttr_ptr(
            _dbcHandle->get(), SQL_ATTR_CONNECTION_TIMEOUT,
            reinterpret_cast<SQLPOINTER>(validationTimeout), SQL_IS_UINTEGER);
    }
    if (!SQL_SUCCEEDED(ret)) {
        LOG("Failed to set pooled connection timeout (ret=%d). Marking as dead.", ret);
        return false;
    }
    if (!sessionClean) {
        LOG("Resetting connection via SQL_ATTR_RESET_CONNECTION");
        // NOTE: SQL_ATTR_RESET_CONNECTION is a pool-checkin reset: it asks the
        // driver to wipe per-session state (temp tables, open cursors, SET
        // options, etc.) on the next use. It does NOT tear down the underlying
        // TCP/TLS connection nor the driver-side authentication context, and
        // it does NOT discard the deferred connect attributes the driver has
        // stashed (e.g., the SQL_COPT_SS_ACCESS_TOKEN pointer used to build
        // the FedAuth Login7 packet). The driver may still dereference those
        // pointers after this reset on Idle Connection Resiliency re-auth or
        // a transparent reconnect, so the per-attribute buffers owned by this
        // Connection (_attrStringBuffers / _attrBytesBuffers) are intentionally
        // retained here. Clearing them would reintroduce issue #594 in a new
        // form (UAF during silent reconnect).
        {
            // Release the GIL around the ODBC call for consistency with the
            // other connection-attribute paths; some attributes can block.
            py::gil_scoped_release release;
            ret = SQLSetConnectAttr_ptr(_dbcHandle->get(), SQL_ATTR_RESET_CONNECTION,
                                        (SQLPOINTER)SQL_RESET_CONNECTION_YES, SQL_IS_INTEGER);
        }
        if (!SQL_SUCCEEDED(ret)) {
            _poolClean = false;
            LOG("Failed to reset connection (ret=%d). Marking as dead.", ret);
            return false;
        }

    }

    // This both completes a pending session reset and gives proven-clean
    // leases a bounded server round-trip before reuse.
    LOG("Setting transaction isolation level to READ COMMITTED");
    {
        py::gil_scoped_release release;
        ret = SQLSetConnectAttr_ptr(_dbcHandle->get(), SQL_ATTR_TXN_ISOLATION,
                                    (SQLPOINTER)SQL_TXN_READ_COMMITTED, SQL_IS_INTEGER);
    }
    if (!SQL_SUCCEEDED(ret)) {
        _poolClean = false;
        LOG("Failed to set transaction isolation level (ret=%d). Marking as dead.", ret);
        return false;
    }
    setAutocommit(autocommit, true);
    {
        py::gil_scoped_release release;
        ret = SQLSetConnectAttr_ptr(
            _dbcHandle->get(), SQL_ATTR_CONNECTION_TIMEOUT,
            reinterpret_cast<SQLPOINTER>(originalTimeout), SQL_IS_UINTEGER);
    }
    if (!SQL_SUCCEEDED(ret)) {
        _poolClean = false;
        LOG("Failed to restore pooled connection timeout (ret=%d). Marking as dead.", ret);
        return false;
    }

    // A retained child can finish cleanup while either attribute call releases the GIL.
    if (_cleanupState->childFreeFailed) {
        _poolClean = false;
        _poolSessionReset = false;
        LOG("Cannot reuse connection after a statement handle failed to free");
        return false;
    }
    updateLastUsed();
    return true;
}

void Connection::prepareForPool() {
    PERF_TIMER("Connection::prepareForPool");
    if (!_dbcHandle) {
        ThrowStdException("Connection handle not allocated");
    }
    if (_cleanupState->childFreeFailed) {
        ThrowStdException("Cannot pool connection after a statement handle failed to free");
    }
    if (_poolClean && !_poolProofDisabled) {
        PERF_TIMER("Connection::prepareForPool::clean");
        return;
    }

    _poolClean = false;
    _poolSessionReset = false;
    clearResultMetadata();
    SQLRETURN ret;
    std::optional<ErrorInfo> statementError;
    bool sessionReset = false;
    {
        // One GIL release and metadata invalidation for the whole sequence.
        // Do not trust Python mode/rollback hints: native callers and set_attr
        // can change the state, and autocommit permits explicit BEGIN TRAN.
        py::gil_scoped_release release;
        PERF_TIMER("Connection::prepareForPool::sanitize");
        SQLINTEGER mode = SQL_AUTOCOMMIT_OFF;
        SQLINTEGER length = 0;
        {
            PERF_TIMER("Connection::prepareForPool::get_autocommit");
            ret = SQLGetConnectAttr_ptr(_dbcHandle->get(), SQL_ATTR_AUTOCOMMIT,
                                       &mode, sizeof(mode), &length);
        }
        if (SQL_SUCCEEDED(ret) && mode == SQL_AUTOCOMMIT_ON) {
            // SQLEndTran is a no-op in autocommit mode, but SQL Server still
            // permits an explicit BEGIN TRANSACTION. Schedule the driver's
            // session reset first so states such as SET NOEXEC ON cannot suppress
            // the rollback batch that triggers it.
            PERF_TIMER("Connection::prepareForPool::rollback_autocommit");
            ret = SQLSetConnectAttr_ptr(_dbcHandle->get(), SQL_ATTR_RESET_CONNECTION,
                                        reinterpret_cast<SQLPOINTER>(SQL_RESET_CONNECTION_YES),
                                        SQL_IS_INTEGER);
            if (SQL_SUCCEEDED(ret)) {
                SQLHANDLE statement = nullptr;
                ret = SQLAllocHandle_ptr(SQL_HANDLE_STMT, _dbcHandle->get(), &statement);
                if (SQL_SUCCEEDED(ret)) {
                    // Checkout restores isolation. Doing so here is redundant
                    // and rejects dedicated SQL pools that do not support READ COMMITTED.
                    const std::u16string rollbackQuery =
                        u"IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION";
                    ret = SQLExecDirect_ptr(statement,
                                            reinterpretU16stringAsSqlWChar(rollbackQuery), SQL_NTS);
                    if (!SQL_SUCCEEDED(ret)) {
                        statementError = SQLReadError(SQL_HANDLE_STMT, statement, ret);
                    }
                    SQLRETURN freeRet = SQLFreeHandle_ptr(SQL_HANDLE_STMT, statement);
                    if (SQL_SUCCEEDED(ret) && !SQL_SUCCEEDED(freeRet)) {
                        statementError = SQLReadError(SQL_HANDLE_STMT, statement, freeRet);
                        ret = freeRet;
                    }
                    sessionReset = SQL_SUCCEEDED(ret);
                }
            }
        } else if (SQL_SUCCEEDED(ret)) {
            PERF_TIMER("Connection::prepareForPool::rollback_manual");
            ret = SQLEndTran_ptr(SQL_HANDLE_DBC, _dbcHandle->get(), SQL_ROLLBACK);
            // Never enable autocommit after a failed rollback: it could commit
            // abandoned work. Manual mode can leave even an empty transaction open.
            if (SQL_SUCCEEDED(ret)) {
                PERF_TIMER("Connection::prepareForPool::autocommit_on");
                ret = SQLSetConnectAttr_ptr(_dbcHandle->get(), SQL_ATTR_AUTOCOMMIT,
                                            reinterpret_cast<SQLPOINTER>(SQL_AUTOCOMMIT_ON), 0);
            }
        }
    }
    if (statementError) {
        throw NativeDatabaseError(*statementError);
    }
    checkError(ret);
    // A weak_ptr expires before its destructor finishes. Read the count before
    // the failure latch so a completed destructor cannot hide a failed native free.
    const bool noChildren = _cleanupState->childStatementCount == 0;
    if (_cleanupState->childFreeFailed) {
        ThrowStdException("Cannot pool connection after a statement handle failed to free");
    }
    _autocommit = true;
    _poolSessionReset = sessionReset;
    updateLastUsed();
    // A native statement alias can execute again without another allocation,
    // even in a later lease. All wrappers must finish cleanup before the fast path.
    _poolClean = !_poolProofDisabled && noChildren;
}

void Connection::updateLastUsed() {
    _lastUsed = std::chrono::steady_clock::now();
}

std::chrono::steady_clock::time_point Connection::lastUsed() const {
    return _lastUsed;
}

py::dict Connection::invokeTokenFactory(const py::object& tokenFactory,
                                        long long& outExpiryEpoch) {
    outExpiryEpoch = 0;
    py::object result = tokenFactory();
    py::dict attrs;
    // New contract: factory returns (attrs, expires_on). Remain
    // backward compatible with the legacy contract where it returned a
    // bare attrs dict.
    if (py::isinstance<py::tuple>(result) && py::len(result) >= 1) {
        py::tuple parts = result.cast<py::tuple>();
        attrs = parts[0].cast<py::dict>();
        if (parts.size() > 1 && !parts[1].is_none()) {
            outExpiryEpoch = parts[1].cast<long long>();
        }
    } else {
        attrs = result.cast<py::dict>();
    }
    validateAccessTokenAttributes(attrs);
    return attrs;
}

void Connection::setTokenExpiry(long long epochSeconds) {
    _tokenExpiryEpoch = epochSeconds;
}

bool Connection::isTokenNearExpiry(int thresholdSecs) const {
    if (_tokenExpiryEpoch == 0) {
        // Unknown expiry. Fail closed when we actually hold a token whose
        // validity we cannot prove: reusing it risks handing back a token that
        // expires mid-query, so force a refresh check instead (matching
        // tokenExpirySafelyBeyond()'s fail-closed treatment of an unknown
        // expiry). With no token present (an empty access token, e.g. a factory
        // that supplies non-token attrs for SQL auth) there is nothing to
        // expire, so the connection stays reusable. Real credentials always
        // report expires_on, so the fail-closed arm is a safety net.
        return !currentAccessToken().empty();
    }
    const long long now = static_cast<long long>(
        std::chrono::duration_cast<std::chrono::seconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
    return (now + static_cast<long long>(thresholdSecs)) >= _tokenExpiryEpoch;
}

std::string Connection::currentAccessToken() const {
    auto it = _attrBytesBuffers.find(SQL_COPT_SS_ACCESS_TOKEN);
    return it != _attrBytesBuffers.end() ? it->second : std::string();
}

ConnectionHandle::ConnectionHandle(const std::u16string& connStr, bool usePool,
                                   const py::dict& attrsBefore, const std::u16string& poolKey,
                                   const py::object& tokenFactory)
    : _usePool(usePool), _connStr(connStr), _poolKey(poolKey.empty() ? connStr : poolKey) {
    PERF_TIMER("ConnectionHandle::ConnectionHandle");
    // Pool hits skip setAttribute(), but explicit token buffers must still be valid.
    if (!attrsBefore.is_none()) {
        validateAccessTokenAttributes(attrsBefore);
    }
    if (_usePool) {
        _conn = ConnectionPoolManager::getInstance().acquireConnection(_connStr, attrsBefore,
                                                                       _poolKey, tokenFactory,
                                                                       &_originPool);
        // acquireConnection returns nullptr when pooling was disabled out from
        // under us (a disable_pooling() won the race). Fall back to a non-pooled
        // connection and flip _usePool so close() disconnects it directly rather
        // than trying to return it to a pool that no longer exists.
        if (!_conn) {
            _usePool = false;
        }
    }
    if (!_usePool) {
        _conn = std::make_shared<Connection>(_connStr, false);
        // Non-pooled connect still honors the lazy token factory: a
        // token is materialized only when a physical connection is opened. The
        // factory may also carry the token expiry, but a non-pooled
        // connection is never reused, so expiry-aware checkout does not
        // apply and the expiry is intentionally not recorded here.
        if (tokenFactory && !tokenFactory.is_none()) {
            long long expiry = 0;
            py::dict connect_attrs = Connection::invokeTokenFactory(tokenFactory, expiry);
            _conn->connect(connect_attrs);
        } else {
            _conn->connect(attrsBefore);
        }
    }
}

ConnectionHandle::~ConnectionHandle() {
    if (_conn) {
        if (isPythonFinalizing()) {
            _conn->abandonDuringFinalization();
            _conn = nullptr;
            return;
        }
        try {
            // Discard ends abandoned work without returning this connection to
            // the pool or entering Python from a native destructor.
            ConnectionPoolManager::getInstance().discardConnection(_originPool, _conn);
        } catch (...) {
            std::fputs("mssql-python: failed to release native connection pool capacity\n", stderr);
            _conn->disconnectNoThrow();
        }
    }
}

void ConnectionHandle::close(bool rollbackBeforeDisconnect) {
    PERF_TIMER("ConnectionHandle::close");
    if (!_conn) {
        ThrowStdException("Connection object is not initialized");
    }
    if (_conn->abortActiveArrayBindings() && _usePool) {
        // Never pool a session whose statement is still binding parameters.
        ConnectionPoolManager::getInstance().discardConnection(_originPool, _conn);
        _conn = nullptr;
        return;
    }
    try {
        if (_usePool) {
            _conn->prepareForPool();
        } else {
            // Preserve unpooled close semantics without doing pool sanitation.
            if (rollbackBeforeDisconnect && !_conn->getAutocommit()) {
                _conn->rollback();
            }
            _conn->disconnect();
        }
    } catch (...) {
        // A low-level unpooled close still allows the caller to recover from
        // SQLDisconnect failure using the existing connection and children.
        if (!_usePool && !rollbackBeforeDisconnect) {
            throw;
        }
        // Never retain a connection whose transaction state could not be
        // sanitized. Release capacity and preserve the original cleanup error.
        try {
            ConnectionPoolManager::getInstance().discardConnection(_originPool, _conn);
        } catch (...) {
        }
        _conn = nullptr;
        throw;
    }
    if (_usePool) {
        ConnectionPoolManager::getInstance().returnConnection(_poolKey, _originPool, _conn);
    }
    _conn = nullptr;
}

void ConnectionHandle::discard() {
    if (_conn) {
        ConnectionPoolManager::getInstance().discardConnection(_originPool, _conn);
        _conn = nullptr;
    }
}

void ConnectionHandle::commit() {
    PERF_TIMER("ConnectionHandle::commit");
    if (!_conn) {
        ThrowStdException("Connection object is not initialized");
    }
    _conn->commit();
}

void ConnectionHandle::rollback() {
    PERF_TIMER("ConnectionHandle::rollback");
    if (!_conn) {
        ThrowStdException("Connection object is not initialized");
    }
    _conn->rollback();
}

void ConnectionHandle::setAutocommit(bool enabled) {
    PERF_TIMER("ConnectionHandle::setAutocommit");
    if (!_conn) {
        ThrowStdException("Connection object is not initialized");
    }
    _conn->setAutocommit(enabled);
}

bool ConnectionHandle::getAutocommit() const {
    if (!_conn) {
        ThrowStdException("Connection object is not initialized");
    }
    return _conn->getAutocommit();
}

SqlHandlePtr ConnectionHandle::allocStatementHandle() {
    PERF_TIMER("ConnectionHandle::allocStatementHandle");
    // close() can detach _conn while allocation waits without the GIL.
    auto conn = _conn;
    if (!conn) {
        ThrowStdException("Connection object is not initialized");
    }
    return conn->allocStatementHandle();
}

py::object Connection::getInfo(SQLUSMALLINT infoType) const {
    _poolClean = false;
    _poolSessionReset = false;
    if (infoType == SQL_DRIVER_HDBC || infoType == SQL_DRIVER_HENV ||
        infoType == SQL_DRIVER_HSTMT || infoType == SQL_DRIVER_HLIB) {
        _poolProofDisabled = true;
    }
    if (!_dbcHandle) {
        ThrowStdException("Connection handle not allocated");
    }

    // First call with NULL buffer to get required length
    SQLSMALLINT requiredLen = 0;
    SQLRETURN ret = SQLGetInfo_ptr(_dbcHandle->get(), infoType, NULL, 0, &requiredLen);

    if (!SQL_SUCCEEDED(ret)) {
        checkError(ret);
        return py::none();
    }

    // For zero-length results
    if (requiredLen == 0) {
        py::dict result;
        result["data"] = py::bytes("", 0);
        result["length"] = 0;
        result["info_type"] = infoType;
        return result;
    }

    // Cap buffer allocation to SQL_MAX_SMALL_INT to prevent excessive
    // memory usage
    SQLSMALLINT allocSize = requiredLen + 10;
    if (allocSize > SQL_MAX_SMALL_INT) {
        allocSize = SQL_MAX_SMALL_INT;
    }
    std::vector<char> buffer(allocSize, 0);  // Extra padding for safety

    // Get the actual data - avoid using std::min
    SQLSMALLINT bufferSize = requiredLen + 10;
    if (bufferSize > SQL_MAX_SMALL_INT) {
        bufferSize = SQL_MAX_SMALL_INT;
    }

    SQLSMALLINT returnedLen = 0;
    ret = SQLGetInfo_ptr(_dbcHandle->get(), infoType, buffer.data(), bufferSize, &returnedLen);

    if (!SQL_SUCCEEDED(ret)) {
        checkError(ret);
        return py::none();
    }

    // Create a dictionary with the raw data
    py::dict result;

    // IMPORTANT: Pass exactly what SQLGetInfo returned
    // No null-terminator manipulation, just pass the raw data
    result["data"] = py::bytes(buffer.data(), returnedLen);
    result["length"] = returnedLen;
    result["info_type"] = infoType;

    return result;
}

SQLULEN ConnectionHandle::getConnectionTimeout() const {
    if (!_conn) {
        ThrowStdException("Connection object is not initialized");
    }
    SQLULEN timeout = 0;
    const auto& handle = _conn->getDbcHandle();
    SQLRETURN ret = SQLGetConnectAttr_ptr(handle->get(), SQL_ATTR_CONNECTION_TIMEOUT,
                                         &timeout, 0, nullptr);
    if (!SQL_SUCCEEDED(ret)) {
        ErrorInfo error = SQLCheckError_Wrap(SQL_HANDLE_DBC, handle, ret);
        throw NativeDatabaseError(error, "Failed to read connection timeout: " + error.ddbcErrorMsg);
    }
    return timeout;
}

py::object ConnectionHandle::getInfo(SQLUSMALLINT infoType) const {
    PERF_TIMER("ConnectionHandle::getInfo");
    if (!_conn) {
        ThrowStdException("Connection object is not initialized");
    }
    return _conn->getInfo(infoType);
}

void ConnectionHandle::setAttr(int attribute, py::object value) {
    PERF_TIMER("ConnectionHandle::setAttr");
    if (!_conn) {
        ThrowStdException("Connection not established");
    }

    // Use existing setAttribute with better error handling
    bool odbcCalled;
    SQLRETURN ret = _conn->setAttribute(static_cast<SQLINTEGER>(attribute), value, odbcCalled);
    if (!SQL_SUCCEEDED(ret)) {
        const std::string errorMsg =
            "Failed to set connection attribute " + std::to_string(attribute);
        ErrorInfo errorInfo;
        try {
            if (odbcCalled) {
                errorInfo = SQLCheckError_Wrap(SQL_HANDLE_DBC, _conn->getDbcHandle(), ret);
            }
        } catch (const std::runtime_error& error) {
            LOG("Connection setAttribute diagnostics failed: %s", error.what());
            ThrowStdException(errorMsg);
        }
        LOG("Connection setAttribute failed: %s", errorMsg.c_str());
        // Retain the legacy generic message and Python exception selection.
        throw NativeDatabaseError(errorInfo, errorMsg);
    }
}
