// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

#pragma once

// Python.h must precede standard-library headers so its feature-test macros
// are established before libc headers consume them.
#include <Python.h>
#include <pybind11/chrono.h>
#include <pybind11/complex.h>
#include <pybind11/functional.h>
#include <pybind11/pybind11.h>
#include <pybind11/pytypes.h>  // Add this line for datetime support
#include <pybind11/stl.h>

#include <atomic>
#include <cstring>
#include <exception>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>


namespace py = pybind11;
using py::literals::operator""_a;

#ifdef _WIN32
// Windows-specific headers
#include <Windows.h>  // windows.h needs to be included before sql.h
#include <shlwapi.h>
#pragma comment(lib, "shlwapi.lib")
#define IS_WINDOWS 1
#else
#define IS_WINDOWS 0
#endif

#include "sql_server_odbc.hpp"
#include "result_metadata.hpp"

#define MAX_DIGITS_IN_NUMERIC 64

// Include logger bridge for LOG macros
#include "logger_bridge.hpp"
#include "fetch_text.hpp"
#include "output_converter.hpp"

#if defined(__APPLE__) || defined(__linux__)
#include <dlfcn.h>
#endif

//-------------------------------------------------------------------------------------------------
// Function pointer typedefs
//-------------------------------------------------------------------------------------------------

// Handle APIs
typedef SQLRETURN(SQL_API* SQLAllocHandleFunc)(SQLSMALLINT, SQLHANDLE, SQLHANDLE*);
typedef SQLRETURN(SQL_API* SQLSetEnvAttrFunc)(SQLHANDLE, SQLINTEGER, SQLPOINTER, SQLINTEGER);
typedef SQLRETURN(SQL_API* SQLSetConnectAttrFunc)(SQLHDBC, SQLINTEGER, SQLPOINTER, SQLINTEGER);
typedef SQLRETURN(SQL_API* SQLSetStmtAttrFunc)(SQLHSTMT, SQLINTEGER, SQLPOINTER, SQLINTEGER);
typedef SQLRETURN(SQL_API* SQLGetConnectAttrFunc)(SQLHDBC, SQLINTEGER, SQLPOINTER, SQLINTEGER,
                                                  SQLINTEGER*);

// Connection and Execution APIs
typedef SQLRETURN(SQL_API* SQLDriverConnectFunc)(SQLHANDLE, SQLHWND, SQLWCHAR*, SQLSMALLINT,
                                                 SQLWCHAR*, SQLSMALLINT, SQLSMALLINT*,
                                                 SQLUSMALLINT);
typedef SQLRETURN(SQL_API* SQLExecDirectFunc)(SQLHANDLE, SQLWCHAR*, SQLINTEGER);
typedef SQLRETURN(SQL_API* SQLPrepareFunc)(SQLHANDLE, SQLWCHAR*, SQLINTEGER);
typedef SQLRETURN(SQL_API* SQLBindParameterFunc)(SQLHANDLE, SQLUSMALLINT, SQLSMALLINT, SQLSMALLINT,
                                                 SQLSMALLINT, SQLULEN, SQLSMALLINT, SQLPOINTER,
                                                 SQLLEN, SQLLEN*);
typedef SQLRETURN(SQL_API* SQLExecuteFunc)(SQLHANDLE);
typedef SQLRETURN(SQL_API* SQLRowCountFunc)(SQLHSTMT, SQLLEN*);
typedef SQLRETURN(SQL_API* SQLSetDescFieldFunc)(SQLHDESC, SQLSMALLINT, SQLSMALLINT, SQLPOINTER,
                                                SQLINTEGER);
typedef SQLRETURN(SQL_API* SQLGetStmtAttrFunc)(SQLHSTMT, SQLINTEGER, SQLPOINTER, SQLINTEGER,
                                               SQLINTEGER*);

// Data retrieval APIs
typedef SQLRETURN(SQL_API* SQLFetchFunc)(SQLHANDLE);
typedef SQLRETURN(SQL_API* SQLFetchScrollFunc)(SQLHANDLE, SQLSMALLINT, SQLLEN);
typedef SQLRETURN(SQL_API* SQLGetDataFunc)(SQLHANDLE, SQLUSMALLINT, SQLSMALLINT, SQLPOINTER, SQLLEN,
                                           SQLLEN*);
typedef SQLRETURN(SQL_API* SQLNumResultColsFunc)(SQLHSTMT, SQLSMALLINT*);
typedef SQLRETURN(SQL_API* SQLBindColFunc)(SQLHSTMT, SQLUSMALLINT, SQLSMALLINT, SQLPOINTER, SQLLEN,
                                           SQLLEN*);
typedef SQLRETURN(SQL_API* SQLDescribeColFunc)(SQLHSTMT, SQLUSMALLINT, SQLWCHAR*, SQLSMALLINT,
                                               SQLSMALLINT*, SQLSMALLINT*, SQLULEN*, SQLSMALLINT*,
                                               SQLSMALLINT*);
typedef SQLRETURN(SQL_API* SQLMoreResultsFunc)(SQLHSTMT);
typedef SQLRETURN(SQL_API* SQLColAttributeFunc)(SQLHSTMT, SQLUSMALLINT, SQLUSMALLINT, SQLPOINTER,
                                                SQLSMALLINT, SQLSMALLINT*, SQLPOINTER);
typedef SQLRETURN (*SQLTablesFunc)(SQLHSTMT StatementHandle, SQLWCHAR* CatalogName,
                                   SQLSMALLINT NameLength1, SQLWCHAR* SchemaName,
                                   SQLSMALLINT NameLength2, SQLWCHAR* TableName,
                                   SQLSMALLINT NameLength3, SQLWCHAR* TableType,
                                   SQLSMALLINT NameLength4);
typedef SQLRETURN(SQL_API* SQLGetTypeInfoFunc)(SQLHSTMT, SQLSMALLINT);
typedef SQLRETURN(SQL_API* SQLProceduresFunc)(SQLHSTMT, SQLWCHAR*, SQLSMALLINT, SQLWCHAR*,
                                              SQLSMALLINT, SQLWCHAR*, SQLSMALLINT);
typedef SQLRETURN(SQL_API* SQLForeignKeysFunc)(SQLHSTMT, SQLWCHAR*, SQLSMALLINT, SQLWCHAR*,
                                               SQLSMALLINT, SQLWCHAR*, SQLSMALLINT, SQLWCHAR*,
                                               SQLSMALLINT, SQLWCHAR*, SQLSMALLINT, SQLWCHAR*,
                                               SQLSMALLINT);
typedef SQLRETURN(SQL_API* SQLPrimaryKeysFunc)(SQLHSTMT, SQLWCHAR*, SQLSMALLINT, SQLWCHAR*,
                                               SQLSMALLINT, SQLWCHAR*, SQLSMALLINT);
typedef SQLRETURN(SQL_API* SQLSpecialColumnsFunc)(SQLHSTMT, SQLUSMALLINT, SQLWCHAR*, SQLSMALLINT,
                                                  SQLWCHAR*, SQLSMALLINT, SQLWCHAR*, SQLSMALLINT,
                                                  SQLUSMALLINT, SQLUSMALLINT);
typedef SQLRETURN(SQL_API* SQLStatisticsFunc)(SQLHSTMT, SQLWCHAR*, SQLSMALLINT, SQLWCHAR*,
                                              SQLSMALLINT, SQLWCHAR*, SQLSMALLINT, SQLUSMALLINT,
                                              SQLUSMALLINT);
typedef SQLRETURN(SQL_API* SQLColumnsFunc)(SQLHSTMT, SQLWCHAR*, SQLSMALLINT, SQLWCHAR*, SQLSMALLINT,
                                           SQLWCHAR*, SQLSMALLINT, SQLWCHAR*, SQLSMALLINT);
typedef SQLRETURN(SQL_API* SQLGetInfoFunc)(SQLHDBC, SQLUSMALLINT, SQLPOINTER, SQLSMALLINT,
                                           SQLSMALLINT*);

// Transaction APIs
typedef SQLRETURN(SQL_API* SQLEndTranFunc)(SQLSMALLINT, SQLHANDLE, SQLSMALLINT);

// Disconnect/free APIs
typedef SQLRETURN(SQL_API* SQLFreeHandleFunc)(SQLSMALLINT, SQLHANDLE);
typedef SQLRETURN(SQL_API* SQLDisconnectFunc)(SQLHDBC);
typedef SQLRETURN(SQL_API* SQLFreeStmtFunc)(SQLHSTMT, SQLUSMALLINT);

// Cancel API (GH: arrow_reader.close): SQLCancel is one of the two ODBC
// functions guaranteed safe to call from a thread other than the one running
// SQLFetch/SQLExecute, so it is used by _ArrowReader.close() to unblock
// in-flight fetches before SQLFreeStmt(SQL_CLOSE).
typedef SQLRETURN(SQL_API* SQLCancelFunc)(SQLHSTMT);

// Diagnostic APIs
typedef SQLRETURN(SQL_API* SQLGetDiagRecFunc)(SQLSMALLINT, SQLHANDLE, SQLSMALLINT, SQLWCHAR*,
                                              SQLINTEGER*, SQLWCHAR*, SQLSMALLINT, SQLSMALLINT*);
typedef SQLRETURN(SQL_API* SQLGetDiagFieldFunc)(SQLSMALLINT, SQLHANDLE, SQLSMALLINT, SQLSMALLINT,
                                                SQLPOINTER, SQLSMALLINT, SQLSMALLINT*);

typedef SQLRETURN(SQL_API* SQLDescribeParamFunc)(SQLHSTMT, SQLUSMALLINT, SQLSMALLINT*, SQLULEN*,
                                                 SQLSMALLINT*, SQLSMALLINT*);

// DAE APIs
typedef SQLRETURN(SQL_API* SQLParamDataFunc)(SQLHSTMT, SQLPOINTER*);
typedef SQLRETURN(SQL_API* SQLPutDataFunc)(SQLHSTMT, SQLPOINTER, SQLLEN);
//-------------------------------------------------------------------------------------------------
// Extern function pointer declarations (defined in ddbc_bindings.cpp)
//-------------------------------------------------------------------------------------------------

// Handle APIs
extern SQLAllocHandleFunc SQLAllocHandle_ptr;
extern SQLSetEnvAttrFunc SQLSetEnvAttr_ptr;
extern SQLSetConnectAttrFunc SQLSetConnectAttr_ptr;
extern SQLSetStmtAttrFunc SQLSetStmtAttr_ptr;
extern SQLGetConnectAttrFunc SQLGetConnectAttr_ptr;

// Connection and Execution APIs
extern SQLDriverConnectFunc SQLDriverConnect_ptr;
extern SQLExecDirectFunc SQLExecDirect_ptr;
extern SQLPrepareFunc SQLPrepare_ptr;
extern SQLBindParameterFunc SQLBindParameter_ptr;
extern SQLExecuteFunc SQLExecute_ptr;
extern SQLRowCountFunc SQLRowCount_ptr;
extern SQLSetDescFieldFunc SQLSetDescField_ptr;
extern SQLGetStmtAttrFunc SQLGetStmtAttr_ptr;

// Data retrieval APIs
extern SQLFetchFunc SQLFetch_ptr;
extern SQLFetchScrollFunc SQLFetchScroll_ptr;
extern SQLGetDataFunc SQLGetData_ptr;
extern SQLNumResultColsFunc SQLNumResultCols_ptr;
extern SQLBindColFunc SQLBindCol_ptr;
extern SQLDescribeColFunc SQLDescribeCol_ptr;
extern SQLMoreResultsFunc SQLMoreResults_ptr;
extern SQLColAttributeFunc SQLColAttribute_ptr;
extern SQLTablesFunc SQLTables_ptr;
extern SQLGetTypeInfoFunc SQLGetTypeInfo_ptr;
extern SQLProceduresFunc SQLProcedures_ptr;
extern SQLForeignKeysFunc SQLForeignKeys_ptr;
extern SQLPrimaryKeysFunc SQLPrimaryKeys_ptr;
extern SQLSpecialColumnsFunc SQLSpecialColumns_ptr;
extern SQLStatisticsFunc SQLStatistics_ptr;
extern SQLColumnsFunc SQLColumns_ptr;
extern SQLGetInfoFunc SQLGetInfo_ptr;

// Transaction APIs
extern SQLEndTranFunc SQLEndTran_ptr;

// Disconnect/free APIs
extern SQLFreeHandleFunc SQLFreeHandle_ptr;
extern SQLDisconnectFunc SQLDisconnect_ptr;
extern SQLFreeStmtFunc SQLFreeStmt_ptr;
extern SQLCancelFunc SQLCancel_ptr;

// Diagnostic APIs
extern SQLGetDiagRecFunc SQLGetDiagRec_ptr;
extern SQLGetDiagFieldFunc SQLGetDiagField_ptr;

extern SQLDescribeParamFunc SQLDescribeParam_ptr;

// DAE APIs
extern SQLParamDataFunc SQLParamData_ptr;
extern SQLPutDataFunc SQLPutData_ptr;

// Throws a std::runtime_error with the given message
void ThrowStdException(const std::string& message);

// Define a platform-agnostic type for the driver handle
#ifdef _WIN32
typedef HMODULE DriverHandle;
#else
typedef void* DriverHandle;
#endif

// Platform-agnostic function to get a function pointer from the loaded library
template <typename T>
T GetFunctionPointer(DriverHandle handle, const char* functionName) {
#ifdef _WIN32
    // Windows: Use GetProcAddress
    return reinterpret_cast<T>(GetProcAddress(handle, functionName));
#else
    // macOS/Unix: Use dlsym
    return reinterpret_cast<T>(dlsym(handle, functionName));
#endif
}

//-------------------------------------------------------------------------------------------------
// Loads the ODBC driver and resolves function pointers.
// Throws if loading or resolution fails.
//-------------------------------------------------------------------------------------------------
DriverHandle LoadDriverOrThrowException();

//-------------------------------------------------------------------------------------------------
// DriverLoader (Singleton)
//
// Ensures the ODBC driver and all function pointers are loaded exactly once
// across the process.
// This avoids redundant work and ensures thread-safe, centralized
// initialization.
//
// Not copyable or assignable.
//-------------------------------------------------------------------------------------------------
class DriverLoader {
  public:
    static DriverLoader& getInstance();
    void loadDriver();

  private:
    DriverLoader();
    DriverLoader(const DriverLoader&) = delete;
    DriverLoader& operator=(const DriverLoader&) = delete;

    std::once_flag m_onceFlag;
    // Captures a failure raised inside the std::call_once callable so loadDriver()
    // can rethrow it from a normal context. This is required on musl libc
    // (Alpine/musllinux), where an exception must not escape the call_once
    // callable directly -- see loadDriver() for details.
    std::exception_ptr m_loadError;
};

#include <unordered_map>

//-------------------------------------------------------------------------------------------------
// SqlHandle
//
// RAII wrapper around ODBC handles (ENV, DBC, STMT).
// Use `std::shared_ptr<SqlHandle>` (alias: SqlHandlePtr) for shared ownership.
//-------------------------------------------------------------------------------------------------

// GH-610: Cached result of SQLDescribeParam for a single parameter.
struct DescribedParamInfo {
    SQLSMALLINT sqlType;
    SQLULEN columnSize;
    SQLSMALLINT decimalDigits;
};

class FailedBindingBuffers {
  public:
    explicit FailedBindingBuffers(std::vector<std::shared_ptr<void>> buffers);
    ~FailedBindingBuffers();
    void release() { _buffers.reset(); }
    void adopt(std::vector<std::shared_ptr<void>>& buffers) noexcept { _buffers->swap(buffers); }
#ifdef MSSQL_ARROW_TEST_INTERPOSITION
    std::weak_ptr<void> firstBufferForTest() const {
        if (_buffers && !_buffers->empty()) return _buffers->front();
        return {};
    }
#endif

  private:
    std::unique_ptr<std::vector<std::shared_ptr<void>>> _buffers;
};

// The SQLBindParameter arguments that define a parameter (direction, C type, SQL
// type, size, digits and data-at-execution), excluding the data pointers.
struct ParamBindSignature {
    SQLSMALLINT inputOutputType;
    SQLSMALLINT cType;
    SQLSMALLINT sqlType;
    SQLULEN columnSize;
    SQLSMALLINT decimalDigits;
    bool isDAE;

    bool operator==(const ParamBindSignature& other) const {
        return inputOutputType == other.inputOutputType && cType == other.cType &&
               sqlType == other.sqlType && columnSize == other.columnSize &&
               decimalDigits == other.decimalDigits && isDAE == other.isDAE;
    }
    bool operator!=(const ParamBindSignature& other) const { return !(*this == other); }
};

struct ParamBindAddress {
    SQLPOINTER data;
    SQLLEN length;
    SQLLEN* indicator;
};

struct ConnectionCleanupState {
    std::mutex mutex;
    bool disconnected = false;  // Protected by mutex, shared with every child.
    std::vector<std::shared_ptr<FailedBindingBuffers>> failedBindingBuffers;
    // Unlike weak_ptr expiration, this count includes destructors still freeing handles.
    std::atomic<size_t> childStatementCount{0};
    std::atomic<bool> childFreeFailed{false};  // Sticky for this physical connection.
};

struct PendingArrowRows;
struct ErrorInfo;

class SqlHandle {
  public:
    SqlHandle(SQLSMALLINT type, SQLHANDLE rawHandle,
              std::shared_ptr<ConnectionCleanupState> cleanupState = nullptr,
              std::shared_ptr<SqlHandle> parent = nullptr);
    ~SqlHandle();
    SQLHANDLE get() const;
    void checkArrayBindingIdle() const;
    SQLSMALLINT type() const;
    void free();
    void freeChecked();
    SQLRETURN freeHandle(ErrorInfo* error = nullptr);
    void close_cursor();
    // Cancel an in-progress statement (SQLCancel). Safe to call from a
    // thread other than the one running the fetch — this is the *only*
    // ODBC entry point (along with SQLGetDiagField/Rec) for which the spec
    // guarantees cross-thread safety. Releases the GIL while calling.
    // No-op for non-STMT handles, freed handles, or when the function is
    // unavailable.
    void cancel();
    bool isImplicitlyFreed() const { return _implicitly_freed; }
    // Runs call under the parent cleanup gate unless parent cleanup already freed
    // this statement, so disconnect cannot free it during the call. Release the
    // GIL first.
    template <typename Call>
    bool runIfNotImplicitlyFreed(Call&& call) {
        auto cleanupLock = lockForCleanup();
        if (_implicitly_freed || (_cleanupState && _cleanupState->disconnected)) {
            return false;
        }
        call();
        return true;
    }
    void retainFailedParameters(std::vector<std::shared_ptr<void>> buffers);
    void retainFailedBindings(std::shared_ptr<FailedBindingBuffers> buffers);
    bool cleanupFailed() const { return _cleanupState && _cleanupState->childFreeFailed; }
#ifdef MSSQL_ARROW_TEST_INTERPOSITION
    std::weak_ptr<void> bindingStorageForTest() const {
        return _failedBindingBuffers ? _failedBindingBuffers->firstBufferForTest()
                                     : std::weak_ptr<void>{};
    }
#endif

    // Mark this handle as implicitly freed (freed by parent handle)
    // This prevents double-free attempts when the ODBC driver automatically
    // frees child handles (e.g., STMT handles when DBC handle is freed)
    //
    // SAFETY CONSTRAINTS:
    // - ONLY call this on SQL_HANDLE_STMT handles
    // - ONLY call this when the parent DBC handle is about to be freed
    // - Calling on other handle types (ENV, DBC, DESC) will cause HANDLE LEAKS
    // - The ODBC spec only guarantees automatic freeing of STMT handles by DBC parents
    //
    // Current usage: Connection::disconnect() marks all tracked STMT handles
    // before freeing the DBC handle.
    void markImplicitlyFreed();

    // GH-610: Per-handle SQLDescribeParam result cache.
    // Keyed by 0-based parameter index. Populated on first NULL param
    // execution, cleared on SQLPrepare (new SQL = new param types) and
    // on handle free. No mutex needed — ODBC statement handles are not
    // thread-safe by spec (same assumption as the rest of the driver).
    std::unordered_map<int, DescribedParamInfo> describeCache;
    void clearDescribeCache() { describeCache.clear(); }
    // A failed DAE reset retains native binding storage until unbind or handle release.
    // The row guard removes Python references before leaving it here.
    std::shared_ptr<void> retainedDaeBindings;
    ResultMetadataCache resultMetadata;
    std::shared_ptr<PendingArrowRows> pendingArrowRows() const {
        std::lock_guard<std::mutex> lock(_pendingRowsMutex);
        return _pendingArrowRows;
    }
    std::pair<uint64_t, std::shared_ptr<PendingArrowRows>> pendingArrowSnapshot() const {
        std::lock_guard<std::mutex> lock(_pendingRowsMutex);
        return {_pendingRowsGeneration, _pendingArrowRows};
    }
    bool publishPendingArrowRows(uint64_t generation, std::shared_ptr<PendingArrowRows> rows) {
        std::lock_guard<std::mutex> lock(_pendingRowsMutex);
        if (generation != _pendingRowsGeneration) {
            return false;
        }
        _pendingArrowRows = std::move(rows);
        return true;
    }
    void setPendingArrowRows(std::shared_ptr<PendingArrowRows> rows) {
        std::lock_guard<std::mutex> lock(_pendingRowsMutex);
        _pendingArrowRows = std::move(rows);
    }
    void clearResult() {
        resultMetadata.clear();
        std::lock_guard<std::mutex> lock(_pendingRowsMutex);
        ++_pendingRowsGeneration;
        _pendingArrowRows.reset();
    }
    // Only fetch calls under the GIL access this flag. Batch bindings are
    // invalidated before installation and become reusable only after unbinding.
    bool fetchColumnsUnbound = false;

    // Parameter bindings that execute() leaves on the statement. Drivers
    // re-prepare (sp_prepexec instead of sp_execute) when SQL_RESET_PARAMS
    // clears the IPD or a parameter definition changes, so a re-execution of
    // the same prepared SQL with an identical signature rebinds over these
    // records instead of resetting them. Same threading contract as
    // describeCache: only the thread that owns the statement touches these.
    //
    // paramsBound: SQLBindParameter may have been called since the last
    //   SQL_RESET_PARAMS issued through this handle.
    // boundParamSignature: definitions of the last complete execute() binding;
    //   empty when that binding must not be reused.
    // boundParamBuffers: buffers the bound APD records point at. Kept alive
    //   until they are rebound, reset or the statement is freed (the member
    //   outlives SQLFreeHandle in ~SqlHandle), so the APD never references
    //   freed memory between executions. When an array binding's exception-
    //   cleanup reset fails, a statement free fails with array binding storage,
    //   or SQLExecute_wrap's exception cleanup fails both reset and free, they
    //   move into _failedBindingBuffers (registered with the connection
    //   immediately) until native cleanup succeeds. Other failed resets, such
    //   as the pre-bind reset, leave them here.
    // bindingParameterArray: set while BindParameterArray runs Python
    //   conversion callbacks; same-statement execute/free are rejected and
    //   parent cleanup defers releasing these buffers to BindParameterArray's
    //   exception cleanup.
    // arrayBindingRetention: preallocated before the first array bind so a
    //   failed reset or free can transfer ownership without allocating.
    bool paramsBound = false;
    std::atomic<bool> bindingParameterArray{false};  // Read by GIL-less parent cleanup.
    // Set by connection close during array binding; the next guarded-bind check fails.
    std::atomic<bool> arrayBindingAborted{false};
    std::vector<ParamBindSignature> boundParamSignature;
    std::vector<std::shared_ptr<void>> boundParamBuffers;
    std::shared_ptr<FailedBindingBuffers> arrayBindingRetention;
    // Address reuse additionally requires a matching nonempty signature.
    std::vector<ParamBindAddress> boundParamAddresses;
    std::string boundParamEncoding;
    // SQL_ATTR_CURSOR_TYPE / SQL_ATTR_CONCURRENCY were set to forward-only /
    // read-only on this statement. They persist for the handle's lifetime.
    bool cursorAttrsApplied = false;

  private:
    // Keep an ENV alive until its DBC handles have finished native cleanup.
    std::shared_ptr<SqlHandle> _parent;
    mutable std::mutex _pendingRowsMutex;
    uint64_t _pendingRowsGeneration = 0;
    std::shared_ptr<PendingArrowRows> _pendingArrowRows;
    // The caller must release the GIL before waiting for native cleanup.
    std::unique_lock<std::mutex> lockForCleanup() const;
    void registerFailedBindings();
    // Skips the array-binding check so the noexcept destructor cannot throw;
    // no binding can be in progress once the last owner is gone.
    SQLRETURN freeHandleUnchecked(ErrorInfo* error);
    SQLSMALLINT _type;
    SQLHANDLE _handle;
    std::atomic<bool> _implicitly_freed{false};  // Tracks if handle was freed by parent
    std::shared_ptr<ConnectionCleanupState> _cleanupState;
    // Native parameter or fetch storage left installed after failed cleanup.
    // The connection also retains this native storage if the wrapper is dropped.
    std::shared_ptr<FailedBindingBuffers> _failedBindingBuffers;
};
using SqlHandlePtr = std::shared_ptr<SqlHandle>;

// One logical Python operation can contain multiple blocking ODBC calls.
// Only its owner changes the binding or finishes; other threads may cancel.
class StatementOperation {
  public:
    explicit StatementOperation(SqlHandlePtr handle, bool cancellable = true);
    ~StatementOperation();
    void bind(SqlHandlePtr handle);
    void cancel();
    bool finish();
    bool finishUncaptured();
    bool failed() const { return cancelFailed || (handle && handle->cleanupFailed()); }
    void restartUnreferenced(bool cancellable = true);
    bool matches(const SqlHandlePtr& statement) const { return handle == statement; }
    static StatementOperation* current(SQLHSTMT handle);
    bool beginCall();
    void endCall();
    SQLRETURN checkResult(SQLHSTMT handle, SQLRETURN result, bool attempted);

  private:
    std::mutex mutex;
    SqlHandlePtr handle;
    StatementOperation* previous;
    std::atomic<bool> running{false};
    std::atomic<bool> requested{false};
    std::atomic<bool> finished{false};
    bool cancelFailed = false;
    bool cancellable = true;
};

// Accessed with the GIL held, including the Python admission fallback.
struct QueryAdmission {
    bool busy = false;
    bool reserve(const void* owner = nullptr) {
        if (busy)
            return false;
        reservationOwner = owner;
        busy = true;
        return true;
    }
    void releaseFor(const void* owner) {
        if (busy && reservationOwner == owner) {
            busy = false;
            reservationOwner = nullptr;
        }
    }

  private:
    // Identity only; the Python admission frame or active slot keeps it alive.
    const void* reservationOwner = nullptr;
};

struct QueryOperationSlot {
    std::shared_ptr<StatementOperation> active;
    std::shared_ptr<StatementOperation> idle;
};

template <typename Call>
SQLRETURN CancellableCallWithoutGIL(StatementOperation* operation, Call&& call,
                                   bool& admitted) {
    SQLRETURN result = SQL_ERROR;
    admitted = !operation || operation->beginCall();
    if (admitted) {
        try {
            result = call();
        } catch (...) {
            if (operation)
                operation->endCall();
            throw;
        }
        if (operation)
            operation->endCall();
    }
    return result;
}

template <typename Call>
SQLRETURN CancellableCall(SQLHSTMT handle, Call&& call) {
    auto* operation = StatementOperation::current(handle);
    SQLRETURN result;
    bool admitted;
    {
        py::gil_scoped_release release;
        result = CancellableCallWithoutGIL(operation, std::forward<Call>(call), admitted);
    }
    return operation ? operation->checkResult(handle, result, admitted) : result;
}

// This struct is used to relay error info obtained from SQLDiagRec API to the
// Python module
struct ErrorInfo {
    std::string sqlState;
    std::string ddbcErrorMsg;
    std::optional<SQLINTEGER> nativeError;
};
class NativeDatabaseError : public std::runtime_error {
  public:
    explicit NativeDatabaseError(const ErrorInfo& error)
        : std::runtime_error(error.sqlState.length() == 5
                                 ? "SQLSTATE:" + error.sqlState + ":" + error.ddbcErrorMsg
                                 : error.ddbcErrorMsg),
          diagnostic(error) {}
    NativeDatabaseError(const ErrorInfo& error, const std::string& message)
        : std::runtime_error(message), diagnostic(error), mapSqlState(false) {}
    ErrorInfo diagnostic;
    // Some connection operations historically use a generic Python exception.
    bool mapSqlState = true;
};
ErrorInfo SQLCheckError_Wrap(SQLSMALLINT handleType, SqlHandlePtr handle, SQLRETURN retcode);
// Driver must be initialized; reads diagnostics without Python logging/callbacks.
ErrorInfo SQLReadError(SQLSMALLINT handleType, SQLHANDLE handle, SQLRETURN retcode,
                       SQLSMALLINT record = 1);

// Thread-safe decimal separator accessor class
class ThreadSafeDecimalSeparator {
  private:
    std::string value;
    mutable std::mutex mutex;

  public:
    // Constructor with default value
    ThreadSafeDecimalSeparator() : value(".") {}

    // Set the decimal separator with thread safety
    void set(const std::string& separator) {
        std::lock_guard<std::mutex> lock(mutex);
        value = separator;
    }

    // Get the decimal separator with thread safety
    std::string get() const {
        std::lock_guard<std::mutex> lock(mutex);
        return value;
    }

    // Returns whether the current separator is different from the default "."
    bool isCustomSeparator() const {
        std::lock_guard<std::mutex> lock(mutex);
        return value != ".";
    }
};

// Global instance
extern ThreadSafeDecimalSeparator g_decimalSeparator;

// Helper functions to replace direct access
inline void SetDecimalSeparator(const std::string& separator) {
    g_decimalSeparator.set(separator);
}

inline std::string GetDecimalSeparator() {
    return g_decimalSeparator.get();
}

// Function to set the decimal separator
void DDBCSetDecimalSeparator(const std::string& separator);

//-------------------------------------------------------------------------------------------------
// INTERNAL: Performance Optimization Helpers for Fetch Path
// (Used internally by ddbc_bindings.cpp - not part of public API)
//-------------------------------------------------------------------------------------------------

using DateTimeOffset = SQL_SS_TIMESTAMPOFFSET_STRUCT;

// Struct to hold data buffers and indicators for each column
struct ColumnBuffers {
    struct ReleasePages {
        size_t bytes = 0;
        void operator()(void* address) const noexcept;
    };
    using TextPages = std::unique_ptr<void, ReleasePages>;
    std::vector<TextPages> textPages;

    template <typename T>
    const T* textData(size_t index, const std::vector<std::vector<T>>& ordinary) const {
        if (!textPages.empty() && textPages[index])
            return static_cast<const T*>(textPages[index].get());
        return ordinary[index].data();
    }

    std::vector<std::vector<SQLCHAR>> charBuffers;
    std::vector<std::vector<SQLWCHAR>> wcharBuffers;
    std::vector<std::vector<SQLINTEGER>> intBuffers;
    std::vector<std::vector<SQLSMALLINT>> smallIntBuffers;
    std::vector<std::vector<SQLREAL>> realBuffers;
    std::vector<std::vector<SQLDOUBLE>> doubleBuffers;
    std::vector<std::vector<SQL_TIMESTAMP_STRUCT>> timestampBuffers;
    std::vector<std::vector<SQLBIGINT>> bigIntBuffers;
    std::vector<std::vector<SQL_DATE_STRUCT>> dateBuffers;
    std::vector<std::vector<SQL_SS_TIME2_STRUCT>> timeBuffers;
    std::vector<std::vector<SQLGUID>> guidBuffers;
    std::vector<std::vector<SQLLEN>> indicators;
    std::vector<std::vector<DateTimeOffset>> datetimeoffsetBuffers;

    ColumnBuffers(SQLSMALLINT numCols, int fetchSize)
        : charBuffers(numCols), wcharBuffers(numCols), intBuffers(numCols),
          smallIntBuffers(numCols), realBuffers(numCols), doubleBuffers(numCols),
          timestampBuffers(numCols), bigIntBuffers(numCols), dateBuffers(numCols),
          timeBuffers(numCols), guidBuffers(numCols), datetimeoffsetBuffers(numCols),
          indicators(numCols, std::vector<SQLLEN>(fetchSize)) {}
};

// No Python objects: cancellation and connection cleanup can release this without the GIL.
struct PendingArrowRows {
    ColumnBuffers buffers;
    int fetchSize;
    int charCtype;
    bool hasLobs;
    SQLULEN count = 0;
    SQLULEN next = 0;
    SQLULEN selectedRow = 0;
    bool hasSelectedRow = false;
    size_t reservedBytes = 0;
    SQLUSMALLINT lobColumn = 0;
    size_t lobStart = 0;
    size_t lobRequired = 0;

    PendingArrowRows(SQLSMALLINT columns, int fetchSize, int charCtype, bool hasLobs)
        : buffers(columns, fetchSize), fetchSize(fetchSize), charCtype(charCtype),
          hasLobs(hasLobs) {}
};

// Performance: Column processor function type for fast type conversion
// Using function pointers eliminates switch statement overhead in the hot loop
typedef void (*ColumnProcessor)(PyObject* row, ColumnBuffers& buffers, const void* colInfo,
                                SQLUSMALLINT col, SQLULEN rowIdx, SQLHSTMT hStmt);

// Extended column info struct for processor functions
struct ColumnInfoExt {
    SQLSMALLINT dataType;
    SQLULEN columnSize;
    SQLULEN processedColumnSize;
    uint64_t fetchBufferSize;
    bool isLob;
    bool isUtf8;               // Pre-computed from charEncoding (avoids string compare per cell)
    bool useWideChar;          // True when charCtype == SQL_C_WCHAR (VARCHAR fetched as UTF-16)
    std::string charEncoding;  // Effective decoding encoding for SQL_C_CHAR data
    PyObject* messages = nullptr;  // Borrowed from the enclosing native fetch call.
    bool converterText = false;
    const void* textData = nullptr;  // Base of this batch's bound text column.
};

// Forward declare FetchLobColumnData (defined in ddbc_bindings.cpp) - MUST be
// outside namespace
py::object FetchLobColumnData(SQLHSTMT hStmt, SQLUSMALLINT col, SQLSMALLINT cType, bool isWideChar,
                              bool isBinary, const std::string& charEncoding = "utf-8",
                              py::handle messages = {}, bool sizeWideConversion = false);

// Specialized column processors for each data type (eliminates switch in hot
// loop)
namespace ColumnProcessors {

// Process SQL INTEGER (4-byte int) column into Python int
// SAFETY: PyList_SET_ITEM is safe here because row is freshly allocated with
// PyList_New()
//         and each slot is filled exactly once (NULL -> value)
// Performance: NULL check removed - handled centrally before processor is
// called
inline void ProcessInteger(PyObject* row, ColumnBuffers& buffers, const void*, SQLUSMALLINT col,
                           SQLULEN rowIdx, SQLHSTMT) {
    // Performance: Direct Python C API call (bypasses pybind11 overhead)
    PyObject* pyInt = PyLong_FromLong(buffers.intBuffers[col - 1][rowIdx]);
    if (!pyInt) {  // Handle memory allocation failure
        Py_INCREF(Py_None);
        PyList_SET_ITEM(row, col - 1, Py_None);
        return;
    }
    PyList_SET_ITEM(row, col - 1, pyInt);  // Transfer ownership to list
}

// Process SQL SMALLINT (2-byte int) column into Python int
// Performance: NULL check removed - handled centrally before processor is
// called
inline void ProcessSmallInt(PyObject* row, ColumnBuffers& buffers, const void*, SQLUSMALLINT col,
                            SQLULEN rowIdx, SQLHSTMT) {
    // Performance: Direct Python C API call
    PyObject* pyInt = PyLong_FromLong(buffers.smallIntBuffers[col - 1][rowIdx]);
    if (!pyInt) {  // Handle memory allocation failure
        Py_INCREF(Py_None);
        PyList_SET_ITEM(row, col - 1, Py_None);
        return;
    }
    PyList_SET_ITEM(row, col - 1, pyInt);
}

// Process SQL BIGINT (8-byte int) column into Python int
// Performance: NULL check removed - handled centrally before processor is
// called
inline void ProcessBigInt(PyObject* row, ColumnBuffers& buffers, const void*, SQLUSMALLINT col,
                          SQLULEN rowIdx, SQLHSTMT) {
    // Performance: Direct Python C API call
    PyObject* pyInt = PyLong_FromLongLong(buffers.bigIntBuffers[col - 1][rowIdx]);
    if (!pyInt) {  // Handle memory allocation failure
        Py_INCREF(Py_None);
        PyList_SET_ITEM(row, col - 1, Py_None);
        return;
    }
    PyList_SET_ITEM(row, col - 1, pyInt);
}

// Process SQL TINYINT (1-byte unsigned int) column into Python int
// Performance: NULL check removed - handled centrally before processor is
// called
inline void ProcessTinyInt(PyObject* row, ColumnBuffers& buffers, const void*, SQLUSMALLINT col,
                           SQLULEN rowIdx, SQLHSTMT) {
    // Performance: Direct Python C API call
    PyObject* pyInt = PyLong_FromLong(buffers.charBuffers[col - 1][rowIdx]);
    if (!pyInt) {  // Handle memory allocation failure
        Py_INCREF(Py_None);
        PyList_SET_ITEM(row, col - 1, Py_None);
        return;
    }
    PyList_SET_ITEM(row, col - 1, pyInt);
}

// Process SQL BIT column into Python bool
// Performance: NULL check removed - handled centrally before processor is
// called
inline void ProcessBit(PyObject* row, ColumnBuffers& buffers, const void*, SQLUSMALLINT col,
                       SQLULEN rowIdx, SQLHSTMT) {
    // Performance: Direct Python C API call (converts 0/1 to True/False)
    PyObject* pyBool = PyBool_FromLong(buffers.charBuffers[col - 1][rowIdx]);
    if (!pyBool) {  // Handle memory allocation failure
        Py_INCREF(Py_None);
        PyList_SET_ITEM(row, col - 1, Py_None);
        return;
    }
    PyList_SET_ITEM(row, col - 1, pyBool);
}

// Process SQL REAL (4-byte float) column into Python float
// Performance: NULL check removed - handled centrally before processor is
// called
inline void ProcessReal(PyObject* row, ColumnBuffers& buffers, const void*, SQLUSMALLINT col,
                        SQLULEN rowIdx, SQLHSTMT) {
    // Performance: Direct Python C API call
    PyObject* pyFloat = PyFloat_FromDouble(buffers.realBuffers[col - 1][rowIdx]);
    if (!pyFloat) {  // Handle memory allocation failure
        Py_INCREF(Py_None);
        PyList_SET_ITEM(row, col - 1, Py_None);
        return;
    }
    PyList_SET_ITEM(row, col - 1, pyFloat);
}

// Process SQL DOUBLE/FLOAT (8-byte float) column into Python float
// Performance: NULL check removed - handled centrally before processor is
// called
inline void ProcessDouble(PyObject* row, ColumnBuffers& buffers, const void*, SQLUSMALLINT col,
                          SQLULEN rowIdx, SQLHSTMT) {
    // Performance: Direct Python C API call
    PyObject* pyFloat = PyFloat_FromDouble(buffers.doubleBuffers[col - 1][rowIdx]);
    if (!pyFloat) {  // Handle memory allocation failure
        Py_INCREF(Py_None);
        PyList_SET_ITEM(row, col - 1, Py_None);
        return;
    }
    PyList_SET_ITEM(row, col - 1, pyFloat);
}

// Process SQL CHAR/VARCHAR (single-byte string) column into Python str
// Performance: NULL/NO_TOTAL checks removed - handled centrally before
// processor is called
//
// When useWideChar is true, the column was bound as SQL_C_WCHAR in
// SQLBindColums and data lives in wcharBuffers (UTF-16). Otherwise,
// charBuffers contain narrow data decoded with the configured codec.
inline void ProcessChar(PyObject* row, ColumnBuffers& buffers, const void* colInfoPtr,
                        SQLUSMALLINT col, SQLULEN rowIdx, SQLHSTMT hStmt) {
    const ColumnInfoExt* colInfo = static_cast<const ColumnInfoExt*>(colInfoPtr);
    SQLLEN dataLen = buffers.indicators[col - 1][rowIdx];
    if (colInfo->converterText && colInfo->useWideChar && !colInfo->isLob && dataLen >= 0 &&
        static_cast<uint64_t>(dataLen / sizeof(SQLWCHAR)) < colInfo->fetchBufferSize) {
        const auto* data = static_cast<const SQLWCHAR*>(colInfo->textData) +
                           rowIdx * colInfo->fetchBufferSize;
        py::object text = OutputConverters::text(reinterpret_cast<const char*>(data), dataLen);
        if (text) {
            PyList_SET_ITEM(row, col - 1, text.release().ptr());
            return;
        }
    }

    // Handle empty strings
    if (dataLen == 0) {
        PyObject* emptyStr = PyUnicode_FromStringAndSize("", 0);
        if (!emptyStr) {
            Py_INCREF(Py_None);
            PyList_SET_ITEM(row, col - 1, Py_None);
        } else {
            PyList_SET_ITEM(row, col - 1, emptyStr);
        }
        return;
    }

    if (colInfo->useWideChar) {
        if (dataLen % sizeof(SQLWCHAR) != 0) {
            ThrowStdException("Wide-character data has an invalid byte length");
        }
        // Wide-char path: data was bound as SQL_C_WCHAR.
        uint64_t numCharsInData = dataLen / sizeof(SQLWCHAR);
        if (!colInfo->isLob && numCharsInData < colInfo->fetchBufferSize) {
            const auto* wcharData = static_cast<const SQLWCHAR*>(colInfo->textData) +
                                    rowIdx * colInfo->fetchBufferSize;
#if defined(__APPLE__) || defined(__linux__)
            PyObject* pyStr =
                FetchText::decode_utf16_native(reinterpret_cast<const char*>(wcharData),
                                              numCharsInData * sizeof(SQLWCHAR));
#else
            PyObject* pyStr =
                PyUnicode_FromWideChar(reinterpret_cast<const wchar_t*>(wcharData), numCharsInData);
#endif
            if (!pyStr) {
                // Decode failed — fall back to returning the raw UTF-16LE bytes
                // (consistent with the narrow-char path below and with
                // FetchLobColumnData / SQLGetData_wrap which return raw bytes on
                // decode failure instead of silently dropping data as None).
                PyErr_Clear();
                PyObject* pyBytes = PyBytes_FromStringAndSize(
                    reinterpret_cast<const char*>(wcharData), numCharsInData * sizeof(SQLWCHAR));
                if (pyBytes) {
                    PyList_SET_ITEM(row, col - 1, pyBytes);
                } else {
                    PyErr_Clear();
                    Py_INCREF(Py_None);
                    PyList_SET_ITEM(row, col - 1, Py_None);
                }
            } else {
                PyList_SET_ITEM(row, col - 1, pyStr);
            }
        } else {
            // LOB / truncated: stream with SQL_C_WCHAR
            PyList_SET_ITEM(row, col - 1,
                            FetchLobColumnData(hStmt, col, SQL_C_WCHAR, true, false, "utf-16le",
                                               py::handle(colInfo->messages), true)
                                .release()
                                .ptr());
        }
        return;
    }

    // Original narrow-char path (charCtype == SQL_C_CHAR)
    uint64_t numCharsInData = dataLen / sizeof(SQLCHAR);
    // Fast path: Data fits in buffer (not LOB or truncated)
    // fetchBufferSize includes null-terminator, numCharsInData doesn't. Hence
    // '<'
    if (!colInfo->isLob && numCharsInData < colInfo->fetchBufferSize) {
        const char* dataPtr = static_cast<const char*>(colInfo->textData) +
                              rowIdx * colInfo->fetchBufferSize;
        PyObject* pyStr = nullptr;
#if defined(__APPLE__) || defined(__linux__)
        // On Linux/macOS, ODBC driver returns UTF-8 — PyUnicode_FromStringAndSize
        // expects UTF-8, so this is correct and fast.
        pyStr = PyUnicode_FromStringAndSize(dataPtr, numCharsInData);
#else
        // On Windows, ODBC driver returns bytes in the server's native encoding.
        // For UTF-8, use the direct C API (PyUnicode_FromStringAndSize) which
        // bypasses the codec registry for maximum reliability. For non-UTF-8
        // encodings (e.g., CP1252), use PyUnicode_Decode with the codec registry.
        if (colInfo->isUtf8) {
            pyStr = PyUnicode_FromStringAndSize(dataPtr, numCharsInData);
        } else {
            pyStr =
                PyUnicode_Decode(dataPtr, numCharsInData, colInfo->charEncoding.c_str(), "strict");
        }
#endif
        if (!pyStr) {
            // Decode failed — fall back to returning raw bytes (consistent with
            // FetchLobColumnData and SQLGetData_wrap which also return raw bytes
            // on decode failure instead of silently converting to None).
            PyErr_Clear();
            PyObject* pyBytes = PyBytes_FromStringAndSize(dataPtr, numCharsInData);
            if (pyBytes) {
                PyList_SET_ITEM(row, col - 1, pyBytes);
            } else {
                PyErr_Clear();
                Py_INCREF(Py_None);
                PyList_SET_ITEM(row, col - 1, Py_None);
            }
        } else {
            PyList_SET_ITEM(row, col - 1, pyStr);
        }
    } else {
        // Slow path: LOB data requires separate fetch call
        PyList_SET_ITEM(row, col - 1,
                        FetchLobColumnData(hStmt, col, SQL_C_CHAR, false, false,
                                           colInfo->charEncoding, py::handle(colInfo->messages))
                            .release()
                            .ptr());
    }
}

// Process SQL NCHAR/NVARCHAR (wide/Unicode string) column into Python str
// Performance: NULL/NO_TOTAL checks removed - handled centrally before
// processor is called
inline void ProcessWChar(PyObject* row, ColumnBuffers& buffers, const void* colInfoPtr,
                         SQLUSMALLINT col, SQLULEN rowIdx, SQLHSTMT hStmt) {
    const ColumnInfoExt* colInfo = static_cast<const ColumnInfoExt*>(colInfoPtr);
    SQLLEN dataLen = buffers.indicators[col - 1][rowIdx];
    if (colInfo->converterText && !colInfo->isLob && dataLen >= 0 &&
        static_cast<uint64_t>(dataLen / sizeof(SQLWCHAR)) < colInfo->fetchBufferSize) {
        const auto* data = static_cast<const SQLWCHAR*>(colInfo->textData) +
                           rowIdx * colInfo->fetchBufferSize;
        py::object text = OutputConverters::text(reinterpret_cast<const char*>(data), dataLen);
        if (text) {
            PyList_SET_ITEM(row, col - 1, text.release().ptr());
            return;
        }
    }

    // Handle empty strings
    if (dataLen == 0) {
        PyObject* emptyStr = PyUnicode_FromStringAndSize("", 0);
        if (!emptyStr) {
            Py_INCREF(Py_None);
            PyList_SET_ITEM(row, col - 1, Py_None);
        } else {
            PyList_SET_ITEM(row, col - 1, emptyStr);
        }
        return;
    }

    uint64_t numCharsInData = dataLen / sizeof(SQLWCHAR);
    if (dataLen % sizeof(SQLWCHAR) != 0) {
        ThrowStdException("Wide-character data has an invalid byte length");
    }
    // Fast path: Data fits in buffer (not LOB or truncated)
    // fetchBufferSize includes null-terminator, numCharsInData doesn't. Hence
    // '<'
    if (!colInfo->isLob && numCharsInData < colInfo->fetchBufferSize) {
        const auto* wcharData = static_cast<const SQLWCHAR*>(colInfo->textData) +
                                rowIdx * colInfo->fetchBufferSize;
        PyList_SET_ITEM(row, col - 1, FetchText::decode_batch_utf16_native(
            reinterpret_cast<const char*>(wcharData), numCharsInData * sizeof(SQLWCHAR)));
    } else {
        // Slow path: LOB data requires separate fetch call
        PyList_SET_ITEM(row, col - 1,
                        FetchLobColumnData(hStmt, col, SQL_C_WCHAR, true, false, "utf-8",
                                           py::handle(colInfo->messages))
                            .release()
                            .ptr());
    }
}

// Process SQL BINARY/VARBINARY (binary data) column into Python bytes
// Performance: NULL/NO_TOTAL checks removed - handled centrally before
// processor is called
inline void ProcessBinary(PyObject* row, ColumnBuffers& buffers, const void* colInfoPtr,
                          SQLUSMALLINT col, SQLULEN rowIdx, SQLHSTMT hStmt) {
    const ColumnInfoExt* colInfo = static_cast<const ColumnInfoExt*>(colInfoPtr);
    SQLLEN dataLen = buffers.indicators[col - 1][rowIdx];

    // Handle empty binary data
    if (dataLen == 0) {
        PyObject* emptyBytes = PyBytes_FromStringAndSize("", 0);
        if (!emptyBytes) {
            Py_INCREF(Py_None);
            PyList_SET_ITEM(row, col - 1, Py_None);
        } else {
            PyList_SET_ITEM(row, col - 1, emptyBytes);
        }
        return;
    }

    // Fast path: Data fits in buffer (not LOB or truncated)
    if (!colInfo->isLob && static_cast<size_t>(dataLen) <= colInfo->processedColumnSize) {
        // Performance: Direct Python C API call - create bytes from buffer
        PyObject* pyBytes = PyBytes_FromStringAndSize(
            reinterpret_cast<const char*>(
                &buffers.charBuffers[col - 1][rowIdx * colInfo->processedColumnSize]),
            dataLen);
        if (!pyBytes) {
            Py_INCREF(Py_None);
            PyList_SET_ITEM(row, col - 1, Py_None);
        } else {
            PyList_SET_ITEM(row, col - 1, pyBytes);
        }
    } else {
        // Slow path: LOB data requires separate fetch call
        PyList_SET_ITEM(row, col - 1,
                        FetchLobColumnData(hStmt, col, SQL_C_BINARY, false, true, "",
                                           py::handle(colInfo->messages))
                            .release()
                            .ptr());
    }
}

}  // namespace ColumnProcessors
