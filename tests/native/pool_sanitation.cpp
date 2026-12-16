// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

#include "connection/connection.h"
#include "connection/connection_pool.h"
#include "logger_bridge.hpp"
#include "utf_utils.h"
#include <pybind11/embed.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <condition_variable>
#include <cstdlib>
#include <functional>
#include <future>
#include <iostream>
#include <thread>
#include <unordered_map>

SQLSMALLINT SQLNumResultCols_wrap(SqlHandlePtr statementHandle, py::handle messages);
SQLRETURN FetchOne_wrap(SqlHandlePtr statementHandle, py::list& row,
                       const std::string& charEncoding, const std::string& wcharEncoding,
                       int charCtype, py::handle messages, py::handle converters);
py::list SQLGetAllDiagRecords(SqlHandlePtr handle);

namespace {
struct Handle {
    SQLSMALLINT type;
    SQLHANDLE parent;
    bool autocommit = true;
    bool transaction = false;
    bool pendingWork = false;
    bool resetPending = false;
    SQLULEN loginTimeout = 0;
    SQLULEN connectionTimeout = 0;
};

std::unordered_map<SQLHANDLE, std::unique_ptr<Handle>> handles;
std::recursive_mutex fakeMutex;
// Keep addresses unique within a scenario so stale-handle checks cannot match a new allocation.
std::vector<std::unique_ptr<Handle>> retiredHandles;
std::vector<std::string> calls;
std::string failNext;
int disconnectFailures = 0;
int commits = 0;
int logins = 0;
std::vector<SQLULEN> loginTimeouts;
std::vector<SQLULEN> connectionTimeouts;
std::vector<SQLULEN> validationTimeouts;
std::function<void()> duringFree;
std::function<void()> duringRollbackBatch;
std::function<void()> duringReset;
std::function<void()> duringLogin;
std::function<void()> duringDisconnect;
bool rejectReadCommitted = false;

struct CallbackScope {
    std::function<void()>& hook;
    CallbackScope(std::function<void()>& hook, std::function<void()> action) : hook(hook) {
        hook = std::move(action);
    }
    ~CallbackScope() { hook = {}; }
};

void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

SQLRETURN record(const std::string& operation) {
    std::lock_guard<std::recursive_mutex> lock(fakeMutex);
    calls.push_back(operation);
    if (operation == failNext) {
        failNext.clear();
        return SQL_ERROR;
    }
    return SQL_SUCCESS;
}

SQLRETURN SQL_API allocate(SQLSMALLINT type, SQLHANDLE parent, SQLHANDLE* out) {
    std::lock_guard<std::recursive_mutex> lock(fakeMutex);
    auto ret = record(type == SQL_HANDLE_STMT ? "allocate_statement" : "allocate");
    if (!SQL_SUCCEEDED(ret)) {
        return ret;
    }
    auto handle = std::make_unique<Handle>(Handle{type, parent});
    *out = handle.get();
    handles.emplace(*out, std::move(handle));
    return SQL_SUCCESS;
}

SQLRETURN SQL_API freeHandle(SQLSMALLINT, SQLHANDLE handle) {
    if (duringFree) duringFree();
    std::lock_guard<std::recursive_mutex> lock(fakeMutex);
    auto ret = record("free");
    if (SQL_SUCCEEDED(ret)) {
        auto it = handles.find(handle);
        if (it != handles.end()) {
            retiredHandles.push_back(std::move(it->second));
            handles.erase(it);
        }
    }
    return ret;
}

SQLRETURN SQL_API setEnv(SQLHENV, SQLINTEGER, SQLPOINTER, SQLINTEGER) {
    return SQL_SUCCESS;
}

SQLRETURN SQL_API login(SQLHDBC dbc, SQLHWND, SQLWCHAR*, SQLSMALLINT,
                       SQLWCHAR*, SQLSMALLINT, SQLSMALLINT*, SQLUSMALLINT) {
    {
        std::lock_guard<std::recursive_mutex> lock(fakeMutex);
        ++logins;
        loginTimeouts.push_back(handles.at(dbc)->loginTimeout);
    }
    if (duringLogin) duringLogin();
    return record("login");
}

SQLRETURN SQL_API setAttr(SQLHDBC dbc, SQLINTEGER attribute, SQLPOINTER value, SQLINTEGER length) {
    std::unique_lock<std::recursive_mutex> lock(fakeMutex);
    if (attribute == SQL_ATTR_CONNECTION_TIMEOUT) {
        handles.at(dbc)->connectionTimeout = reinterpret_cast<SQLULEN>(value);
        connectionTimeouts.push_back(handles.at(dbc)->connectionTimeout);
        return SQL_SUCCESS;
    }
    std::string operation = "attribute";
    if (attribute == SQL_ATTR_AUTOCOMMIT) {
        operation = value ? "on" : "off";
    } else if (attribute == SQL_ATTR_RESET_CONNECTION) {
        operation = "reset";
    } else if (attribute == SQL_ATTR_TXN_ISOLATION) {
        validationTimeouts.push_back(handles.at(dbc)->connectionTimeout);
        operation = "isolation";
    }
    auto ret = record(operation);
    if (!SQL_SUCCEEDED(ret)) {
        return ret;
    }
    auto& handle = *handles.at(dbc);
    if (attribute == SQL_ATTR_AUTOCOMMIT) {
        if (value) {
            if (handle.pendingWork) {
                ++commits;
            }
            handle.transaction = handle.pendingWork = false;
        }
        handle.autocommit = value != nullptr;
    } else if (attribute == SQL_ATTR_RESET_CONNECTION) {
        lock.unlock();
        if (duringReset) duringReset();
        lock.lock();
        handle.resetPending = true;
    } else if (attribute == SQL_ATTR_LOGIN_TIMEOUT && length == SQL_IS_INTEGER) {
        handle.loginTimeout = reinterpret_cast<SQLULEN>(value);
    }
    // A reset is deferred until execution. It must not establish clean proof.
    return SQL_SUCCESS;
}

SQLRETURN SQL_API getAttr(SQLHDBC dbc, SQLINTEGER attribute, SQLPOINTER value,
                         SQLINTEGER, SQLINTEGER*) {
    std::lock_guard<std::recursive_mutex> lock(fakeMutex);
    if (attribute == SQL_ATTR_CONNECTION_TIMEOUT) {
        *static_cast<SQLULEN*>(value) = handles.at(dbc)->connectionTimeout;
        return SQL_SUCCESS;
    }
    auto ret = record(attribute == SQL_ATTR_AUTOCOMMIT ? "get" : "alive");
    if (SQL_SUCCEEDED(ret)) {
        *static_cast<SQLINTEGER*>(value) = attribute == SQL_ATTR_AUTOCOMMIT
            ? (handles.at(dbc)->autocommit ? SQL_AUTOCOMMIT_ON : SQL_AUTOCOMMIT_OFF)
            : SQL_CD_FALSE;
    }
    return ret;
}

SQLRETURN SQL_API endTran(SQLSMALLINT, SQLHANDLE dbc, SQLSMALLINT completion) {
    std::lock_guard<std::recursive_mutex> lock(fakeMutex);
    auto ret = record(completion == SQL_ROLLBACK ? "rollback" : "commit");
    if (SQL_SUCCEEDED(ret) && !handles.at(dbc)->autocommit) {
        auto& handle = *handles.at(dbc);
        if (completion == SQL_COMMIT && handle.pendingWork) {
            ++commits;
        }
        handle.pendingWork = false;
        // Model the empty manual-mode transaction that motivated PR #777.
        handle.transaction = true;
    }
    return ret;
}

SQLRETURN SQL_API executeDirect(SQLHSTMT statement, SQLWCHAR* query, SQLINTEGER) {
    size_t length = 0;
    while (query[length] != 0) {
        ++length;
    }
    const auto sql = dupeSqlWCharAsUtf16Le(query, length);
    if (duringRollbackBatch) duringRollbackBatch();
    std::lock_guard<std::recursive_mutex> lock(fakeMutex);
    auto& handle = *handles.at(handles.at(statement)->parent);
    if (handle.resetPending) {
        handle.transaction = handle.pendingWork = false;
        handle.resetPending = false;
    }
    auto ret = record("rollback_batch");
    if (rejectReadCommitted &&
        sql.find(u"SET TRANSACTION ISOLATION LEVEL READ COMMITTED") != std::u16string::npos) {
        ret = SQL_ERROR;
    }
    if (SQL_SUCCEEDED(ret)) {
        handle.transaction = handle.pendingWork = false;
    }
    return ret;
}

SQLRETURN SQL_API disconnect(SQLHDBC dbc) {
    if (duringDisconnect) duringDisconnect();
    std::lock_guard<std::recursive_mutex> lock(fakeMutex);
    auto ret = record("disconnect");
    if (disconnectFailures > 0) {
        --disconnectFailures;
        return SQL_ERROR;
    }
    if (!SQL_SUCCEEDED(ret)) {
        return ret;
    }
    if (handles.at(dbc)->pendingWork) {
        return SQL_ERROR;
    }
    handles.at(dbc)->transaction = handles.at(dbc)->pendingWork = false;
    for (auto it = handles.begin(); it != handles.end();) {
        if (it->second->parent == dbc) {
            retiredHandles.push_back(std::move(it->second));
            it = handles.erase(it);
        } else {
            ++it;
        }
    }
    return SQL_SUCCESS;
}

SQLRETURN SQL_API getInfo(SQLHDBC dbc, SQLUSMALLINT, SQLPOINTER value,
                         SQLSMALLINT bufferLength, SQLSMALLINT* length) {
    const auto required = static_cast<SQLSMALLINT>(sizeof(dbc));
    if (length) {
        *length = required;
    }
    if (bufferLength < 0 || (value && bufferLength < required)) {
        return SQL_ERROR;
    }
    if (value) {
        std::copy_n(reinterpret_cast<const unsigned char*>(&dbc), sizeof(dbc),
                    static_cast<unsigned char*>(value));
    }
    return SQL_SUCCESS;
}

SQLRETURN SQL_API diagnostic(SQLSMALLINT, SQLHANDLE, SQLSMALLINT recordNumber,
                            SQLWCHAR* state, SQLINTEGER* native, SQLWCHAR* message,
                            SQLSMALLINT, SQLSMALLINT* length) {
    if (recordNumber != 1) {
        return SQL_NO_DATA;
    }
    const SQLWCHAR sqlstate[] = {'H', 'Y', '0', '0', '0', 0};
    const SQLWCHAR text[] = {'f', 'a', 'i', 'l', 'e', 'd', 0};
    std::copy(std::begin(sqlstate), std::end(sqlstate), state);
    std::copy(std::begin(text), std::end(text), message);
    *native = 0;
    *length = 6;
    return SQL_SUCCESS;
}

void expectCalls(std::initializer_list<const char*> expected) {
    std::vector<std::string> wanted(expected.begin(), expected.end());
    if (calls != wanted) {
        std::string actual;
        for (const auto& call : calls) {
            actual += call + " ";
        }
        throw std::runtime_error("Unexpected ODBC calls: " + actual);
    }
}

SQLRETURN SQL_API freeStatement(SQLHSTMT, SQLUSMALLINT option) {
    require(option == SQL_UNBIND, "Unexpected statement cleanup");
    return record("statement_unbind");
}

struct DiagnosticRecord {
    std::u16string state;
    std::u16string message;
    SQLRETURN result = SQL_SUCCESS;
};
std::vector<DiagnosticRecord> fetchRecords;
SQLRETURN fetchResult = SQL_SUCCESS_WITH_INFO;
SQLRETURN numberResult = SQL_SUCCESS;
SQLINTEGER diagnosticCount = 0;
bool writeDiagnosticCount = true;
SQLRETURN stateResult = SQL_SUCCESS;

SQLRETURN SQL_API fetchDiagnostic(SQLSMALLINT type, SQLHANDLE, SQLSMALLINT number,
                                 SQLWCHAR* state, SQLINTEGER* native, SQLWCHAR* message,
                                 SQLSMALLINT capacity, SQLSMALLINT* length) {
    require(type == SQL_HANDLE_STMT && number > 0, "Invalid record lookup");
    record("diag_record");
    if (static_cast<size_t>(number) > fetchRecords.size()) return SQL_NO_DATA;
    const auto& item = fetchRecords[number - 1];
    require(item.state.size() == 5, "Invalid test SQLSTATE");
    std::copy(item.state.begin(), item.state.end(), state);
    state[5] = 0;
    *native = 42;
    const auto size = std::min(item.message.size(), static_cast<size_t>(capacity - 1));
    std::copy_n(item.message.begin(), size, message);
    message[size] = 0;
    *length = static_cast<SQLSMALLINT>(item.message.size());
    return item.result;
}

SQLRETURN SQL_API fetchDiagnosticField(SQLSMALLINT type, SQLHANDLE, SQLSMALLINT number,
                                      SQLSMALLINT identifier, SQLPOINTER value,
                                      SQLSMALLINT capacity, SQLSMALLINT* length) {
    require(type == SQL_HANDLE_STMT, "Wrong diagnostic handle type");
    if (identifier == SQL_DIAG_NUMBER) {
        record("diag_number");
        require(number == 0 && capacity == 0 && length == nullptr,
                "SQL_DIAG_NUMBER must read the numeric header field");
        if (writeDiagnosticCount) *static_cast<SQLINTEGER*>(value) = diagnosticCount;
        return numberResult;
    }
    record("diag_state");
    require(identifier == SQL_DIAG_SQLSTATE && number > 0, "Unexpected diagnostic field");
    if (stateResult != SQL_SUCCESS) return stateResult;
    if (static_cast<size_t>(number) > fetchRecords.size()) return SQL_NO_DATA;
    const auto& state = fetchRecords[number - 1].state;
    require(capacity >= static_cast<SQLSMALLINT>(6 * sizeof(SQLWCHAR)), "SQLSTATE buffer too small");
    std::copy(state.begin(), state.end(), static_cast<SQLWCHAR*>(value));
    static_cast<SQLWCHAR*>(value)[5] = 0;
    return SQL_SUCCESS;
}

SQLRETURN SQL_API fetchColumnCount(SQLHSTMT, SQLSMALLINT* count) {
    record("column_count");
    *count = 0;
    return fetchResult;
}

SQLRETURN SQL_API fetchNullLob(SQLHANDLE, SQLUSMALLINT, SQLSMALLINT, SQLPOINTER, SQLLEN,
                               SQLLEN* length) {
    record("get_lob");
    *length = SQL_NULL_DATA;
    return fetchResult;
}

SQLRETURN SQL_API fetchNoData(SQLHANDLE) {
    record("fetch_no_data");
    return SQL_NO_DATA;
}

struct FetchDiagnosticScope {
    SQLGetDiagRecFunc oldRecord = SQLGetDiagRec_ptr;
    SQLGetDiagFieldFunc oldField = SQLGetDiagField_ptr;
    SQLNumResultColsFunc oldCount = SQLNumResultCols_ptr;
    SQLGetDataFunc oldData = SQLGetData_ptr;
    SQLFetchFunc oldFetch = SQLFetch_ptr;
    SQLFreeStmtFunc oldFreeStmt = SQLFreeStmt_ptr;

    FetchDiagnosticScope() {
        fetchRecords.clear();
        fetchResult = SQL_SUCCESS_WITH_INFO;
        numberResult = stateResult = SQL_SUCCESS;
        diagnosticCount = 0;
        writeDiagnosticCount = true;
        SQLGetDiagRec_ptr = fetchDiagnostic;
        SQLGetDiagField_ptr = fetchDiagnosticField;
        SQLNumResultCols_ptr = fetchColumnCount;
        SQLGetData_ptr = fetchNullLob;
        SQLFetch_ptr = fetchNoData;
        SQLFreeStmt_ptr = freeStatement;
    }
    ~FetchDiagnosticScope() {
        SQLGetDiagRec_ptr = oldRecord;
        SQLGetDiagField_ptr = oldField;
        SQLNumResultCols_ptr = oldCount;
        SQLGetData_ptr = oldData;
        SQLFetch_ptr = oldFetch;
        SQLFreeStmt_ptr = oldFreeStmt;
    }
};

void expectMessage(const py::list& messages, size_t index, const std::string& state,
                   const std::string& text) {
    auto message = messages[index].cast<py::tuple>();
    require(message[0].cast<std::string>() == "[" + state + "] (42)" &&
            message[1].cast<std::string>() == text, "Diagnostic message changed");
}

void expectFailure(const std::function<void()>& action) {
    try {
        action();
    } catch (const std::runtime_error&) {
        return;
    }
    throw std::runtime_error("Expected native failure");
}

void expectPoolFull(const std::function<void()>& action) {
    try {
        action();
    } catch (const std::runtime_error& error) {
        require(std::string(error.what()).find("pool size limit reached") != std::string::npos,
                "Unexpected error instead of pool capacity rejection");
        return;
    }
    throw std::runtime_error("Acquire exceeded the pool capacity");
}

struct OdbcGate {
    std::mutex mutex;
    std::condition_variable cv;
    bool entered = false;
    bool proceed = false;

    void block() {
        std::unique_lock<std::mutex> lock(mutex);
        entered = true;
        cv.notify_all();
        require(cv.wait_for(lock, std::chrono::seconds(5), [&] { return proceed; }),
                "Timed out waiting to resume an ODBC call");
    }

    void waitUntilEntered() {
        py::gil_scoped_release release;
        std::unique_lock<std::mutex> lock(mutex);
        require(cv.wait_for(lock, std::chrono::seconds(5), [&] { return entered; }),
                "Worker did not enter the expected ODBC call");
    }

    void resume() {
        std::lock_guard<std::mutex> lock(mutex);
        proceed = true;
        cv.notify_all();
    }
};

struct PoolWorker {
    std::future<std::shared_ptr<Connection>> result;
    std::thread thread;

    explicit PoolWorker(std::function<std::shared_ptr<Connection>()> action) {
        std::packaged_task<std::shared_ptr<Connection>()> task([action = std::move(action)] {
            py::gil_scoped_acquire gil;
            return action();
        });
        result = task.get_future();
        thread = std::thread(std::move(task));
    }

    void join() {
        if (!thread.joinable()) return;
        py::gil_scoped_release release;
        // A lock-order regression must fail the executable, not strand a worker
        // referencing a fixture that is already being destroyed.
        if (result.wait_for(std::chrono::seconds(10)) != std::future_status::ready) {
            std::cerr << "Timed out joining a native pool worker\n";
            std::abort();
        }
        thread.join();
    }

    std::shared_ptr<Connection> finish() {
        join();
        return result.get();
    }

    ~PoolWorker() { join(); }
};

struct ScenarioDeadline {
    std::mutex mutex;
    std::condition_variable cv;
    bool finished = false;
    std::thread watchdog;

    ScenarioDeadline() : watchdog([this] {
        std::unique_lock<std::mutex> lock(mutex);
        if (!cv.wait_for(lock, std::chrono::seconds(30), [&] { return finished; })) {
            std::cerr << "Timed out in a native pool race scenario\n";
            std::abort();
        }
    }) {}

    ~ScenarioDeadline() {
        {
            std::lock_guard<std::mutex> lock(mutex);
            finished = true;
            cv.notify_all();
        }
        watchdog.join();
    }
};

std::unique_ptr<ConnectionHandle> acquire(bool pooled = true,
                                          const py::dict& attrs = py::dict()) {
    return std::make_unique<ConnectionHandle>(u"native pool test", pooled, attrs);
}

void checkParked() {
    require(commits == 0, "Cleanup committed pending work");
    for (const auto& item : handles) {
        if (item.second->type == SQL_HANDLE_DBC) {
            require(item.second->autocommit && !item.second->transaction,
                    "Pooled DBC retained a transaction or manual mode");
        }
    }
}

void warm() {
    auto connection = acquire();
    connection->close();
    checkParked();
}

void startWork(const SqlHandlePtr& statement) {
    auto dbc = handles.at(statement->get())->parent;
    handles.at(dbc)->transaction = handles.at(dbc)->pendingWork = true;
}

void resetScenario() {
    failNext.clear();
    disconnectFailures = 0;
    auto& manager = ConnectionPoolManager::getInstance();
    manager.closePools();
    manager.configure(1, 30);
    manager.setAccepting(true);
    retiredHandles.clear();
    calls.clear();
    commits = logins = 0;
    loginTimeouts.clear();
    connectionTimeouts.clear();
    validationTimeouts.clear();
    rejectReadCommitted = false;
}
}  // namespace

int main() {
    py::scoped_interpreter interpreter;
    mssql_python::logging::LoggerBridge::updateLevel(1000);
    SQLAllocHandle_ptr = allocate;
    SQLFreeHandle_ptr = freeHandle;
    SQLSetEnvAttr_ptr = setEnv;
    SQLDriverConnect_ptr = login;
    SQLSetConnectAttr_ptr = setAttr;
    SQLGetConnectAttr_ptr = getAttr;
    SQLExecDirect_ptr = executeDirect;
    SQLEndTran_ptr = endTran;
    SQLDisconnect_ptr = disconnect;
    SQLGetInfo_ptr = getInfo;
    SQLGetDiagRec_ptr = diagnostic;

    int passed = 0;
    auto run = [&](const char* name, const std::function<void()>& test) {
        resetScenario();
        test();
        ++passed;
        std::cout << "PASS " << name << '\n';
    };
    try {
        run("autocommit pool return does not require READ COMMITTED support", [] {
            rejectReadCommitted = true;
            auto connection = acquire();
            auto statement = connection->allocStatementHandle();
            startWork(statement);
            statement.reset();
            connection->close();
            checkParked();
        });
        run("getInfo size queries allow null output and length pointers", [] {
            Handle handle{SQL_HANDLE_DBC, nullptr};
            SQLSMALLINT length = 0;
            require(getInfo(&handle, SQL_DRIVER_HDBC, nullptr, 0, &length) == SQL_SUCCESS,
                    "Size query failed");
            require(length == static_cast<SQLSMALLINT>(sizeof(SQLHDBC)),
                    "Size query returned the wrong handle size");
            require(getInfo(&handle, SQL_DRIVER_HDBC, nullptr, 0, nullptr) == SQL_SUCCESS,
                    "Optional length pointer was dereferenced");
        });
        run("getInfo rejects short buffers without writing", [] {
            Handle handle{SQL_HANDLE_DBC, nullptr};
            std::array<unsigned char, sizeof(SQLHDBC)> buffer;
            for (SQLSMALLINT capacity = -1;
                 capacity < static_cast<SQLSMALLINT>(buffer.size()); ++capacity) {
                buffer.fill(0xa5);
                SQLSMALLINT length = 0;
                require(getInfo(&handle, SQL_DRIVER_HDBC, buffer.data(), capacity, &length) == SQL_ERROR,
                        "Short buffer was accepted");
                require(length == static_cast<SQLSMALLINT>(sizeof(SQLHDBC)),
                        "Short buffer did not report the required size");
                require(std::all_of(buffer.begin(), buffer.end(),
                                    [](unsigned char byte) { return byte == 0xa5; }),
                        "Short buffer was modified");
            }
        });
        run("getInfo copies handle bytes into an unaligned exact-size buffer", [] {
            Handle handle{SQL_HANDLE_DBC, nullptr};
            SQLHDBC dbc = &handle;
            alignas(SQLHDBC) std::array<unsigned char, sizeof(SQLHDBC) + 2> buffer;
            buffer.fill(0xa5);
            require(getInfo(dbc, SQL_DRIVER_HDBC, buffer.data() + 1,
                            static_cast<SQLSMALLINT>(sizeof(dbc)), nullptr) == SQL_SUCCESS,
                    "Exact-size buffer was rejected");
            require(std::equal(buffer.begin() + 1, buffer.end() - 1,
                               reinterpret_cast<const unsigned char*>(&dbc)),
                    "Copied handle representation differs");
            require(buffer.front() == 0xa5 && buffer.back() == 0xa5,
                    "Copy wrote outside the advertised buffer");
        });
        for (SQLRETURN origin : {SQLRETURN(SQL_SUCCESS_WITH_INFO), SQLRETURN(SQL_NO_DATA)}) {
            run("successful zero-record header avoids enumeration without clearing messages", [origin] {
                auto connection = acquire();
                auto statement = connection->allocStatementHandle();
                FetchDiagnosticScope diagnostics;
                fetchResult = origin;
                py::list messages;
                messages.append(py::make_tuple("existing", "preserved"));
                calls.clear();
                require(SQLNumResultCols_wrap(statement, messages) == 0, "Column count changed");
                expectCalls({"column_count", "diag_number"});
                require(messages.size() == 1, "Zero-record gate cleared existing messages");
                statement.reset();
                connection->close();
            });
        }
        for (int scenario = 0; scenario < 9; ++scenario) {
            run("missing unsupported info unknown and nonzero headers retain enumeration", [scenario] {
                auto connection = acquire();
                auto statement = connection->allocStatementHandle();
                FetchDiagnosticScope diagnostics;
                fetchRecords = {{u"01000", u"PRINT message"},
                                {u"01004", u"visible truncation", SQL_SUCCESS_WITH_INFO}};
                switch (scenario) {
                    case 0: SQLGetDiagField_ptr = nullptr; break;
                    case 1: numberResult = SQL_ERROR; break;
                    case 2: numberResult = SQL_SUCCESS_WITH_INFO; break;
                    case 3: diagnosticCount = -1; break;
                    case 4: writeDiagnosticCount = false; break;
                    case 5: diagnosticCount = 2; break;
                    case 6: numberResult = SQL_NO_DATA; break;
                    case 7: numberResult = SQL_INVALID_HANDLE; break;
                    case 8: diagnosticCount = 1; break;  // Never cap enumeration at the header.
                }
                py::list messages;
                calls.clear();
                SQLNumResultCols_wrap(statement, messages);
                if (scenario == 0) {
                    expectCalls({"column_count", "diag_record", "diag_record", "diag_record"});
                } else {
                    expectCalls({"column_count", "diag_number", "diag_record", "diag_record",
                                 "diag_record"});
                }
                require(messages.size() == 2, "Fallback lost warning or PRINT records");
                expectMessage(messages, 0, "01000", "PRINT message");
                expectMessage(messages, 1, "01004", "visible truncation");
                statement.reset();
                connection->close();
            });
        }
        for (bool empty : {false, true}) {
            run("actual SQLFetch NO_DATA preserves return and any messages", [empty] {
                auto connection = acquire();
                auto statement = connection->allocStatementHandle();
                FetchDiagnosticScope diagnostics;
                if (!empty) {
                    diagnosticCount = 1;
                    fetchRecords = {{u"01000", u"final PRINT"}};
                }
                py::list rows, messages;
                calls.clear();
                auto ret = FetchOne_wrap(statement, rows, "utf-16le", "utf-16le",
                                         SQL_C_WCHAR, messages, py::none());
                require(ret == SQL_NO_DATA && rows.empty(), "NO_DATA result changed");
                if (empty) {
                    expectCalls({"statement_unbind", "fetch_no_data", "diag_number"});
                    require(messages.empty(), "Empty diagnostics created a message");
                } else {
                    expectCalls({"statement_unbind", "fetch_no_data", "diag_number",
                                 "diag_record", "diag_record"});
                    require(messages.size() == 1, "NO_DATA lost its PRINT record");
                    expectMessage(messages, 0, "01000", "final PRINT");
                }
                statement.reset();
                connection->close();
            });
        }
        for (int scenario = 0; scenario < 4; ++scenario) {
            run("LOB continuation filters only internal truncation and retains unrelated warnings", [scenario] {
                auto connection = acquire();
                auto statement = connection->allocStatementHandle();
                FetchDiagnosticScope diagnostics;
                diagnosticCount = 3;
                fetchRecords = {{u"01004", u"internal truncation"},
                                {u"01000", u"PRINT message"},
                                {u"01S02", u"option changed", SQL_SUCCESS_WITH_INFO}};
                if (scenario == 1) SQLGetDiagField_ptr = nullptr;
                if (scenario == 2) stateResult = SQL_ERROR;
                if (scenario == 3) stateResult = SQL_SUCCESS_WITH_INFO;
                py::list messages;
                calls.clear();
                auto value = FetchLobColumnData(statement->get(), 1, SQL_C_WCHAR,
                                                true, false, "utf-16le", messages);
                require(value.is_none() && messages.size() == 2,
                        "LOB continuation lost warnings or exposed internal truncation");
                expectMessage(messages, 0, "01000", "PRINT message");
                expectMessage(messages, 1, "01S02", "option changed");
                require(std::count(calls.begin(), calls.end(), "diag_number") ==
                            (scenario == 1 ? 0 : 1),
                        "LOB header probe count changed");
                statement.reset();
                connection->close();
            });
        }
        run("no probe for success absent messages or explicit diagnostic enumeration", [] {
            auto connection = acquire();
            auto statement = connection->allocStatementHandle();
            FetchDiagnosticScope diagnostics;
            py::list messages;
            fetchResult = SQL_SUCCESS;
            calls.clear();
            SQLNumResultCols_wrap(statement, messages);
            expectCalls({"column_count"});
            fetchResult = SQL_SUCCESS_WITH_INFO;
            calls.clear();
            SQLNumResultCols_wrap(statement, {});
            SQLNumResultCols_wrap(statement, py::none());
            expectCalls({"column_count", "column_count"});
            fetchRecords = {{u"01000", u"explicit diagnostic"}};
            calls.clear();
            messages = SQLGetAllDiagRecords(statement);
            expectCalls({"diag_record", "diag_record"});
            expectMessage(messages, 0, "01000", "explicit diagnostic");
            statement.reset();
            connection->close();
        });
        run("new login is not clean proof; repeated empty leases skip sanitation", [] {
            auto connection = acquire();
            calls.clear();
            connection->close();
            expectCalls({"get", "reset", "allocate_statement", "rollback_batch", "free"});
            for (int i = 0; i < 100; ++i) {
                calls.clear();
                connection = acquire();
                expectCalls({"alive", "isolation", "on"});
                calls.clear();
                connection->setAutocommit(true);
                expectCalls({});
                calls.clear();
                connection->close(true);
                expectCalls({});
                checkParked();
            }
            require(logins == 1, "Empty leases did not reuse the physical connection");
        });
        for (bool generic : {false, true}) {
            for (bool autocommit : {false, true}) {
                run("autocommit setters probe only to preserve or invalidate pending Arrow rows",
                    [generic, autocommit] {
                    auto connection = acquire();
                    const SQLINTEGER mode = autocommit ? SQL_AUTOCOMMIT_ON : SQL_AUTOCOMMIT_OFF;
                    connection->setAttr(SQL_ATTR_AUTOCOMMIT, py::int_(mode));
                    auto statement = connection->allocStatementHandle();
                    auto pending = std::make_shared<PendingArrowRows>(0, 1, SQL_C_CHAR, false);
                    pending->count = 1;
                    statement->setPendingArrowRows(pending);
                    const auto generation = statement->pendingArrowSnapshot().first;
                    calls.clear();
                    if (generic) {
                        connection->setAttr(SQL_ATTR_AUTOCOMMIT, py::int_(mode));
                    } else {
                        connection->setAutocommit(autocommit);
                    }
                    if (autocommit) {
                        expectCalls({"get", "on"});
                    } else {
                        expectCalls({"get", "off"});
                    }
                    require(statement->pendingArrowRows() == pending &&
                                statement->pendingArrowSnapshot().first == generation,
                            "Idempotent setter discarded pending Arrow rows");
                    calls.clear();
                    if (generic) {
                        connection->setAttr(SQL_ATTR_AUTOCOMMIT,
                                            py::int_(autocommit ? SQL_AUTOCOMMIT_OFF
                                                               : SQL_AUTOCOMMIT_ON));
                    } else {
                        connection->setAutocommit(!autocommit);
                    }
                    if (autocommit) {
                        expectCalls({"get", "off"});
                    } else {
                        expectCalls({"get", "on"});
                    }
                    require(!statement->pendingArrowRows() &&
                                statement->pendingArrowSnapshot().first == generation + 1,
                            "Changed autocommit mode retained pending Arrow rows");
                    statement.reset();
                    connection->close();
                });
            }
        }
        run("new login and repeated setters do not establish clean proof", [] {
            auto connection = acquire();
            calls.clear();
            connection->setAutocommit(true);
            connection->setAutocommit(true);
            expectCalls({"on", "on"});
            connection->close();
            connection = acquire();
            calls.clear();
            connection->setAutocommit(true);
            expectCalls({});
            connection->close();
        });
        run("manual mode is never elided; only successful sanitation restores proof", [] {
            warm();
            auto connection = acquire();
            calls.clear();
            connection->setAutocommit(false);
            connection->setAutocommit(false);
            connection->setAutocommit(true);
            connection->setAutocommit(true);
            expectCalls({"off", "off", "on", "on"});
            connection->close();
            connection = acquire();
            calls.clear();
            connection->setAutocommit(true);
            expectCalls({});
            connection->close();
        });
        run("failed setter preserves metadata invalidation and sanitation requirement", [] {
            warm();
            auto connection = acquire();
            auto statement = connection->allocStatementHandle();
            auto generation = statement->resultMetadata.snapshot().generation;
            statement->resultMetadata.publish(generation, std::make_shared<ResultMetadata>());
            calls.clear();
            failNext = "on";
            expectFailure([&] { connection->setAutocommit(true); });
            expectCalls({"on"});
            auto snapshot = statement->resultMetadata.snapshot();
            require(!snapshot.metadata && snapshot.generation == generation + 1,
                    "Setter did not invalidate metadata before ODBC failure");
            statement.reset();
            calls.clear();
            connection->setAutocommit(true);
            expectCalls({"on"});
            calls.clear();
            connection->close();
            expectCalls({"get", "reset", "allocate_statement", "rollback_batch", "free"});
        });
        run("timeout=30 is applied before login and preserves repeated empty-lease fast path", [] {
            py::dict attrs;
            attrs[py::int_(SQL_ATTR_LOGIN_TIMEOUT)] = py::int_(30);
            auto connection = acquire(true, attrs);
            connection->setAutocommit(true);
            require(loginTimeouts == std::vector<SQLULEN>{30},
                    "Login timeout was not applied as 30 before SQLDriverConnect");
            require(std::count(calls.begin(), calls.end(), "attribute") == 1,
                    "Login timeout was not applied exactly once");
            calls.clear();
            connection->close(true);
            expectCalls({"get", "reset", "allocate_statement", "rollback_batch", "free"});
            for (int i = 0; i < 100; ++i) {
                connection = acquire(true, attrs);
                connection->setAutocommit(true);
                calls.clear();
                connection->close(true);
                expectCalls({});
                checkParked();
            }
            require(logins == 1 && loginTimeouts == std::vector<SQLULEN>{30},
                    "Timed leases did not reuse the physical connection with timeout 30");
        });
        for (const auto& timeouts : std::vector<std::array<SQLULEN, 3>>{
                 {15, 1, 1}, {3, 7, 3}, {0, 1, 1},
                 {15, 0, 15}, {0, 0, 15}, {15, 15, 15}}) {
            run("checkout uses the shorter positive timeout and restores the original", [&timeouts] {
                py::dict attrs;
                attrs[py::int_(SQL_ATTR_LOGIN_TIMEOUT)] = py::int_(timeouts[0]);
                attrs[py::int_(SQL_ATTR_CONNECTION_TIMEOUT)] = py::int_(timeouts[1]);
                auto connection = acquire(true, attrs);
                connection->close();
                connectionTimeouts.clear();
                connection = acquire(true, attrs);
                require(logins == 1, "Timeout configuration prevented physical connection reuse");
                require(validationTimeouts == std::vector<SQLULEN>{timeouts[2]},
                        "Checkout validation ignored the shorter positive timeout");
                require(connectionTimeouts == std::vector<SQLULEN>{timeouts[2], timeouts[1]},
                        "Checkout did not set and restore the connection timeout");
                require(connection->getConnectionTimeout() == timeouts[1],
                        "Checkout changed the lease's connection timeout");
                connection->close();
            });
        }
        run("valid scalar timeout cannot make dirty work clean", [] {
            warm();
            auto connection = acquire();
            auto statement = connection->allocStatementHandle();
            startWork(statement);
            statement.reset();
            connection->setAttr(SQL_ATTR_LOGIN_TIMEOUT, py::int_(30));
            calls.clear();
            connection->close();
            expectCalls({"get", "reset", "allocate_statement", "rollback_batch", "free"});
            checkParked();
            connection = acquire();
            calls.clear();
            connection->close();
            expectCalls({});
        });
        for (bool timeoutFirst : {true, false}) {
            run("scalar timeout never clears an unknown attribute's permanent invalidation", [timeoutFirst] {
                py::dict attrs;
                auto setTimeout = [&] {
                    attrs[py::int_(SQL_ATTR_LOGIN_TIMEOUT)] = py::int_(30);
                };
                if (timeoutFirst) {
                    setTimeout();
                }
                attrs[py::int_(SQL_ATTR_ACCESS_MODE)] = py::int_(SQL_MODE_READ_WRITE);
                if (!timeoutFirst) {
                    setTimeout();
                }
                auto connection = acquire(true, attrs);
                require(loginTimeouts == std::vector<SQLULEN>{30},
                        "Timeout was lost when combined with another attribute");
                connection->close();
                connection = acquire();
                connection->setAttr(SQL_ATTR_LOGIN_TIMEOUT, py::int_(30));
                connection->close();
                connection = acquire();
                calls.clear();
                connection->close();
                expectCalls({"get", "reset", "allocate_statement", "rollback_batch", "free"});
            });
        }
        for (const py::object& value : std::vector<py::object>{
                 py::str("30"), py::bytes("30"), py::bool_(true),
                 py::int_(-1), py::int_(uint64_t{1} << 32)}) {
            run("nonscalar and out-of-range login timeouts permanently disable proof", [&value] {
                warm();
                auto connection = acquire();
                connection->setAttr(SQL_ATTR_LOGIN_TIMEOUT, value);
                calls.clear();
                connection->close();
                expectCalls({"get", "reset", "allocate_statement", "rollback_batch", "free"});
                connection = acquire();
                calls.clear();
                connection->close();
                expectCalls({"get", "reset", "allocate_statement", "rollback_batch", "free"});
            });
        }
        for (const py::object& value : std::vector<py::object>{
                 py::float_(30.0), py::eval("1 << 100")}) {
            run("unsupported or overflowing timeout conversion fails closed", [&value] {
                warm();
                auto connection = acquire();
                expectFailure([&] { connection->setAttr(SQL_ATTR_LOGIN_TIMEOUT, value); });
                calls.clear();
                connection->close();
                expectCalls({"get", "reset", "allocate_statement", "rollback_batch", "free"});
                connection = acquire();
                calls.clear();
                connection->close();
                expectCalls({"get", "reset", "allocate_statement", "rollback_batch", "free"});
            });
        }
        run("failed login-timeout application releases capacity without login", [] {
            py::dict attrs;
            attrs[py::int_(SQL_ATTR_LOGIN_TIMEOUT)] = py::int_(30);
            failNext = "attribute";
            expectFailure([&] { acquire(true, attrs); });
            require(logins == 0, "Connected despite failed login-timeout application");
            auto connection = acquire(true, attrs);
            require(loginTimeouts == std::vector<SQLULEN>{30},
                    "Failed timeout application did not release pool capacity");
            calls.clear();
            connection->close();
            expectCalls({"get", "reset", "allocate_statement", "rollback_batch", "free"});
        });
        run("manual mode rolls back once and parks in autocommit", [] {
            warm();
            auto connection = acquire();
            connection->setAutocommit(false);
            calls.clear();
            connection->close();
            expectCalls({"get", "rollback", "on"});
            checkParked();
        });
        run("statement allocation invalidates even without execution", [] {
            warm();
            auto connection = acquire();
            auto statement = connection->allocStatementHandle();
            statement.reset();
            calls.clear();
            connection->close();
            expectCalls({"get", "reset", "allocate_statement", "rollback_batch", "free"});
            connection = acquire();
            calls.clear();
            connection->close();
            expectCalls({});
        });
        run("failed statement allocation invalidates clean proof", [] {
            warm();
            auto connection = acquire();
            failNext = "allocate_statement";
            expectFailure([&] { connection->allocStatementHandle(); });
            calls.clear();
            connection->close();
            expectCalls({"get", "reset", "allocate_statement", "rollback_batch", "free"});
        });
        run("explicit transaction and retained statement alias across leases", [] {
            warm();
            auto connection = acquire();
            auto statement = connection->allocStatementHandle();
            startWork(statement);
            auto generation = statement->resultMetadata.snapshot().generation;
            statement->resultMetadata.publish(generation, std::make_shared<ResultMetadata>());
            connection->close();
            auto metadata = statement->resultMetadata.snapshot();
            require(!metadata.metadata && metadata.generation == generation + 1,
                    "Pool sanitation must invalidate result metadata exactly once");
            checkParked();
            connection = acquire();
            calls.clear();
            connection->setAutocommit(true);
            expectCalls({"on"});
            startWork(statement);
            calls.clear();
            connection->close();
            expectCalls({"get", "reset", "allocate_statement", "rollback_batch", "free"});
            checkParked();
            statement.reset();
            connection = acquire();
            connection->close();
            connection = acquire();
            calls.clear();
            connection->close();
            expectCalls({});
        });
        for (bool fail : {false, true}) {
            run("child lifetime count outlives weak pointer expiration", [fail] {
                auto cleanup = std::make_shared<ConnectionCleanupState>();
                SQLHANDLE nativeStatement = nullptr;
                require(SQL_SUCCEEDED(allocate(SQL_HANDLE_STMT, nullptr, &nativeStatement)),
                        "Test statement allocation failed");
                auto statement = std::make_shared<SqlHandle>(
                    static_cast<SQLSMALLINT>(SQL_HANDLE_STMT), nativeStatement, cleanup);
                std::weak_ptr<SqlHandle> alias = statement;
                bool sawExpiredWithPendingCleanup = false;
                {
                    CallbackScope callback(duringFree, [&] {
                        sawExpiredWithPendingCleanup =
                            alias.expired() && cleanup->childStatementCount == 1;
                    });
                    if (fail) failNext = "free";
                    statement.reset();
                }
                require(sawExpiredWithPendingCleanup,
                        "Lifetime count did not cover the expired wrapper's destructor");
                require(cleanup->childStatementCount == 0, "Completed destructor retained its count");
                require(cleanup->childFreeFailed == fail, "Destructor lost the native free outcome");
                if (fail) {
                    require(SQL_SUCCEEDED(freeHandle(SQL_HANDLE_STMT, nativeStatement)),
                            "Test orphan cleanup failed");
                }
            });
        }
        for (bool pooled : {false, true}) {
            for (bool autocommit : {false, true}) {
                run("explicit discard reclaims children and releases capacity without check-in",
                    [pooled, autocommit] {
                    auto connection = acquire(pooled);
                    connection->setAutocommit(autocommit);
                    auto statement = connection->allocStatementHandle();
                    startWork(statement);
                    const auto nativeStatement = statement->get();
                    const auto dbc = handles.at(nativeStatement)->parent;
                    calls.clear();
                    connection->discard();
                    expectCalls({"off", "rollback", "disconnect", "free"});
                    require(handles.count(nativeStatement) == 0 && handles.count(dbc) == 0,
                            "Explicit discard retained native handles");
                    require(statement->isImplicitlyFreed(), "Discard retained a usable alias");
                    require(commits == 0, "Explicit discard committed pending work");
                    calls.clear();
                    connection->discard();
                    statement.reset();
                    connection.reset();
                    expectCalls({});
                    connection = acquire(pooled);
                    require(logins == 2, "Discard did not replace the physical connection");
                    connection->close();
                });
            }
            run("explicit discard retires a connection after failed child release", [pooled] {
                auto connection = acquire(pooled);
                auto statement = connection->allocStatementHandle();
                failNext = "free";
                require(statement->freeHandle() == SQL_ERROR, "Expected failed child release");
                connection->discard();
                require(statement->isImplicitlyFreed(), "Failed child survived explicit discard");
                connection = acquire(pooled);
                require(logins == 2, "Failed child prevented release of pool capacity");
                connection->close();
            });
        }
        for (bool disconnectParent : {false, true}) {
            run("successful statement teardown releases ordinary parameter storage",
                [disconnectParent] {
                auto connection = acquire(false);
                auto statement = connection->allocStatementHandle();
                auto storage = std::make_shared<int>(42);
                std::weak_ptr<int> retained = storage;
                statement->boundParamBuffers.push_back(storage);
                storage.reset();
                failNext = "free";
                require(statement->freeHandle() == SQL_ERROR, "Expected failed statement free");
                require(!retained.expired(), "Failed free released bound parameter storage");
                if (disconnectParent) {
                    connection->discard();
                } else {
                    CallbackScope callback(duringFree, [&] {
                        require(!retained.expired(), "Storage released before native free completed");
                    });
                    statement->freeChecked();
                }
                require(retained.expired(), "Retained statement wrapper kept freed parameter storage");
                require(statement->boundParamBuffers.empty(), "Freed statement retained bindings");
                connection->discard();
            });
        }
        for (bool retrySucceeds : {false, true}) {
            run("checked cleanup reads poisoned handle diagnostics without releasing bound storage",
                [retrySucceeds] {
                auto connection = acquire();
                auto statement = connection->allocStatementHandle();
                auto storage = std::make_shared<int>(42);
                std::weak_ptr<int> retained = storage;
                statement->retainFailedParameters({storage});
                storage.reset();
                expectFailure([&] { statement->get(); });
                failNext = "free";
                ErrorInfo error;
                require(statement->freeHandle(&error) == SQL_ERROR, "Expected failed cleanup retry");
                require(error.sqlState == "HY000" && error.ddbcErrorMsg == "failed",
                        "Checked cleanup lost the live poisoned handle's diagnostics");
                expectFailure([&] { statement->get(); });
                require(!retained.expired(), "Failed cleanup released bound parameter storage");
                if (retrySucceeds) {
                    statement->freeChecked();
                } else {
                    connection->discard();
                }
                require(retained.expired(), "Successful teardown retained parameter storage");
                connection->discard();
            });
        }
        run("failed cursor free discards the connection and invalidates surviving aliases", [] {
            warm();
            auto connection = acquire();
            auto statement = connection->allocStatementHandle();
            startWork(statement);
            const auto nativeStatement = statement->get();
            const auto dbc = handles.at(nativeStatement)->parent;
            failNext = "free";
            require(statement->freeHandle() == SQL_ERROR, "Expected failed free");
            calls.clear();
            expectFailure([&] { connection->close(); });
            expectCalls({"off", "rollback", "disconnect", "free"});
            require(handles.count(nativeStatement) == 0 && handles.count(dbc) == 0,
                    "Discard did not reclaim the failed statement and its connection");
            require(statement->isImplicitlyFreed(), "Surviving alias was not invalidated");
            calls.clear();
            require(statement->freeHandle() == SQL_SUCCESS, "Implicitly freed alias failed cleanup");
            statement.reset();
            expectCalls({});
            require(commits == 0, "Discard committed pending work");
            connection = acquire();
            require(logins == 2, "Discard did not release capacity / replace DBC");
            connection->close();
            checkParked();
        });
        for (bool autocommit : {true, false}) {
            for (bool explicitFailure : {true, false}) {
                run("expired alias after failed destruction cannot return an orphan to the pool",
                    [autocommit, explicitFailure] {
                    warm();
                    auto connection = acquire();
                    connection->setAutocommit(autocommit);
                    auto statement = connection->allocStatementHandle();
                    startWork(statement);
                    const auto nativeStatement = statement->get();
                    const auto dbc = handles.at(nativeStatement)->parent;
                    std::weak_ptr<SqlHandle> alias = statement;
                    if (explicitFailure) {
                        failNext = "free";
                        require(statement->freeHandle() == SQL_ERROR, "Expected explicit free failure");
                    }
                    failNext = "free";
                    statement.reset();
                    require(alias.expired(), "Wrapper did not expire");
                    require(handles.count(nativeStatement) == 1, "Native free unexpectedly succeeded");
                    calls.clear();
                    expectFailure([&] { connection->close(); });
                    expectCalls({"off", "rollback", "disconnect", "free"});
                    require(handles.count(nativeStatement) == 0 && handles.count(dbc) == 0,
                            "Discard did not reclaim the orphan and its connection");
                    require(commits == 0, "Orphan cleanup committed pending work");
                    connection = acquire();
                    require(logins == 2, "Orphan cleanup did not release the size-one pool capacity");
                    connection->close();
                    connection = acquire();
                    calls.clear();
                    connection->close();
                    expectCalls({});
                    require(logins == 2, "Replacement connection did not retain the clean fast path");
                    checkParked();
                });
            }
        }
        run("successful retry cannot clear a previous child-free failure", [] {
            warm();
            auto connection = acquire();
            auto statement = connection->allocStatementHandle();
            startWork(statement);
            failNext = "free";
            require(statement->freeHandle() == SQL_ERROR, "Expected explicit free failure");
            require(statement->freeHandle() == SQL_SUCCESS, "Expected successful retry");
            statement.reset();
            calls.clear();
            expectFailure([&] { connection->close(); });
            expectCalls({"off", "rollback", "disconnect", "free"});
            connection = acquire();
            require(logins == 2, "Successful retry cleared the failure latch");
            connection->close();
            checkParked();
        });
        run("child-free failure while parked rejects the connection at checkout", [] {
            warm();
            auto connection = acquire();
            auto statement = connection->allocStatementHandle();
            const auto nativeStatement = statement->get();
            const auto dbc = handles.at(nativeStatement)->parent;
            connection->close();
            failNext = "free";
            statement.reset();
            require(handles.count(nativeStatement) == 1, "Expected orphaned statement");
            connection = acquire();
            require(logins == 2, "Checkout reused a connection with failed child cleanup");
            require(handles.count(nativeStatement) == 0 && handles.count(dbc) == 0,
                    "Checkout did not reclaim the orphan and its connection");
            connection->close();
            checkParked();
        });
        run("child-free failure during sanitation still discards the connection", [] {
            warm();
            auto connection = acquire();
            auto statement = connection->allocStatementHandle();
            startWork(statement);
            const auto nativeStatement = statement->get();
            const auto dbc = handles.at(nativeStatement)->parent;
            {
                CallbackScope callback(duringRollbackBatch, [&] {
                    failNext = "free";
                    statement.reset();
                });
                expectFailure([&] { connection->close(); });
            }
            require(handles.count(nativeStatement) == 0 && handles.count(dbc) == 0,
                    "Sanitation hid a failed destructor's orphan");
            require(commits == 0, "Sanitation failure committed pending work");
            connection = acquire();
            require(logins == 2, "Sanitation failure did not release capacity");
            connection->close();
            checkParked();
        });
        run("child-free failure during checkout reset rejects the candidate", [] {
            warm();
            auto connection = acquire();
            auto statement = connection->allocStatementHandle();
            const auto nativeStatement = statement->get();
            const auto dbc = handles.at(nativeStatement)->parent;
            connection->close();
            {
                CallbackScope callback(duringReset, [&] {
                    failNext = "free";
                    statement.reset();
                });
                connection = acquire();
            }
            require(logins == 2, "Checkout reset hid a failed child free");
            require(handles.count(nativeStatement) == 0 && handles.count(dbc) == 0,
                    "Checkout reset did not reclaim the orphan and its connection");
            connection->close();
            checkParked();
        });
        for (const auto* operation : {"get", "reset", "allocate_statement", "rollback_batch", "free"}) {
            run(operation, [operation] {
                auto connection = acquire();
                auto statement = connection->allocStatementHandle();
                startWork(statement);
                statement.reset();
                calls.clear();
                failNext = operation;
                expectFailure([&] { connection->close(); });
                require(std::find(calls.begin(), calls.end(), "disconnect") != calls.end(),
                        "Failed sanitation did not disconnect");
                require(commits == 0, "Failure cleanup committed work");
                connection = acquire();
                require(logins == 2, "Discard did not release capacity / replace DBC");
                connection->close();
                checkParked();
            });
        }
        for (const auto* operation : {"rollback", "on"}) {
            run("manual-mode sanitation failure", [operation] {
                auto connection = acquire();
                connection->setAutocommit(false);
                calls.clear();
                failNext = operation;
                expectFailure([&] { connection->close(); });
                require(std::find(calls.begin(), calls.end(), "disconnect") != calls.end(),
                        "Failed manual-mode sanitation did not disconnect");
                if (std::string(operation) == "rollback") {
                    require(std::find(calls.begin(), calls.end(), "on") == calls.end(),
                            "Enabled autocommit after failed rollback");
                }
                require(commits == 0, "Failure cleanup committed work");
                connection = acquire();
                require(logins == 2, "Discard did not release capacity / replace DBC");
                connection->close();
                checkParked();
            });
        }
        for (auto info : {SQL_DRIVER_HDBC, SQL_DRIVER_HENV, SQL_DRIVER_HSTMT, SQL_DRIVER_HLIB}) {
            run("raw handle exposure permanently disables proof", [info] {
                warm();
                auto connection = acquire();
                connection->getInfo(static_cast<SQLUSMALLINT>(info));
                connection->close();
                connection = acquire();
                calls.clear();
                connection->setAutocommit(true);
                expectCalls({"on"});
                calls.clear();
                connection->close();
                expectCalls({"get", "reset", "allocate_statement", "rollback_batch", "free"});
            });
        }
        run("ordinary getinfo invalidates the current lease only", [] {
            warm();
            auto connection = acquire();
            connection->getInfo(SQL_DBMS_NAME);
            calls.clear();
            connection->close();
            expectCalls({"get", "reset", "allocate_statement", "rollback_batch", "free"});
            connection = acquire();
            calls.clear();
            connection->close();
            expectCalls({});
        });
        run("arbitrary attrs_before disable proof", [] {
            py::dict attrs;
            attrs[py::int_(SQL_ATTR_CONNECTION_TIMEOUT)] = py::int_(30);
            auto connection = acquire(true, attrs);
            connection->close();
            connection = acquire();
            calls.clear();
            connection->setAutocommit(true);
            expectCalls({"on"});
            calls.clear();
            connection->close();
            expectCalls({"get", "reset", "allocate_statement", "rollback_batch", "free"});
        });
        for (bool fail : {false, true}) {
            run("generic set_attr including failure disables proof", [fail] {
                warm();
                auto connection = acquire();
                if (fail) {
                    failNext = "attribute";
                    expectFailure([&] { connection->setAttr(SQL_ATTR_LOGIN_TIMEOUT, py::int_(30)); });
                } else {
                    connection->setAttr(SQL_ATTR_AUTOCOMMIT, py::int_(SQL_AUTOCOMMIT_OFF));
                }
                calls.clear();
                connection->close();
                if (fail) {
                    expectCalls({"get", "reset", "allocate_statement", "rollback_batch", "free"});
                } else {
                    expectCalls({"get", "rollback", "on"});
                }
                connection = acquire();
                calls.clear();
                connection->close();
                expectCalls({"get", "reset", "allocate_statement", "rollback_batch", "free"});
            });
        }
        for (const auto* operation : {"commit", "rollback", "on", "off", "get"}) {
            run("failed native operation invalidates clean proof", [operation] {
                warm();
                auto connection = acquire();
                if (std::string(operation) == "on") {
                    // A proven ON->ON is deliberately skipped; inject failure
                    // only after an operation invalidates that proof.
                    auto statement = connection->allocStatementHandle();
                }
                failNext = operation;
                expectFailure([&] {
                    if (std::string(operation) == "commit") {
                        connection->commit();
                    } else if (std::string(operation) == "rollback") {
                        connection->rollback();
                    } else if (std::string(operation) == "get") {
                        connection->getAutocommit();
                    } else {
                        connection->setAutocommit(std::string(operation) == "on");
                    }
                });
                calls.clear();
                connection->close();
                expectCalls({"get", "reset", "allocate_statement", "rollback_batch", "free"});
            });
        }
        for (const auto* operation : {"reset", "isolation"}) {
            run("failed deferred reset replaces the physical connection", [operation] {
                auto connection = acquire();
                connection->setAutocommit(false);
                connection->close();
                failNext = operation;
                connection = acquire();
                require(logins == 2, "Failed reset was reused");
                calls.clear();
                connection->close();
                expectCalls({"get", "reset", "allocate_statement", "rollback_batch", "free"});
            });
        }
        run("abandonment rolls back and releases capacity", [] {
            auto connection = acquire();
            auto statement = connection->allocStatementHandle();
            startWork(statement);
            connection.reset();
            require(commits == 0, "Abandoned connection committed work");
            connection = acquire();
            require(logins == 2, "Abandonment did not release capacity");
            connection->close();
            checkParked();
        });
        for (bool autocommit : {true, false}) {
            run("unpooled close does not run pooled sanitation", [autocommit] {
                auto connection = acquire(false);
                connection->setAutocommit(autocommit);
                calls.clear();
                connection->close(true);
                if (autocommit) {
                    expectCalls({"get", "disconnect", "free"});
                } else {
                    expectCalls({"get", "rollback", "disconnect", "free"});
                }
            });
        }
        for (const auto* operation : {"get", "rollback"}) {
            run("unpooled failure discards without pool sanitation", [operation] {
                auto connection = acquire(false);
                connection->setAutocommit(false);
                failNext = operation;
                expectFailure([&] { connection->close(true); });
                require(std::find(calls.begin(), calls.end(), "disconnect") != calls.end(),
                        "Unpooled failure did not disconnect");
                require(commits == 0, "Unpooled error cleanup committed work");
            });
        }
        run("raw unpooled disconnect failure preserves connection and children", [] {
            auto connection = acquire(false);
            connection->setAutocommit(false);
            auto statement = connection->allocStatementHandle();
            startWork(statement);
            calls.clear();
            expectFailure([&] { connection->close(); });
            expectCalls({"disconnect"});
            require(handles.count(statement->get()) == 1, "Live child was freed");
            auto sibling = connection->allocStatementHandle();
            connection->rollback();
            connection->close();
            require(statement->isImplicitlyFreed() && sibling->isImplicitlyFreed(),
                    "Successful disconnect did not invalidate children");
        });
        for (bool validation : {false, true}) {
            for (bool success : {false, true}) {
                run("open and validation completion across close preserve newer reservations",
                    [validation, success] {
                    ScenarioDeadline deadline;
                    ConnectionPool pool(2, 600);
                    std::shared_ptr<Connection> candidate;
                    SQLHANDLE staleDbc = nullptr;
                    if (validation) {
                        candidate = pool.acquire(u"native generation race");
                        staleDbc = candidate->getDbcHandle()->get();
                        pool.release(candidate);
                    }
                    OdbcGate first, second;
                    std::atomic<int> loginEntries{0};
                    CallbackScope loginCallback(duringLogin, [&] {
                        const int entry = loginEntries.fetch_add(1);
                        if (!validation && entry == 0) first.block();
                        if (entry == (validation ? 0 : 1)) second.block();
                    });
                    CallbackScope resetCallback(duringReset, [&] {
                        if (validation) first.block();
                    });
                    py::object retryFactory = py::none();
                    if (validation && !success) {
                        retryFactory = py::cpp_function([]() -> py::dict {
                            throw std::runtime_error("expected reopen failure");
                        });
                    }
                    PoolWorker a([&] {
                        return pool.acquire(u"native generation race", py::dict(), retryFactory);
                    });
                    first.waitUntilEntered();
                    require(pool.current_size() == 1 && pool.in_flight() == 1,
                            "First operation did not reserve a slot");
                    pool.close();
                    require(pool.current_size() == 1 && pool.in_flight() == 1 &&
                                pool.generation() == 1,
                            "Close lost an in-flight reservation");
                    PoolWorker b([&] { return pool.acquire(u"native generation race"); });
                    second.waitUntilEntered();
                    require(pool.current_size() == 2 && pool.in_flight() == 2,
                            "New generation did not retain both reservations");
                    expectPoolFull([&] { pool.acquire(u"native generation race"); });
                    if (success) {
                        second.resume();
                        auto newer = b.finish();
                        require(pool.current_size() == 2 && pool.checked_out() == 1 &&
                                    pool.in_flight() == 1,
                                "New open consumed the old reservation");
                        first.resume();
                        auto retried = a.finish();
                        require(retried->matchesPoolOrigin(pool.pool_id(), 1) &&
                                    newer->matchesPoolOrigin(pool.pool_id(), 1),
                                "Stale operation was published into the new generation");
                        require(logins == 3 && pool.current_size() == 2 &&
                                    pool.checked_out() == 2 && pool.in_flight() == 0,
                                "Stale completion did not disconnect and retry exactly once");
                        require(std::count(calls.begin(), calls.end(), "disconnect") == 1,
                                "Stale physical connection was not disconnected");
                        if (validation) {
                            require(!candidate->getDbcHandle() && handles.count(staleDbc) == 0,
                                    "Stale candidate was reused instead of replaced");
                        }
                        pool.discard(retried);
                        pool.discard(newer);
                    } else {
                        {
                            std::lock_guard<std::recursive_mutex> lock(fakeMutex);
                            failNext = validation ? "isolation" : "login";
                        }
                        first.resume();
                        bool failed = false;
                        try {
                            a.finish();
                        } catch (const py::error_already_set& error) {
                            require(validation && error.matches(PyExc_RuntimeError) &&
                                        std::string(error.what()).find("expected reopen failure") !=
                                            std::string::npos,
                                    "Unexpected validation/reopen exception");
                            failed = true;
                        } catch (const std::runtime_error& error) {
                            require(!validation &&
                                        std::string(error.what()).find("failed") != std::string::npos,
                                    "Unexpected open exception");
                            failed = true;
                        }
                        {
                            std::lock_guard<std::recursive_mutex> lock(fakeMutex);
                            require(failed && failNext.empty(),
                                    "Expected open or validation failure was not exercised");
                        }
                        require(pool.current_size() == 1 && pool.in_flight() == 1 &&
                                    pool.checked_out() == 0,
                                "Old failure cancelled the newer in-flight reservation");
                        {
                            std::lock_guard<std::recursive_mutex> lock(fakeMutex);
                            failNext = "login";
                        }
                        second.resume();
                        bool secondFailed = false;
                        try {
                            b.finish();
                        } catch (const std::runtime_error& error) {
                            require(std::string(error.what()).find("failed") != std::string::npos,
                                    "Unexpected second open exception");
                            secondFailed = true;
                        }
                        require(secondFailed && failNext.empty(),
                                "Second failed open was not exercised");
                    }
                    pool.close();
                    require(pool.current_size() == 0 && pool.in_flight() == 0 &&
                                pool.checked_out() == 0 && pool.canEvict(),
                            "Race cleanup leaked capacity");
                });
            }
            run("max-size-one retains open and validation reservations across close", [validation] {
                ScenarioDeadline deadline;
                ConnectionPool pool(1, 600);
                if (validation) {
                    auto candidate = pool.acquire(u"native single reservation");
                    pool.release(candidate);
                }
                bool observed = false;
                bool first = true;
                auto interleave = [&] {
                    if (!first) return;
                    first = false;
                    py::gil_scoped_acquire gil;
                    pool.close();
                    require(pool.current_size() == 1 && pool.in_flight() == 1 &&
                                !pool.canEvict(),
                            "Close released a live reservation");
                    expectPoolFull([&] { pool.acquire(u"native single reservation"); });
                    observed = true;
                };
                {
                    CallbackScope callback(validation ? duringReset : duringLogin, interleave);
                    auto connection = pool.acquire(u"native single reservation");
                    require(observed && connection->matchesPoolOrigin(pool.pool_id(), 1),
                            "Stale open or validation bypassed the generation retry");
                    require(logins == 2 && pool.checked_out() == 1 && pool.in_flight() == 0,
                            "Size-one retry did not retain exactly one live connection");
                    pool.discard(connection);
                }
                pool.close();
                require(pool.canEvict(), "Size-one retry leaked capacity");
            });
        }
        run("stale checked-out release cannot repopulate the next generation", [] {
            ScenarioDeadline deadline;
            ConnectionPool pool(1, 600);
            auto old = pool.acquire(u"native stale release");
            pool.close();
            expectPoolFull([&] { pool.acquire(u"native stale release"); });
            pool.release(old);
            require(!old->getDbcHandle() && pool.canEvict(),
                    "Stale release retained its physical connection or reservation");
            auto replacement = pool.acquire(u"native stale release");
            const auto dbc = replacement->getDbcHandle()->get();
            require(replacement->matchesPoolOrigin(pool.pool_id(), 1),
                    "Replacement has the wrong generation");
            pool.release(replacement);
            auto reused = pool.acquire(u"native stale release");
            require(reused->getDbcHandle()->get() == dbc && logins == 2,
                    "New-generation idle connection was not reused");
            pool.discard(reused);
            pool.close();
        });
        run("foreign pool release cannot adopt a lease or consume replacement capacity", [] {
            ScenarioDeadline deadline;
            ConnectionPool original(1, 600), replacement(1, 600);
            auto old = original.acquire(u"native recreated pool");
            require(replacement.pool_id() > original.pool_id(), "Pool identity was reused");
            replacement.release(old);
            require(!old->getDbcHandle() && replacement.current_size() == 0 &&
                        replacement.checked_out() == 0,
                    "Replacement adopted a foreign lease");
            auto current = replacement.acquire(u"native recreated pool");
            replacement.release(old);
            require(replacement.current_size() == 1 && replacement.checked_out() == 1 &&
                        current->isAlive(),
                    "Repeated foreign release corrupted replacement capacity");
            expectPoolFull([&] { replacement.acquire(u"native recreated pool"); });
            original.discard(old);
            replacement.discard(current);
            original.close();
            replacement.close();
            require(original.canEvict() && replacement.canEvict(),
                    "Foreign-release fixture did not retire both pools");
        });
        run("disable rejects acquisition through a previously selected empty pool", [] {
            ScenarioDeadline deadline;
            auto& manager = ConnectionPoolManager::getInstance();
            const std::u16string key = u"native disable selected pool";
            std::weak_ptr<ConnectionPool> origin;
            auto connection = manager.acquireConnection(key, py::dict(), key, py::none(), &origin);
            manager.returnConnection(key, origin, connection);
            auto selected = origin.lock();
            manager.setAccepting(false);
            manager.closePools();
            require(selected && selected->current_size() == 0,
                    "Disable did not close the selected pool's idle connection");
            auto raced = selected->acquire(key);
            require(!raced && logins == 1 && selected->canEvict(),
                    "A previously selected pool opened a connection after disable");
            selected.reset();
            manager.closePools();
            require(origin.expired(), "Disable retained an empty pool");
        });
        for (bool validation : {false, true}) {
            run("disable prevents publication of an in-flight open or validation", [validation] {
                ScenarioDeadline deadline;
                auto& manager = ConnectionPoolManager::getInstance();
                const std::u16string key = u"native disable in-flight checkout";
                std::weak_ptr<ConnectionPool> origin;
                std::shared_ptr<Connection> candidate;
                if (validation) {
                    candidate = manager.acquireConnection(key, py::dict(), key, py::none(), &origin);
                    manager.returnConnection(key, origin, candidate);
                }
                OdbcGate blocked;
                CallbackScope callback(validation ? duringReset : duringLogin,
                                       [&] { blocked.block(); });
                PoolWorker worker([&] {
                    return manager.acquireConnection(key, py::dict(), key, py::none(), &origin);
                });
                blocked.waitUntilEntered();
                auto pool = origin.lock();
                require(pool && pool->current_size() == 1 && pool->in_flight() == 1,
                        "Checkout did not retain its reservation");
                manager.setAccepting(false);
                // Do not advance the generation: admission must stop as soon as
                // disable starts, not only after closePools reaches this pool.
                blocked.resume();
                auto raced = worker.finish();
                require(!raced && logins == 1 && pool->current_size() == 0 &&
                            pool->in_flight() == 0 && pool->checked_out() == 0,
                        "Disabled checkout published or retried a pooled connection");
                if (candidate) {
                    require(!candidate->getDbcHandle(), "Disabled validation leaked its DBC");
                }
                pool.reset();
                manager.closePools();
                require(origin.expired(), "Disable retained a completed checkout's pool");
            });
        }
        run("return after disable disconnects before the pool generation advances", [] {
            ScenarioDeadline deadline;
            auto& manager = ConnectionPoolManager::getInstance();
            const std::u16string key = u"native disable checked-out return";
            std::weak_ptr<ConnectionPool> origin;
            auto connection = manager.acquireConnection(key, py::dict(), key, py::none(), &origin);
            auto pool = origin.lock();
            manager.setAccepting(false);
            manager.returnConnection(key, origin, connection);
            require(!connection->getDbcHandle() && pool->current_size() == 0 &&
                        pool->checked_out() == 0 && pool->in_flight() == 0,
                    "Return cached a connection after admission was disabled");
            pool.reset();
            manager.closePools();
            require(origin.expired(), "Disable retained a returned lease's pool");
        });
        run("manager defers replacement while old-generation leases are checked out", [] {
            ScenarioDeadline deadline;
            auto& manager = ConnectionPoolManager::getInstance();
            manager.configure(2, 600);
            const std::u16string key = u"native manager checked-out replacement";
            std::weak_ptr<ConnectionPool> oldOrigin, newerOrigin, finalOrigin;
            auto old = manager.acquireConnection(key, py::dict(), key, py::none(), &oldOrigin);
            const auto poolId = old->originPoolId();
            manager.setAccepting(false);
            manager.closePools();
            manager.setAccepting(true);
            auto newer = manager.acquireConnection(key, py::dict(), key, py::none(), &newerOrigin);
            require(newer->matchesPoolOrigin(poolId, 1),
                    "Manager replaced a pool with a checked-out connection");
            expectPoolFull([&] { manager.acquireConnection(key); });
            manager.returnConnection(key, oldOrigin, old);
            require(!old->getDbcHandle(), "Manager returned a stale lease to idle storage");
            auto final = manager.acquireConnection(key, py::dict(), key, py::none(), &finalOrigin);
            require(final->matchesPoolOrigin(poolId, 1), "Manager lost the retained pool");
            manager.returnConnection(key, newerOrigin, newer);
            manager.returnConnection(key, finalOrigin, final);
            manager.closePools();
            require(oldOrigin.expired() && newerOrigin.expired() && finalOrigin.expired(),
                    "Manager retained a pool after all physical connections closed");
        });
        for (int path = 0; path < 4; ++path) {
            run("release close prune and discard retain capacity during physical disconnect", [path] {
                ScenarioDeadline deadline;
                ConnectionPool pool(1, path == 2 ? -1 : 600);
                auto connection = pool.acquire(u"native disconnect reservation");
                if (path == 0) pool.close();
                if (path == 1 || path == 2) pool.release(connection);
                bool observed = false;
                std::shared_ptr<Connection> replacement;
                {
                    CallbackScope callback(duringDisconnect, [&] {
                        py::gil_scoped_acquire gil;
                        require(pool.current_size() == 1 && pool.in_flight() == 1 &&
                                    pool.checked_out() == 0 && !pool.canEvict(),
                                "Disconnect released its reservation too early");
                        expectPoolFull([&] { pool.acquire(u"native disconnect reservation"); });
                        observed = true;
                    });
                    if (path == 0) pool.release(connection);
                    if (path == 1) pool.close();
                    if (path == 2) replacement = pool.acquire(u"native disconnect reservation");
                    if (path == 3) pool.discard(connection);
                }
                require(observed && !connection->getDbcHandle(),
                        "Physical disconnect did not exercise retained capacity");
                if (!replacement) replacement = pool.acquire(u"native disconnect reservation");
                require(logins == 2 && pool.current_size() == 1 &&
                            pool.checked_out() == 1 && pool.in_flight() == 0,
                        "Disconnect did not free exactly one reservation");
                pool.discard(replacement);
                pool.close();
                require(pool.canEvict(), "Disconnect scenario leaked a reservation");
            });
        }
        run("manager discard retains the originating pool capacity until disconnect", [] {
            ScenarioDeadline deadline;
            auto& manager = ConnectionPoolManager::getInstance();
            const std::u16string key = u"native manager discard reservation";
            std::weak_ptr<ConnectionPool> origin;
            auto connection = manager.acquireConnection(key, py::dict(), key, py::none(), &origin);
            bool observed = false;
            {
                CallbackScope callback(duringDisconnect, [&] {
                    py::gil_scoped_acquire gil;
                    auto pool = origin.lock();
                    require(pool && pool->current_size() == 1 && pool->in_flight() == 1 &&
                                pool->checked_out() == 0,
                            "Manager discard released capacity before disconnect");
                    expectPoolFull([&] { manager.acquireConnection(key); });
                    observed = true;
                });
                manager.discardConnection(origin, connection);
            }
            require(observed && !connection->getDbcHandle(),
                    "Manager discard did not retire the connection");
            std::weak_ptr<ConnectionPool> replacementOrigin;
            auto replacement = manager.acquireConnection(key, py::dict(), key,
                                                         py::none(), &replacementOrigin);
            require(logins == 2, "Manager discard leaked capacity");
            manager.discardConnection(replacementOrigin, replacement);
            manager.closePools();
            require(origin.expired() && replacementOrigin.expired(),
                    "Manager discard fixture retained a live pool");
        });
        run("manager serializes same-key replacement until old physical teardown finishes", [] {
            ScenarioDeadline deadline;
            auto& manager = ConnectionPoolManager::getInstance();
            // A negative timeout makes real idle connections immediately evictable.
            manager.configure(1, -1);
            const std::u16string key = u"native manager same-key replacement";
            std::weak_ptr<ConnectionPool> oldOrigin, aOrigin, bOrigin;
            auto old = manager.acquireConnection(key, py::dict(), key, py::none(), &oldOrigin);
            const auto oldId = old->originPoolId();
            manager.returnConnection(key, oldOrigin, old);
            OdbcGate closing;
            std::atomic<int> disconnectEntries{0};
            CallbackScope callback(duringDisconnect, [&] {
                if (disconnectEntries.fetch_add(1) == 0) closing.block();
            });
            PoolWorker a([&] {
                return manager.acquireConnection(key, py::dict(), key, py::none(), &aOrigin);
            });
            closing.waitUntilEntered();
            std::promise<void> bStarted;
            auto started = bStarted.get_future();
            PoolWorker b([&] {
                bStarted.set_value();
                return manager.acquireConnection(key, py::dict(), key, py::none(), &bOrigin);
            });
            bool waitedForTeardown = false;
            {
                py::gil_scoped_release release;
                require(started.wait_for(std::chrono::seconds(5)) == std::future_status::ready,
                        "Competing same-key acquire did not start");
                // This is a bounded negative assertion, not a scheduling sleep:
                // B must be unable to return either a lease or a capacity error.
                waitedForTeardown =
                    b.result.wait_for(std::chrono::milliseconds(100)) == std::future_status::timeout;
            }
            closing.resume();
            std::shared_ptr<Connection> winner;
            std::weak_ptr<ConnectionPool> winnerOrigin;
            int successes = 0, capacityErrors = 0;
            for (auto* worker : {&a, &b}) {
                try {
                    auto connection = worker->finish();
                    ++successes;
                    winner = connection;
                    winnerOrigin = worker == &a ? aOrigin : bOrigin;
                } catch (const std::runtime_error& error) {
                    require(std::string(error.what()).find("pool size limit reached") !=
                                std::string::npos, "Unexpected same-key replacement failure");
                    ++capacityErrors;
                }
            }
            require(waitedForTeardown, "Same-key acquire escaped before old teardown finished");
            require(successes == 1 && capacityErrors == 1 && logins == 2,
                    "Concurrent callers opened competing replacement pools");
            require(!old->getDbcHandle() && oldOrigin.expired() &&
                        winner->originPoolId() != oldId,
                    "Replacement did not retire the old pool and physical connection");
            require(!aOrigin.owner_before(bOrigin) && !bOrigin.owner_before(aOrigin),
                    "Same-key callers selected different replacement pools");
            // Keep the new pool selected while checking reuse, even though its
            // immediately-expiring idle policy would otherwise permit eviction.
            auto retained = winnerOrigin.lock();
            const auto winnerId = winner->originPoolId();
            manager.returnConnection(key, winnerOrigin, winner);
            std::weak_ptr<ConnectionPool> afterOrigin;
            auto after = manager.acquireConnection(key, py::dict(), key, py::none(), &afterOrigin);
            require(after->originPoolId() == winnerId,
                    "A later acquire did not use the published replacement pool");
            manager.discardConnection(afterOrigin, after);
            retained.reset();
            manager.closePools();
            require(aOrigin.expired() && bOrigin.expired() && afterOrigin.expired(),
                    "Same-key replacement fixture retained a pool");
        });
        for (int path = 0; path < 6; ++path) {
            run("failed pool disconnect retains capacity until a successful retry", [path] {
                ConnectionPool pool(1, path == 5 ? -1 : 30);
                auto connection = pool.acquire(u"native pool test");
                const auto dbc = connection->getDbcHandle()->get();
                disconnectFailures = 2;
                if (path == 0) {
                    pool.release(connection);
                    pool.close();
                } else if (path == 1) {
                    pool.discard(connection);
                } else if (path == 2) {
                    pool.close();
                    pool.release(connection);
                } else {
                    pool.release(connection);
                    if (path == 3) {
                        failNext = "reset";
                        expectFailure([&] { pool.acquire(u"native pool test"); });
                    } else if (path == 4) {
                        bool closedDuringReset = false;
                        CallbackScope closing(duringReset, [&] {
                            closedDuringReset = true;
                            pool.close();
                        });
                        expectFailure([&] { pool.acquire(u"native pool test"); });
                        require(closedDuringReset && pool.generation() == 1,
                                "Checkout did not close the pool during reset");
                    } else {
                        expectFailure([&] { pool.acquire(u"native pool test"); });
                    }
                }
                require(disconnectFailures == 1, "First teardown failure was not exercised");
                require(connection->getDbcHandle() && handles.count(dbc) == 1,
                        "Failed teardown lost ownership of the DBC");
                require(pool.current_size() == 1 && pool.in_flight() == 1 &&
                            pool.checked_out() == 0 && !pool.canEvict(),
                        "Failed teardown released capacity or allowed pool eviction");
                expectFailure([&] { pool.acquire(u"native pool test"); });
                require(disconnectFailures == 0 && logins == 1,
                        "Repeated teardown failure opened a replacement");
                require(pool.current_size() == 1 && pool.in_flight() == 1,
                        "Repeated teardown failure changed accounting");
                auto replacement = pool.acquire(u"native pool test");
                require(!connection->getDbcHandle() && handles.count(dbc) == 0,
                        "Successful retry did not retire the old handle");
                require(logins == 2 && pool.current_size() == 1 &&
                            pool.checked_out() == 1 && pool.in_flight() == 0,
                        "Successful retry did not release exactly one reservation");
                const auto live = std::count_if(handles.begin(), handles.end(),
                    [](const auto& item) { return item.second->type == SQL_HANDLE_DBC; });
                require(live == 1, "Retry exceeded max_size");
                pool.discard(replacement);
                pool.close();
                require(pool.current_size() == 0 && pool.in_flight() == 0 && pool.canEvict(),
                        "Final cleanup did not restore empty-pool accounting");
            });
        }
        run("failed DBC release retains capacity and retries only the free", [] {
            ConnectionPool pool(1, 30);
            auto connection = pool.acquire(u"native pool test");
            const auto dbc = connection->getDbcHandle()->get();
            calls.clear();
            failNext = "free";
            pool.discard(connection);
            require(failNext.empty() && handles.count(dbc) == 1,
                    "Did not exercise the failed DBC free");
            require(pool.current_size() == 1 && pool.in_flight() == 1 &&
                        pool.checked_out() == 0 && !pool.canEvict(),
                    "Failed DBC free released the reservation");
            require(std::count(calls.begin(), calls.end(), "disconnect") == 1,
                    "Initial teardown did not disconnect once");

            failNext = "free";
            expectFailure([&] { pool.acquire(u"native pool test"); });
            require(failNext.empty() && logins == 1 && handles.count(dbc) == 1,
                    "Repeated free failure released the original handle or opened another");
            auto replacement = pool.acquire(u"native pool test");
            require(handles.count(dbc) == 0 && logins == 2,
                    "Successful retry did not free the old DBC and open one replacement");
            require(std::count(calls.begin(), calls.end(), "disconnect") == 1,
                    "Free retry tried to disconnect a disconnected connection");
            pool.discard(replacement);
            require(pool.canEvict(), "Final teardown retained an unnecessary reservation");
        });
        for (bool failBeforeLogin : {false, true}) {
            run("failed open retains its reservation when DBC free fails", [failBeforeLogin] {
                ConnectionPool pool(1, 30);
                py::object tokenFactory = py::none();
                if (failBeforeLogin) {
                    tokenFactory = py::cpp_function([] { throw std::runtime_error("token failure"); });
                } else {
                    failNext = "login";
                }
                {
                    CallbackScope failFree(duringFree, [] { failNext = "free"; });
                    if (failBeforeLogin) {
                        try {
                            pool.acquire(u"native pool test", py::dict(), tokenFactory);
                            throw std::runtime_error("Expected token failure");
                        } catch (const py::error_already_set& error) {
                            require(error.matches(PyExc_RuntimeError) &&
                                        std::string(error.what()).find("token failure") != std::string::npos,
                                    "Cleanup replaced the token factory error");
                        }
                    } else {
                        expectFailure([&] { pool.acquire(u"native pool test"); });
                    }
                    const int failedLogins = failBeforeLogin ? 0 : 1;
                    require(logins == failedLogins && failNext.empty(),
                            "Did not exercise open and free failure");
                    require(pool.current_size() == 1 && pool.in_flight() == 1 && !pool.canEvict(),
                            "Failed open lost its handle reservation");
                    expectFailure([&] { pool.acquire(u"native pool test"); });
                    require(logins == failedLogins,
                            "Opened a replacement before the failed handle was freed");
                }
                require(std::count(calls.begin(), calls.end(), "disconnect") == 0,
                        "Tried to disconnect a handle that did not connect");
                auto replacement = pool.acquire(u"native pool test");
                require(pool.current_size() == 1 && pool.in_flight() == 0 &&
                            pool.checked_out() == 1 && logins == (failBeforeLogin ? 1 : 2),
                        "Successful free did not allow one replacement");
                pool.discard(replacement);
                require(pool.canEvict(), "Final teardown left a reservation");
            });
        }
        for (bool retryViaClose : {false, true}) {
            run("retired connection retries a failed rollback before disconnect", [retryViaClose] {
                ConnectionPool pool(1, 30);
                auto connection = pool.acquire(u"native pool test");
                connection->setAutocommit(false);
                auto statement = connection->allocStatementHandle();
                startWork(statement);
                failNext = "rollback";
                pool.discard(connection);
                require(failNext.empty() && pool.current_size() == 1 && pool.in_flight() == 1,
                        "Failed rollback did not retain the live reservation");
                if (retryViaClose) {
                    pool.close();
                }
                auto replacement = pool.acquire(u"native pool test");
                require(!connection->getDbcHandle() && statement->isImplicitlyFreed(),
                        "Retried teardown did not clean the abandoned transaction and child");
                require(commits == 0 && pool.current_size() == 1 && pool.in_flight() == 0,
                        "Retry committed work or corrupted capacity");
                pool.discard(replacement);
                pool.close();
                require(pool.canEvict(), "Recovered pool retained capacity");
            });
        }
        for (bool otherKeyEviction : {false, true}) {
            run("manager retains failed retirement until teardown succeeds", [otherKeyEviction] {
                auto& manager = ConnectionPoolManager::getInstance();
                manager.configure(1, -1);
                const std::u16string key = u"native manager retirement";
                std::weak_ptr<ConnectionPool> origin;
                auto old = manager.acquireConnection(key, py::dict(), key, py::none(), &origin);
                manager.returnConnection(key, origin, old);
                disconnectFailures = 2;
                std::weak_ptr<ConnectionPool> otherOrigin;
                std::shared_ptr<Connection> other;
                if (otherKeyEviction) {
                    manager.configure(1, -1);  // Trigger the lazy sweep without a clock delay.
                    other = manager.acquireConnection(u"other native retirement", py::dict(),
                        u"other native retirement", py::none(), &otherOrigin);
                }
                bool blocked = false;
                std::weak_ptr<ConnectionPool> replacementOrigin;
                std::shared_ptr<Connection> replacement;
                try {
                    replacement = manager.acquireConnection(key, py::dict(), key,
                                                           py::none(), &replacementOrigin);
                } catch (const std::runtime_error& error) {
                    require(std::string(error.what()).find("pool size limit reached") !=
                                std::string::npos, "Unexpected retirement error");
                    blocked = true;
                }
                const bool retained = !origin.expired();
                const auto opensDuringFailure = logins;
                disconnectFailures = 0;
                if (blocked) {
                    replacement = manager.acquireConnection(key, py::dict(), key,
                                                           py::none(), &replacementOrigin);
                    require(!old->getDbcHandle(), "Retry did not tear down the original DBC");
                }
                manager.discardConnection(replacementOrigin, replacement);
                if (other) manager.discardConnection(otherOrigin, other);
                old->disconnectNoThrow();
                manager.closePools();
                require(blocked && retained && opensDuringFailure == (otherKeyEviction ? 2 : 1),
                        "Manager replaced a pool while failed teardown retained its live DBC");
            });
        }
        ConnectionPoolManager::getInstance().closePools();
        std::cout << passed << " native pool tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "FAIL after " << passed << " tests: " << error.what() << '\n';
        failNext.clear();
        ConnectionPoolManager::getInstance().closePools();
        return 1;
    }
}
