// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

// INFO|TODO - Note that is file is Windows specific right now. Making it arch
// agnostic will be
//             taken up in beta release
#include "ddbc_bindings.h"
#include "connection/connection.h"
#include "connection/connection_pool.h"
#include "logger_bridge.hpp"
#include "performance_counter.hpp"
#include "param_detect.hpp"
#include "param_buffer.hpp"
#include "py_ref.hpp"
#include "py_type_cache.hpp"
#include "fetch_temporal.hpp"
#include "row_factory.hpp"
#include "row_mapping.hpp"
#include "utf_utils.h"
#include "fetch_text.hpp"

#include <algorithm>  // std::min
#include <cctype>
#include <cstdint>
#include <cstring>  // For std::memcpy
#include <filesystem>
#include <iostream>
#include <memory>
#include <limits>
#include <mutex>
#include <stdexcept>
#include <utility>  // std::forward
#ifndef _WIN32
#include <sys/mman.h>
#endif
#include <datetime.h>  // CPython datetime API (PyDateTime_IMPORT, PyDateTime_GET_*, etc.)


//-------------------------------------------------------------------------------------------------
// Macro definitions
//-------------------------------------------------------------------------------------------------

#ifdef _WIN32
// Constrained DLL search flags (Windows 8+ / Win7 + KB2533623). Defined
// defensively in case the build's SDK headers gate them behind an older
// _WIN32_WINNT than this project targets.
//
// Note: LOAD_LIBRARY_SEARCH_DEFAULT_DIRS is deliberately NOT used. It also
// includes LOAD_LIBRARY_SEARCH_USER_DIRS -- directories any in-process module
// registered via AddDllDirectory/SetDllDirectory -- which is outside the
// trusted set we want. We combine APPLICATION_DIR + SYSTEM32 + DLL_LOAD_DIR
// explicitly instead.
#ifndef LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR
#define LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR 0x00000100
#endif
#ifndef LOAD_LIBRARY_SEARCH_APPLICATION_DIR
#define LOAD_LIBRARY_SEARCH_APPLICATION_DIR 0x00000200
#endif
#ifndef LOAD_LIBRARY_SEARCH_SYSTEM32
#define LOAD_LIBRARY_SEARCH_SYSTEM32 0x00000800
#endif
#endif  // _WIN32

#ifndef SQL_C_DATE
#define SQL_C_DATE (9)
#endif
#ifndef SQL_C_TIME
#define SQL_C_TIME (10)
#endif
#ifndef SQL_C_TIMESTAMP
#define SQL_C_TIMESTAMP (11)
#endif
// SQL Server-specific variant TIME type code
#define SQL_SS_VARIANT_TIME (16384)
// Space for driver name + up to 8000 characters output by PRINT statements
#define SQL_MAX_MESSAGE_LENGTH_SQLSERVER (10000)

#define STRINGIFY_FOR_CASE(x)                                                                      \
    case x:                                                                                        \
        return #x

// Architecture-specific defines
#ifndef ARCHITECTURE
#define ARCHITECTURE "win64"  // Default to win64 if not defined during compilation
#endif
#define DAE_CHUNK_SIZE 8192
#define SQL_MAX_LOB_SIZE 8000

// Returns the effective character decoding encoding for SQL_C_CHAR data.
// On Linux/macOS, the ODBC driver always returns UTF-8 for SQL_C_CHAR,
// having already converted from the server's encoding (e.g., CP1252).
// On Windows, the driver returns bytes in the server's native encoding.
inline std::string GetEffectiveCharDecoding(const std::string& userEncoding) {
#if defined(__APPLE__) || defined(__linux__)
    (void)userEncoding;
    return "utf-8";
#else
    return userEncoding;
#endif
}

// Windows-only fix for issue #531: when the user explicitly requests
// SQL_C_CHAR + utf-8 decoding (e.g. setdecoding(SQL_CHAR, "utf-8", SQL_CHAR)),
// the SQL Server ODBC driver on Windows returns VARCHAR data in the server's
// ANSI code page (e.g. CP1252) regardless of the column's actual collation.
// For UTF-8 collation columns or any non-ASCII data, this is lossy ('?'
// substitution) and unrecoverable on the Python side. Internally upgrading
// the fetch to SQL_C_WCHAR triggers the driver's lossless UTF-16 conversion,
// which produces a correct Python Unicode string regardless of column
// collation. On Linux/macOS the SQL_C_CHAR path already returns UTF-8 from
// the driver, so this upgrade is a no-op there.
inline int EffectiveCharCtypeForFetch(int charCtype, const std::string& charEncoding) {
#ifdef _WIN32
    if (charCtype == SQL_C_CHAR && charEncoding == "utf-8") {
        // Surface the override so users can correlate observed SQL_C_WCHAR
        // fetches with their explicit setdecoding(SQL_CHAR, "utf-8", SQL_CHAR)
        // call (issue#531). Logged at INFO so it appears in production traces
        // without flooding default DEBUG output.
        LOG_INFO("EffectiveCharCtypeForFetch: Upgrading SQL_C_CHAR + utf-8 to "
                 "SQL_C_WCHAR on Windows to avoid lossy ACP conversion ");
        return SQL_C_WCHAR;
    }
#else
    (void)charEncoding;
#endif
    return charCtype;
}


//-------------------------------------------------------------------------------------------------
//-------------------------------------------------------------------------------------------------
// Logging Infrastructure:
// - LOG() macro: All diagnostic/debug logging at DEBUG level (single level)
// - LOG_INFO/WARNING/ERROR: Higher-level messages for production
// Uses printf-style formatting: LOG("Value: %d", x) -- __FILE__/__LINE__
// embedded in macro
//-------------------------------------------------------------------------------------------------

//-------------------------------------------------------------------------------------------------
// Class definitions
//-------------------------------------------------------------------------------------------------

// Struct to hold parameter information for binding. Used by SQLBindParameter.

struct ArrowArray;
struct ArrowSchema;

template <typename T>
struct ArrowColumnDeleter {
    void operator()(T* value) const {
        if (value) {
            if (value->release) value->release(value);
            delete value;
        }
    }
};

struct ArrowArrayPrivateData {
    std::unique_ptr<uint8_t[]> valid;

    std::unique_ptr<uint8_t[]> uint8Val;
    std::unique_ptr<int16_t[]> int16Val;
    std::unique_ptr<int32_t[]> int32Val;
    std::unique_ptr<int64_t[]> int64Val;
    std::unique_ptr<double[]> float64Val;
    std::unique_ptr<float[]> float32Val;
    std::unique_ptr<uint8_t[]> bitVal;
    std::unique_ptr<uint64_t[]> varVal;
    std::unique_ptr<int32_t[]> dateVal;
    std::unique_ptr<int64_t[]> tsMicroVal;
    std::unique_ptr<int64_t[]> timeNanoVal;
    std::unique_ptr<Int128_t[]> decimalVal;

    std::vector<uint8_t> varData;

    // first buffer will be the valid bitmap
    // second buffer will be one of the value buffers above
    // third buffer will be the varData buffer for variable length types
    std::array<void*, 3> buffers;

    // Points to one of the typed *Val buffers above. Since the buffer pointers
    // don't change, this can be set once during batch initialization.
    void* ptrValueBuffer;
    std::unique_ptr<ArrowArray> child;
    std::array<ArrowArray*, 1> children{};
};

struct ArrowSchemaPrivateData {
    std::unique_ptr<char[]> name;
    std::unique_ptr<char[]> format;
    std::string metadata;
    std::unique_ptr<ArrowSchema> child;
    std::array<ArrowSchema*, 1> children{};
};

#ifndef ARROW_C_DATA_INTERFACE
#define ARROW_C_DATA_INTERFACE

#define ARROW_FLAG_DICTIONARY_ORDERED 1
#define ARROW_FLAG_NULLABLE 2
#define ARROW_FLAG_MAP_KEYS_SORTED 4

struct ArrowSchema {
    // Array type description
    const char* format;
    const char* name;
    const char* metadata;
    int64_t flags;
    int64_t n_children;
    struct ArrowSchema** children;
    struct ArrowSchema* dictionary;

    // Release callback
    void (*release)(struct ArrowSchema*);
    // Opaque producer-specific data
    // Only our child-arrays will set this, so we can give it the correct type
    ArrowSchemaPrivateData* private_data;
};

struct ArrowArray {
    // Array data description
    int64_t length;
    int64_t null_count;
    int64_t offset;
    int64_t n_buffers;
    int64_t n_children;
    const void** buffers;
    struct ArrowArray** children;
    struct ArrowArray* dictionary;

    // Release callback
    void (*release)(struct ArrowArray*);
    // Opaque producer-specific data
    // Only our child-arrays will set this, so we can give it the correct type
    ArrowArrayPrivateData* private_data;
};

#endif  // ARROW_C_DATA_INTERFACE

//-------------------------------------------------------------------------------------------------
// Function pointer initialization
//-------------------------------------------------------------------------------------------------

// Handle APIs
SQLAllocHandleFunc SQLAllocHandle_ptr = nullptr;
SQLSetEnvAttrFunc SQLSetEnvAttr_ptr = nullptr;
SQLSetConnectAttrFunc SQLSetConnectAttr_ptr = nullptr;
SQLSetStmtAttrFunc SQLSetStmtAttr_ptr = nullptr;
SQLGetConnectAttrFunc SQLGetConnectAttr_ptr = nullptr;

// Connection and Execution APIs
SQLDriverConnectFunc SQLDriverConnect_ptr = nullptr;
SQLExecDirectFunc SQLExecDirect_ptr = nullptr;
SQLPrepareFunc SQLPrepare_ptr = nullptr;
SQLBindParameterFunc SQLBindParameter_ptr = nullptr;
SQLExecuteFunc SQLExecute_ptr = nullptr;
SQLRowCountFunc SQLRowCount_ptr = nullptr;
SQLGetStmtAttrFunc SQLGetStmtAttr_ptr = nullptr;
SQLSetDescFieldFunc SQLSetDescField_ptr = nullptr;

// Data retrieval APIs
SQLFetchFunc SQLFetch_ptr = nullptr;
SQLFetchScrollFunc SQLFetchScroll_ptr = nullptr;
SQLGetDataFunc SQLGetData_ptr = nullptr;
SQLNumResultColsFunc SQLNumResultCols_ptr = nullptr;
SQLBindColFunc SQLBindCol_ptr = nullptr;
SQLDescribeColFunc SQLDescribeCol_ptr = nullptr;
SQLMoreResultsFunc SQLMoreResults_ptr = nullptr;
SQLColAttributeFunc SQLColAttribute_ptr = nullptr;
SQLGetTypeInfoFunc SQLGetTypeInfo_ptr = nullptr;
SQLProceduresFunc SQLProcedures_ptr = nullptr;
SQLForeignKeysFunc SQLForeignKeys_ptr = nullptr;
SQLPrimaryKeysFunc SQLPrimaryKeys_ptr = nullptr;
SQLSpecialColumnsFunc SQLSpecialColumns_ptr = nullptr;
SQLStatisticsFunc SQLStatistics_ptr = nullptr;
SQLColumnsFunc SQLColumns_ptr = nullptr;
SQLGetInfoFunc SQLGetInfo_ptr = nullptr;

// Transaction APIs
SQLEndTranFunc SQLEndTran_ptr = nullptr;

// Disconnect/free APIs
SQLFreeHandleFunc SQLFreeHandle_ptr = nullptr;
SQLDisconnectFunc SQLDisconnect_ptr = nullptr;
SQLFreeStmtFunc SQLFreeStmt_ptr = nullptr;
SQLCancelFunc SQLCancel_ptr = nullptr;

// Diagnostic APIs
SQLGetDiagRecFunc SQLGetDiagRec_ptr = nullptr;
SQLGetDiagFieldFunc SQLGetDiagField_ptr = nullptr;

// DAE APIs
SQLParamDataFunc SQLParamData_ptr = nullptr;
SQLPutDataFunc SQLPutData_ptr = nullptr;
SQLTablesFunc SQLTables_ptr = nullptr;

SQLDescribeParamFunc SQLDescribeParam_ptr = nullptr;

namespace {


const char* GetSqlCTypeAsString(const SQLSMALLINT cType) {
    switch (cType) {
        STRINGIFY_FOR_CASE(SQL_C_CHAR);
        STRINGIFY_FOR_CASE(SQL_C_WCHAR);
        STRINGIFY_FOR_CASE(SQL_C_SSHORT);
        STRINGIFY_FOR_CASE(SQL_C_USHORT);
        STRINGIFY_FOR_CASE(SQL_C_SHORT);
        STRINGIFY_FOR_CASE(SQL_C_SLONG);
        STRINGIFY_FOR_CASE(SQL_C_ULONG);
        STRINGIFY_FOR_CASE(SQL_C_LONG);
        STRINGIFY_FOR_CASE(SQL_C_STINYINT);
        STRINGIFY_FOR_CASE(SQL_C_UTINYINT);
        STRINGIFY_FOR_CASE(SQL_C_TINYINT);
        STRINGIFY_FOR_CASE(SQL_C_SBIGINT);
        STRINGIFY_FOR_CASE(SQL_C_UBIGINT);
        STRINGIFY_FOR_CASE(SQL_C_FLOAT);
        STRINGIFY_FOR_CASE(SQL_C_DOUBLE);
        STRINGIFY_FOR_CASE(SQL_C_BIT);
        STRINGIFY_FOR_CASE(SQL_C_BINARY);
        STRINGIFY_FOR_CASE(SQL_C_TYPE_DATE);
        STRINGIFY_FOR_CASE(SQL_C_TYPE_TIME);
        STRINGIFY_FOR_CASE(SQL_C_TYPE_TIMESTAMP);
        STRINGIFY_FOR_CASE(SQL_C_NUMERIC);
        STRINGIFY_FOR_CASE(SQL_C_GUID);
        STRINGIFY_FOR_CASE(SQL_C_DEFAULT);
        default:
            return "Unknown";
    }
}

std::string MakeParamMismatchErrorStr(const SQLSMALLINT cType, const int paramIndex) {
    std::string errorString = "Parameter's object type does not match "
                              "parameter's C type. paramIndex - " +
                              std::to_string(paramIndex) + ", C type - " +
                              GetSqlCTypeAsString(cType);
    return errorString;
}

template <typename ParamType>
ParamType* AllocateParamBufferArray(std::vector<std::shared_ptr<void>>& paramBuffers,
                                    size_t count) {
    if (count > std::numeric_limits<size_t>::max() / sizeof(ParamType)) {
        ThrowStdException("Parameter buffer size is too large");
    }
    std::shared_ptr<ParamType> buffer(new ParamType[count], std::default_delete<ParamType[]>());
    ParamType* raw = buffer.get();
    paramBuffers.push_back(buffer);
    return raw;
}

size_t CheckedAddSize(size_t left, size_t right, const char* errorMessage) {
    if (left > std::numeric_limits<size_t>::max() - right) {
        ThrowStdException(errorMessage);
    }
    return left + right;
}

size_t CheckedMultiplySize(size_t left, size_t right, const char* errorMessage) {
    if (left != 0 && right > std::numeric_limits<size_t>::max() / left) {
        ThrowStdException(errorMessage);
    }
    return left * right;
}

void ValidateDecimalDataLength(SQLLEN dataLength) {
    if (dataLength < 0) {
        ThrowStdException("Unexpected negative data length");
    }
    if (dataLength == 0 || static_cast<uint64_t>(dataLength) >= MAX_DIGITS_IN_NUMERIC) {
        ThrowStdException("Decimal data exceeds the allocated fetch buffer");
    }
}

size_t CheckedFetchColumnSize(SQLULEN columnSize) {
    const size_t result = static_cast<size_t>(columnSize);
    if (static_cast<SQLULEN>(result) != columnSize) {
        ThrowStdException("Column size is too large");
    }
    return result;
}

SQLLEN CheckedFetchBufferLength(size_t elementCount, size_t elementSize) {
    const size_t byteCount =
        CheckedMultiplySize(elementCount, elementSize, "Column fetch stride is too large");
    if (byteCount > static_cast<size_t>(std::numeric_limits<SQLLEN>::max())) {
        ThrowStdException("Column fetch stride is too large");
    }
    return static_cast<SQLLEN>(byteCount);
}

template <typename ElementType>
size_t CheckedArrowSourceOffset(const std::vector<ElementType>& buffer, size_t rowIndex,
                                size_t stride, size_t dataBytes) {
    const size_t offset =
        CheckedMultiplySize(rowIndex, stride, "Arrow source offset is too large");
    if (offset > buffer.size() || stride > buffer.size() - offset) {
        ThrowStdException("Driver data length exceeds the allocated fetch buffer");
    }
    const size_t availableBytes =
        CheckedMultiplySize(stride, sizeof(ElementType), "Arrow source size is too large");
    if (dataBytes > availableBytes) {
        ThrowStdException("Driver data length exceeds the allocated fetch buffer");
    }
    return offset;
}

template <typename ElementType>
void ValidateArrowTextPayloadLength(size_t stride, size_t dataBytes) {
    if (stride == 0) {
        ThrowStdException("Arrow text fetch buffer has no terminator storage");
    }
    const size_t payloadBytes = CheckedMultiplySize(
        stride - 1, sizeof(ElementType), "Arrow text source size is too large");
    if (dataBytes > payloadBytes) {
        ThrowStdException("Driver data length exceeds the Arrow text payload capacity");
    }
}

size_t FixedFetchValueSize(SQLSMALLINT dataType) {
    switch (dataType) {
        case SQL_INTEGER:
            return sizeof(SQLINTEGER);
        case SQL_SMALLINT:
            return sizeof(SQLSMALLINT);
        case SQL_TINYINT:
        case SQL_BIT:
            return sizeof(SQLCHAR);
        case SQL_REAL:
            return sizeof(SQLREAL);
        case SQL_FLOAT:
        case SQL_DOUBLE:
            return sizeof(SQLDOUBLE);
        case SQL_BIGINT:
            return sizeof(SQLBIGINT);
        case SQL_TIMESTAMP:
        case SQL_TYPE_TIMESTAMP:
        case SQL_DATETIME:
            return sizeof(SQL_TIMESTAMP_STRUCT);
        case SQL_TYPE_DATE:
            return sizeof(SQL_DATE_STRUCT);
        case SQL_TYPE_TIME:
        case SQL_SS_TIME2:
            return sizeof(SQL_SS_TIME2_STRUCT);
        case SQL_GUID:
            return sizeof(SQLGUID);
        case SQL_SS_TIMESTAMPOFFSET:
            return sizeof(DateTimeOffset);
        default:
            return 0;
    }
}

void ValidateFixedFetchDataLength(SQLSMALLINT dataType, uint64_t dataLength) {
    const size_t expectedSize = FixedFetchValueSize(dataType);
    if (expectedSize != 0 && dataLength != expectedSize) {
        ThrowStdException("Fixed-width data indicator does not match the bound buffer size");
    }
}

void ValidateDirectFetchDataLength(SQLRETURN ret, SQLSMALLINT dataType, SQLLEN indicator) {
    if (SQL_SUCCEEDED(ret) && indicator != SQL_NULL_DATA) {
        if (indicator < 0) {
            ThrowStdException("Unexpected negative data length");
        }
        ValidateFixedFetchDataLength(dataType, static_cast<uint64_t>(indicator));
    }
}

constexpr int MAX_NATIVE_ROW_COUNT = 1000000;
constexpr size_t MAX_NATIVE_FETCH_BYTES = 256ULL * 1024 * 1024;
constexpr size_t MAX_NATIVE_PARAMETER_BYTES = 256ULL * 1024 * 1024;

class NativeFetchLimit : public std::runtime_error {
  public:
    NativeFetchLimit()
        : std::runtime_error("Native fetch buffers exceed the 256 MiB allocation limit") {}
};

void ValidateNativeRowCount(int value, const char* name, bool allowZero) {
    const int minimum = allowZero ? 0 : 1;
    if (value < minimum || value > MAX_NATIVE_ROW_COUNT) {
        ThrowStdException(std::string(name) + " must be between " + std::to_string(minimum) +
                          " and " + std::to_string(MAX_NATIVE_ROW_COUNT));
    }
}

int ValidateNativeRowCountArgument(py::handle value, const char* name, bool allowZero) {
    if (PyBool_Check(value.ptr())) {
        ThrowStdException(std::string(name) + " must be an integer, not bool");
    }
    const int converted = value.cast<int>();
    ValidateNativeRowCount(converted, name, allowZero);
    return converted;
}

void ReserveNativeParameterBytes(size_t& reservedBytes, size_t count, size_t elementSize) {
    const size_t allocationBytes =
        CheckedMultiplySize(count, elementSize, "Parameter buffer size is too large");
    reservedBytes =
        CheckedAddSize(reservedBytes, allocationBytes, "Parameter buffer size is too large");
    if (reservedBytes > MAX_NATIVE_PARAMETER_BYTES) {
        ThrowStdException("Parameter buffers exceed the 256 MiB allocation limit");
    }
}

size_t ParameterArrayElementSize(const ParamInfo& info) {
    const SQLULEN bufferSize = std::max(info.columnSize, info.arrayBufferSize);
    switch (info.paramCType) {
        case SQL_C_SS_VECTOR:
            return info.columnSize;
        case SQL_C_LONG:
            return sizeof(int);
        case SQL_C_DOUBLE:
            return sizeof(double);
        case SQL_C_WCHAR:
            return CheckedMultiplySize(
                CheckedAddSize(bufferSize, 1, "Wide-character parameter size is too large"),
                sizeof(SQLWCHAR), "Wide-character parameter size is too large");
        case SQL_C_TINYINT:
        case SQL_C_UTINYINT:
            return sizeof(unsigned char);
        case SQL_C_SHORT:
            return sizeof(short);
        case SQL_C_CHAR:
        case SQL_C_BINARY:
            return CheckedAddSize(bufferSize, 1, "Character parameter size is too large");
        case SQL_C_BIT:
            return sizeof(char);
        case SQL_C_STINYINT:
        case SQL_C_USHORT:
            return sizeof(unsigned short);
        case SQL_C_SBIGINT:
        case SQL_C_SLONG:
        case SQL_C_UBIGINT:
        case SQL_C_ULONG:
            return sizeof(int64_t);
        case SQL_C_FLOAT:
            return sizeof(float);
        case SQL_C_TYPE_DATE:
            return sizeof(SQL_DATE_STRUCT);
        case SQL_C_TYPE_TIME:
            return sizeof(SQL_TIME_STRUCT);
        case SQL_C_TYPE_TIMESTAMP:
            return sizeof(SQL_TIMESTAMP_STRUCT);
        case SQL_C_SS_TIMESTAMPOFFSET:
            return sizeof(DateTimeOffset);
        case SQL_C_NUMERIC:
            return sizeof(SQL_NUMERIC_STRUCT);
        case SQL_C_GUID:
            return sizeof(SQLGUID);
        case SQL_C_DEFAULT:
            return sizeof(char);
        default:
            ThrowStdException("Unsupported C type for parameter array allocation");
    }
    return 0;
}

template <typename ElementType>
std::unique_ptr<ElementType[]> AllocateUniqueArray(size_t count, const char* errorMessage) {
    if (count > std::numeric_limits<size_t>::max() / sizeof(ElementType)) {
        ThrowStdException(errorMessage);
    }
    return std::make_unique<ElementType[]>(count);
}

void ReserveNativeFetchBytes(size_t& reservedBytes, size_t count, size_t elementSize) {
    const size_t allocationBytes =
        CheckedMultiplySize(count, elementSize, "Native fetch buffer size is too large");
    const size_t totalBytes =
        CheckedAddSize(reservedBytes, allocationBytes, "Native fetch buffer size is too large");
    if (totalBytes > MAX_NATIVE_FETCH_BYTES) {
        throw NativeFetchLimit();
    }
    reservedBytes = totalBytes;
}

template <typename ElementType>
void ResizeNativeFetchBuffer(std::vector<ElementType>& buffer, size_t count,
                             size_t& reservedBytes) {
    if (buffer.size() >= count) {
        return;
    }

    const size_t oldBytes = CheckedMultiplySize(
        buffer.size(), sizeof(ElementType), "Native fetch buffer size is too large");
    size_t newReservedBytes = reservedBytes;
    ReserveNativeFetchBytes(newReservedBytes, count, sizeof(ElementType));
    {
        std::vector<ElementType> resizedBuffer(count);
        std::copy(buffer.begin(), buffer.end(), resizedBuffer.begin());
        buffer.swap(resizedBuffer);
    }
    reservedBytes = newReservedBytes - oldBytes;
}

template <typename ElementType>
void EnsureNativeFetchBufferSize(std::vector<ElementType>& buffer, size_t requiredSize,
                                 size_t& reservedBytes) {
    if (buffer.size() >= requiredSize) {
        return;
    }
    size_t newSize = std::max<size_t>(buffer.size(), 1);
    while (newSize < requiredSize) {
        newSize = CheckedMultiplySize(newSize, 2, "Native fetch buffer size is too large");
    }
    const size_t available = (MAX_NATIVE_FETCH_BYTES - reservedBytes) / sizeof(ElementType);
    newSize = std::min(newSize, available);
    if (newSize < requiredSize) {
        throw NativeFetchLimit();
    }
    ResizeNativeFetchBuffer(buffer, newSize, reservedBytes);
}

size_t ExtendNativeFetchBuffer(std::vector<char>& buffer, size_t currentSize, size_t appendSize,
                               size_t& reservedBytes) {
    const size_t requiredSize =
        CheckedAddSize(currentSize, appendSize, "Native fetch buffer size is too large");
    EnsureNativeFetchBufferSize(buffer, requiredSize, reservedBytes);
    return requiredSize;
}

py::tuple TestLobBufferGrowth(py::handle chunkCountArg, py::handle chunkSizeArg) {
    const size_t chunkCount = static_cast<size_t>(
        ValidateNativeRowCountArgument(chunkCountArg, "LOB growth chunk count", false));
    if (!PyLong_Check(chunkSizeArg.ptr()) || PyBool_Check(chunkSizeArg.ptr())) {
        ThrowStdException("LOB growth chunk size must be a positive integer");
    }
    const size_t chunkSize = chunkSizeArg.cast<size_t>();
    if (chunkSize == 0 || chunkSize > MAX_NATIVE_FETCH_BYTES) {
        ThrowStdException("LOB growth chunk size must be between 1 and 256 MiB");
    }
    std::vector<char> buffer;
    size_t dataSize = 0;
    size_t reservedBytes = 0;
    size_t growthCount = 0;
    for (size_t chunk = 0; chunk < chunkCount; ++chunk) {
        const size_t previousAllocation = buffer.size();
        dataSize = ExtendNativeFetchBuffer(buffer, dataSize, chunkSize, reservedBytes);
        if (buffer.size() != previousAllocation) {
            ++growthCount;
        }
    }
    return py::make_tuple(growthCount, dataSize, buffer.size(), reservedBytes);
}

template <typename ElementType>
std::unique_ptr<ElementType[]> AllocateArrowArray(size_t count, size_t& reservedBytes,
                                                  const char* errorMessage) {
    ReserveNativeFetchBytes(reservedBytes, count, sizeof(ElementType));
    return AllocateUniqueArray<ElementType>(count, errorMessage);
}

std::string DescribeChar(unsigned char ch) {
    if (ch >= 32 && ch <= 126) {
        return std::string("'") + static_cast<char>(ch) + "'";
    } else {
        char buffer[16];
        snprintf(buffer, sizeof(buffer), "U+%04X", ch);
        return std::string(buffer);
    }
}




template<typename PutDataFn>
// The callable hides whether the caller wraps SQLPutData with GIL management; chunk sizing stays shared.
static SQLRETURN stream_dae_chunks(const void* data, size_t total_bytes, PutDataFn put_data_fn) {
    if (total_bytes == 0) return put_data_fn(const_cast<void*>(data), 0);
    const char* bytes = static_cast<const char*>(data);
    for (size_t offset = 0; offset < total_bytes; offset += DAE_CHUNK_SIZE) {
        size_t len = std::min(static_cast<size_t>(DAE_CHUNK_SIZE), total_bytes - offset);
        SQLRETURN rc = put_data_fn(
            static_cast<SQLPOINTER>(const_cast<char*>(bytes + offset)), static_cast<SQLLEN>(len));
        if (!SQL_SUCCEEDED(rc)) return rc;
    }
    return SQL_SUCCESS;
}

template <typename PutDataFn>
static SQLRETURN stream_unicode_dae_chunks(PyObject* value, const std::string& encoding,
                                           PutDataFn put_data_fn) {
    py::object encoderFactory =
        py::module_::import("codecs").attr("getincrementalencoder")(encoding);
    py::object encoder = encoderFactory("strict");
    const Py_ssize_t length = PyUnicode_GET_LENGTH(value);
    constexpr Py_ssize_t chunkSize = 4096;
    for (Py_ssize_t offset = 0; offset < length; offset += chunkSize) {
        const Py_ssize_t end = std::min(offset + chunkSize, length);
        py::object chunk = steal(PyUnicode_Substring(value, offset, end));
        if (!chunk) throw py::error_already_set();
        py::object encoded = encoder.attr("encode")(chunk, end == length);
        char* data = nullptr;
        Py_ssize_t size = 0;
        if (PyBytes_AsStringAndSize(encoded.ptr(), &data, &size) != 0) {
            throw py::error_already_set();
        }
        if (size > 0) {
            SQLRETURN rc = put_data_fn(data, static_cast<SQLLEN>(size));
            if (!SQL_SUCCEEDED(rc)) return rc;
        }
    }
    if (length == 0) {
        py::object encoded = encoder.attr("encode")(py::str(), true);
        char* data = nullptr;
        Py_ssize_t size = 0;
        if (PyBytes_AsStringAndSize(encoded.ptr(), &data, &size) != 0) {
            throw py::error_already_set();
        }
        return put_data_fn(data, static_cast<SQLLEN>(size));
    }
    return SQL_SUCCESS;
}

static py::object EncodeUnicodeValue(PyObject* value, const std::string& encoding) {
    PyObject* encoded = PyUnicode_AsEncodedString(value, encoding.c_str(), "strict");
    if (!encoded) throw py::error_already_set();
    return steal(encoded);
}

template <typename PutDataFn>
static SQLRETURN StreamDAEParameter(const ParamInfo& info,
                                    const std::string& charEncoding, PutDataFn putImmutableData) {
    PyObject* value = info.dataPtr.ptr();
    if (!value || value == Py_None) {
        return putImmutableData(nullptr, 0);
    }

    if (PyUnicode_Check(value)) {
        if (info.paramCType == SQL_C_WCHAR) {
            return stream_unicode_dae_chunks(value, "utf-16-le", putImmutableData);
        }
        if (info.paramCType == SQL_C_CHAR) {
            return stream_unicode_dae_chunks(value, charEncoding, putImmutableData);
        }
        ThrowStdException("DAE only supports text C types for str values");
    }
    if (PyBytes_Check(value)) {
        return stream_dae_chunks(PyBytes_AS_STRING(value),
                                 static_cast<size_t>(PyBytes_GET_SIZE(value)),
                                 putImmutableData);
    }
    if (PyByteArray_Check(value)) {
        const size_t totalBytes = static_cast<size_t>(PyByteArray_GET_SIZE(value));
        if (totalBytes == 0) return putImmutableData(PyByteArray_AS_STRING(value), 0);
        std::vector<char> chunk(std::min(static_cast<size_t>(DAE_CHUNK_SIZE), totalBytes));
        for (size_t offset = 0; offset < totalBytes; offset += chunk.size()) {
            const size_t currentSize = static_cast<size_t>(PyByteArray_GET_SIZE(value));
            const size_t length = std::min(chunk.size(), totalBytes - offset);
            if (currentSize < offset + length) {
                ThrowStdException("bytearray changed size during DAE streaming");
            }
            std::copy_n(PyByteArray_AS_STRING(value) + offset, length, chunk.data());
            SQLRETURN rc = putImmutableData(chunk.data(), static_cast<SQLLEN>(length));
            if (!SQL_SUCCEEDED(rc)) return rc;
        }
        return SQL_SUCCESS;
    }
    ThrowStdException("DAE only supports str, bytes, or bytearray values");
    return SQL_ERROR;
}

// Clears every parameter binding on the statement (SQL_RESET_PARAMS) and the
// handle's record of them. The ODBC statement remains prepared, so callers
// keep their SQLPrepare state; after rebinding, drivers may transparently
// replace the server-side prepared handle during SQLExecute.
static SQLRETURN ResetParamBindings(SqlHandle& handle, SQLHANDLE hStmt) {
    handle.boundParamSignature.clear();
    handle.boundParamAddresses.clear();
    handle.boundParamEncoding.clear();
    SQLRETURN rc = SQLFreeStmt_ptr(hStmt, SQL_RESET_PARAMS);
    if (SQL_SUCCEEDED(rc)) {
        handle.paramsBound = false;
        handle.boundParamBuffers.clear();
        handle.arrayBindingRetention.reset();
    }
    return rc;
}

// Sets the forward-only / read-only cursor the driver relies on. These are
// statement attributes that persist for the handle's lifetime, and the DM
// rejects them (HY011) once the statement is prepared, so set them once.
static void ApplyForwardOnlyCursorAttrs(SqlHandle& handle, SQLHANDLE hStmt) {
    if (handle.cursorAttrsApplied || !SQLSetStmtAttr_ptr)
        return;
    SQLRETURN typeRc =
        SQLSetStmtAttr_ptr(hStmt, SQL_ATTR_CURSOR_TYPE, (SQLPOINTER)SQL_CURSOR_FORWARD_ONLY, 0);
    SQLRETURN concurrencyRc =
        SQLSetStmtAttr_ptr(hStmt, SQL_ATTR_CONCURRENCY, (SQLPOINTER)SQL_CONCUR_READ_ONLY, 0);
    handle.cursorAttrsApplied = SQL_SUCCEEDED(typeRc) && SQL_SUCCEEDED(concurrencyRc);
}

// GH-610: Resolve SQL type for a NULL parameter using per-handle cache.
// On cache miss, calls SQLDescribeParam and stores the result.
static DescribedParamInfo ResolveNullParamType(SqlHandle& handle, SQLHANDLE hStmt, int paramIndex) {
    // Check per-handle cache. ODBC mandates one handle per thread, so no
    // mutex is needed. Violating this contract causes undefined behavior.
    auto it = handle.describeCache.find(paramIndex);
    if (it != handle.describeCache.end()) {
        LOG("ResolveNullParamType: Cache HIT for hStmt=%p param[%d] "
            "-> sqlType=%d",
            (void*)hStmt, paramIndex, it->second.sqlType);
        return it->second;
    }

    // Cache miss — call SQLDescribeParam
    SQLSMALLINT type, digits, nullable;
    SQLULEN size;
    LOG("ResolveNullParamType: Cache MISS for hStmt=%p param[%d], calling "
        "SQLDescribeParam", (void*)hStmt, paramIndex);
    // SQLDescribeParam may issue a server round-trip
    // (sp_describe_undeclared_parameters). Release the GIL around it so
    // in-process Python TCP forwarders can run (issue #565 family).
    RETCODE rc;
    rc = CancellableCall(hStmt, [&] {
        return SQLDescribeParam_ptr(
            hStmt, static_cast<SQLUSMALLINT>(paramIndex + 1),
            &type, &size, &digits, &nullable);
    });

    DescribedParamInfo info;
    if (SQL_SUCCEEDED(rc)) {
        info = {type, size, digits};
        LOG("ResolveNullParamType: SQLDescribeParam succeeded for param[%d] "
            "-> sqlType=%d, columnSize=%lu, decimalDigits=%d",
            paramIndex, type, (unsigned long)size, digits);
    } else {
        // SQLDescribeParam failed — typically happens with temp tables (#table),
        // table variables, or complex CTEs where the driver cannot determine
        // parameter metadata.  Fall back to SQL_VARCHAR which works for most
        // column types but will fail for BINARY/VARBINARY columns due to SQL
        // Server's implicit conversion rules.
        //
        // Workaround: cursor.setinputsizes() to explicitly specify types.
        //   from mssql_python.constants import ConstantsDDBC
        //   cursor.setinputsizes([(ConstantsDDBC.SQL_INTEGER.value, 10, 0),
        //                         (ConstantsDDBC.SQL_VARBINARY.value, 0, 0)])
        //   cursor.execute("INSERT INTO #t (id, data) VALUES (?, ?)", [1, None])
        info = {SQL_VARCHAR, 1, 0};
        LOG_WARNING("ResolveNullParamType: SQLDescribeParam failed for "
                    "param[%d] (rc=%d), falling back to SQL_VARCHAR",
                    paramIndex, rc);
    }

    // Cache both successful and fallback results. For fallbacks, this avoids
    // repeated SQLDescribeParam network calls on statement reuse. Note: on the
    // same_sql path clearDescribeCache() is NOT called, so a transient describe
    // failure is pinned as SQL_VARCHAR for the life of the prepared statement.
    // This is intentional — retrying a failing describe on every execute would
    // add latency with no benefit (temp-table metadata won't become resolvable
    // mid-connection). The cache IS cleared on SQLPrepare (usePrepare path).
    handle.describeCache[paramIndex] = info;

    return info;
}

// GH-627: Resolve unknown NULL SQL types before any SQLBindParameter calls.
// Some drivers remap parameter ordinals during describe when parameters have
// already been bound, so interleaving describe+bind can fail for binary NULLs.
// When `params` is provided (execute path), an additional py::none check is
// performed; for executemany (array path), SQL_C_DEFAULT already guarantees
// all values in that column are NULL, so no Python-level check is needed.
static SQLRETURN PreResolveUnknownNullTypes(SqlHandle& handle, SQLHANDLE hStmt,
                                            std::vector<ParamInfo>& paramInfos,
                                            const py::list* params = nullptr) {
    if (paramInfos.empty())
        return SQL_SUCCESS;

    for (size_t paramIndex = 0; paramIndex < paramInfos.size(); ++paramIndex) {
        ParamInfo& paramInfo = paramInfos[paramIndex];
        if (paramInfo.paramCType != SQL_C_DEFAULT || paramInfo.paramSQLType != SQL_UNKNOWN_TYPE) {
            continue;
        }
        // For execute(), verify the actual value is None (mixed columns possible).
        if (params && paramIndex < params->size() &&
            !py::isinstance<py::none>((*params)[paramIndex])) {
            continue;
        }

        // A cache miss describes the parameter, which must see unbound records.
        // execute() may have left its previous bindings on the statement.
        if (handle.paramsBound &&
            handle.describeCache.find(static_cast<int>(paramIndex)) == handle.describeCache.end()) {
            SQLRETURN resetRc = ResetParamBindings(handle, hStmt);
            if (!SQL_SUCCEEDED(resetRc)) {
                LOG("PreResolveUnknownNullTypes: SQL_RESET_PARAMS failed, rc=%d", resetRc);
                return resetRc;
            }
        }

        auto resolved = ResolveNullParamType(handle, hStmt, static_cast<int>(paramIndex));
        paramInfo.paramSQLType = resolved.sqlType;
        paramInfo.columnSize = resolved.columnSize;
        paramInfo.decimalDigits = resolved.decimalDigits;
        if (resolved.sqlType == SQL_SS_VECTOR) {
            if (resolved.columnSize < sizeof(SQL_SS_VECTOR_STRUCT) ||
                (resolved.columnSize - sizeof(SQL_SS_VECTOR_STRUCT)) % sizeof(float) != 0)
                throw py::value_error("ODBC returned invalid vector parameter metadata");
            size_t dimensions =
                (resolved.columnSize - sizeof(SQL_SS_VECTOR_STRUCT)) / sizeof(float);
            paramInfo.vectorBinding =
                std::make_shared<VectorBinding>(dimensions, resolved.decimalDigits);
            paramInfo.paramCType = SQL_C_SS_VECTOR;
        }
    }
    return SQL_SUCCESS;
}

static void CheckJsonBindError(SQLHANDLE hStmt, SQLRETURN rc) {
    const ErrorInfo error = SQLReadError(SQL_HANDLE_STMT, hStmt, rc);
    if (error.sqlState == "HY004") {
        py::object exceptionType =
            py::module_::import("mssql_python.exceptions").attr("NotSupportedError");
        py::object exception = exceptionType(
            "The selected ODBC driver does not support native JSON binding; "
            "use a qualified JSON-capable driver",
            error.ddbcErrorMsg, py::arg("sqlstate") = error.sqlState,
            py::arg("native_error") = error.nativeError);
        PyErr_SetObject(exceptionType.ptr(), exception.ptr());
        throw py::error_already_set();
    }
}

[[noreturn]] static void ThrowParameterError(const SqlHandlePtr& statementHandle, SQLRETURN rc,
                                        const std::string& operation) {
    ErrorInfo error = SQLCheckError_Wrap(SQL_HANDLE_STMT, statementHandle, rc);
    py::object raiseException =
        py::module_::import("mssql_python.exceptions").attr("raise_exception");
    raiseException(error.sqlState, operation + ": " + error.ddbcErrorMsg,
                   "native_error"_a = error.nativeError);
    throw std::runtime_error(operation);
}

static SQLRETURN PreResolveUdtTypes(SqlHandle& handle, SQLHANDLE hStmt,
                                    std::vector<ParamInfo>& paramInfos) {
    bool hasUdt = false;
    for (const auto& info : paramInfos) {
        if (info.paramSQLType == SQL_SS_UDT) {
            hasUdt = true;
            break;
        }
    }
    if (!hasUdt) return SQL_SUCCESS;

    // UDT identity lives in the IPD, not in the scalar describe cache. Describe
    // unbound records on each execution, including reused statements and DAE rows.
    SQLRETURN rc = ResetParamBindings(handle, hStmt);
    if (!SQL_SUCCEEDED(rc)) {
        LOG("PreResolveUdtTypes: SQL_RESET_PARAMS failed, rc=%d", rc);
        return rc;
    }
    for (size_t i = 0; i < paramInfos.size(); ++i) {
        if (paramInfos[i].paramSQLType != SQL_SS_UDT) continue;
        SQLSMALLINT type, digits, nullable;
        SQLULEN size;
        rc = CancellableCall(hStmt, [&] {
            return SQLDescribeParam_ptr(hStmt, static_cast<SQLUSMALLINT>(i + 1),
                                      &type, &size, &digits, &nullable);
        });
        if (!SQL_SUCCEEDED(rc)) {
            LOG("PreResolveUdtTypes: SQLDescribeParam failed for param[%zu], rc=%d", i, rc);
            return rc;
        }
        // ODBC requires SQL_SS_LENGTH_UNLIMITED (0), not a byte count above
        // 8000, for large UDTs. Type detection has already selected streaming.
        if (paramInfos[i].columnSize > MAX_INLINE_BINARY) {
            paramInfos[i].columnSize = 0;
        }
    }
    return SQL_SUCCESS;
}

template <typename Buffers>
static void PrepareParamBuffer(const py::handle& param, ParamInfo& paramInfo,
                               Buffers& paramBuffers,
                               const std::string& charEncoding, int paramIndex,
                               void*& dataPtr, SQLLEN& bufferLength, SQLLEN*& strLenOrIndPtr,
                               bool tableCell = false) {
        // TODO: Add more data types like money, guid, interval, TVPs etc.
        switch (paramInfo.paramCType) {
            case SQL_C_SS_VECTOR: {
                if (!paramInfo.vectorBinding) {
                    if (param.is_none())
                        throw std::logic_error("Internal error: missing binding for a typed NULL vector parameter");
                    paramInfo.vectorBinding = std::make_shared<VectorBinding>(param);
                }
                auto binding = paramInfo.vectorBinding;
                paramBuffers.push_back(binding);
                dataPtr = &binding->value;
                bufferLength = static_cast<SQLLEN>(VectorBufferSize(binding->elements.size()));
                strLenOrIndPtr = &binding->indicator;
                break;
            }
            case SQL_C_CHAR: {
                if (!py::isinstance<py::str>(param) && !py::isinstance<py::bytearray>(param) &&
                    !py::isinstance<py::bytes>(param)) {
                    ThrowStdException(MakeParamMismatchErrorStr(paramInfo.paramCType, paramIndex));
                }
                if (paramInfo.isDAE) {
                    LOG("BindParameters: param[%d] SQL_C_CHAR - Using DAE "
                        "(Data-At-Execution) for large string streaming",
                        paramIndex);
                    dataPtr =
                        const_cast<void*>(reinterpret_cast<const void*>(&paramInfo));
                    strLenOrIndPtr = AllocateParamBuffer<SQLLEN>(paramBuffers);
                    *strLenOrIndPtr = SQL_LEN_DATA_AT_EXEC(0);
                    bufferLength = 0;
                } else {
                    // Use Python's codec system to encode the string with specified encoding
                    std::string encodedStr;

                    if (py::isinstance<py::str>(param)) {
                        // Encode Unicode string using the specified encoding
                        try {
                            py::object encoded =
                                EncodeUnicodeValue(param.ptr(), charEncoding);
                            encodedStr = encoded.cast<std::string>();
                            LOG("BindParameters: param[%d] SQL_C_CHAR - Encoded with '%s', "
                                "size=%zu bytes",
                                paramIndex, charEncoding.c_str(), encodedStr.size());
                        } catch (const py::error_already_set& e) {
                            LOG_ERROR("BindParameters: param[%d] SQL_C_CHAR - Failed to encode "
                                      "with '%s': %s",
                                      paramIndex, charEncoding.c_str(), e.what());
                            throw std::runtime_error(std::string("Failed to encode parameter ") +
                                                     std::to_string(paramIndex) +
                                                     " with encoding '" + charEncoding +
                                                     "': " + e.what());
                        }
                    } else {
                        // bytes/bytearray - use as-is (already encoded)
                        if (py::isinstance<py::bytes>(param)) {
                            encodedStr = param.cast<std::string>();
                        } else {
                            // bytearray
                            encodedStr = std::string(
                                reinterpret_cast<const char*>(PyByteArray_AsString(param.ptr())),
                                PyByteArray_Size(param.ptr()));
                        }
                        LOG("BindParameters: param[%d] SQL_C_CHAR - Using raw bytes, size=%zu",
                            paramIndex, encodedStr.size());
                    }

                    std::string* strParam =
                        AllocateParamBuffer<std::string>(paramBuffers, encodedStr);
                    dataPtr = const_cast<void*>(static_cast<const void*>(strParam->data()));
                    bufferLength = strParam->size();
                    strLenOrIndPtr = AllocateParamBuffer<SQLLEN>(paramBuffers);
                    // Use explicit byte length instead of SQL_NTS so embedded NUL chars
                    // aren't treated as string terminators (e.g., "hello\x00world").
                    *strLenOrIndPtr = static_cast<SQLLEN>(strParam->size());
                }
                break;
            }
            case SQL_C_BINARY: {
                if (!py::isinstance<py::bytearray>(param) && !py::isinstance<py::bytes>(param)) {
                    ThrowStdException(MakeParamMismatchErrorStr(paramInfo.paramCType, paramIndex));
                }
                if (paramInfo.isDAE) {
                    // Deferred execution for VARBINARY(MAX)
                    LOG("BindParameters: param[%d] SQL_C_BINARY - Using DAE "
                        "for VARBINARY(MAX) streaming",
                        paramIndex);
                    dataPtr =
                        const_cast<void*>(reinterpret_cast<const void*>(&paramInfo));
                    strLenOrIndPtr = AllocateParamBuffer<SQLLEN>(paramBuffers);
                    *strLenOrIndPtr = SQL_LEN_DATA_AT_EXEC(0);
                    bufferLength = 0;
                } else {
                    // small binary
                    std::string binData;
                    if (py::isinstance<py::bytes>(param)) {
                        binData = param.cast<std::string>();
                    } else {
                        // bytearray
                        binData = std::string(
                            reinterpret_cast<const char*>(PyByteArray_AsString(param.ptr())),
                            PyByteArray_Size(param.ptr()));
                    }
                    std::string* binBuffer =
                        AllocateParamBuffer<std::string>(paramBuffers, binData);
                    dataPtr = const_cast<void*>(static_cast<const void*>(binBuffer->data()));
                    bufferLength = static_cast<SQLLEN>(binBuffer->size());
                    strLenOrIndPtr = AllocateParamBuffer<SQLLEN>(paramBuffers);
                    *strLenOrIndPtr = bufferLength;
                }
                break;
            }
            case SQL_C_WCHAR: {
                if (paramInfo.jsonOutputBinding) {
                    auto binding = paramInfo.jsonOutputBinding;
                    paramBuffers.push_back(binding);
                    dataPtr = binding->text.data();
                    bufferLength = CheckedFetchBufferLength(binding->text.size(), sizeof(SQLWCHAR));
                    strLenOrIndPtr = &binding->indicator;
                    break;
                }
                if (param.is_none() && paramInfo.paramSQLType == SQL_SS_JSON) {
                    dataPtr = nullptr;
                    strLenOrIndPtr = AllocateParamBuffer<SQLLEN>(paramBuffers);
                    *strLenOrIndPtr = SQL_NULL_DATA;
                    bufferLength = 0;
                    break;
                }
                if (!py::isinstance<py::str>(param)) {
                    ThrowStdException(MakeParamMismatchErrorStr(paramInfo.paramCType, paramIndex));
                }
                if (paramInfo.isDAE) {
                    // deferred execution
                    LOG("BindParameters: param[%d] SQL_C_WCHAR - Using DAE for "
                        "NVARCHAR(MAX) streaming",
                        paramIndex);
                    dataPtr =
                        const_cast<void*>(reinterpret_cast<const void*>(&paramInfo));
                    strLenOrIndPtr = AllocateParamBuffer<SQLLEN>(paramBuffers);
                    *strLenOrIndPtr = SQL_LEN_DATA_AT_EXEC(0);
                    bufferLength = 0;
                } else {
                    // Normal small-string case
                    std::u16string* sqlwcharBuffer = AllocateParamBuffer<std::u16string>(
                        paramBuffers, param.cast<std::u16string>());
                    LOG("BindParameters: param[%d] SQL_C_WCHAR - String "
                        "length=%zu characters, buffer=%zu bytes",
                        paramIndex, sqlwcharBuffer->size(),
                        sqlwcharBuffer->size() * sizeof(SQLWCHAR));
                    dataPtr = sqlwcharBuffer->data();
                    bufferLength = sqlwcharBuffer->size() * sizeof(SQLWCHAR);
                    strLenOrIndPtr = AllocateParamBuffer<SQLLEN>(paramBuffers);
                    // Use explicit byte length instead of SQL_NTS so embedded NUL chars
                    // aren't treated as string terminators.
                    *strLenOrIndPtr = static_cast<SQLLEN>(sqlwcharBuffer->size() * sizeof(SQLWCHAR));
                }
                break;
            }
            case SQL_C_BIT: {
                if (!py::isinstance<py::bool_>(param)) {
                    ThrowStdException(MakeParamMismatchErrorStr(paramInfo.paramCType, paramIndex));
                }
                dataPtr =
                    static_cast<void*>(AllocateParamBuffer<bool>(paramBuffers, param.cast<bool>()));
                break;
            }
            case SQL_C_DEFAULT: {
                if (!py::isinstance<py::none>(param)) {
                    ThrowStdException(MakeParamMismatchErrorStr(paramInfo.paramCType, paramIndex));
                }
                dataPtr = nullptr;  // GH-627: type resolved by PreResolveUnknownNullTypes.
                strLenOrIndPtr = AllocateParamBuffer<SQLLEN>(paramBuffers);
                *strLenOrIndPtr = SQL_NULL_DATA;
                bufferLength = 0;
                break;
            }
            case SQL_C_STINYINT:
            case SQL_C_TINYINT:
            case SQL_C_SSHORT:
            case SQL_C_SHORT: {
                if (!py::isinstance<py::int_>(param)) {
                    ThrowStdException(MakeParamMismatchErrorStr(paramInfo.paramCType, paramIndex));
                }
                int value = param.cast<int>();
                // Range validation for signed 16-bit integer
                if (value < std::numeric_limits<short>::min() ||
                    value > std::numeric_limits<short>::max()) {
                    ThrowStdException("Signed short integer parameter out of "
                                      "range at paramIndex " +
                                      std::to_string(paramIndex));
                }
                dataPtr =
                    static_cast<void*>(AllocateParamBuffer<int>(paramBuffers, param.cast<int>()));
                break;
            }
            case SQL_C_UTINYINT:
            case SQL_C_USHORT: {
                if (!py::isinstance<py::int_>(param)) {
                    ThrowStdException(MakeParamMismatchErrorStr(paramInfo.paramCType, paramIndex));
                }
                unsigned int value = param.cast<unsigned int>();
                if (value > std::numeric_limits<unsigned short>::max()) {
                    ThrowStdException("Unsigned short integer parameter out of "
                                      "range at paramIndex " +
                                      std::to_string(paramIndex));
                }
                dataPtr = static_cast<void*>(
                    AllocateParamBuffer<unsigned int>(paramBuffers, param.cast<unsigned int>()));
                break;
            }
            case SQL_C_SBIGINT:
            case SQL_C_SLONG:
            case SQL_C_LONG: {
                if (!py::isinstance<py::int_>(param)) {
                    ThrowStdException(MakeParamMismatchErrorStr(paramInfo.paramCType, paramIndex));
                }
                // Both detection paths (DetectParamTypes / _map_sql_type) reject out-of-int64
                // ints before binding, so those callers only reach here with bindable values.
                // A setinputsizes() override that forces SQL_C_SBIGINT on an out-of-range int
                // skips detection; that value fails the cast below, same as before this change.
                dataPtr = static_cast<void*>(
                    AllocateParamBuffer<int64_t>(paramBuffers, param.cast<int64_t>()));
                break;
            }
            case SQL_C_UBIGINT:
            case SQL_C_ULONG: {
                if (!py::isinstance<py::int_>(param)) {
                    ThrowStdException(MakeParamMismatchErrorStr(paramInfo.paramCType, paramIndex));
                }
                dataPtr = static_cast<void*>(
                    AllocateParamBuffer<uint64_t>(paramBuffers, param.cast<uint64_t>()));
                break;
            }
            case SQL_C_FLOAT: {
                if (!py::isinstance<py::float_>(param)) {
                    ThrowStdException(MakeParamMismatchErrorStr(paramInfo.paramCType, paramIndex));
                }
                dataPtr = static_cast<void*>(
                    AllocateParamBuffer<float>(paramBuffers, param.cast<float>()));
                break;
            }
            case SQL_C_DOUBLE: {
                if (!py::isinstance<py::float_>(param)) {
                    ThrowStdException(MakeParamMismatchErrorStr(paramInfo.paramCType, paramIndex));
                }
                dataPtr = static_cast<void*>(
                    AllocateParamBuffer<double>(paramBuffers, param.cast<double>()));
                break;
            }
            case SQL_C_TYPE_DATE: {
                py::object dateType = PyTypeCache::get_date_class_obj();
                if (!py::isinstance(param, dateType)) {
                    ThrowStdException(MakeParamMismatchErrorStr(paramInfo.paramCType, paramIndex));
                }
                int year = param.attr("year").cast<int>();
                const int minimumYear = tableCell ? 1 : 1753;
                if (year < minimumYear || year > 9999) {
                    ThrowStdException("Date out of range for SQL Server "
                                      "(" + std::to_string(minimumYear) + "-9999) at paramIndex " +
                                      std::to_string(paramIndex));
                }
                // TODO: can be moved to python by registering SQL_DATE_STRUCT
                // in pybind
                SQL_DATE_STRUCT* sqlDatePtr = AllocateParamBuffer<SQL_DATE_STRUCT>(paramBuffers);
                sqlDatePtr->year = static_cast<SQLSMALLINT>(param.attr("year").cast<int>());
                sqlDatePtr->month = static_cast<SQLUSMALLINT>(param.attr("month").cast<int>());
                sqlDatePtr->day = static_cast<SQLUSMALLINT>(param.attr("day").cast<int>());
                dataPtr = static_cast<void*>(sqlDatePtr);
                break;
            }
            case SQL_C_TYPE_TIME: {
                py::object timeType = PyTypeCache::get_time_class_obj();
                if (!py::isinstance(param, timeType)) {
                    ThrowStdException(MakeParamMismatchErrorStr(paramInfo.paramCType, paramIndex));
                }
                // TODO: can be moved to python by registering SQL_TIME_STRUCT
                // in pybind
                SQL_TIME_STRUCT* sqlTimePtr = AllocateParamBuffer<SQL_TIME_STRUCT>(paramBuffers);
                sqlTimePtr->hour = static_cast<SQLUSMALLINT>(param.attr("hour").cast<int>());
                sqlTimePtr->minute = static_cast<SQLUSMALLINT>(param.attr("minute").cast<int>());
                sqlTimePtr->second = static_cast<SQLUSMALLINT>(param.attr("second").cast<int>());
                dataPtr = static_cast<void*>(sqlTimePtr);
                break;
            }
            case SQL_C_SS_TIMESTAMPOFFSET: {
                py::object datetimeType = PyTypeCache::get_datetime_class_obj();
                if (!py::isinstance(param, datetimeType)) {
                    ThrowStdException(MakeParamMismatchErrorStr(paramInfo.paramCType, paramIndex));
                }
                // Checking if the object has a timezone
                py::object tzinfo = param.attr("tzinfo");
                if (tzinfo.is_none()) {
                    ThrowStdException("Datetime object must have tzinfo for "
                                      "SQL_C_SS_TIMESTAMPOFFSET at paramIndex " +
                                      std::to_string(paramIndex));
                }

                DateTimeOffset* dtoPtr = AllocateParamBuffer<DateTimeOffset>(paramBuffers);

                dtoPtr->year = static_cast<SQLSMALLINT>(param.attr("year").cast<int>());
                dtoPtr->month = static_cast<SQLUSMALLINT>(param.attr("month").cast<int>());
                dtoPtr->day = static_cast<SQLUSMALLINT>(param.attr("day").cast<int>());
                dtoPtr->hour = static_cast<SQLUSMALLINT>(param.attr("hour").cast<int>());
                dtoPtr->minute = static_cast<SQLUSMALLINT>(param.attr("minute").cast<int>());
                dtoPtr->second = static_cast<SQLUSMALLINT>(param.attr("second").cast<int>());
                // SQL server supports in ns, but python datetime supports in µs
                dtoPtr->fraction =
                    static_cast<SQLUINTEGER>(param.attr("microsecond").cast<int>() * 1000);

                py::object utcoffset = tzinfo.attr("utcoffset")(param);
                if (utcoffset.is_none()) {
                    ThrowStdException("Datetime object's tzinfo.utcoffset() "
                                      "returned None at paramIndex " +
                                      std::to_string(paramIndex));
                }

                int total_seconds =
                    static_cast<int>(utcoffset.attr("total_seconds")().cast<double>());
                const int MAX_OFFSET = 14 * 3600;
                const int MIN_OFFSET = -14 * 3600;

                if (total_seconds > MAX_OFFSET || total_seconds < MIN_OFFSET) {
                    ThrowStdException("Datetimeoffset tz offset out of SQL Server range "
                                      "(-14h to +14h) at paramIndex " +
                                      std::to_string(paramIndex));
                }
                std::div_t div_result = std::div(total_seconds, 3600);
                dtoPtr->timezone_hour = static_cast<SQLSMALLINT>(div_result.quot);
                dtoPtr->timezone_minute = static_cast<SQLSMALLINT>(div(div_result.rem, 60).quot);

                dataPtr = static_cast<void*>(dtoPtr);
                bufferLength = sizeof(DateTimeOffset);
                strLenOrIndPtr = AllocateParamBuffer<SQLLEN>(paramBuffers);
                *strLenOrIndPtr = bufferLength;
                break;
            }
            case SQL_C_TYPE_TIMESTAMP: {
                py::object datetimeType = PyTypeCache::get_datetime_class_obj();
                if (!py::isinstance(param, datetimeType)) {
                    ThrowStdException(MakeParamMismatchErrorStr(paramInfo.paramCType, paramIndex));
                }
                SQL_TIMESTAMP_STRUCT* sqlTimestampPtr =
                    AllocateParamBuffer<SQL_TIMESTAMP_STRUCT>(paramBuffers);
                sqlTimestampPtr->year = static_cast<SQLSMALLINT>(param.attr("year").cast<int>());
                sqlTimestampPtr->month = static_cast<SQLUSMALLINT>(param.attr("month").cast<int>());
                sqlTimestampPtr->day = static_cast<SQLUSMALLINT>(param.attr("day").cast<int>());
                sqlTimestampPtr->hour = static_cast<SQLUSMALLINT>(param.attr("hour").cast<int>());
                sqlTimestampPtr->minute =
                    static_cast<SQLUSMALLINT>(param.attr("minute").cast<int>());
                sqlTimestampPtr->second =
                    static_cast<SQLUSMALLINT>(param.attr("second").cast<int>());
                // SQL server supports in ns, but python datetime supports in µs
                sqlTimestampPtr->fraction = static_cast<SQLUINTEGER>(
                    param.attr("microsecond").cast<int>() * 1000);  // Convert µs to ns
                dataPtr = static_cast<void*>(sqlTimestampPtr);
                break;
            }
            case SQL_C_NUMERIC: {
                if (!py::isinstance<NumericData>(param)) {
                    ThrowStdException(MakeParamMismatchErrorStr(paramInfo.paramCType, paramIndex));
                }
                NumericData decimalParam = param.cast<NumericData>();
                LOG("BindParameters: param[%d] SQL_C_NUMERIC - precision=%d, "
                    "scale=%d, sign=%d, value_bytes=%zu",
                    paramIndex, decimalParam.precision, decimalParam.scale, decimalParam.sign,
                    decimalParam.val.size());
                SQL_NUMERIC_STRUCT* decimalPtr =
                    AllocateParamBuffer<SQL_NUMERIC_STRUCT>(paramBuffers);
                decimalPtr->precision = decimalParam.precision;
                decimalPtr->scale = decimalParam.scale;
                decimalPtr->sign = decimalParam.sign;
                // Convert the integer decimalParam.val to char array
                std::memset(static_cast<void*>(decimalPtr->val), 0, sizeof(decimalPtr->val));
                size_t copyLen = std::min(decimalParam.val.size(), sizeof(decimalPtr->val));
                if (copyLen > 0) {
                    std::memcpy(decimalPtr->val, decimalParam.val.data(), copyLen);
                }
                dataPtr = static_cast<void*>(decimalPtr);
                break;
            }
            case SQL_C_GUID: {
                if (!py::isinstance<py::bytes>(param)) {
                    ThrowStdException(MakeParamMismatchErrorStr(paramInfo.paramCType, paramIndex));
                }
                py::bytes uuid_bytes = param.cast<py::bytes>();
                const unsigned char* uuid_data =
                    reinterpret_cast<const unsigned char*>(PyBytes_AS_STRING(uuid_bytes.ptr()));
                if (PyBytes_GET_SIZE(uuid_bytes.ptr()) != 16) {
                    LOG("BindParameters: param[%d] SQL_C_GUID - Invalid UUID "
                        "length: expected 16 bytes, got %ld bytes",
                        paramIndex, PyBytes_GET_SIZE(uuid_bytes.ptr()));
                    ThrowStdException("UUID binary data must be exactly 16 bytes long.");
                }
                SQLGUID* guid_data_ptr = AllocateParamBuffer<SQLGUID>(paramBuffers);
                guid_data_ptr->Data1 = (static_cast<uint32_t>(uuid_data[3]) << 24) |
                                       (static_cast<uint32_t>(uuid_data[2]) << 16) |
                                       (static_cast<uint32_t>(uuid_data[1]) << 8) |
                                       (static_cast<uint32_t>(uuid_data[0]));
                guid_data_ptr->Data2 = (static_cast<uint16_t>(uuid_data[5]) << 8) |
                                       (static_cast<uint16_t>(uuid_data[4]));
                guid_data_ptr->Data3 = (static_cast<uint16_t>(uuid_data[7]) << 8) |
                                       (static_cast<uint16_t>(uuid_data[6]));
                std::memcpy(guid_data_ptr->Data4, &uuid_data[8], 8);
                dataPtr = static_cast<void*>(guid_data_ptr);
                bufferLength = sizeof(SQLGUID);
                strLenOrIndPtr = AllocateParamBuffer<SQLLEN>(paramBuffers);
                *strLenOrIndPtr = sizeof(SQLGUID);
                break;
            }
            default: {
                std::ostringstream errorString;
                errorString << "Unsupported parameter type - " << paramInfo.paramCType
                            << " for parameter - " << paramIndex;
                ThrowStdException(errorString.str());
            }
        }
}

}  // namespace

#include "tvp.hpp"

namespace {

static bool CanReuseParamBuffers(const std::vector<ParamInfo>& infos) {
    if (infos.empty() || infos.size() > 2100)
        return false;
    for (const auto& info : infos) {
        if (info.isDAE || info.isTVP || info.inputOutputType != SQL_PARAM_INPUT ||
            info.vectorBinding || info.jsonOutputBinding || info.paramSQLType == SQL_SS_UDT ||
            info.paramSQLType == SQL_SS_JSON)
            return false;
        switch (info.paramCType) {
            case SQL_C_CHAR:
            case SQL_C_WCHAR:
            case SQL_C_BINARY:
                if (info.columnSize > MAX_INLINE_BINARY)
                    return false;
                break;
            case SQL_C_BIT:
            case SQL_C_STINYINT:
            case SQL_C_TINYINT:
            case SQL_C_SSHORT:
            case SQL_C_SHORT:
            case SQL_C_UTINYINT:
            case SQL_C_USHORT:
            case SQL_C_SBIGINT:
            case SQL_C_SLONG:
            case SQL_C_LONG:
            case SQL_C_UBIGINT:
            case SQL_C_ULONG:
            case SQL_C_FLOAT:
            case SQL_C_DOUBLE:
                break;
            case SQL_C_DEFAULT:
                // Ordinary NULLs allocate only an SQLLEN indicator; native JSON
                // and vector NULLs are excluded before this layout is reused.
                break;
            default:
                return false;
        }
    }
    return true;
}

// Given a list of parameters and their ParamInfo, calls SQLBindParameter on
// each of them with appropriate arguments
SQLRETURN BindParameters(const SqlHandlePtr& statementHandle, SQLHANDLE hStmt, const py::list& params,
                         std::vector<ParamInfo>& paramInfos,
                         std::vector<std::shared_ptr<void>>& paramBuffers,
                         const std::string& charEncoding = "utf-8",
                         bool reuseMatchingBindings = false) {
    PERF_TIMER("BindParameters");
    SqlHandle& handle = *statementHandle;
    LOG("BindParameters: Starting parameter binding for statement handle %p "
        "with %zu parameters",
        (void*)hStmt, params.size());

    if (params.size() != paramInfos.size()) {
        ThrowStdException("Parameter count does not match parameter metadata count");
    }

    SQLRETURN describeRc = PreResolveUdtTypes(handle, hStmt, paramInfos);
    if (!SQL_SUCCEEDED(describeRc)) return describeRc;
    // GH-627: resolve unknown NULL param SQL types before binding any param.
    describeRc = PreResolveUnknownNullTypes(handle, hStmt, paramInfos, &params);
    if (!SQL_SUCCEEDED(describeRc)) return describeRc;

    std::vector<ParamBindSignature> signature;
    if (reuseMatchingBindings) {
        signature.reserve(paramInfos.size());
        for (const ParamInfo& info : paramInfos) {
            signature.push_back({info.inputOutputType, info.paramCType, info.paramSQLType,
                                 info.columnSize, info.decimalDigits, info.isDAE});
        }
    }
    const bool hasTvp = std::any_of(paramInfos.begin(), paramInfos.end(),
                                   [](const ParamInfo& info) { return info.isTVP; });
    if (handle.paramsBound &&
        (hasTvp || (reuseMatchingBindings &&
                    (signature.empty() || signature != handle.boundParamSignature)))) {
        SQLRETURN resetRc = ResetParamBindings(handle, hStmt);
        if (!SQL_SUCCEEDED(resetRc)) return resetRc;
    }
    bool retainAddresses = reuseMatchingBindings && CanReuseParamBuffers(paramInfos);
    const bool reuseBuffers =
        retainAddresses && signature == handle.boundParamSignature &&
        handle.boundParamEncoding == charEncoding &&
        handle.boundParamAddresses.size() == paramInfos.size();
    auto previousAddresses = std::move(handle.boundParamAddresses);
    handle.boundParamEncoding.clear();
    handle.boundParamSignature.clear();
    handle.paramsBound = true;
    ExecuteParamBuffers buffers{paramBuffers, reuseBuffers ? &handle.boundParamBuffers : nullptr};
    std::vector<ParamBindAddress> addresses;
    if (retainAddresses)
        addresses.reserve(paramInfos.size());

    for (int paramIndex = 0; paramIndex < params.size(); paramIndex++) {
        const auto& param = params[paramIndex];
        ParamInfo& paramInfo = paramInfos[paramIndex];
        if (paramInfo.isDAE) {
            paramInfo.dataPtr = py::reinterpret_borrow<py::object>(param);
        }
        LOG("BindParameters: Processing param[%d] - C_Type=%d, SQL_Type=%d, "
            "ColumnSize=%lu, DecimalDigits=%d, InputOutputType=%d",
            paramIndex, paramInfo.paramCType, paramInfo.paramSQLType,
            (unsigned long)paramInfo.columnSize, paramInfo.decimalDigits,
            paramInfo.inputOutputType);
        void* dataPtr = nullptr;
        SQLLEN bufferLength = 0;
        SQLLEN* strLenOrIndPtr = nullptr;

        if (paramInfo.isTVP) {
            RETCODE rc = BindTableValuedParameter(statementHandle, paramIndex, param, paramInfo);
            if (!SQL_SUCCEEDED(rc)) {
                return rc;
            }
            continue;
        }

        if (reuseBuffers) {
            PrepareParamBuffer(param, paramInfo, buffers, charEncoding, paramIndex,
                               dataPtr, bufferLength, strLenOrIndPtr);
        } else {
            PrepareParamBuffer(param, paramInfo, paramBuffers, charEncoding, paramIndex,
                               dataPtr, bufferLength, strLenOrIndPtr);
        }
        if (bufferLength > MAX_INLINE_BINARY)
            retainAddresses = false;
        if (retainAddresses)
            addresses.push_back({dataPtr, bufferLength, strLenOrIndPtr});
        if (reuseBuffers) {
            const auto& previous = previousAddresses[paramIndex];
            if (previous.data == dataPtr && previous.length == bufferLength &&
                previous.indicator == strLenOrIndPtr)
                continue;
        }
        assert(SQLBindParameter_ptr && SQLGetStmtAttr_ptr && SQLSetDescField_ptr);
        RETCODE rc;
        {
            PERF_TIMER("BindParameters::SQLBindParameter_call");
            rc = SQLBindParameter_ptr(
                hStmt, static_cast<SQLUSMALLINT>(paramIndex + 1), /* 1-based indexing */
                static_cast<SQLUSMALLINT>(paramInfo.inputOutputType),
                static_cast<SQLSMALLINT>(paramInfo.paramCType),
                static_cast<SQLSMALLINT>(paramInfo.paramSQLType), paramInfo.columnSize,
                paramInfo.decimalDigits, dataPtr, bufferLength, strLenOrIndPtr);
        }
        if (!SQL_SUCCEEDED(rc)) {
            LOG("BindParameters: SQLBindParameter failed for param[%d] - "
                "SQLRETURN=%d, C_Type=%d, SQL_Type=%d",
                paramIndex, rc, paramInfo.paramCType, paramInfo.paramSQLType);
            if (paramInfo.paramSQLType == SQL_SS_JSON) CheckJsonBindError(hStmt, rc);
            return rc;
        }
        // Special handling for Numeric type -
        // https://learn.microsoft.com/en-us/sql/odbc/reference/appendixes/retrieve-numeric-data-sql-numeric-struct-kb222831?view=sql-server-ver16#sql_c_numeric-overview
        if (paramInfo.paramCType == SQL_C_NUMERIC) {
            // The APD record number is the 1-based parameter position, matching the
            // SQLBindParameter call above. It was previously hardcoded to 1, so a
            // SQL_C_NUMERIC parameter in any position other than the first had its
            // precision/scale/data pointer written onto record 1 instead of its own.
            // The driver then read the numeric struct with the wrong descriptor and
            // raised "Numeric value out of range" (GH-740).
            const SQLSMALLINT descRecNum = static_cast<SQLSMALLINT>(paramIndex + 1);
            SQLHDESC hDesc = nullptr;
            rc = SQLGetStmtAttr_ptr(hStmt, SQL_ATTR_APP_PARAM_DESC, &hDesc, 0, NULL);
            if (!SQL_SUCCEEDED(rc)) {
                LOG("BindParameters: SQLGetStmtAttr(SQL_ATTR_APP_PARAM_DESC) "
                    "failed for param[%d] - SQLRETURN=%d",
                    paramIndex, rc);
                return rc;
            }
            rc = SQLSetDescField_ptr(hDesc, descRecNum, SQL_DESC_TYPE,
                                     (SQLPOINTER)SQL_C_NUMERIC, 0);
            if (!SQL_SUCCEEDED(rc)) {
                LOG("BindParameters: SQLSetDescField(SQL_DESC_TYPE) failed for "
                    "param[%d] - SQLRETURN=%d",
                    paramIndex, rc);
                return rc;
            }
            SQL_NUMERIC_STRUCT* numericPtr = reinterpret_cast<SQL_NUMERIC_STRUCT*>(dataPtr);
            rc = SQLSetDescField_ptr(
                hDesc, descRecNum, SQL_DESC_PRECISION,
                reinterpret_cast<SQLPOINTER>(static_cast<uintptr_t>(numericPtr->precision)), 0);
            if (!SQL_SUCCEEDED(rc)) {
                LOG("BindParameters: SQLSetDescField(SQL_DESC_PRECISION) "
                    "failed for param[%d] - SQLRETURN=%d",
                    paramIndex, rc);
                return rc;
            }

            rc = SQLSetDescField_ptr(
                hDesc, descRecNum, SQL_DESC_SCALE,
                reinterpret_cast<SQLPOINTER>(static_cast<intptr_t>(numericPtr->scale)), 0);
            if (!SQL_SUCCEEDED(rc)) {
                LOG("BindParameters: SQLSetDescField(SQL_DESC_SCALE) failed "
                    "for param[%d] - SQLRETURN=%d",
                    paramIndex, rc);
                return rc;
            }

            rc = SQLSetDescField_ptr(hDesc, descRecNum, SQL_DESC_DATA_PTR,
                                     reinterpret_cast<SQLPOINTER>(numericPtr), 0);
            if (!SQL_SUCCEEDED(rc)) {
                LOG("BindParameters: SQLSetDescField(SQL_DESC_DATA_PTR) failed "
                    "for param[%d] - SQLRETURN=%d",
                    paramIndex, rc);
                return rc;
            }
        }
    }
    LOG("BindParameters: Completed parameter binding for statement handle %p - "
        "%zu parameters bound successfully",
        (void*)hStmt, params.size());
    if (reuseMatchingBindings) {
        handle.boundParamSignature = std::move(signature);
    }
    if (retainAddresses) {
        handle.boundParamAddresses = std::move(addresses);
        handle.boundParamEncoding = charEncoding;
    }
    return SQL_SUCCESS;
}

// This is temporary hack to avoid crash when SQLDescribeCol returns 0 as
// columnSize for NVARCHAR(MAX) & similar types. Variable length data needs more
// nuanced handling.
// TODO: Fix this in beta
// This function sets the buffer allocated to fetch NVARCHAR(MAX) & similar
// types to 4096 chars. So we'll retrieve data upto 4096. Anything greater then
// that will throw error
void HandleZeroColumnSizeAtFetch(SQLULEN& columnSize) {
    if (columnSize == 0) {
        columnSize = 4096;
    }
}

}  // namespace

// Helper function to check if Python is shutting down or finalizing
// This centralizes the shutdown detection logic to avoid code duplication
//
// IMPORTANT: must not blindly acquire the GIL. The previous implementation
// used py::gil_scoped_acquire + sys._is_finalizing(), which calls
// PyGILState_Ensure() under the hood. When invoked from a thread CPython
// doesn't already know about (e.g. a foreign/background thread dropping the
// last shared_ptr<SqlHandle> reference) while the interpreter is finalizing,
// PyGILState_Ensure() can fail to register thread-local state and crash with
// "Fatal Python error: gilstate_tss_set: failed to set current tstate (TSS)"
// - i.e. the very safety check meant to prevent a shutdown-time crash can
// itself cause one.
static bool is_python_finalizing() {
    if (Py_IsInitialized() == 0) {
        return true;  // Python is already shut down
    }
#if PY_VERSION_HEX >= 0x030D0000
    // Py_IsFinalizing() is a public, thread-safe, GIL-free CPython API
    // (stable since Python 3.13) built exactly for this purpose.
    return Py_IsFinalizing() != 0;
#else
    // Older Python versions don't expose the public Py_IsFinalizing(), but the
    // exported CPython 3.7+ call it wraps, _Py_IsFinalizing(), is equally
    // GIL-free and thread-safe (pybind11 itself uses it for this purpose). Use
    // it so the check is accurate: a foreign/GIL-free thread dropping the last
    // handle reference during NORMAL operation reports "not finalizing" and the
    // handle is actually freed, instead of a PyGILState_Check() proxy that would
    // treat every GIL-free caller as shutdown and silently leak the handle.
    return _Py_IsFinalizing() != 0;
#endif
}

// TODO: Add more nuanced exception classes
void ThrowStdException(const std::string& message) {
    throw std::runtime_error(message);
}
std::string GetLastErrorMessage();

// Resolve the base directory that contains the ODBC driver `libs/` tree.
//
// Post-split, the driver binaries ship in the standalone `mssql_python_odbc`
// package (a pure-data sibling with no native extension). We import it and use
// its directory as the base that `GetDriverPathCpp` (and the Windows
// `mssql-auth.dll` lookup) append `libs` to.
//
// Post-split the standalone package is REQUIRED: if it is missing or does not
// ship this platform's driver binaries we raise a clear, actionable error
// instead of silently falling back to bundled libs (there are none). Importing
// `mssql_python_odbc` here is Alpine/musl-safe precisely because it is a
// separate pure package: it cannot trigger the partially-initialized-module
// circular import that motivated resolving these paths in C++ in the first place.
//
// (`GetDriverPathCpp` is defined further below; forward-declared here so we can
// verify the external package actually ships this platform's driver binary.)
std::string GetDriverPathCpp(const std::string& moduleDir);
std::string GetDriverPathForProviderCpp(const std::string& moduleDir,
                                        const std::string& providerId);

// -----------------------------------------------------------------------------
// ODBC provider selection
//
// Two providers are supported: the classic Microsoft ODBC Driver 18
// ("msodbcsql18", shipped by mssql_python_odbc) and the Rust driver
// ("mssql-odbc", shipped inside mssql_py_core / the mssql-python-rs wheel).
// Python is the sole
// resolver (env var -> module property -> default) and pushes the chosen id
// here via _set_odbc_provider() before the driver loads. The native side does
// not read the environment itself; if the push has not happened yet, it falls
// back to the hardcoded classic default.
// -----------------------------------------------------------------------------

namespace {
constexpr const char* kProviderMsodbcsql18 = "msodbcsql18";
constexpr const char* kProviderMssqlOdbc = "mssql-odbc";

std::mutex g_providerMutex;
std::string g_selectedProvider;  // pushed from Python before load; "" = unset
bool g_providerSelectionLocked = false;

std::string NormalizeProviderId(const std::string& id) {
    // Mirror Python's ProviderManager._normalize(): trim surrounding whitespace
    // and lowercase, leaving interior characters intact so both sides agree.
    size_t start = 0;
    size_t end = id.size();
    while (start < end && std::isspace(static_cast<unsigned char>(id[start]))) {
        ++start;
    }
    while (end > start && std::isspace(static_cast<unsigned char>(id[end - 1]))) {
        --end;
    }
    std::string out = id.substr(start, end - start);
    for (char& c : out) {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    return out;
}
}  // namespace

void SetSelectedProvider(const std::string& id) {
    const std::string normalized = NormalizeProviderId(id);
    if (normalized != kProviderMsodbcsql18 && normalized != kProviderMssqlOdbc) {
        // ProviderManager (Python) already rejects an unknown id before this is
        // ever called; this is defence-in-depth against a caller that bypasses
        // it and talks to this native entry point directly.
        ThrowStdException("Unknown ODBC provider '" + id +
                          "'. Valid providers are: " + kProviderMsodbcsql18 + ", " +
                          kProviderMssqlOdbc + ".");
    }
    std::lock_guard<std::mutex> lock(g_providerMutex);
    if (g_providerSelectionLocked) {
        // Every connection re-pushes ProviderManager's already-frozen choice,
        // so the same id remains a silent no-op. A direct native connection can
        // bypass the Python push; in that case an empty selection means the
        // classic default was locked when loading started.
        const std::string& lockedProvider =
            g_selectedProvider.empty() ? kProviderMsodbcsql18 : g_selectedProvider;
        if (normalized != lockedProvider) {
            ThrowStdException("Cannot change the ODBC provider after driver loading has "
                              "started in this process.");
        }
        return;
    }
    g_selectedProvider = normalized;
}

// Effective provider id: the value pushed from Python, else the classic default.
// Python is the authoritative resolver (env var -> module property -> default)
// and pushes the result via _set_odbc_provider() before the driver loads.
std::string GetSelectedProviderId() {
    std::lock_guard<std::mutex> lock(g_providerMutex);
    if (g_selectedProvider == kProviderMssqlOdbc) {
        return kProviderMssqlOdbc;
    }
    return kProviderMsodbcsql18;
}

// Keep in sync with odbc_provider.py's _PACKAGE_BY_PROVIDER / _DIST_BY_PROVIDER.
std::string ProviderPackageForId(const std::string& id) {
    return (id == kProviderMssqlOdbc) ? "mssql_py_core" : "mssql_python_odbc";
}

std::string ProviderDistForId(const std::string& id) {
    return (id == kProviderMssqlOdbc) ? "mssql-python-rs" : "mssql-python-odbc";
}

std::string GetOdbcLibsBaseDir() {
    namespace fs = std::filesystem;
    // This function calls into the Python C-API (py::module::import, attribute
    // access, casts), so it must run with the GIL held. It is a no-op when the
    // GIL is already held — which it is at the sole current call site, during
    // module initialization — but acquiring it here self-documents the C-API
    // dependency and keeps a future GIL-released caller from turning this into a
    // hard crash.
    py::gil_scoped_acquire gil;
    const std::string providerId = GetSelectedProviderId();
    const std::string packageName = ProviderPackageForId(providerId);
    const std::string distName = ProviderDistForId(providerId);
    try {
        py::object module = py::module::import(packageName.c_str());
        py::object module_path = module.attr("__file__");
        std::string module_file = module_path.cast<std::string>();

        fs::path parentDir = fs::path(module_file).parent_path();

        // The external package is authoritative and REQUIRED: it must ship a
        // COMPLETE set of this platform's driver binaries. In a source/dev
        // checkout (and in CI) the package is importable from the repo root but
        // its `libs/` tree is gitignored and either absent or only partially
        // populated; there is no bundled fallback anymore, so fail hard rather
        // than resolve to a directory that has no usable driver.
        //
        // "Complete" means the ODBC driver itself and, for the classic
        // msodbcsql18 provider on Windows, the co-located `mssql-auth.dll` that
        // LoadDriverOrThrowException preloads. The Rust provider (mssql-odbc)
        // loads that library lazily from System32 at interactive-auth time, so
        // it is NOT required co-located here. Verifying this keeps the resolver's
        // notion of a usable base dir consistent with what the loader needs.
        std::error_code ec;
        fs::path externalDriver(GetDriverPathCpp(parentDir.string()));
        bool externalComplete = fs::exists(externalDriver, ec);
#ifdef _WIN32
        // Only the classic msodbcsql18 provider ships and preloads a co-located
        // mssql-auth.dll. Requiring it for the Rust provider would wrongly reject
        // an otherwise complete mssql-odbc package, which resolves that library
        // lazily from System32 instead.
        if (externalComplete && providerId == kProviderMsodbcsql18) {
            fs::path externalAuthDll = externalDriver.parent_path() / "mssql-auth.dll";
            externalComplete = fs::exists(externalAuthDll, ec);
        }
#endif
        if (!externalComplete) {
            LOG("GetOdbcLibsBaseDir: %s present at '%s' but its ODBC driver "
                "binaries are missing or incomplete for this platform",
                packageName.c_str(), parentDir.string().c_str());
            ThrowStdException(
                "The '" + distName + "' package is installed but its ODBC driver binaries "
                "are missing or incomplete for this platform. Reinstall it with: "
                "pip install --force-reinstall " + distName);
        }
        LOG("GetOdbcLibsBaseDir: Using external %s package - directory='%s'",
            packageName.c_str(), parentDir.string().c_str());
        return parentDir.string();
    } catch (const py::error_already_set& e) {
        if (e.matches(PyExc_ModuleNotFoundError)) {
            // Phase 2: the standalone package is required. Turn the missing
            // dependency into a clear, actionable error instead of a fallback.
            LOG("GetOdbcLibsBaseDir: required package %s is not installed (%s)",
                packageName.c_str(), e.what());
            ThrowStdException(
                "The required '" + distName + "' package (which ships the ODBC driver "
                "binaries) is not installed. Install it with: pip install " + distName);
        }
        // A different import-time error means the package is installed but
        // broken; surface it instead of silently masking the real problem.
        LOG("GetOdbcLibsBaseDir: importing %s failed unexpectedly (%s); "
            "re-raising",
            packageName.c_str(), e.what());
        throw;
    }
}

// Platform-agnostic function to load the driver dynamic library
DriverHandle LoadDriverLibrary(const std::string& driverPath) {
    LOG("LoadDriverLibrary: Attempting to load ODBC driver from path='%s'", driverPath.c_str());

#ifdef _WIN32
    // Windows: Use std::filesystem::path for proper UTF-8 to UTF-16 conversion
    // fs::path::c_str() returns wchar_t* on Windows with correct encoding
    namespace fs = std::filesystem;
    fs::path pathObj(driverPath);
    // Resolve the vendored driver's dependencies with a constrained search
    // path. LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR adds the driver's own folder for
    // its dependency lookups; APPLICATION_DIR and SYSTEM32 add the host
    // application directory and System32. This excludes the current working
    // directory, %PATH%, and process-wide user DLL directories (registered via
    // AddDllDirectory/SetDllDirectory) -- all of which the legacy LoadLibraryW
    // order, or the broader LOAD_LIBRARY_SEARCH_DEFAULT_DIRS, would include.
    HMODULE handle = LoadLibraryExW(
        pathObj.c_str(), nullptr,
        LOAD_LIBRARY_SEARCH_APPLICATION_DIR | LOAD_LIBRARY_SEARCH_SYSTEM32 |
            LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR);
    if (!handle) {
        LOG("LoadDriverLibrary: LoadLibraryExW failed for path='%s' - %s", driverPath.c_str(),
            GetLastErrorMessage().c_str());
        ThrowStdException("Failed to load library: " + driverPath);
    }
    return handle;
#else
    // macOS/Unix: Use dlopen
    void* handle = dlopen(driverPath.c_str(), RTLD_LAZY);
    if (!handle) {
        LOG("LoadDriverLibrary: dlopen failed for path='%s' - %s", driverPath.c_str(),
            dlerror() ? dlerror() : "unknown error");
    }
    return handle;
#endif
}

// Platform-agnostic function to get last error message
std::string GetLastErrorMessage() {
#ifdef _WIN32
    // Windows: Use FormatMessageA
    DWORD error = GetLastError();
    char* messageBuffer = nullptr;
    size_t size = FormatMessageA(
        FORMAT_MESSAGE_ALLOCATE_BUFFER | FORMAT_MESSAGE_FROM_SYSTEM | FORMAT_MESSAGE_IGNORE_INSERTS,
        NULL, error, MAKELANGID(LANG_NEUTRAL, SUBLANG_DEFAULT), (LPSTR)&messageBuffer, 0, NULL);
    std::string errorMessage = messageBuffer ? std::string(messageBuffer, size) : "Unknown error";
    LocalFree(messageBuffer);
    return "Error code: " + std::to_string(error) + " - " + errorMessage;
#else
    // macOS/Unix: Use dlerror
    const char* error = dlerror();
    return error ? std::string(error) : "Unknown error";
#endif
}

/*
 * Resolve ODBC driver path in C++ to avoid circular import issues on Alpine.
 *
 * Background:
 * On Alpine Linux, calling into Python during module initialization (via
 * pybind11) causes a circular import due to musl's stricter dynamic loader
 * behavior.
 *
 * Specifically, importing Python helpers from C++ triggered a re-import of the
 * partially-initialized native module, which works on glibc (Ubuntu/macOS) but
 * fails on musl-based systems like Alpine.
 *
 * By moving driver path resolution entirely into C++, we avoid any Python-layer
 * dependencies during critical initialization, ensuring compatibility across
 * all supported platforms.
 */
std::string GetDriverPathForProviderCpp(const std::string& moduleDir,
                                        const std::string& providerId) {
#if !defined(MSODBCSQL_VERSION_MAJOR) || !defined(MSODBCSQL_VERSION_MAJOR_MINOR)
#error \
    "MSODBCSQL_VERSION_MAJOR / MSODBCSQL_VERSION_MAJOR_MINOR must be defined at build time. " \
    "They are derived from mssql_python_odbc.__version__ in CMakeLists.txt so the driver " \
    "filename can never drift from the packaged driver version."
#endif
    namespace fs = std::filesystem;
    fs::path basePath(moduleDir);
    const std::string normalizedProvider = NormalizeProviderId(providerId);
    if (normalizedProvider != kProviderMsodbcsql18 &&
        normalizedProvider != kProviderMssqlOdbc) {
        throw std::invalid_argument("Unknown ODBC provider '" + providerId + "'.");
    }

    std::string platform;
    std::string arch;

// Detect architecture
#if defined(__aarch64__) || defined(_M_ARM64)
    arch = "arm64";
#elif defined(__x86_64__) || defined(_M_X64) || defined(_M_AMD64)
    arch = "x86_64";  // maps to "x64" on Windows
#else
    throw std::runtime_error("Unsupported architecture");
#endif

    // Rust provider (mssql-odbc): ships as `mssqlodbc.{so,dylib,dll}` (no `lib`
    // prefix on Linux/macOS) under an mssql-python-defined libs/ layout.
    // mssql-python owns the provider wheel, so this layout is authoritative and
    // finalized alongside that wheel build.
    if (normalizedProvider == kProviderMssqlOdbc) {
#ifdef __linux__
    #if defined(__GLIBC__)
        constexpr const char* libc = "glibc";
    #else
        constexpr const char* libc = "musl";
    #endif
        return (basePath / "libs" / "linux" / libc / arch / "lib" / "mssqlodbc.so")
            .string();
#elif defined(__APPLE__)
        return (basePath / "libs" / "macos" / arch / "lib" / "mssqlodbc.dylib").string();
#elif defined(_WIN32)
        {
            std::string winArch = (arch == "x86_64") ? "x64" : arch;
            return (basePath / "libs" / "windows" / winArch / "mssqlodbc.dll").string();
        }
#else
        throw std::runtime_error("Unsupported platform");
#endif
    }

// Detect platform and set path
#ifdef __linux__
    if (fs::exists("/etc/alpine-release")) {
        platform = "alpine";
    } else if (fs::exists("/etc/redhat-release") || fs::exists("/etc/centos-release")) {
        platform = "rhel";
    } else if (fs::exists("/etc/SuSE-release") || fs::exists("/etc/SUSE-brand")) {
        platform = "suse";
    } else {
        platform = "debian_ubuntu";  // Default to debian_ubuntu for other distros
    }

    // The msodbcsql version embedded in the driver filename is injected at build
    // time from mssql_python_odbc.__version__ (the single source of truth for the
    // driver version) via the MSODBCSQL_VERSION_* macros defined in
    // CMakeLists.txt. This keeps the native resolver and the Python package
    // version from ever drifting: GetOdbcLibsBaseDir() calls fs::exists() on this
    // exact path to decide whether the external package is "complete", so a stale
    // name would fail that completeness check and raise a hard error. (The
    // ".so.2.1" suffix is the driver's ELF soname, independent of the product version.)
    fs::path driverPath = basePath / "libs" / "linux" / platform / arch / "lib" /
                          ("libmsodbcsql-" MSODBCSQL_VERSION_MAJOR_MINOR ".so.2.1");
    return driverPath.string();

#elif defined(__APPLE__)
    platform = "macos";
    fs::path driverPath = basePath / "libs" / platform / arch / "lib" /
                          ("libmsodbcsql." MSODBCSQL_VERSION_MAJOR ".dylib");
    return driverPath.string();

#elif defined(_WIN32)
    platform = "windows";
    // Normalize x86_64 to x64 for Windows naming
    if (arch == "x86_64")
        arch = "x64";
    fs::path driverPath =
        basePath / "libs" / platform / arch / ("msodbcsql" MSODBCSQL_VERSION_MAJOR ".dll");
    return driverPath.string();

#else
    throw std::runtime_error("Unsupported platform");
#endif
}

std::string GetDriverPathCpp(const std::string& moduleDir) {
    return GetDriverPathForProviderCpp(moduleDir, GetSelectedProviderId());
}

DriverHandle LoadDriverOrThrowException() {
    namespace fs = std::filesystem;

    // Resolve the base dir from the standalone `mssql_python_odbc` package
    // (required post-split; raises if missing or incomplete). Both the driver
    // path and the Windows `mssql-auth.dll` path below are derived from this
    // directory.
    std::string moduleDir = GetOdbcLibsBaseDir();
    LOG("LoadDriverOrThrowException: ODBC libs base directory resolved to '%s'", moduleDir.c_str());

    std::string archStr = ARCHITECTURE;
    LOG("LoadDriverOrThrowException: Architecture detected as '%s'", archStr.c_str());

    // Use only C++ function for driver path resolution
    // Not using Python function since it causes circular import issues on
    // Alpine Linux and other platforms with strict module loading rules.
    std::string driverPathStr = GetDriverPathCpp(moduleDir);

    fs::path driverPath(driverPathStr);

    LOG("LoadDriverOrThrowException: ODBC driver path determined - path='%s'",
        driverPath.string().c_str());

#ifdef _WIN32
    // Only the classic msodbcsql18 provider preloads its co-located
    // mssql-auth.dll here. The Rust provider (mssql-odbc) loads that library
    // lazily from System32 at interactive-auth time, so preloading a co-located
    // copy would both be unnecessary and defeat its System32-only lookup.
    if (GetSelectedProviderId() == kProviderMsodbcsql18) {
        std::string archDir = (archStr == "win64" || archStr == "amd64" || archStr == "x64") ? "x64"
                              : (archStr == "arm64")                                         ? "arm64"
                                                                                             : "x86";

        fs::path dllDir = fs::path(moduleDir) / "libs" / "windows" / archDir;
        fs::path authDllPath = dllDir / "mssql-auth.dll";
        if (fs::exists(authDllPath)) {
            // Use fs::path::c_str() which returns wchar_t* on Windows with proper encoding
            HMODULE hAuth = LoadLibraryExW(
                authDllPath.c_str(), nullptr,
                LOAD_LIBRARY_SEARCH_APPLICATION_DIR | LOAD_LIBRARY_SEARCH_SYSTEM32 |
                    LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR);
            if (hAuth) {
                LOG("LoadDriverOrThrowException: mssql-auth.dll loaded "
                    "successfully from '%s'",
                    authDllPath.string().c_str());
            } else {
                LOG("LoadDriverOrThrowException: Failed to load mssql-auth.dll "
                    "from '%s' - %s",
                    authDllPath.string().c_str(), GetLastErrorMessage().c_str());
                ThrowStdException("Failed to load mssql-auth.dll. Please ensure it "
                                  "is present in the expected directory.");
            }
        } else {
            LOG("LoadDriverOrThrowException: mssql-auth.dll not found at '%s' - "
                "Entra ID authentication will not be available",
                authDllPath.string().c_str());
            // GetOdbcLibsBaseDir's completeness check should already have rejected
            // a classic-provider directory missing it, so reaching here means the
            // check and this load-time lookup have drifted out of sync.
            ThrowStdException("mssql-auth.dll not found. If you are using Entra "
                              "ID, please ensure it is present.");
        }
    }
#endif

    if (!fs::exists(driverPath)) {
        ThrowStdException("ODBC driver not found at: " + driverPath.string());
    }

    DriverHandle handle = LoadDriverLibrary(driverPath.string());
    if (!handle) {
        LOG("LoadDriverOrThrowException: Failed to load ODBC driver - "
            "path='%s', error='%s'",
            driverPath.string().c_str(), GetLastErrorMessage().c_str());
        ThrowStdException("Failed to load the driver. Please read the documentation "
                          "(https://github.com/microsoft/mssql-python#installation) to "
                          "install the required dependencies.");
    }
    LOG("LoadDriverOrThrowException: ODBC driver library loaded successfully "
        "from '%s'",
        driverPath.string().c_str());

    // Load function pointers using helper
    SQLAllocHandle_ptr = GetFunctionPointer<SQLAllocHandleFunc>(handle, "SQLAllocHandle");
    SQLSetEnvAttr_ptr = GetFunctionPointer<SQLSetEnvAttrFunc>(handle, "SQLSetEnvAttr");
    SQLSetConnectAttr_ptr = GetFunctionPointer<SQLSetConnectAttrFunc>(handle, "SQLSetConnectAttrW");
    SQLSetStmtAttr_ptr = GetFunctionPointer<SQLSetStmtAttrFunc>(handle, "SQLSetStmtAttrW");
    SQLGetConnectAttr_ptr = GetFunctionPointer<SQLGetConnectAttrFunc>(handle, "SQLGetConnectAttrW");

    SQLDriverConnect_ptr = GetFunctionPointer<SQLDriverConnectFunc>(handle, "SQLDriverConnectW");
    SQLExecDirect_ptr = GetFunctionPointer<SQLExecDirectFunc>(handle, "SQLExecDirectW");
    SQLPrepare_ptr = GetFunctionPointer<SQLPrepareFunc>(handle, "SQLPrepareW");
    SQLBindParameter_ptr = GetFunctionPointer<SQLBindParameterFunc>(handle, "SQLBindParameter");
    SQLExecute_ptr = GetFunctionPointer<SQLExecuteFunc>(handle, "SQLExecute");
    SQLRowCount_ptr = GetFunctionPointer<SQLRowCountFunc>(handle, "SQLRowCount");
    SQLGetStmtAttr_ptr = GetFunctionPointer<SQLGetStmtAttrFunc>(handle, "SQLGetStmtAttrW");
    SQLSetDescField_ptr = GetFunctionPointer<SQLSetDescFieldFunc>(handle, "SQLSetDescFieldW");

    SQLFetch_ptr = GetFunctionPointer<SQLFetchFunc>(handle, "SQLFetch");
    SQLFetchScroll_ptr = GetFunctionPointer<SQLFetchScrollFunc>(handle, "SQLFetchScroll");
    SQLGetData_ptr = GetFunctionPointer<SQLGetDataFunc>(handle, "SQLGetData");
    SQLNumResultCols_ptr = GetFunctionPointer<SQLNumResultColsFunc>(handle, "SQLNumResultCols");
    SQLBindCol_ptr = GetFunctionPointer<SQLBindColFunc>(handle, "SQLBindCol");
    SQLDescribeCol_ptr = GetFunctionPointer<SQLDescribeColFunc>(handle, "SQLDescribeColW");
    SQLMoreResults_ptr = GetFunctionPointer<SQLMoreResultsFunc>(handle, "SQLMoreResults");
    SQLColAttribute_ptr = GetFunctionPointer<SQLColAttributeFunc>(handle, "SQLColAttributeW");
    SQLGetTypeInfo_ptr = GetFunctionPointer<SQLGetTypeInfoFunc>(handle, "SQLGetTypeInfoW");
    SQLProcedures_ptr = GetFunctionPointer<SQLProceduresFunc>(handle, "SQLProceduresW");
    SQLForeignKeys_ptr = GetFunctionPointer<SQLForeignKeysFunc>(handle, "SQLForeignKeysW");
    SQLPrimaryKeys_ptr = GetFunctionPointer<SQLPrimaryKeysFunc>(handle, "SQLPrimaryKeysW");
    SQLSpecialColumns_ptr = GetFunctionPointer<SQLSpecialColumnsFunc>(handle, "SQLSpecialColumnsW");
    SQLStatistics_ptr = GetFunctionPointer<SQLStatisticsFunc>(handle, "SQLStatisticsW");
    SQLColumns_ptr = GetFunctionPointer<SQLColumnsFunc>(handle, "SQLColumnsW");
    SQLGetInfo_ptr = GetFunctionPointer<SQLGetInfoFunc>(handle, "SQLGetInfoW");

    SQLEndTran_ptr = GetFunctionPointer<SQLEndTranFunc>(handle, "SQLEndTran");
    SQLDisconnect_ptr = GetFunctionPointer<SQLDisconnectFunc>(handle, "SQLDisconnect");
    SQLFreeHandle_ptr = GetFunctionPointer<SQLFreeHandleFunc>(handle, "SQLFreeHandle");
    SQLFreeStmt_ptr = GetFunctionPointer<SQLFreeStmtFunc>(handle, "SQLFreeStmt");
    SQLCancel_ptr = GetFunctionPointer<SQLCancelFunc>(handle, "SQLCancel");

    SQLGetDiagRec_ptr = GetFunctionPointer<SQLGetDiagRecFunc>(handle, "SQLGetDiagRecW");
    SQLGetDiagField_ptr = GetFunctionPointer<SQLGetDiagFieldFunc>(handle, "SQLGetDiagFieldW");
    if (!SQLGetDiagField_ptr)
        LOG("SQLGetDiagFieldW unavailable; using full diagnostic records");

    SQLParamData_ptr = GetFunctionPointer<SQLParamDataFunc>(handle, "SQLParamData");
    SQLPutData_ptr = GetFunctionPointer<SQLPutDataFunc>(handle, "SQLPutData");
    SQLTables_ptr = GetFunctionPointer<SQLTablesFunc>(handle, "SQLTablesW");

    SQLDescribeParam_ptr = GetFunctionPointer<SQLDescribeParamFunc>(handle, "SQLDescribeParam");

    bool success =
        SQLAllocHandle_ptr && SQLSetEnvAttr_ptr && SQLSetConnectAttr_ptr && SQLSetStmtAttr_ptr &&
        SQLGetConnectAttr_ptr && SQLDriverConnect_ptr && SQLExecDirect_ptr && SQLPrepare_ptr &&
        SQLBindParameter_ptr && SQLExecute_ptr && SQLRowCount_ptr && SQLGetStmtAttr_ptr &&
        SQLSetDescField_ptr && SQLFetch_ptr && SQLFetchScroll_ptr &&
        SQLGetData_ptr && SQLNumResultCols_ptr && SQLBindCol_ptr && SQLDescribeCol_ptr &&
        SQLMoreResults_ptr && SQLColAttribute_ptr && SQLEndTran_ptr && SQLDisconnect_ptr &&
        SQLFreeHandle_ptr && SQLFreeStmt_ptr && SQLGetDiagRec_ptr && SQLGetInfo_ptr &&
        SQLParamData_ptr && SQLPutData_ptr && SQLTables_ptr && SQLDescribeParam_ptr &&
        SQLGetTypeInfo_ptr && SQLProcedures_ptr && SQLForeignKeys_ptr && SQLPrimaryKeys_ptr &&
        SQLSpecialColumns_ptr && SQLStatistics_ptr && SQLColumns_ptr;

    if (!success) {
        ThrowStdException("Failed to load required function pointers from driver.");
    }
    LOG("LoadDriverOrThrowException: All %d ODBC function pointers loaded "
        "successfully",
        44);
    return handle;
}

// DriverLoader definition
DriverLoader::DriverLoader() {}

DriverLoader& DriverLoader::getInstance() {
    static DriverLoader instance;
    return instance;
}

void DriverLoader::loadDriver() {
    PERF_TIMER("DriverLoader::loadDriver");
    // The driver-load work runs inside std::call_once so it happens exactly once
    // per process. Critically, we must NOT let an exception propagate *out of* the
    // call_once callable: on musl libc (Alpine/musllinux) libstdc++ routes
    // std::call_once through pthread_once, which cannot propagate an exception
    // from the callable and calls std::terminate() (SIGABRT) instead -- turning
    // the actionable "install mssql-python-odbc" error into a hard crash. So we
    // capture any failure as an exception_ptr inside the callable and rethrow it
    // below, in a normal context that pybind11 can translate into a Python
    // exception. The stored error persists, so every subsequent call re-raises the
    // same actionable message instead of silently proceeding without a driver.
    // Serialize the transition from selectable to locked with
    // SetSelectedProvider(). Whichever operation acquires g_providerMutex first
    // wins: either the new selection is visible to this load, or a later attempt
    // to change it is rejected. Lock before call_once because a failed load is
    // cached too and cannot be retried with another provider in this process.
    {
        std::lock_guard<std::mutex> lock(g_providerMutex);
        g_providerSelectionLocked = true;
    }
    std::call_once(m_onceFlag, [this]() {
        try {
            LoadDriverOrThrowException();
        } catch (...) {
            m_loadError = std::current_exception();
        }
    });
    if (m_loadError) {
        std::rethrow_exception(m_loadError);
    }
}

#ifdef MSSQL_ARROW_TEST_INTERPOSITION
static thread_local bool failBindingRetentionAllocation = false;
static thread_local size_t bindingRetentionAllocationFailures = 0;

static void TestBindingRetentionAllocation() {
    if (failBindingRetentionAllocation) {
        ++bindingRetentionAllocationFailures;
        throw std::bad_alloc();
    }
}
#endif

FailedBindingBuffers::FailedBindingBuffers(std::vector<std::shared_ptr<void>> buffers) {
#ifdef MSSQL_ARROW_TEST_INTERPOSITION
    TestBindingRetentionAllocation();
#endif
    _buffers = std::make_unique<std::vector<std::shared_ptr<void>>>(std::move(buffers));
}

FailedBindingBuffers::~FailedBindingBuffers() {
    if (_buffers && !_buffers->empty()) {
        // If even parent teardown failed, the driver may still use these addresses.
        // Abandon native storage to process teardown rather than free bound buffers.
        std::fputs("mssql-python: retaining binding storage after failed native teardown\n", stderr);
        _buffers.release();
    }
}

// SqlHandle definition
static thread_local StatementOperation* activeStatementOperation = nullptr;

class StatementStateError : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};

static void RaiseStatementError(const std::string& state, const std::string& message) {
    py::module_::import("mssql_python.exceptions").attr("raise_exception")(state, message);
}

StatementOperation::StatementOperation(SqlHandlePtr statement, bool cancellable)
    : handle(std::move(statement)), previous(activeStatementOperation), cancellable(cancellable) {
    activeStatementOperation = this;
}

StatementOperation::~StatementOperation() {
    if (activeStatementOperation == this)
        activeStatementOperation = previous;
}

void StatementOperation::restartUnreferenced(bool allowCancellation) {
    // The idle cache is the sole shared owner: no captured request can still
    // target this token. Do not restart a token retained by a canceller.
    previous = activeStatementOperation;
    running.store(false, std::memory_order_relaxed);
    requested.store(false, std::memory_order_relaxed);
    finished.store(false, std::memory_order_relaxed);
    cancelFailed = false;
    cancellable = allowCancellation;
    activeStatementOperation = this;
}

StatementOperation* StatementOperation::current(SQLHSTMT statement) {
    auto* operation = activeStatementOperation;
    return operation && operation->cancellable &&
                   !operation->finished.load(std::memory_order_relaxed) && operation->handle &&
                   operation->handle->get() == statement
               ? operation : nullptr;
}

void StatementOperation::bind(SqlHandlePtr statement) {
    // Called only by the owner, between native calls. cancel() may still
    // hold the fence while the owner is reacquiring the GIL.
    py::gil_scoped_release release;
    std::lock_guard<std::mutex> lock(mutex);
    if (!finished)
        handle = std::move(statement);
}

bool StatementOperation::beginCall() {
    if (requested)
        return false;
    running = true;
    // A request that saw running=false must prevent entry. If it saw true,
    // endCall joins SQLCancel before diagnostics or the next phase.
    if (requested) {
        endCall();
        return false;
    }
    return true;
}

void StatementOperation::endCall() {
    running = false;
    // Sequentially consistent publication pairs with cancel's requested=true
    // before it reads running: either no SQLCancel starts, or we join it.
    if (requested) {
        std::lock_guard<std::mutex> lock(mutex);
    }
}

void StatementOperation::cancel() {
    bool unsupported = false;
    bool unsupportedOperation = false;
    bool failedRequest = false;
    {
        py::gil_scoped_release release;
        std::lock_guard<std::mutex> lock(mutex);
        if (finished || requested)
            return;
        if (!cancellable) {
            unsupportedOperation = true;
        } else if (!SQLCancel_ptr) {
            unsupported = true;
        } else {
            requested = true;
            if (running) {
                try {
                    handle->cancel();
                } catch (const std::exception&) {
                    cancelFailed = true;
                    failedRequest = true;
                }
            }
        }
    }
    if (unsupportedOperation)
        RaiseStatementError("HYC00", "Cancellation is not supported for this operation");
    if (unsupported)
        RaiseStatementError("HYC00", "The selected ODBC provider does not support cancellation");
    if (failedRequest)
        RaiseStatementError("HY000", "SQLCancel failed; wait for the worker before closing");
}

bool StatementOperation::finish() {
    bool result;
    {
        std::unique_lock<std::mutex> lock(mutex, std::try_to_lock);
        if (lock.owns_lock()) {
            finished = true;
            result = requested;
        } else {
            py::gil_scoped_release release;
            std::lock_guard<std::mutex> wait(mutex);
            finished = true;
            result = requested;
        }
    }
    if (activeStatementOperation == this)
        activeStatementOperation = previous;
    return result;
}

bool StatementOperation::finishUncaptured() {
    // Called with the GIL held and only the slot/cache/scoped owner retaining
    // this token. Capturing it for cancel() adds a shared owner before releasing
    // the GIL, so no canceller can be holding or entering its completion fence.
    finished.store(true, std::memory_order_relaxed);
    if (activeStatementOperation == this)
        activeStatementOperation = previous;
    return requested.load(std::memory_order_relaxed);
}

SQLRETURN StatementOperation::checkResult(SQLHSTMT statement, SQLRETURN result, bool attempted) {
    // endCall already joined cancellation. Later requests can only latch the
    // logical operation; they cannot issue another SQLCancel against this call.
    if (!requested)
        return result;
    if (attempted && result == SQL_INVALID_HANDLE) {
        cancelFailed = true;
        RaiseStatementError("HY000", "Invalid statement handle during cancellation");
    }
    ErrorInfo cancellation;
    ErrorInfo failure;
    if (attempted && (result == SQL_ERROR || result == SQL_SUCCESS_WITH_INFO)) {
        for (SQLSMALLINT record = 1; record < 32767; ++record) {
            auto error = SQLReadError(SQL_HANDLE_STMT, statement, SQL_ERROR, record);
            if (error.sqlState.empty())
                break;
            // SQLCancel can win just before entry and close the cursor.
            if (error.sqlState == "HY008" || error.sqlState == "HY007" ||
                error.sqlState == "HY010" || error.sqlState == "24000") {
                cancellation = std::move(error);
            } else if (error.sqlState.substr(0, 2) != "01" &&
                       error.sqlState != "00000") {
                if (error.sqlState.substr(0, 2) == "08")
                    cancelFailed = true;
                if (failure.sqlState.empty())
                    failure = std::move(error);
            }
        }
    }
    if (!failure.sqlState.empty())
        RaiseStatementError(failure.sqlState, failure.ddbcErrorMsg);
    RaiseStatementError("HY008", cancellation.ddbcErrorMsg.empty()
                                    ? "Cancellation requested for the active operation"
                                    : cancellation.ddbcErrorMsg);
    return SQL_ERROR;
}

SqlHandle::SqlHandle(SQLSMALLINT type, SQLHANDLE rawHandle,
                     std::shared_ptr<ConnectionCleanupState> cleanupState,
                     std::shared_ptr<SqlHandle> parent)
    : _parent(std::move(parent)),
      _type(type), _handle(rawHandle), _cleanupState(std::move(cleanupState)) {
    if (_type == SQL_HANDLE_STMT && _cleanupState) {
        ++_cleanupState->childStatementCount;
    }
}

SqlHandle::~SqlHandle() {
    if (_handle) {
        freeHandleUnchecked(nullptr);
    }
    if (_type == SQL_HANDLE_STMT && _cleanupState) {
        --_cleanupState->childStatementCount;
    }
}

std::unique_lock<std::mutex> SqlHandle::lockForCleanup() const {
    if (_cleanupState) {
        return std::unique_lock<std::mutex>(_cleanupState->mutex);
    }
    return {};
}

SQLHANDLE SqlHandle::get() const {
    if (_failedBindingBuffers) {
        throw StatementStateError(
            "Statement is unavailable after failed binding cleanup; close the cursor");
    }
    return _handle;
}

void SqlHandle::checkArrayBindingIdle() const {
    if (bindingParameterArray) {
        throw StatementStateError("Statement has parameter array binding in progress");
    }
}

void SqlHandle::retainFailedParameters(std::vector<std::shared_ptr<void>> buffers) {
    retainFailedBindings(std::make_shared<FailedBindingBuffers>(std::move(buffers)));
}

void SqlHandle::retainFailedBindings(std::shared_ptr<FailedBindingBuffers> buffers) {
    _failedBindingBuffers = std::move(buffers);
    py::gil_scoped_release release;
    auto cleanupLock = lockForCleanup();
    registerFailedBindings();
}

// The caller holds the native cleanup gate, without the GIL.
void SqlHandle::registerFailedBindings() {
    if (!_handle || _implicitly_freed || (_cleanupState && _cleanupState->disconnected)) {
        _failedBindingBuffers->release();
    } else if (_cleanupState) {
#ifdef MSSQL_ARROW_TEST_INTERPOSITION
        TestBindingRetentionAllocation();
#endif
        _cleanupState->failedBindingBuffers.push_back(_failedBindingBuffers);
    }
}

SQLSMALLINT SqlHandle::type() const {
    return _type;
}

void SqlHandle::markImplicitlyFreed() {
    // SAFETY: Only STMT handles should be marked as implicitly freed.
    // When a DBC handle is freed, the ODBC driver automatically frees all child STMT handles.
    // Other handle types (ENV, DBC, DESC) are NOT automatically freed by parents.
    // Calling this on wrong handle types will cause silent handle leaks.
    if (_type != SQL_HANDLE_STMT) {
        // Log error but don't throw - we're likely in cleanup/destructor path
        LOG_ERROR("SAFETY VIOLATION: Attempted to mark non-STMT handle as implicitly freed. "
                  "Handle type=%d. This will cause handle leak. Only STMT handles are "
                  "automatically freed by parent DBC handles.",
                  _type);
        return;  // Refuse to mark - let normal free() handle it
    }
    clearResult();
    _implicitly_freed = true;
    retainedDaeBindings.reset();
    paramsBound = false;
    boundParamSignature.clear();
    // An in-progress array binding still writes these buffers. Conversion
    // callbacks run before each guarded bind, which detects the invalidation;
    // BindParameterArray's exception cleanup then releases them.
    if (!bindingParameterArray) {
        boundParamBuffers.clear();
        arrayBindingRetention.reset();
    }
    boundParamAddresses.clear();
    boundParamEncoding.clear();
}

/*
 * IMPORTANT: Never log in destructors - it causes segfaults.
 * During program exit, C++ destructors may run AFTER Python shuts down.
 * LOG() tries to acquire Python GIL and call Python functions, which crashes
 * if Python is already gone. Keep destructors simple - just free resources.
 * If you need destruction logs, use explicit close() methods instead.
 */
void SqlHandle::free() {
    freeHandle();
}

void SqlHandle::freeChecked() {
    ErrorInfo error;
    SQLRETURN result = freeHandle(&error);
    if (!SQL_SUCCEEDED(result)) {
        py::module_::import("mssql_python.exceptions").attr("raise_exception")(
            error.sqlState.empty() ? "HY000" : error.sqlState, error.ddbcErrorMsg);
    }
}

SQLRETURN SqlHandle::freeHandle(ErrorInfo* error) {
    checkArrayBindingIdle();
    return freeHandleUnchecked(error);
}

SQLRETURN SqlHandle::freeHandleUnchecked(ErrorInfo* error) {
    PERF_TIMER("SqlHandle::free");
    clearResult();
    bool pythonShuttingDown = is_python_finalizing();
    bool skipDuringShutdown = _type == SQL_HANDLE_STMT || _type == SQL_HANDLE_DBC;
#ifdef _WIN32
    // The static ENV is destroyed during DLL_PROCESS_DETACH, after Python
    // finalization. Calling ODBC then can access already-torn-down SSPI state.
    skipDuringShutdown = skipDuringShutdown || _type == SQL_HANDLE_ENV;
#endif
    if (pythonShuttingDown && skipDuringShutdown) {
        // Do not wait for another thread's ODBC cleanup during finalization.
        // Process teardown owns any resources not released by atexit cleanup.
        _handle = nullptr;
        return SQL_SUCCESS;
    }

    auto freeNative = [this, error]() -> SQLRETURN {
        auto cleanupLock = lockForCleanup();
        if (!_handle) {
            if (error) *error = SQLReadError(_type, nullptr, SQL_INVALID_HANDLE);
            return SQL_INVALID_HANDLE;
        }
        clearDescribeCache();
        SQLRETURN ret = SQL_SUCCESS;
        if (!_implicitly_freed && !(_cleanupState && _cleanupState->disconnected)) {
            ret = SQLFreeHandle_ptr ? SQLFreeHandle_ptr(_type, _handle) : SQL_INVALID_HANDLE;
        }
        if (SQL_SUCCEEDED(ret)) {
            _handle = nullptr;
            retainedDaeBindings.reset();
            paramsBound = false;
            boundParamSignature.clear();
            boundParamBuffers.clear();
            arrayBindingRetention.reset();
            boundParamAddresses.clear();
            boundParamEncoding.clear();
            if (_failedBindingBuffers) _failedBindingBuffers->release();
        } else {
            if (arrayBindingRetention && !boundParamBuffers.empty()) {
                arrayBindingRetention->adopt(boundParamBuffers);
                _failedBindingBuffers = std::move(arrayBindingRetention);
                try {
                    registerFailedBindings();
                } catch (const std::bad_alloc&) {
                    std::fputs("mssql-python: failed to register array storage after native free "
                               "failure; the retired statement retains it\n", stderr);
                }
            }
            if (_type == SQL_HANDLE_STMT && _cleanupState) {
                _cleanupState->childFreeFailed = true;
            }
            // get() rejects retired statements; cleanup still owns their raw handle.
            if (error) *error = SQLReadError(_type, _handle, ret);
        }
        return ret;
    };
    // The same gate is held through SQLDisconnect and child invalidation.
    // Release the GIL before waiting, and unlock before reacquiring it.
    if (!pythonShuttingDown && PyGILState_Check()) {
        py::gil_scoped_release release;
        return freeNative();
    }
    return freeNative();
}

void SqlHandle::close_cursor() {
    checkArrayBindingIdle();
    clearResult();
    if (is_python_finalizing()) {
        return;
    }
    auto closeNative = [this]() -> SQLRETURN {
        auto cleanupLock = lockForCleanup();
        if (_type != SQL_HANDLE_STMT || !_handle || _implicitly_freed ||
            (_cleanupState && _cleanupState->disconnected)) {
            return SQL_SUCCESS;
        }
        if (!SQLFreeStmt_ptr) {
            ThrowStdException("SQLFreeStmt function not loaded");
        }
        return SQLFreeStmt_ptr(_handle, SQL_CLOSE);
    };
    SQLRETURN ret;
    if (PyGILState_Check()) {
        py::gil_scoped_release release;
        ret = closeNative();
    } else {
        ret = closeNative();
    }
    if (ret != SQL_SUCCESS && ret != SQL_SUCCESS_WITH_INFO) {
        ThrowStdException("SQLFreeStmt(SQL_CLOSE) failed");
    }
}

void SqlHandle::cancel() {
    clearResult();
    if (is_python_finalizing()) {
        return;
    }
    // Fetch/execute do not take this cleanup gate, so cross-thread cancellation
    // can still interrupt them. Reader finalizers must not cancel a freed handle.
    auto cancelNative = [this]() -> SQLRETURN {
        auto cleanupLock = lockForCleanup();
        if (_type != SQL_HANDLE_STMT || !_handle || _implicitly_freed || !SQLCancel_ptr ||
            (_cleanupState && _cleanupState->disconnected)) {
            return SQL_SUCCESS;
        }
        return SQLCancel_ptr(_handle);
    };
    SQLRETURN ret;
    if (PyGILState_Check()) {
        py::gil_scoped_release release;
        ret = cancelNative();
    } else {
        ret = cancelNative();
    }
    // SQLCancel may return SQL_SUCCESS_WITH_INFO when there was nothing to
    // cancel; that is fine. We only throw on hard failure.
    if (ret != SQL_SUCCESS && ret != SQL_SUCCESS_WITH_INFO) {
        ThrowStdException("SQLCancel failed");
    }
}

SQLRETURN SQLResetStmt_wrap(SqlHandlePtr statementHandle) {
    if (statementHandle) statementHandle->checkArrayBindingIdle();
    if (!statementHandle || !statementHandle->get()) {
        return SQL_INVALID_HANDLE;
    }
    if (statementHandle->isImplicitlyFreed()) {
        return SQL_INVALID_HANDLE;
    }
    statementHandle->clearResult();
    if (!SQLFreeStmt_ptr) {
        DriverLoader::getInstance().loadDriver();
    }
    SQLHANDLE hStmt = statementHandle->get();

    SQLRETURN rc;
    {
        py::gil_scoped_release release;
        rc = SQLFreeStmt_ptr(hStmt, SQL_CLOSE);
        // Parameter bindings are intentionally kept: SQL_RESET_PARAMS makes
        // drivers re-prepare. The next execute decides whether to reset them.
        if (SQL_SUCCEEDED(rc) && SQLSetStmtAttr_ptr) {
            rc = SQLSetStmtAttr_ptr(hStmt, SQL_ATTR_PARAMSET_SIZE, (SQLPOINTER)1, 0);
        }
    }
    return rc;
}

SQLRETURN SQLGetTypeInfo_Wrapper(SqlHandlePtr StatementHandle, SQLSMALLINT DataType) {
    PERF_TIMER("SQLGetTypeInfo_Wrapper");
    StatementHandle->clearResult();
    if (!SQLGetTypeInfo_ptr) {
        ThrowStdException("SQLGetTypeInfo function not loaded");
    }

    // Release the GIL during the blocking ODBC catalog call
    py::gil_scoped_release release;
    return SQLGetTypeInfo_ptr(StatementHandle->get(), DataType);
}

SQLRETURN SQLProcedures_wrap(SqlHandlePtr StatementHandle, const py::object& catalogObj,
                             const py::object& schemaObj, const py::object& procedureObj) {
    PERF_TIMER("SQLProcedures_wrap");
    StatementHandle->clearResult();
    if (!SQLProcedures_ptr) {
        ThrowStdException("SQLProcedures function not loaded");
    }

    std::u16string catalog = catalogObj.is_none() ? u"" : catalogObj.cast<std::u16string>();
    std::u16string schema = schemaObj.is_none() ? u"" : schemaObj.cast<std::u16string>();
    std::u16string procedure = procedureObj.is_none() ? u"" : procedureObj.cast<std::u16string>();

    // Release the GIL during the blocking ODBC catalog call
    py::gil_scoped_release release;
    return SQLProcedures_ptr(
        StatementHandle->get(), catalog.empty() ? nullptr : reinterpretU16stringAsSqlWChar(catalog),
        catalog.empty() ? 0 : SQL_NTS,
        schema.empty() ? nullptr : reinterpretU16stringAsSqlWChar(schema),
        schema.empty() ? 0 : SQL_NTS,
        procedure.empty() ? nullptr : reinterpretU16stringAsSqlWChar(procedure),
        procedure.empty() ? 0 : SQL_NTS);
}

SQLRETURN SQLForeignKeys_wrap(SqlHandlePtr StatementHandle, const py::object& pkCatalogObj,
                              const py::object& pkSchemaObj, const py::object& pkTableObj,
                              const py::object& fkCatalogObj, const py::object& fkSchemaObj,
                              const py::object& fkTableObj) {
    PERF_TIMER("SQLForeignKeys_wrap");
    StatementHandle->clearResult();
    if (!SQLForeignKeys_ptr) {
        ThrowStdException("SQLForeignKeys function not loaded");
    }

    std::u16string pkCatalog = pkCatalogObj.is_none() ? u"" : pkCatalogObj.cast<std::u16string>();
    std::u16string pkSchema = pkSchemaObj.is_none() ? u"" : pkSchemaObj.cast<std::u16string>();
    std::u16string pkTable = pkTableObj.is_none() ? u"" : pkTableObj.cast<std::u16string>();
    std::u16string fkCatalog = fkCatalogObj.is_none() ? u"" : fkCatalogObj.cast<std::u16string>();
    std::u16string fkSchema = fkSchemaObj.is_none() ? u"" : fkSchemaObj.cast<std::u16string>();
    std::u16string fkTable = fkTableObj.is_none() ? u"" : fkTableObj.cast<std::u16string>();

    // Release the GIL during the blocking ODBC catalog call
    py::gil_scoped_release release;
    return SQLForeignKeys_ptr(
        StatementHandle->get(),
        pkCatalog.empty() ? nullptr : reinterpretU16stringAsSqlWChar(pkCatalog),
        pkCatalog.empty() ? 0 : SQL_NTS,
        pkSchema.empty() ? nullptr : reinterpretU16stringAsSqlWChar(pkSchema),
        pkSchema.empty() ? 0 : SQL_NTS,
        pkTable.empty() ? nullptr : reinterpretU16stringAsSqlWChar(pkTable),
        pkTable.empty() ? 0 : SQL_NTS,
        fkCatalog.empty() ? nullptr : reinterpretU16stringAsSqlWChar(fkCatalog),
        fkCatalog.empty() ? 0 : SQL_NTS,
        fkSchema.empty() ? nullptr : reinterpretU16stringAsSqlWChar(fkSchema),
        fkSchema.empty() ? 0 : SQL_NTS,
        fkTable.empty() ? nullptr : reinterpretU16stringAsSqlWChar(fkTable),
        fkTable.empty() ? 0 : SQL_NTS);
}

SQLRETURN SQLPrimaryKeys_wrap(SqlHandlePtr StatementHandle, const py::object& catalogObj,
                              const py::object& schemaObj, const std::u16string& table) {
    PERF_TIMER("SQLPrimaryKeys_wrap");
    StatementHandle->clearResult();
    if (!SQLPrimaryKeys_ptr) {
        ThrowStdException("SQLPrimaryKeys function not loaded");
    }

    std::u16string catalog = catalogObj.is_none() ? u"" : catalogObj.cast<std::u16string>();
    std::u16string schema = schemaObj.is_none() ? u"" : schemaObj.cast<std::u16string>();

    // Release the GIL during the blocking ODBC catalog call
    py::gil_scoped_release release;
    return SQLPrimaryKeys_ptr(StatementHandle->get(),
                              catalog.empty() ? nullptr : reinterpretU16stringAsSqlWChar(catalog),
                              catalog.empty() ? 0 : SQL_NTS,
                              schema.empty() ? nullptr : reinterpretU16stringAsSqlWChar(schema),
                              schema.empty() ? 0 : SQL_NTS,
                              table.empty() ? nullptr : reinterpretU16stringAsSqlWChar(table),
                              table.empty() ? 0 : SQL_NTS);
}

SQLRETURN SQLStatistics_wrap(SqlHandlePtr StatementHandle, const py::object& catalogObj,
                             const py::object& schemaObj, const std::u16string& table,
                             SQLUSMALLINT unique, SQLUSMALLINT reserved) {
    PERF_TIMER("SQLStatistics_wrap");
    StatementHandle->clearResult();
    if (!SQLStatistics_ptr) {
        ThrowStdException("SQLStatistics function not loaded");
    }

    std::u16string catalog = catalogObj.is_none() ? u"" : catalogObj.cast<std::u16string>();
    std::u16string schema = schemaObj.is_none() ? u"" : schemaObj.cast<std::u16string>();

    // Release the GIL during the blocking ODBC catalog call
    py::gil_scoped_release release;
    return SQLStatistics_ptr(StatementHandle->get(),
                             catalog.empty() ? nullptr : reinterpretU16stringAsSqlWChar(catalog),
                             catalog.empty() ? 0 : SQL_NTS,
                             schema.empty() ? nullptr : reinterpretU16stringAsSqlWChar(schema),
                             schema.empty() ? 0 : SQL_NTS,
                             table.empty() ? nullptr : reinterpretU16stringAsSqlWChar(table),
                             table.empty() ? 0 : SQL_NTS, unique, reserved);
}

SQLRETURN SQLColumns_wrap(SqlHandlePtr StatementHandle, const py::object& catalogObj,
                          const py::object& schemaObj, const py::object& tableObj,
                          const py::object& columnObj) {
    PERF_TIMER("SQLColumns_wrap");
    StatementHandle->clearResult();
    if (!SQLColumns_ptr) {
        ThrowStdException("SQLColumns function not loaded");
    }

    std::u16string catalog = catalogObj.is_none() ? u"" : catalogObj.cast<std::u16string>();
    std::u16string schema = schemaObj.is_none() ? u"" : schemaObj.cast<std::u16string>();
    std::u16string table = tableObj.is_none() ? u"" : tableObj.cast<std::u16string>();
    std::u16string column = columnObj.is_none() ? u"" : columnObj.cast<std::u16string>();

    // Release the GIL during the blocking ODBC catalog call
    py::gil_scoped_release release;
    return SQLColumns_ptr(StatementHandle->get(),
                          catalog.empty() ? nullptr : reinterpretU16stringAsSqlWChar(catalog),
                          catalog.empty() ? 0 : SQL_NTS,
                          schema.empty() ? nullptr : reinterpretU16stringAsSqlWChar(schema),
                          schema.empty() ? 0 : SQL_NTS,
                          table.empty() ? nullptr : reinterpretU16stringAsSqlWChar(table),
                          table.empty() ? 0 : SQL_NTS,
                          column.empty() ? nullptr : reinterpretU16stringAsSqlWChar(column),
                          column.empty() ? 0 : SQL_NTS);
}

// Helper function to check for driver errors
ErrorInfo SQLCheckError_Wrap(SQLSMALLINT handleType, SqlHandlePtr handle, SQLRETURN retcode) {
    PERF_TIMER("SQLCheckError_Wrap");
    LOG("SQLCheckError: Checking ODBC errors - handleType=%d, retcode=%d", handleType, retcode);
    if (retcode != SQL_INVALID_HANDLE && !SQL_SUCCEEDED(retcode) && !SQLGetDiagRec_ptr) {
        LOG("SQLCheckError: SQLGetDiagRec function pointer not initialized, loading driver");
        DriverLoader::getInstance().loadDriver();
    }
    return SQLReadError(handleType, handle ? handle->get() : nullptr, retcode);
}

ErrorInfo SQLReadError(SQLSMALLINT handleType, SQLHANDLE rawHandle, SQLRETURN retcode,
                       SQLSMALLINT record) {
    ErrorInfo errorInfo;
    if (retcode == SQL_INVALID_HANDLE || !rawHandle) {
        errorInfo.ddbcErrorMsg = "Invalid handle!";
        return errorInfo;
    }
    if (!SQL_SUCCEEDED(retcode)) {
        if (!SQLGetDiagRec_ptr) {
            ThrowStdException("SQLGetDiagRec function pointer not initialized");
        }

        SQLWCHAR sqlState[6], message[SQL_MAX_MESSAGE_LENGTH_SQLSERVER];
        SQLINTEGER nativeError;
        SQLSMALLINT messageLen;

        SQLRETURN diagReturn =
            SQLGetDiagRec_ptr(handleType, rawHandle, record, sqlState, &nativeError, message,
                              SQL_MAX_MESSAGE_LENGTH_SQLSERVER, &messageLen);

        if (SQL_SUCCEEDED(diagReturn)) {
            std::u16string sqlStateUtf16 = dupeSqlWCharAsUtf16Le(sqlState, 5);
            std::u16string messageUtf16 = dupeSqlWCharAsUtf16Le(
                message, std::min(static_cast<size_t>(messageLen),
                                  static_cast<size_t>(SQL_MAX_MESSAGE_LENGTH_SQLSERVER - 1)));

            errorInfo.sqlState = utf16LeToUtf8Alloc(std::move(sqlStateUtf16));
            errorInfo.ddbcErrorMsg = utf16LeToUtf8Alloc(std::move(messageUtf16));
            errorInfo.nativeError = nativeError;
        }
    }
    return errorInfo;
}

static std::optional<bool> AppendDiagRecords(SQLHANDLE rawHandle, SQLSMALLINT handleType,
                                           py::handle records, bool internalTruncation = false) {
    bool hasTruncation = false;
    // Iterate through all available diagnostic records
    for (SQLSMALLINT recNumber = 1;; recNumber++) {
        SQLWCHAR sqlState[6] = {0};
        if (internalTruncation && SQLGetDiagField_ptr) {
            SQLRETURN stateReturn;
            {
                PERF_TIMER("AppendDiagRecords::SQLGetDiagField_call");
                stateReturn = SQLGetDiagField_ptr(handleType, rawHandle, recNumber,
                                                  SQL_DIAG_SQLSTATE, sqlState,
                                                  static_cast<SQLSMALLINT>(sizeof(sqlState)),
                                                  nullptr);
            }
            if (stateReturn == SQL_NO_DATA)
                break;
            // Skip only this continuation record, without retrieving its message text.
            if (stateReturn == SQL_SUCCESS && std::equal(sqlState, sqlState + 6, u"01004")) {
                hasTruncation = true;
                continue;
            }
            if (stateReturn != SQL_SUCCESS)
                LOG("AppendDiagRecords: SQLSTATE lookup returned %d; reading full record %d",
                    stateReturn, recNumber);
        }
        SQLWCHAR message[SQL_MAX_MESSAGE_LENGTH_SQLSERVER] = {0};
        SQLINTEGER nativeError = 0;
        SQLSMALLINT messageLen = 0;

        SQLRETURN diagReturn;
        {
            PERF_TIMER("AppendDiagRecords::SQLGetDiagRec_call");
            diagReturn = SQLGetDiagRec_ptr(handleType, rawHandle, recNumber, sqlState, &nativeError,
                                           message, SQL_MAX_MESSAGE_LENGTH_SQLSERVER, &messageLen);
        }

        if (diagReturn == SQL_NO_DATA)
            break;
        if (!SQL_SUCCEEDED(diagReturn))
            return std::nullopt;

        std::u16string sqlStateUtf16 = dupeSqlWCharAsUtf16Le(sqlState, 5);
        // A continuation/probe can also carry unrelated warnings; filter each record.
        if (sqlStateUtf16 == u"01004") {
            hasTruncation = true;
            if (internalTruncation)
                continue;
        }
        std::u16string messageUtf16 = dupeSqlWCharAsUtf16Le(
            message, std::min(static_cast<size_t>(messageLen),
                              static_cast<size_t>(SQL_MAX_MESSAGE_LENGTH_SQLSERVER - 1)));

        std::string stateStr = utf16LeToUtf8Alloc(std::move(sqlStateUtf16));
        std::string msgStr = utf16LeToUtf8Alloc(std::move(messageUtf16));

        // Format the state string
        std::string stateWithError = "[" + stateStr + "] (" + std::to_string(nativeError) + ")";

        // Create the tuple with converted strings
        py::tuple record = py::make_tuple(py::str(stateWithError), py::str(msgStr));
        if (PyList_Append(records.ptr(), record.ptr()) < 0)
            throw py::error_already_set();
    }
    return hasTruncation;
}

py::list SQLGetAllDiagRecords(SqlHandlePtr handle) {
    PERF_TIMER("SQLGetAllDiagRecords");
    LOG("SQLGetAllDiagRecords: Retrieving all diagnostic records for handle "
        "%p, handleType=%d",
        (void*)handle->get(), handle->type());
    if (!SQLGetDiagRec_ptr) {
        LOG("SQLGetAllDiagRecords: SQLGetDiagRec function pointer not "
            "initialized, loading driver");
        DriverLoader::getInstance().loadDriver();
    }
    py::list records;
    AppendDiagRecords(handle->get(), handle->type(), records);
    return records;
}

static bool FetchDiagnosticsAreEmpty(SQLHSTMT hStmt) {
    if (!SQLGetDiagField_ptr)
        return false;
    // Diagnostic header reads preserve the originating records. An unsupported
    // or uncertain count must retain the original record enumeration.
    SQLINTEGER count = -1;
    SQLRETURN ret = SQLGetDiagField_ptr(SQL_HANDLE_STMT, hStmt, 0, SQL_DIAG_NUMBER,
                                       &count, 0, nullptr);
    return ret == SQL_SUCCESS && count == 0;
}

// Called only with the GIL held, immediately after the originating ODBC call.
static std::optional<bool> CaptureFetchDiagnostics(SQLHSTMT hStmt, SQLRETURN ret,
                                                  py::handle messages,
                                                  bool internalTruncation = false) {
    if ((ret == SQL_SUCCESS_WITH_INFO || ret == SQL_NO_DATA) && messages && !messages.is_none()) {
        if (FetchDiagnosticsAreEmpty(hStmt))
            return false;
        return AppendDiagRecords(hStmt, SQL_HANDLE_STMT, messages, internalTruncation);
    }
    return std::nullopt;
}

constexpr SQLLEN INVALID_FETCH_INDICATOR = std::numeric_limits<SQLLEN>::min();

static bool HasDataTruncationDiagnosticWithReader(SQLHSTMT hStmt,
                                                  SQLGetDiagRecFunc getDiagRec) {
    SQLWCHAR state[6] = {};
    SQLINTEGER nativeError = 0;
    SQLWCHAR message[SQL_MAX_MESSAGE_LENGTH] = {};
    SQLSMALLINT messageLength = 0;
    for (SQLSMALLINT record = 1;; ++record) {
        const SQLRETURN ret =
            getDiagRec(SQL_HANDLE_STMT, hStmt, record, state, &nativeError, message,
                       SQL_MAX_MESSAGE_LENGTH, &messageLength);
        if (ret == SQL_NO_DATA) return false;
        if (!SQL_SUCCEEDED(ret)) {
            ThrowStdException("Failed to read truncation diagnostics");
        }
        if (state[0] == '0' && state[1] == '1' && state[2] == '0' && state[3] == '0' &&
            state[4] == '4') {
            return true;
        }
    }
}

static bool HasDataTruncationDiagnostic(SQLHSTMT hStmt) {
    return HasDataTruncationDiagnosticWithReader(hStmt, SQLGetDiagRec_ptr);
}

inline void ValidateSqlVariantProbeIndicator(SQLLEN indicator) {
    if (indicator == INVALID_FETCH_INDICATOR) {
        ThrowStdException("Driver did not write the sql_variant probe indicator");
    }
}

inline void ValidateBoundFetchIndicator(SQLLEN dataLen, size_t fixedValueSize) {
    if (dataLen == SQL_NO_TOTAL) {
        if (fixedValueSize != 0) {
            ThrowStdException("Fixed-width data indicator cannot be SQL_NO_TOTAL");
        }
        return;
    }
    if (dataLen < 0 && dataLen != SQL_NULL_DATA) {
        ThrowStdException("Unexpected negative data length");
    }
    if (fixedValueSize != 0 && dataLen != SQL_NULL_DATA &&
        static_cast<uint64_t>(dataLen) != fixedValueSize) {
        ThrowStdException("Fixed-width data indicator does not match the bound buffer size");
    }
}

static void CheckFetchError(const SqlHandlePtr& handle, SQLRETURN ret) {
    if (ret < 0)
        py::module_::import("mssql_python.helpers")
            .attr("check_error")(SQL_HANDLE_STMT, handle, ret);
}

// Wrap SQLExecDirect
SQLRETURN SQLExecDirect_wrap(SqlHandlePtr StatementHandle, const std::u16string& Query) {
    if (StatementHandle) StatementHandle->checkArrayBindingIdle();
    PERF_TIMER("SQLExecDirect_wrap");
    StatementHandle->clearResult();
    LOG("SQLExecDirect: Executing query directly - statement_handle=%p, "
        "query_length=%zu chars",
        (void*)StatementHandle->get(), Query.length());
    if (!SQLExecDirect_ptr) {
        LOG("SQLExecDirect: Function pointer not initialized, loading driver");
        DriverLoader::getInstance().loadDriver();  // Load the driver
    }

    // Configure forward-only cursor
    if (StatementHandle && StatementHandle->get()) {
        ApplyForwardOnlyCursorAttrs(*StatementHandle, StatementHandle->get());
        // A direct execution has no parameters; drop any an earlier execute() left bound.
        if (StatementHandle->paramsBound) {
            SQLRETURN resetRc = ResetParamBindings(*StatementHandle, StatementHandle->get());
            if (!SQL_SUCCEEDED(resetRc))
                return resetRc;
        }
    }

    SQLWCHAR* queryPtr = reinterpretU16stringAsSqlWChar(Query);
    SQLRETURN ret;
    ret = CancellableCall(StatementHandle->get(), [&] {
        return SQLExecDirect_ptr(StatementHandle->get(), queryPtr, SQL_NTS);
    });
    if (!SQL_SUCCEEDED(ret)) {
        LOG("SQLExecDirect: Query execution failed - SQLRETURN=%d", ret);
    }
    return ret;
}

// Wrapper for SQLTables
SQLRETURN SQLTables_wrap(SqlHandlePtr StatementHandle, const std::u16string& catalog,
                         const std::u16string& schema, const std::u16string& table,
                         const std::u16string& tableType) {
    PERF_TIMER("SQLTables_wrap");
    StatementHandle->clearResult();
    if (!SQLTables_ptr) {
        LOG("SQLTables: Function pointer not initialized, loading driver");
        DriverLoader::getInstance().loadDriver();
    }

    SQLRETURN ret;
    {
        // Release the GIL during the blocking ODBC catalog call
        py::gil_scoped_release release;
        ret = SQLTables_ptr(StatementHandle->get(),
                            catalog.empty() ? nullptr : reinterpretU16stringAsSqlWChar(catalog),
                            catalog.empty() ? 0 : SQL_NTS,
                            schema.empty() ? nullptr : reinterpretU16stringAsSqlWChar(schema),
                            schema.empty() ? 0 : SQL_NTS,
                            table.empty() ? nullptr : reinterpretU16stringAsSqlWChar(table),
                            table.empty() ? 0 : SQL_NTS,
                            tableType.empty() ? nullptr : reinterpretU16stringAsSqlWChar(tableType),
                            tableType.empty() ? 0 : SQL_NTS);
    }

    LOG("SQLTables: Catalog metadata query %s - SQLRETURN=%d",
        SQL_SUCCEEDED(ret) ? "succeeded" : "failed", ret);

    return ret;
}

// ---------------------------------------------------------------------------
// SQLExecute_wrap — single C++ pipeline: DetectParamTypes → BindParameters → SQLExecute
// No ParamInfo objects cross the pybind11 boundary.
//
// Honors use_prepare: when true, uses SQLPrepare + SQLExecute (benefiting from
// plan reuse). When false but already prepared, reuses the existing plan.
// When false and not prepared, throws (matching slow path behavior).
// ---------------------------------------------------------------------------
SQLRETURN SQLExecute_wrap(const SqlHandlePtr statementHandle,
                          const std::u16string& query,
                          py::list params, const py::object& input_sizes, py::list is_stmt_prepared,
                          bool use_prepare, const py::dict& encoding_settings) {
    if (statementHandle) statementHandle->checkArrayBindingIdle();
    PERF_TIMER("SQLExecute_wrap");
    ValidateInputSizes(input_sizes.ptr());
    if (!statementHandle || !statementHandle->get()) {
        return SQL_INVALID_HANDLE;
    }

    statementHandle->clearResult();
    SQLHANDLE hStmt = statementHandle->get();

    // This codec only applies to parameters already typed as real SQL_C_CHAR (1).
    // Public text parameter detection uses SQL_C_WCHAR (-8), including the
    // Python layer's legacy SQL_C_CHAR alias. setencoding() does not change
    // paramCType and warns when the requested settings cannot be applied.
    std::string charEncoding = "utf-8";
    if (encoding_settings.contains("ctype") && encoding_settings.contains("encoding")) {
        int ctype = encoding_settings["ctype"].cast<int>();
        if (ctype == SQL_C_CHAR /* real ODBC value: 1 */) {
            charEncoding = encoding_settings["encoding"].cast<std::string>();
        }
    }

    // The cursor.py caller always passes a fresh `list(actual_params)` so this
    // function is free to mutate slots in place. Even so, every site below uses
    // PyList_SetItem (which decrefs the old slot before stealing the new ref),
    // so the function is safe regardless of who owns the list.

    // Run DetectParamTypes BEFORE SQLPrepare so that type-detection errors
    // (unsupported type, NaN Decimal, precision overflow) don't leave the
    // cursor in a half-prepared state.
    std::vector<ParamInfo> paramInfos =
        DetectParamTypes(params.ptr(), input_sizes.ptr(), charEncoding);

    RETCODE rc;
    bool already_prepared = is_stmt_prepared[0].cast<bool>();

    // Honor use_prepare flag (matching slow path behavior):
    // - use_prepare=true: prepare now (or reuse if same SQL already prepared)
    // - use_prepare=false + already prepared: reuse existing plan
    // - use_prepare=false + not prepared: error (cannot execute unprepared)
    if (!already_prepared) {
        if (use_prepare) {
            // Configure forward-only / read-only cursor (matches slow path
            // semantics). The DM rejects these once the statement is prepared.
            ApplyForwardOnlyCursorAttrs(*statementHandle, hStmt);
            // New SQL: earlier bindings belong to another statement text.
            rc = ResetParamBindings(*statementHandle, hStmt);
            if (!SQL_SUCCEEDED(rc))
                return rc;
            SQLWCHAR* queryPtr = reinterpretU16stringAsSqlWChar(query);
            rc = CancellableCall(hStmt, [&] {
                return SQLPrepare_ptr(hStmt, queryPtr, SQL_NTS);
            });
            if (!SQL_SUCCEEDED(rc)) return rc;
            statementHandle->clearDescribeCache();
            is_stmt_prepared[0] = py::bool_(true);
        } else {
            ThrowStdException("Cannot execute unprepared statement");
        }
    }

    const bool hasTvp = std::any_of(paramInfos.begin(), paramInfos.end(),
                                   [](const ParamInfo& info) { return info.isTVP; });
    std::vector<std::shared_ptr<void>> paramBuffers;
    try {
    rc = BindParameters(statementHandle, hStmt, params, paramInfos, paramBuffers, charEncoding,
                        /*reuseMatchingBindings=*/!hasTvp);
    if (!SQL_SUCCEEDED(rc)) ThrowParameterError(statementHandle, rc, "Binding parameters");
    // The APD now points only at paramBuffers. Keep them on the handle; the
    // previous execution's buffers are no longer referenced and are freed on return.
    statementHandle->boundParamBuffers.swap(paramBuffers);

    rc = CancellableCall(hStmt, [&] { return SQLExecute_ptr(hStmt); });

    // DAE (Data-At-Execution) loop: when BindParameters marks a param as DAE
    // (large str/bytes/binary), SQLExecute returns SQL_NEED_DATA. We must
    // stream the data via SQLParamData/SQLPutData before execution completes.
    // GIL is released around each ODBC call to match slow-path concurrency.
    if (rc == SQL_NEED_DATA) {
        SQLPOINTER paramToken = nullptr;
        auto putData = [&](SQLPOINTER data, SQLLEN len) {
            if (statementHandle->get() != hStmt || statementHandle->isImplicitlyFreed())
                throw std::runtime_error("Statement closed while producing parameter data");
            SQLRETURN result = CancellableCall(hStmt, [&] { return SQLPutData_ptr(hStmt, data, len); });
            if (!SQL_SUCCEEDED(result))
                ThrowParameterError(statementHandle, result,
                                "Sending parameter data (length " + std::to_string(len) + ")");
            return result;
        };
        while (true) {
            rc = CancellableCall(hStmt, [&] { return SQLParamData_ptr(hStmt, &paramToken); });
            if (rc != SQL_NEED_DATA) break;

            if (SendTableData(paramToken, paramInfos, putData, rc)) {
                if (!SQL_SUCCEEDED(rc)) ThrowParameterError(statementHandle, rc, "Sending TVP data");
                continue;
            }

            // The DAE token is the &paramInfos[i] we handed to SQLBindParameter as the
            // parameter value (see BindParameters), and paramInfos is sized up front and
            // never reallocated, so the token casts straight back to its ParamInfo instead
            // of scanning. Range-check it against the vector before trusting it, so a bogus
            // token throws rather than dereferencing arbitrary memory.
            const ParamInfo* matchedInfo = reinterpret_cast<const ParamInfo*>(paramToken);
            const ParamInfo* first = paramInfos.data();
            const ParamInfo* last = first + paramInfos.size();
            if (matchedInfo < first || matchedInfo >= last) {
                ThrowStdException("SQLExecute: unrecognized paramToken from SQLParamData");
            }
            rc = StreamDAEParameter(*matchedInfo, charEncoding, putData);
            if (!SQL_SUCCEEDED(rc)) return rc;
        }
        if (!SQL_SUCCEEDED(rc) && rc != SQL_NO_DATA)
            ThrowParameterError(statementHandle, rc, "Executing parameters");
    }

    if (!SQL_SUCCEEDED(rc) && rc != SQL_NO_DATA)
        ThrowParameterError(statementHandle, rc, "Executing parameters");

    SQLRETURN exec_rc = rc;
    // TVP descriptors point at per-execution row state. Scalar bindings keep
    // main's prepared-handle reuse; TVP bindings must be detached before return.
    if (hasTvp) {
        rc = ResetParamBindings(*statementHandle, hStmt);
        if (!SQL_SUCCEEDED(rc)) ThrowParameterError(statementHandle, rc, "Resetting parameters");
    }
    return exec_rc;
    } catch (...) {
        // Convert diagnostics to the original Python exception before cleanup
        // can overwrite them. Keep every buffer alive until NEED_DATA is left.
        if (statementHandle->get() == hStmt && !statementHandle->isImplicitlyFreed()) {
            SQLRETURN resetResult;
            {
                py::gil_scoped_release release;
                if (SQLCancel_ptr) SQLCancel_ptr(hStmt);
                resetResult = ResetParamBindings(*statementHandle, hStmt);
            }
            SQLRETURN freeResult = statementHandle->freeHandle();
            if (!SQL_SUCCEEDED(resetResult) && !SQL_SUCCEEDED(freeResult)) {
                auto retainedInfos = std::make_shared<std::vector<ParamInfo>>(std::move(paramInfos));
                auto& bound = statementHandle->boundParamBuffers;
                paramBuffers.insert(paramBuffers.end(), std::make_move_iterator(bound.begin()),
                                    std::make_move_iterator(bound.end()));
                bound.clear();
                paramBuffers.push_back(retainedInfos);
                statementHandle->retainFailedParameters(std::move(paramBuffers));
                // Bound tokens/indicators are native storage. Drop Python owners
                // with the GIL held, before retained storage can outlive Python.
                for (auto& info : *retainedInfos) {
                    info.dataPtr = py::object();
                    if (info.table) info.table->releasePythonState();
                }
            }
        }
        throw;
    }
}

SQLRETURN BindParameterArray(SqlHandle& handle, SQLHANDLE hStmt, const py::list& columnwise_params,
                             std::vector<ParamInfo>& paramInfos, size_t paramSetSize,
                             const std::string& charEncoding = "utf-8") {
    handle.checkArrayBindingIdle();
    struct BindingGuard {
        SqlHandle& handle;
        explicit BindingGuard(SqlHandle& handle) : handle(handle) {
            handle.arrayBindingAborted = false;
            handle.bindingParameterArray = true;
        }
        ~BindingGuard() { handle.bindingParameterArray = false; }
    } bindingGuard(handle);
    PERF_TIMER("BindParameterArray");
    LOG("BindParameterArray: Starting column-wise array binding - "
        "param_count=%zu, param_set_size=%zu",
        columnwise_params.size(), paramSetSize);
    if (columnwise_params.size() != paramInfos.size()) {
        ThrowStdException("Parameter count does not match parameter metadata count");
    }

    // ODBC can retain earlier columns even if converting a later column throws.
    auto& tempBuffers = handle.boundParamBuffers;
    auto retention = std::make_shared<FailedBindingBuffers>(
        std::vector<std::shared_ptr<void>>{});

    try {
        SQLRETURN describeRc = PreResolveUdtTypes(handle, hStmt, paramInfos);
        if (!SQL_SUCCEEDED(describeRc)) return describeRc;
        // GH-627: resolve unknown NULL array param SQL types before binding any param.
        describeRc = PreResolveUnknownNullTypes(handle, hStmt, paramInfos);
        if (!SQL_SUCCEEDED(describeRc))
            return describeRc;
        handle.arrayBindingRetention = retention;
        size_t reservedParameterBytes = 0;
        for (const ParamInfo& info : paramInfos) {
            ReserveNativeParameterBytes(reservedParameterBytes, paramSetSize,
                                        ParameterArrayElementSize(info));
            ReserveNativeParameterBytes(reservedParameterBytes, paramSetSize, sizeof(SQLLEN));
        }
        // Array bindings are never reused by execute().
        handle.boundParamSignature.clear();
        handle.paramsBound = true;
        for (int paramIndex = 0; paramIndex < columnwise_params.size(); ++paramIndex) {
            const py::list& columnValues = columnwise_params[paramIndex].cast<py::list>();
            ParamInfo& info = paramInfos[paramIndex];
            const SQLULEN bufferSize = std::max(info.columnSize, info.arrayBufferSize);
            LOG("BindParameterArray: Processing param_index=%d, C_type=%d, "
                "SQL_type=%d, column_size=%zu, decimal_digits=%d",
                paramIndex, info.paramCType, info.paramSQLType, info.columnSize,
                info.decimalDigits);
            if (columnValues.size() != paramSetSize) {
                LOG("BindParameterArray: Size mismatch - param_index=%d, "
                    "expected=%zu, actual=%zu",
                    paramIndex, paramSetSize, columnValues.size());
                ThrowStdException("Column " + std::to_string(paramIndex) + " has mismatched size.");
            }
            void* dataPtr = nullptr;
            SQLLEN* strLenOrIndArray = nullptr;
            SQLLEN bufferLength = 0;
            switch (info.paramCType) {
                case SQL_C_SS_VECTOR: {
                    size_t dimensions = 0;
                    int subtype = info.decimalDigits;
                    for (auto item : columnValues) {
                        if (!item.is_none()) {
                            dimensions = item.attr("dimensions").cast<size_t>();
                            subtype = item.attr("base_type").cast<std::string>() == "float16" ? 1 : 0;
                            break;
                        }
                    }
                    if (dimensions == 0) {
                        if (info.columnSize < sizeof(SQL_SS_VECTOR_STRUCT))
                            throw std::logic_error("Internal error: missing metadata for an all-NULL vector array");
                        dimensions = (info.columnSize - sizeof(SQL_SS_VECTOR_STRUCT)) / sizeof(float);
                    }
                    ValidateVectorShape(dimensions, subtype);
                    if (info.columnSize != VectorBufferSize(dimensions) ||
                        info.decimalDigits != subtype)
                        throw py::value_error("Vector array must match its declared dimensions and subtype");
                    auto structs = AllocateParamBufferArray<SQL_SS_VECTOR_STRUCT>(
                        tempBuffers, paramSetSize);
                    strLenOrIndArray = AllocateParamBufferArray<SQLLEN>(tempBuffers, paramSetSize);
                    for (size_t i = 0; i < paramSetSize; ++i) {
                        auto binding = columnValues[i].is_none()
                            ? std::make_shared<VectorBinding>(dimensions, subtype)
                            : std::make_shared<VectorBinding>(columnValues[i]);
                        if (binding->value.dimension != dimensions || binding->value.type != subtype)
                            throw py::value_error("Vector array dimensions and subtype must agree");
                        structs[i] = binding->value;
                        strLenOrIndArray[i] = binding->indicator;
                        tempBuffers.push_back(binding);
                    }
                    dataPtr = structs;
                    bufferLength = static_cast<SQLLEN>(VectorBufferSize(dimensions));
                    info.columnSize = static_cast<SQLULEN>(bufferLength);
                    info.decimalDigits = static_cast<SQLSMALLINT>(subtype);
                    break;
                }
                case SQL_C_LONG: {
                    LOG("BindParameterArray: Binding SQL_C_LONG array - "
                        "param_index=%d, count=%zu",
                        paramIndex, paramSetSize);
                    int* dataArray = AllocateParamBufferArray<int>(tempBuffers, paramSetSize);
                    strLenOrIndArray = AllocateParamBufferArray<SQLLEN>(tempBuffers, paramSetSize);
                    for (size_t i = 0; i < paramSetSize; ++i) {
                        if (columnValues[i].is_none()) {
                            dataArray[i] = 0;
                            strLenOrIndArray[i] = SQL_NULL_DATA;
                        } else {
                            dataArray[i] = columnValues[i].cast<int>();
                            strLenOrIndArray[i] = 0;
                        }
                    }
                    LOG("BindParameterArray: SQL_C_LONG bound - param_index=%d", paramIndex);
                    dataPtr = dataArray;
                    break;
                }
                case SQL_C_DOUBLE: {
                    LOG("BindParameterArray: Binding SQL_C_DOUBLE array - "
                        "param_index=%d, count=%zu",
                        paramIndex, paramSetSize);
                    double* dataArray = AllocateParamBufferArray<double>(tempBuffers, paramSetSize);
                    strLenOrIndArray = AllocateParamBufferArray<SQLLEN>(tempBuffers, paramSetSize);
                    for (size_t i = 0; i < paramSetSize; ++i) {
                        if (columnValues[i].is_none()) {
                            dataArray[i] = 0;
                            strLenOrIndArray[i] = SQL_NULL_DATA;
                        } else {
                            dataArray[i] = columnValues[i].cast<double>();
                            strLenOrIndArray[i] = 0;
                        }
                    }
                    LOG("BindParameterArray: SQL_C_DOUBLE bound - "
                        "param_index=%d",
                        paramIndex);
                    dataPtr = dataArray;
                    break;
                }
                case SQL_C_WCHAR: {
                    LOG("BindParameterArray: Binding SQL_C_WCHAR array - "
                        "param_index=%d, count=%zu, column_size=%zu",
                        paramIndex, paramSetSize, info.columnSize);
                    const size_t elementWidth = CheckedAddSize(
                        bufferSize, 1, "Wide-character parameter size is too large");
                    const size_t bufferBytes = CheckedMultiplySize(
                        elementWidth, sizeof(SQLWCHAR),
                        "Wide-character parameter length is too large");
                    if (bufferBytes > static_cast<size_t>(std::numeric_limits<SQLLEN>::max())) {
                        ThrowStdException("Wide-character parameter length is too large");
                    }
                    SQLWCHAR* wcharArray = AllocateParamBufferArray<SQLWCHAR>(
                        tempBuffers,
                        CheckedMultiplySize(paramSetSize, elementWidth,
                                            "Wide-character parameter buffer is too large"));
                    strLenOrIndArray = AllocateParamBufferArray<SQLLEN>(tempBuffers, paramSetSize);
                    for (size_t i = 0; i < paramSetSize; ++i) {
                        if (columnValues[i].is_none()) {
                            strLenOrIndArray[i] = SQL_NULL_DATA;
                            std::memset(wcharArray + i * (bufferSize + 1), 0,
                                        (bufferSize + 1) * sizeof(SQLWCHAR));
                        } else {
                            if (!py::isinstance<py::str>(columnValues[i])) {
                                ThrowStdException(
                                    MakeParamMismatchErrorStr(info.paramCType, paramIndex));
                            }
                            if (static_cast<size_t>(
                                    PyUnicode_GET_LENGTH(columnValues[i].ptr())) >
                                bufferSize) {
                                ThrowStdException("Input string exceeds allowed column size "
                                                  "at parameter index " +
                                                  std::to_string(paramIndex));
                            }
                            std::u16string text = columnValues[i].cast<std::u16string>();
                            const size_t wcharLength = text.size();
                            if (wcharLength > bufferSize) {
                                ThrowStdException("Input string exceeds allowed column size "
                                                  "at parameter index " +
                                                  std::to_string(paramIndex));
                            }
                            SQLWCHAR* destination = wcharArray + i * elementWidth;
                            std::copy_n(text.data(), wcharLength, destination);
                            destination[wcharLength] = 0;
                            strLenOrIndArray[i] =
                                static_cast<SQLLEN>(wcharLength * sizeof(SQLWCHAR));
                        }
                    }
                    LOG("BindParameterArray: SQL_C_WCHAR bound - "
                        "param_index=%d",
                        paramIndex);
                    dataPtr = wcharArray;
                    bufferLength = static_cast<SQLLEN>(bufferBytes);
                    break;
                }
                case SQL_C_TINYINT:
                case SQL_C_UTINYINT: {
                    LOG("BindParameterArray: Binding SQL_C_TINYINT/UTINYINT "
                        "array - param_index=%d, count=%zu",
                        paramIndex, paramSetSize);
                    unsigned char* dataArray =
                        AllocateParamBufferArray<unsigned char>(tempBuffers, paramSetSize);
                    strLenOrIndArray = AllocateParamBufferArray<SQLLEN>(tempBuffers, paramSetSize);
                    for (size_t i = 0; i < paramSetSize; ++i) {
                        if (columnValues[i].is_none()) {
                            dataArray[i] = 0;
                            strLenOrIndArray[i] = SQL_NULL_DATA;
                        } else {
                            int intVal = columnValues[i].cast<int>();
                            if (intVal < 0 || intVal > 255) {
                                LOG("BindParameterArray: TINYINT value out of "
                                    "range - param_index=%d, row=%zu, value=%d",
                                    paramIndex, i, intVal);
                                ThrowStdException("UTINYINT value out of range at rowIndex " +
                                                  std::to_string(i));
                            }
                            dataArray[i] = static_cast<unsigned char>(intVal);
                            strLenOrIndArray[i] = 0;
                        }
                    }
                    LOG("BindParameterArray: SQL_C_TINYINT bound - "
                        "param_index=%d",
                        paramIndex);
                    dataPtr = dataArray;
                    bufferLength = sizeof(unsigned char);
                    break;
                }
                case SQL_C_SHORT: {
                    LOG("BindParameterArray: Binding SQL_C_SHORT array - "
                        "param_index=%d, count=%zu",
                        paramIndex, paramSetSize);
                    short* dataArray = AllocateParamBufferArray<short>(tempBuffers, paramSetSize);
                    strLenOrIndArray = AllocateParamBufferArray<SQLLEN>(tempBuffers, paramSetSize);
                    for (size_t i = 0; i < paramSetSize; ++i) {
                        if (columnValues[i].is_none()) {
                            dataArray[i] = 0;
                            strLenOrIndArray[i] = SQL_NULL_DATA;
                        } else {
                            int intVal = columnValues[i].cast<int>();
                            if (intVal < std::numeric_limits<short>::min() ||
                                intVal > std::numeric_limits<short>::max()) {
                                LOG("BindParameterArray: SHORT value out of "
                                    "range - param_index=%d, row=%zu, value=%d",
                                    paramIndex, i, intVal);
                                ThrowStdException("SHORT value out of range at rowIndex " +
                                                  std::to_string(i));
                            }
                            dataArray[i] = static_cast<short>(intVal);
                            strLenOrIndArray[i] = 0;
                        }
                    }
                    LOG("BindParameterArray: SQL_C_SHORT bound - "
                        "param_index=%d",
                        paramIndex);
                    dataPtr = dataArray;
                    bufferLength = sizeof(short);
                    break;
                }
                case SQL_C_CHAR:
                case SQL_C_BINARY: {
                    LOG("BindParameterArray: Binding SQL_C_CHAR/BINARY array - "
                        "param_index=%d, count=%zu, column_size=%zu, encoding='%s'",
                        paramIndex, paramSetSize, info.columnSize, charEncoding.c_str());
                    const size_t elementWidth = CheckedAddSize(
                        bufferSize, 1, "Character parameter size is too large");
                    if (elementWidth > static_cast<size_t>(std::numeric_limits<SQLLEN>::max())) {
                        ThrowStdException("Character parameter length is too large");
                    }
                    char* charArray = AllocateParamBufferArray<char>(
                        tempBuffers,
                        CheckedMultiplySize(paramSetSize, elementWidth,
                                            "Character parameter buffer is too large"));
                    strLenOrIndArray = AllocateParamBufferArray<SQLLEN>(tempBuffers, paramSetSize);
                    for (size_t i = 0; i < paramSetSize; ++i) {
                        if (columnValues[i].is_none()) {
                            strLenOrIndArray[i] = SQL_NULL_DATA;
                            std::memset(charArray + i * (bufferSize + 1), 0,
                                        bufferSize + 1);
                        } else {
                            if (info.paramCType == SQL_C_BINARY &&
                                !py::isinstance<py::bytes>(columnValues[i]) &&
                                !py::isinstance<py::bytearray>(columnValues[i])) {
                                ThrowStdException(MakeParamMismatchErrorStr(info.paramCType,
                                                                            paramIndex));
                            }
                            py::object encoded;
                            char* encodedData = nullptr;
                            Py_ssize_t encodedSize = 0;
                            if (py::isinstance<py::str>(columnValues[i])) {
                                // Use Python's codec system to encode the string with specified
                                // encoding
                                try {
                                    encoded =
                                        EncodeUnicodeValue(columnValues[i].ptr(), charEncoding);
                                    if (PyBytes_AsStringAndSize(encoded.ptr(), &encodedData,
                                                                &encodedSize) != 0) {
                                        throw py::error_already_set();
                                    }
                                    LOG("BindParameterArray: param[%d] row[%zu] SQL_C_CHAR - "
                                        "Encoded with '%s', "
                                        "size=%zu bytes",
                                        paramIndex, i, charEncoding.c_str(),
                                        static_cast<size_t>(encodedSize));
                                } catch (const py::error_already_set& e) {
                                    LOG_ERROR("BindParameterArray: param[%d] row[%zu] SQL_C_CHAR - "
                                              "Failed to encode "
                                              "with '%s': %s",
                                              paramIndex, i, charEncoding.c_str(), e.what());
                                    throw std::runtime_error(
                                        std::string("Failed to encode parameter ") +
                                        std::to_string(paramIndex) + " row " + std::to_string(i) +
                                        " with encoding '" + charEncoding + "': " + e.what());
                                }
                            } else if (py::isinstance<py::bytes>(columnValues[i])) {
                                encoded = py::reinterpret_borrow<py::object>(columnValues[i]);
                                if (PyBytes_AsStringAndSize(encoded.ptr(), &encodedData,
                                                            &encodedSize) != 0) {
                                    throw py::error_already_set();
                                }
                            } else if (py::isinstance<py::bytearray>(columnValues[i])) {
                                encodedData = PyByteArray_AsString(columnValues[i].ptr());
                                encodedSize = PyByteArray_Size(columnValues[i].ptr());
                                if (encodedData == nullptr || encodedSize < 0) {
                                    throw py::error_already_set();
                                }
                            } else {
                                ThrowStdException(
                                    MakeParamMismatchErrorStr(info.paramCType, paramIndex));
                            }

                            const size_t dataSize = static_cast<size_t>(encodedSize);
                            if (dataSize > bufferSize) {
                                LOG("BindParameterArray: String/binary too "
                                    "long - param_index=%d, row=%zu, size=%zu, "
                                    "max=%zu",
                                    paramIndex, i, dataSize, info.columnSize);
                                ThrowStdException("Input exceeds column size at index " +
                                                  std::to_string(i));
                            }
                            std::copy_n(encodedData, dataSize, charArray + i * elementWidth);
                            strLenOrIndArray[i] = static_cast<SQLLEN>(dataSize);
                        }
                    }
                    LOG("BindParameterArray: SQL_C_CHAR/BINARY bound - "
                        "param_index=%d",
                        paramIndex);
                    dataPtr = charArray;
                    bufferLength = static_cast<SQLLEN>(elementWidth);
                    break;
                }
                case SQL_C_BIT: {
                    LOG("BindParameterArray: Binding SQL_C_BIT array - "
                        "param_index=%d, count=%zu",
                        paramIndex, paramSetSize);
                    char* boolArray = AllocateParamBufferArray<char>(tempBuffers, paramSetSize);
                    strLenOrIndArray = AllocateParamBufferArray<SQLLEN>(tempBuffers, paramSetSize);
                    for (size_t i = 0; i < paramSetSize; ++i) {
                        if (columnValues[i].is_none()) {
                            boolArray[i] = 0;
                            strLenOrIndArray[i] = SQL_NULL_DATA;
                        } else {
                            bool val = columnValues[i].cast<bool>();
                            boolArray[i] = val ? 1 : 0;
                            strLenOrIndArray[i] = 0;
                        }
                    }
                    LOG("BindParameterArray: SQL_C_BIT bound - param_index=%d", paramIndex);
                    dataPtr = boolArray;
                    bufferLength = sizeof(char);
                    break;
                }
                case SQL_C_STINYINT:
                case SQL_C_USHORT: {
                    LOG("BindParameterArray: Binding SQL_C_USHORT/STINYINT "
                        "array - param_index=%d, count=%zu",
                        paramIndex, paramSetSize);
                    unsigned short* dataArray =
                        AllocateParamBufferArray<unsigned short>(tempBuffers, paramSetSize);
                    strLenOrIndArray = AllocateParamBufferArray<SQLLEN>(tempBuffers, paramSetSize);
                    for (size_t i = 0; i < paramSetSize; ++i) {
                        if (columnValues[i].is_none()) {
                            strLenOrIndArray[i] = SQL_NULL_DATA;
                            dataArray[i] = 0;
                        } else {
                            dataArray[i] = columnValues[i].cast<unsigned short>();
                            strLenOrIndArray[i] = 0;
                        }
                    }
                    LOG("BindParameterArray: SQL_C_USHORT bound - "
                        "param_index=%d",
                        paramIndex);
                    dataPtr = dataArray;
                    bufferLength = sizeof(unsigned short);
                    break;
                }
                case SQL_C_SBIGINT:
                case SQL_C_SLONG:
                case SQL_C_UBIGINT:
                case SQL_C_ULONG: {
                    LOG("BindParameterArray: Binding SQL_C_BIGINT array - "
                        "param_index=%d, count=%zu",
                        paramIndex, paramSetSize);
                    int64_t* dataArray =
                        AllocateParamBufferArray<int64_t>(tempBuffers, paramSetSize);
                    strLenOrIndArray = AllocateParamBufferArray<SQLLEN>(tempBuffers, paramSetSize);
                    for (size_t i = 0; i < paramSetSize; ++i) {
                        if (columnValues[i].is_none()) {
                            strLenOrIndArray[i] = SQL_NULL_DATA;
                            dataArray[i] = 0;
                        } else {
                            dataArray[i] = columnValues[i].cast<int64_t>();
                            strLenOrIndArray[i] = 0;
                        }
                    }
                    LOG("BindParameterArray: SQL_C_BIGINT bound - "
                        "param_index=%d",
                        paramIndex);
                    dataPtr = dataArray;
                    bufferLength = sizeof(int64_t);
                    break;
                }
                case SQL_C_FLOAT: {
                    LOG("BindParameterArray: Binding SQL_C_FLOAT array - "
                        "param_index=%d, count=%zu",
                        paramIndex, paramSetSize);
                    float* dataArray = AllocateParamBufferArray<float>(tempBuffers, paramSetSize);
                    strLenOrIndArray = AllocateParamBufferArray<SQLLEN>(tempBuffers, paramSetSize);
                    for (size_t i = 0; i < paramSetSize; ++i) {
                        if (columnValues[i].is_none()) {
                            strLenOrIndArray[i] = SQL_NULL_DATA;
                            dataArray[i] = 0.0f;
                        } else {
                            dataArray[i] = columnValues[i].cast<float>();
                            strLenOrIndArray[i] = 0;
                        }
                    }
                    LOG("BindParameterArray: SQL_C_FLOAT bound - "
                        "param_index=%d",
                        paramIndex);
                    dataPtr = dataArray;
                    bufferLength = sizeof(float);
                    break;
                }
                case SQL_C_TYPE_DATE: {
                    LOG("BindParameterArray: Binding SQL_C_TYPE_DATE array - "
                        "param_index=%d, count=%zu",
                        paramIndex, paramSetSize);
                    SQL_DATE_STRUCT* dateArray =
                        AllocateParamBufferArray<SQL_DATE_STRUCT>(tempBuffers, paramSetSize);
                    strLenOrIndArray = AllocateParamBufferArray<SQLLEN>(tempBuffers, paramSetSize);
                    for (size_t i = 0; i < paramSetSize; ++i) {
                        if (columnValues[i].is_none()) {
                            strLenOrIndArray[i] = SQL_NULL_DATA;
                            std::memset(&dateArray[i], 0, sizeof(SQL_DATE_STRUCT));
                        } else {
                            py::object dateObj = columnValues[i];
                            dateArray[i].year = dateObj.attr("year").cast<SQLSMALLINT>();
                            dateArray[i].month = dateObj.attr("month").cast<SQLUSMALLINT>();
                            dateArray[i].day = dateObj.attr("day").cast<SQLUSMALLINT>();
                            strLenOrIndArray[i] = 0;
                        }
                    }
                    LOG("BindParameterArray: SQL_C_TYPE_DATE bound - "
                        "param_index=%d",
                        paramIndex);
                    dataPtr = dateArray;
                    bufferLength = sizeof(SQL_DATE_STRUCT);
                    break;
                }
                case SQL_C_TYPE_TIME: {
                    LOG("BindParameterArray: Binding SQL_C_TYPE_TIME array - "
                        "param_index=%d, count=%zu",
                        paramIndex, paramSetSize);
                    SQL_TIME_STRUCT* timeArray =
                        AllocateParamBufferArray<SQL_TIME_STRUCT>(tempBuffers, paramSetSize);
                    strLenOrIndArray = AllocateParamBufferArray<SQLLEN>(tempBuffers, paramSetSize);
                    for (size_t i = 0; i < paramSetSize; ++i) {
                        if (columnValues[i].is_none()) {
                            strLenOrIndArray[i] = SQL_NULL_DATA;
                            std::memset(&timeArray[i], 0, sizeof(SQL_TIME_STRUCT));
                        } else {
                            py::object timeObj = columnValues[i];
                            timeArray[i].hour = timeObj.attr("hour").cast<SQLUSMALLINT>();
                            timeArray[i].minute = timeObj.attr("minute").cast<SQLUSMALLINT>();
                            timeArray[i].second = timeObj.attr("second").cast<SQLUSMALLINT>();
                            strLenOrIndArray[i] = 0;
                        }
                    }
                    LOG("BindParameterArray: SQL_C_TYPE_TIME bound - "
                        "param_index=%d",
                        paramIndex);
                    dataPtr = timeArray;
                    bufferLength = sizeof(SQL_TIME_STRUCT);
                    break;
                }
                case SQL_C_TYPE_TIMESTAMP: {
                    LOG("BindParameterArray: Binding SQL_C_TYPE_TIMESTAMP "
                        "array - param_index=%d, count=%zu",
                        paramIndex, paramSetSize);
                    SQL_TIMESTAMP_STRUCT* tsArray =
                        AllocateParamBufferArray<SQL_TIMESTAMP_STRUCT>(tempBuffers, paramSetSize);
                    strLenOrIndArray = AllocateParamBufferArray<SQLLEN>(tempBuffers, paramSetSize);
                    for (size_t i = 0; i < paramSetSize; ++i) {
                        if (columnValues[i].is_none()) {
                            strLenOrIndArray[i] = SQL_NULL_DATA;
                            std::memset(&tsArray[i], 0, sizeof(SQL_TIMESTAMP_STRUCT));
                        } else {
                            py::object dtObj = columnValues[i];
                            tsArray[i].year = dtObj.attr("year").cast<SQLSMALLINT>();
                            tsArray[i].month = dtObj.attr("month").cast<SQLUSMALLINT>();
                            tsArray[i].day = dtObj.attr("day").cast<SQLUSMALLINT>();
                            tsArray[i].hour = dtObj.attr("hour").cast<SQLUSMALLINT>();
                            tsArray[i].minute = dtObj.attr("minute").cast<SQLUSMALLINT>();
                            tsArray[i].second = dtObj.attr("second").cast<SQLUSMALLINT>();
                            tsArray[i].fraction = static_cast<SQLUINTEGER>(
                                dtObj.attr("microsecond").cast<int>() * 1000);  // µs to ns
                            strLenOrIndArray[i] = 0;
                        }
                    }
                    LOG("BindParameterArray: SQL_C_TYPE_TIMESTAMP bound - "
                        "param_index=%d",
                        paramIndex);
                    dataPtr = tsArray;
                    bufferLength = sizeof(SQL_TIMESTAMP_STRUCT);
                    break;
                }
                case SQL_C_SS_TIMESTAMPOFFSET: {
                    LOG("BindParameterArray: Binding SQL_C_SS_TIMESTAMPOFFSET "
                        "array - param_index=%d, count=%zu",
                        paramIndex, paramSetSize);
                    DateTimeOffset* dtoArray =
                        AllocateParamBufferArray<DateTimeOffset>(tempBuffers, paramSetSize);
                    strLenOrIndArray = AllocateParamBufferArray<SQLLEN>(tempBuffers, paramSetSize);

                    py::object datetimeType = PyTypeCache::get_datetime_class_obj();

                    for (size_t i = 0; i < paramSetSize; ++i) {
                        const py::handle& param = columnValues[i];

                        if (param.is_none()) {
                            std::memset(&dtoArray[i], 0, sizeof(DateTimeOffset));
                            strLenOrIndArray[i] = SQL_NULL_DATA;
                        } else {
                            if (!py::isinstance(param, datetimeType)) {
                                ThrowStdException(
                                    MakeParamMismatchErrorStr(info.paramCType, paramIndex));
                            }

                            py::object tzinfo = param.attr("tzinfo");
                            if (tzinfo.is_none()) {
                                ThrowStdException("Datetime object must have tzinfo for "
                                                  "SQL_C_SS_TIMESTAMPOFFSET at paramIndex " +
                                                  std::to_string(paramIndex));
                            }

                            // Populate the C++ struct directly from the Python
                            // datetime object.
                            dtoArray[i].year =
                                static_cast<SQLSMALLINT>(param.attr("year").cast<int>());
                            dtoArray[i].month =
                                static_cast<SQLUSMALLINT>(param.attr("month").cast<int>());
                            dtoArray[i].day =
                                static_cast<SQLUSMALLINT>(param.attr("day").cast<int>());
                            dtoArray[i].hour =
                                static_cast<SQLUSMALLINT>(param.attr("hour").cast<int>());
                            dtoArray[i].minute =
                                static_cast<SQLUSMALLINT>(param.attr("minute").cast<int>());
                            dtoArray[i].second =
                                static_cast<SQLUSMALLINT>(param.attr("second").cast<int>());
                            // SQL server supports in ns, but python datetime
                            // supports in µs
                            dtoArray[i].fraction = static_cast<SQLUINTEGER>(
                                param.attr("microsecond").cast<int>() * 1000);

                            // Compute and preserve the original UTC offset.
                            py::object utcoffset = tzinfo.attr("utcoffset")(param);
                            int total_seconds =
                                static_cast<int>(utcoffset.attr("total_seconds")().cast<double>());
                            std::div_t div_result = std::div(total_seconds, 3600);
                            dtoArray[i].timezone_hour = static_cast<SQLSMALLINT>(div_result.quot);
                            dtoArray[i].timezone_minute =
                                static_cast<SQLSMALLINT>(div(div_result.rem, 60).quot);

                            strLenOrIndArray[i] = sizeof(DateTimeOffset);
                        }
                    }
                    LOG("BindParameterArray: SQL_C_SS_TIMESTAMPOFFSET bound - "
                        "param_index=%d",
                        paramIndex);
                    dataPtr = dtoArray;
                    bufferLength = sizeof(DateTimeOffset);
                    break;
                }
                case SQL_C_NUMERIC: {
                    LOG("BindParameterArray: Binding SQL_C_NUMERIC array - "
                        "param_index=%d, count=%zu",
                        paramIndex, paramSetSize);
                    SQL_NUMERIC_STRUCT* numericArray =
                        AllocateParamBufferArray<SQL_NUMERIC_STRUCT>(tempBuffers, paramSetSize);
                    strLenOrIndArray = AllocateParamBufferArray<SQLLEN>(tempBuffers, paramSetSize);
                    for (size_t i = 0; i < paramSetSize; ++i) {
                        const py::handle& element = columnValues[i];
                        if (element.is_none()) {
                            strLenOrIndArray[i] = SQL_NULL_DATA;
                            std::memset(&numericArray[i], 0, sizeof(SQL_NUMERIC_STRUCT));
                            continue;
                        }
                        if (!py::isinstance<NumericData>(element)) {
                            LOG("BindParameterArray: NUMERIC type mismatch - "
                                "param_index=%d, row=%zu",
                                paramIndex, i);
                            throw std::runtime_error(
                                MakeParamMismatchErrorStr(info.paramCType, paramIndex));
                        }
                        NumericData decimalParam = element.cast<NumericData>();
                        LOG("BindParameterArray: NUMERIC value - "
                            "param_index=%d, row=%zu, precision=%d, scale=%d, "
                            "sign=%d",
                            paramIndex, i, decimalParam.precision, decimalParam.scale,
                            decimalParam.sign);
                        SQL_NUMERIC_STRUCT& target = numericArray[i];
                        std::memset(&target, 0, sizeof(SQL_NUMERIC_STRUCT));
                        target.precision = decimalParam.precision;
                        target.scale = decimalParam.scale;
                        target.sign = decimalParam.sign;
                        size_t copyLen = std::min(decimalParam.val.size(), sizeof(target.val));
                        if (copyLen > 0) {
                            std::memcpy(target.val, decimalParam.val.data(), copyLen);
                        }
                        strLenOrIndArray[i] = sizeof(SQL_NUMERIC_STRUCT);
                    }
                    LOG("BindParameterArray: SQL_C_NUMERIC bound - "
                        "param_index=%d",
                        paramIndex);
                    dataPtr = numericArray;
                    bufferLength = sizeof(SQL_NUMERIC_STRUCT);
                    break;
                }
                case SQL_C_GUID: {
                    LOG("BindParameterArray: Binding SQL_C_GUID array - "
                        "param_index=%d, count=%zu",
                        paramIndex, paramSetSize);
                    SQLGUID* guidArray =
                        AllocateParamBufferArray<SQLGUID>(tempBuffers, paramSetSize);
                    strLenOrIndArray = AllocateParamBufferArray<SQLLEN>(tempBuffers, paramSetSize);

                    // Get cached UUID class from module-level helper
                    // This avoids static object destruction issues during
                    // Python finalization
                    py::object uuid_class = PyTypeCache::get_uuid_class_obj();
                    // Get cached UUID class

                    for (size_t i = 0; i < paramSetSize; ++i) {
                        const py::handle& element = columnValues[i];
                        std::array<unsigned char, 16> uuid_bytes;
                        if (element.is_none()) {
                            std::memset(&guidArray[i], 0, sizeof(SQLGUID));
                            strLenOrIndArray[i] = SQL_NULL_DATA;
                            continue;
                        } else if (py::isinstance<py::bytes>(element) ||
                                   py::isinstance(element, uuid_class)) {
                            py::bytes b = py::isinstance<py::bytes>(element)
                                              ? element.cast<py::bytes>()
                                              : element.attr("bytes_le").cast<py::bytes>();
                            if (PyBytes_GET_SIZE(b.ptr()) != 16) {
                                LOG("BindParameterArray: GUID bytes wrong "
                                    "length - param_index=%d, row=%zu, "
                                    "length=%lld",
                                    paramIndex, i,
                                    static_cast<long long>(PyBytes_GET_SIZE(b.ptr())));
                                ThrowStdException("UUID binary data must be "
                                                  "exactly 16 bytes long.");
                            }
                            std::memcpy(uuid_bytes.data(), PyBytes_AS_STRING(b.ptr()), 16);
                        } else {
                            LOG("BindParameterArray: GUID type mismatch - "
                                "param_index=%d, row=%zu",
                                paramIndex, i);
                            ThrowStdException(
                                MakeParamMismatchErrorStr(info.paramCType, paramIndex));
                        }
                        guidArray[i].Data1 = (static_cast<uint32_t>(uuid_bytes[3]) << 24) |
                                             (static_cast<uint32_t>(uuid_bytes[2]) << 16) |
                                             (static_cast<uint32_t>(uuid_bytes[1]) << 8) |
                                             (static_cast<uint32_t>(uuid_bytes[0]));
                        guidArray[i].Data2 = (static_cast<uint16_t>(uuid_bytes[5]) << 8) |
                                             (static_cast<uint16_t>(uuid_bytes[4]));
                        guidArray[i].Data3 = (static_cast<uint16_t>(uuid_bytes[7]) << 8) |
                                             (static_cast<uint16_t>(uuid_bytes[6]));
                        std::memcpy(guidArray[i].Data4, uuid_bytes.data() + 8, 8);
                        strLenOrIndArray[i] = sizeof(SQLGUID);
                    }
                    LOG("BindParameterArray: SQL_C_GUID bound - "
                        "param_index=%d, count=%zu",
                        paramIndex, paramSetSize);
                    dataPtr = guidArray;
                    bufferLength = sizeof(SQLGUID);
                    break;
                }
                case SQL_C_DEFAULT: {
                    // Handle NULL parameters - all values in this column should be NULL
                    // GH-627: SQL type already resolved by PreResolveUnknownNullTypes.
                    LOG("BindParameterArray: Binding SQL_C_DEFAULT (NULL) array - param_index=%d, "
                        "count=%zu, resolvedSqlType=%d",
                        paramIndex, paramSetSize, info.paramSQLType);

                    char* nullBuffer = AllocateParamBufferArray<char>(tempBuffers, paramSetSize);
                    strLenOrIndArray = AllocateParamBufferArray<SQLLEN>(tempBuffers, paramSetSize);

                    for (size_t i = 0; i < paramSetSize; ++i) {
                        nullBuffer[i] = 0;
                        strLenOrIndArray[i] = SQL_NULL_DATA;
                    }

                    dataPtr = nullBuffer;
                    bufferLength = 1;
                    break;
                }
                default: {
                    LOG("BindParameterArray: Unsupported C type - "
                        "param_index=%d, C_type=%d",
                        paramIndex, info.paramCType);
                    ThrowStdException("BindParameterArray: Unsupported C type: " +
                                      std::to_string(info.paramCType));
                }
            }
            LOG("BindParameterArray: Calling SQLBindParameter - "
                "param_index=%d, buffer_length=%lld",
                paramIndex, static_cast<long long>(bufferLength));
            RETCODE rc = SQL_ERROR;
            bool statementLive;
            {
                PERF_TIMER("BindParameterArray::SQLBindParameter_call");
                // Python conversion callbacks can close the parent connection,
                // which frees hStmt. Bind only while disconnect is locked out.
                py::gil_scoped_release release;
                statementLive = handle.runIfNotImplicitlyFreed([&] {
                    rc = SQLBindParameter_ptr(
                        hStmt, static_cast<SQLUSMALLINT>(paramIndex + 1),
                        static_cast<SQLUSMALLINT>(info.inputOutputType),
                        static_cast<SQLSMALLINT>(info.paramCType),
                        static_cast<SQLSMALLINT>(info.paramSQLType),
                        info.paramSQLType == SQL_SS_JSON ? 0 : info.columnSize, info.decimalDigits,
                        dataPtr, bufferLength, strLenOrIndArray);
                });
            }
            if (!statementLive || handle.arrayBindingAborted) {
                throw StatementStateError("Connection was closed during parameter array binding");
            }
            if (!SQL_SUCCEEDED(rc)) {
                LOG("BindParameterArray: SQLBindParameter failed - "
                    "param_index=%d, SQLRETURN=%d",
                    paramIndex, rc);
                if (info.paramSQLType == SQL_SS_JSON) CheckJsonBindError(hStmt, rc);
                return rc;
            }
        }
    } catch (...) {
        SQLRETURN resetRc = SQL_SUCCESS;
        bool statementLive;
        {
            py::gil_scoped_release release;
            statementLive = handle.runIfNotImplicitlyFreed(
                [&] { resetRc = ResetParamBindings(handle, hStmt); });
        }
        if (!statementLive) {
            // Parent cleanup freed hStmt and its bindings; nothing references the buffers.
            handle.paramsBound = false;
            handle.boundParamBuffers.clear();
            handle.arrayBindingRetention.reset();
        } else if (!SQL_SUCCEEDED(resetRc)) {
            retention->adopt(tempBuffers);
            std::fputs("mssql-python: failed to reset array parameter bindings; retaining storage\n",
                       stderr);
            try {
                handle.retainFailedBindings(std::move(retention));
            } catch (const std::bad_alloc&) {
                // Retirement and ownership transfer precede parent registration.
                std::fputs("mssql-python: failed to register retained array storage with the "
                           "connection; the retired statement retains it\n", stderr);
            }
        }
        throw;
    }
    LOG("BindParameterArray: Successfully bound all parameters - "
        "total_params=%zu, buffer_count=%zu",
        columnwise_params.size(), tempBuffers.size());
    return SQL_SUCCESS;
}

struct DaeRowBindings {
    std::vector<ParamInfo> infos;
    std::vector<std::shared_ptr<void>> buffers;
};

class DaeRowBindingGuard {
  public:
    DaeRowBindingGuard(const SqlHandlePtr& handle, const std::vector<ParamInfo>& infos)
        : bindings(std::make_shared<DaeRowBindings>()), handle(handle) {
        if (handle->retainedDaeBindings) {
            const SQLRETURN rc = SQLFreeStmt_ptr(handle->get(), SQL_RESET_PARAMS);
            CheckFetchError(handle, rc);
            handle->retainedDaeBindings.reset();
        }
        bindings->infos = infos;
        handle->retainedDaeBindings = bindings;
    }

    ~DaeRowBindingGuard() noexcept {
        if (!finished) {
            SQLRETURN cancelRc = SQL_ERROR;
            SQLRETURN resetRc;
            {
                py::gil_scoped_release release;
                if (SQLCancel_ptr) cancelRc = SQLCancel_ptr(handle->get());
                resetRc = SQLFreeStmt_ptr(handle->get(), SQL_RESET_PARAMS);
            }
            if (!SQL_SUCCEEDED(cancelRc)) {
                std::fputs("mssql-python: failed to cancel abandoned DAE execution\n", stderr);
            }
            if (SQL_SUCCEEDED(resetRc)) {
                handle->retainedDaeBindings.reset();
            } else {
                std::fputs("mssql-python: failed to reset DAE parameters; retaining binding storage\n",
                           stderr);
            }
        }
        // Retained storage may be released by GIL-less connection cleanup.
        for (auto& info : bindings->infos) {
            info.dataPtr = py::object();
        }
    }

    void finish() {
        const SQLRETURN rc = SQLFreeStmt_ptr(handle->get(), SQL_RESET_PARAMS);
        CheckFetchError(handle, rc);
        finished = true;
        handle->retainedDaeBindings.reset();
    }

    std::shared_ptr<DaeRowBindings> bindings;

  private:
    SqlHandlePtr handle;
    bool finished = false;
};

SQLRETURN SQLExecuteMany_wrap(const SqlHandlePtr statementHandle, const std::u16string& query,
                              const py::list& columnwise_params,
                              std::vector<ParamInfo>& paramInfos, py::handle paramSetSizeArg,
                              const py::dict& encodingSettings) {
    if (statementHandle) statementHandle->checkArrayBindingIdle();
    PERF_TIMER("SQLExecuteMany_wrap");
    const size_t paramSetSize = static_cast<size_t>(
        ValidateNativeRowCountArgument(paramSetSizeArg, "Parameter set size", false));
    if (!statementHandle || !statementHandle->get()) {
        return SQL_INVALID_HANDLE;
    }
    statementHandle->clearResult();
    // executemany() binds parameter arrays; execute() must not reuse them.
    statementHandle->boundParamSignature.clear();
    LOG("SQLExecuteMany: Starting batch execution - param_count=%zu, "
        "param_set_size=%zu",
        columnwise_params.size(), paramSetSize);
    SQLHANDLE hStmt = statementHandle->get();
    SQLWCHAR* queryPtr = reinterpretU16stringAsSqlWChar(query);
    LOG("SQLExecuteMany: Using wide string query directly");
    RETCODE rc;
    rc = CancellableCall(hStmt, [&] { return SQLPrepare_ptr(hStmt, queryPtr, SQL_NTS); });
    if (!SQL_SUCCEEDED(rc)) {
        LOG("SQLExecuteMany: SQLPrepare failed - rc=%d", rc);
        return rc;
    }
    // GH-610: Clear per-handle describe cache (new prepare = new param types)
    statementHandle->clearDescribeCache();
    LOG("SQLExecuteMany: Query prepared successfully");

    bool hasDAE = false;
    for (const auto& p : paramInfos) {
        if (p.isDAE) {
            hasDAE = true;
            break;
        }
    }
    LOG("SQLExecuteMany: Parameter analysis - hasDAE=%s", hasDAE ? "true" : "false");

    // Match SQLExecute_wrap: a wide-char codec must never encode narrow buffers.
    std::string charEncoding = "utf-8";  // default
    if (encodingSettings.contains("ctype") && encodingSettings.contains("encoding")) {
        int ctype = encodingSettings["ctype"].cast<int>();
        if (ctype == SQL_C_CHAR) {
            charEncoding = encodingSettings["encoding"].cast<std::string>();
        }
    }

    if (!hasDAE) {
        LOG("SQLExecuteMany: Using array binding (non-DAE) - calling "
            "BindParameterArray with encoding '%s'",
            charEncoding.c_str());
        if (statementHandle->paramsBound) {
            rc = ResetParamBindings(*statementHandle, hStmt);
            if (!SQL_SUCCEEDED(rc)) return rc;
        }
        rc = BindParameterArray(*statementHandle, hStmt, columnwise_params, paramInfos,
                                paramSetSize, charEncoding);
        if (!SQL_SUCCEEDED(rc)) {
            LOG("SQLExecuteMany: BindParameterArray failed - rc=%d", rc);
            return rc;
        }
        rc = SQLSetStmtAttr_ptr(hStmt, SQL_ATTR_PARAMSET_SIZE, (SQLPOINTER)paramSetSize, 0);
        if (!SQL_SUCCEEDED(rc)) {
            LOG("SQLExecuteMany: SQLSetStmtAttr(PARAMSET_SIZE) failed - rc=%d", rc);
            return rc;
        }
        LOG("SQLExecuteMany: PARAMSET_SIZE set to %zu", paramSetSize);

        rc = CancellableCall(hStmt, [&] { return SQLExecute_ptr(hStmt); });
        LOG("SQLExecuteMany: SQLExecute completed - rc=%d", rc);
        return rc;
    } else {
        LOG("SQLExecuteMany: Using DAE (data-at-execution) - row_count=%zu",
            paramSetSize);
        if (columnwise_params.size() != paramInfos.size()) {
            ThrowStdException("Parameter count does not match parameter metadata count");
        }
        std::vector<py::sequence> columns;
        columns.reserve(columnwise_params.size());
        for (py::handle column : columnwise_params) {
            py::sequence values = py::reinterpret_borrow<py::sequence>(column);
            if (static_cast<size_t>(py::len(values)) != paramSetSize) {
                ThrowStdException("Parameter column length does not match parameter set size");
            }
            columns.push_back(std::move(values));
        }
        rc = SQLSetStmtAttr_ptr(hStmt, SQL_ATTR_PARAMSET_SIZE, (SQLPOINTER)1, 0);
        if (!SQL_SUCCEEDED(rc)) return rc;
        size_t rowCount = paramSetSize;
        for (size_t rowIndex = 0; rowIndex < rowCount; ++rowIndex) {
            LOG("SQLExecuteMany: Processing DAE row %zu of %zu", rowIndex + 1, rowCount);
            py::list rowParams;
            for (const auto& values : columns) {
                rowParams.append(values[rowIndex]);
            }

            DaeRowBindingGuard rowBindings(statementHandle, paramInfos);
            auto& rowParamInfos = rowBindings.bindings->infos;
            for (size_t paramIndex = 0; paramIndex < rowParamInfos.size(); ++paramIndex) {
                if (rowParams[paramIndex].is_none()) {
                    rowParamInfos[paramIndex].paramCType = SQL_C_DEFAULT;
                    rowParamInfos[paramIndex].isDAE = false;
                    rowParamInfos[paramIndex].dataPtr = py::none();
                }
            }
            rc = BindParameters(statementHandle, hStmt, rowParams, rowParamInfos,
                                rowBindings.bindings->buffers, charEncoding);
            if (!SQL_SUCCEEDED(rc)) {
                LOG("SQLExecuteMany: BindParameters failed for row %zu - rc=%d", rowIndex, rc);
                CheckFetchError(statementHandle, rc);
                return rc;
            }
            LOG("SQLExecuteMany: Parameters bound for row %zu", rowIndex);

            rc = CancellableCall(hStmt, [&] { return SQLExecute_ptr(hStmt); });
            LOG("SQLExecuteMany: SQLExecute for row %zu - initial_rc=%d", rowIndex, rc);
            size_t dae_chunk_count = 0;
            while (rc == SQL_NEED_DATA) {
                SQLPOINTER token = nullptr;
                rc = CancellableCall(hStmt, [&] { return SQLParamData_ptr(hStmt, &token); });
                LOG("SQLExecuteMany: SQLParamData called - chunk=%zu, rc=%d, "
                    "token=%p",
                    dae_chunk_count, rc, token);
                if (!SQL_SUCCEEDED(rc) && rc != SQL_NEED_DATA) {
                    LOG("SQLExecuteMany: SQLParamData failed - chunk=%zu, "
                        "rc=%d",
                        dae_chunk_count, rc);
                    CheckFetchError(statementHandle, rc);
                    return rc;
                }
                if (rc != SQL_NEED_DATA) break;

                auto matchedInfo = std::find_if(
                    rowParamInfos.begin(), rowParamInfos.end(),
                    [token](const ParamInfo& info) { return token == &info; });
                if (matchedInfo == rowParamInfos.end()) {
                    ThrowStdException(
                        "SQLExecuteMany: unrecognized paramToken from SQLParamData");
                }
                const SQLRETURN streamRc =
                    StreamDAEParameter(*matchedInfo, charEncoding,
                        [&](SQLPOINTER data, SQLLEN length) {
                            return CancellableCall(hStmt, [&] {
                                return SQLPutData_ptr(hStmt, data, length);
                            });
                        });
                if (!SQL_SUCCEEDED(streamRc)) {
                    CheckFetchError(statementHandle, streamRc);
                    return streamRc;
                }
                dae_chunk_count++;
            }
            LOG("SQLExecuteMany: DAE completed for row %zu - total_chunks=%zu, "
                "final_rc=%d",
                rowIndex, dae_chunk_count, rc);

            if (!SQL_SUCCEEDED(rc)) {
                LOG("SQLExecuteMany: DAE row %zu failed - rc=%d", rowIndex, rc);
                CheckFetchError(statementHandle, rc);
                return rc;
            }

            rowBindings.finish();
        }
        LOG("SQLExecuteMany: All DAE rows processed successfully - "
            "total_rows=%zu",
            rowCount);
        return SQL_SUCCESS;
    }
}

// Wrap SQLNumResultCols
SQLSMALLINT SQLNumResultCols_wrap(SqlHandlePtr statementHandle, py::handle messages = {}) {
    PERF_TIMER("SQLNumResultCols_wrap");
    LOG("SQLNumResultCols: Getting number of columns in result set for "
        "statement_handle=%p",
        (void*)statementHandle->get());
    if (!SQLNumResultCols_ptr) {
        LOG("SQLNumResultCols: Function pointer not initialized, loading "
            "driver");
        DriverLoader::getInstance().loadDriver();  // Load the driver
    }

    SQLSMALLINT columnCount;
    SQLRETURN ret = SQLNumResultCols_ptr(statementHandle->get(), &columnCount);
    CaptureFetchDiagnostics(statementHandle->get(), ret, messages);
    CheckFetchError(statementHandle, ret);
    return columnCount;
}

namespace {

py::dict GetFetchColumnMetadata(const py::list& columns, size_t index) {
    return columns[index].cast<py::dict>();
}

const FetchColumnMetadata& GetFetchColumnMetadata(
    const std::vector<FetchColumnMetadata>& columns, size_t index) {
    return columns.at(index);
}

SQLSMALLINT GetFetchColumnType(const py::dict& column) {
    return column["DataType"].cast<SQLSMALLINT>();
}

SQLSMALLINT GetFetchColumnType(const FetchColumnMetadata& column) {
    return column.dataType;
}

SQLULEN GetFetchColumnSize(const py::dict& column) {
    return column["ColumnSize"].cast<SQLULEN>();
}

SQLULEN GetFetchColumnSize(const FetchColumnMetadata& column) {
    return column.columnSize;
}

std::string GetFetchColumnName(const py::dict& column) {
    return column["ColumnName"].cast<std::string>();
}

std::string GetFetchColumnName(const FetchColumnMetadata& column) {
    return py::cast(column.name).cast<std::string>();
}

template <typename AppendColumn>
SQLRETURN DescribeColumns(SqlHandlePtr StatementHandle, AppendColumn&& appendColumn,
                           py::handle messages = {}) {
    LOG("SQLDescribeCol: Getting column descriptions for statement_handle=%p",
        (void*)StatementHandle->get());
    if (!SQLDescribeCol_ptr) {
        LOG("SQLDescribeCol: Function pointer not initialized, loading driver");
        DriverLoader::getInstance().loadDriver();  // Load the driver
    }

    SQLSMALLINT ColumnCount;
    SQLRETURN retcode = SQLNumResultCols_ptr(StatementHandle->get(), &ColumnCount);
    CaptureFetchDiagnostics(StatementHandle->get(), retcode, messages);
    if (!SQL_SUCCEEDED(retcode)) {
        LOG("SQLDescribeCol: Failed to get number of columns - SQLRETURN=%d", retcode);
        return retcode;
    }

    for (SQLUSMALLINT i = 1; i <= ColumnCount; ++i) {
        SQLWCHAR ColumnName[256];
        SQLSMALLINT NameLength;
        SQLSMALLINT DataType;
        SQLULEN ColumnSize;
        SQLSMALLINT DecimalDigits;
        SQLSMALLINT Nullable;

        {
            PERF_TIMER("SQLDescribeCol::driver_call");
            retcode = SQLDescribeCol_ptr(StatementHandle->get(), i, ColumnName,
                                         sizeof(ColumnName) / sizeof(SQLWCHAR), &NameLength,
                                         &DataType, &ColumnSize, &DecimalDigits, &Nullable);
        }
        CaptureFetchDiagnostics(StatementHandle->get(), retcode, messages);

        if (SQL_SUCCEEDED(retcode)) {
            auto name = dupeSqlWCharAsUtf16Le(
                ColumnName, std::min(static_cast<size_t>(NameLength),
                                     (sizeof(ColumnName) / sizeof(SQLWCHAR)) - 1));
            appendColumn(std::move(name), DataType, ColumnSize, DecimalDigits, Nullable);
        } else {
            return retcode;
        }
    }
    return SQL_SUCCESS;
}

}  // namespace

// Wrap SQLDescribeCol
SQLRETURN SQLDescribeCol_wrap(SqlHandlePtr StatementHandle, py::list& ColumnMetadata,
                              py::handle messages = {}) {
    PERF_TIMER("SQLDescribeCol_wrap");
    SQLRETURN ret = SQL_ERROR;
    ResultMetadataFailureGuard metadataFailure(StatementHandle->resultMetadata, ret);
    ret = DescribeColumns(StatementHandle, [&](std::u16string name, SQLSMALLINT type,
                                              SQLULEN size, SQLSMALLINT digits,
                                              SQLSMALLINT nullable) {
        ColumnMetadata.append(
            py::dict("ColumnName"_a = name, "DataType"_a = type, "ColumnSize"_a = size,
                     "DecimalDigits"_a = digits, "Nullable"_a = nullable));
    }, messages);
    return ret;
}

SQLRETURN SQLSpecialColumns_wrap(SqlHandlePtr StatementHandle, SQLSMALLINT identifierType,
                                 const py::object& catalogObj, const py::object& schemaObj,
                                 const std::u16string& table, SQLSMALLINT scope,
                                 SQLSMALLINT nullable) {
    PERF_TIMER("SQLSpecialColumns_wrap");
    StatementHandle->clearResult();
    if (!SQLSpecialColumns_ptr) {
        ThrowStdException("SQLSpecialColumns function not loaded");
    }

    std::u16string catalog = catalogObj.is_none() ? u"" : catalogObj.cast<std::u16string>();
    std::u16string schema = schemaObj.is_none() ? u"" : schemaObj.cast<std::u16string>();

    py::gil_scoped_release release;
    return SQLSpecialColumns_ptr(StatementHandle->get(), identifierType,
                                 catalog.empty() ? nullptr
                                                 : reinterpretU16stringAsSqlWChar(catalog),
                                 catalog.empty() ? 0 : SQL_NTS,
                                 schema.empty() ? nullptr : reinterpretU16stringAsSqlWChar(schema),
                                 schema.empty() ? 0 : SQL_NTS,
                                 table.empty() ? nullptr : reinterpretU16stringAsSqlWChar(table),
                                 table.empty() ? 0 : SQL_NTS, scope, nullable);
}

std::shared_ptr<PendingArrowRows> PendingRowsForNextFetch(SqlHandlePtr handle) {
    auto pending = handle->pendingArrowRows();
    if (pending) {
        pending->hasSelectedRow = false;
        if (pending->next == pending->count) {
            handle->setPendingArrowRows(nullptr);
            return nullptr;
        }
    }
    return pending;
}

SQLRETURN ReadSelectedArrowRow(SqlHandlePtr handle, PendingArrowRows& pending,
                                SQLUSMALLINT columnCount, py::list& row,
                                const std::string& charEncoding, py::handle messages,
                                py::handle converters);

// Wrap SQLFetch to retrieve rows
SQLRETURN SQLFetch_wrap(SqlHandlePtr StatementHandle) {
    PERF_TIMER("SQLFetch_wrap");
    LOG("SQLFetch: Fetching next row for statement_handle=%p", (void*)StatementHandle->get());
    if (!SQLFetch_ptr) {
        LOG("SQLFetch: Function pointer not initialized, loading driver");
        DriverLoader::getInstance().loadDriver();  // Load the driver
    }
    if (auto pending = PendingRowsForNextFetch(StatementHandle)) {
        pending->selectedRow = pending->next++;
        pending->hasSelectedRow = true;
        return SQL_SUCCESS;
    }

    // Release the GIL during the blocking ODBC call
    SQLRETURN ret = SQL_ERROR;
    ResultMetadataFailureGuard metadataFailure(StatementHandle->resultMetadata, ret);
    ret = CancellableCall(StatementHandle->get(), [&] {
        return SQLFetch_ptr(StatementHandle->get());
    });
    return ret;
}

static SQLRETURN CancellableGetData(SQLHSTMT statement, SQLUSMALLINT column,
                                    SQLSMALLINT type, SQLPOINTER buffer,
                                    SQLLEN length, SQLLEN* indicator) {
    return CancellableCall(statement, [&] {
        return SQLGetData_ptr(statement, column, type, buffer, length, indicator);
    });
}

inline void ValidateWideCharByteLength(SQLLEN dataLen) {
    if (dataLen > 0 && dataLen % sizeof(SQLWCHAR) != 0) {
        ThrowStdException("Wide-character data has an invalid byte length");
    }
}

void ResetFetchIndicators(ColumnBuffers& buffers, size_t rowCount) {
    for (auto& indicators : buffers.indicators) {
        if (rowCount > indicators.size()) {
            ThrowStdException("Fetch indicator reset exceeds the allocated row count");
        }
        std::fill_n(indicators.begin(), rowCount, INVALID_FETCH_INDICATOR);
    }
}

static py::object FetchLobColumnDataImpl(
    SQLHSTMT hStmt, SQLUSMALLINT colIndex, SQLSMALLINT cType, bool isWideChar, bool isBinary,
    const std::string& charEncoding, py::handle messages, bool captureDiagnostics,
    SQLGetDataFunc getData, bool (*hasTruncationDiagnostic)(SQLHSTMT),
    bool sizeWideConversion = false) {
    PERF_TIMER("FetchLobColumnData");
    std::vector<char> buffer;
    size_t dataSize = 0;
    size_t reservedBytes = 0;
    SQLRETURN ret = SQL_SUCCESS_WITH_INFO;
    int loopCount = 0;
    size_t chunkSize = DAE_CHUNK_SIZE;
    if (sizeWideConversion) {
        // Unix drivers can consume characters that do not fit during a truncated
        // VARCHAR-to-WCHAR conversion. A binary probe does not consume data and
        // bounds UTF-16 output by two bytes per source byte, plus the terminator.
        SQLLEN sourceLength = INVALID_FETCH_INDICATOR;
        ret = CancellableCall(hStmt, [&] {
            return getData(hStmt, colIndex, SQL_C_BINARY, nullptr, 0, &sourceLength);
        });
        if (captureDiagnostics) {
            CaptureFetchDiagnostics(hStmt, ret, messages, true);
        }
        if (!SQL_SUCCEEDED(ret)) {
            ThrowStdException("SQLGetData failed to probe the UTF-16 LOB length");
        }
        if (sourceLength == SQL_NULL_DATA) {
            return py::none();
        }
        if (sourceLength == 0) {
            return py::str("");
        }
        if (sourceLength == SQL_NO_TOTAL) {
            // VECTOR exposed as VARCHAR can report an unknown length on the binary
            // probe. Keep streaming instead of enforcing a size we did not obtain.
            sizeWideConversion = false;
        } else if (sourceLength < 0 ||
            sourceLength > (std::numeric_limits<SQLLEN>::max() -
                            static_cast<SQLLEN>(sizeof(SQLWCHAR))) / 2) {
            ThrowStdException("SQLGetData returned an invalid UTF-16 LOB source length");
        } else {
            chunkSize = std::max(chunkSize, static_cast<size_t>(sourceLength) * 2 + sizeof(SQLWCHAR));
        }
    }

    ReserveNativeFetchBytes(reservedBytes, chunkSize, sizeof(char));
    while (true) {
        ++loopCount;
        std::vector<char> chunk(chunkSize, 0);
        SQLLEN actualRead = INVALID_FETCH_INDICATOR;
        ret = CancellableCall(hStmt, [&] {
            return getData(hStmt, colIndex, cType, chunk.data(),
                           static_cast<SQLLEN>(chunkSize), &actualRead);
        });
        std::optional<bool> capturedTruncation;
        if (captureDiagnostics) {
            capturedTruncation = CaptureFetchDiagnostics(hStmt, ret, messages, true);
        }

        if (ret == SQL_NO_DATA) {
            if (dataSize == 0) {
                ThrowStdException("LOB fetch returned no data before making progress");
            }
            break;
        }
        if (ret == SQL_ERROR || !SQL_SUCCEEDED(ret) && ret != SQL_SUCCESS_WITH_INFO) {
            std::ostringstream oss;
            oss << "Error fetching LOB for column " << colIndex << ", cType=" << cType
                << ", loop=" << loopCount << ", SQLGetData return=" << ret;
            LOG("FetchLobColumnData: %s", oss.str().c_str());
            ThrowStdException(oss.str());
        }
        if (actualRead == SQL_NULL_DATA) {
            LOG("FetchLobColumnData: Column %d is NULL at loop %d", colIndex, loopCount);
            return py::none();
        }
        if (actualRead < 0 && actualRead != SQL_NO_TOTAL) {
            ThrowStdException("Unexpected negative LOB data indicator");
        }
        if (isWideChar) {
            ValidateWideCharByteLength(actualRead);
        }

        const size_t terminatorBytes = isBinary ? 0 : (isWideChar ? sizeof(SQLWCHAR) : 1);
        const size_t payloadCapacity = chunkSize - terminatorBytes;
        const bool continueForTruncation =
            ret == SQL_SUCCESS_WITH_INFO &&
            (capturedTruncation.has_value() ? *capturedTruncation
                                           : hasTruncationDiagnostic(hStmt));
        if (actualRead == SQL_NO_TOTAL && !continueForTruncation) {
            ThrowStdException("LOB SQL_NO_TOTAL requires a truncation diagnostic");
        }
        if (actualRead >= 0 && static_cast<size_t>(actualRead) > payloadCapacity &&
            !continueForTruncation) {
            ThrowStdException("LOB data indicator exceeds the fetch buffer capacity");
        }
        size_t bytesRead = 0;
        if (actualRead >= 0) {
            bytesRead = static_cast<size_t>(actualRead);
            if (continueForTruncation && bytesRead > payloadCapacity) {
                bytesRead = payloadCapacity;
            }
        } else {
            bytesRead = payloadCapacity;
        }
        if (continueForTruncation && bytesRead == 0) {
            ThrowStdException("LOB fetch truncation made no progress");
        }
        if (isWideChar && bytesRead % sizeof(SQLWCHAR) != 0) {
            ThrowStdException("SQLGetData returned an unaligned UTF-16 LOB length");
        }
        if (sizeWideConversion && (actualRead == SQL_NO_TOTAL ||
                                   static_cast<size_t>(actualRead) > payloadCapacity)) {
            ThrowStdException("SQLGetData exceeded the probed UTF-16 LOB buffer size");
        }
        if (bytesRead > 0) {
            const size_t previousSize = dataSize;
            dataSize = ExtendNativeFetchBuffer(buffer, dataSize, bytesRead, reservedBytes);
            std::copy_n(chunk.data(), bytesRead, buffer.data() + previousSize);
            LOG("FetchLobColumnData: Appended %zu bytes at loop %d", bytesRead, loopCount);
        }
        if (ret == SQL_SUCCESS ||
            (ret == SQL_SUCCESS_WITH_INFO && !continueForTruncation)) {
            LOG("FetchLobColumnData: SQL_SUCCESS - no more data at loop %d", loopCount);
            break;
        }
    }
    LOG("FetchLobColumnData: Total bytes collected=%zu for column %d", dataSize, colIndex);

    if (dataSize == 0) {
        if (isBinary) {
            return py::bytes("");
        }
        return py::str("");
    }
    if (isWideChar) {
        if (dataSize % sizeof(SQLWCHAR) != 0) {
            ThrowStdException("Wide-character LOB data has an invalid byte length");
        }
        int byteOrder = -1;
        PyObject* decoded =
            PyUnicode_DecodeUTF16(buffer.data(), static_cast<Py_ssize_t>(dataSize),
                                  "strict", &byteOrder);
        if (decoded == nullptr) {
            throw py::error_already_set();
        }
        return py::reinterpret_steal<py::str>(decoded);
    }
    if (isBinary) {
        LOG("FetchLobColumnData: Returning binary data - %zu bytes for column "
            "%d",
            dataSize, colIndex);
        return py::bytes(buffer.data(), dataSize);
    }

    // For SQL_C_CHAR data, decode using the appropriate encoding.
    const std::string effectiveCharEncoding = GetEffectiveCharDecoding(charEncoding);
    py::bytes raw_bytes(buffer.data(), dataSize);
    try {
        py::object decoded = raw_bytes.attr("decode")(effectiveCharEncoding, "strict");
        LOG("FetchLobColumnData: Decoded narrow string with '%s' - %zu bytes -> %zu chars for "
            "column %d",
            effectiveCharEncoding.c_str(), dataSize, py::len(decoded), colIndex);
        return decoded;
    } catch (const py::error_already_set& e) {
        LOG_ERROR("FetchLobColumnData: Failed to decode with '%s' for column %d: %s",
                  effectiveCharEncoding.c_str(), colIndex, e.what());
        // Return raw bytes as fallback
        return raw_bytes;
    }
}

// Non-static so it can be called from inline functions in header
py::object FetchLobColumnData(SQLHSTMT hStmt, SQLUSMALLINT colIndex, SQLSMALLINT cType,
                              bool isWideChar, bool isBinary, const std::string& charEncoding,
                              py::handle messages, bool sizeWideConversion) {
    return FetchLobColumnDataImpl(hStmt, colIndex, cType, isWideChar, isBinary, charEncoding,
                                  messages, true, SQLGetData_ptr,
                                  HasDataTruncationDiagnostic, sizeWideConversion);
}

// Helper function to map sql_variant's underlying C type to SQL data type
// This allows sql_variant to reuse existing fetch logic for each data type
SQLSMALLINT MapVariantCTypeToSQLType(SQLLEN variantCType) {
    switch (variantCType) {
        case SQL_C_SLONG:
        case SQL_C_LONG:
            return SQL_INTEGER;
        case SQL_C_SSHORT:
        case SQL_C_SHORT:
            return SQL_SMALLINT;
        case SQL_C_SBIGINT:
            return SQL_BIGINT;
        case SQL_C_FLOAT:
            return SQL_REAL;
        case SQL_C_DOUBLE:
            return SQL_DOUBLE;
        case SQL_C_BIT:
            return SQL_BIT;
        case SQL_C_CHAR:
            return SQL_VARCHAR;
        case SQL_C_WCHAR:
            return SQL_WVARCHAR;
        case SQL_C_DATE:
        case SQL_C_TYPE_DATE:
            return SQL_TYPE_DATE;
        case SQL_C_TIME:
        case SQL_C_TYPE_TIME:
        case SQL_SS_VARIANT_TIME:
            return SQL_SS_TIME2;
        case SQL_C_TIMESTAMP:
        case SQL_C_TYPE_TIMESTAMP:
            return SQL_TYPE_TIMESTAMP;
        case SQL_C_BINARY:
            return SQL_VARBINARY;
        case SQL_C_GUID:
            return SQL_GUID;
        case SQL_C_NUMERIC:
            return SQL_NUMERIC;
        case SQL_C_TINYINT:
        case SQL_C_UTINYINT:
        case SQL_C_STINYINT:
            return SQL_TINYINT;
        default:
            // Unknown C type code - fallback to WVARCHAR for string conversion
            // Note: SQL Server enforces sql_variant restrictions at INSERT time, preventing
            // invalid types (text, ntext, image, timestamp, xml, MAX types, nested variants,
            // spatial types, hierarchyid, UDTs) from being stored. By the time we fetch data,
            // only valid base types exist. This default handles unmapped/future type codes.
            return SQL_WVARCHAR;
    }
}

// Helper function to check if a column requires SQLGetData streaming (LOB or sql_variant)
static inline bool IsLobOrVariantColumn(SQLSMALLINT dataType, SQLULEN columnSize) {
    // Vector buffers contain pointers; use the existing per-row GetData path.
    return dataType == SQL_SS_VECTOR || dataType == SQL_SS_VARIANT || dataType == SQL_SS_JSON ||
           ((dataType == SQL_WVARCHAR || dataType == SQL_WLONGVARCHAR || dataType == SQL_VARCHAR ||
             dataType == SQL_LONGVARCHAR || dataType == SQL_VARBINARY ||
             dataType == SQL_LONGVARBINARY || dataType == SQL_SS_XML || dataType == SQL_SS_UDT) &&
            (columnSize == 0 || columnSize == SQL_NO_TOTAL || columnSize > SQL_MAX_LOB_SIZE));
}

static inline bool CanUseSingleRowForFetchMany(SQLSMALLINT dataType, SQLULEN columnSize) {
    // Narrow text still needs the batch's platform/codec-specific conversion.
    switch (dataType) {
        case SQL_CHAR:
        case SQL_VARCHAR:
        case SQL_LONGVARCHAR:
            return false;
        default:
            return !IsLobOrVariantColumn(dataType, columnSize);
    }
}

static SQLSMALLINT FixedScalarCType(SQLSMALLINT type) {
    switch (type) {
        case SQL_INTEGER: return SQL_C_LONG;
        case SQL_SMALLINT: return SQL_C_SHORT;
        case SQL_BIGINT: return SQL_C_SBIGINT;
        case SQL_REAL: return SQL_C_FLOAT;
        case SQL_DOUBLE:
        case SQL_FLOAT: return SQL_C_DOUBLE;
        default: return 0;
    }
}

static size_t FetchFixedScalarRun(SQLHSTMT statement, StatementOperation* operation,
                                  const ResultMetadata& metadata, size_t first,
                                  size_t count, py::list& row, py::handle messages,
                                  SQLRETURN& result) {
    constexpr size_t capacity = 16;
    size_t length = 0;
    while (length < capacity && first + length < count &&
           FixedScalarCType(metadata.columns[first + length].dataType))
        ++length;
    if (length < 2)
        return 0;
    struct Cell {
        SQLINTEGER integer;
        SQLSMALLINT smallInteger;
        SQLBIGINT big;
        SQLREAL real;
        SQLDOUBLE floating;
        SQLLEN indicator = 0;
        SQLPOINTER buffer(SQLSMALLINT type) {
            switch (type) {
                case SQL_C_LONG: return &integer;
                case SQL_C_SHORT: return &smallInteger;
                case SQL_C_SBIGINT: return &big;
                case SQL_C_FLOAT: return &real;
                default: return &floating;
            }
        }
    };
    std::array<Cell, capacity> cells;
    PERF_TIMER("SQLGetData::scalar_group");
    size_t read = 0;
    bool admitted = true;
    {
        // Each column keeps its cancellation fence. A diagnostic-bearing return
        // stops the group before any later call can overwrite its records.
        py::gil_scoped_release release;
        for (; read < length;) {
            auto& cell = cells[read];
            const auto type = FixedScalarCType(metadata.columns[first + read].dataType);
            result = CancellableCallWithoutGIL(operation, [&] {
                return SQLGetData_ptr(statement, static_cast<SQLUSMALLINT>(first + read + 1),
                                      type, cell.buffer(type), 0, &cell.indicator);
            }, admitted);
            ++read;
            if (result != SQL_SUCCESS)
                break;
        }
    }
    result = operation->checkResult(statement, result, admitted);
    CaptureFetchDiagnostics(statement, result, messages);
    for (size_t index = 0; index < read; ++index) {
        const auto& cell = cells[index];
        if (cell.indicator == SQL_NULL_DATA ||
            (index + 1 == read && !SQL_SUCCEEDED(result))) {
            row.append(py::none());
            continue;
        }
        switch (metadata.columns[first + index].dataType) {
            case SQL_INTEGER: row.append(static_cast<int>(cell.integer)); break;
            case SQL_SMALLINT: row.append(static_cast<int>(cell.smallInteger)); break;
            case SQL_BIGINT: row.append(static_cast<long long>(cell.big)); break;
            case SQL_REAL: row.append(cell.real); break;
            default: row.append(cell.floating); break;
        }
    }
    return read;
}

static SQLRETURN GetRowData(
                            const SqlHandlePtr& StatementHandle, SQLUSMALLINT colCount,
                            py::list& row, const std::string& charEncoding,
                            const std::string& wcharEncoding, int charCtype,
                            py::handle messages, const ResultMetadataCache::Snapshot& snapshot,
                            bool completeResult = false, py::handle converters = {},
                            bool batchText = false) {
    PERF_TIMER("SQLGetData_wrap");
    // Note: wcharEncoding parameter is reserved for future use
    // Currently WCHAR data always uses UTF-16LE for Windows compatibility
    (void)wcharEncoding;  // Suppress unused parameter warning
    if (auto pending = StatementHandle->pendingArrowRows()) {
        if (!pending->hasSelectedRow) {
            ThrowStdException("Pending Arrow data requires a successful DDBCSQLFetch or "
                              "DDBCSQLFetchScroll before DDBCSQLGetData");
        }
        return ReadSelectedArrowRow(StatementHandle, *pending, colCount, row,
                                     charEncoding, messages, converters);
    }

    LOG("SQLGetData: Getting data from %d columns for statement_handle=%p (charCtype=%d)", colCount,
        (void*)StatementHandle->get(), charCtype);
    if (!SQLGetData_ptr) {
        LOG("SQLGetData: Function pointer not initialized, loading driver");
        DriverLoader::getInstance().loadDriver();  // Load the driver
    }

    SQLRETURN ret = SQL_SUCCESS;
    SQLHSTMT hStmt = StatementHandle->get();

    ResultMetadataFailureGuard metadataFailure(StatementHandle->resultMetadata, ret);
    // The separately exposed GetData entry point may request only a prefix.
    const auto metadata = snapshot.metadata && snapshot.metadata->columns.size() >= colCount
                              ? snapshot.metadata
                              : nullptr;
    auto pending = metadata ? nullptr : std::make_shared<ResultMetadata>();
    bool complete = true;
    if (pending) {
        pending->columns.reserve(colCount);
    }

    auto* operation = StatementOperation::current(hStmt);
    const bool groupScalars = operation && metadata &&
        (!converters || converters.is_none() ||
         (PyDict_CheckExact(converters.ptr()) && PyDict_Size(converters.ptr()) == 0));
    for (SQLSMALLINT i = 1; i <= colCount; ++i) {
        if (groupScalars) {
            const auto read = FetchFixedScalarRun(hStmt, operation, *metadata,
                                                  static_cast<size_t>(i - 1), colCount,
                                                  row, messages, ret);
            if (read) {
                if (ret < 0)
                    return ret;
                i += static_cast<SQLSMALLINT>(read - 1);
                continue;
            }
        }
        SQLWCHAR uncachedColumnName[256];
        const SQLWCHAR* columnName = uncachedColumnName;
        SQLSMALLINT columnNameLen;
        SQLSMALLINT dataType;
        SQLULEN columnSize;
        SQLSMALLINT decimalDigits;
        SQLSMALLINT nullable;

        if (metadata && metadata->columns.at(i - 1).dataType != SQL_SS_VARIANT) {
            const auto& column = metadata->columns.at(i - 1);
            dataType = column.dataType;
            columnSize = column.columnSize;
            columnName = reinterpretU16stringAsSqlWChar(column.name);
            ret = SQL_SUCCESS;
        } else {
            {
                PERF_TIMER("SQLDescribeCol::driver_call");
                ret = SQLDescribeCol_ptr(hStmt, i, uncachedColumnName,
                                         sizeof(uncachedColumnName) / sizeof(SQLWCHAR),
                                         &columnNameLen, &dataType, &columnSize, &decimalDigits,
                                         &nullable);
            }
            CaptureFetchDiagnostics(hStmt, ret, messages);
            if (!SQL_SUCCEEDED(ret)) {
                LOG("SQLGetData: Error retrieving metadata for column %d - "
                    "SQLDescribeCol SQLRETURN=%d",
                    i, ret);
                complete = false;
                row.append(py::none());
                continue;
            }
            if (pending) {
                // Capture declared metadata before probing a variant's current value.
                pending->columns.push_back({
                    dupeSqlWCharAsUtf16Le(
                        uncachedColumnName, std::min(static_cast<size_t>(columnNameLen),
                                                    std::size(uncachedColumnName) - 1)),
                    dataType, dataType == SQL_SS_VARIANT ? 0 : columnSize});
            }
        }

        if (dataType == SQL_SS_VECTOR) {
            if (columnSize < sizeof(SQL_SS_VECTOR_STRUCT) ||
                (columnSize - sizeof(SQL_SS_VECTOR_STRUCT)) % sizeof(float) != 0)
                throw py::value_error("ODBC returned invalid vector column metadata");
            SQLLEN subtype = 0;
            ret = SQLColAttribute_ptr(hStmt, i, SQL_DESC_SCALE, nullptr, 0, nullptr, &subtype);
            CaptureFetchDiagnostics(hStmt, ret, messages);
            if (!SQL_SUCCEEDED(ret)) return ret;
            size_t dimensions = (columnSize - sizeof(SQL_SS_VECTOR_STRUCT)) / sizeof(float);
            VectorBinding binding(dimensions, static_cast<int>(subtype));
            ret = CancellableGetData(hStmt, i, SQL_C_SS_VECTOR, &binding.value,
                static_cast<SQLLEN>(VectorBufferSize(dimensions)), &binding.indicator);
            CaptureFetchDiagnostics(hStmt, ret, messages);
            if (!SQL_SUCCEEDED(ret)) return ret;
            row.append(binding.toPython());
            continue;
        }

        // Preprocess sql_variant: detect underlying type to route to correct conversion logic
        SQLSMALLINT effectiveDataType = dataType;
        if (dataType == SQL_SS_VARIANT) {
            // For sql_variant, we MUST call SQLGetData with SQL_C_BINARY (NULL buffer, len=0)
            // first. This serves two purposes:
            // 1. Detects NULL values via the indicator parameter
            // 2. Initializes the variant metadata in the ODBC driver, which is required for
            //    SQLColAttribute(SQL_CA_SS_VARIANT_TYPE) to return the correct underlying C type.
            //    Without this probe call, SQLColAttribute returns incorrect type codes.
            SQLLEN indicator = INVALID_FETCH_INDICATOR;
            {
                PERF_TIMER("sql_variant::null_probe");
                ret = CancellableGetData(hStmt, i, SQL_C_BINARY, NULL, 0, &indicator);
            }
            CaptureFetchDiagnostics(hStmt, ret, messages, true);
            if (!SQL_SUCCEEDED(ret)) {
                LOG_ERROR("SQLGetData: Failed to probe sql_variant column %d - SQLRETURN=%d", i,
                          ret);
                return ret;
            }
            ValidateSqlVariantProbeIndicator(indicator);
            if (indicator == SQL_NULL_DATA) {
                row.append(py::none());
                continue;
            }
            // Now retrieve the underlying C type
            SQLLEN variantCType = 0;
            {
                PERF_TIMER("sql_variant::subtype");
                ret = SQLColAttribute_ptr(hStmt, i, SQL_CA_SS_VARIANT_TYPE, NULL, 0, NULL,
                                          &variantCType);
            }
            CaptureFetchDiagnostics(hStmt, ret, messages);
            if (!SQL_SUCCEEDED(ret)) {
                LOG_ERROR("SQLGetData: Failed to get sql_variant underlying type for column %d", i);
                complete = false;
                row.append(py::none());
                continue;
            }
            effectiveDataType = MapVariantCTypeToSQLType(variantCType);
            LOG("SQLGetData: sql_variant column %d has variantCType=%ld, mapped to SQL type %d", i,
                (long)variantCType, effectiveDataType);
        }

        switch (effectiveDataType) {
            case SQL_CHAR:
            case SQL_VARCHAR:
            case SQL_LONGVARCHAR: {
                // When charCtype == SQL_C_WCHAR, ask ODBC to convert VARCHAR
                // data to UTF-16. This avoids encoding mismatches on Windows
                // where the driver returns raw bytes in the server's native
                // code page (e.g. CP-1252) that may fail to decode as UTF-8.
                // When charCtype == SQL_C_CHAR, use the existing narrow-char
                // path with Python codec decoding.
                //
                // Exception: sql_variant columns always use SQL_C_CHAR.
                // The variant probe call (SQLGetData with SQL_C_BINARY) has
                // already consumed the column header, and requesting
                // SQL_C_WCHAR after the probe fails on some ODBC drivers
                // (notably unixODBC on Linux).  SQL_C_CHAR works reliably
                // because the Linux ODBC driver pre-converts to UTF-8.
                const bool isSqlVariant = (dataType == SQL_SS_VARIANT);
                const bool useWideChar = (charCtype == SQL_C_WCHAR) && !isSqlVariant;

                // For sql_variant, the SQL_C_CHAR path returns raw bytes in
                // the server's native encoding (Windows) or UTF-8
                // (Linux/macOS, driver converts).  Force "utf-8" so
                // GetEffectiveCharDecoding picks the right codec on each
                // platform, avoiding mismatch with the default "utf-16le"
                // encoding which is only valid for the SQL_C_WCHAR path.
                const std::string& effectiveCharEnc =
                    isSqlVariant ? std::string("utf-8") : charEncoding;

                if (columnSize == SQL_NO_TOTAL || columnSize == 0 ||
                    columnSize > SQL_MAX_LOB_SIZE) {
                    LOG("SQLGetData: Streaming LOB for column %d (%s) "
                        "- columnSize=%lu",
                        i, useWideChar ? "SQL_C_WCHAR" : "SQL_C_CHAR", (unsigned long)columnSize);
                    if (useWideChar) {
                        row.append(FetchLobColumnData(hStmt, i, SQL_C_WCHAR, true, false,
                                                      "utf-16le", messages, true));
                    } else {
                        row.append(FetchLobColumnData(hStmt, i, SQL_C_CHAR, false, false,
                                                      effectiveCharEnc, messages));
                    }
                } else if (useWideChar) {
                    // Wide-char path: fetch VARCHAR data as SQL_C_WCHAR
                    uint64_t fetchBufferSize =
                        (columnSize + 1) * sizeof(SQLWCHAR);  // +1 for null terminator
                    std::vector<SQLWCHAR> dataBuffer(columnSize + 1);
                    SQLLEN dataLen = INVALID_FETCH_INDICATOR;
                    ret = CancellableGetData(hStmt, i, SQL_C_WCHAR, dataBuffer.data(), fetchBufferSize,
                                         &dataLen);
                    CaptureFetchDiagnostics(
                        hStmt, ret, messages,
                        ret == SQL_SUCCESS_WITH_INFO &&
                            (dataLen == SQL_NO_TOTAL ||
                             dataLen >= static_cast<SQLLEN>(fetchBufferSize)));
                    if (SQL_SUCCEEDED(ret)) {
                        if (dataLen > 0) {
                            ValidateWideCharByteLength(dataLen);
                            uint64_t numCharsInData = dataLen / sizeof(SQLWCHAR);
                            if (numCharsInData < dataBuffer.size()) {
                                // Construct with explicit length: SQLGetData reports the
                                // exact number of characters via dataLen, so do not rely on
                                // null termination. This preserves embedded NULs and avoids
                                // any risk of reading past the valid range if the driver
                                // omits the terminator.
                                const char* textData =
                                    reinterpret_cast<const char*>(dataBuffer.data());
                                Py_ssize_t textSize =
                                    static_cast<Py_ssize_t>(numCharsInData * sizeof(SQLWCHAR));
                                py::object text;
                                if (OutputConverters::enabled(converters, i - 1))
                                    text = OutputConverters::text(textData, textSize);
                                row.append(text ? text
                                                : FetchText::from_utf16_native(textData, textSize));
                                LOG("SQLGetData: CHAR column %d fetched as WCHAR, "
                                    "length=%lu",
                                    i, (unsigned long)numCharsInData);
                            } else {
                                // Buffer too small, fallback to streaming
                                LOG("SQLGetData: CHAR column %d (WCHAR path) data "
                                    "truncated, using streaming LOB",
                                    i);
                                row.append(FetchLobColumnData(hStmt, i, SQL_C_WCHAR, true, false,
                                                              "utf-16le", messages, true));
                            }
                        } else if (dataLen == SQL_NULL_DATA) {
                            LOG("SQLGetData: Column %d is NULL (CHAR via WCHAR)", i);
                            row.append(py::none());
                        } else if (dataLen == 0) {
                            row.append(py::str(""));
                        } else if (dataLen == SQL_NO_TOTAL) {
                            // Driver cannot report total length up front; this is
                            // NOT a NULL value. Fall back to streaming via
                            // FetchLobColumnData (repeated SQLGetData chunks) so
                            // we don't silently lose data.
                            LOG("SQLGetData: SQL_NO_TOTAL for column %d (CHAR via WCHAR), "
                                "streaming via FetchLobColumnData",
                                i);
                            row.append(FetchLobColumnData(hStmt, i, SQL_C_WCHAR, true, false,
                                                          "utf-16le", messages, true));
                        } else if (dataLen < 0) {
                            LOG("SQLGetData: Unexpected negative data length "
                                "for column %d - dataType=%d, dataLen=%ld",
                                i, dataType, (long)dataLen);
                            ThrowStdException("SQLGetData returned an unexpected negative "
                                              "data length");
                        }
                    } else {
                        // Surface driver errors instead of silently returning NULL.
                        // Returning py::none() here would be indistinguishable from
                        // a genuine SQL NULL value to the Python caller and is a
                        // data-integrity risk.
                        LOG_ERROR("SQLGetData: Error retrieving data for column %d "
                                  "(CHAR via WCHAR) - SQLRETURN=%d",
                                  i, ret);
                        ThrowStdException("SQLGetData failed for CHAR/VARCHAR column "
                                          "fetched as SQL_C_WCHAR");
                    }
                } else {
                    // Allocate columnSize * 4 + 1 on ALL platforms (no #if guard).
                    //
                    // Why this differs from SQLBindColums / FetchBatchData:
                    // Those two functions use #if to apply *4 only on Linux/macOS,
                    // because on Windows with a non-UTF-8 collation (e.g. CP1252)
                    // each character occupies exactly 1 byte, so *1 suffices and
                    // saves memory across the entire batch (fetchSize × numCols
                    // buffers).
                    //
                    // SQLGetData_wrap allocates a single temporary buffer per
                    // column per row, so the over-allocation cost is negligible.
                    // Using *4 unconditionally here keeps the code simple and
                    // correct on every platform—including Windows with a UTF-8
                    // collation where multi-byte chars could otherwise cause
                    // truncation at the exact column boundary (e.g. CP1252 é in
                    // VARCHAR(10)).
                    uint64_t fetchBufferSize = columnSize * 4 + 1 /* null-termination */;
                    std::vector<SQLCHAR> dataBuffer(fetchBufferSize);
                    SQLLEN dataLen = INVALID_FETCH_INDICATOR;
                    ret = CancellableGetData(hStmt, i, SQL_C_CHAR, dataBuffer.data(), dataBuffer.size(),
                                         &dataLen);
                    CaptureFetchDiagnostics(
                        hStmt, ret, messages,
                        ret == SQL_SUCCESS_WITH_INFO &&
                            (dataLen == SQL_NO_TOTAL ||
                             dataLen >= static_cast<SQLLEN>(dataBuffer.size())));
                    if (SQL_SUCCEEDED(ret)) {
                        // columnSize is in chars, dataLen is in bytes
                        if (dataLen > 0) {
                            uint64_t numCharsInData = dataLen / sizeof(SQLCHAR);
                            if (numCharsInData < dataBuffer.size()) {
                                // SQLGetData will null-terminate the data
                                // Use Python's codec system to decode bytes.
                                const std::string decodeEncoding =
                                    GetEffectiveCharDecoding(effectiveCharEnc);
                                py::bytes raw_bytes(reinterpret_cast<char*>(dataBuffer.data()),
                                                    static_cast<size_t>(dataLen));
                                try {
                                    py::object decoded =
                                        raw_bytes.attr("decode")(decodeEncoding, "strict");
                                    row.append(decoded);
                                    LOG("SQLGetData: CHAR column %d decoded with '%s', %zu bytes "
                                        "-> %zu chars",
                                        i, decodeEncoding.c_str(), (size_t)dataLen,
                                        py::len(decoded));
                                } catch (const py::error_already_set& e) {
                                    LOG_ERROR(
                                        "SQLGetData: Failed to decode CHAR column %d with '%s': %s",
                                        i, decodeEncoding.c_str(), e.what());
                                    // Return raw bytes as fallback
                                    row.append(raw_bytes);
                                }
                            } else {
                                // Buffer too small, fallback to streaming
                                LOG("SQLGetData: CHAR column %d data truncated "
                                    "(buffer_size=%zu), using streaming LOB",
                                    i, dataBuffer.size());
                                row.append(FetchLobColumnData(hStmt, i, SQL_C_CHAR, false, false,
                                                              effectiveCharEnc, messages));
                            }
                        } else if (dataLen == SQL_NULL_DATA) {
                            LOG("SQLGetData: Column %d is NULL (CHAR)", i);
                            row.append(py::none());
                        } else if (dataLen == 0) {
                            row.append(py::str(""));
                        } else if (dataLen == SQL_NO_TOTAL) {
                            // Driver cannot report total length up front; this is
                            // NOT a NULL value. Fall back to streaming via
                            // FetchLobColumnData (repeated SQLGetData chunks) so
                            // we don't silently lose data.
                            LOG("SQLGetData: SQL_NO_TOTAL for column %d (SQL_CHAR), "
                                "streaming via FetchLobColumnData",
                                i);
                            row.append(FetchLobColumnData(hStmt, i, SQL_C_CHAR, false, false,
                                                          effectiveCharEnc, messages));
                        } else if (dataLen < 0) {
                            LOG("SQLGetData: Unexpected negative data length "
                                "for column %d - dataType=%d, dataLen=%ld",
                                i, dataType, (long)dataLen);
                            ThrowStdException("SQLGetData returned an unexpected negative "
                                              "data length");
                        }
                    } else {
                        // Surface driver errors instead of silently returning NULL.
                        // Returning py::none() here would be indistinguishable from
                        // a genuine SQL NULL value to the Python caller and is a
                        // data-integrity risk.
                        LOG_ERROR("SQLGetData: Error retrieving data for column %d "
                                  "(SQL_CHAR) - SQLRETURN=%d",
                                  i, ret);
                        ThrowStdException("SQLGetData failed for SQL_CHAR/VARCHAR column");
                    }
                }
                break;
            }
            case SQL_SS_JSON:
            case SQL_SS_XML: {
                LOG("SQLGetData: Streaming JSON/XML for column %d", i);
                row.append(
                    FetchLobColumnData(hStmt, i, SQL_C_WCHAR, true, false, "utf-16le", messages));
                break;
            }
            case SQL_WCHAR:
            case SQL_WVARCHAR:
            case SQL_WLONGVARCHAR: {
                if (columnSize == SQL_NO_TOTAL || columnSize > 4000) {
                    LOG("SQLGetData: Streaming LOB for column %d (SQL_C_WCHAR) "
                        "- columnSize=%lu",
                        i, (unsigned long)columnSize);
                    row.append(FetchLobColumnData(hStmt, i, SQL_C_WCHAR, true, false, "utf-16le",
                                                  messages));
                } else {
                    uint64_t fetchBufferSize =
                        (columnSize + 1) * sizeof(SQLWCHAR);  // +1 for null terminator
                    std::vector<SQLWCHAR> dataBuffer(columnSize + 1);
                    SQLLEN dataLen = INVALID_FETCH_INDICATOR;
                    ret = CancellableGetData(hStmt, i, SQL_C_WCHAR, dataBuffer.data(), fetchBufferSize,
                                         &dataLen);
                    CaptureFetchDiagnostics(
                        hStmt, ret, messages,
                        ret == SQL_SUCCESS_WITH_INFO &&
                            (dataLen == SQL_NO_TOTAL ||
                             dataLen >= static_cast<SQLLEN>(fetchBufferSize)));
                    if (SQL_SUCCEEDED(ret)) {
                        if (dataLen > 0) {
                            ValidateWideCharByteLength(dataLen);
                            uint64_t numCharsInData = dataLen / sizeof(SQLWCHAR);
                            if (numCharsInData < dataBuffer.size()) {
                                // Construct with explicit length: SQLGetData reports the
                                // exact number of characters via dataLen, so do not rely on
                                // null termination. This preserves embedded NULs and avoids
                                // any risk of reading past the valid range if the driver
                                // omits the terminator.
                                const char* textData =
                                    reinterpret_cast<const char*>(dataBuffer.data());
                                Py_ssize_t textSize =
                                    static_cast<Py_ssize_t>(numCharsInData * sizeof(SQLWCHAR));
                                py::object text;
                                if (dataType != SQL_SS_VARIANT &&
                                    OutputConverters::enabled(converters, i - 1))
                                    text = OutputConverters::text(textData, textSize);
                                row.append(text ? text
                                                : batchText
                                                      ? steal(FetchText::decode_batch_utf16_native(
                                                            dataBuffer.data(), numCharsInData))
                                                      : FetchText::from_utf16_native(textData,
                                                                                     textSize));
                                LOG("SQLGetData: Appended NVARCHAR string "
                                    "length=%lu for column %d",
                                    (unsigned long)numCharsInData, i);
                            } else {
                                // Buffer too small, fallback to streaming
                                LOG("SQLGetData: NVARCHAR column %d data "
                                    "truncated, using streaming LOB",
                                    i);
                                row.append(FetchLobColumnData(hStmt, i, SQL_C_WCHAR, true, false,
                                                              "utf-16le", messages));
                            }
                        } else if (dataLen == SQL_NULL_DATA) {
                            LOG("SQLGetData: Column %d is NULL (NVARCHAR)", i);
                            row.append(py::none());
                        } else if (dataLen == 0) {
                            row.append(py::str(""));
                        } else if (dataLen == SQL_NO_TOTAL) {
                            // Driver cannot report total length up front; this is
                            // NOT a NULL value. Fall back to streaming via
                            // FetchLobColumnData (repeated SQLGetData chunks) so
                            // we don't silently lose data.
                            LOG("SQLGetData: SQL_NO_TOTAL for column %d (NVARCHAR), "
                                "streaming via FetchLobColumnData",
                                i);
                            row.append(FetchLobColumnData(hStmt, i, SQL_C_WCHAR, true, false,
                                                          "utf-16le", messages));
                        } else if (dataLen < 0) {
                            LOG("SQLGetData: Unexpected negative data length "
                                "for column %d (NVARCHAR) - dataLen=%ld",
                                i, (long)dataLen);
                            ThrowStdException("SQLGetData returned an unexpected negative "
                                              "data length");
                        }
                    } else {
                        // Surface driver errors instead of silently returning NULL.
                        // Returning py::none() here would be indistinguishable from
                        // a genuine SQL NULL value to the Python caller and is a
                        // data-integrity risk.
                        LOG_ERROR("SQLGetData: Error retrieving data for column %d "
                                  "(NVARCHAR) - SQLRETURN=%d",
                                  i, ret);
                        ThrowStdException("SQLGetData failed for NVARCHAR column");
                    }
                }
                break;
            }
            case SQL_INTEGER: {
                SQLINTEGER intValue;
                SQLLEN indicator = 0;
                ret = CancellableGetData(hStmt, i, SQL_C_LONG, &intValue, 0, &indicator);
                CaptureFetchDiagnostics(hStmt, ret, messages);
                ValidateDirectFetchDataLength(ret, effectiveDataType, indicator);
                if (SQL_SUCCEEDED(ret) && indicator != SQL_NULL_DATA) {
                    row.append(static_cast<int>(intValue));
                } else {
                    row.append(py::none());
                }
                break;
            }
            case SQL_SMALLINT: {
                SQLSMALLINT smallIntValue;
                SQLLEN indicator = 0;
                ret = CancellableGetData(hStmt, i, SQL_C_SHORT, &smallIntValue, 0, &indicator);
                CaptureFetchDiagnostics(hStmt, ret, messages);
                ValidateDirectFetchDataLength(ret, effectiveDataType, indicator);
                if (SQL_SUCCEEDED(ret) && indicator == SQL_NULL_DATA) {
                    row.append(py::none());
                    break;
                }
                if (SQL_SUCCEEDED(ret)) {
                    row.append(static_cast<int>(smallIntValue));
                } else {
                    LOG("SQLGetData: Error retrieving SQL_SMALLINT for column "
                        "%d - SQLRETURN=%d",
                        i, ret);
                    row.append(py::none());
                }
                break;
            }
            case SQL_REAL: {
                SQLREAL realValue;
                SQLLEN indicator = 0;
                ret = CancellableGetData(hStmt, i, SQL_C_FLOAT, &realValue, 0, &indicator);
                CaptureFetchDiagnostics(hStmt, ret, messages);
                ValidateDirectFetchDataLength(ret, effectiveDataType, indicator);
                if (SQL_SUCCEEDED(ret) && indicator == SQL_NULL_DATA) {
                    row.append(py::none());
                    break;
                }
                if (SQL_SUCCEEDED(ret)) {
                    row.append(realValue);
                } else {
                    LOG("SQLGetData: Error retrieving SQL_REAL for column %d - "
                        "SQLRETURN=%d",
                        i, ret);
                    row.append(py::none());
                }
                break;
            }
            case SQL_DECIMAL:
            case SQL_NUMERIC: {
                SQLCHAR numericStr[MAX_DIGITS_IN_NUMERIC] = {0};
                SQLLEN indicator = INVALID_FETCH_INDICATOR;

                ret = CancellableGetData(hStmt, i, SQL_C_CHAR, numericStr, sizeof(numericStr),
                                     &indicator);
                CaptureFetchDiagnostics(hStmt, ret, messages);

                if (SQL_SUCCEEDED(ret) && indicator == SQL_NULL_DATA) {
                    row.append(py::none());
                    break;
                }
                if (SQL_SUCCEEDED(ret)) {
                    if (indicator == SQL_NULL_DATA) {
                        row.append(py::none());
                        break;
                    }
                    ValidateDecimalDataLength(indicator);
                    try {
                        // Validate 'indicator' to avoid buffer overflow and
                        // fallback to a safe null-terminated read when length
                        // is unknown or out-of-range.
                        const char* cnum = reinterpret_cast<const char*>(numericStr);
                        size_t bufSize = sizeof(numericStr);
                        size_t safeLen = 0;

                        if (indicator > 0 && indicator <= static_cast<SQLLEN>(bufSize)) {
                            // indicator appears valid and within the buffer
                            // size
                            safeLen = static_cast<size_t>(indicator);
                        } else {
                            // indicator is unknown, zero, negative, or too
                            // large; determine length by searching for a
                            // terminating null (safe bounded scan)
                            for (size_t j = 0; j < bufSize; ++j) {
                                if (cnum[j] == '\0') {
                                    safeLen = j;
                                    break;
                                }
                            }
                            // if no null found, use the full buffer size as a
                            // conservative fallback
                            if (safeLen == 0 && bufSize > 0 && cnum[0] != '\0') {
                                safeLen = bufSize;
                            }
                        }
                        // Always use standard decimal point for Python Decimal
                        // parsing The decimal separator only affects display
                        // formatting, not parsing
                        py::object decimalObj =
                            PyTypeCache::get_decimal_class_obj()(py::str(cnum, safeLen));
                        row.append(decimalObj);
                    } catch (const py::error_already_set& e) {
                        // If conversion fails, append None
                        LOG("SQLGetData: Error converting to decimal for "
                            "column %d - %s",
                            i, e.what());
                        row.append(py::none());
                    }
                } else {
                    LOG("SQLGetData: Error retrieving SQL_NUMERIC/DECIMAL for "
                        "column %d - SQLRETURN=%d",
                        i, ret);
                    row.append(py::none());
                }
                break;
            }

            case SQL_DOUBLE:
            case SQL_FLOAT: {
                SQLDOUBLE doubleValue;
                SQLLEN indicator = 0;
                ret = CancellableGetData(hStmt, i, SQL_C_DOUBLE, &doubleValue, 0, &indicator);
                CaptureFetchDiagnostics(hStmt, ret, messages);
                ValidateDirectFetchDataLength(ret, effectiveDataType, indicator);
                if (SQL_SUCCEEDED(ret) && indicator == SQL_NULL_DATA) {
                    row.append(py::none());
                    break;
                }
                if (SQL_SUCCEEDED(ret)) {
                    row.append(doubleValue);
                } else {
                    LOG("SQLGetData: Error retrieving SQL_DOUBLE/FLOAT for "
                        "column %d - SQLRETURN=%d",
                        i, ret);
                    row.append(py::none());
                }
                break;
            }
            case SQL_BIGINT: {
                SQLBIGINT bigintValue;
                SQLLEN indicator = 0;
                ret = CancellableGetData(hStmt, i, SQL_C_SBIGINT, &bigintValue, 0, &indicator);
                CaptureFetchDiagnostics(hStmt, ret, messages);
                ValidateDirectFetchDataLength(ret, effectiveDataType, indicator);
                if (SQL_SUCCEEDED(ret) && indicator == SQL_NULL_DATA) {
                    row.append(py::none());
                    break;
                }
                if (SQL_SUCCEEDED(ret)) {
                    row.append(static_cast<long long>(bigintValue));
                } else {
                    LOG("SQLGetData: Error retrieving SQL_BIGINT for column %d "
                        "- SQLRETURN=%d",
                        i, ret);
                    row.append(py::none());
                }
                break;
            }
            case SQL_TYPE_DATE: {
                SQL_DATE_STRUCT dateValue;
                SQLLEN indicator = 0;
                ret = CancellableGetData(hStmt, i, SQL_C_TYPE_DATE, &dateValue, sizeof(dateValue),
                                     &indicator);
                CaptureFetchDiagnostics(hStmt, ret, messages);
                ValidateDirectFetchDataLength(ret, effectiveDataType, indicator);
                if (SQL_SUCCEEDED(ret) && indicator != SQL_NULL_DATA) {
                    row.append(
                        FetchTemporal::date(dateValue.year, dateValue.month, dateValue.day));
                } else {
                    row.append(py::none());
                }
                break;
            }
            case SQL_TYPE_TIME:
            case SQL_SS_TIME2: {
                SQL_SS_TIME2_STRUCT t2 = {};
                SQLLEN indicator = 0;
                ret = CancellableGetData(hStmt, i, SQL_C_SS_TIME2, &t2, sizeof(t2), &indicator);
                CaptureFetchDiagnostics(hStmt, ret, messages);
                ValidateDirectFetchDataLength(ret, effectiveDataType, indicator);
                if (SQL_SUCCEEDED(ret) && indicator != SQL_NULL_DATA) {
                    row.append(FetchTemporal::time(
                        t2.hour, t2.minute, t2.second, t2.fraction / 1000));  // ns to µs
                } else {
                    if (!SQL_SUCCEEDED(ret)) {
                        LOG("SQLGetData: Error retrieving SQL_SS_TIME2 for column "
                            "%d - SQLRETURN=%d",
                            i, ret);
                    }
                    row.append(py::none());
                }
                break;
            }
            case SQL_TIMESTAMP:
            case SQL_TYPE_TIMESTAMP:
            case SQL_DATETIME: {
                SQL_TIMESTAMP_STRUCT timestampValue;
                SQLLEN indicator = 0;
                ret = CancellableGetData(hStmt, i, SQL_C_TYPE_TIMESTAMP, &timestampValue,
                                     sizeof(timestampValue), &indicator);
                CaptureFetchDiagnostics(hStmt, ret, messages);
                ValidateDirectFetchDataLength(ret, effectiveDataType, indicator);
                if (SQL_SUCCEEDED(ret) && indicator == SQL_NULL_DATA) {
                    row.append(py::none());
                    break;
                }
                if (SQL_SUCCEEDED(ret)) {
                    row.append(FetchTemporal::datetime(
                        timestampValue.year, timestampValue.month, timestampValue.day,
                        timestampValue.hour, timestampValue.minute, timestampValue.second,
                        timestampValue.fraction / 1000  // Convert back ns to µs
                        ));
                } else {
                    LOG("SQLGetData: Error retrieving SQL_TYPE_TIMESTAMP for "
                        "column %d - SQLRETURN=%d",
                        i, ret);
                    row.append(py::none());
                }
                break;
            }
            case SQL_SS_TIMESTAMPOFFSET: {
                DateTimeOffset dtoValue;
                SQLLEN indicator = INVALID_FETCH_INDICATOR;
                ret = CancellableGetData(hStmt, i, SQL_C_SS_TIMESTAMPOFFSET, &dtoValue,
                                     sizeof(dtoValue), &indicator);
                CaptureFetchDiagnostics(hStmt, ret, messages);
                ValidateDirectFetchDataLength(ret, effectiveDataType, indicator);
                if (SQL_SUCCEEDED(ret) && indicator != SQL_NULL_DATA) {
                    LOG("SQLGetData: Retrieved DATETIMEOFFSET for column %d - "
                        "%d-%d-%d %d:%d:%d, fraction_ns=%u, tz_hour=%d, "
                        "tz_minute=%d",
                        i, dtoValue.year, dtoValue.month, dtoValue.day, dtoValue.hour,
                        dtoValue.minute, dtoValue.second, dtoValue.fraction, dtoValue.timezone_hour,
                        dtoValue.timezone_minute);

                    int totalMinutes = dtoValue.timezone_hour * 60 + dtoValue.timezone_minute;
                    // Validating offset
                    if (totalMinutes < -24 * 60 || totalMinutes > 24 * 60) {
                        std::ostringstream oss;
                        oss << "Invalid timezone offset from "
                               "SQL_SS_TIMESTAMPOFFSET_STRUCT: "
                            << totalMinutes << " minutes for column " << i;
                        ThrowStdException(oss.str());
                    }
                    // Convert fraction from ns to µs
                    int microseconds = dtoValue.fraction / 1000;
                    py::object datetime_module = py::module_::import("datetime");
                    py::object tzinfo = datetime_module.attr("timezone")(
                        datetime_module.attr("timedelta")(py::arg("minutes") = totalMinutes));
                    py::object py_dt = PyTypeCache::get_datetime_class_obj()(
                        dtoValue.year, dtoValue.month, dtoValue.day, dtoValue.hour, dtoValue.minute,
                        dtoValue.second, microseconds, tzinfo);
                    row.append(py_dt);
                } else {
                    LOG("SQLGetData: Error fetching DATETIMEOFFSET for column "
                        "%d - SQLRETURN=%d, indicator=%ld",
                        i, ret, (long)indicator);
                    row.append(py::none());
                }
                break;
            }
            case SQL_SS_UDT:
            case SQL_BINARY:
            case SQL_VARBINARY:
            case SQL_LONGVARBINARY: {
                // Use streaming for large VARBINARY (columnSize unknown or >
                // 8000)
                if (columnSize == SQL_NO_TOTAL || columnSize == 0 || columnSize > 8000) {
                    LOG("SQLGetData: Streaming LOB for column %d "
                        "(SQL_C_BINARY) - columnSize=%lu",
                        i, (unsigned long)columnSize);
                    row.append(
                        FetchLobColumnData(hStmt, i, SQL_C_BINARY, false, true, "", messages));
                } else {
                    // Small VARBINARY, fetch directly
                    std::vector<SQLCHAR> dataBuffer(columnSize);
                    SQLLEN dataLen = INVALID_FETCH_INDICATOR;
                    ret = CancellableGetData(hStmt, i, SQL_C_BINARY, dataBuffer.data(), columnSize,
                                         &dataLen);
                    CaptureFetchDiagnostics(hStmt, ret, messages,
                                            ret == SQL_SUCCESS_WITH_INFO &&
                                                (dataLen == SQL_NO_TOTAL ||
                                                 dataLen > static_cast<SQLLEN>(columnSize)));

                    if (SQL_SUCCEEDED(ret)) {
                        if (dataLen > 0) {
                            if (static_cast<size_t>(dataLen) <= columnSize) {
                                row.append(py::bytes(
                                    reinterpret_cast<const char*>(dataBuffer.data()), dataLen));
                            } else {
                                row.append(FetchLobColumnData(hStmt, i, SQL_C_BINARY, false, true,
                                                              "", messages));
                            }
                        } else if (dataLen == SQL_NULL_DATA) {
                            row.append(py::none());
                        } else if (dataLen == 0) {
                            row.append(py::bytes(""));
                        } else {
                            std::ostringstream oss;
                            oss << "Unexpected negative length (" << dataLen
                                << ") returned by SQLGetData. ColumnID=" << i
                                << ", dataType=" << dataType << ", bufferSize=" << columnSize;
                            LOG("SQLGetData: %s", oss.str().c_str());
                            ThrowStdException(oss.str());
                        }
                    } else {
                        LOG("SQLGetData: Error retrieving VARBINARY data for "
                            "column %d - SQLRETURN=%d",
                            i, ret);
                        row.append(py::none());
                    }
                }
                break;
            }
            case SQL_TINYINT: {
                SQLCHAR tinyIntValue;
                SQLLEN indicator = 0;
                ret = CancellableGetData(hStmt, i, SQL_C_TINYINT, &tinyIntValue, 0, &indicator);
                CaptureFetchDiagnostics(hStmt, ret, messages);
                ValidateDirectFetchDataLength(ret, effectiveDataType, indicator);
                if (SQL_SUCCEEDED(ret) && indicator == SQL_NULL_DATA) {
                    row.append(py::none());
                    break;
                }
                if (SQL_SUCCEEDED(ret)) {
                    row.append(static_cast<int>(tinyIntValue));
                } else {
                    LOG("SQLGetData: Error retrieving SQL_TINYINT for column "
                        "%d - SQLRETURN=%d",
                        i, ret);
                    row.append(py::none());
                }
                break;
            }
            case SQL_BIT: {
                SQLCHAR bitValue;
                SQLLEN indicator = 0;
                ret = CancellableGetData(hStmt, i, SQL_C_BIT, &bitValue, 0, &indicator);
                CaptureFetchDiagnostics(hStmt, ret, messages);
                ValidateDirectFetchDataLength(ret, effectiveDataType, indicator);
                if (SQL_SUCCEEDED(ret) && indicator == SQL_NULL_DATA) {
                    row.append(py::none());
                    break;
                }
                if (SQL_SUCCEEDED(ret)) {
                    row.append(static_cast<bool>(bitValue));
                } else {
                    LOG("SQLGetData: Error retrieving SQL_BIT for column %d - "
                        "SQLRETURN=%d",
                        i, ret);
                    row.append(py::none());
                }
                break;
            }
#if (ODBCVER >= 0x0350)
            case SQL_GUID: {
                SQLGUID guidValue;
                SQLLEN indicator = INVALID_FETCH_INDICATOR;
                ret =
                    CancellableGetData(hStmt, i, SQL_C_GUID, &guidValue, sizeof(guidValue), &indicator);
                CaptureFetchDiagnostics(hStmt, ret, messages);
                ValidateDirectFetchDataLength(ret, effectiveDataType, indicator);

                if (SQL_SUCCEEDED(ret) && indicator != SQL_NULL_DATA) {
                    std::vector<char> guid_bytes(16);
                    guid_bytes[0] = ((char*)&guidValue.Data1)[3];
                    guid_bytes[1] = ((char*)&guidValue.Data1)[2];
                    guid_bytes[2] = ((char*)&guidValue.Data1)[1];
                    guid_bytes[3] = ((char*)&guidValue.Data1)[0];
                    guid_bytes[4] = ((char*)&guidValue.Data2)[1];
                    guid_bytes[5] = ((char*)&guidValue.Data2)[0];
                    guid_bytes[6] = ((char*)&guidValue.Data3)[1];
                    guid_bytes[7] = ((char*)&guidValue.Data3)[0];
                    std::memcpy(&guid_bytes[8], guidValue.Data4, sizeof(guidValue.Data4));

                    py::bytes py_guid_bytes(guid_bytes.data(), guid_bytes.size());
                    py::object uuid_obj =
                        PyTypeCache::get_uuid_class_obj()(py::arg("bytes") = py_guid_bytes);
                    row.append(uuid_obj);
                } else if (indicator == SQL_NULL_DATA) {
                    row.append(py::none());
                } else {
                    LOG("SQLGetData: Error retrieving SQL_GUID for column %d - "
                        "SQLRETURN=%d, indicator=%ld",
                        i, ret, (long)indicator);
                    row.append(py::none());
                }
                break;
            }
#endif
            default:
                std::ostringstream errorString;
                errorString << "Unsupported data type for column - " << columnName << ", Type - "
                            << effectiveDataType << ", column ID - " << i;
                LOG("SQLGetData: %s", errorString.str().c_str());
                ThrowStdException(errorString.str());
                break;
        }
        if (ret < 0)
            return ret;
        if (!SQL_SUCCEEDED(ret)) {
            complete = false;
        }
    }
    if (!complete) {
        StatementHandle->clearResult();
    } else if (pending && pending->columns.size() == colCount) {
        pending->completeResult = completeResult;
        StatementHandle->resultMetadata.publish(snapshot.generation, std::move(pending));
    } else if (completeResult && metadata && !metadata->completeResult) {
        auto completeMetadata = std::make_shared<ResultMetadata>(*metadata);
        completeMetadata->completeResult = true;
        StatementHandle->resultMetadata.publish(snapshot.generation, std::move(completeMetadata));
    }
    return ret;
}

SQLRETURN SQLGetData_wrap(SqlHandlePtr StatementHandle, SQLUSMALLINT colCount, py::list& row,
                          const std::string& charEncoding = "utf-16le",
                          const std::string& wcharEncoding = "utf-16le",
                          int charCtype = SQL_C_WCHAR, py::handle messages = {},
                          py::handle converters = {}) {
    return GetRowData(StatementHandle, colCount, row, charEncoding, wcharEncoding, charCtype,
                      messages, StatementHandle->resultMetadata.snapshot(), false, converters);
}

// An unbound, exactly-one-row fetch shared by fetchone and eligible fetchmany(1).
// No buffers or ODBC pointers survive the call.
static SQLRETURN FetchSingleRow(const SqlHandlePtr& handle, py::list& row,
                                const std::string& charEncoding,
                                const std::string& wcharEncoding, int charCtype,
                                py::handle messages, py::handle converters = {},
                                bool batchText = false) {
    PERF_TIMER("FetchSingleRow");
    SQLRETURN ret = SQL_ERROR;
    ResultMetadataFailureGuard metadataFailure(handle->resultMetadata, ret);
    SQLHSTMT hStmt = handle->get();
    if (!handle->fetchColumnsUnbound) {
        {
            PERF_TIMER("FetchSingleRow::SQL_UNBIND");
            ret = SQLFreeStmt_ptr(hStmt, SQL_UNBIND);
        }
        CaptureFetchDiagnostics(hStmt, ret, messages);
        if (!SQL_SUCCEEDED(ret))
            return ret;
        handle->fetchColumnsUnbound = true;
    }
    ret = CancellableCall(hStmt, [&] { return SQLFetch_ptr(hStmt); });
    CaptureFetchDiagnostics(hStmt, ret, messages);
    if (SQL_SUCCEEDED(ret)) {
        const auto snapshot = handle->resultMetadata.snapshot();
        const auto colCount = snapshot.metadata && snapshot.metadata->completeResult
                                  ? static_cast<SQLSMALLINT>(snapshot.metadata->columns.size())
                                  : SQLNumResultCols_wrap(handle, messages);
        ret = GetRowData(handle, colCount, row, charEncoding, wcharEncoding, charCtype, messages,
                          snapshot, true, converters, batchText);
    }
    return ret;
}

SQLRETURN SQLFetchScroll_wrap(SqlHandlePtr StatementHandle, SQLSMALLINT FetchOrientation,
                              SQLLEN FetchOffset, py::list& row_data) {
    PERF_TIMER("SQLFetchScroll_wrap");
    LOG("SQLFetchScroll_wrap: Fetching with scroll orientation=%d, offset=%ld", FetchOrientation,
        (long)FetchOffset);
    if (!SQLFetchScroll_ptr) {
        LOG("SQLFetchScroll_wrap: Function pointer not initialized. Loading "
            "the driver.");
        DriverLoader::getInstance().loadDriver();  // Load the driver
    }
    if (StatementHandle->pendingArrowRows()) {
        if (FetchOrientation != SQL_FETCH_NEXT) {
            ThrowStdException("Only SQL_FETCH_NEXT is supported while Arrow rows remain pending");
        }
        SQLRETURN ret = SQLFetch_wrap(StatementHandle);
        CheckFetchError(StatementHandle, ret);
        if (SQL_SUCCEEDED(ret) && row_data.size() == 0) {
            const SQLSMALLINT colCount = SQLNumResultCols_wrap(StatementHandle);
            ret = SQLGetData_wrap(StatementHandle, colCount, row_data);
        }
        return ret;
    }

    // Unbind any columns from previous fetch operations to avoid memory
    // corruption
    CheckFetchError(StatementHandle, SQLFreeStmt_ptr(StatementHandle->get(), SQL_UNBIND));

    // Perform scroll operation
    SQLRETURN ret = SQL_ERROR;
    ResultMetadataFailureGuard metadataFailure(StatementHandle->resultMetadata, ret);
    ret = CancellableCall(StatementHandle->get(), [&] {
        return SQLFetchScroll_ptr(StatementHandle->get(), FetchOrientation, FetchOffset);
    });
    CheckFetchError(StatementHandle, ret);

    // If successful and caller wants data, retrieve it
    if (SQL_SUCCEEDED(ret) && row_data.size() == 0) {
        // Get column count
        SQLSMALLINT colCount = SQLNumResultCols_wrap(StatementHandle);

        // Get the data in a consistent way with other fetch methods
        ret = SQLGetData_wrap(StatementHandle, colCount, row_data);
    }

    return ret;
}

static size_t CheckedFetchBufferBytes(size_t count, size_t itemSize, size_t terminator = 0) {
    const size_t limit = static_cast<size_t>(std::numeric_limits<SQLLEN>::max());
    if (itemSize == 0 || terminator > limit || count > (limit - terminator) / itemSize)
        throw std::length_error("Fetch buffer size exceeds supported limits");
    return count * itemSize + terminator;
}

static size_t BoundColumnBufferBytes(SQLSMALLINT dataType, SQLULEN columnSize, int charCtype) {
    switch (dataType) {
        case SQL_CHAR:
        case SQL_VARCHAR:
        case SQL_LONGVARCHAR:
            HandleZeroColumnSizeAtFetch(columnSize);
            if (charCtype == SQL_C_WCHAR)
                return CheckedFetchBufferBytes(columnSize, sizeof(SQLWCHAR), sizeof(SQLWCHAR));
#if defined(__APPLE__) || defined(__linux__)
            return CheckedFetchBufferBytes(columnSize, 4, 1);
#else
            return CheckedFetchBufferBytes(columnSize, sizeof(SQLCHAR), sizeof(SQLCHAR));
#endif
        case SQL_WCHAR:
        case SQL_WVARCHAR:
        case SQL_WLONGVARCHAR:
            HandleZeroColumnSizeAtFetch(columnSize);
            return CheckedFetchBufferBytes(columnSize, sizeof(SQLWCHAR), sizeof(SQLWCHAR));
        case SQL_INTEGER:
            return sizeof(SQLINTEGER);
        case SQL_SMALLINT:
            return sizeof(SQLSMALLINT);
        case SQL_TINYINT:
        case SQL_BIT:
            return sizeof(SQLCHAR);
        case SQL_REAL:
            return sizeof(SQLREAL);
        case SQL_FLOAT:
        case SQL_DOUBLE:
            return sizeof(SQLDOUBLE);
        case SQL_DECIMAL:
        case SQL_NUMERIC:
            return MAX_DIGITS_IN_NUMERIC * sizeof(SQLCHAR);
        case SQL_TIMESTAMP:
        case SQL_TYPE_TIMESTAMP:
        case SQL_DATETIME:
            return sizeof(SQL_TIMESTAMP_STRUCT);
        case SQL_BIGINT:
            return sizeof(SQLBIGINT);
        case SQL_TYPE_DATE:
            return sizeof(SQL_DATE_STRUCT);
        case SQL_SS_TIME2:
            return sizeof(SQL_SS_TIME2_STRUCT);
        case SQL_GUID:
            return sizeof(SQLGUID);
        case SQL_SS_UDT:
        case SQL_BINARY:
        case SQL_VARBINARY:
        case SQL_LONGVARBINARY:
            HandleZeroColumnSizeAtFetch(columnSize);
            return CheckedFetchBufferBytes(columnSize, sizeof(SQLCHAR));
        case SQL_SS_TIMESTAMPOFFSET:
            return sizeof(DateTimeOffset);
        default:
            ThrowStdException("Unsupported bound fetch data type: " + std::to_string(dataType));
            return 0;
    }
}

void ColumnBuffers::ReleasePages::operator()(void* address) const noexcept {
#ifdef _WIN32
    VirtualFree(address, 0, MEM_RELEASE);
#else
    munmap(address, bytes);
#endif
}

static ColumnBuffers::TextPages AllocateTextPages(size_t bytes) {
#ifdef _WIN32
    void* data = VirtualAlloc(nullptr, bytes, MEM_RESERVE | MEM_COMMIT, PAGE_READWRITE);
    if (!data)
#else
    void* data = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (data == MAP_FAILED)
#endif
        throw std::bad_alloc();
    return ColumnBuffers::TextPages(data, ColumnBuffers::ReleasePages{bytes});
}

static constexpr size_t minPagedTextStride = 4096;

template <typename T>
static T* AllocateBoundText(ColumnBuffers& buffers, std::vector<std::vector<T>>& ordinary,
                            size_t index, size_t stride, size_t bytes, size_t& reserved,
                            bool allowPages) {
    // Keep small, densely spaced bindings on the heap. For large slots an
    // anonymous mapping supplies zeroes without faulting in every unused page.
    if (!allowPages || stride < minPagedTextStride || bytes < 64 * 1024) {
        ResizeNativeFetchBuffer(ordinary[index], bytes / sizeof(T), reserved);
        return ordinary[index].data();
    }
    ReserveNativeFetchBytes(reserved, bytes, 1);
    if (buffers.textPages.empty())
        buffers.textPages.resize(ordinary.size());
    buffers.textPages[index] = AllocateTextPages(bytes);
    return static_cast<T*>(buffers.textPages[index].get());
}

// For column in the result set, binds a buffer to retrieve column data
// TODO: Move to anonymous namespace, since it is not used outside this file
template <typename Metadata>
SQLRETURN SQLBindColums(SQLHSTMT hStmt, ColumnBuffers& buffers, const Metadata& columnNames,
                        SQLUSMALLINT numCols, int fetchSize, size_t& reservedBytes,
                        int charCtype = SQL_C_WCHAR, py::handle messages = {}, bool pageText = false) {
    PERF_TIMER("SQLBindColums");
    struct UnbindOnFailure {
        SQLHSTMT hStmt;
        bool active = true;
        ~UnbindOnFailure() {
            if (active) {
                SQLFreeStmt_ptr(hStmt, SQL_UNBIND);
            }
        }
    } unbindOnFailure{hStmt};
    SQLRETURN ret = SQL_SUCCESS;
    const bool useWideChar = (charCtype == SQL_C_WCHAR);
    // Bind columns based on their data types
    for (SQLUSMALLINT col = 1; col <= numCols; col++) {
        const auto& columnMeta = GetFetchColumnMetadata(columnNames, col - 1);
        SQLSMALLINT dataType = GetFetchColumnType(columnMeta);
        SQLULEN columnSize = GetFetchColumnSize(columnMeta);
        const size_t bufferBytes = BoundColumnBufferBytes(dataType, columnSize, charCtype);
        const size_t batchBytes = CheckedFetchBufferBytes(fetchSize, bufferBytes);

        switch (dataType) {
            case SQL_CHAR:
            case SQL_VARCHAR:
            case SQL_LONGVARCHAR:
            case SQL_WCHAR:
            case SQL_WVARCHAR:
            case SQL_WLONGVARCHAR: {
                const bool wide = useWideChar || dataType == SQL_WCHAR ||
                                  dataType == SQL_WVARCHAR || dataType == SQL_WLONGVARCHAR;
                SQLPOINTER data;
                if (wide)
                    data = AllocateBoundText(buffers, buffers.wcharBuffers, col - 1, bufferBytes,
                                             batchBytes, reservedBytes, pageText);
                else
                    data = AllocateBoundText(buffers, buffers.charBuffers, col - 1, bufferBytes,
                                             batchBytes, reservedBytes, pageText);
                ret = SQLBindCol_ptr(hStmt, col, wide ? SQL_C_WCHAR : SQL_C_CHAR, data, bufferBytes,
                                     buffers.indicators[col - 1].data());
                break;
            }
            case SQL_INTEGER:
                ResizeNativeFetchBuffer(buffers.intBuffers[col - 1], fetchSize, reservedBytes);
                ret = SQLBindCol_ptr(hStmt, col, SQL_C_SLONG, buffers.intBuffers[col - 1].data(),
                                     sizeof(SQLINTEGER), buffers.indicators[col - 1].data());
                break;
            case SQL_SMALLINT:
                ResizeNativeFetchBuffer(buffers.smallIntBuffers[col - 1], fetchSize, reservedBytes);
                ret = SQLBindCol_ptr(hStmt, col, SQL_C_SSHORT,
                                     buffers.smallIntBuffers[col - 1].data(), sizeof(SQLSMALLINT),
                                     buffers.indicators[col - 1].data());
                break;
            case SQL_TINYINT:
                ResizeNativeFetchBuffer(buffers.charBuffers[col - 1], fetchSize, reservedBytes);
                ret = SQLBindCol_ptr(hStmt, col, SQL_C_TINYINT, buffers.charBuffers[col - 1].data(),
                                     sizeof(SQLCHAR), buffers.indicators[col - 1].data());
                break;
            case SQL_BIT:
                ResizeNativeFetchBuffer(buffers.charBuffers[col - 1], fetchSize, reservedBytes);
                ret = SQLBindCol_ptr(hStmt, col, SQL_C_BIT, buffers.charBuffers[col - 1].data(),
                                     sizeof(SQLCHAR), buffers.indicators[col - 1].data());
                break;
            case SQL_REAL:
                ResizeNativeFetchBuffer(buffers.realBuffers[col - 1], fetchSize, reservedBytes);
                ret = SQLBindCol_ptr(hStmt, col, SQL_C_FLOAT, buffers.realBuffers[col - 1].data(),
                                     sizeof(SQLREAL), buffers.indicators[col - 1].data());
                break;
            case SQL_DECIMAL:
            case SQL_NUMERIC:
                ResizeNativeFetchBuffer(
                    buffers.charBuffers[col - 1],
                    CheckedMultiplySize(fetchSize, MAX_DIGITS_IN_NUMERIC,
                                        "Native fetch buffer is too large"),
                    reservedBytes);
                ret = SQLBindCol_ptr(hStmt, col, SQL_C_CHAR, buffers.charBuffers[col - 1].data(),
                                     MAX_DIGITS_IN_NUMERIC * sizeof(SQLCHAR),
                                     buffers.indicators[col - 1].data());
                break;
            case SQL_DOUBLE:
            case SQL_FLOAT:
                ResizeNativeFetchBuffer(buffers.doubleBuffers[col - 1], fetchSize, reservedBytes);
                ret =
                    SQLBindCol_ptr(hStmt, col, SQL_C_DOUBLE, buffers.doubleBuffers[col - 1].data(),
                                   sizeof(SQLDOUBLE), buffers.indicators[col - 1].data());
                break;
            case SQL_TIMESTAMP:
            case SQL_TYPE_TIMESTAMP:
            case SQL_DATETIME:
                ResizeNativeFetchBuffer(buffers.timestampBuffers[col - 1], fetchSize,
                                        reservedBytes);
                ret = SQLBindCol_ptr(
                    hStmt, col, SQL_C_TYPE_TIMESTAMP, buffers.timestampBuffers[col - 1].data(),
                    sizeof(SQL_TIMESTAMP_STRUCT), buffers.indicators[col - 1].data());
                break;
            case SQL_BIGINT:
                ResizeNativeFetchBuffer(buffers.bigIntBuffers[col - 1], fetchSize, reservedBytes);
                ret =
                    SQLBindCol_ptr(hStmt, col, SQL_C_SBIGINT, buffers.bigIntBuffers[col - 1].data(),
                                   sizeof(SQLBIGINT), buffers.indicators[col - 1].data());
                break;
            case SQL_TYPE_DATE:
                ResizeNativeFetchBuffer(buffers.dateBuffers[col - 1], fetchSize, reservedBytes);
                ret =
                    SQLBindCol_ptr(hStmt, col, SQL_C_TYPE_DATE, buffers.dateBuffers[col - 1].data(),
                                   sizeof(SQL_DATE_STRUCT), buffers.indicators[col - 1].data());
                break;
            case SQL_SS_TIME2:
                ResizeNativeFetchBuffer(buffers.timeBuffers[col - 1], fetchSize, reservedBytes);
                ret =
                    SQLBindCol_ptr(hStmt, col, SQL_C_SS_TIME2, buffers.timeBuffers[col - 1].data(),
                                   sizeof(SQL_SS_TIME2_STRUCT), buffers.indicators[col - 1].data());
                break;
            case SQL_GUID:
                ResizeNativeFetchBuffer(buffers.guidBuffers[col - 1], fetchSize, reservedBytes);
                ret = SQLBindCol_ptr(hStmt, col, SQL_C_GUID, buffers.guidBuffers[col - 1].data(),
                                     sizeof(SQLGUID), buffers.indicators[col - 1].data());
                break;
            case SQL_SS_UDT:
            case SQL_BINARY:
            case SQL_VARBINARY:
            case SQL_LONGVARBINARY: {
                // TODO: handle variable length data correctly. This logic wont
                // suffice
                ResizeNativeFetchBuffer(buffers.charBuffers[col - 1], batchBytes, reservedBytes);
                ret = SQLBindCol_ptr(hStmt, col, SQL_C_BINARY, buffers.charBuffers[col - 1].data(),
                                     bufferBytes, buffers.indicators[col - 1].data());
                break;
            }
            case SQL_SS_TIMESTAMPOFFSET:
                ResizeNativeFetchBuffer(buffers.datetimeoffsetBuffers[col - 1], fetchSize,
                                        reservedBytes);
                ret = SQLBindCol_ptr(hStmt, col, SQL_C_SS_TIMESTAMPOFFSET,
                                     buffers.datetimeoffsetBuffers[col - 1].data(),
                                     bufferBytes,
                                     buffers.indicators[col - 1].data());
                break;
            default:
                std::string columnName = GetFetchColumnName(columnMeta);
                std::ostringstream errorString;
                errorString << "Unsupported data type for column - " << columnName.c_str()
                            << ", Type - " << dataType << ", column ID - " << col;
                LOG("SQLBindColums: %s", errorString.str().c_str());
                ThrowStdException(errorString.str());
                break;
        }
        if (!SQL_SUCCEEDED(ret)) {
            std::string columnName = GetFetchColumnName(columnMeta);
            std::ostringstream errorString;
            errorString << "Failed to bind column - " << columnName.c_str() << ", Type - "
                        << dataType << ", column ID - " << col;
            LOG("SQLBindColums: %s", errorString.str().c_str());
            ThrowStdException(errorString.str());
            return ret;
        }
        CaptureFetchDiagnostics(hStmt, ret, messages);
    }
    unbindOnFailure.active = false;
    return ret;
}

void ValidateFetchedRowCount(const ColumnBuffers& buffers, SQLUSMALLINT numCols,
                             SQLULEN numRowsFetched, int fetchSize) {
    if (numRowsFetched == 0) {
        ThrowStdException("Driver reported a successful fetch with zero rows");
    }
    if (numCols == 0) {
        ThrowStdException("Driver returned rows for a result set with no columns");
    }
    if (numRowsFetched > static_cast<SQLULEN>(fetchSize)) {
        ThrowStdException("Driver returned more rows than the requested fetch size");
    }
    for (SQLUSMALLINT col = 0; col < numCols; ++col) {
        if (numRowsFetched > buffers.indicators[col].size()) {
            ThrowStdException("Driver returned more rows than the allocated fetch buffers");
        }
    }
}

void ValidateArrowFetchedRowCount(SQLULEN numRowsFetched, int currentFetchSize,
                                  int spaceLeftInArrowBatch) {
    if (numRowsFetched == 0) {
        ThrowStdException("Driver reported a successful Arrow fetch with zero rows");
    }
    if (numRowsFetched > static_cast<SQLULEN>(currentFetchSize) ||
        numRowsFetched > static_cast<SQLULEN>(spaceLeftInArrowBatch)) {
        ThrowStdException("Driver returned more rows than the allocated Arrow buffers");
    }
}

// Fetch rows in batches
// TODO: Move to anonymous namespace, since it is not used outside this file
template <typename Metadata>
SQLRETURN ConvertBufferedRows(SQLHSTMT hStmt, ColumnBuffers& buffers, const Metadata& columnNames,
                         py::list& rows, SQLUSMALLINT numCols, SQLULEN& numRowsFetched,
                         const std::vector<SQLUSMALLINT>& lobColumns,
                         const std::string& charEncoding = "utf-16le", int charCtype = SQL_C_WCHAR,
                         py::handle messages = {}, py::handle converters = {}, SQLULEN firstRow = 0,
                         int bufferRows = 0) {
    // Pre-cache column metadata to avoid repeated dictionary lookups.
    // The vectors below are consumed later by construct_rows, so they are
    // declared at function scope; only the population work is wrapped in the
    // cache_column_metadata timer's block (an earlier version put the timer at
    // function scope, so it stayed active through construct_rows and made
    // metadata caching look like a dominant fetch cost).
    struct ColumnInfo {
        SQLSMALLINT dataType;
        SQLULEN columnSize;
        SQLULEN processedColumnSize;
        uint64_t fetchBufferSize;
        size_t fixedValueSize;
        bool isLob;
    };
    const bool useWideChar = (charCtype == SQL_C_WCHAR);
    std::vector<ColumnInfo> columnInfos(numCols);
    // Performance: Build function pointer dispatch table (once per batch).
    // This eliminates the switch statement from the hot loop - 10,000 rows × 10
    // cols reduces from 100,000 switch evaluations to just 10 switch evaluations.
    std::vector<ColumnProcessor> columnProcessors(numCols);
    std::vector<ColumnInfoExt> columnInfosExt(numCols);
    // Compute effective char encoding once for the batch (same for all columns)
    const std::string effectiveCharEnc = GetEffectiveCharDecoding(charEncoding);

    {
        PERF_TIMER("FetchBatchData::cache_column_metadata");
        for (SQLUSMALLINT col = 0; col < numCols; col++) {
            const auto& columnMeta = GetFetchColumnMetadata(columnNames, col);
            columnInfos[col].dataType = GetFetchColumnType(columnMeta);
            columnInfos[col].columnSize = GetFetchColumnSize(columnMeta);
            columnInfos[col].fixedValueSize =
                FixedFetchValueSize(columnInfos[col].dataType);
            columnInfos[col].isLob =
                std::find(lobColumns.begin(), lobColumns.end(), col + 1) != lobColumns.end();
            columnInfos[col].processedColumnSize = columnInfos[col].columnSize;
            HandleZeroColumnSizeAtFetch(columnInfos[col].processedColumnSize);

            SQLSMALLINT dt = columnInfos[col].dataType;
            if (dt == SQL_CHAR || dt == SQL_VARCHAR || dt == SQL_LONGVARCHAR ||
                dt == SQL_WCHAR || dt == SQL_WVARCHAR || dt == SQL_WLONGVARCHAR) {
                const bool wide = useWideChar ||
                    dt == SQL_WCHAR || dt == SQL_WVARCHAR || dt == SQL_WLONGVARCHAR;
                columnInfos[col].fetchBufferSize =
                    BoundColumnBufferBytes(dt, columnInfos[col].columnSize, charCtype) /
                    (wide ? sizeof(SQLWCHAR) : sizeof(SQLCHAR));
            } else {
                columnInfos[col].fetchBufferSize = columnInfos[col].processedColumnSize + 1;
            }
            if (bufferRows > 0) {
                const bool wide = ((dt == SQL_CHAR || dt == SQL_VARCHAR ||
                                    dt == SQL_LONGVARCHAR) && useWideChar) || dt == SQL_WCHAR ||
                                  dt == SQL_WVARCHAR || dt == SQL_WLONGVARCHAR ||
                                  dt == SQL_SS_XML || dt == SQL_SS_JSON;
                columnInfos[col].fetchBufferSize =
                    wide ? buffers.wcharBuffers[col].size() / bufferRows
                         : buffers.charBuffers[col].size() / bufferRows;
                if (dt == SQL_BINARY || dt == SQL_VARBINARY ||
                    dt == SQL_LONGVARBINARY || dt == SQL_SS_UDT) {
                    columnInfos[col].processedColumnSize = columnInfos[col].fetchBufferSize;
                }
            }
        }

        for (SQLUSMALLINT col = 0; col < numCols; col++) {
            // Populate extended column info for processors that need it
            columnInfosExt[col].dataType = columnInfos[col].dataType;
            columnInfosExt[col].columnSize = columnInfos[col].columnSize;
            columnInfosExt[col].processedColumnSize = columnInfos[col].processedColumnSize;
            columnInfosExt[col].fetchBufferSize = columnInfos[col].fetchBufferSize;
            columnInfosExt[col].isLob = columnInfos[col].isLob;
            columnInfosExt[col].charEncoding = effectiveCharEnc;
            columnInfosExt[col].messages = messages.ptr();
            columnInfosExt[col].converterText = OutputConverters::enabled(converters, col);
            columnInfosExt[col].isUtf8 = (effectiveCharEnc == "utf-8");
            // Set useWideChar for SQL_CHAR/VARCHAR columns when charCtype is SQL_C_WCHAR
            SQLSMALLINT dt = columnInfos[col].dataType;
            bool isCharType = (dt == SQL_CHAR || dt == SQL_VARCHAR || dt == SQL_LONGVARCHAR);
            columnInfosExt[col].useWideChar = (isCharType && useWideChar);

            // Map data type to processor function (switch executed once per column,
            // not per cell)
            SQLSMALLINT dataType = columnInfos[col].dataType;
            switch (dataType) {
                case SQL_INTEGER:
                    columnProcessors[col] = ColumnProcessors::ProcessInteger;
                    break;
                case SQL_SMALLINT:
                    columnProcessors[col] = ColumnProcessors::ProcessSmallInt;
                    break;
                case SQL_BIGINT:
                    columnProcessors[col] = ColumnProcessors::ProcessBigInt;
                    break;
                case SQL_TINYINT:
                    columnProcessors[col] = ColumnProcessors::ProcessTinyInt;
                    break;
                case SQL_BIT:
                    columnProcessors[col] = ColumnProcessors::ProcessBit;
                    break;
                case SQL_REAL:
                    columnProcessors[col] = ColumnProcessors::ProcessReal;
                    break;
                case SQL_DOUBLE:
                case SQL_FLOAT:
                    columnProcessors[col] = ColumnProcessors::ProcessDouble;
                    break;
                case SQL_CHAR:
                case SQL_VARCHAR:
                case SQL_LONGVARCHAR:
                    columnProcessors[col] = ColumnProcessors::ProcessChar;
                    if (useWideChar)
                        columnInfosExt[col].textData = buffers.textData(col, buffers.wcharBuffers);
                    else
                        columnInfosExt[col].textData = buffers.textData(col, buffers.charBuffers);
                    break;
                case SQL_WCHAR:
                case SQL_WVARCHAR:
                case SQL_WLONGVARCHAR:
                case SQL_SS_XML:
                case SQL_SS_JSON:
                    columnProcessors[col] = ColumnProcessors::ProcessWChar;
                    columnInfosExt[col].textData = buffers.textData(col, buffers.wcharBuffers);
                    break;
                case SQL_SS_UDT:
                case SQL_BINARY:
                case SQL_VARBINARY:
                case SQL_LONGVARBINARY:
                    columnProcessors[col] = ColumnProcessors::ProcessBinary;
                    break;
                default:
                    // For complex types (Decimal, DateTime, Guid, etc.), set to
                    // nullptr and handle via fallback switch in the hot loop
                    columnProcessors[col] = nullptr;
                    break;
            }
        }
    }  // end cache_column_metadata timer scope

    // Performance: Single-phase row creation pattern
    // Create each row, fill it completely, then append to results list
    // This prevents data corruption (no partially-filled rows) and simplifies
    // error handling
    PERF_TIMER("FetchBatchData::construct_rows");
    PyObject* rowsList = rows.ptr();

    // RAII wrapper to ensure row cleanup on exception (CRITICAL: prevents
    // memory leak)
    struct RowGuard {
        PyObject* row;
        bool released;
        RowGuard() : row(nullptr), released(false) {}
        ~RowGuard() {
            if (row && !released)
                Py_DECREF(row);
        }
        void release() { released = true; }
    };

    for (SQLULEN i = firstRow; i < numRowsFetched; i++) {
        // Create row and immediately fill it (atomic operation per row)
        // This eliminates the two-phase pattern that could leave garbage rows
        // on exception
        RowGuard guard;
        guard.row = PyList_New(numCols);
        if (!guard.row) {
            throw std::runtime_error("Failed to allocate row list - memory allocation failure");
        }
        PyObject* row = guard.row;

        for (SQLUSMALLINT col = 1; col <= numCols; col++) {
            // Performance: Centralized NULL checking before calling processor
            // functions This eliminates redundant NULL checks inside each
            // processor and improves CPU branch prediction
            SQLLEN dataLen = buffers.indicators[col - 1][i];
            const auto type = columnInfos[col - 1].dataType;
            if (dataLen != SQL_NULL_DATA && (type == SQL_DECIMAL || type == SQL_NUMERIC)) {
                ValidateDecimalDataLength(dataLen);
            }

            const size_t fixedValueSize = columnInfos[col - 1].fixedValueSize;
            ValidateBoundFetchIndicator(dataLen, fixedValueSize);

            // Handle NULL and special indicator values first (applies to ALL types)
            if (dataLen == SQL_NULL_DATA) {
                Py_INCREF(Py_None);
                PyList_SET_ITEM(row, col - 1, Py_None);
                continue;
            }
            if (dataLen == SQL_NO_TOTAL) {
                LOG("Cannot determine the length of the data. Returning NULL "
                    "value instead. Column ID - %d",
                    col);
                Py_INCREF(Py_None);
                PyList_SET_ITEM(row, col - 1, Py_None);
                continue;
            }
            // Performance: Use function pointer dispatch for simple types (fast
            // path) This eliminates the switch statement from hot loop -
            // reduces 100,000 switch evaluations (1000 rows × 10 cols × 10
            // types) to just 10 (setup only) Note: Processor functions no
            // longer need to check for NULL since we do it above
            if (columnProcessors[col - 1] != nullptr) {
                columnProcessors[col - 1](row, buffers, &columnInfosExt[col - 1], col, i, hStmt);
                continue;
            }

            // Fallback for complex types (Decimal, DateTime, Guid,
            // DateTimeOffset, etc.) that require pybind11 or special handling
            const ColumnInfoExt& colInfo = columnInfosExt[col - 1];
            SQLSMALLINT dataType = colInfo.dataType;

            // Additional validation for complex types
            if (dataLen == 0) {
                // Handle zero-length (non-NULL) data for complex types
                LOG("Column data length is 0 for complex datatype. Setting "
                    "None to the result row. Column ID - %d",
                    col);
                Py_INCREF(Py_None);
                PyList_SET_ITEM(row, col - 1, Py_None);
                continue;
            }
            assert(dataLen > 0 && "Data length must be > 0");

            // Handle complex types that couldn't use function pointers
            switch (dataType) {
                case SQL_SS_VECTOR: {
                    if constexpr (std::is_same_v<Metadata, py::list>) {
                        const auto& elements = buffers.realBuffers[col - 1];
                        const py::dict metadata = columnNames[col - 1].template cast<py::dict>();
                        const int subtype = metadata["DecimalDigits"].cast<int>();
                        ValidateVectorShape(elements.size(), subtype);
                        py::tuple values(elements.size());
                        for (size_t j = 0; j < elements.size(); ++j) {
                            values[j] = py::float_(elements[j]);
                        }
                        PyTypeCache::initialize();
                        auto value = py::reinterpret_borrow<py::object>(
                            PyTypeCache::vector_from_trusted)(
                            values, subtype == SQL_VECTOR_TYPE_FLOAT16 ? "float16" : "float32");
                        PyList_SET_ITEM(row, col - 1, value.release().ptr());
                    } else {
                        ThrowStdException("Vector values cannot be read from a bound rowset");
                    }
                    break;
                }
                case SQL_DECIMAL:
                case SQL_NUMERIC: {
                    try {
                        SQLLEN decimalDataLen = buffers.indicators[col - 1][i];
                        ValidateDecimalDataLength(decimalDataLen);
                        const char* rawData = reinterpret_cast<const char*>(
                            &buffers.charBuffers[col - 1][i * MAX_DIGITS_IN_NUMERIC]);

                        // Always use standard decimal point for Python Decimal
                        // parsing The decimal separator only affects display
                        // formatting, not parsing
                        PyObject* decimalObj =
                            PyTypeCache::get_decimal_class_obj()(py::str(rawData, decimalDataLen))
                                .release()
                                .ptr();
                        PyList_SET_ITEM(row, col - 1, decimalObj);
                    } catch (const py::error_already_set& e) {
                        // Handle the exception, e.g., log the error and set
                        // py::none()
                        LOG("Error converting to decimal: %s", e.what());
                        Py_INCREF(Py_None);
                        PyList_SET_ITEM(row, col - 1, Py_None);
                    }
                    break;
                }
                case SQL_TIMESTAMP:
                case SQL_TYPE_TIMESTAMP:
                case SQL_DATETIME: {
                    const SQL_TIMESTAMP_STRUCT& ts = buffers.timestampBuffers[col - 1][i];
                    py::object datetimeObj = FetchTemporal::datetime(
                        ts.year, ts.month, ts.day, ts.hour, ts.minute, ts.second,
                        ts.fraction / 1000);
                    PyList_SET_ITEM(row, col - 1, datetimeObj.release().ptr());
                    break;
                }
                case SQL_TYPE_DATE: {
                    const SQL_DATE_STRUCT& value = buffers.dateBuffers[col - 1][i];
                    py::object dateObj = FetchTemporal::date(value.year, value.month, value.day);
                    PyList_SET_ITEM(row, col - 1, dateObj.release().ptr());
                    break;
                }
                case SQL_SS_TIME2: {
                    const SQL_SS_TIME2_STRUCT& t2 = buffers.timeBuffers[col - 1][i];
                    py::object timeObj =
                        FetchTemporal::time(t2.hour, t2.minute, t2.second, t2.fraction / 1000);
                    PyList_SET_ITEM(row, col - 1, timeObj.release().ptr());
                    break;
                }
                case SQL_SS_TIMESTAMPOFFSET: {
                    SQLULEN rowIdx = i;
                    const DateTimeOffset& dtoValue = buffers.datetimeoffsetBuffers[col - 1][rowIdx];
                    SQLLEN indicator = buffers.indicators[col - 1][rowIdx];
                    if (indicator != SQL_NULL_DATA) {
                        int totalMinutes = dtoValue.timezone_hour * 60 + dtoValue.timezone_minute;
                        py::object datetime_module = py::module_::import("datetime");
                        py::object tzinfo = datetime_module.attr("timezone")(
                            datetime_module.attr("timedelta")(py::arg("minutes") = totalMinutes));
                        py::object py_dt = PyTypeCache::get_datetime_class_obj()(
                            dtoValue.year, dtoValue.month, dtoValue.day, dtoValue.hour,
                            dtoValue.minute, dtoValue.second,
                            dtoValue.fraction / 1000,  // ns → µs
                            tzinfo);
                        PyList_SET_ITEM(row, col - 1, py_dt.release().ptr());
                    } else {
                        Py_INCREF(Py_None);
                        PyList_SET_ITEM(row, col - 1, Py_None);
                    }
                    break;
                }
                case SQL_GUID: {
                    SQLLEN indicator = buffers.indicators[col - 1][i];
                    if (indicator == SQL_NULL_DATA) {
                        Py_INCREF(Py_None);
                        PyList_SET_ITEM(row, col - 1, Py_None);
                        break;
                    }
                    SQLGUID* guidValue = &buffers.guidBuffers[col - 1][i];
                    uint8_t reordered[16];
                    reordered[0] = ((char*)&guidValue->Data1)[3];
                    reordered[1] = ((char*)&guidValue->Data1)[2];
                    reordered[2] = ((char*)&guidValue->Data1)[1];
                    reordered[3] = ((char*)&guidValue->Data1)[0];
                    reordered[4] = ((char*)&guidValue->Data2)[1];
                    reordered[5] = ((char*)&guidValue->Data2)[0];
                    reordered[6] = ((char*)&guidValue->Data3)[1];
                    reordered[7] = ((char*)&guidValue->Data3)[0];
                    std::memcpy(reordered + 8, guidValue->Data4, 8);

                    py::bytes py_guid_bytes(reinterpret_cast<char*>(reordered), 16);
                    py::dict kwargs;
                    kwargs["bytes"] = py_guid_bytes;
                    py::object uuid_obj = PyTypeCache::get_uuid_class_obj()(**kwargs);
                    PyList_SET_ITEM(row, col - 1, uuid_obj.release().ptr());
                    break;
                }
                default: {
                    const auto& columnMeta = GetFetchColumnMetadata(columnNames, col - 1);
                    std::string columnName = GetFetchColumnName(columnMeta);
                    std::ostringstream errorString;
                    errorString << "Unsupported data type for column - " << columnName.c_str()
                                << ", Type - " << dataType << ", column ID - " << col;
                    LOG("FetchBatchData: %s", errorString.str().c_str());
                    ThrowStdException(errorString.str());
                    break;
                }
            }
        }

        // Row is now fully populated - add it to results list atomically
        // This ensures no partially-filled rows exist in the list on exception
        if (PyList_Append(rowsList, row) < 0) {
            // RowGuard will clean up row automatically
            throw std::runtime_error("Failed to append row to results list - "
                                     "memory allocation failure");
        }
        // PyList_Append increments refcount, so we can release our reference
        // Mark guard as released so destructor doesn't double-free
        guard.release();
        Py_DECREF(row);
    }
    return SQL_SUCCESS;
}

static py::list TestBoundDecimalRows(SQLSMALLINT dataType, SQLLEN indicator) {
    if (dataType != SQL_DECIMAL && dataType != SQL_NUMERIC) {
        throw py::value_error("Expected DECIMAL or NUMERIC");
    }
    ColumnBuffers buffers(1, 1);
    buffers.charBuffers[0].assign(MAX_DIGITS_IN_NUMERIC, '0');
    buffers.indicators[0][0] = indicator;
    py::list columns;
    columns.append(py::dict("DataType"_a = dataType, "ColumnSize"_a = 38,
                            "ColumnName"_a = "numeric_value"));
    py::list rows;
    SQLULEN count = 1;
    ConvertBufferedRows(nullptr, buffers, columns, rows, 1, count, {});
    return rows;
}

template <typename Metadata>
SQLRETURN FetchBatchData(SQLHSTMT hStmt, ColumnBuffers& buffers, const Metadata& columnNames,
                         py::list& rows, SQLUSMALLINT numCols, SQLULEN& numRowsFetched,
                         int fetchSize, const std::vector<SQLUSMALLINT>& lobColumns,
                         const std::string& charEncoding = "utf-16le", int charCtype = SQL_C_WCHAR,
                         py::handle messages = {}, py::handle converters = {}) {
    PERF_TIMER("FetchBatchData");
    LOG("FetchBatchData: Fetching data in batches");
    SQLRETURN ret;
    {
        numRowsFetched = 0;
        PERF_TIMER("FetchBatchData::SQLFetchScroll_call");
        ret = CancellableCall(hStmt, [&] { return SQLFetchScroll_ptr(hStmt, SQL_FETCH_NEXT, 0); });
    }
    CaptureFetchDiagnostics(hStmt, ret, messages);
    if (!SQL_SUCCEEDED(ret)) {
        return ret;
    }
    ValidateFetchedRowCount(buffers, numCols, numRowsFetched, fetchSize);
    ConvertBufferedRows(hStmt, buffers, columnNames, rows, numCols, numRowsFetched,
                         lobColumns, charEncoding, charCtype, messages, converters);
    return ret;
}

static size_t BoundRowBufferBytes(const py::list& columnNames, SQLUSMALLINT numCols,
                                 int charCtype, bool* allPageText = nullptr) {
    size_t rowSize = 0;
    const size_t limit = static_cast<size_t>(std::numeric_limits<SQLLEN>::max());
    for (SQLUSMALLINT col = 0; col < numCols; ++col) {
        const auto columnMeta = GetFetchColumnMetadata(columnNames, col);
        const auto type = GetFetchColumnType(columnMeta);
        const size_t bytes = BoundColumnBufferBytes(type, GetFetchColumnSize(columnMeta), charCtype);
        if (allPageText && (bytes < minPagedTextStride ||
                            !(type == SQL_CHAR || type == SQL_VARCHAR || type == SQL_LONGVARCHAR ||
                              type == SQL_WCHAR || type == SQL_WVARCHAR || type == SQL_WLONGVARCHAR)))
            *allPageText = false;
        if (bytes > limit - sizeof(SQLLEN) || rowSize > limit - bytes - sizeof(SQLLEN))
            throw std::length_error("Fetch row buffer size exceeds supported limits");
        rowSize += bytes + sizeof(SQLLEN);
    }
    return rowSize;
}

struct FetchBufferState {
    ColumnBuffers columns;
    SQLULEN rowsFetched = 0;

    FetchBufferState(SQLSMALLINT numCols, int fetchSize) : columns(numCols, fetchSize) {}
};

struct FetchStateGuard {
    SqlHandlePtr handle;
    PyObject* messages;  // Borrowed from the enclosing native fetch call.
    std::shared_ptr<FetchBufferState> storage;
    std::shared_ptr<FailedBindingBuffers> lifetime;
    SQLULEN* rowsFetched = nullptr;
    int cleanupStep = 0;
    bool cleanupSucceeded = true;

    FetchStateGuard(SqlHandlePtr handle, py::handle messages, SQLSMALLINT numCols, int fetchSize)
        : handle(std::move(handle)), messages(messages.ptr()),
          storage(std::make_shared<FetchBufferState>(numCols, fetchSize)),
          lifetime(std::make_shared<FailedBindingBuffers>(
              std::vector<std::shared_ptr<void>>{storage})) {
        rowsFetched = &storage->rowsFetched;
        this->handle->fetchColumnsUnbound = false;
    }

    FetchStateGuard(SqlHandlePtr handle, py::handle messages,
                    const std::shared_ptr<PendingArrowRows>& pending)
        : handle(std::move(handle)), messages(messages.ptr()),
          lifetime(std::make_shared<FailedBindingBuffers>(
              std::vector<std::shared_ptr<void>>{pending})),
          rowsFetched(&pending->count) {
        this->handle->fetchColumnsUnbound = false;
    }

    void observe(SQLRETURN ret) const {
        CaptureFetchDiagnostics(handle->get(), ret, py::handle(messages));
        CheckFetchError(handle, ret);
    }

    void setRowArraySize(SQLULEN rowArraySize) const {
        observe(SQLSetStmtAttr_ptr(handle->get(), SQL_ATTR_ROW_ARRAY_SIZE,
                                   (SQLPOINTER)(intptr_t)rowArraySize, 0));
    }

    void configure(SQLULEN rowArraySize) const {
        setRowArraySize(rowArraySize);
        observe(SQLSetStmtAttr_ptr(handle->get(), SQL_ATTR_ROWS_FETCHED_PTR,
                                   rowsFetched, 0));
    }

    void close() {
        while (cleanupStep < 3) {
            SQLRETURN ret;
            switch (cleanupStep++) {
                case 0:
                    ret = SQLSetStmtAttr_ptr(handle->get(), SQL_ATTR_ROW_ARRAY_SIZE, (SQLPOINTER)1,
                                             0);
                    break;
                case 1:
                    ret = SQLSetStmtAttr_ptr(handle->get(), SQL_ATTR_ROWS_FETCHED_PTR, nullptr, 0);
                    break;
                default:
                    ret = SQLFreeStmt_ptr(handle->get(), SQL_UNBIND);
                    handle->fetchColumnsUnbound = SQL_SUCCEEDED(ret);
                    break;
            }
            cleanupSucceeded = cleanupSucceeded && SQL_SUCCEEDED(ret);
            observe(ret);
        }
    }

    ~FetchStateGuard() {
        // Explicit close handles normal completion; unwinding must keep the primary exception.
        while (cleanupStep < 3) {
            try {
                close();
            } catch (py::error_already_set& error) {
                error.discard_as_unraisable("fetch state cleanup");
            } catch (const std::exception& error) {
                LOG_ERROR("Fetch state cleanup failed: %s", error.what());
            }
        }
        if (cleanupSucceeded) {
            lifetime->release();
        } else {
            // Register native-only ownership before this guard releases its references.
            // If registration itself fails, FailedBindingBuffers abandons rather than
            // destroys storage that the live driver may still reference.
            try {
                handle->retainFailedBindings(lifetime);
            } catch (const std::exception& error) {
                LOG_ERROR("Failed to retain fetch storage on the connection: %s", error.what());
            }
        }
    }
};

SQLRETURN DrainPendingArrowRows(SqlHandlePtr handle, py::list& rows, SQLULEN limit,
                                 const std::string& charEncoding, py::handle messages,
                                 py::handle converters);

// FetchMany_wrap - Fetches multiple rows of data from the result set.
//
// @param StatementHandle: Handle to the statement from which data is to be
// fetched.
// @param rows: A Python list that will be populated with the fetched rows of
// data.
// @param fetchSize: The number of rows to fetch. Default value is 1.
//
// @return SQLRETURN: SQL_SUCCESS if data is fetched successfully,
//                    SQL_NO_DATA if there are no more rows to fetch,
//                    throws a runtime error if there is an error fetching data.
//
// This function assumes that the statement handle (hStmt) is already allocated
// and a query has been executed. It fetches the specified number of rows from
// the result set and populates the provided Python list with the row data. If
// there are no more rows to fetch, it returns SQL_NO_DATA. If an error occurs
// during fetching, it throws a runtime error.
SQLRETURN FetchMany_wrap(SqlHandlePtr StatementHandle, py::list& rows, py::handle fetchSizeArg,
                         const std::string& charEncoding = "utf-16le",
                         const std::string& wcharEncoding = "utf-16le", int charCtype = SQL_C_WCHAR,
                         py::handle messages = {}, py::handle converters = {}) {
    PERF_TIMER("FetchMany_wrap");
    const int fetchSize =
        ValidateNativeRowCountArgument(fetchSizeArg, "Fetch size", false);
    // Issue #531: upgrade SQL_C_CHAR + utf-8 to SQL_C_WCHAR on Windows so the
    // driver does lossless UTF-16 conversion instead of returning ACP bytes.
    charCtype = EffectiveCharCtypeForFetch(charCtype, charEncoding);
    if (auto pending = PendingRowsForNextFetch(StatementHandle)) {
        return DrainPendingArrowRows(StatementHandle, rows, fetchSize, charEncoding, messages,
                                      converters);
    }
    SQLRETURN ret = SQL_ERROR;
    ResultMetadataFailureGuard metadataFailure(StatementHandle->resultMetadata, ret);
    SQLHSTMT hStmt = StatementHandle->get();
    auto snapshot = StatementHandle->resultMetadata.snapshot();
    auto metadata = std::move(snapshot.metadata);
    SQLSMALLINT numCols = metadata && metadata->completeResult
                             ? static_cast<SQLSMALLINT>(metadata->columns.size())
                             : SQLNumResultCols_wrap(StatementHandle, messages);
    const bool matches = metadata && numCols >= 0 &&
                         metadata->columns.size() == static_cast<size_t>(numCols);
    if (!matches || !metadata->namesValidated) {
        auto pending = matches ? std::make_shared<ResultMetadata>(*metadata)
                               : std::make_shared<ResultMetadata>();
        if (!matches) {
            ret = DescribeColumns(
                StatementHandle, [&](std::u16string name, SQLSMALLINT type, SQLULEN size,
                                     SQLSMALLINT, SQLSMALLINT) {
                    // Preserve eager name validation before advancing the result set.
                    py::cast(name);
                    pending->columns.push_back(
                        {std::move(name), type, type == SQL_SS_VARIANT ? 0 : size});
                }, messages);
            if (!SQL_SUCCEEDED(ret)) {
                LOG("FetchMany_wrap: Failed to get column descriptions - SQLRETURN=%d", ret);
                return ret;
            }
        } else {
            // Row-wise fetches read names without decoding them. Validate before advancing.
            for (const auto& column : pending->columns) {
                py::cast(column.name);
            }
        }
        pending->namesValidated = true;
        pending->completeResult = true;
        StatementHandle->resultMetadata.publish(snapshot.generation, pending);
        metadata = std::move(pending);
    }
    ret = SQL_SUCCESS;
    const auto& columnNames = metadata->columns;
    if (numCols < 0 || columnNames.size() != static_cast<size_t>(numCols)) {
        LOG("FetchMany_wrap: Column metadata count does not match result column count");
        ThrowStdException("Column metadata count does not match result column count");
    }

    std::vector<SQLUSMALLINT> lobColumns;
    bool singleRowEligible = fetchSize == 1;
    for (SQLSMALLINT i = 0; i < numCols; i++) {
        const auto& column = columnNames.at(i);
        if (IsLobOrVariantColumn(column.dataType, column.columnSize)) {
            lobColumns.push_back(i + 1);  // 1-based
        }
        singleRowEligible = singleRowEligible &&
                            CanUseSingleRowForFetchMany(column.dataType, column.columnSize);
    }

    if (singleRowEligible) {
        py::list row;
        ret = FetchSingleRow(StatementHandle, row, charEncoding, wcharEncoding, charCtype, messages,
                              converters, true);
        if (SQL_SUCCEEDED(ret))
            rows.append(row);
        return ret;
    }

    // If we have LOBs → fall back to row-by-row fetch + SQLGetData_wrap
    if (!lobColumns.empty()) {
        SQLULEN numRowsFetched = 0;
        LOG("FetchMany_wrap: LOB columns detected (%zu columns), using per-row "
            "SQLGetData path",
            lobColumns.size());
        while (numRowsFetched < (SQLULEN)fetchSize) {
            ret = CancellableCall(hStmt, [&] { return SQLFetch_ptr(hStmt); });
            CaptureFetchDiagnostics(hStmt, ret, messages);
            if (ret == SQL_NO_DATA)
                break;
            if (!SQL_SUCCEEDED(ret))
                return ret;

            py::list row;
            ret = SQLGetData_wrap(StatementHandle, numCols, row, charEncoding, wcharEncoding,
                                  charCtype, messages, converters);
            CheckFetchError(StatementHandle, ret);
            rows.append(row);
            numRowsFetched++;
        }
        return SQL_SUCCESS;
    }

    // Initialize column buffers
    size_t reservedBytes = 0;
    ReserveNativeFetchBytes(
        reservedBytes,
        CheckedMultiplySize(static_cast<size_t>(numCols), static_cast<size_t>(fetchSize),
                            "Native fetch indicator buffer is too large"),
        sizeof(SQLLEN));
    FetchStateGuard fetchStateGuard(StatementHandle, messages, numCols, fetchSize);
    auto& buffers = fetchStateGuard.storage->columns;
    auto& numRowsFetched = fetchStateGuard.storage->rowsFetched;

    // Bind columns
    ret = SQLBindColums(hStmt, buffers, columnNames, numCols, fetchSize, reservedBytes, charCtype,
                        messages);
    if (!SQL_SUCCEEDED(ret)) {
        LOG("FetchMany_wrap: Error when binding columns - SQLRETURN=%d", ret);
        return ret;
    }

    fetchStateGuard.configure(fetchSize);

    ret = FetchBatchData(hStmt, buffers, columnNames, rows, numCols, numRowsFetched, fetchSize,
                         lobColumns, charEncoding, charCtype, messages, converters);
    CheckFetchError(StatementHandle, ret);
    if (!SQL_SUCCEEDED(ret) && ret != SQL_NO_DATA) {
        LOG("FetchMany_wrap: Error when fetching data - SQLRETURN=%d", ret);
        return ret;
    }

    fetchStateGuard.close();
    return ret;
}

// GetDataVar - Progressively fetches variable-length column data using SQLGetData.
//
// Calls SQLGetData repeatedly, reallocating the buffer as needed, until all data is retrieved.
// Handles both fixed-size and unknown-size (SQL_NO_TOTAL) responses from the driver.
//
// @param hStmt: Statement handle
// @param colNumber: 1-based column index
// @param cType: SQL C data type (SQL_C_CHAR, SQL_C_WCHAR, or SQL_C_BINARY)
// @param dataVec: Reference to vector that will hold the fetched data (will be resized as needed)
// @param indicator: Pointer to indicator value (SQL_NULL_DATA for NULL, or data length)
//
// @return SQLRETURN: SQL_SUCCESS on success, or error code on failure
template <typename T>
SQLRETURN GetDataVar(SQLHSTMT hStmt, SQLUSMALLINT colNumber, SQLSMALLINT cType,
                     std::vector<T>& dataVec, SQLLEN* indicator, size_t& reservedBytes,
                     py::handle messages, bool captureDiagnostics = true,
                     SQLGetDataFunc getData = nullptr,
                     bool (*hasTruncationDiagnostic)(SQLHSTMT) =
                         HasDataTruncationDiagnostic,
                     PendingArrowRows* pendingRows = nullptr) {
    if (getData == nullptr) {
        getData = SQLGetData_ptr;
    }
    size_t localStart = 0;
    size_t localEnd = 0;
    size_t& start = pendingRows ? pendingRows->lobStart : localStart;
    size_t& end = pendingRows ? pendingRows->lobRequired : localEnd;

    // Determine null terminator size based on data type
    size_t sizeNullTerminator = 0;
    switch (cType) {
        case SQL_C_WCHAR:
        case SQL_C_CHAR:
            sizeNullTerminator = 1;
            break;
        case SQL_C_BINARY:
            sizeNullTerminator = 0;
            break;
        default:
            ThrowStdException("GetDataVar only supports SQL_C_CHAR, SQL_C_WCHAR, and SQL_C_BINARY");
    }

    // Binary data has no terminator, but SQL_NO_TOTAL still needs room to make progress.
    const size_t initialSize = std::max<size_t>(sizeNullTerminator, 1);
    if (dataVec.size() < initialSize) {
        ResizeNativeFetchBuffer(dataVec, initialSize, reservedBytes);
    }

    while (true) {
        if (end > dataVec.size()) {
            ResizeNativeFetchBuffer(dataVec, end, reservedBytes);
        }
        if (start > dataVec.size()) {
            ThrowStdException("Invalid variable-length fetch buffer offset");
        }
        const size_t availableBytes = CheckedMultiplySize(
            dataVec.size() - start, sizeof(T), "Variable-length fetch buffer is too large");
        if (availableBytes > static_cast<size_t>(std::numeric_limits<SQLLEN>::max())) {
            ThrowStdException("Variable-length fetch buffer is too large");
        }
        SQLLEN localInd = INVALID_FETCH_INDICATOR;
        SQLRETURN ret = CancellableCall(hStmt, [&] { return getData(
            hStmt, colNumber, cType, reinterpret_cast<uint8_t*>(dataVec.data() + start),
            static_cast<SQLLEN>(availableBytes),
            &localInd); });
        std::optional<bool> capturedTruncation;
        if (captureDiagnostics) {
            capturedTruncation = CaptureFetchDiagnostics(hStmt, ret, messages, true);
        }

        // Indicator contents are undefined when the ODBC call fails.
        if (ret == SQL_ERROR || ret == SQL_INVALID_HANDLE) {
            return ret;
        }

        if (ret == SQL_NO_DATA) {
            if (start == 0) {
                ThrowStdException("Variable-length fetch returned no data before making progress");
            }
            const size_t prefixBytes = CheckedMultiplySize(
                start, sizeof(T), "Variable-length fetch result is too large");
            if (prefixBytes > static_cast<size_t>(std::numeric_limits<SQLLEN>::max())) {
                ThrowStdException("Variable-length fetch result is too large");
            }
            *indicator = static_cast<SQLLEN>(prefixBytes);
            start = end = 0;
            break;
        }

        // Handle NULL data
        if (localInd == SQL_NULL_DATA) {
            *indicator = SQL_NULL_DATA;
            start = end = 0;
            return SQL_SUCCESS;
        }

        // SQL_SUCCESS means we got all the data
        if (ret == SQL_SUCCESS) {
            if (localInd >= 0) {
                const size_t terminatorBytes =
                    CheckedMultiplySize(sizeNullTerminator, sizeof(T),
                                        "Variable-length fetch result is too large");
                const size_t payloadCapacity =
                    availableBytes >= terminatorBytes ? availableBytes - terminatorBytes : 0;
                if (static_cast<size_t>(localInd) > payloadCapacity) {
                    ThrowStdException(
                        "Variable-length data indicator exceeds the fetch buffer capacity");
                }
                if (localInd % sizeof(T) != 0) {
                    ThrowStdException("Variable-length data has an invalid byte length");
                }
                const size_t prefixBytes = CheckedMultiplySize(
                    start, sizeof(T), "Variable-length fetch result is too large");
                if (prefixBytes > static_cast<size_t>(std::numeric_limits<SQLLEN>::max()) ||
                    localInd > std::numeric_limits<SQLLEN>::max() -
                                   static_cast<SQLLEN>(prefixBytes)) {
                    ThrowStdException("Variable-length fetch result is too large");
                }
                *indicator = static_cast<SQLLEN>(prefixBytes) + localInd;
            } else {
                if (localInd != SQL_NO_TOTAL) {
                    ThrowStdException("Unexpected negative variable-length data indicator");
                }
                *indicator = localInd;
            }
            start = end = 0;
            break;
        }

        // SQL_SUCCESS_WITH_INFO means buffer was too small, need to continue fetching
        if (ret == SQL_SUCCESS_WITH_INFO) {
            const bool isTruncation =
                capturedTruncation.has_value() ? *capturedTruncation
                                              : hasTruncationDiagnostic(hStmt);
            if (!isTruncation) {
                if (localInd < 0) {
                    ThrowStdException(
                        "Unexpected negative variable-length data indicator");
                }
                const size_t terminatorBytes =
                    CheckedMultiplySize(sizeNullTerminator, sizeof(T),
                                        "Variable-length fetch result is too large");
                const size_t payloadCapacity =
                    availableBytes >= terminatorBytes ? availableBytes - terminatorBytes : 0;
                if (static_cast<size_t>(localInd) > payloadCapacity) {
                    ThrowStdException(
                        "Variable-length data indicator exceeds the fetch buffer capacity");
                }
                if (localInd % sizeof(T) != 0) {
                    ThrowStdException("Variable-length data has an invalid byte length");
                }
                const size_t prefixBytes = CheckedMultiplySize(
                    start, sizeof(T), "Variable-length fetch result is too large");
                if (prefixBytes > static_cast<size_t>(std::numeric_limits<SQLLEN>::max()) ||
                    localInd > std::numeric_limits<SQLLEN>::max() -
                                   static_cast<SQLLEN>(prefixBytes)) {
                    ThrowStdException("Variable-length fetch result is too large");
                }
                *indicator = static_cast<SQLLEN>(prefixBytes) + localInd;
                start = end = 0;
                return SQL_SUCCESS;
            }

            // Determine how much more space we need
            if (localInd == SQL_NO_TOTAL) {
                // SQL_NO_TOTAL: driver doesn't know total size, double the buffer
                end = CheckedMultiplySize(dataVec.size(), 2,
                                          "Native fetch buffer size is too large");
            } else {
                if (localInd < 0) {
                    ThrowStdException("Unexpected negative variable-length data indicator");
                }
                if (localInd % sizeof(T) != 0) {
                    ThrowStdException("Variable-length data has an invalid byte length");
                }
                // Driver returned total size: allocate exactly what we need
                end = CheckedAddSize(
                    CheckedAddSize(start, static_cast<size_t>(localInd) / sizeof(T),
                                   "Native fetch buffer size is too large"),
                    sizeNullTerminator, "Native fetch buffer size is too large");
            }

            // Text conversion can report truncation for an exactly filled chunk.
            // Leave payload space to confirm completion; underfilled chunks still fail.
            if (sizeNullTerminator != 0 && end == dataVec.size()) {
                end = CheckedAddSize(dataVec.size(), 1,
                                     "Native fetch buffer size is too large");
            }

            // The next read starts where the null terminator would have been placed
            if (end <= dataVec.size()) {
                ThrowStdException("Variable-length fetch truncation made no progress");
            }
            if (end > dataVec.max_size()) {
                ThrowStdException("Variable-length fetch buffer is too large");
            }
            start = dataVec.size() - sizeNullTerminator;

        } else {
            // Unexpected return code
            return ret;
        }
    }

    return SQL_SUCCESS;
}

thread_local std::vector<std::pair<SQLRETURN, SQLLEN>> testGetDataResults;
thread_local size_t testGetDataResultIndex = 0;

SQLRETURN SQL_API TestSQLGetData(SQLHANDLE, SQLUSMALLINT, SQLSMALLINT, SQLPOINTER target,
                                 SQLLEN targetLength, SQLLEN* indicator) {
    if (testGetDataResultIndex >= testGetDataResults.size()) {
        return SQL_ERROR;
    }
    const auto [ret, value] = testGetDataResults[testGetDataResultIndex++];
    if (target != nullptr && targetLength > 0) {
        std::memset(target, 'x', static_cast<size_t>(targetLength));
    }
    *indicator = value;
    return ret;
}

SQLRETURN SQL_API TestSQLGetDataZeroFill(SQLHANDLE, SQLUSMALLINT, SQLSMALLINT,
                                         SQLPOINTER target, SQLLEN targetLength,
                                         SQLLEN* indicator) {
    if (testGetDataResultIndex >= testGetDataResults.size()) {
        return SQL_ERROR;
    }
    const auto [ret, value] = testGetDataResults[testGetDataResultIndex++];
    if (target != nullptr && targetLength > 0) {
        std::memset(target, 0, static_cast<size_t>(targetLength));
    }
    *indicator = value;
    return ret;
}

SQLRETURN SQL_API TestSQLGetDataWithoutIndicator(SQLHANDLE, SQLUSMALLINT, SQLSMALLINT,
                                                 SQLPOINTER target, SQLLEN targetLength,
                                                 SQLLEN*) {
    if (target != nullptr && targetLength > 0) {
        std::memset(target, 'x', static_cast<size_t>(targetLength));
    }
    return SQL_SUCCESS;
}

template <typename T>
SQLRETURN ReadArrowScalar(SQLHSTMT stmt, SQLUSMALLINT column, SQLSMALLINT cType,
                           std::vector<T>& buffer, SQLLEN* indicator, size_t& reservedBytes,
                           py::handle messages, size_t count = 1) {
    ResizeNativeFetchBuffer(buffer, count, reservedBytes);
    const SQLRETURN ret = CancellableGetData(stmt, column, cType, buffer.data(),
                                         count * sizeof(T), indicator);
    CaptureFetchDiagnostics(stmt, ret, messages);
    return ret;
}

SQLRETURN ReadArrowLobColumn(SQLHSTMT stmt, PendingArrowRows& pending,
                              SQLSMALLINT type, SQLUSMALLINT column,
                              size_t& reservedBytes, py::handle messages,
                              SQLULEN columnSize, int subtype) {
    struct ScratchBudget {
        PendingArrowRows& pending;
        size_t& total;
        size_t before;
        ~ScratchBudget() { pending.reservedBytes += total - before; }
    } budget{pending, reservedBytes, reservedBytes};
    auto& buffers = pending.buffers;
    SQLLEN* indicator = buffers.indicators[column].data();
    const SQLUSMALLINT ordinal = column + 1;
    switch (type) {
        case SQL_SS_VECTOR: {
            if (columnSize < sizeof(SQL_SS_VECTOR_STRUCT) ||
                (columnSize - sizeof(SQL_SS_VECTOR_STRUCT)) % sizeof(float) != 0) {
                throw py::value_error("ODBC returned invalid vector column metadata");
            }
            const size_t dimensions = (columnSize - sizeof(SQL_SS_VECTOR_STRUCT)) / sizeof(float);
            ValidateVectorShape(dimensions, subtype);
            auto& elements = buffers.realBuffers[column];
            ResizeNativeFetchBuffer(elements, dimensions, reservedBytes);
            SQL_SS_VECTOR_STRUCT value{};
            value.dimension = static_cast<SQLSMALLINT>(dimensions);
            value.type = static_cast<SQLVECTORTYPE>(subtype);
            value.data.f32 = elements.data();
            SQLRETURN ret;
            {
                py::gil_scoped_release release;
                ret = SQLGetData_ptr(stmt, ordinal, SQL_C_SS_VECTOR, &value,
                                     static_cast<SQLLEN>(VectorBufferSize(dimensions)), indicator);
            }
            if (SQL_SUCCEEDED(ret) && *indicator != SQL_NULL_DATA &&
                (*indicator != static_cast<SQLLEN>(VectorBufferSize(dimensions)) ||
                 static_cast<size_t>(value.dimension) != dimensions || value.type != subtype)) {
                throw py::value_error("ODBC returned inconsistent vector metadata");
            }
            return ret;
        }
        case SQL_SS_UDT:
        case SQL_BINARY:
        case SQL_VARBINARY:
        case SQL_LONGVARBINARY:
            return GetDataVar(stmt, ordinal, SQL_C_BINARY, buffers.charBuffers[column],
                               indicator, reservedBytes, messages, true, nullptr,
                               HasDataTruncationDiagnostic, &pending);
        case SQL_CHAR:
        case SQL_VARCHAR:
        case SQL_LONGVARCHAR:
            if (pending.charCtype == SQL_C_CHAR) {
                return GetDataVar(stmt, ordinal, SQL_C_CHAR, buffers.charBuffers[column],
                                   indicator, reservedBytes, messages, true, nullptr,
                                   HasDataTruncationDiagnostic, &pending);
            }
            [[fallthrough]];
        case SQL_SS_XML:
        case SQL_SS_JSON:
        case SQL_WCHAR:
        case SQL_WVARCHAR:
        case SQL_WLONGVARCHAR:
            return GetDataVar(stmt, ordinal, SQL_C_WCHAR, buffers.wcharBuffers[column],
                               indicator, reservedBytes, messages, true, nullptr,
                               HasDataTruncationDiagnostic, &pending);
        case SQL_INTEGER:
            return ReadArrowScalar(stmt, ordinal, SQL_C_SLONG, buffers.intBuffers[column],
                                     indicator, reservedBytes, messages);
        case SQL_SMALLINT:
            return ReadArrowScalar(stmt, ordinal, SQL_C_SSHORT, buffers.smallIntBuffers[column],
                                     indicator, reservedBytes, messages);
        case SQL_TINYINT:
        case SQL_BIT:
            return ReadArrowScalar(stmt, ordinal, type == SQL_BIT ? SQL_C_BIT : SQL_C_TINYINT,
                                     buffers.charBuffers[column], indicator, reservedBytes, messages);
        case SQL_REAL:
            return ReadArrowScalar(stmt, ordinal, SQL_C_FLOAT, buffers.realBuffers[column],
                                     indicator, reservedBytes, messages);
        case SQL_DECIMAL:
        case SQL_NUMERIC:
            return ReadArrowScalar(stmt, ordinal, SQL_C_CHAR, buffers.charBuffers[column],
                                     indicator, reservedBytes, messages, MAX_DIGITS_IN_NUMERIC);
        case SQL_DOUBLE:
        case SQL_FLOAT:
            return ReadArrowScalar(stmt, ordinal, SQL_C_DOUBLE, buffers.doubleBuffers[column],
                                     indicator, reservedBytes, messages);
        case SQL_TIMESTAMP:
        case SQL_TYPE_TIMESTAMP:
        case SQL_DATETIME:
            return ReadArrowScalar(stmt, ordinal, SQL_C_TYPE_TIMESTAMP,
                                     buffers.timestampBuffers[column], indicator,
                                     reservedBytes, messages);
        case SQL_BIGINT:
            return ReadArrowScalar(stmt, ordinal, SQL_C_SBIGINT, buffers.bigIntBuffers[column],
                                     indicator, reservedBytes, messages);
        case SQL_TYPE_DATE:
            return ReadArrowScalar(stmt, ordinal, SQL_C_TYPE_DATE, buffers.dateBuffers[column],
                                     indicator, reservedBytes, messages);
        case SQL_SS_TIME2:
            return ReadArrowScalar(stmt, ordinal, SQL_C_SS_TIME2, buffers.timeBuffers[column],
                                     indicator, reservedBytes, messages);
        case SQL_GUID:
            return ReadArrowScalar(stmt, ordinal, SQL_C_GUID, buffers.guidBuffers[column],
                                     indicator, reservedBytes, messages);
        case SQL_SS_TIMESTAMPOFFSET:
            return ReadArrowScalar(stmt, ordinal, SQL_C_SS_TIMESTAMPOFFSET,
                                     buffers.datetimeoffsetBuffers[column], indicator,
                                     reservedBytes, messages);
        default:
            ThrowStdException("Unsupported data type while recovering a pending Arrow row");
    }
    return SQL_ERROR;
}

SQLRETURN CompletePendingArrowLobs(SqlHandlePtr handle, PendingArrowRows& pending,
                                    py::list& columns, SQLUSMALLINT columnCount,
                                    py::handle messages) {
    if (pending.hasLobs) {
        size_t reservedBytes = pending.reservedBytes;
        for (; pending.lobColumn < columnCount; ++pending.lobColumn) {
            auto column = columns[pending.lobColumn].cast<py::dict>();
            const SQLRETURN ret = ReadArrowLobColumn(handle->get(), pending,
                                      column["DataType"].cast<SQLSMALLINT>(),
                                      pending.lobColumn, reservedBytes, messages,
                                      column["ColumnSize"].cast<SQLULEN>(),
                                      column["DecimalDigits"].cast<int>());
            CheckFetchError(handle, ret);
            if (!SQL_SUCCEEDED(ret)) {
                return ret;
            }
        }
    }
    return SQL_SUCCESS;
}

bool TestHasTruncationDiagnostic(SQLHSTMT) { return true; }

bool TestHasUnrelatedWarning(SQLHSTMT) { return false; }

SQLRETURN SQL_API TestSQLGetDiagRecFailure(SQLSMALLINT, SQLHANDLE, SQLSMALLINT,
                                           SQLWCHAR*, SQLINTEGER*, SQLWCHAR*,
                                           SQLSMALLINT, SQLSMALLINT*) {
    return SQL_ERROR;
}

py::object RunFetchValidationTest(const std::string& scenario) {
    if (scenario == "text_page_allocation_failure") {
        // Both mmap and VirtualAlloc reject zero bytes without imposing memory pressure.
        AllocateTextPages(0);
    } else if (scenario == "vector_result") {
        VectorBinding binding(2, SQL_VECTOR_TYPE_FLOAT32);
        binding.elements[0] = 1.25f;
        binding.elements[1] = -2.5f;
        binding.indicator = static_cast<SQLLEN>(VectorBufferSize(binding.elements.size()));
        return binding.toPython();
    } else if (scenario == "oversized_rows") {
        ColumnBuffers buffers(1, 1);
        ValidateFetchedRowCount(buffers, 1, 2, 2);
    } else if (scenario == "rows_without_columns") {
        ColumnBuffers buffers(0, 1);
        ValidateFetchedRowCount(buffers, 0, 1, 1);
    } else if (scenario == "zero_rows") {
        ColumnBuffers buffers(1, 1);
        ValidateFetchedRowCount(buffers, 1, 0, 1);
    } else if (scenario == "odd_wchar") {
        ColumnBuffers buffers(1, 1);
        buffers.wcharBuffers[0].resize(2);
        buffers.indicators[0][0] = 3;
        ColumnInfoExt columnInfo{};
        columnInfo.useWideChar = true;
        columnInfo.textData = buffers.wcharBuffers[0].data();
        columnInfo.fetchBufferSize = 2;
        py::list row;
        row.append(py::none());
        ColumnProcessors::ProcessWChar(row.ptr(), buffers, &columnInfo, 1, 0, nullptr);
    } else if (scenario == "odd_char_as_wchar") {
        ColumnBuffers buffers(1, 1);
        buffers.wcharBuffers[0].resize(2);
        buffers.indicators[0][0] = 3;
        ColumnInfoExt columnInfo{};
        columnInfo.useWideChar = true;
        columnInfo.textData = buffers.wcharBuffers[0].data();
        columnInfo.fetchBufferSize = 2;
        py::list row;
        row.append(py::none());
        ColumnProcessors::ProcessChar(row.ptr(), buffers, &columnInfo, 1, 0, nullptr);
    } else if (scenario == "oversized_indicator") {
        std::vector<SQLCHAR> buffer(4);
        CheckedArrowSourceOffset(buffer, 0, buffer.size(), buffer.size() + 1);
    } else if (scenario == "short_fixed_indicator") {
        ValidateFixedFetchDataLength(SQL_INTEGER, sizeof(SQLINTEGER) - 1);
    } else if (scenario == "oversized_fixed_indicator") {
        ValidateFixedFetchDataLength(SQL_GUID, sizeof(SQLGUID) + 1);
    } else if (scenario == "short_direct_fixed_indicator") {
        ValidateDirectFetchDataLength(SQL_SUCCESS, SQL_TYPE_TIMESTAMP,
                                      sizeof(SQL_TIMESTAMP_STRUCT) - 1);
    } else if (scenario == "oversized_direct_decimal_indicator") {
        ValidateDecimalDataLength(MAX_DIGITS_IN_NUMERIC);
    } else if (scenario == "zero_decimal_indicator") {
        ValidateDecimalDataLength(0);
    } else if (scenario == "decimal_missing_indicator") {
        SQLCHAR numericStr[MAX_DIGITS_IN_NUMERIC] = {};
        SQLLEN indicator = INVALID_FETCH_INDICATOR;
        TestSQLGetDataWithoutIndicator(nullptr, 1, SQL_C_CHAR, numericStr,
                                       sizeof(numericStr), &indicator);
        ValidateDecimalDataLength(indicator);
    } else if (scenario == "zero_arrow_rows") {
        ValidateArrowFetchedRowCount(0, 1, 1);
    } else if (scenario == "oversized_arrow_fetch") {
        ValidateArrowFetchedRowCount(2, 1, 2);
    } else if (scenario == "oversized_arrow_batch") {
        ValidateArrowFetchedRowCount(2, 2, 1);
    } else if (scenario == "char_terminator_indicator") {
        ValidateArrowTextPayloadLength<SQLCHAR>(4, 4);
    } else if (scenario == "wchar_terminator_indicator") {
        ValidateArrowTextPayloadLength<SQLWCHAR>(4, 4 * sizeof(SQLWCHAR));
    } else if (scenario == "sql_no_total_progress") {
        testGetDataResults = {
            {static_cast<SQLRETURN>(SQL_SUCCESS_WITH_INFO), static_cast<SQLLEN>(SQL_NO_TOTAL)},
            {static_cast<SQLRETURN>(SQL_SUCCESS), static_cast<SQLLEN>(1)},
        };
        testGetDataResultIndex = 0;

        std::vector<SQLCHAR> buffer;
        SQLLEN indicator = 0;
        size_t reservedBytes = 0;
        const SQLRETURN ret = GetDataVar(nullptr, 1, SQL_C_BINARY, buffer, &indicator,
                                         reservedBytes, py::none(), false, TestSQLGetData,
                                         TestHasTruncationDiagnostic);
        return py::make_tuple(ret, indicator, testGetDataResultIndex, buffer.size());
    } else if (scenario == "first_call_no_data") {
        testGetDataResults = {
            {static_cast<SQLRETURN>(SQL_NO_DATA), std::numeric_limits<SQLLEN>::max()},
        };
        testGetDataResultIndex = 0;
        std::vector<SQLCHAR> buffer;
        SQLLEN indicator = 0;
        size_t reservedBytes = 0;
        GetDataVar(nullptr, 1, SQL_C_BINARY, buffer, &indicator, reservedBytes, py::none(),
                   false, TestSQLGetData, TestHasTruncationDiagnostic);
    } else if (scenario == "empty_text_probe" || scenario == "stalled_empty_text_probe") {
        testGetDataResults = {
            {static_cast<SQLRETURN>(SQL_SUCCESS_WITH_INFO), static_cast<SQLLEN>(0)},
            {static_cast<SQLRETURN>(scenario == "empty_text_probe" ? SQL_SUCCESS
                                                                 : SQL_SUCCESS_WITH_INFO),
             static_cast<SQLLEN>(0)},
        };
        testGetDataResultIndex = 0;
        std::vector<SQLCHAR> buffer;
        SQLLEN indicator = INVALID_FETCH_INDICATOR;
        size_t reservedBytes = 0;
        const SQLRETURN ret =
            GetDataVar(nullptr, 1, SQL_C_CHAR, buffer, &indicator, reservedBytes,
                       py::none(), false, TestSQLGetData, TestHasTruncationDiagnostic);
        return py::make_tuple(ret, indicator, testGetDataResultIndex, buffer.size());
    } else if (scenario == "exact_fit_text_chunk" || scenario == "underfilled_text_chunk") {
        testGetDataResults = {
            {static_cast<SQLRETURN>(SQL_SUCCESS_WITH_INFO), static_cast<SQLLEN>(5)},
            {static_cast<SQLRETURN>(SQL_SUCCESS_WITH_INFO), static_cast<SQLLEN>(7)},
            {static_cast<SQLRETURN>(SQL_SUCCESS_WITH_INFO),
             static_cast<SQLLEN>(scenario == "exact_fit_text_chunk" ? 2 : 1)},
            {static_cast<SQLRETURN>(SQL_SUCCESS), static_cast<SQLLEN>(0)},
        };
        testGetDataResultIndex = 0;
        std::vector<SQLCHAR> buffer;
        SQLLEN indicator = INVALID_FETCH_INDICATOR;
        size_t reservedBytes = 0;
        const SQLRETURN ret =
            GetDataVar(nullptr, 1, SQL_C_CHAR, buffer, &indicator, reservedBytes,
                       py::none(), false, TestSQLGetData, TestHasTruncationDiagnostic);
        return py::make_tuple(ret, indicator, testGetDataResultIndex, buffer.size());
    } else if (scenario == "unrelated_warning_no_progress") {
        testGetDataResults = {
            {static_cast<SQLRETURN>(SQL_SUCCESS_WITH_INFO), static_cast<SQLLEN>(0)},
        };
        testGetDataResultIndex = 0;
        std::vector<SQLCHAR> buffer;
        SQLLEN indicator = 0;
        size_t reservedBytes = 0;
        const SQLRETURN ret =
            GetDataVar(nullptr, 1, SQL_C_BINARY, buffer, &indicator, reservedBytes,
                       py::none(), false, TestSQLGetData, TestHasUnrelatedWarning);
        return py::make_tuple(ret, indicator, testGetDataResultIndex, buffer.size());
    } else if (scenario == "oversized_decimal_indicator") {
        ValidateDecimalDataLength(MAX_DIGITS_IN_NUMERIC);
    } else if (scenario == "odd_streamed_wchar") {
        testGetDataResults = {
            {static_cast<SQLRETURN>(SQL_SUCCESS_WITH_INFO), static_cast<SQLLEN>(3)},
        };
        testGetDataResultIndex = 0;
        std::vector<SQLWCHAR> buffer;
        SQLLEN indicator = 0;
        size_t reservedBytes = 0;
        GetDataVar(nullptr, 1, SQL_C_WCHAR, buffer, &indicator, reservedBytes, py::none(),
                   false, TestSQLGetData, TestHasTruncationDiagnostic);
    } else if (scenario == "unexpected_lob_indicator") {
        testGetDataResults = {
            {static_cast<SQLRETURN>(SQL_SUCCESS_WITH_INFO), static_cast<SQLLEN>(-2)},
        };
        testGetDataResultIndex = 0;
        FetchLobColumnDataImpl(nullptr, 1, SQL_C_BINARY, false, true, "", py::none(),
                               false, TestSQLGetData, TestHasTruncationDiagnostic);
    } else if (scenario == "lob_truncation_no_progress") {
        testGetDataResults = {
            {static_cast<SQLRETURN>(SQL_SUCCESS_WITH_INFO), static_cast<SQLLEN>(0)},
        };
        testGetDataResultIndex = 0;
        FetchLobColumnDataImpl(nullptr, 1, SQL_C_BINARY, false, true, "", py::none(),
                               false, TestSQLGetData, TestHasTruncationDiagnostic);
    } else if (scenario == "oversized_lob_success") {
        testGetDataResults = {
            {static_cast<SQLRETURN>(SQL_SUCCESS),
             static_cast<SQLLEN>(DAE_CHUNK_SIZE + 1)},
        };
        testGetDataResultIndex = 0;
        FetchLobColumnDataImpl(nullptr, 1, SQL_C_BINARY, false, true, "", py::none(),
                               false, TestSQLGetData, TestHasTruncationDiagnostic);
    } else if (scenario == "lob_unrelated_warning_progress") {
        testGetDataResults = {
            {static_cast<SQLRETURN>(SQL_SUCCESS_WITH_INFO), static_cast<SQLLEN>(1)},
        };
        testGetDataResultIndex = 0;
        py::bytes value =
            FetchLobColumnDataImpl(nullptr, 1, SQL_C_BINARY, false, true, "",
                                   py::none(), false, TestSQLGetData,
                                   TestHasUnrelatedWarning)
                .cast<py::bytes>();
        return py::make_tuple(py::len(value), testGetDataResultIndex);
    } else if (scenario == "lob_unrelated_warning_oversized") {
        testGetDataResults = {
            {static_cast<SQLRETURN>(SQL_SUCCESS_WITH_INFO),
             static_cast<SQLLEN>(DAE_CHUNK_SIZE + 1)},
        };
        testGetDataResultIndex = 0;
        FetchLobColumnDataImpl(nullptr, 1, SQL_C_BINARY, false, true, "", py::none(),
                               false, TestSQLGetData, TestHasUnrelatedWarning);
    } else if (scenario == "lob_unrelated_warning_no_total") {
        testGetDataResults = {
            {static_cast<SQLRETURN>(SQL_SUCCESS_WITH_INFO),
             static_cast<SQLLEN>(SQL_NO_TOTAL)},
        };
        testGetDataResultIndex = 0;
        FetchLobColumnDataImpl(nullptr, 1, SQL_C_BINARY, false, true, "", py::none(),
                               false, TestSQLGetData, TestHasUnrelatedWarning);
    } else if (scenario == "lob_sql_no_total_no_data") {
        testGetDataResults = {
            {static_cast<SQLRETURN>(SQL_SUCCESS_WITH_INFO),
             static_cast<SQLLEN>(SQL_NO_TOTAL)},
            {static_cast<SQLRETURN>(SQL_NO_DATA), std::numeric_limits<SQLLEN>::max()},
        };
        testGetDataResultIndex = 0;
        py::bytes value =
            FetchLobColumnDataImpl(nullptr, 1, SQL_C_BINARY, false, true, "",
                                   py::none(), false, TestSQLGetData,
                                   TestHasTruncationDiagnostic)
                .cast<py::bytes>();
        return py::make_tuple(py::len(value), testGetDataResultIndex);
    } else if (scenario == "lob_first_call_no_data") {
        testGetDataResults = {
            {static_cast<SQLRETURN>(SQL_NO_DATA), std::numeric_limits<SQLLEN>::max()},
        };
        testGetDataResultIndex = 0;
        FetchLobColumnDataImpl(nullptr, 1, SQL_C_BINARY, false, true, "",
                               py::none(), false, TestSQLGetData,
                               TestHasTruncationDiagnostic);
    } else if (scenario == "lob_missing_indicator") {
        FetchLobColumnDataImpl(nullptr, 1, SQL_C_BINARY, false, true, "",
                               py::none(), false, TestSQLGetDataWithoutIndicator,
                               TestHasTruncationDiagnostic);
    } else if (scenario == "lob_missing_probe_indicator") {
        FetchLobColumnDataImpl(nullptr, 1, SQL_C_WCHAR, true, false, "utf-16le",
                               py::none(), false, TestSQLGetDataWithoutIndicator,
                               TestHasTruncationDiagnostic, true);
    } else if (scenario == "variable_missing_indicator") {
        std::vector<uint8_t> data;
        SQLLEN indicator = 0;
        size_t reservedBytes = 0;
        GetDataVar<uint8_t>(nullptr, 1, SQL_C_BINARY, data, &indicator,
                            reservedBytes, py::none(), false,
                            TestSQLGetDataWithoutIndicator,
                            TestHasTruncationDiagnostic);
    } else if (scenario == "stale_indicator_reset") {
        ColumnBuffers buffers(1, 2);
        buffers.indicators[0][0] = 7;
        buffers.indicators[0][1] = 9;
        ResetFetchIndicators(buffers, 1);
        return py::make_tuple(buffers.indicators[0][0],
                              buffers.indicators[0][1]);
    } else if (scenario == "diagnostic_read_failure") {
        HasDataTruncationDiagnosticWithReader(nullptr, TestSQLGetDiagRecFailure);
    } else if (scenario == "variant_missing_probe_indicator") {
        ValidateSqlVariantProbeIndicator(INVALID_FETCH_INDICATOR);
    } else if (scenario == "fixed_no_total") {
        ValidateBoundFetchIndicator(SQL_NO_TOTAL, sizeof(SQLINTEGER));
    } else if (scenario == "variable_no_total") {
        ValidateBoundFetchIndicator(SQL_NO_TOTAL, 0);
        return py::bool_(true);
    } else if (scenario == "lob_narrow_nul_progress") {
        testGetDataResults = {
            {static_cast<SQLRETURN>(SQL_SUCCESS_WITH_INFO), static_cast<SQLLEN>(1)},
            {static_cast<SQLRETURN>(SQL_SUCCESS), static_cast<SQLLEN>(0)},
        };
        testGetDataResultIndex = 0;
        py::object value = FetchLobColumnDataImpl(
            nullptr, 1, SQL_C_CHAR, false, false, "utf-8", py::none(), false,
            TestSQLGetDataZeroFill, TestHasTruncationDiagnostic);
        return py::make_tuple(py::len(value), testGetDataResultIndex);
    } else if (scenario == "lob_wide_nul_progress") {
        testGetDataResults = {
            {static_cast<SQLRETURN>(SQL_SUCCESS_WITH_INFO),
             static_cast<SQLLEN>(sizeof(SQLWCHAR))},
            {static_cast<SQLRETURN>(SQL_SUCCESS), static_cast<SQLLEN>(0)},
        };
        testGetDataResultIndex = 0;
        py::object value = FetchLobColumnDataImpl(
            nullptr, 1, SQL_C_WCHAR, true, false, "utf-16le", py::none(), false,
            TestSQLGetDataZeroFill, TestHasTruncationDiagnostic);
        return py::make_tuple(py::len(value), testGetDataResultIndex);
    } else if (scenario == "unrelated_warning_oversized") {
        testGetDataResults = {
            {static_cast<SQLRETURN>(SQL_SUCCESS_WITH_INFO), static_cast<SQLLEN>(2)},
        };
        testGetDataResultIndex = 0;
        std::vector<SQLCHAR> buffer;
        SQLLEN indicator = 0;
        size_t reservedBytes = 0;
        GetDataVar(nullptr, 1, SQL_C_BINARY, buffer, &indicator, reservedBytes,
                   py::none(), false, TestSQLGetData, TestHasUnrelatedWarning);
    } else if (scenario == "odd_direct_wchar") {
        ValidateWideCharByteLength(3);
    } else if (scenario == "odd_lob_wchar") {
        testGetDataResults = {
            {static_cast<SQLRETURN>(SQL_SUCCESS), static_cast<SQLLEN>(3)},
        };
        testGetDataResultIndex = 0;
        FetchLobColumnDataImpl(nullptr, 1, SQL_C_WCHAR, true, false, "utf-16le",
                               py::none(), false, TestSQLGetData,
                               TestHasTruncationDiagnostic);
    } else if (scenario == "truncation_no_progress") {
        testGetDataResults = {
            {static_cast<SQLRETURN>(SQL_SUCCESS_WITH_INFO), static_cast<SQLLEN>(0)},
        };
        testGetDataResultIndex = 0;
        std::vector<SQLCHAR> buffer;
        SQLLEN indicator = 0;
        size_t reservedBytes = 0;
        GetDataVar(nullptr, 1, SQL_C_BINARY, buffer, &indicator, reservedBytes, py::none(),
                   false, TestSQLGetData, TestHasTruncationDiagnostic);
    } else if (scenario == "sql_no_total_no_data") {
        testGetDataResults = {
            {static_cast<SQLRETURN>(SQL_SUCCESS_WITH_INFO), static_cast<SQLLEN>(SQL_NO_TOTAL)},
            {static_cast<SQLRETURN>(SQL_NO_DATA), std::numeric_limits<SQLLEN>::max()},
        };
        testGetDataResultIndex = 0;
        std::vector<SQLCHAR> buffer;
        SQLLEN indicator = 0;
        size_t reservedBytes = 0;
        const SQLRETURN ret = GetDataVar(nullptr, 1, SQL_C_BINARY, buffer, &indicator,
                                         reservedBytes, py::none(), false, TestSQLGetData,
                                         TestHasTruncationDiagnostic);
        return py::make_tuple(ret, indicator, testGetDataResultIndex, buffer.size());
    } else {
        throw py::value_error("Unknown fetch validation test scenario");
    }
    return py::none();
}

SQLRETURN ReadSelectedArrowRow(SqlHandlePtr handle, PendingArrowRows& pending,
                                SQLUSMALLINT columnCount, py::list& row,
                                const std::string& charEncoding, py::handle messages,
                                py::handle converters) {
    py::list columns;
    SQLRETURN ret = SQLDescribeCol_wrap(handle, columns, messages);
    if (!SQL_SUCCEEDED(ret)) {
        return ret;
    }
    if (columnCount > columns.size()) {
        ThrowStdException("Column count exceeds the pending result column count");
    }
    ret = CompletePendingArrowLobs(handle, pending, columns, columnCount, messages);
    if (!SQL_SUCCEEDED(ret)) {
        return ret;
    }
    py::list rows;
    SQLULEN end = pending.selectedRow + 1;
    ret = ConvertBufferedRows(handle->get(), pending.buffers, columns, rows, columnCount, end,
                               {}, charEncoding, pending.charCtype, messages, converters,
                               pending.selectedRow, pending.fetchSize);
    if (SQL_SUCCEEDED(ret)) {
        for (auto value : rows[0].cast<py::list>()) {
            row.append(value);
        }
    }
    return ret;
}

SQLRETURN DrainPendingArrowRows(SqlHandlePtr handle, py::list& rows, SQLULEN limit,
                                 const std::string& charEncoding, py::handle messages,
                                 py::handle converters) {
    auto pending = handle->pendingArrowRows();
    if (!pending || pending->next == pending->count) {
        return SQL_SUCCESS;
    }
    py::list columns;
    SQLRETURN ret = SQLDescribeCol_wrap(handle, columns, messages);
    if (!SQL_SUCCEEDED(ret)) {
        return ret;
    }
    const auto numCols = static_cast<SQLUSMALLINT>(columns.size());
    ret = CompletePendingArrowLobs(handle, *pending, columns, numCols, messages);
    if (!SQL_SUCCEEDED(ret)) {
        return ret;
    }
    SQLULEN end = pending->next + std::min(limit, pending->count - pending->next);
    ret = ConvertBufferedRows(handle->get(), pending->buffers, columns, rows, numCols, end,
                               {}, charEncoding, pending->charCtype, messages, converters,
                               pending->next, pending->fetchSize);
    if (SQL_SUCCEEDED(ret)) {
        pending->next = end;
        if (pending->next == pending->count) {
            handle->setPendingArrowRows(nullptr);
        }
    }
    return ret;
}

int32_t days_from_civil(int y, int m, int d) {
    // Implements the "days_from_civil" algorithm by Howard Hinnant
    // Returns number of days since Unix epoch (1970-01-01)
    y -= m <= 2;
    const int era = (y >= 0 ? y : y - 399) / 400;
    const unsigned yoe = static_cast<unsigned>(y - era * 400);            // [0, 399]
    const unsigned doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;  // [0, 365]
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;           // [0, 146096]
    return era * 146097 + static_cast<int>(doe) - 719468;
}

class ArrowReaderState {
    std::weak_ptr<SqlHandle> handle;
    std::mutex cancelMutex;
    std::atomic<bool> fetching{false};
    bool closeRequested = false;  // Accessed with the GIL held.
    bool cancelSent = false;      // Published by the fetch-completion fence.

public:
    explicit ArrowReaderState(SqlHandlePtr handle) : handle(std::move(handle)) {}

    bool closed() const { return closeRequested; }
    bool cancelled() const { return cancelSent; }

    void requestClose() {
        closeRequested = true;
        if (!fetching.load())
            return;
        auto statement = handle.lock();
        if (!statement)
            return;
        // An idle SQLCancel can close the result set. Do not issue it between
        // batches (or while the fetch thread is processing a completed rowset).
        py::gil_scoped_release release;
        std::lock_guard<std::mutex> lock(cancelMutex);
        if (fetching.load() && !cancelSent && SQLCancel_ptr) {
            statement->cancel();
            cancelSent = true;
        }
    }

    SQLRETURN fetch(SQLHSTMT hStmt) {
        fetching.store(true);
        py::gil_scoped_release release;
        SQLRETURN ret = SQLFetch_ptr(hStmt);
        {
            // SQLCancel may still be running after SQLFetch returns. Neither
            // diagnostics nor another ODBC call may race that cancellation.
            std::lock_guard<std::mutex> lock(cancelMutex);
            fetching.store(false);
        }
        return ret;
    }
};

struct ArrowFetchDiagnostics {
    SQLSMALLINT cancellationRecord = 0;
    SQLSMALLINT errorRecord = 0;
};

static ArrowFetchDiagnostics GetArrowCancellationDiagnostics(SQLHSTMT hStmt,
                                                            bool allowClosedCursor) {
    ArrowFetchDiagnostics result;
    for (SQLSMALLINT record = 1; record < std::numeric_limits<SQLSMALLINT>::max(); ++record) {
        SQLWCHAR state[6] = {};
        SQLINTEGER nativeError = 0;
        SQLWCHAR message[2] = {};
        SQLSMALLINT length = 0;
        SQLRETURN ret = SQLGetDiagRec_ptr(SQL_HANDLE_STMT, hStmt, record, state, &nativeError,
                                          message, 2, &length);
        if (ret == SQL_NO_DATA)
            return result;
        if (!SQL_SUCCEEDED(ret)) {
            if (!result.errorRecord)
                result.errorRecord = record;
            return result;
        }
        auto matches = [&](const char* expected) {
            for (int i = 0; i < 5; ++i) {
                if (state[i] != expected[i])
                    return false;
            }
            return true;
        };
        // A cancel can win just before entry to SQLFetch, closing the cursor.
        // Only recognize those diagnostics after this reader issued cancellation;
        // unrelated statement errors must retain the normal exception path.
        if (matches("HY008") ||
            (allowClosedCursor &&
             (matches("HY007") || matches("HY010") || matches("24000")))) {
            if (!result.cancellationRecord)
                result.cancellationRecord = record;
        } else if ((state[0] != '0' || state[1] != '1') && !result.errorRecord) {
            result.errorRecord = record;
        }
    }
    if (!result.errorRecord)
        result.errorRecord = 1;
    return result;
}

SQLRETURN FetchArrowBatch_wrap(SqlHandlePtr StatementHandle, py::list& capsules,
                               py::handle arrowBatchSizeArg,
                               int charCtype, py::handle messages = {},
                               const std::shared_ptr<ArrowReaderState>& readerState = nullptr) {
    PERF_TIMER("FetchArrowBatch_wrap");
    const int arrowBatchSize =
        ValidateNativeRowCountArgument(arrowBatchSizeArg, "Arrow batch size", true);
    const size_t batchSize = static_cast<size_t>(arrowBatchSize);
    const size_t offsetCount = CheckedAddSize(batchSize, 1, "Arrow batch size is too large");
    const size_t initialVarDataSize =
        CheckedMultiplySize(batchSize, 42, "Arrow batch size is too large");
    const size_t bitmapSize =
        CheckedAddSize(batchSize, 7, "Arrow batch size is too large") / 8;
    if (readerState && readerState->closed())
        return SQL_NO_DATA;
    // Fetch narrow char data as SQL_C_CHAR if on Linux/macOS and configured by the user
    charCtype = EffectiveCharCtypeForFetch(charCtype, "utf-8");
    if (arrowBatchSize > 0) {
        PendingRowsForNextFetch(StatementHandle);
    }
    auto [pendingGeneration, pending] = StatementHandle->pendingArrowSnapshot();
    if (pending) {
        charCtype = pending->charCtype;
    }

    // An overly large fetch size doesn't seem to help performance.
    int fetchSize = pending ? pending->fetchSize
                           : arrowBatchSize > 0 ? std::min(arrowBatchSize, 64) : 1;

    SQLRETURN ret = SQL_ERROR;
    ResultMetadataFailureGuard metadataFailure(StatementHandle->resultMetadata, ret);
    SQLHSTMT hStmt = StatementHandle->get();
    // Retrieve column count
    SQLSMALLINT numCols = SQLNumResultCols_wrap(StatementHandle, messages);
    if (numCols <= 0) {
        ThrowStdException("No active result set. Cannot fetch Arrow batch.");
    }

    // Retrieve column metadata
    py::list columnNames;
    ret = SQLDescribeCol_wrap(StatementHandle, columnNames, messages);
    if (!SQL_SUCCEEDED(ret)) {
        LOG("Failed to get column descriptions");
        return ret;
    }

    bool hasLobColumns = false;

    std::vector<SQLSMALLINT> dataTypes(numCols);
    std::vector<SQLULEN> columnSizes(numCols);
    std::vector<size_t> fixedValueSizes(numCols);
    std::vector<bool> columnNullable(numCols);
    std::vector<bool> columnVarLen(numCols, false);
    std::vector<int64_t> nullCounts(numCols, 0);
    size_t reservedBytes = pending ? pending->reservedBytes : 0;
    std::vector<size_t> vectorDimensions(numCols, 0);
    std::vector<int> vectorSubtypes(numCols, 0);

    std::vector<std::unique_ptr<ArrowArrayPrivateData>> arrowArrayPrivateData(numCols);
    std::vector<std::unique_ptr<ArrowSchemaPrivateData>> arrowSchemaPrivateData(numCols);
    for (SQLSMALLINT i = 0; i < numCols; i++) {
        arrowArrayPrivateData[i] = std::make_unique<ArrowArrayPrivateData>();
        auto& arrowColumnProducer = arrowArrayPrivateData[i];
        arrowSchemaPrivateData[i] = std::make_unique<ArrowSchemaPrivateData>();

        auto colMeta = columnNames[i].cast<py::dict>();
        SQLSMALLINT dataType = colMeta["DataType"].cast<SQLSMALLINT>();
        SQLULEN columnSize = colMeta["ColumnSize"].cast<SQLULEN>();
        SQLSMALLINT nullable = colMeta["Nullable"].cast<SQLSMALLINT>();

        dataTypes[i] = dataType;
        columnSizes[i] = columnSize;
        fixedValueSizes[i] = FixedFetchValueSize(dataType);
        columnNullable[i] = (nullable != SQL_NO_NULLS);

        if (dataType == SQL_SS_JSON ||
            ((dataType == SQL_WVARCHAR || dataType == SQL_WLONGVARCHAR || dataType == SQL_VARCHAR ||
             dataType == SQL_LONGVARCHAR || dataType == SQL_VARBINARY ||
             dataType == SQL_LONGVARBINARY || dataType == SQL_SS_XML || dataType == SQL_SS_UDT) &&
             (columnSize == 0 || columnSize == SQL_NO_TOTAL || columnSize > SQL_MAX_LOB_SIZE))) {
            hasLobColumns = true;
            if (fetchSize > 1) {
                fetchSize = 1;  // LOBs require row-by-row fetch
            }
        }

        columnSizes[i] = columnSize;

        std::string columnName = colMeta["ColumnName"].cast<std::string>();
        size_t nameLen = columnName.length() + 1;
        arrowSchemaPrivateData[i]->name = std::make_unique<char[]>(nameLen);
        std::memcpy(arrowSchemaPrivateData[i]->name.get(), columnName.c_str(), nameLen);

        std::string format = "";
        switch (dataType) {
            case SQL_SS_VECTOR: {
                if (columnSize < sizeof(SQL_SS_VECTOR_STRUCT) ||
                    (columnSize - sizeof(SQL_SS_VECTOR_STRUCT)) % sizeof(float) != 0)
                    throw py::value_error("ODBC returned invalid vector column metadata");
                size_t dimensions = (columnSize - sizeof(SQL_SS_VECTOR_STRUCT)) / sizeof(float);
                int subtype = colMeta["DecimalDigits"].cast<int>();
                vectorSubtypes[i] = subtype;
                ValidateVectorShape(dimensions, subtype);
                vectorDimensions[i] = dimensions;
                hasLobColumns = true;  // Vector ABI pointers cannot be copied as bound columns.
                fetchSize = 1;
                format = "+w:" + std::to_string(dimensions);
                arrowColumnProducer->float32Val = AllocateArrowArray<float>(
                    CheckedMultiplySize(static_cast<size_t>(arrowBatchSize), dimensions,
                                        "Arrow vector buffer is too large"),
                    reservedBytes, "Arrow vector buffer is too large");
                arrowColumnProducer->ptrValueBuffer = nullptr;
                auto& metadata = arrowSchemaPrivateData[i]->metadata;
                auto appendInt = [&](int32_t value) {
                    metadata.append(reinterpret_cast<const char*>(&value), sizeof(value));
                };
                const std::string key = "mssql.vector.base_type";
                const std::string value = subtype == 1 ? "float16" : "float32";
                appendInt(1);
                appendInt(static_cast<int32_t>(key.size()));
                metadata.append(key);
                appendInt(static_cast<int32_t>(value.size()));
                metadata.append(value);
                break;
            }
            case SQL_CHAR:
            case SQL_VARCHAR:
            case SQL_LONGVARCHAR:
            case SQL_SS_XML:
            case SQL_SS_JSON:
            case SQL_WCHAR:
            case SQL_WVARCHAR:
            case SQL_WLONGVARCHAR:
            case SQL_GUID:
                format = "U";
                arrowColumnProducer->varVal =
                    AllocateArrowArray<uint64_t>(offsetCount, reservedBytes,
                                                 "Arrow offset buffer is too large");
                EnsureNativeFetchBufferSize(arrowColumnProducer->varData, initialVarDataSize,
                                        reservedBytes);
                columnVarLen[i] = true;
                // start at offset 0
                arrowColumnProducer->varVal[0] = 0;
                arrowColumnProducer->ptrValueBuffer = arrowColumnProducer->varVal.get();
                break;
            case SQL_SS_UDT:
            case SQL_BINARY:
            case SQL_VARBINARY:
            case SQL_LONGVARBINARY:
                format = "Z";
                arrowColumnProducer->varVal =
                    AllocateArrowArray<uint64_t>(offsetCount, reservedBytes,
                                                 "Arrow offset buffer is too large");
                EnsureNativeFetchBufferSize(arrowColumnProducer->varData, initialVarDataSize,
                                        reservedBytes);
                columnVarLen[i] = true;
                // start at offset 0
                arrowColumnProducer->varVal[0] = 0;
                arrowColumnProducer->ptrValueBuffer = arrowColumnProducer->varVal.get();
                break;
            case SQL_TINYINT:
                format = "C";
                arrowColumnProducer->uint8Val =
                    AllocateArrowArray<uint8_t>(batchSize, reservedBytes,
                                                "Arrow value buffer is too large");
                arrowColumnProducer->ptrValueBuffer = arrowColumnProducer->uint8Val.get();
                break;
            case SQL_SMALLINT:
                format = "s";
                arrowColumnProducer->int16Val =
                    AllocateArrowArray<int16_t>(batchSize, reservedBytes,
                                                "Arrow value buffer is too large");
                arrowColumnProducer->ptrValueBuffer = arrowColumnProducer->int16Val.get();
                break;
            case SQL_INTEGER:
                format = "i";
                arrowColumnProducer->int32Val =
                    AllocateArrowArray<int32_t>(batchSize, reservedBytes,
                                                "Arrow value buffer is too large");
                arrowColumnProducer->ptrValueBuffer = arrowColumnProducer->int32Val.get();
                break;
            case SQL_BIGINT:
                format = "l";
                arrowColumnProducer->int64Val =
                    AllocateArrowArray<int64_t>(batchSize, reservedBytes,
                                                "Arrow value buffer is too large");
                arrowColumnProducer->ptrValueBuffer = arrowColumnProducer->int64Val.get();
                break;
            case SQL_REAL:
                format = "f";
                arrowColumnProducer->float32Val =
                    AllocateArrowArray<float>(batchSize, reservedBytes,
                                              "Arrow value buffer is too large");
                arrowColumnProducer->ptrValueBuffer = arrowColumnProducer->float32Val.get();
                break;
            case SQL_FLOAT:
            case SQL_DOUBLE:
                format = "g";
                arrowColumnProducer->float64Val =
                    AllocateArrowArray<double>(batchSize, reservedBytes,
                                               "Arrow value buffer is too large");
                arrowColumnProducer->ptrValueBuffer = arrowColumnProducer->float64Val.get();
                break;
            case SQL_DECIMAL:
            case SQL_NUMERIC: {
                std::ostringstream formatStream;
                formatStream << "d:" << columnSize << ","
                             << colMeta["DecimalDigits"].cast<SQLSMALLINT>();
                std::string formatStr = formatStream.str();
                size_t formatLen = formatStr.length() + 1;
                arrowSchemaPrivateData[i]->format = std::make_unique<char[]>(formatLen);
                std::memcpy(arrowSchemaPrivateData[i]->format.get(), formatStr.c_str(), formatLen);
                format = arrowSchemaPrivateData[i]->format.get();
                arrowColumnProducer->decimalVal =
                    AllocateArrowArray<Int128_t>(batchSize, reservedBytes,
                                                 "Arrow value buffer is too large");
                arrowColumnProducer->ptrValueBuffer = arrowColumnProducer->decimalVal.get();
                break;
            }
            case SQL_TIMESTAMP:
            case SQL_TYPE_TIMESTAMP:
            case SQL_DATETIME:
                format = "tsu:";
                arrowColumnProducer->tsMicroVal =
                    AllocateArrowArray<int64_t>(batchSize, reservedBytes,
                                                "Arrow value buffer is too large");
                arrowColumnProducer->ptrValueBuffer = arrowColumnProducer->tsMicroVal.get();
                break;
            case SQL_SS_TIMESTAMPOFFSET:
                format = "tsu:+00:00";
                arrowColumnProducer->tsMicroVal =
                    AllocateArrowArray<int64_t>(batchSize, reservedBytes,
                                                "Arrow value buffer is too large");
                arrowColumnProducer->ptrValueBuffer = arrowColumnProducer->tsMicroVal.get();
                break;
            case SQL_TYPE_DATE:
                format = "tdD";
                arrowColumnProducer->dateVal =
                    AllocateArrowArray<int32_t>(batchSize, reservedBytes,
                                                "Arrow value buffer is too large");
                arrowColumnProducer->ptrValueBuffer = arrowColumnProducer->dateVal.get();
                break;
            case SQL_SS_TIME2:
                format = "ttn";
                arrowColumnProducer->timeNanoVal =
                    AllocateArrowArray<int64_t>(batchSize, reservedBytes,
                                                "Arrow value buffer is too large");
                arrowColumnProducer->ptrValueBuffer = arrowColumnProducer->timeNanoVal.get();
                break;
            case SQL_BIT:
                format = "b";
                arrowColumnProducer->bitVal =
                    AllocateArrowArray<uint8_t>(bitmapSize, reservedBytes,
                                                "Arrow bitmap is too large");
                std::memset(arrowColumnProducer->bitVal.get(), 0, bitmapSize);
                arrowColumnProducer->ptrValueBuffer = arrowColumnProducer->bitVal.get();
                break;
            default:
                std::ostringstream errorString;
                errorString << "Unsupported data type for Arrow batch fetch for column - "
                            << columnName.c_str() << ", Type - " << dataType << ", column ID - "
                            << (i + 1);
                LOG("FetchArrowBatch: %s", errorString.str().c_str());
                ThrowStdException(errorString.str());
                break;
        }

        // Store format string if not already stored.
        // For non-decimal types, format is now a static string.
        if (!arrowSchemaPrivateData[i]->format) {
            size_t formatLen = format.length() + 1;
            arrowSchemaPrivateData[i]->format = std::make_unique<char[]>(formatLen);
            std::memcpy(arrowSchemaPrivateData[i]->format.get(), format.c_str(), formatLen);
        }

        arrowColumnProducer->valid =
            AllocateArrowArray<uint8_t>(bitmapSize, reservedBytes, "Arrow bitmap is too large");
        // Initialize validity bitmap to all valid
        std::memset(arrowColumnProducer->valid.get(), 0xFF, bitmapSize);
    }

    if (arrowBatchSize > 0 && !hasLobColumns && !pending) {
        const size_t rowSize = BoundRowBufferBytes(columnNames, numCols, charCtype);
        const size_t remainingBytes = MAX_NATIVE_FETCH_BYTES - reservedBytes;
        const size_t rowsWithinBudget = remainingBytes / rowSize;
        if (rowsWithinBudget == 0) {
            ThrowStdException("Native fetch buffers exceed the 256 MiB allocation limit");
        }
        fetchSize = static_cast<int>(std::min<size_t>(fetchSize, rowsWithinBudget));
    }

    const int bufferFetchSize = arrowBatchSize > 0 ? fetchSize : 0;
    if (!pending && bufferFetchSize > 0) {
        ReserveNativeFetchBytes(
            reservedBytes,
            CheckedMultiplySize(static_cast<size_t>(numCols),
                                static_cast<size_t>(bufferFetchSize),
                                "Native fetch indicator buffer is too large"),
            sizeof(SQLLEN));
    }
    // Initialize column buffers
    if (!pending) {
        pending = std::make_shared<PendingArrowRows>(numCols, bufferFetchSize, charCtype,
                                                     hasLobColumns);
        pending->reservedBytes = static_cast<size_t>(numCols) * bufferFetchSize * sizeof(SQLLEN);
    }
    auto& buffers = pending->buffers;
    SQLULEN& numRowsFetched = pending->count;
    FetchStateGuard fetchStateGuard(StatementHandle, messages, pending);

    if (!hasLobColumns && bufferFetchSize > 0) {
        const size_t before = reservedBytes;
        ret = SQLBindColums(hStmt, buffers, columnNames, numCols, fetchSize, reservedBytes,
                            charCtype, messages);
        pending->reservedBytes += reservedBytes - before;
        if (!SQL_SUCCEEDED(ret)) {
            LOG("Error when binding columns");
            return ret;
        }
    }

    if (arrowBatchSize > 0) {
        if (!StatementHandle->publishPendingArrowRows(pendingGeneration, pending)) {
            ThrowStdException("Result was reset while preparing an Arrow fetch");
        }
    }
    fetchStateGuard.configure(fetchSize);

    int idxRowArrow = 0;

    while (idxRowArrow < arrowBatchSize) {
        if (pending->next == pending->count) {
            if (readerState && readerState->closed())
                return SQL_NO_DATA;
            const int spaceLeftInArrowBatch = arrowBatchSize - idxRowArrow;
            const int currentFetchSize = std::min(fetchSize, spaceLeftInArrowBatch);
            fetchStateGuard.setRowArraySize(currentFetchSize);
            numRowsFetched = 0;
            ResetFetchIndicators(buffers, static_cast<size_t>(currentFetchSize));
            if (readerState) {
                ret = readerState->fetch(hStmt);
            } else {
                py::gil_scoped_release release;
                ret = SQLFetch_ptr(hStmt);
            }
            if (ret == SQL_SUCCESS_WITH_INFO || ret == SQL_ERROR) {
                const bool closing = readerState && readerState->closed();
                auto diagnostics = GetArrowCancellationDiagnostics(
                    hStmt, closing && readerState->cancelled());
                if (diagnostics.cancellationRecord) {
                    StatementHandle->setPendingArrowRows(nullptr);
                    CaptureFetchDiagnostics(hStmt, SQL_SUCCESS_WITH_INFO, messages);
                    if (closing && !diagnostics.errorRecord)
                        return SQL_NO_DATA;
                    auto error = SQLReadError(
                        SQL_HANDLE_STMT, hStmt, SQL_ERROR,
                        diagnostics.errorRecord ? diagnostics.errorRecord
                                                : diagnostics.cancellationRecord);
                    LOG("Arrow fetch error: SQLSTATE=%s; message=%s",
                        error.sqlState.c_str(), error.ddbcErrorMsg.c_str());
                    py::module_::import("mssql_python.exceptions")
                        .attr("raise_exception")(error.sqlState, error.ddbcErrorMsg,
                                                 "native_error"_a = error.nativeError);
                }
            }
            if (!SQL_SUCCEEDED(ret) && ret != SQL_NO_DATA) {
                StatementHandle->setPendingArrowRows(nullptr);
            }
            fetchStateGuard.observe(ret);
            if (readerState && readerState->closed())
                return SQL_NO_DATA;
            if (ret == SQL_NO_DATA) {
                pending->next = pending->count = 0;
                ret = SQL_SUCCESS;
                break;
            }
            if (!SQL_SUCCEEDED(ret)) {
                return ret;
            }
            ValidateArrowFetchedRowCount(numRowsFetched, currentFetchSize,
                                         spaceLeftInArrowBatch);
            pending->next = 0;
            pending->lobColumn = 0;
            pending->lobStart = pending->lobRequired = 0;
        }
        for (SQLULEN idxRowSql = pending->next;
             idxRowSql < numRowsFetched && idxRowArrow < arrowBatchSize; idxRowSql++) {
            try {
                if (hasLobColumns) {
                    for (; pending->lobColumn < numCols; ++pending->lobColumn) {
                        ret = ReadArrowLobColumn(hStmt, *pending, dataTypes[pending->lobColumn],
                                                  pending->lobColumn, reservedBytes, messages,
                                                  columnSizes[pending->lobColumn],
                                                  vectorSubtypes[pending->lobColumn]);
                        CheckFetchError(StatementHandle, ret);
                        if (!SQL_SUCCEEDED(ret)) {
                            return ret;
                        }
                    }
                }
                // Reserve the whole row before modifying any Arrow values or offsets.
                // Keep the raw row (and the rest of its rowset) pending on quota exhaustion.
                for (SQLUSMALLINT col = 0; col < numCols; ++col) {
                    const auto type = dataTypes[col];
                    if (buffers.indicators[col][idxRowSql] != SQL_NULL_DATA &&
                        (type == SQL_DECIMAL || type == SQL_NUMERIC)) {
                        ValidateDecimalDataLength(buffers.indicators[col][idxRowSql]);
                        CheckedArrowSourceOffset(buffers.charBuffers[col], idxRowSql,
                                                 MAX_DIGITS_IN_NUMERIC,
                                                 buffers.indicators[col][idxRowSql]);
                    }
                    if (!columnVarLen[col] || buffers.indicators[col][idxRowSql] == SQL_NULL_DATA) {
                        continue;
                    }
                    const SQLLEN indicator = buffers.indicators[col][idxRowSql];
                    if (indicator < 0) {
                        ThrowStdException("Unexpected negative data length.");
                    }
                    size_t bytes = static_cast<size_t>(indicator);
                    if (type == SQL_GUID) {
                        bytes = 37;
                    } else if (type == SQL_WCHAR || type == SQL_WVARCHAR ||
                               type == SQL_WLONGVARCHAR || type == SQL_SS_XML ||
                               type == SQL_SS_JSON ||
                               ((type == SQL_CHAR || type == SQL_VARCHAR ||
                                 type == SQL_LONGVARCHAR) && charCtype == SQL_C_WCHAR)) {
                        if (bytes % sizeof(SQLWCHAR) != 0) {
                            ThrowStdException("Wide-character data has an invalid byte length");
                        }
                        const auto& source = buffers.wcharBuffers[col];
                        const size_t stride = source.size() / pending->fetchSize;
                        const size_t offset =
                            CheckedArrowSourceOffset(source, idxRowSql, stride, bytes);
                        bytes = simdutf::utf8_length_from_utf16le_with_replacement(
                                    reinterpret_cast<const char16_t*>(source.data() + offset),
                                    bytes / sizeof(SQLWCHAR)).count;
                    }
                    auto& producer = arrowArrayPrivateData[col];
                    EnsureNativeFetchBufferSize(
                        producer->varData,
                        CheckedAddSize(producer->varVal[idxRowArrow], bytes,
                                        "Arrow value buffer is too large"), reservedBytes);
                }
            } catch (const NativeFetchLimit&) {
                if (idxRowArrow == 0) {
                    ThrowStdException("One Arrow row cannot fit within the 256 MiB native "
                                      "fetch budget. The row remains pending; use a row-wise "
                                      "fetch to recover it when its source buffers fit.");
                }
                goto arrow_batch_complete;
            }
            for (SQLUSMALLINT idxCol = 0; idxCol < numCols; idxCol++) {
                auto& arrowColumnProducer = arrowArrayPrivateData[idxCol];
                auto dataType = dataTypes[idxCol];
                auto columnSize = columnSizes[idxCol];

                SQLLEN indicator = buffers.indicators[idxCol][idxRowSql];

                if (indicator == SQL_NULL_DATA) {
                    // Mark as null in validity bitmap
                    size_t bytePos = idxRowArrow / 8;
                    size_t bitPos = idxRowArrow % 8;
                    arrowColumnProducer->valid[bytePos] &= ~(1 << bitPos);

                    // Value buffer for variable length data types needs to be set appropriately
                    // as it will be used by the next non null value
                    switch (dataType) {
                        case SQL_CHAR:
                        case SQL_VARCHAR:
                        case SQL_LONGVARCHAR:
                        case SQL_SS_XML:
                        case SQL_SS_JSON:
                        case SQL_WCHAR:
                        case SQL_WVARCHAR:
                        case SQL_WLONGVARCHAR:
                        case SQL_GUID:
                        case SQL_SS_UDT:
                        case SQL_BINARY:
                        case SQL_VARBINARY:
                        case SQL_LONGVARBINARY:
                            arrowColumnProducer->varVal[idxRowArrow + 1] =
                                arrowColumnProducer->varVal[idxRowArrow];
                            break;
                        default:
                            break;
                    }

                    nullCounts[idxCol] += 1;
                    continue;
                } else if (indicator < 0) {
                    // Negative value is unexpected, log column index, SQL type & raise exception
                    LOG("Unexpected negative data length. Column ID - %d, SQL Type - %d, Data "
                        "Length - %lld",
                        idxCol + 1, dataType, (long long)indicator);
                    ThrowStdException("Unexpected negative data length.");
                }
                auto dataLen = static_cast<uint64_t>(indicator);
                if (fixedValueSizes[idxCol] != 0 &&
                    dataLen != fixedValueSizes[idxCol]) {
                    ThrowStdException(
                        "Fixed-width data indicator does not match the bound buffer size");
                }

                switch (dataType) {
                    case SQL_SS_VECTOR: {
                        const auto& elements = buffers.realBuffers[idxCol];
                        const size_t dimensions = vectorDimensions[idxCol];
                        const size_t row = static_cast<size_t>(idxRowArrow);
                        auto* destination = arrowColumnProducer->float32Val.get();
                        if (dimensions == 0 || elements.size() != dimensions ||
                            row >= batchSize || destination == nullptr) {
                            ThrowStdException("Invalid Arrow vector buffer or row index");
                        }
                        std::copy_n(elements.begin(), dimensions, destination + row * dimensions);
                        break;
                    }
                    case SQL_SS_UDT:
                    case SQL_BINARY:
                    case SQL_VARBINARY:
                    case SQL_LONGVARBINARY: {
                        SQLULEN processedColumnSize = columnSize;
                        HandleZeroColumnSizeAtFetch(processedColumnSize);
                        const size_t fetchBufferSize = hasLobColumns
                                                           ? buffers.charBuffers[idxCol].size()
                                                           : CheckedFetchColumnSize(
                                                                 processedColumnSize);
                        auto target_vec = &arrowColumnProducer->varData;
                        auto start = arrowColumnProducer->varVal[idxRowArrow];
                        if (dataLen > 0) {
                            const size_t sourceOffset = CheckedArrowSourceOffset(
                                buffers.charBuffers[idxCol], idxRowSql, fetchBufferSize, dataLen);
                            EnsureNativeFetchBufferSize(
                                *target_vec,
                                CheckedAddSize(start, dataLen, "Arrow value buffer is too large"),
                                reservedBytes);

                            std::memcpy(&(*target_vec)[start],
                                        &buffers.charBuffers[idxCol][sourceOffset], dataLen);
                        }
                        arrowColumnProducer->varVal[idxRowArrow + 1] = start + dataLen;
                        break;
                    }
                    case SQL_CHAR:
                    case SQL_VARCHAR:
                    case SQL_LONGVARCHAR: {
                        if (charCtype == SQL_C_CHAR) {
                            SQLULEN processedColumnSize = columnSize;
                            HandleZeroColumnSizeAtFetch(processedColumnSize);
#if defined(__APPLE__) || defined(__linux__)
                            const size_t fetchBufferSize = hasLobColumns
                                                               ? buffers.charBuffers[idxCol].size()
                                                               : CheckedAddSize(
                                                                     CheckedMultiplySize(
                                                                         CheckedFetchColumnSize(
                                                                             processedColumnSize),
                                                                         4,
                                                                         "Column fetch stride is too large"),
                                                                     1,
                                                                     "Column fetch stride is too large");
#else
                            const size_t fetchBufferSize = hasLobColumns
                                                               ? buffers.charBuffers[idxCol].size()
                                                               : CheckedAddSize(
                                                                     CheckedFetchColumnSize(
                                                                         processedColumnSize),
                                                                     1,
                                                                     "Column fetch stride is too large");
#endif
                            ValidateArrowTextPayloadLength<SQLCHAR>(fetchBufferSize, dataLen);
                            const size_t sourceOffset = CheckedArrowSourceOffset(
                                buffers.charBuffers[idxCol], idxRowSql, fetchBufferSize, dataLen);
                            auto target_vec = &arrowColumnProducer->varData;
                            auto start = arrowColumnProducer->varVal[idxRowArrow];
                            if (dataLen > 0) {
                                EnsureNativeFetchBufferSize(
                                    *target_vec,
                                    CheckedAddSize(start, dataLen,
                                                   "Arrow value buffer is too large"),
                                    reservedBytes);

                                std::memcpy(&(*target_vec)[start],
                                            &buffers.charBuffers[idxCol][sourceOffset], dataLen);
                            }
                            arrowColumnProducer->varVal[idxRowArrow + 1] = start + dataLen;
                            break;
                        }
                        // else fall through to SQL_C_WCHAR case
                    }
                    case SQL_SS_XML:
                    case SQL_SS_JSON:
                    case SQL_WCHAR:
                    case SQL_WVARCHAR:
                    case SQL_WLONGVARCHAR: {
                        // We have previously fetched these as WCHARs, even for SQL_CHAR types.
                        if (dataLen % sizeof(SQLWCHAR) != 0) {
                            ThrowStdException("Wide-character data has an invalid byte length");
                        }
                        const size_t dataLenW = dataLen / sizeof(SQLWCHAR);
                        SQLULEN processedColumnSize = columnSize;
                        HandleZeroColumnSizeAtFetch(processedColumnSize);
                        const size_t fetchBufferSize = hasLobColumns
                                                           ? buffers.wcharBuffers[idxCol].size()
                                                           : CheckedAddSize(
                                                                 CheckedFetchColumnSize(
                                                                     processedColumnSize),
                                                                 1,
                                                                 "Column fetch stride is too large");
                        ValidateArrowTextPayloadLength<SQLWCHAR>(fetchBufferSize, dataLen);
                        const size_t sourceOffset = CheckedArrowSourceOffset(
                            buffers.wcharBuffers[idxCol], idxRowSql, fetchBufferSize, dataLen);
                        auto wcharSource = &buffers.wcharBuffers[idxCol][sourceOffset];
                        const size_t start = arrowColumnProducer->varVal[idxRowArrow];
                        auto target_vec = &arrowColumnProducer->varData;
                        static_assert(sizeof(SQLWCHAR) == sizeof(char16_t));
                        static_assert(alignof(SQLWCHAR) == alignof(char16_t));
                        const auto* utf16Source = reinterpret_cast<const char16_t*>(wcharSource);
                        size_t bytesWritten = simdutf::convert_utf16le_to_utf8_with_replacement(
                            utf16Source, dataLenW,
                            reinterpret_cast<char*>(target_vec->data() + start));

                        arrowColumnProducer->varVal[idxRowArrow + 1] = start + bytesWritten;
                        break;
                    }
                    case SQL_GUID: {
                        // GUID is stored as a 36-character string in Arrow (e.g.,
                        // "550e8400-e29b-41d4-a716-446655440000") Each GUID is exactly 36 bytes in
                        // UTF-8
                        auto target_vec = &arrowColumnProducer->varData;
                        const size_t start = arrowColumnProducer->varVal[idxRowArrow];

                        // Ensure buffer has space for the GUID string + null terminator
                        EnsureNativeFetchBufferSize(
                            *target_vec,
                            CheckedAddSize(start, 37, "Arrow value buffer is too large"),
                            reservedBytes);

                        // Get the GUID from the buffer
                        const SQLGUID& guidValue = buffers.guidBuffers[idxCol][idxRowSql];

                        // Convert GUID to string format: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
                        snprintf(reinterpret_cast<char*>(&target_vec->data()[start]), 37,
                                 "%08X-%04X-%04X-%02X%02X-%02X%02X%02X%02X%02X%02X",
                                 guidValue.Data1, guidValue.Data2, guidValue.Data3,
                                 guidValue.Data4[0], guidValue.Data4[1], guidValue.Data4[2],
                                 guidValue.Data4[3], guidValue.Data4[4], guidValue.Data4[5],
                                 guidValue.Data4[6], guidValue.Data4[7]);

                        // Update offset for next row, ignoring null terminator
                        arrowColumnProducer->varVal[idxRowArrow + 1] = start + 36;
                        break;
                    }
                    case SQL_TINYINT:
                        arrowColumnProducer->uint8Val[idxRowArrow] =
                            buffers.charBuffers[idxCol][idxRowSql];
                        break;
                    case SQL_SMALLINT:
                        arrowColumnProducer->int16Val[idxRowArrow] =
                            buffers.smallIntBuffers[idxCol][idxRowSql];
                        break;
                    case SQL_INTEGER:
                        arrowColumnProducer->int32Val[idxRowArrow] =
                            buffers.intBuffers[idxCol][idxRowSql];
                        break;
                    case SQL_BIGINT:
                        arrowColumnProducer->int64Val[idxRowArrow] =
                            buffers.bigIntBuffers[idxCol][idxRowSql];
                        break;
                    case SQL_REAL:
                        arrowColumnProducer->float32Val[idxRowArrow] =
                            buffers.realBuffers[idxCol][idxRowSql];
                        break;
                    case SQL_FLOAT:
                    case SQL_DOUBLE:
                        arrowColumnProducer->float64Val[idxRowArrow] =
                            buffers.doubleBuffers[idxCol][idxRowSql];
                        break;
                    case SQL_DECIMAL:
                    case SQL_NUMERIC: {
                        // Relies on overloaded operators defined in Int128_t struct
                        ValidateDecimalDataLength(dataLen);
                        Int128_t decimalValue(0, 0);
                        auto start = idxRowSql * MAX_DIGITS_IN_NUMERIC;
                        int sign = 1;
                        for (SQLULEN idx = start; idx < start + dataLen; idx++) {
                            char digitChar = buffers.charBuffers[idxCol][idx];
                            if (digitChar == '-') {
                                sign = -1;
                            } else if (digitChar >= '0' && digitChar <= '9') {
                                decimalValue =
                                    decimalValue.multiply_by_10() + (uint64_t)(digitChar - '0');
                            }
                        }
                        arrowColumnProducer->decimalVal[idxRowArrow] =
                            (sign > 0) ? decimalValue : -decimalValue;
                        break;
                    }
                    case SQL_TIMESTAMP:
                    case SQL_TYPE_TIMESTAMP:
                    case SQL_DATETIME: {
                        SQL_TIMESTAMP_STRUCT sql_value =
                            buffers.timestampBuffers[idxCol][idxRowSql];
                        int64_t days =
                            days_from_civil(sql_value.year, sql_value.month, sql_value.day);
                        arrowColumnProducer->tsMicroVal[idxRowArrow] =
                            days * 86400 * 1000000 +
                            static_cast<int64_t>(sql_value.hour) * 3600 * 1000000 +
                            static_cast<int64_t>(sql_value.minute) * 60 * 1000000 +
                            static_cast<int64_t>(sql_value.second) * 1000000 +
                            static_cast<int64_t>(sql_value.fraction) / 1000;
                        break;
                    }
                    case SQL_SS_TIMESTAMPOFFSET: {
                        DateTimeOffset sql_value = buffers.datetimeoffsetBuffers[idxCol][idxRowSql];
                        int64_t days =
                            days_from_civil(sql_value.year, sql_value.month, sql_value.day);
                        arrowColumnProducer->tsMicroVal[idxRowArrow] =
                            days * 86400 * 1000000 +
                            (static_cast<int64_t>(sql_value.hour) -
                             static_cast<int64_t>(sql_value.timezone_hour)) *
                                3600 * 1000000 +
                            (static_cast<int64_t>(sql_value.minute) -
                             static_cast<int64_t>(sql_value.timezone_minute)) *
                                60 * 1000000 +
                            static_cast<int64_t>(sql_value.second) * 1000000 +
                            static_cast<int64_t>(sql_value.fraction) / 1000;
                        break;
                    }
                    case SQL_TYPE_DATE:
                        arrowColumnProducer->dateVal[idxRowArrow] =
                            days_from_civil(buffers.dateBuffers[idxCol][idxRowSql].year,
                                            buffers.dateBuffers[idxCol][idxRowSql].month,
                                            buffers.dateBuffers[idxCol][idxRowSql].day);
                        break;
                    case SQL_SS_TIME2: {
                        const SQL_SS_TIME2_STRUCT& timeValue =
                            buffers.timeBuffers[idxCol][idxRowSql];
                        arrowColumnProducer->timeNanoVal[idxRowArrow] =
                            static_cast<int64_t>(timeValue.hour) * 3600 * 1000000000 +
                            static_cast<int64_t>(timeValue.minute) * 60 * 1000000000 +
                            static_cast<int64_t>(timeValue.second) * 1000000000 +
                            static_cast<int64_t>(timeValue.fraction);
                        break;
                    }
                    case SQL_BIT: {
                        // SQL_BIT is stored as a single bit in Arrow's bitmap format
                        // Get the boolean value from the buffer
                        bool bitValue = buffers.charBuffers[idxCol][idxRowSql] != 0;

                        // Set the bit in the Arrow bitmap
                        size_t byteIndex = idxRowArrow / 8;
                        size_t bitIndex = idxRowArrow % 8;

                        if (bitValue) {
                            // Set bit to 1
                            arrowColumnProducer->bitVal[byteIndex] |= (1 << bitIndex);
                        } else {
                            // Clear bit to 0
                            arrowColumnProducer->bitVal[byteIndex] &= ~(1 << bitIndex);
                        }
                        break;
                    }
                    default: {
                        std::ostringstream errorString;
                        errorString << "Unsupported data type for column ID - " << (idxCol + 1)
                                    << ", Type - " << dataType;
                        LOG("FetchArrowBatch: %s", errorString.str().c_str());
                        ThrowStdException(errorString.str());
                        break;
                    }
                }
            }
            idxRowArrow++;
            pending->next++;
        }
    }

arrow_batch_complete:
    fetchStateGuard.close();
    if (arrowBatchSize > 0 && pending->next == pending->count) {
        StatementHandle->setPendingArrowRows(nullptr);
    }

    // Transfer ownership of buffers to batch ArrowSchema
    // First, allocate memory for the necessary structures
    auto arrowSchemaBatch = std::make_unique<ArrowSchema>();

    auto arrowSchemaBatchChildren = std::make_unique<ArrowSchema*[]>(numCols);
    using SchemaOwner = std::unique_ptr<ArrowSchema, ArrowColumnDeleter<ArrowSchema>>;
    auto arrowSchemaBatchChildPointers = std::make_unique<SchemaOwner[]>(numCols);
    for (SQLSMALLINT i = 0; i < numCols; i++) {
        arrowSchemaBatchChildPointers[i] = SchemaOwner(new ArrowSchema{});
    }

    // Second, transfer ownership to arrowSchemaBatch
    // No unhandled exceptions until the pycapsule owns the arrowSchemaBatch to avoid memory leaks

    for (SQLSMALLINT i = 0; i < numCols; i++) {
        *arrowSchemaBatchChildPointers[i] = {
            arrowSchemaPrivateData[i]->format.get(),
            arrowSchemaPrivateData[i]->name.get(),
            arrowSchemaPrivateData[i]->metadata.empty()
                ? nullptr : arrowSchemaPrivateData[i]->metadata.data(),
            static_cast<int64_t>(columnNullable[i] ? ARROW_FLAG_NULLABLE : 0),
            0,
            nullptr,
            nullptr,
            [](ArrowSchema* schema) {
                assert(schema != nullptr);
                assert(schema->release != nullptr);
                assert(schema->private_data != nullptr);
                for (int64_t child = 0; child < schema->n_children; ++child) {
                    if (schema->children[child]->release)
                        schema->children[child]->release(schema->children[child]);
                }
                delete schema->private_data;  // Frees format and name
                schema->release = nullptr;
            },
            arrowSchemaPrivateData[i].release(),
        };
        if (vectorDimensions[i] != 0) {
            auto* parent = arrowSchemaBatchChildPointers[i].get();
            auto* owner = parent->private_data;
            owner->child = std::make_unique<ArrowSchema>();
            *owner->child = {
                "f", "item", nullptr,
                0, 0, nullptr, nullptr,
                [](ArrowSchema* schema) { schema->release = nullptr; },
                nullptr,
            };
            owner->children[0] = owner->child.get();
            parent->n_children = 1;
            parent->children = owner->children.data();
        }
    }

    for (SQLSMALLINT i = 0; i < numCols; i++) {
        arrowSchemaBatchChildren[i] = arrowSchemaBatchChildPointers[i].release();
    }

    *arrowSchemaBatch = {
        "+s",
        "",
        nullptr,
        0,
        numCols,
        arrowSchemaBatchChildren.release(),
        nullptr,
        [](ArrowSchema* schema) {
            // format and name are string literals, no need to free
            assert(schema != nullptr);
            assert(schema->release != nullptr);
            assert(schema->private_data == nullptr);
            assert(schema->children != nullptr);
            assert(schema->n_children > 0);
            for (int64_t i = 0; i < schema->n_children; ++i) {
                if (schema->children[i]) {
                    if (schema->children[i]->release) {
                        schema->children[i]->release(schema->children[i]);
                    }
                    delete schema->children[i];
                }
            }
            delete[] schema->children;
            schema->release = nullptr;
        },
        nullptr,
    };

    // Finally, transfer ownership of arrowSchemaBatch and its pointer to pycapsule
    py::capsule arrowSchemaBatchCapsule;
    try {
        arrowSchemaBatchCapsule =
            py::capsule(arrowSchemaBatch.get(), "arrow_schema", [](void* ptr) {
                auto arrowSchema = static_cast<ArrowSchema*>(ptr);
                if (arrowSchema->release) {
                    arrowSchema->release(arrowSchema);
                }
                delete arrowSchema;
            });
    } catch (...) {
        arrowSchemaBatch->release(arrowSchemaBatch.get());
        throw;
    }
    arrowSchemaBatch.release();
    capsules.append(arrowSchemaBatchCapsule);

    // Transfer ownership of buffers to batch ArrowArray
    // First, allocate memory for the necessary structures
    auto arrowArrayBatch = std::make_unique<ArrowArray>();

    auto arrowArrayBatchBuffers = std::make_unique<const void*[]>(1);
    arrowArrayBatchBuffers[0] = nullptr;

    auto arrowArrayBatchChildren = std::make_unique<ArrowArray*[]>(numCols);
    using ArrayOwner = std::unique_ptr<ArrowArray, ArrowColumnDeleter<ArrowArray>>;
    auto arrowArrayBatchChildPointers = std::make_unique<ArrayOwner[]>(numCols);
    for (SQLSMALLINT i = 0; i < numCols; i++) {
        arrowArrayBatchChildPointers[i] = ArrayOwner(new ArrowArray{});
    }

    // Second, transfer ownership to arrowArrayBatch
    // No unhandled exceptions until the pycapsule owns the arrowArrayBatch to avoid memory leaks

    for (SQLUSMALLINT col = 0; col < numCols; col++) {
        arrowArrayPrivateData[col]->buffers[0] = arrowArrayPrivateData[col]->valid.get();
        arrowArrayPrivateData[col]->buffers[1] = arrowArrayPrivateData[col]->ptrValueBuffer;
        arrowArrayPrivateData[col]->buffers[2] = arrowArrayPrivateData[col]->varData.data();

        *arrowArrayBatchChildPointers[col] = {
            static_cast<int64_t>(idxRowArrow),
            nullCounts[col],
            0,
            columnVarLen[col] ? 3 : 2,
            0,
            (const void**)arrowArrayPrivateData[col]->buffers.data(),
            nullptr,
            nullptr,
            [](ArrowArray* array) {
                assert(array != nullptr);
                assert(array->private_data != nullptr);
                assert(array->release != nullptr);
                for (int64_t child = 0; child < array->n_children; ++child) {
                    if (array->children[child]->release)
                        array->children[child]->release(array->children[child]);
                }
                delete array->private_data;  // Frees all buffer entries
                assert(array->buffers != nullptr);
                array->release = nullptr;
            },
            arrowArrayPrivateData[col].release(),
        };
        if (vectorDimensions[col] != 0) {
            auto* parent = arrowArrayBatchChildPointers[col].get();
            auto* owner = parent->private_data;
            auto childOwner = std::make_unique<ArrowArrayPrivateData>();
            childOwner->float32Val = std::move(owner->float32Val);
            childOwner->buffers[0] = nullptr;
            childOwner->buffers[1] = childOwner->float32Val.get();
            owner->child = std::make_unique<ArrowArray>();
            *owner->child = {
                static_cast<int64_t>(idxRowArrow) *
                    static_cast<int64_t>(vectorDimensions[col]),
                0, 0, 2, 0, (const void**)childOwner->buffers.data(),
                nullptr, nullptr, parent->release, childOwner.get(),
            };
            childOwner.release();
            owner->children[0] = owner->child.get();
            parent->n_buffers = 1;
            parent->n_children = 1;
            parent->children = owner->children.data();
        }
    }

    for (SQLSMALLINT i = 0; i < numCols; i++) {
        arrowArrayBatchChildren[i] = arrowArrayBatchChildPointers[i].release();
    }

    *arrowArrayBatch = {
        static_cast<int64_t>(idxRowArrow),
        0,
        0,
        1,
        numCols,
        arrowArrayBatchBuffers.release(),
        arrowArrayBatchChildren.release(),
        nullptr,
        [](ArrowArray* array) {
            assert(array != nullptr);
            assert(array->private_data == nullptr);
            assert(array->release != nullptr);
            assert(array->children != nullptr);
            assert(array->n_children > 0);
            for (int64_t i = 0; i < array->n_children; ++i) {
                if (array->children[i]) {
                    if (array->children[i]->release) {
                        array->children[i]->release(array->children[i]);
                    }
                    delete array->children[i];
                }
            }
            delete[] array->children;
            assert(array->buffers != nullptr);
            assert(array->n_buffers == 1);
            assert(array->buffers[0] == nullptr);
            delete[] array->buffers;
            array->release = nullptr;
        },
        nullptr,
    };

    // Finally, transfer ownership of arrowArrayBatch and its pointer to pycapsule
    py::capsule arrowArrayBatchCapsule;
    try {
        arrowArrayBatchCapsule = py::capsule(arrowArrayBatch.get(), "arrow_array", [](void* ptr) {
            auto arrowArray = static_cast<ArrowArray*>(ptr);
            if (arrowArray->release) {
                arrowArray->release(arrowArray);
            }
            delete arrowArray;
        });
    } catch (...) {
        arrowArrayBatch->release(arrowArrayBatch.get());
        throw;
    }
    arrowArrayBatch.release();
    capsules.append(arrowArrayBatchCapsule);

    return ret;
}

// FetchAll_wrap - Fetches all rows of data from the result set.
//
// @param StatementHandle: Handle to the statement from which data is to be
// fetched.
// @param rows: A Python list that will be populated with the fetched rows of
// data.
//
// @return SQLRETURN: SQL_SUCCESS if data is fetched successfully,
//                    SQL_NO_DATA if there are no more rows to fetch,
//                    throws a runtime error if there is an error fetching data.
//
// This function assumes that the statement handle (hStmt) is already allocated
// and a query has been executed. It fetches all rows from the result set and
// populates the provided Python list with the row data. If there are no more
// rows to fetch, it returns SQL_NO_DATA. If an error occurs during fetching, it
// throws a runtime error.
SQLRETURN FetchAll_wrap(SqlHandlePtr StatementHandle, py::list& rows,
                        const std::string& charEncoding = "utf-16le",
                        const std::string& wcharEncoding = "utf-16le", int charCtype = SQL_C_WCHAR,
                        py::handle messages = {}, py::handle converters = {}) {
    PERF_TIMER("FetchAll_wrap");
    // Issue #531: upgrade SQL_C_CHAR + utf-8 to SQL_C_WCHAR on Windows so the
    // driver does lossless UTF-16 conversion instead of returning ACP bytes.
    charCtype = EffectiveCharCtypeForFetch(charCtype, charEncoding);
    PendingRowsForNextFetch(StatementHandle);
    SQLRETURN pendingRet = DrainPendingArrowRows(
        StatementHandle, rows, std::numeric_limits<SQLULEN>::max(), charEncoding, messages,
        converters);
    if (!SQL_SUCCEEDED(pendingRet)) {
        return pendingRet;
    }
    SQLRETURN ret = SQL_ERROR;
    ResultMetadataFailureGuard metadataFailure(StatementHandle->resultMetadata, ret);
    SQLHSTMT hStmt = StatementHandle->get();
    // Retrieve column count
    SQLSMALLINT numCols = SQLNumResultCols_wrap(StatementHandle, messages);

    // Retrieve column metadata
    const auto metadataSnapshot = StatementHandle->resultMetadata.snapshot();
    py::list columnNames;
    ret = SQLDescribeCol_wrap(StatementHandle, columnNames, messages);
    if (!SQL_SUCCEEDED(ret)) {
        LOG("FetchAll_wrap: Failed to get column descriptions - SQLRETURN=%d", ret);
        return ret;
    }

    std::vector<SQLUSMALLINT> lobColumns;
    for (SQLSMALLINT i = 0; i < numCols; i++) {
        auto colMeta = columnNames[i].cast<py::dict>();
        SQLSMALLINT dataType = colMeta["DataType"].cast<SQLSMALLINT>();
        SQLULEN columnSize = colMeta["ColumnSize"].cast<SQLULEN>();

        // Detect LOB columns that need SQLGetData streaming
        // sql_variant always uses SQLGetData for native type preservation
        if (IsLobOrVariantColumn(dataType, columnSize)) {
            lobColumns.push_back(i + 1);  // 1-based
        }
    }

    // If we have LOBs → fall back to row-by-row fetch + SQLGetData_wrap
    if (!lobColumns.empty()) {
        LOG("FetchAll_wrap: LOB columns detected (%zu columns), using per-row "
            "SQLGetData path",
            lobColumns.size());
        if (numCols < 0 || columnNames.size() != static_cast<size_t>(numCols)) {
            LOG("FetchAll_wrap: Column metadata count does not match result column count");
            ThrowStdException("Column metadata count does not match result column count");
        }
        // Keep the public-list setup for fetchall, but reuse its already-validated
        // names/declared fields instead of describing stable columns on every row.
        auto metadata = std::make_shared<ResultMetadata>();
        metadata->namesValidated = true;
        metadata->completeResult = true;
        metadata->columns.reserve(numCols);
        for (SQLSMALLINT i = 0; i < numCols; ++i) {
            const auto column = columnNames[i].cast<py::dict>();
            SQLSMALLINT type = column["DataType"].cast<SQLSMALLINT>();
            metadata->columns.push_back({
                column["ColumnName"].cast<std::u16string>(), type,
                type == SQL_SS_VARIANT ? 0 : column["ColumnSize"].cast<SQLULEN>()});
        }
        StatementHandle->resultMetadata.publish(metadataSnapshot.generation, std::move(metadata));
        while (true) {
            ret = CancellableCall(hStmt, [&] { return SQLFetch_ptr(hStmt); });
            CaptureFetchDiagnostics(hStmt, ret, messages);
            if (ret == SQL_NO_DATA)
                break;
            if (!SQL_SUCCEEDED(ret))
                return ret;

            py::list row;
            ret = SQLGetData_wrap(StatementHandle, numCols, row, charEncoding, wcharEncoding,
                                  charCtype, messages, converters);
            CheckFetchError(StatementHandle, ret);
            rows.append(row);
        }
        return SQL_SUCCESS;
    }

    // Budget bound data and indicators, not retained Python output or allocator overhead.
    // A valid row wider than the budget must still fit without truncation.
    constexpr size_t bufferBudgetBytes = size_t{8} * 1024 * 1024;
    constexpr int initialBatchRows = 100;
    constexpr int maximumBatchRows = 1000;
    bool allPageText = numCols > 0;
    const size_t rowBytes = BoundRowBufferBytes(columnNames, numCols, charCtype, &allPageText);
    const size_t rowsWithinBudget = rowBytes == 0 ? 1 : bufferBudgetBytes / rowBytes;
    const int maxFetchSize =
        static_cast<int>(std::clamp<size_t>(rowsWithinBudget, 1, maximumBatchRows));
    int fetchSize = std::min(initialBatchRows, maxFetchSize);
    // Keep the first fetch small. For sparse text only, reserve at most one extra
    // initial batch so growth can reuse the pages and column pointers already in use.
    const int bindSize =
        allPageText && maxFetchSize <= 2 * initialBatchRows ? maxFetchSize : fetchSize;
    LOG("FetchAll_wrap: Binding %d rows, %zu bytes per row", bindSize, rowBytes);

    size_t reservedBytes = 0;
    ReserveNativeFetchBytes(
        reservedBytes,
        CheckedMultiplySize(static_cast<size_t>(numCols), static_cast<size_t>(bindSize),
                            "Native fetch indicator buffer is too large"),
        sizeof(SQLLEN));
    FetchStateGuard fetchStateGuard(StatementHandle, messages, numCols, bindSize);
    auto& buffers = fetchStateGuard.storage->columns;
    auto& numRowsFetched = fetchStateGuard.storage->rowsFetched;

    // Bind columns
    ret = SQLBindColums(hStmt, buffers, columnNames, numCols, bindSize, reservedBytes, charCtype,
                        messages, true);
    if (!SQL_SUCCEEDED(ret)) {
        LOG("FetchAll_wrap: Error when binding columns - SQLRETURN=%d", ret);
        return ret;
    }

    fetchStateGuard.configure(fetchSize);

    while (ret != SQL_NO_DATA) {
        ret = FetchBatchData(hStmt, buffers, columnNames, rows, numCols, numRowsFetched, fetchSize,
                             lobColumns, charEncoding, charCtype, messages, converters);
        CheckFetchError(StatementHandle, ret);
        if (!SQL_SUCCEEDED(ret) && ret != SQL_NO_DATA) {
            LOG("FetchAll_wrap: Error when fetching data - SQLRETURN=%d", ret);
            return ret;
        }
        if (SQL_SUCCEEDED(ret) && numRowsFetched == static_cast<SQLULEN>(fetchSize) &&
            fetchSize < maxFetchSize) {
            if (bindSize == maxFetchSize) {
                fetchSize = maxFetchSize;
                fetchStateGuard.setRowArraySize(fetchSize);
                continue;
            }
            // Unbind before releasing any storage still referenced by the driver.
            fetchStateGuard.observe(SQLFreeStmt_ptr(hStmt, SQL_UNBIND));
            buffers = ColumnBuffers(numCols, maxFetchSize);
            fetchSize = maxFetchSize;
            reservedBytes = 0;
            ReserveNativeFetchBytes(
                reservedBytes,
                CheckedMultiplySize(static_cast<size_t>(numCols), static_cast<size_t>(fetchSize),
                                    "Native fetch indicator buffer is too large"),
                sizeof(SQLLEN));
            LOG("FetchAll_wrap: Binding %d rows, %zu bytes per row", fetchSize, rowBytes);
            ret = SQLBindColums(hStmt, buffers, columnNames, numCols, fetchSize, reservedBytes,
                                charCtype, messages, true);
            fetchStateGuard.observe(ret);
            fetchStateGuard.setRowArraySize(fetchSize);
        }
    }

    fetchStateGuard.close();
    return ret;
}

// FetchOne_wrap - Fetches a single row of data from the result set.
//
// @param StatementHandle: Handle to the statement from which data is to be
// fetched.
// @param row: A Python list that will be populated with the fetched row data.
//
// @return SQLRETURN: SQL_SUCCESS or SQL_SUCCESS_WITH_INFO if data is fetched
// successfully,
//                    SQL_NO_DATA if there are no more rows to fetch,
//                    throws a runtime error if there is an error fetching data.
//
// This function assumes that the statement handle (hStmt) is already allocated
// and a query has been executed. It fetches the next row of data from the
// result set and populates the provided Python list with the row data. If there
// are no more rows to fetch, it returns SQL_NO_DATA. If an error occurs during
// fetching, it throws a runtime error.
SQLRETURN FetchOne_wrap(SqlHandlePtr StatementHandle, py::list& row,
                        const std::string& charEncoding = "utf-16le",
                        const std::string& wcharEncoding = "utf-16le", int charCtype = SQL_C_WCHAR,
                        py::handle messages = {}, py::handle converters = {}) {
    PERF_TIMER("FetchOne_wrap");
    // Issue #531: upgrade SQL_C_CHAR + utf-8 to SQL_C_WCHAR on Windows so the
    // driver does lossless UTF-16 conversion instead of returning ACP bytes.
    charCtype = EffectiveCharCtypeForFetch(charCtype, charEncoding);
    if (auto pending = PendingRowsForNextFetch(StatementHandle)) {
        py::list rows;
        const SQLRETURN ret = DrainPendingArrowRows(StatementHandle, rows, 1,
                                                      charEncoding, messages, converters);
        if (SQL_SUCCEEDED(ret)) {
            for (auto value : rows[0].cast<py::list>()) {
                row.append(value);
            }
        }
        return ret;
    }
    SQLRETURN ret = FetchSingleRow(StatementHandle, row, charEncoding, wcharEncoding, charCtype,
                                   messages, converters);
    if (!SQL_SUCCEEDED(ret) && ret != SQL_NO_DATA) {
        LOG("FetchOne_wrap: Error when fetching data - SQLRETURN=%d", ret);
    }
    return ret;
}

[[noreturn]] static void ThrowJsonOutputError(const std::string& message) {
    auto exceptionType = py::module_::import("mssql_python.exceptions").attr("DataError");
    auto exception = exceptionType(message, "", py::arg("sqlstate") = "22001");
    PyErr_SetObject(exceptionType.ptr(), exception.ptr());
    throw py::error_already_set();
}

py::tuple CallProcedure_wrap(SqlHandlePtr statement, const std::u16string& query,
                             py::list parameters, const py::dict& encodingSettings,
                             py::list messages, const std::string& charEncoding,
                             const std::string& wcharEncoding, int charCtype) {
    statement->checkArrayBindingIdle();
    SQLHSTMT hStmt = statement->get();
    statement->resultMetadata.clear();
    py::list values = parameters.attr("copy")().cast<py::list>();
    auto vectorModule = py::module_::import("mssql_python.vector");
    auto outputClass = vectorModule.attr("OutputParameter");
    auto inoutClass = vectorModule.attr("InputOutputParameter");
    std::vector<SQLSMALLINT> directions(parameters.size(), SQL_PARAM_INPUT);
    std::vector<bool> nullInputs(parameters.size(), false);
    std::vector<std::shared_ptr<JsonOutputBinding>> jsonOutputs(parameters.size());
    size_t jsonOutputBytes = 0;
    for (size_t i = 0; i < parameters.size(); ++i) {
        auto item = parameters[i];
        if (py::isinstance(item, outputClass)) {
            directions[i] = py::isinstance(item, inoutClass)
                ? SQL_PARAM_INPUT_OUTPUT : SQL_PARAM_OUTPUT;
            if (item.attr("sql_type").cast<int>() == SQL_SS_JSON) {
                // Revalidate mutable wrappers before allocating or executing.
                outputClass.attr("_check_json_size")(item.attr("size"), item.attr("scale"));
                const size_t capacity = item.attr("size").cast<size_t>();
                ReserveNativeParameterBytes(jsonOutputBytes, capacity + 1, sizeof(SQLWCHAR));
                auto binding = std::make_shared<JsonOutputBinding>();
                binding->text.resize(capacity + 1);
                if (directions[i] == SQL_PARAM_INPUT_OUTPUT) {
                    py::object input = item.attr("_json_input_text")();
                    if (!input.is_none()) {
                        auto text = input.cast<std::u16string>();
                        if (text.size() > capacity)
                            throw py::value_error("JSON INPUT_OUTPUT initial value exceeds its output size");
                        std::copy(text.begin(), text.end(), binding->text.begin());
                        binding->indicator = CheckedFetchBufferLength(text.size(), sizeof(SQLWCHAR));
                    }
                }
                jsonOutputs[i] = std::move(binding);
                values[i] = py::none();
                continue;
            }
            py::object input = item.attr("value");
            if (directions[i] == SQL_PARAM_INPUT_OUTPUT && !input.is_none()) {
                if (!py::isinstance(input, vectorModule.attr("Vector")))
                    throw py::type_error("INPUT_OUTPUT parameters require a Vector");
                values[i] = input;
            } else {
                // A NULL INPUT_OUTPUT value (e.g. a previous NULL result) is bound
                // as a typed NULL from the wrapper's retained dimensions and subtype.
                nullInputs[i] = directions[i] == SQL_PARAM_INPUT_OUTPUT;
                size_t dimensions = item.attr("dimensions").cast<size_t>();
                auto baseType = item.attr("base_type").cast<std::string>();
                ValidateVectorShape(dimensions, baseType == "float16" ? 1 : 0);
                py::tuple zeros(dimensions);
                for (size_t j = 0; j < dimensions; ++j) zeros[j] = py::float_(0.0);
                values[i] = vectorModule.attr("Vector")(zeros, baseType);
            }
        }
    }
    auto infos = DetectParamTypes(values.ptr(), Py_None);
    for (size_t i = 0; i < infos.size(); ++i) {
        infos[i].inputOutputType = directions[i];
        if (jsonOutputs[i]) {
            infos[i].paramCType = SQL_C_WCHAR;
            infos[i].paramSQLType = SQL_SS_JSON;
            infos[i].columnSize = 0;
            infos[i].jsonOutputBinding = jsonOutputs[i];
        }
        if (infos[i].isDAE)
            throw py::value_error("callproc input strings/binary must fit inline parameter limits");
        if (nullInputs[i]) infos[i].vectorBinding->indicator = SQL_NULL_DATA;
    }
    SQLRETURN rc = ResetParamBindings(*statement, hStmt);
    CheckFetchError(statement, rc);
    {
        py::gil_scoped_release release;
        rc = SQLPrepare_ptr(hStmt, reinterpretU16stringAsSqlWChar(query), SQL_NTS);
    }
    CheckFetchError(statement, rc);
    statement->clearDescribeCache();
    const bool hasUnknownNull = std::any_of(infos.begin(), infos.end(), [](const ParamInfo& info) {
        return info.paramCType == SQL_C_DEFAULT && info.paramSQLType == SQL_UNKNOWN_TYPE;
    });
    if (hasUnknownNull) {
        rc = PreResolveUnknownNullTypes(*statement, hStmt, infos, &values);
        CheckFetchError(statement, rc);
        // SQLDescribeParam can leave its metadata as the no-result RPC's IRD.
        // Reprepare after resolving types so only procedure results are exposed.
        {
            py::gil_scoped_release release;
            rc = SQLPrepare_ptr(hStmt, reinterpretU16stringAsSqlWChar(query), SQL_NTS);
        }
        CheckFetchError(statement, rc);
    }
    auto& buffers = statement->boundParamBuffers;
    // ODBC may retain input and output pointers until all results are consumed.
    struct ParameterGuard {
        SqlHandle& handle;
        SQLHSTMT statement;
        bool active = true;
        ~ParameterGuard() {
            if (!active) return;
            SQLRETURN rc = ResetParamBindings(handle, statement);
            if (!SQL_SUCCEEDED(rc)) LOG_ERROR("Failed to reset procedure parameter bindings");
        }
    } reset{*statement, hStmt};
    std::string encoding = "utf-8";
    if (encodingSettings.contains("encoding") && encodingSettings.contains("ctype") &&
        encodingSettings["ctype"].cast<int>() == SQL_C_CHAR)
        encoding = encodingSettings["encoding"].cast<std::string>();
    rc = BindParameters(statement, hStmt, values, infos, buffers, encoding);
    CheckFetchError(statement, rc);
    {
        py::gil_scoped_release release;
        rc = SQLExecute_ptr(hStmt);
    }
    CheckFetchError(statement, rc);
    bool outputTruncated = CaptureFetchDiagnostics(hStmt, rc, messages).value_or(false);
    py::list results;
    while (rc != SQL_NO_DATA) {
        py::list metadata, rows;
        rc = SQLDescribeCol_wrap(statement, metadata, messages);
        CheckFetchError(statement, rc);
        SQLLEN rowCount = -1;
        rc = SQLRowCount_ptr(hStmt, &rowCount);
        CheckFetchError(statement, rc);
        if (!metadata.empty()) {
            rc = FetchAll_wrap(statement, rows, charEncoding, wcharEncoding, charCtype, messages);
            CheckFetchError(statement, rc);
            rowCount = -1;
        }
        results.append(py::make_tuple(metadata, rows, rowCount));
        statement->resultMetadata.clear();
        {
            py::gil_scoped_release release;
            rc = SQLMoreResults_ptr(hStmt);
        }
        CheckFetchError(statement, rc);
        outputTruncated = CaptureFetchDiagnostics(hStmt, rc, messages).value_or(false) ||
                          outputTruncated;
    }
    if (jsonOutputBytes && outputTruncated)
        ThrowJsonOutputError("JSON output parameter exceeds its output size; procedure was not retried");
    py::list output;
    for (size_t i = 0; i < infos.size(); ++i) {
        if (directions[i] == SQL_PARAM_INPUT) {
            output.append(parameters[i]);
        } else if (jsonOutputs[i]) {
            const auto& binding = *jsonOutputs[i];
            if (binding.indicator == SQL_NULL_DATA) {
                output.append(py::none());
            } else {
                const size_t capacityBytes = (binding.text.size() - 1) * sizeof(SQLWCHAR);
                if (binding.indicator < 0 ||
                    static_cast<size_t>(binding.indicator) > capacityBytes ||
                    binding.indicator % sizeof(SQLWCHAR) != 0) {
                    ThrowJsonOutputError("JSON output parameter " + std::to_string(i + 1) +
                                         " exceeds its output size or has an invalid length; "
                                         "procedure was not retried");
                }
                output.append(py::cast(dupeSqlWCharAsUtf16Le(
                    binding.text.data(), binding.indicator / sizeof(SQLWCHAR))));
            }
        } else {
            auto result = infos[i].vectorBinding->toPython();
            output.append(result);
        }
    }
    rc = ResetParamBindings(*statement, hStmt);
    CheckFetchError(statement, rc);
    reset.active = false;
    for (size_t i = 0; i < infos.size(); ++i) {
        // JSON policy and publication are handled atomically by Cursor.callproc.
        if (directions[i] != SQL_PARAM_INPUT && !jsonOutputs[i])
            parameters[i].attr("value") = output[i];
    }
    return py::make_tuple(output, results);
}

// Wrap SQLMoreResults
SQLRETURN SQLMoreResults_wrap(SqlHandlePtr StatementHandle) {
    PERF_TIMER("SQLMoreResults_wrap");
    StatementHandle->clearResult();
    LOG("SQLMoreResults_wrap: Check for more results");
    if (!SQLMoreResults_ptr) {
        LOG("SQLMoreResults_wrap: Function pointer not initialized. Loading "
            "the driver.");
        DriverLoader::getInstance().loadDriver();  // Load the driver
    }

    // Release the GIL during the blocking ODBC call
    return CancellableCall(StatementHandle->get(), [&] {
        return SQLMoreResults_ptr(StatementHandle->get());
    });
}

// Wrap SQLFreeHandle
SQLRETURN SQLFreeHandle_wrap(SQLSMALLINT HandleType, SqlHandlePtr Handle) {
    PERF_TIMER("SQLFreeHandle_wrap");
    LOG("SQLFreeHandle_wrap: Free SQL handle type=%d", HandleType);
    // Guard against a null/None handle being passed from Python - dereferencing
    // Handle->get() on a null shared_ptr would segfault.
    if (!Handle || HandleType != Handle->type()) {
        return SQL_INVALID_HANDLE;
    }
    if (!SQLFreeHandle_ptr) {
        LOG("SQLFreeHandle_wrap: Function pointer not initialized. Loading the "
            "driver.");
        DriverLoader::getInstance().loadDriver();  // Load the driver
    }

    SQLRETURN ret = Handle->freeHandle();
    if (!SQL_SUCCEEDED(ret)) {
        LOG("SQLFreeHandle_wrap: SQLFreeHandle failed with error code - %d", ret);
        return ret;
    }
    return ret;
}

// Wrap SQLRowCount
SQLLEN SQLRowCount_wrap(SqlHandlePtr StatementHandle, py::handle messages = {},
                        bool checked = false) {
    PERF_TIMER("SQLRowCount_wrap");
    LOG("SQLRowCount_wrap: Get number of rows affected by last execute");
    if (!StatementHandle || !StatementHandle->get()) {
        if (checked) {
            CheckFetchError(StatementHandle, SQL_INVALID_HANDLE);
        }
        return SQL_INVALID_HANDLE;
    }
    if (!SQLRowCount_ptr) {
        LOG("SQLRowCount_wrap: Function pointer not initialized. Loading the "
            "driver.");
        DriverLoader::getInstance().loadDriver();  // Load the driver
    }

    SQLLEN rowCount = -1;
    SQLRETURN ret = SQLRowCount_ptr(StatementHandle->get(), &rowCount);
    if (checked) {
        CaptureFetchDiagnostics(StatementHandle->get(), ret, messages);
        CheckFetchError(StatementHandle, ret);
        if (!SQL_SUCCEEDED(ret)) {
            ThrowStdException("SQLRowCount returned an unexpected status");
        }
    }
    if (!SQL_SUCCEEDED(ret)) {
        LOG("SQLRowCount_wrap: SQLRowCount failed with error code - %d", ret);
        return ret;
    }
    LOG("SQLRowCount_wrap: SQLRowCount returned %ld", (long)rowCount);
    return rowCount;
}

static std::once_flag pooling_init_flag;
void enable_pooling(int maxSize, int idleTimeout) {
    // configure() locks in the default max_size/idle_timeout for the process and
    // must run exactly once, but re-arming must happen on every enable so a
    // disable_pooling() -> enable_pooling() cycle resumes pooling (the
    // std::call_once body would otherwise be skipped on the second enable).
    std::call_once(pooling_init_flag,
                   [&]() { ConnectionPoolManager::getInstance().configure(maxSize, idleTimeout); });
    ConnectionPoolManager::getInstance().setAccepting(true);
}

// Thread-safe decimal separator setting
ThreadSafeDecimalSeparator g_decimalSeparator;

void DDBCSetDecimalSeparator(const std::string& separator) {
    SetDecimalSeparator(separator);
}

// Architecture-specific defines
#ifndef ARCHITECTURE
#define ARCHITECTURE "win64"  // Default to win64 if not defined during compilation
#endif

#if defined(__GNUG__) && !defined(_WIN32)
class __attribute__((visibility("hidden"))) ScopedQueryOperation {
#else
class ScopedQueryOperation {
#endif
    QueryAdmission& admission;
    QueryOperationSlot& slot;
    py::handle cursor;
    py::handle recover;
    std::shared_ptr<StatementOperation> operation;
    int exceptions = std::uncaught_exceptions();
    bool ended = false;

  public:
    ScopedQueryOperation(QueryAdmission& admission, QueryOperationSlot& slot,
                         const SqlHandlePtr& handle, py::handle cursor,
                         py::handle recover, bool cancellable = true)
        : admission(admission), slot(slot), cursor(cursor), recover(recover) {
        if (slot.idle && slot.idle.use_count() == 1 && slot.idle->matches(handle)) {
            operation = slot.idle;
            operation->restartUnreferenced(cancellable);
        } else {
            PERF_TIMER("NativeCursor::new_operation");
            operation = std::make_shared<StatementOperation>(handle, cancellable);
            slot.idle = operation;
        }
        if (!admission.reserve()) {
            operation->finish();
            RaiseStatementError("HY010", "Connection has an operation in progress");
        }
        slot.active = operation;
    }

    void finish(bool failed = false) {
        ended = true;
        bool requested;
        try {
            requested = operation.use_count() == 3 && slot.active == operation &&
                                slot.idle == operation
                            ? operation->finishUncaptured() : operation->finish();
        } catch (...) {
            try {
                recover(cursor, py::cast(operation), true, true);
            } catch (py::error_already_set& error) {
                error.discard_as_unraisable("interrupted cancellation recovery");
            }
            throw;
        }
        if (requested) {
            recover(cursor, py::cast(operation), failed, false);
        } else {
            slot.active.reset();
            admission.busy = false;
        }
    }

    ~ScopedQueryOperation() noexcept(false) {
        if (ended)
            return;
        if (std::uncaught_exceptions() > exceptions) {
            try {
                finish(true);
            } catch (py::error_already_set& error) {
                error.discard_as_unraisable("cancellation recovery");
            }
        } else {
            finish();
        }
    }
};

// Functions/data to be exposed to Python as a part of ddbc_bindings module
#include "native_fetch.hpp"

PYBIND11_MODULE(ddbc_bindings, m) {
    m.doc() = "msodbcsql driver api bindings for Python";

    auto nativeErrorType = py::reinterpret_steal<py::object>(
        PyErr_NewException("ddbc_bindings.NativeDatabaseError", PyExc_RuntimeError, nullptr));
    if (!nativeErrorType) throw py::error_already_set();
    m.add_object("NativeDatabaseError", std::move(nativeErrorType));
    py::register_local_exception_translator([](std::exception_ptr p) {
        try {
            if (p) std::rethrow_exception(p);
        } catch (const NativeDatabaseError& error) {
            // Resolve per interpreter rather than retaining a static Python handle.
            auto type = py::module_::import("ddbc_bindings").attr("NativeDatabaseError");
            auto instance = type(error.what());
            instance.attr("sqlstate") = error.diagnostic.sqlState.empty()
                ? py::object(py::none()) : py::object(py::str(error.diagnostic.sqlState));
            instance.attr("native_error") = py::cast(error.diagnostic.nativeError);
            instance.attr("ddbc_error") = py::str(error.diagnostic.ddbcErrorMsg);
            instance.attr("map_sqlstate") = py::bool_(error.mapSqlState);
            PyErr_SetObject(type.ptr(), instance.ptr());
        } catch (const StatementStateError& error) {
            try {
                RaiseStatementError("HY010", error.what());
            } catch (py::error_already_set& pythonError) {
                pythonError.restore();
            }
        }
    });

    PyTypeCache::initialize();
    m.def("_register_json_type", &PyTypeCache::register_json);
    m.def("_register_vector_type", &PyTypeCache::register_vector);
    NativeFetch::bind(m);

    // Add architecture information as module attribute
    m.attr("__architecture__") = ARCHITECTURE;

    // Expose architecture-specific constants
    m.attr("ARCHITECTURE") = ARCHITECTURE;

    m.attr("SQL_NO_TOTAL") = static_cast<int>(SQL_NO_TOTAL);
    m.def("_test_fetch_validation", &RunFetchValidationTest);
    m.def("_vector_buffer_size", &VectorBufferSize);
    m.def("DDBCCallProc", &CallProcedure_wrap);

    // Expose the C++ functions to Python
    m.def("_detect_param_types", [](py::list params, py::object sizes) {
        py::list copy = params.attr("copy")().cast<py::list>();
        return DetectParamTypes(copy.ptr(), sizes.ptr());
    }, py::arg("params"), py::arg("sizes") = py::none());
    m.def("ThrowStdException", &ThrowStdException);
    m.def("_batch_text_metadata", &BatchTextMetadata);
    m.def("GetDriverPathCpp", &GetDriverPathCpp, "Get the path to the ODBC driver");
    m.def("_get_odbc_driver_path", &GetDriverPathForProviderCpp,
          "Get the ODBC driver path for an explicit provider without selecting it");
    m.def("_set_odbc_provider", &SetSelectedProvider,
          "Select the ODBC provider ('msodbcsql18' or 'mssql-odbc') before the driver loads");

    // Define parameter info class
    py::class_<ParamInfo>(m, "ParamInfo")
        .def(py::init<>())
        .def_readwrite("inputOutputType", &ParamInfo::inputOutputType)
        .def_readwrite("paramCType", &ParamInfo::paramCType)
        .def_readwrite("paramSQLType", &ParamInfo::paramSQLType)
        .def_readwrite("columnSize", &ParamInfo::columnSize)
        .def_readwrite("arrayBufferSize", &ParamInfo::arrayBufferSize)
        .def_readwrite("decimalDigits", &ParamInfo::decimalDigits)
        .def_readwrite("strLenOrInd", &ParamInfo::strLenOrInd)
        .def_property(
            "dataPtr",
            [](const ParamInfo& info) -> py::object {
                if (!info.dataPtr) {
                    return py::none();
                }
                return info.dataPtr;
            },
            [](ParamInfo& info, py::object obj) { info.dataPtr = std::move(obj); })
        .def_readwrite("isDAE", &ParamInfo::isDAE);

    // Define numeric data class
    py::class_<NumericData>(m, "NumericData")
        .def(py::init<>())
        .def(py::init<SQLCHAR, SQLSCHAR, SQLCHAR, const std::string&>())
        .def_readwrite("precision", &NumericData::precision)
        .def_readwrite("scale", &NumericData::scale)
        .def_readwrite("sign", &NumericData::sign)
        .def_readwrite("val", &NumericData::val);

    // Define error info class
    py::class_<ErrorInfo>(m, "ErrorInfo")
        .def_readwrite("sqlState", &ErrorInfo::sqlState)
        .def_readwrite("ddbcErrorMsg", &ErrorInfo::ddbcErrorMsg)
        .def_readwrite("nativeError", &ErrorInfo::nativeError);

    py::class_<SqlHandle, SqlHandlePtr>(m, "SqlHandle")
        .def("free", &SqlHandle::free, "Free the handle")
        .def("_free_checked", &SqlHandle::freeChecked,
             "Internal: free an idle handle, raising on failure; caller must serialize use")
        .def("_close_cursor", &SqlHandle::close_cursor,
             "Internal: close the cursor without freeing the prepared statement")
        .def("_cancel", &SqlHandle::cancel,
             "Internal: cancel an in-progress statement (SQLCancel). "
             "Safe to call from another thread; idle cancellation may close the cursor.");

    py::class_<StatementOperation, std::shared_ptr<StatementOperation>>(m, "_StatementOperation")
        .def(py::init<SqlHandlePtr>())
        .def("bind", &StatementOperation::bind)
        .def("cancel", &StatementOperation::cancel)
        .def("finish", &StatementOperation::finish)
        .def_property_readonly("failed", &StatementOperation::failed)
        .def_property_readonly("native", [](const std::shared_ptr<StatementOperation>& self) {
            return self;
        });

    py::class_<QueryAdmission>(m, "_QueryAdmission")
        .def(py::init<>())
        .def("reserve", [](QueryAdmission& self) { return self.reserve(); })
        .def("reserve_for", [](QueryAdmission& self, py::handle owner) {
            return self.reserve(owner.ptr());
        })
        .def("release_for", [](QueryAdmission& self, py::handle owner) {
            self.releaseFor(owner.ptr());
        })
        .def_readwrite("busy", &QueryAdmission::busy);
    py::class_<QueryOperationSlot>(m, "_QueryOperationSlot")
        .def(py::init<>())
        .def_readwrite("active", &QueryOperationSlot::active);

    py::class_<ArrowReaderState, std::shared_ptr<ArrowReaderState>>(m, "_ArrowReaderState")
        .def(py::init<SqlHandlePtr>())
        .def_property_readonly("closed", &ArrowReaderState::closed)
        .def("request_close", &ArrowReaderState::requestClose);

#ifdef MSSQL_ARROW_TEST_INTERPOSITION
    m.def("_test_binding_retention_allocation_failure", [](bool enabled) {
        failBindingRetentionAllocation = enabled;
        const size_t failures = bindingRetentionAllocationFailures;
        bindingRetentionAllocationFailures = 0;
        return failures;
    });
    m.def("_test_sql_handle", [](SQLSMALLINT type, std::uintptr_t handle,
                                 const SqlHandlePtr& parent) {
        return std::make_shared<SqlHandle>(type, reinterpret_cast<SQLHANDLE>(handle),
                                           nullptr, parent);
    });
    m.def("_test_checked_fetch_buffer_bytes", &CheckedFetchBufferBytes);
    m.def("_test_retained_binding_storage", [](const SqlHandlePtr& handle) {
        auto storage = handle->bindingStorageForTest();
        return py::cpp_function([storage] { return !storage.expired(); });
    });
    m.def("_test_bound_binding_storage", [](const SqlHandlePtr& handle) {
        py::list probes;
        for (const auto& buffer : handle->boundParamBuffers) {
            std::weak_ptr<void> storage = buffer;
            probes.append(py::cpp_function([storage] { return !storage.expired(); }));
        }
        return probes;
    });
    py::dict arrowTestPointers;
    arrowTestPointers["SQLFetch_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLFetch_ptr);
    arrowTestPointers["SQLCancel_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLCancel_ptr);
    arrowTestPointers["SQLGetDiagRec_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLGetDiagRec_ptr);
    arrowTestPointers["SQLGetDiagField_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLGetDiagField_ptr);
    arrowTestPointers["SQLPrepare_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLPrepare_ptr);
    arrowTestPointers["SQLDescribeParam_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLDescribeParam_ptr);
    arrowTestPointers["SQLBindParameter_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLBindParameter_ptr);
    arrowTestPointers["SQLExecute_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLExecute_ptr);
    arrowTestPointers["SQLMoreResults_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLMoreResults_ptr);
    arrowTestPointers["SQLParamData_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLParamData_ptr);
    arrowTestPointers["SQLPutData_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLPutData_ptr);
    arrowTestPointers["SQLGetData_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLGetData_ptr);
    arrowTestPointers["SQLFetchScroll_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLFetchScroll_ptr);
    arrowTestPointers["SQLBindCol_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLBindCol_ptr);
    arrowTestPointers["SQLDescribeCol_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLDescribeCol_ptr);
    arrowTestPointers["SQLColAttribute_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLColAttribute_ptr);
    arrowTestPointers["SQLSetStmtAttr_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLSetStmtAttr_ptr);
    arrowTestPointers["SQLSetConnectAttr_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLSetConnectAttr_ptr);
    arrowTestPointers["SQLDriverConnect_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLDriverConnect_ptr);
    arrowTestPointers["SQLFreeStmt_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLFreeStmt_ptr);
    arrowTestPointers["SQLFreeHandle_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLFreeHandle_ptr);
    arrowTestPointers["SQLDisconnect_ptr"] = reinterpret_cast<std::uintptr_t>(&SQLDisconnect_ptr);
    m.attr("_arrow_test_pointer_addresses") = std::move(arrowTestPointers);
#endif

    py::class_<ConnectionHandle>(m, "Connection")
        .def(py::init<const std::u16string&, bool, const py::dict&, const std::u16string&,
                      const py::object&>(),
             py::arg("conn_str"), py::arg("use_pool"), py::arg("attrs_before") = py::dict(),
             py::arg("pool_key") = std::u16string(), py::arg("token_factory") = py::none())
        .def("close", &ConnectionHandle::close,
             py::arg("rollback_before_disconnect") = false, "Close the connection")
        .def("discard", &ConnectionHandle::discard,
             "Internal: retire an idle connection without returning it to the pool")
        .def("commit", &ConnectionHandle::commit, "Commit the current transaction")
        .def("rollback", &ConnectionHandle::rollback, "Rollback the current transaction")
        .def("set_autocommit", &ConnectionHandle::setAutocommit)
        .def("get_autocommit", &ConnectionHandle::getAutocommit)
        .def("_get_connection_timeout", &ConnectionHandle::getConnectionTimeout,
             "Internal: read the native SQL_ATTR_CONNECTION_TIMEOUT value")
        .def("set_attr", &ConnectionHandle::setAttr, py::arg("attribute"), py::arg("value"),
             "Set connection attribute")
        .def("alloc_statement_handle", &ConnectionHandle::allocStatementHandle)
        .def("get_info", &ConnectionHandle::getInfo, py::arg("info_type"))
        ;
    m.def("enable_pooling", &enable_pooling, "Enable global connection pooling");
    m.def("close_pooling", []() { ConnectionPoolManager::getInstance().closePools(); });
    m.def("disable_pooling", []() {
        // Disarm new-pool creation *before* closing so a connect racing this
        // disable cannot resurrect a pool after the map is cleared: any
        // acquireConnection serialized after setAccepting(false) declines and
        // falls back to a non-pooled connection. closePools() then reaps every
        // pool created before the disarm.
        auto& manager = ConnectionPoolManager::getInstance();
        manager.setAccepting(false);
        manager.closePools();
    }, "Disable global connection pooling and close all pools");
    m.def("DDBCSQLExecDirect", &SQLExecDirect_wrap, "Execute a SQL query directly");
    m.def("DDBCSQLExecute", &SQLExecute_wrap,
          "DetectParamTypes + BindParameters + SQLExecute all in C++", py::arg("statementHandle"),
          py::arg("query"), py::arg("params"),
          py::arg("inputSizes"), py::arg("isStmtPrepared"), py::arg("usePrepare"),
          py::arg("encodingSettings"));
    m.def("SQLExecuteMany", &SQLExecuteMany_wrap, "Execute statement with multiple parameter sets",
          py::arg("statementHandle"), py::arg("query"), py::arg("columnwise_params"),
          py::arg("paramInfos"), py::arg("paramSetSize"), py::arg("encodingSettings"));
    m.def("DDBCSQLRowCount", &SQLRowCount_wrap,
          "Get the number of rows affected by the last statement",
          py::arg("handle"), py::arg("messages") = py::none(),
          py::kw_only(), py::arg("checked") = false);
    m.def("DDBCSQLFetch", &SQLFetch_wrap, "Fetch the next row from the result set");
    m.def("DDBCSQLNumResultCols", &SQLNumResultCols_wrap,
          "Get the number of columns in the result set", py::arg("statementHandle"),
          py::arg("messages") = py::none());
    m.def("DDBCSQLDescribeCol", &SQLDescribeCol_wrap,
          "Get information about a column in the result set", py::arg("StatementHandle"),
          py::arg("ColumnMetadata"), py::arg("messages") = py::none());
    m.def("DDBCSQLGetData", &SQLGetData_wrap, "Retrieve data from the result set",
          py::arg("StatementHandle"), py::arg("colCount"), py::arg("row"), py::arg("charEncoding"),
          py::arg("wcharEncoding"), py::arg("charCtype"), py::arg("messages") = py::none(),
          py::arg("converters") = py::none());
    m.def("DDBCSQLMoreResults", &SQLMoreResults_wrap, "Check for more results in the result set");
    m.def("DDBCSQLFetchOne", &FetchOne_wrap, "Fetch one row from the result set",
          py::arg("StatementHandle"), py::arg("row"), py::arg("charEncoding") = "utf-16le",
          py::arg("wcharEncoding") = "utf-16le", py::arg("charCtype") = SQL_C_WCHAR,
          py::arg("messages") = py::none(), py::arg("converters") = py::none());
    m.def("DDBCSQLFetchMany", &FetchMany_wrap, py::arg("StatementHandle"), py::arg("rows"),
          py::arg("fetchSize"), py::arg("charEncoding") = "utf-16le",
          py::arg("wcharEncoding") = "utf-16le", py::arg("charCtype") = SQL_C_WCHAR,
          py::arg("messages") = py::none(), py::arg("converters") = py::none(),
          "Fetch many rows from the result set");
    m.def("DDBCSQLFetchAll", &FetchAll_wrap, "Fetch all rows from the result set",
          py::arg("StatementHandle"), py::arg("rows"), py::arg("charEncoding") = "utf-16le",
          py::arg("wcharEncoding") = "utf-16le", py::arg("charCtype") = SQL_C_WCHAR,
          py::arg("messages") = py::none(), py::arg("converters") = py::none());
    m.def("DDBCSQLFetchArrowBatch", &FetchArrowBatch_wrap,
          "Fetch an arrow batch of given length from the result set", py::arg("StatementHandle"),
          py::arg("capsules"), py::arg("arrowBatchSize"), py::arg("charCtype"),
          py::arg("messages") = py::none(), py::arg("readerState") = nullptr);
    m.def("_test_lob_buffer_growth", &TestLobBufferGrowth, py::arg("chunk_count"),
          py::arg("chunk_size"));
    m.def("_test_bound_decimal_rows", &TestBoundDecimalRows, py::arg("data_type"),
          py::arg("indicator"));
    m.def("DDBCSQLFreeHandle", &SQLFreeHandle_wrap, "Free a handle");
    m.def("DDBCSQLResetStmt", &SQLResetStmt_wrap,
          "Close cursor without freeing HSTMT or its parameter bindings");
    m.def("DDBCSQLCheckError", &SQLCheckError_Wrap, "Check for driver errors");
    m.def("DDBCSQLGetAllDiagRecords", &SQLGetAllDiagRecords,
          "Get all diagnostic records for a handle", py::arg("handle"));
    m.def("DDBCSQLTables", &SQLTables_wrap, "Get table information using ODBC SQLTables",
          py::arg("StatementHandle"), py::arg("catalog") = std::u16string(),
          py::arg("schema") = std::u16string(), py::arg("table") = std::u16string(),
          py::arg("tableType") = std::u16string());
    m.def("DDBCSQLFetchScroll", &SQLFetchScroll_wrap,
          "Scroll to a specific position in the result set and optionally "
          "fetch data");
    m.def("DDBCSetDecimalSeparator", &DDBCSetDecimalSeparator,
          "Set the decimal separator character");
    m.def(
        "DDBCSQLSetStmtAttr",
        [](SqlHandlePtr stmt, SQLINTEGER attr, py::object value) {
            stmt->resultMetadata.clear();
            if (attr != SQL_ATTR_QUERY_TIMEOUT) {
                // An attribute set outside the execute pipeline may change cursor or
                // parameter semantics; do not assume earlier state still holds.
                stmt->cursorAttrsApplied = false;
                stmt->boundParamSignature.clear();
            }
            SQLPOINTER ptr_value;
            if (py::isinstance<py::int_>(value)) {
                // For integer attributes like SQL_ATTR_QUERY_TIMEOUT
                ptr_value =
                    reinterpret_cast<SQLPOINTER>(static_cast<SQLULEN>(value.cast<int64_t>()));
            } else {
                // For pointer attributes
                ptr_value = value.cast<SQLPOINTER>();
            }
            return SQLSetStmtAttr_ptr(stmt->get(), attr, ptr_value, 0);
        },
        "Set statement attributes");
    m.def("DDBCSQLGetTypeInfo", &SQLGetTypeInfo_Wrapper,
          "Returns information about the data types that are supported by the "
          "data source",
          py::arg("StatementHandle"), py::arg("DataType"));
    m.def("DDBCSQLProcedures", [](SqlHandlePtr StatementHandle, const py::object& catalog,
                                  const py::object& schema, const py::object& procedure) {
        return SQLProcedures_wrap(StatementHandle, catalog, schema, procedure);
    });

    m.def("DDBCSQLForeignKeys",
          [](SqlHandlePtr StatementHandle, const py::object& pkCatalog, const py::object& pkSchema,
             const py::object& pkTable, const py::object& fkCatalog, const py::object& fkSchema,
             const py::object& fkTable) {
              return SQLForeignKeys_wrap(StatementHandle, pkCatalog, pkSchema, pkTable, fkCatalog,
                                         fkSchema, fkTable);
          });
    m.def("DDBCSQLPrimaryKeys", [](SqlHandlePtr StatementHandle, const py::object& catalog,
                                   const py::object& schema, const std::u16string& table) {
        return SQLPrimaryKeys_wrap(StatementHandle, catalog, schema, table);
    });
    m.def("DDBCSQLSpecialColumns",
          [](SqlHandlePtr StatementHandle, SQLSMALLINT identifierType, const py::object& catalog,
             const py::object& schema, const std::u16string& table, SQLSMALLINT scope,
             SQLSMALLINT nullable) {
              return SQLSpecialColumns_wrap(StatementHandle, identifierType, catalog, schema, table,
                                            scope, nullable);
          });
    m.def("DDBCSQLStatistics",
          [](SqlHandlePtr StatementHandle, const py::object& catalog, const py::object& schema,
             const std::u16string& table, SQLUSMALLINT unique, SQLUSMALLINT reserved) {
              return SQLStatistics_wrap(StatementHandle, catalog, schema, table, unique, reserved);
          });
    m.def("DDBCSQLColumns",
          [](SqlHandlePtr StatementHandle, const py::object& catalog, const py::object& schema,
             const py::object& table, const py::object& column) {
              return SQLColumns_wrap(StatementHandle, catalog, schema, table, column);
          });

    // Add profiling submodule (only in profiling builds; compiled out by default)
#ifdef ENABLE_PROFILING
    auto profiling = m.def_submodule("profiling", "Performance profiling");
    profiling.def("enable", []() { mssql_profiling::PerformanceCounter::instance().enable(); },
                  "Enable performance profiling");
    profiling.def("disable", []() { mssql_profiling::PerformanceCounter::instance().disable(); },
                  "Disable performance profiling");
    profiling.def("get_stats", []() { return mssql_profiling::PerformanceCounter::instance().get_stats(); },
                  "Get profiling statistics");
    profiling.def("get_timeline", []() { return mssql_profiling::PerformanceCounter::instance().get_timeline(); },
                  "Get timeline events (list of {name, start_us, duration_us})");
    profiling.def("reset", []() { mssql_profiling::PerformanceCounter::instance().reset(); },
                  "Reset profiling statistics and timeline");
    profiling.def("reset_stats_only", []() { mssql_profiling::PerformanceCounter::instance().reset_stats_only(); },
                  "Reset profiling statistics but keep timeline");
    profiling.def("is_enabled", []() { return mssql_profiling::PerformanceCounter::instance().is_enabled(); },
                  "Check if profiling is enabled");
    profiling.def("enable_timeline", []() { mssql_profiling::PerformanceCounter::instance().enable_timeline(); },
                  "Enable timeline recording (resets epoch)");
    profiling.def("disable_timeline", []() { mssql_profiling::PerformanceCounter::instance().disable_timeline(); },
                  "Disable timeline recording");
#endif  // ENABLE_PROFILING

    // Add a version attribute
    m.attr("__version__") = "1.0.0";

    m.def("_make_row_mapping_base", &RowMappingView::make_base);

    // Fast Row construction in C++ — replaces Python list comprehension
    m.def("construct_rows",
          [attributeNames = py::make_tuple("_values", "_column_map", "_cursor",
                                           "_column_map_lower", "_column_names")](
              const py::list& rowsData, const py::object& rowClass,
              const py::object& columnMap, const py::object& cursor,
              const py::object& columnMapLower, const py::object& columnNames) {
              return RowFactory::construct_rows(rowsData, rowClass, columnMap, cursor,
                                                 columnMapLower, columnNames, attributeNames);
          },
          "Build Row objects in C++ for fetchall/fetchmany fast path",
          py::arg("rows_data"), py::arg("row_class"),
          py::arg("column_map"), py::arg("cursor"),
          py::arg("column_map_lower") = py::none(),
          py::arg("column_names") = py::none());
    m.def("apply_output_converters", &OutputConverters::apply,
          "Apply a cached converter map, preserving owned text bytes and exception fallback");
    m.def("restore_output_converter_text", &OutputConverters::restore,
          "Restore deferred text before using custom Row hooks or a changed converter map");
    py::class_<OutputConverters::RowBuilder>(m, "_ConverterRowBuilder")
        .def(py::init<py::object, py::object>())
        .def("matches", &OutputConverters::RowBuilder::matches)
        .def("one", &OutputConverters::RowBuilder::one)
        .def("many", &OutputConverters::RowBuilder::many);

    // Expose logger bridge function to Python
    m.def("update_log_level", &mssql_python::logging::LoggerBridge::updateLevel,
          "Update the cached log level in C++ bridge");

    // Initialize the logger bridge
    try {
        mssql_python::logging::LoggerBridge::initialize();
    } catch (const std::exception& e) {
        // Log initialization failure but don't throw
        // Use std::cerr instead of fprintf for type-safe output
        std::cerr << "Logger bridge initialization failed: " << e.what() << std::endl;
    }

    // Force DriverLoader's Meyer's-singleton to construct now, at import time,
    // instead of on first lazy loadDriver() call from a connection path. This
    // keeps its position in C++'s reverse-order static destruction at
    // interpreter shutdown stable and matching prior releases.
    //
    // Deliberately do NOT call loadDriver() here: doing so would resolve and
    // std::call_once-freeze the driver using whatever native provider is
    // selected at import time (always the default, since Python's
    // _set_odbc_provider() push - see Connection.__init__ - cannot run until
    // after `import ddbc_bindings` completes). That silently locks in the
    // wrong driver whenever a caller selects a non-default provider. Loading
    // stays lazy, on first real connection attempt, by which point the
    // provider push has already happened.
    DriverLoader::getInstance();
}
