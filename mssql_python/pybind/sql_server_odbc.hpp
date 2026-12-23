// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.
#pragma once

#include <sql.h>
#include <sqlext.h>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC system_header
#endif

// We use only ODBC, not the SDK's BCP entry points or generic SUCCEED/FAIL macros.
#pragma push_macro("SQLNCLI_NO_BCP")
#pragma push_macro("SUCCEED")
#pragma push_macro("FAIL")
#pragma push_macro("SUCCEED_ABORT")
#pragma push_macro("SUCCEED_ASYNC")
#undef SUCCEED
#undef FAIL
#undef SUCCEED_ABORT
#undef SUCCEED_ASYNC
#define SQLNCLI_NO_BCP
#pragma pack(push)
#include MSSQL_PYTHON_ODBC_SDK_HEADER
#pragma pack(pop)
#pragma pop_macro("SUCCEED_ASYNC")
#pragma pop_macro("SUCCEED_ABORT")
#pragma pop_macro("FAIL")
#pragma pop_macro("SUCCEED")
#pragma pop_macro("SQLNCLI_NO_BCP")

// JSON is not defined by the pinned 18.7 SDK.
#ifndef SQL_SS_JSON
#define SQL_SS_JSON (-157)
#endif
