// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.
#pragma once

#include <sql.h>
#include <sqlext.h>

// We use only ODBC, not the SDK's BCP entry points or generic SUCCEED/FAIL macros.
#pragma push_macro("SQLNCLI_NO_BCP")
#define SQLNCLI_NO_BCP
#pragma pack(push)
#include <msodbcsql.h>
#pragma pack(pop)
#pragma pop_macro("SQLNCLI_NO_BCP")

// JSON is not defined by the pinned 18.7 SDK.
#ifndef SQL_SS_JSON
#define SQL_SS_JSON (-157)
#endif
