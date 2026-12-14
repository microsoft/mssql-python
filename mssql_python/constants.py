"""
Copyright (c) Microsoft Corporation.
Licensed under the MIT license.
This module contains the constants used in the DDBC module.
"""

from enum import Enum
from typing import Dict, Optional, Tuple, TYPE_CHECKING


class ConstantsDDBC(Enum):
    """
    Constants used in the DDBC module.
    """

    SQL_HANDLE_ENV = 1
    SQL_HANDLE_DBC = 2
    SQL_HANDLE_STMT = 3
    SQL_SUCCESS = 0
    SQL_SUCCESS_WITH_INFO = 1
    SQL_NO_DATA = 100
    SQL_STILL_EXECUTING = 2
    SQL_NTS = -3
    SQL_DRIVER_NOPROMPT = 0
    SQL_IS_INTEGER = -6
    SQL_OV_DDBC3_80 = 380
    SQL_ERROR = -1
    SQL_INVALID_HANDLE = -2
    SQL_NULL_HANDLE = 0
    SQL_OV_DDBC3 = 3
    SQL_COMMIT = 0
    SQL_ROLLBACK = 1
    SQL_SMALLINT = 5
    SQL_CHAR = 1
    SQL_WCHAR = -8
    SQL_WVARCHAR = -9
    SQL_BIT = -7
    SQL_TINYINT = -6
    SQL_BIGINT = -5
    SQL_BINARY = -2
    SQL_VARBINARY = -3
    SQL_LONGVARBINARY = -4
    SQL_LONGVARCHAR = -1
    SQL_UNKNOWN_TYPE = 0
    SQL_NUMERIC = 2
    SQL_DECIMAL = 3
    SQL_INTEGER = 4
    SQL_FLOAT = 6
    SQL_REAL = 7
    SQL_DOUBLE = 8
    SQL_DATETIME = 9
    SQL_INTERVAL = 10
    SQL_TIMESTAMP = 11
    SQL_DATE = 9
    SQL_TIME = 10
    SQL_VARCHAR = 12
    SQL_TYPE_DATE = 91
    SQL_TYPE_TIME = 92
    SQL_TYPE_TIMESTAMP = 93
    SQL_TYPE_TIMESTAMP_WITH_TIMEZONE = 95
    SQL_GUID = -11
    SQL_XML = 241
    SQL_SMALLDATETIME = 58
    SQL_TIMESTAMPOFFSET = 43
    SQL_DATETIME2 = 42
    SQL_SMALLMONEY = 122
    SQL_MONEY = 60
    SQL_WLONGVARCHAR = -10
    SQL_C_BIT = -7
    SQL_C_TINYINT = -6
    SQL_C_SBIGINT = -25
    SQL_C_BINARY = -2
    SQL_AUTOCOMMIT_ON = 1
    SQL_AUTOCOMMIT_OFF = 0
    SQL_C_VARBINARY = -3
    SQL_C_LONGVARBINARY = -4
    SQL_C_LONGVARCHAR = -1
    # Legacy alias: text parameters bind as ODBC SQL_C_WCHAR (-8), not SQL_C_CHAR (1).
    SQL_C_CHAR = -8
    SQL_C_NUMERIC = 2
    SQL_C_DECIMAL = 3
    SQL_C_LONG = 4
    SQL_C_SHORT = 5
    SQL_C_FLOAT = 7
    SQL_C_DOUBLE = 8
    SQL_C_TYPE_DATE = 91
    SQL_C_TYPE_TIME = 92
    SQL_C_TYPE_TIMESTAMP = 93
    SQL_C_TYPE_TIMESTAMP_WITH_TIMEZONE = 95
    SQL_C_GUID = -11
    SQL_DESC_TYPE = 2
    SQL_DESC_LENGTH = 3
    SQL_DESC_NAME = 4
    SQL_ROW_SUCCESS = 0
    SQL_ROW_SUCCESS_WITH_INFO = 1
    SQL_ROW_NOROW = 100
    SQL_CURSOR_FORWARD_ONLY = 0
    SQL_CURSOR_STATIC = 3
    SQL_CURSOR_KEYSET_DRIVEN = 2
    SQL_CURSOR_DYNAMIC = 3
    SQL_NULL_DATA = -1
    SQL_C_DEFAULT = 99
    SQL_BIND_BY_COLUMN = 0
    SQL_PARAM_INPUT = 1
    SQL_PARAM_OUTPUT = 2
    SQL_PARAM_INPUT_OUTPUT = 3
    SQL_C_WCHAR = -8
    SQL_NULLABLE = 1
    SQL_MAX_NUMERIC_LEN = 16

    SQL_FETCH_NEXT = 1
    SQL_FETCH_FIRST = 2
    SQL_FETCH_LAST = 3
    SQL_FETCH_PRIOR = 4
    SQL_FETCH_ABSOLUTE = 5
    SQL_FETCH_RELATIVE = 6
    SQL_FETCH_BOOKMARK = 8
    SQL_SS_UDT = -151
    SQL_DATETIMEOFFSET = -155
    SQL_SS_TIME2 = -154
    SQL_SS_XML = -152
    SQL_SS_JSON = -157
    SQL_JSON = SQL_SS_JSON
    SQL_SS_VARIANT = -150
    SQL_SS_VECTOR = -156
    SQL_C_SS_VECTOR = 0x4002
    SQL_C_SS_TIMESTAMPOFFSET = 0x4001
    SQL_SCOPE_CURROW = 0
    SQL_BEST_ROWID = 1
    SQL_ROWVER = 2
    SQL_NO_NULLS = 0
    SQL_NULLABLE_UNKNOWN = 2
    SQL_INDEX_UNIQUE = 0
    SQL_INDEX_ALL = 1
    SQL_QUICK = 0
    SQL_ENSURE = 1

    # Connection Attribute Constants for set_attr()
    SQL_ATTR_ACCESS_MODE = 101
    SQL_ATTR_AUTOCOMMIT = 102
    SQL_ATTR_CURSOR_TYPE = 6
    SQL_ATTR_ROW_BIND_TYPE = 5
    SQL_ATTR_ASYNC_DBC_FUNCTIONS_ENABLE = 117
    SQL_ATTR_ROW_ARRAY_SIZE = 27
    SQL_ATTR_ASYNC_DBC_EVENT = 119
    SQL_ATTR_DDBC_VERSION = 200
    SQL_ATTR_ASYNC_STMT_EVENT = 29
    SQL_ATTR_ROWS_FETCHED_PTR = 26
    SQL_ATTR_ROW_STATUS_PTR = 25
    SQL_ATTR_CONNECTION_TIMEOUT = 113
    SQL_ATTR_CURRENT_CATALOG = 109
    SQL_ATTR_LOGIN_TIMEOUT = 103
    SQL_ATTR_ODBC_CURSORS = 110
    SQL_ATTR_PACKET_SIZE = 112
    SQL_ATTR_QUIET_MODE = 111
    SQL_ATTR_TXN_ISOLATION = 108
    SQL_TXN_ISOLATION_LEVEL = SQL_ATTR_TXN_ISOLATION  # Legacy Python spelling
    SQL_ATTR_TRACE = 104
    SQL_ATTR_TRACEFILE = 105
    SQL_ATTR_TRANSLATE_LIB = 106
    SQL_ATTR_TRANSLATE_OPTION = 107
    SQL_ATTR_CONNECTION_POOLING = 201
    SQL_ATTR_CP_MATCH = 202
    SQL_ATTR_ASYNC_ENABLE = 4
    SQL_ATTR_ENLIST_IN_DTC = 1207
    SQL_ATTR_ENLIST_IN_XA = 1208
    SQL_ATTR_CONNECTION_DEAD = 1209
    SQL_ATTR_SERVER_NAME = 13
    SQL_ATTR_RESET_CONNECTION = 116

    # SQL Server-specific connection option constants
    SQL_COPT_SS_ACCESS_TOKEN = 1256
    SQL_COPT_SS_REGISTERED_APPLICATION = 1406
    SQL_REGISTERED_APPLICATION_UNKNOWN = 0
    SQL_REGISTERED_APPLICATION_PYTHON = 1
    SQL_REGISTERED_APPLICATION_PYTHON_DJANGO = 3
    SQL_REGISTERED_APPLICATION_PYTHON_SQLALCHEMY = 6

    # Transaction Isolation Level Constants
    SQL_TXN_READ_UNCOMMITTED = 1
    SQL_TXN_READ_COMMITTED = 2
    SQL_TXN_REPEATABLE_READ = 4
    SQL_TXN_SERIALIZABLE = 8

    # Access Mode Constants
    SQL_MODE_READ_WRITE = 0
    SQL_MODE_READ_ONLY = 1

    # Connection Dead Constants
    SQL_CD_TRUE = 1
    SQL_CD_FALSE = 0

    # ODBC Cursors Constants
    SQL_CUR_USE_IF_NEEDED = 0
    SQL_CUR_USE_ODBC = 1
    SQL_CUR_USE_DRIVER = 2

    # Reset Connection Constants
    SQL_RESET_CONNECTION_YES = 1

    # Query Timeout Constants
    SQL_ATTR_QUERY_TIMEOUT = 0

    # Legacy statement options, not SQLGetInfo information types
    SQL_CONCURRENCY = 7
    SQL_ROWSET_SIZE = 9
    SQL_ROW_NUMBER = 14

    # SQLGetInfo return values, not information types
    SQL_IC_UPPER = 1
    SQL_IC_LOWER = 2
    SQL_IC_SENSITIVE = 3
    SQL_IC_MIXED = 4
    SQL_SC_SQL92_ENTRY = 1
    SQL_SC_FIPS127_2_TRANSITIONAL = 2
    SQL_SC_SQL92_INTERMEDIATE = 4
    SQL_SC_SQL92_FULL = 8

    # Deprecated compatibility values; use SQL_SC_* for SQL_SQL_CONFORMANCE results.
    SQL_SQL92_ENTRY_SQL = 127
    SQL_SQL92_INTERMEDIATE_SQL = 128
    SQL_SQL92_FULL_SQL = 129


class GetInfoConstants(Enum):
    """ODBC information-type IDs plus deprecated compatibility members.

    The deprecated members at the end retain their original values throughout
    1.x, but are not information-type names. See CHANGELOG.md for migration.
    """

    # Driver and database information
    SQL_DRIVER_NAME = 6
    SQL_DRIVER_VER = 7
    SQL_DRIVER_ODBC_VER = 77
    SQL_DRIVER_HLIB = 76
    SQL_DRIVER_HENV = 4
    SQL_DRIVER_HDBC = 3
    SQL_DATA_SOURCE_NAME = 2
    SQL_DATABASE_NAME = 16
    SQL_SERVER_NAME = 13
    SQL_USER_NAME = 47

    # SQL conformance and support
    SQL_SQL_CONFORMANCE = 118
    SQL_KEYWORDS = 89
    SQL_IDENTIFIER_CASE = 28
    SQL_IDENTIFIER_QUOTE_CHAR = 29
    SQL_SPECIAL_CHARACTERS = 94
    SQL_SUBQUERIES = 95
    SQL_EXPRESSIONS_IN_ORDERBY = 27
    SQL_CORRELATION_NAME = 74
    SQL_SEARCH_PATTERN_ESCAPE = 14

    # Catalog and schema support
    SQL_CATALOG_TERM = 42
    SQL_CATALOG_NAME_SEPARATOR = 41
    SQL_SCHEMA_TERM = 39
    SQL_TABLE_TERM = 45
    SQL_PROCEDURES = 21
    SQL_ACCESSIBLE_TABLES = 19
    SQL_ACCESSIBLE_PROCEDURES = 20
    SQL_CATALOG_NAME = 10003
    SQL_CATALOG_USAGE = 92
    SQL_SCHEMA_USAGE = 91
    SQL_COLUMN_ALIAS = 87
    SQL_DESCRIBE_PARAMETER = 10002

    # Transaction support
    SQL_TXN_CAPABLE = 46
    SQL_TXN_ISOLATION_OPTION = 72
    SQL_DEFAULT_TXN_ISOLATION = 26
    SQL_MULTIPLE_ACTIVE_TXN = 37

    # Data type support
    SQL_NUMERIC_FUNCTIONS = 49
    SQL_STRING_FUNCTIONS = 50
    SQL_DATETIME_FUNCTIONS = 52
    SQL_TIMEDATE_FUNCTIONS = SQL_DATETIME_FUNCTIONS
    SQL_SYSTEM_FUNCTIONS = 51
    SQL_CONVERT_FUNCTIONS = 48
    SQL_LIKE_ESCAPE_CLAUSE = 113

    # Numeric limits
    SQL_MAX_COLUMN_NAME_LEN = 30
    SQL_MAX_TABLE_NAME_LEN = 35
    SQL_MAX_SCHEMA_NAME_LEN = 32
    SQL_MAX_CATALOG_NAME_LEN = 34
    SQL_MAX_IDENTIFIER_LEN = 10005
    SQL_MAX_STATEMENT_LEN = 105
    SQL_MAX_CHAR_LITERAL_LEN = 108
    SQL_MAX_BINARY_LITERAL_LEN = 112
    SQL_MAX_COLUMNS_IN_TABLE = 101
    SQL_MAX_COLUMNS_IN_SELECT = 100
    SQL_MAX_COLUMNS_IN_GROUP_BY = 97
    SQL_MAX_COLUMNS_IN_ORDER_BY = 99
    SQL_MAX_COLUMNS_IN_INDEX = 98
    SQL_MAX_TABLES_IN_SELECT = 106
    SQL_MAX_CONCURRENT_ACTIVITIES = 1
    SQL_MAX_DRIVER_CONNECTIONS = 0
    SQL_MAX_ROW_SIZE = 104
    SQL_MAX_USER_NAME_LEN = 107

    # Connection information and legacy information-type aliases
    SQL_ACTIVE_CONNECTIONS = 0
    SQL_ACTIVE_STATEMENTS = 1
    SQL_DATA_SOURCE_READ_ONLY = 25
    SQL_NEED_LONG_DATA_LEN = 111
    SQL_GETDATA_EXTENSIONS = 81

    # Result set and cursor attributes
    SQL_CURSOR_COMMIT_BEHAVIOR = 23
    SQL_CURSOR_ROLLBACK_BEHAVIOR = 24
    SQL_CURSOR_SENSITIVITY = 10001
    SQL_BOOKMARK_PERSISTENCE = 82
    SQL_DYNAMIC_CURSOR_ATTRIBUTES1 = 144
    SQL_DYNAMIC_CURSOR_ATTRIBUTES2 = 145
    SQL_FORWARD_ONLY_CURSOR_ATTRIBUTES1 = 146
    SQL_FORWARD_ONLY_CURSOR_ATTRIBUTES2 = 147
    SQL_STATIC_CURSOR_ATTRIBUTES1 = 167
    SQL_STATIC_CURSOR_ATTRIBUTES2 = 168
    SQL_KEYSET_CURSOR_ATTRIBUTES1 = 150
    SQL_KEYSET_CURSOR_ATTRIBUTES2 = 151
    SQL_SCROLL_OPTIONS = 44
    SQL_SCROLL_CONCURRENCY = 43
    SQL_FETCH_DIRECTION = 8
    SQL_STATIC_SENSITIVITY = 83
    SQL_BATCH_SUPPORT = 121
    SQL_BATCH_ROW_COUNT = 120
    SQL_PARAM_ARRAY_ROW_COUNTS = 153
    SQL_PARAM_ARRAY_SELECTS = 154
    SQL_PROCEDURE_TERM = 40

    # Positioned statement support
    SQL_POSITIONED_STATEMENTS = 80

    # Other constants
    SQL_GROUP_BY = 88
    SQL_OJ_CAPABILITIES = 115
    SQL_ORDER_BY_COLUMNS_IN_SELECT = 90
    SQL_OUTER_JOINS = 38
    SQL_QUOTED_IDENTIFIER_CASE = 93
    SQL_CONCAT_NULL_BEHAVIOR = 22
    SQL_NULL_COLLATION = 85
    SQL_ALTER_TABLE = 86
    SQL_UNION = 96
    SQL_DDL_INDEX = 170
    SQL_MULT_RESULT_SETS = 36
    SQL_OWNER_USAGE = 91
    SQL_QUALIFIER_USAGE = 92
    SQL_TIMEDATE_ADD_INTERVALS = 109
    SQL_TIMEDATE_DIFF_INTERVALS = 110

    # Deprecated non-information names retained for compatibility throughout 1.x.
    SQL_TXN_ISOLATION_LEVEL = ConstantsDDBC.SQL_TXN_ISOLATION_LEVEL.value
    SQL_CONCURRENCY = ConstantsDDBC.SQL_CONCURRENCY.value
    SQL_ROWSET_SIZE = ConstantsDDBC.SQL_ROWSET_SIZE.value
    SQL_ROW_NUMBER = ConstantsDDBC.SQL_ROW_NUMBER.value
    SQL_IC_UPPER = ConstantsDDBC.SQL_IC_UPPER.value
    SQL_IC_LOWER = ConstantsDDBC.SQL_IC_LOWER.value
    SQL_IC_SENSITIVE = ConstantsDDBC.SQL_IC_SENSITIVE.value
    SQL_IC_MIXED = ConstantsDDBC.SQL_IC_MIXED.value
    SQL_SQL92_ENTRY_SQL = ConstantsDDBC.SQL_SQL92_ENTRY_SQL.value
    SQL_SQL92_INTERMEDIATE_SQL = ConstantsDDBC.SQL_SQL92_INTERMEDIATE_SQL.value
    SQL_SQL92_FULL_SQL = ConstantsDDBC.SQL_SQL92_FULL_SQL.value


class AuthType(Enum):
    """Constants for authentication types (public/ODBC connection-string form)."""

    INTERACTIVE = "activedirectoryinteractive"
    DEVICE_CODE = "activedirectorydevicecode"
    DEFAULT = "activedirectorydefault"
    MSI = "activedirectorymsi"
    SERVICE_PRINCIPAL = "activedirectoryserviceprincipal"


class _AuthInternal:
    """Internal short-form auth identifiers used after normalization.

    Paired with :class:`AuthType` (the public ODBC-string form) by
    ``mssql_python.auth._AUTH_TYPE_MAP``. Adding a new auth mode requires
    one entry here, one in ``AuthType``, and one in ``_AUTH_TYPE_MAP``.
    """

    DEFAULT = "default"
    DEVICE_CODE = "devicecode"
    INTERACTIVE = "interactive"
    MSI = "msi"
    SERVICE_PRINCIPAL = "serviceprincipal"


class SQLTypes:
    """Constants for valid SQL data types to use with setinputsizes"""

    @classmethod
    def get_valid_types(cls) -> set[int]:
        """Returns a set of all valid SQL type constants"""

        return {
            ConstantsDDBC.SQL_CHAR.value,
            ConstantsDDBC.SQL_VARCHAR.value,
            ConstantsDDBC.SQL_LONGVARCHAR.value,
            ConstantsDDBC.SQL_WCHAR.value,
            ConstantsDDBC.SQL_WVARCHAR.value,
            ConstantsDDBC.SQL_WLONGVARCHAR.value,
            ConstantsDDBC.SQL_DECIMAL.value,
            ConstantsDDBC.SQL_NUMERIC.value,
            ConstantsDDBC.SQL_BIT.value,
            ConstantsDDBC.SQL_TINYINT.value,
            ConstantsDDBC.SQL_SMALLINT.value,
            ConstantsDDBC.SQL_INTEGER.value,
            ConstantsDDBC.SQL_BIGINT.value,
            ConstantsDDBC.SQL_REAL.value,
            ConstantsDDBC.SQL_FLOAT.value,
            ConstantsDDBC.SQL_DOUBLE.value,
            ConstantsDDBC.SQL_BINARY.value,
            ConstantsDDBC.SQL_VARBINARY.value,
            ConstantsDDBC.SQL_LONGVARBINARY.value,
            ConstantsDDBC.SQL_DATE.value,
            ConstantsDDBC.SQL_TIME.value,
            ConstantsDDBC.SQL_TIMESTAMP.value,
            ConstantsDDBC.SQL_TYPE_DATE.value,
            ConstantsDDBC.SQL_TYPE_TIME.value,
            ConstantsDDBC.SQL_TYPE_TIMESTAMP.value,
            ConstantsDDBC.SQL_SS_TIME2.value,
            ConstantsDDBC.SQL_DATETIMEOFFSET.value,
            ConstantsDDBC.SQL_SS_XML.value,
            ConstantsDDBC.SQL_SS_JSON.value,
            ConstantsDDBC.SQL_GUID.value,
            ConstantsDDBC.SQL_SS_UDT.value,
            ConstantsDDBC.SQL_SS_VARIANT.value,
            ConstantsDDBC.SQL_SS_VECTOR.value,
        }

    # Could also add category methods for convenience
    @classmethod
    def get_string_types(cls) -> set[int]:
        """Returns a set of string SQL type constants"""

        return {
            ConstantsDDBC.SQL_CHAR.value,
            ConstantsDDBC.SQL_VARCHAR.value,
            ConstantsDDBC.SQL_LONGVARCHAR.value,
            ConstantsDDBC.SQL_WCHAR.value,
            ConstantsDDBC.SQL_WVARCHAR.value,
            ConstantsDDBC.SQL_WLONGVARCHAR.value,
        }

    @classmethod
    def get_numeric_types(cls) -> set[int]:
        """Returns a set of numeric SQL type constants"""

        return {
            ConstantsDDBC.SQL_DECIMAL.value,
            ConstantsDDBC.SQL_NUMERIC.value,
            ConstantsDDBC.SQL_BIT.value,
            ConstantsDDBC.SQL_TINYINT.value,
            ConstantsDDBC.SQL_SMALLINT.value,
            ConstantsDDBC.SQL_INTEGER.value,
            ConstantsDDBC.SQL_BIGINT.value,
            ConstantsDDBC.SQL_REAL.value,
            ConstantsDDBC.SQL_FLOAT.value,
            ConstantsDDBC.SQL_DOUBLE.value,
        }


class AttributeSetTime(Enum):
    """
    Defines when connection attributes can be set in relation to connection establishment.

    This enum is used to validate if a specific connection attribute can be set before
    connection, after connection, or at either time.
    """

    BEFORE_ONLY = 1  # Must be set before connection is established
    AFTER_ONLY = 2  # Can only be set after connection is established
    EITHER = 3  # Can be set either before or after connection


# Dictionary mapping attributes to their valid set times
ATTRIBUTE_SET_TIMING = {
    # Must be set before connection
    ConstantsDDBC.SQL_ATTR_LOGIN_TIMEOUT.value: AttributeSetTime.BEFORE_ONLY,
    ConstantsDDBC.SQL_ATTR_ODBC_CURSORS.value: AttributeSetTime.BEFORE_ONLY,
    ConstantsDDBC.SQL_ATTR_PACKET_SIZE.value: AttributeSetTime.BEFORE_ONLY,
    ConstantsDDBC.SQL_COPT_SS_REGISTERED_APPLICATION.value: AttributeSetTime.BEFORE_ONLY,
    # Can only be set after connection
    ConstantsDDBC.SQL_ATTR_CONNECTION_DEAD.value: AttributeSetTime.AFTER_ONLY,
    ConstantsDDBC.SQL_ATTR_ENLIST_IN_DTC.value: AttributeSetTime.AFTER_ONLY,
    ConstantsDDBC.SQL_ATTR_TRANSLATE_LIB.value: AttributeSetTime.AFTER_ONLY,
    ConstantsDDBC.SQL_ATTR_TRANSLATE_OPTION.value: AttributeSetTime.AFTER_ONLY,
    # Can be set either before or after connection
    ConstantsDDBC.SQL_ATTR_ACCESS_MODE.value: AttributeSetTime.EITHER,
    ConstantsDDBC.SQL_ATTR_ASYNC_DBC_EVENT.value: AttributeSetTime.EITHER,
    ConstantsDDBC.SQL_ATTR_ASYNC_DBC_FUNCTIONS_ENABLE.value: AttributeSetTime.EITHER,
    ConstantsDDBC.SQL_ATTR_ASYNC_ENABLE.value: AttributeSetTime.EITHER,
    ConstantsDDBC.SQL_ATTR_AUTOCOMMIT.value: AttributeSetTime.EITHER,
    ConstantsDDBC.SQL_ATTR_CONNECTION_TIMEOUT.value: AttributeSetTime.EITHER,
    ConstantsDDBC.SQL_ATTR_CURRENT_CATALOG.value: AttributeSetTime.EITHER,
    ConstantsDDBC.SQL_ATTR_QUIET_MODE.value: AttributeSetTime.EITHER,
    ConstantsDDBC.SQL_ATTR_TRACE.value: AttributeSetTime.EITHER,
    ConstantsDDBC.SQL_ATTR_TRACEFILE.value: AttributeSetTime.EITHER,
    ConstantsDDBC.SQL_ATTR_TXN_ISOLATION.value: AttributeSetTime.EITHER,
}


def get_attribute_set_timing(attribute: int) -> AttributeSetTime:
    """
    Get when an attribute can be set (before connection, after, or either).

    Args:
        attribute (int): The connection attribute (SQL_ATTR_*)

    Returns:
        AttributeSetTime: When the attribute can be set
    """
    return ATTRIBUTE_SET_TIMING.get(attribute, AttributeSetTime.AFTER_ONLY)


_CONNECTION_STRING_DRIVER_KEY = "Driver"
_CONNECTION_STRING_APP_KEY = "APP"
_CONNECTION_STRING_AUTH_KEY = "Authentication"
_CONNECTION_STRING_UID_KEY = "UID"
_CONNECTION_STRING_PWD_KEY = "PWD"
_CONNECTION_STRING_TRUSTED_CONNECTION_KEY = "Trusted_Connection"

# Aliases used by auth.py / connection.py — kept for readability.
_KEY_AUTHENTICATION = _CONNECTION_STRING_AUTH_KEY
_KEY_UID = _CONNECTION_STRING_UID_KEY
_KEY_PWD = _CONNECTION_STRING_PWD_KEY
_KEY_TRUSTED_CONNECTION = _CONNECTION_STRING_TRUSTED_CONNECTION_KEY

# Reserved connection string parameters that are controlled by the driver
# and cannot be set by users
_RESERVED_PARAMETERS = (_CONNECTION_STRING_DRIVER_KEY,)

_DEFAULT_APP_NAME = "MSSQL-Python"
_MAX_APP_NAME_LENGTH = 128

# Core connection parameters with synonym mapping
# Maps lowercase parameter names to their canonical form
# Based on ODBC Driver 18 for SQL Server supported parameters
# A new connection string key to be supported in Python, should be added
# to the dictionary below. the value is the canonical name used in the
# final connection string sent to ODBC driver.
# The left side is what Python connection string supports, the right side
# is the canonical ODBC key name.
_ALLOWED_CONNECTION_STRING_PARAMS = {
    # Server identification - addr, address, and server are synonyms
    "server": "Server",
    "address": "Server",
    "addr": "Server",
    # Authentication
    "uid": _CONNECTION_STRING_UID_KEY,
    "pwd": _CONNECTION_STRING_PWD_KEY,
    "authentication": _CONNECTION_STRING_AUTH_KEY,
    "trusted_connection": _CONNECTION_STRING_TRUSTED_CONNECTION_KEY,
    # Database
    "database": "Database",
    # Driver (always controlled by mssql-python)
    "driver": _CONNECTION_STRING_DRIVER_KEY,
    # Application name (prefixed with the driver identifier)
    "app": _CONNECTION_STRING_APP_KEY,
    "application name": _CONNECTION_STRING_APP_KEY,
    # Encryption and Security
    "encrypt": "Encrypt",
    "trustservercertificate": "TrustServerCertificate",
    "trust_server_certificate": "TrustServerCertificate",  # Snake_case synonym
    "hostnameincertificate": "HostnameInCertificate",  # v18.0+
    "servercertificate": "ServerCertificate",  # v18.1+
    "serverspn": "ServerSPN",
    # Connection behavior
    "multisubnetfailover": "MultiSubnetFailover",
    "applicationintent": "ApplicationIntent",
    "connectretrycount": "ConnectRetryCount",
    "connectretryinterval": "ConnectRetryInterval",
    # Keep-Alive (v17.4+)
    "keepalive": "KeepAlive",
    "keepaliveinterval": "KeepAliveInterval",
    # IP Address Preference (v18.1+)
    "ipaddresspreference": "IpAddressPreference",
    "packet size": "PacketSize",  # From the tests it looks like pyodbc users use Packet Size
    # (with spaces) ODBC only honors "PacketSize" without spaces
    # internally.
    "packetsize": "PacketSize",
    "vectortypesupport": "VectorTypeSupport",
}


def get_info_constants() -> Dict[str, int]:
    """
    Return all GetInfoConstants names and values, including deprecated members.

    Deprecated compatibility names remain included throughout 1.x so existing
    dictionary lookups keep working. They are not valid information-type names;
    their inclusion does not make them suitable inputs to Connection.getinfo().
    See CHANGELOG.md for replacements and the deprecation policy.

    Returns:
        dict: Dictionary mapping constant names to their integer values
    """
    return {name: member.value for name, member in GetInfoConstants.__members__.items()}


# Automatically export selected enum constants as module-level attributes
# This allows: from mssql_python import SQL_VARCHAR
# Instead of: from mssql_python.constants import ConstantsDDBC; ConstantsDDBC.SQL_VARCHAR.value

# Define which ConstantsDDBC members should be exported as public API
# Internal/driver-manager-dependent constants are excluded
_DDBC_PUBLIC_API = {
    # SQL Type constants
    "SQL_CHAR",
    "SQL_VARCHAR",
    "SQL_LONGVARCHAR",
    "SQL_WCHAR",
    "SQL_WVARCHAR",
    "SQL_WLONGVARCHAR",
    "SQL_DECIMAL",
    "SQL_NUMERIC",
    "SQL_BIT",
    "SQL_TINYINT",
    "SQL_SMALLINT",
    "SQL_INTEGER",
    "SQL_BIGINT",
    "SQL_REAL",
    "SQL_FLOAT",
    "SQL_DOUBLE",
    "SQL_BINARY",
    "SQL_VARBINARY",
    "SQL_LONGVARBINARY",
    "SQL_DATE",
    "SQL_TIME",
    "SQL_TIMESTAMP",
    "SQL_TYPE_DATE",
    "SQL_TYPE_TIME",
    "SQL_TYPE_TIMESTAMP",
    "SQL_GUID",
    "SQL_XML",
    # SQL Server-specific type constants (pyodbc parity)
    "SQL_SS_TIME2",
    "SQL_SS_XML",
    "SQL_SS_JSON",
    "SQL_JSON",
    "SQL_SS_VARIANT",
    "SQL_SS_VECTOR",
    # Connection attribute constants (ODBC-standard, driver-independent only)
    "SQL_ATTR_ACCESS_MODE",
    "SQL_ATTR_CONNECTION_TIMEOUT",
    "SQL_ATTR_CURRENT_CATALOG",
    "SQL_ATTR_LOGIN_TIMEOUT",
    "SQL_ATTR_PACKET_SIZE",
    "SQL_ATTR_TXN_ISOLATION",
    "SQL_TXN_ISOLATION_LEVEL",
    "SQL_COPT_SS_REGISTERED_APPLICATION",
    "SQL_REGISTERED_APPLICATION_UNKNOWN",
    "SQL_REGISTERED_APPLICATION_PYTHON",
    "SQL_REGISTERED_APPLICATION_PYTHON_DJANGO",
    "SQL_REGISTERED_APPLICATION_PYTHON_SQLALCHEMY",
    # Legacy statement options
    "SQL_CONCURRENCY",
    "SQL_ROWSET_SIZE",
    "SQL_ROW_NUMBER",
    # SQLGetInfo return values and compatibility spellings
    "SQL_IC_UPPER",
    "SQL_IC_LOWER",
    "SQL_IC_SENSITIVE",
    "SQL_IC_MIXED",
    "SQL_SC_SQL92_ENTRY",
    "SQL_SC_FIPS127_2_TRANSITIONAL",
    "SQL_SC_SQL92_INTERMEDIATE",
    "SQL_SC_SQL92_FULL",
    "SQL_SQL92_ENTRY_SQL",
    "SQL_SQL92_INTERMEDIATE_SQL",
    "SQL_SQL92_FULL_SQL",
    # Transaction isolation levels
    "SQL_TXN_READ_UNCOMMITTED",
    "SQL_TXN_READ_COMMITTED",
    "SQL_TXN_REPEATABLE_READ",
    "SQL_TXN_SERIALIZABLE",
    # Access modes
    "SQL_MODE_READ_WRITE",
    "SQL_MODE_READ_ONLY",
}

# Declarations for the integer aliases populated dynamically below.
if TYPE_CHECKING:
    SQL_SMALLINT: int
    SQL_CHAR: int
    SQL_WCHAR: int
    SQL_WVARCHAR: int
    SQL_BIT: int
    SQL_TINYINT: int
    SQL_BIGINT: int
    SQL_BINARY: int
    SQL_VARBINARY: int
    SQL_LONGVARBINARY: int
    SQL_LONGVARCHAR: int
    SQL_NUMERIC: int
    SQL_DECIMAL: int
    SQL_INTEGER: int
    SQL_FLOAT: int
    SQL_REAL: int
    SQL_DOUBLE: int
    SQL_TIMESTAMP: int
    SQL_DATE: int
    SQL_TIME: int
    SQL_VARCHAR: int
    SQL_TYPE_DATE: int
    SQL_TYPE_TIME: int
    SQL_TYPE_TIMESTAMP: int
    SQL_GUID: int
    SQL_XML: int
    SQL_WLONGVARCHAR: int
    SQL_SS_TIME2: int
    SQL_SS_XML: int
    SQL_SS_JSON: int
    SQL_JSON: int
    SQL_SS_VARIANT: int
    SQL_SS_VECTOR: int
    SQL_ATTR_ACCESS_MODE: int
    SQL_ATTR_CONNECTION_TIMEOUT: int
    SQL_ATTR_CURRENT_CATALOG: int
    SQL_ATTR_LOGIN_TIMEOUT: int
    SQL_ATTR_PACKET_SIZE: int
    SQL_ATTR_TXN_ISOLATION: int
    SQL_TXN_ISOLATION_LEVEL: int
    SQL_COPT_SS_REGISTERED_APPLICATION: int
    SQL_REGISTERED_APPLICATION_UNKNOWN: int
    SQL_REGISTERED_APPLICATION_PYTHON: int
    SQL_REGISTERED_APPLICATION_PYTHON_DJANGO: int
    SQL_REGISTERED_APPLICATION_PYTHON_SQLALCHEMY: int
    SQL_TXN_READ_UNCOMMITTED: int
    SQL_TXN_READ_COMMITTED: int
    SQL_TXN_REPEATABLE_READ: int
    SQL_TXN_SERIALIZABLE: int
    SQL_MODE_READ_WRITE: int
    SQL_MODE_READ_ONLY: int
    SQL_CONCURRENCY: int
    SQL_ROWSET_SIZE: int
    SQL_ROW_NUMBER: int
    SQL_IC_UPPER: int
    SQL_IC_LOWER: int
    SQL_IC_SENSITIVE: int
    SQL_IC_MIXED: int
    SQL_SC_SQL92_ENTRY: int
    SQL_SC_FIPS127_2_TRANSITIONAL: int
    SQL_SC_SQL92_INTERMEDIATE: int
    SQL_SC_SQL92_FULL: int
    SQL_SQL92_ENTRY_SQL: int
    SQL_SQL92_INTERMEDIATE_SQL: int
    SQL_SQL92_FULL_SQL: int
    SQL_DRIVER_NAME: int
    SQL_DRIVER_VER: int
    SQL_DRIVER_ODBC_VER: int
    SQL_DRIVER_HLIB: int
    SQL_DRIVER_HENV: int
    SQL_DRIVER_HDBC: int
    SQL_DATA_SOURCE_NAME: int
    SQL_DATABASE_NAME: int
    SQL_SERVER_NAME: int
    SQL_USER_NAME: int
    SQL_SQL_CONFORMANCE: int
    SQL_KEYWORDS: int
    SQL_IDENTIFIER_CASE: int
    SQL_IDENTIFIER_QUOTE_CHAR: int
    SQL_SPECIAL_CHARACTERS: int
    SQL_SUBQUERIES: int
    SQL_EXPRESSIONS_IN_ORDERBY: int
    SQL_CORRELATION_NAME: int
    SQL_SEARCH_PATTERN_ESCAPE: int
    SQL_CATALOG_TERM: int
    SQL_CATALOG_NAME_SEPARATOR: int
    SQL_SCHEMA_TERM: int
    SQL_TABLE_TERM: int
    SQL_PROCEDURES: int
    SQL_ACCESSIBLE_TABLES: int
    SQL_ACCESSIBLE_PROCEDURES: int
    SQL_CATALOG_NAME: int
    SQL_CATALOG_USAGE: int
    SQL_SCHEMA_USAGE: int
    SQL_COLUMN_ALIAS: int
    SQL_DESCRIBE_PARAMETER: int
    SQL_TXN_CAPABLE: int
    SQL_TXN_ISOLATION_OPTION: int
    SQL_DEFAULT_TXN_ISOLATION: int
    SQL_MULTIPLE_ACTIVE_TXN: int
    SQL_NUMERIC_FUNCTIONS: int
    SQL_STRING_FUNCTIONS: int
    SQL_DATETIME_FUNCTIONS: int
    SQL_TIMEDATE_FUNCTIONS: int
    SQL_SYSTEM_FUNCTIONS: int
    SQL_CONVERT_FUNCTIONS: int
    SQL_LIKE_ESCAPE_CLAUSE: int
    SQL_MAX_COLUMN_NAME_LEN: int
    SQL_MAX_TABLE_NAME_LEN: int
    SQL_MAX_SCHEMA_NAME_LEN: int
    SQL_MAX_CATALOG_NAME_LEN: int
    SQL_MAX_IDENTIFIER_LEN: int
    SQL_MAX_STATEMENT_LEN: int
    SQL_MAX_CHAR_LITERAL_LEN: int
    SQL_MAX_BINARY_LITERAL_LEN: int
    SQL_MAX_COLUMNS_IN_TABLE: int
    SQL_MAX_COLUMNS_IN_SELECT: int
    SQL_MAX_COLUMNS_IN_GROUP_BY: int
    SQL_MAX_COLUMNS_IN_ORDER_BY: int
    SQL_MAX_COLUMNS_IN_INDEX: int
    SQL_MAX_TABLES_IN_SELECT: int
    SQL_MAX_CONCURRENT_ACTIVITIES: int
    SQL_MAX_DRIVER_CONNECTIONS: int
    SQL_MAX_ROW_SIZE: int
    SQL_MAX_USER_NAME_LEN: int
    SQL_ACTIVE_CONNECTIONS: int
    SQL_ACTIVE_STATEMENTS: int
    SQL_DATA_SOURCE_READ_ONLY: int
    SQL_NEED_LONG_DATA_LEN: int
    SQL_GETDATA_EXTENSIONS: int
    SQL_CURSOR_COMMIT_BEHAVIOR: int
    SQL_CURSOR_ROLLBACK_BEHAVIOR: int
    SQL_CURSOR_SENSITIVITY: int
    SQL_BOOKMARK_PERSISTENCE: int
    SQL_DYNAMIC_CURSOR_ATTRIBUTES1: int
    SQL_DYNAMIC_CURSOR_ATTRIBUTES2: int
    SQL_FORWARD_ONLY_CURSOR_ATTRIBUTES1: int
    SQL_FORWARD_ONLY_CURSOR_ATTRIBUTES2: int
    SQL_STATIC_CURSOR_ATTRIBUTES1: int
    SQL_STATIC_CURSOR_ATTRIBUTES2: int
    SQL_KEYSET_CURSOR_ATTRIBUTES1: int
    SQL_KEYSET_CURSOR_ATTRIBUTES2: int
    SQL_SCROLL_OPTIONS: int
    SQL_SCROLL_CONCURRENCY: int
    SQL_FETCH_DIRECTION: int
    SQL_STATIC_SENSITIVITY: int
    SQL_BATCH_SUPPORT: int
    SQL_BATCH_ROW_COUNT: int
    SQL_PARAM_ARRAY_ROW_COUNTS: int
    SQL_PARAM_ARRAY_SELECTS: int
    SQL_PROCEDURE_TERM: int
    SQL_POSITIONED_STATEMENTS: int
    SQL_GROUP_BY: int
    SQL_OJ_CAPABILITIES: int
    SQL_ORDER_BY_COLUMNS_IN_SELECT: int
    SQL_OUTER_JOINS: int
    SQL_QUOTED_IDENTIFIER_CASE: int
    SQL_CONCAT_NULL_BEHAVIOR: int
    SQL_NULL_COLLATION: int
    SQL_ALTER_TABLE: int
    SQL_UNION: int
    SQL_DDL_INDEX: int
    SQL_MULT_RESULT_SETS: int
    SQL_OWNER_USAGE: int
    SQL_QUALIFIER_USAGE: int
    SQL_TIMEDATE_ADD_INTERVALS: int
    SQL_TIMEDATE_DIFF_INTERVALS: int

# Get current module's globals for dynamic export
_module_globals = globals()
_exported_names = []

# Export selected ConstantsDDBC enum members as module-level constants
for _name, _member in ConstantsDDBC.__members__.items():
    if _name in _DDBC_PUBLIC_API:
        _module_globals[_name] = _member.value
        _exported_names.append(_name)

# Export GetInfoConstants members not already exported from ConstantsDDBC.
for _name, _info_member in GetInfoConstants.__members__.items():
    if _name not in _DDBC_PUBLIC_API:
        _module_globals[_name] = _info_member.value
        _exported_names.append(_name)

# AuthType enum is exported as a class only (not individual members)
# to avoid polluting the namespace with generic names like DEFAULT

# SQLTypes is not an Enum, it's a regular class - don't iterate it

# Add special constant not in enum
SQL_WMETADATA: int = -99
_exported_names.append("SQL_WMETADATA")

# Define __all__ for controlled exports
__all__ = [
    # Enum classes themselves
    "ConstantsDDBC",
    "GetInfoConstants",
    "AuthType",
    "SQLTypes",
    # Helper function
    "get_info_constants",
    # All dynamically exported constants
    *_exported_names,
]

# Clean up temporary variables
del _module_globals, _exported_names, _name, _member, _info_member
