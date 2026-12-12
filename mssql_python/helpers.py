"""
Copyright (c) Microsoft Corporation.
Licensed under the MIT license.
This module provides helper functions for the mssql_python package.
"""

import re
import threading
import locale
from typing import Any, Mapping, Union, Tuple, Optional
from mssql_python import ddbc_bindings
from mssql_python.exceptions import raise_exception
from mssql_python.logging import logger
from mssql_python.constants import ConstantsDDBC, _DEFAULT_APP_NAME, _MAX_APP_NAME_LENGTH

# normalize_architecture import removed as it's unused


def check_error(handle_type: int, handle: Any, ret: int) -> None:
    """
    Check for errors and raise an exception if an error is found.

    Args:
        handle_type: The type of the handle (e.g., SQL_HANDLE_ENV, SQL_HANDLE_DBC).
        handle: The SqlHandle object associated with the operation.
        ret: The return code from the DDBC function call.

    Raises:
        RuntimeError: If an error is found.
    """
    if ret < 0:
        logger.debug(
            "check_error: Error detected - handle_type=%d, return_code=%d", handle_type, ret
        )
        error_info = ddbc_bindings.DDBCSQLCheckError(handle_type, handle, ret)
        logger.error("Error: %s", error_info.ddbcErrorMsg)
        logger.debug("check_error: SQL state=%s", error_info.sqlState)
        raise_exception(
            error_info.sqlState, error_info.ddbcErrorMsg, native_error=error_info.nativeError
        )


def sanitize_connection_string(conn_str: str) -> str:
    """
    Sanitize the connection string by removing sensitive information.

    Delegates to the parser-based implementation in connection_string_parser
    which correctly handles ODBC braced values (e.g. PWD={Top;Secret}).

    Args:
        conn_str (str): The connection string to sanitize.
    Returns:
        str: The sanitized connection string.
    """
    from mssql_python.connection_string_parser import (
        sanitize_connection_string as _sanitize,
    )

    return _sanitize(conn_str)


def sanitize_user_input(user_input: str, max_length: int = 50) -> str:
    """
    Sanitize user input for safe logging by removing control characters,
    limiting length, and ensuring safe characters only.

    Args:
        user_input (str): The user input to sanitize.
        max_length (int): Maximum length of the sanitized output.

    Returns:
        str: The sanitized string safe for logging.
    """
    logger.debug(
        "sanitize_user_input: Sanitizing input (type=%s, length=%d)",
        type(user_input).__name__,
        len(user_input) if isinstance(user_input, str) else 0,
    )
    if not isinstance(user_input, str):
        logger.debug("sanitize_user_input: Non-string input detected")
        return "<non-string>"

    # Remove control characters and non-printable characters
    # Allow alphanumeric, dash, underscore, and dot (common in encoding names)
    sanitized = re.sub(r"[^\w\-\.]", "", user_input)

    # Limit length to prevent log flooding
    was_truncated = False
    if len(sanitized) > max_length:
        sanitized = sanitized[:max_length] + "..."
        was_truncated = True

    # Return placeholder if nothing remains after sanitization
    result = sanitized if sanitized else "<invalid>"
    logger.debug(
        "sanitize_user_input: Result length=%d, truncated=%s", len(result), str(was_truncated)
    )
    return result


def validate_attribute_value(
    attribute: Union[int, str],
    value: Union[int, str, bytes, bytearray],
    is_connected: bool = True,
    sanitize_logs: bool = True,
    max_log_length: int = 50,
) -> Tuple[bool, Optional[str], str, str]:
    """
    Validates attribute and value pairs for connection attributes.

    Performs basic type checking and validation of ODBC connection attributes.

    Args:
        attribute (int): The connection attribute to validate (SQL_ATTR_*)
        value: The value to set for the attribute (int, str, bytes, or bytearray)
        is_connected (bool): Whether the connection is already established
        sanitize_logs (bool): Whether to include sanitized versions for logging
        max_log_length (int): Maximum length of sanitized output for logging

    Returns:
        tuple: (is_valid, error_message, sanitized_attribute, sanitized_value)
    """
    logger.debug(
        "validate_attribute_value: Validating attribute=%s, value_type=%s, is_connected=%s",
        str(attribute),
        type(value).__name__,
        str(is_connected),
    )

    # Sanitize a value for logging
    def _sanitize_for_logging(input_val: Any, max_length: int = max_log_length) -> str:
        if not isinstance(input_val, str):
            try:
                input_val = str(input_val)
            except (TypeError, ValueError):
                return "<non-string>"

        # Allow alphanumeric, dash, underscore, and dot
        sanitized = re.sub(r"[^\w\-\.]", "", input_val)

        # Limit length
        if len(sanitized) > max_length:
            sanitized = sanitized[:max_length] + "..."

        return sanitized if sanitized else "<invalid>"

    # Create sanitized versions for logging
    sanitized_attr = _sanitize_for_logging(attribute) if sanitize_logs else str(attribute)
    sanitized_val = _sanitize_for_logging(value) if sanitize_logs else str(value)

    # Basic attribute validation - must be an integer
    if not isinstance(attribute, int):
        logger.debug(
            "validate_attribute_value: Attribute not an integer - type=%s", type(attribute).__name__
        )
        return (
            False,
            f"Attribute must be an integer, got {type(attribute).__name__}",
            sanitized_attr,
            sanitized_val,
        )

    # Define driver-level attributes that are supported
    supported_attributes = [
        ConstantsDDBC.SQL_ATTR_ACCESS_MODE.value,
        ConstantsDDBC.SQL_ATTR_CONNECTION_TIMEOUT.value,
        ConstantsDDBC.SQL_ATTR_CURRENT_CATALOG.value,
        ConstantsDDBC.SQL_ATTR_LOGIN_TIMEOUT.value,
        ConstantsDDBC.SQL_ATTR_PACKET_SIZE.value,
        ConstantsDDBC.SQL_ATTR_TXN_ISOLATION.value,
        ConstantsDDBC.SQL_COPT_SS_REGISTERED_APPLICATION.value,
    ]

    # Check if attribute is supported
    if attribute not in supported_attributes:
        logger.debug("validate_attribute_value: Unsupported attribute - attr=%d", attribute)
        return (
            False,
            f"Unsupported attribute: {attribute}",
            sanitized_attr,
            sanitized_val,
        )

    # Check timing constraints for these specific attributes
    before_only_attributes = [
        ConstantsDDBC.SQL_ATTR_LOGIN_TIMEOUT.value,
        ConstantsDDBC.SQL_ATTR_PACKET_SIZE.value,
        ConstantsDDBC.SQL_COPT_SS_REGISTERED_APPLICATION.value,
    ]

    # Check if attribute can be set at the current connection state
    if is_connected and attribute in before_only_attributes:
        logger.debug(
            "validate_attribute_value: Timing violation - attr=%d cannot be set after connection",
            attribute,
        )
        return (
            False,
            (
                f"Attribute {attribute} must be set before connection establishment. "
                "Use the attrs_before parameter when creating the connection."
            ),
            sanitized_attr,
            sanitized_val,
        )

    # Basic value type validation
    if isinstance(value, int):
        # For integer values, check if negative (login timeout can be -1 for default)
        if value < 0 and attribute != ConstantsDDBC.SQL_ATTR_LOGIN_TIMEOUT.value:
            return (
                False,
                f"Integer value cannot be negative: {value}",
                sanitized_attr,
                sanitized_val,
            )

    elif isinstance(value, str):
        # Basic string length check
        max_string_size = 8192  # 8KB maximum
        if len(value) > max_string_size:
            return (
                False,
                f"String value too large: {len(value)} bytes (max {max_string_size})",
                sanitized_attr,
                sanitized_val,
            )

    elif isinstance(value, (bytes, bytearray)):
        # Basic binary length check
        max_binary_size = 32768  # 32KB maximum
        if len(value) > max_binary_size:
            return (
                False,
                f"Binary value too large: {len(value)} bytes (max {max_binary_size})",
                sanitized_attr,
                sanitized_val,
            )

    else:
        # Reject unsupported value types
        return (
            False,
            f"Unsupported attribute value type: {type(value).__name__}",
            sanitized_attr,
            sanitized_val,
        )

    # All basic validations passed
    logger.debug(
        "validate_attribute_value: Validation passed - attr=%d, value_type=%s",
        attribute,
        type(value).__name__,
    )
    return True, None, sanitized_attr, sanitized_val


def _resolve_app_name(user_app_name: object) -> str:
    """Resolve a raw application name once, before transport serialization."""
    if user_app_name is None:
        return _DEFAULT_APP_NAME
    if not isinstance(user_app_name, str):
        raise TypeError("Application name must be a string")
    if not user_app_name:
        raise ValueError("Application name must not be empty")

    app_name = f"{_DEFAULT_APP_NAME}|{user_app_name}"
    try:
        length = len(app_name.encode("utf-16-le")) // 2
    except UnicodeEncodeError:
        raise ValueError("Application name must contain valid Unicode") from None
    if length > _MAX_APP_NAME_LENGTH:
        suffix_limit = _MAX_APP_NAME_LENGTH - len(_DEFAULT_APP_NAME) - 1
        raise ValueError(
            f"Application name exceeds {_MAX_APP_NAME_LENGTH} UTF-16 code units "
            f"including the driver prefix (provided: {length}). "
            f"The user-supplied name may contain at most {suffix_limit} UTF-16 code units."
        )
    return app_name


_PYCORE_CONNECTION_KEY_MAP = {
    "app": "application_name",
    "application name": "application_name",
    "uid": "user_name",
    "pwd": "password",
    "trusted_connection": "trusted_connection",
    "authentication": "authentication",
    "server": "server",
    "addr": "server",
    "address": "server",
    "database": "database",
    "applicationintent": "application_intent",
    "encrypt": "encryption",
    "trustservercertificate": "trust_server_certificate",
    "trust_server_certificate": "trust_server_certificate",
    "hostnameincertificate": "host_name_in_certificate",
    "servercertificate": "server_certificate",
    "serverspn": "server_spn",
    "multisubnetfailover": "multi_subnet_failover",
    "ipaddresspreference": "ip_address_preference",
    "keepalive": "keep_alive",
    "keepaliveinterval": "keep_alive_interval",
    "packetsize": "packet_size",
    "packet size": "packet_size",
    "connectretrycount": "connect_retry_count",
    "connectretryinterval": "connect_retry_interval",
}

_PYCORE_INTEGER_KEYS = {
    "packet_size",
    "connect_retry_count",
    "connect_retry_interval",
    "keep_alive",
    "keep_alive_interval",
}

_PYCORE_STRICT_INTEGER_RANGES = {
    "connect_retry_count": (0, 255),
    "connect_retry_interval": (1, 60),
    "keep_alive": (0, 2**32 - 1),
    "keep_alive_interval": (0, 2**32 - 1),
}

_PYCORE_SECONDS_TO_MILLISECONDS_KEYS = {
    "keep_alive",
    "keep_alive_interval",
}

_PYCORE_UINT32_MAX = 2**32 - 1


def connstr_to_pycore_params(
    params: Mapping[str, str | int | None], *, strict: bool = False
) -> dict[str, str | int]:
    """Translate parsed ODBC connection-string parameters for mssql-py-core.

    Used by async connection setup and by bulk copy when it opens a separate
    mssql-py-core connection. Keys are mapped to py-core's snake_case format,
    numeric strings are converted to integers, and synonym precedence is
    preserved.

    Unsupported keys and invalid integers are dropped by default. When
    ``strict`` is enabled, they raise ``ValueError`` instead.
    """
    # Only keys listed below are forwarded to py-core.
    # Forward APP unchanged: async resolves it next; bulk copy inherits the parent's name.
    # Unknown/reserved keys (workstationid, language, connect_timeout,
    # mars_connection) are silently dropped here.  In the normal connect()
    # path the parser validates keywords first (validate_keywords=True),
    # but bulkcopy parses with validation off, so this mapping is the
    # authoritative filter in that path.
    pycore_params: dict[str, str | int] = {}
    seen_pycore_keys = set()

    for connstr_key, raw_value in params.items():
        pycore_key = _PYCORE_CONNECTION_KEY_MAP.get(connstr_key)
        if pycore_key is None or raw_value is None:
            continue

        # First-wins: match ODBC behaviour — first synonym in the
        # connection string takes precedence (e.g. Addr before Server).
        if pycore_key in seen_pycore_keys:
            continue
        seen_pycore_keys.add(pycore_key)

        # ODBC values are always strings; py-core expects native types for int keys.
        # Boolean params (trust_server_certificate, multi_subnet_failover) are passed
        # as strings — all Yes/No validation is in connection.rs for single-location
        # consistency with Encrypt, ApplicationIntent, IPAddressPreference, etc.
        if pycore_key in _PYCORE_INTEGER_KEYS:
            # Numeric params (timeouts, packet size, etc.) — skip on bad input
            try:
                value = int(raw_value)
            except (ValueError, TypeError):
                if strict:
                    raise ValueError(
                        f"Connection parameter '{connstr_key}' must be an integer"
                    ) from None
                continue

            if strict and pycore_key in _PYCORE_STRICT_INTEGER_RANGES:
                minimum, maximum = _PYCORE_STRICT_INTEGER_RANGES[pycore_key]
                if not minimum <= value <= maximum:
                    raise ValueError(
                        f"Connection parameter '{connstr_key}' must be between "
                        f"{minimum} and {maximum}"
                    )

            if pycore_key in _PYCORE_SECONDS_TO_MILLISECONDS_KEYS:
                value = min(value * 1000, _PYCORE_UINT32_MAX)

            pycore_params[pycore_key] = value
        else:
            # String params (server, database, encryption, etc.) — pass through
            pycore_params[pycore_key] = raw_value

    if strict:
        unsupported = sorted(set(params) - set(_PYCORE_CONNECTION_KEY_MAP))
        if unsupported:
            names = ", ".join(unsupported)
            raise ValueError(
                f"Connection parameters are not supported for mssql-py-core connections: {names}"
            )

    return pycore_params


# Settings functionality moved here to avoid circular imports

# Initialize the locale setting only once at module import time
# This avoids thread-safety issues with locale
_default_decimal_separator: str = "."
try:
    # Get the locale setting once during module initialization
    locale_separator = locale.localeconv()["decimal_point"]
    if locale_separator and len(locale_separator) == 1:
        _default_decimal_separator = locale_separator
except (AttributeError, KeyError, TypeError, ValueError):
    pass  # Keep the default "." if locale access fails


class Settings:
    """
    Settings class for mssql_python package configuration.

    This class holds global settings that affect the behavior of the package,
    including lowercase column names, decimal separator, and UUID handling.
    """

    def __init__(self) -> None:
        self.lowercase: bool = False
        # Use the pre-determined separator - no locale access here
        self.decimal_separator: str = _default_decimal_separator
        # Controls whether UNIQUEIDENTIFIER columns return uuid.UUID (True)
        # or str (False). Default True returns native uuid.UUID objects.
        # Set to False to return str for pyodbc-compatible migration.
        self.native_uuid: bool = True


# Global settings instance
_settings: Settings = Settings()
_settings_lock: threading.Lock = threading.Lock()


def get_settings() -> Settings:
    """Return the global settings object"""
    with _settings_lock:
        return _settings
