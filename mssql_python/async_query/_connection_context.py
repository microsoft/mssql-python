"""Build the internal py-core context for asynchronous connections."""

from typing import Any

from ..connection_string_parser import _ConnectionStringParser
from ..exceptions import InterfaceError, NotSupportedError
from ..helpers import _resolve_app_name, connstr_to_pycore_params


def build_async_connection_context(connection_str: str, timeout: int) -> dict[str, Any]:
    """Parse and validate a public connection string for py-core."""
    return async_connection_context_from_params(
        parse_async_connection_string(connection_str, timeout), timeout
    )


def parse_async_connection_string(connection_str: str, timeout: int) -> dict[str, str]:
    """Validate the connect arguments and parse a public connection string."""
    if not isinstance(connection_str, str):
        raise TypeError("connection_str must be a string")
    if "\x00" in connection_str:
        raise InterfaceError(
            driver_error="Connection string must not contain a NUL (\\x00) character.",
            ddbc_error="Embedded NUL in connection string.",
        )
    if isinstance(timeout, bool) or not isinstance(timeout, int):
        raise TypeError("Login timeout must be an integer")
    if timeout < 0:
        raise ValueError("Login timeout cannot be negative")

    parser = _ConnectionStringParser(validate_keywords=True)
    params = parser._parse(connection_str)
    if not any(params.get(key) for key in ("server", "addr", "address")):
        raise ValueError("SERVER parameter is required in connection string")
    return params


def async_connection_context_from_params(params: dict[str, str], timeout: int) -> dict[str, Any]:
    """Validate parsed connection parameters and translate them for py-core."""
    authentication = params.get("authentication", "").strip()
    if authentication and authentication.lower() not in {
        "sqlpassword",
        "activedirectorydefault",
        "activedirectorymsi",
        "activedirectorymanagedidentity",
        "activedirectoryserviceprincipal",
    }:
        raise NotSupportedError(
            f"Authentication mode '{authentication}' is not supported for async queries",
            "Use SqlPassword, Trusted_Connection, or a supported async Entra authentication mode",
        )

    context = connstr_to_pycore_params(params, strict=True)
    if "authentication" in context:
        context["authentication"] = (
            "ActiveDirectoryMSI"
            if authentication.lower() == "activedirectorymanagedidentity"
            else authentication
        )
    context["application_name"] = _resolve_app_name(context.get("application_name"))
    if timeout > 0:
        context["connect_timeout"] = timeout
    return context
