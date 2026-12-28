"""Build the internal py-core context for asynchronous connections."""

from collections.abc import Mapping
from typing import Any, Optional

from ..connection_string_parser import _ConnectionStringParser
from ..constants import ConstantsDDBC
from ..exceptions import InterfaceError, NotSupportedError, OperationalError
from ..helpers import _resolve_app_name, connstr_to_pycore_params

_SQL_COPT_SS_ACCESS_TOKEN = ConstantsDDBC.SQL_COPT_SS_ACCESS_TOKEN.value
_ACCESS_TOKEN_LENGTH_HEADER_SIZE = 4
_SQLINTEGER_MAX = 2**31 - 1


def build_async_connection_context(
    connection_str: str, timeout: int, *, access_token_supplied: bool = False
) -> dict[str, Any]:
    """Parse and validate a public connection string for py-core."""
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

    authentication = params.get("authentication", "").strip()
    if authentication and access_token_supplied:
        # Any Authentication conflicts with a raw token, including unsupported modes.
        raise _access_token_conflict(["Authentication"])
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


def decode_access_token_attrs(attrs_before: Optional[Mapping[Any, Any]]) -> Optional[str]:
    """Decode the only async ``attrs_before`` entry into py-core's plain token.

    The value follows the sync ``attrs_before[SQL_COPT_SS_ACCESS_TOKEN]``
    contract: ``bytes`` or ``bytearray`` holding a four-byte little-endian
    payload length followed by the UTF-16LE token, validated with the same rules
    as the sync native layer. It is frozen and decoded exactly once here; py-core
    receives only the token string it re-encodes for TDS. Errors never include
    the token.
    """
    if attrs_before is None:
        return None
    if not isinstance(attrs_before, Mapping):
        raise InterfaceError(
            driver_error="attrs_before must be a dict or None.",
            ddbc_error="Invalid attrs_before argument.",
        )
    token: Any = None
    for key in attrs_before:
        if isinstance(key, bool) or not isinstance(key, int) or key != _SQL_COPT_SS_ACCESS_TOKEN:
            raise InterfaceError(
                driver_error=(
                    "Async connections support only attrs_before[SQL_COPT_SS_ACCESS_TOKEN] "
                    f"({_SQL_COPT_SS_ACCESS_TOKEN}); other connection attributes are rejected."
                ),
                ddbc_error="Unsupported async connection attribute.",
            )
        token = attrs_before[key]
    if not attrs_before:
        return None
    if not isinstance(token, (bytes, bytearray)):
        raise InterfaceError(
            driver_error=(
                "SQL_COPT_SS_ACCESS_TOKEN must be supplied as bytes (the raw "
                f"[length][UTF-16LE token] struct), not {type(token).__name__}."
            ),
            ddbc_error="Non-binary access token attribute rejected.",
        )
    # Freeze a mutable bytearray once so validation and decoding read one value.
    structure = bytes(token)
    size = len(structure)
    if size < _ACCESS_TOKEN_LENGTH_HEADER_SIZE or size > _SQLINTEGER_MAX:
        raise OperationalError(
            driver_error=(
                "Invalid SQL_COPT_SS_ACCESS_TOKEN structure: expected a 4-byte length "
                "header and a payload that fits SQLINTEGER."
            ),
            ddbc_error="Malformed access token attribute rejected.",
        )
    length = int.from_bytes(structure[:_ACCESS_TOKEN_LENGTH_HEADER_SIZE], "little")
    if length == 0 or length % 2 != 0 or length != size - _ACCESS_TOKEN_LENGTH_HEADER_SIZE:
        raise OperationalError(
            driver_error=(
                "Invalid SQL_COPT_SS_ACCESS_TOKEN structure: the length header must "
                "match a non-empty, even-length token payload."
            ),
            ddbc_error="Malformed access token attribute rejected.",
        )
    decoded: Optional[str] = None
    try:
        decoded = structure[_ACCESS_TOKEN_LENGTH_HEADER_SIZE:].decode("utf-16-le")
    except UnicodeDecodeError:
        pass
    if decoded is None:
        # Raised outside the handler so no exception context retains the token bytes.
        raise OperationalError(
            driver_error=(
                "Invalid SQL_COPT_SS_ACCESS_TOKEN structure: the token payload must be "
                "valid UTF-16LE."
            ),
            ddbc_error="Malformed access token attribute rejected.",
        )
    return decoded


def reject_access_token_conflicts(
    context: Mapping[str, Any],
    *,
    token_provider: object,
    entra_tenant: Optional[str],
    managed_identity_tenant: Optional[str],
    managed_identity_principal_id: Optional[str],
) -> None:
    """Reject the sync raw-token conflicts before any native call or socket."""
    if token_provider is not None:
        raise InterfaceError(
            driver_error=(
                "Cannot specify both 'token_provider' parameter and "
                "attrs_before[SQL_COPT_SS_ACCESS_TOKEN]. Use one token source."
            ),
            ddbc_error="",
        )
    conflicts = [
        name
        for name, key in (
            ("Authentication", "authentication"),
            ("UID", "user_name"),
            ("PWD", "password"),
        )
        if context.get(key)
    ]
    if str(context.get("trusted_connection", "")).lower() == "yes":
        conflicts.append("Trusted_Connection")
    if entra_tenant is not None:
        conflicts.append("entra_tenant")
    if managed_identity_tenant is not None:
        conflicts.append("managed_identity_tenant")
    if managed_identity_principal_id is not None:
        conflicts.append("managed_identity_principal_id")
    if conflicts:
        raise _access_token_conflict(conflicts)


def _access_token_conflict(conflicts: list[str]) -> InterfaceError:
    return InterfaceError(
        driver_error=(
            "attrs_before[SQL_COPT_SS_ACCESS_TOKEN] cannot be combined with: "
            + ", ".join(conflicts)
            + "."
        ),
        ddbc_error="Conflicting authentication sources.",
    )
