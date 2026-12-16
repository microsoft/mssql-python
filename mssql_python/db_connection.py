"""
Copyright (c) Microsoft Corporation.
Licensed under the MIT license.
This module provides a way to create a new connection object to interact with the database.
"""

from typing import Any, Dict, Optional, Union

from mssql_python.connection import Connection as Connection, TokenProvider
from mssql_python.retry import RetryPolicy


def connect(
    connection_str: str = "",
    autocommit: bool = False,
    attrs_before: Optional[Dict[int, Union[int, str, bytes]]] = None,
    timeout: int = 0,
    native_uuid: Optional[bool] = None,
    token_provider: Optional[TokenProvider] = None,
    retry_policy: Optional[RetryPolicy] = None,
    **kwargs: Any,
) -> Connection:
    """
    Constructor for creating a connection to the database.

    Args:
        connection_str (str): The connection string to connect to.
        autocommit (bool): If True, causes a commit to be performed after each SQL statement.
        attrs_before (dict, optional): A dictionary of connection attributes to set before
                                      connecting.
            Registered application identity is release-gated until a qualified ODBC runtime
            is published and pinned; explicit ``SQL_COPT_SS_REGISTERED_APPLICATION`` values
            currently raise ``NotSupportedError``. Once enabled, the default is
            ``SQL_REGISTERED_APPLICATION_PYTHON`` and explicit IDs from 0 through 65535
            override it.
        timeout (int): Login (connection-attempt) timeout in seconds. 0 (default)
            uses the driver default. This bounds the login/network handshake (via
            SQL_ATTR_LOGIN_TIMEOUT), not query execution — it is distinct from the
            ``Connection.timeout`` property, which is the per-statement query
            timeout. If both ``timeout`` and ``attrs_before[SQL_ATTR_LOGIN_TIMEOUT]``
            are supplied, the explicit ``attrs_before`` value takes precedence.
        native_uuid (bool, optional): Controls whether UNIQUEIDENTIFIER columns return
            uuid.UUID objects (True) or str (False) for this connection.
            - True: UNIQUEIDENTIFIER columns return uuid.UUID objects.
            - False: UNIQUEIDENTIFIER columns return str (pyodbc-compatible).
            - None (default): Uses the module-level ``mssql_python.native_uuid`` setting (True).

            This per-connection override is useful for migration from pyodbc:
            connections that need string UUIDs can pass native_uuid=False, while the default (True)
            returns native uuid.UUID objects.
        token_provider (object, optional): A token provider for Microsoft Entra ID
            authentication. This must be any object with a ``.get_token(scope)`` method that
            returns an object with a ``.token`` attribute containing a raw JWT string — for
            example, any ``azure-identity`` credential class such as
            ``DefaultAzureCredential``, ``AzureCliCredential``, ``ManagedIdentityCredential``,
            ``CertificateCredential``, etc.

            When provided, the driver calls ``token_provider.get_token()`` to acquire an
            access token for SQL Server, bypassing the built-in credential map.
            Cannot be combined with ``Authentication=`` in the connection string.

            For environment-portable code, prefer ``Authentication=ActiveDirectoryDefault``
            in the connection string — ``DefaultAzureCredential`` automatically picks the
            right credential per environment (CLI on dev, Managed Identity in prod).
            Use ``token_provider=`` only when you need explicit control over token
            acquisition (e.g., excluding specific providers, using a credential not in
            the built-in map, or passing custom options to the credential constructor).

            Example::

                from azure.identity import AzureCliCredential
                conn = mssql_python.connect("Server=s;Database=d",
                                            token_provider=AzureCliCredential())

            Note: the token scope is fixed to the Azure **commercial** cloud
            (``https://database.windows.net/.default``). Sovereign clouds (Azure US
            Government, Azure China, Azure Germany) are **out of scope** — acquire the token
            yourself and pass it via ``attrs_before[SQL_COPT_SS_ACCESS_TOKEN]`` instead.
        retry_policy (RetryPolicy, optional): Policy for retrying the connection attempt when
            it fails with a transient SQLSTATE such as a login timeout or a lost link, or a
            supported Azure SQL native error (10928, 10929, 40197, 40501, 40613, 49918,
            49919, 49920) from structured diagnostics. None
            (default) makes a single attempt, exactly as before. See ``RetryPolicy`` for the
            settings and ``mssql_python.retry.DEFAULT_RETRIABLE_SQLSTATES`` for the codes
            retried by default. A custom ``retriable_sqlstates`` set replaces the defaults,
            including disabling the native-error fallback. These Azure native errors are never
            replayed on the same connection, even if a custom set lists their SQLSTATE;
            applications must establish a fresh connection and ensure recovery is safe.
            The policy covers the connect only; statement retry needs its
            own policy, passed to ``Connection.cursor()`` or to a single ``Cursor.execute()``
            call.

            Example::

                policy = mssql_python.RetryPolicy(max_attempts=5, base_delay=0.5)
                conn = mssql_python.connect("Server=s;Database=d", retry_policy=policy)
    Keyword Args:
        **kwargs: Additional key/value pairs for the connection string.
    Below attributes are not implemented in the internal driver:
    - encoding (str): The encoding for the connection string.
    - ansi (bool): If True, indicates the driver does not support Unicode.

    Returns:
        Connection: A new connection object to interact with the database.

    Raises:
        DatabaseError: If there is an error while trying to connect to the database.
        InterfaceError: If there is an error related to the database interface.
        TypeError: If ``retry_policy`` is neither None nor a ``RetryPolicy``.

    This function provides a way to create a new connection object, which can then
    be used to perform database operations such as executing queries, committing
    transactions, and closing the connection.
    """
    conn = Connection(
        connection_str,
        autocommit=autocommit,
        attrs_before=attrs_before,
        timeout=timeout,
        native_uuid=native_uuid,
        token_provider=token_provider,
        retry_policy=retry_policy,
        **kwargs,
    )
    return conn
