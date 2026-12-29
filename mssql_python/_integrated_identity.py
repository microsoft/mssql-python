"""Read the OS identity used by integrated authentication, for pool keying.

Integrated logins (``Trusted_Connection=Yes`` or the driver-native
``Authentication=ActiveDirectoryIntegrated``) authenticate as the calling
thread's Windows identity or the default Kerberos credential cache, not as
anything in the connection string. The pool key must therefore include that
identity, or two identities using one connection string share pooled sessions.
The returned value is a hash, so SIDs, principals and cache paths never appear
in the pool key or in logs.
"""

import ctypes
import ctypes.util
import functools
import sys
from typing import Optional


def integrated_identity_key() -> Optional[str]:
    """Return a hashed identity for the current integrated login, or None."""
    try:
        identity = _windows_identity() if sys.platform == "win32" else _kerberos_identity()
    except Exception:  # pylint: disable=broad-exception-caught
        identity = None
    if not identity:
        return None
    import hashlib  # pylint: disable=import-outside-toplevel

    return hashlib.sha256(identity.encode("utf-8")).hexdigest()


@functools.lru_cache(maxsize=None)
def _load_krb5() -> Optional[ctypes.CDLL]:
    """Load libkrb5 once; find_library can spawn ldconfig, too slow per connect."""
    for name in (ctypes.util.find_library("krb5"), "libkrb5.so.3", "libkrb5.dylib"):
        if not name:
            continue
        try:
            lib = ctypes.CDLL(name)
            for func in (
                "krb5_init_context",
                "krb5_cc_default",
                "krb5_cc_get_full_name",
                "krb5_cc_get_principal",
                "krb5_unparse_name",
            ):
                getattr(lib, func).restype = ctypes.c_int32
            lib.krb5_cc_get_type.restype = ctypes.c_char_p
            lib.krb5_cc_support_switch.restype = ctypes.c_uint
        except (OSError, AttributeError):
            continue
        return lib
    return None


def _kerberos_identity() -> Optional[str]:
    """Default credential cache principal and full name, as GSSAPI would use them.

    Collection caches (DIR:, KCM:, KEYRING:, API:) are refused: GSSAPI can pick
    another cache in the collection for the target service, so the default
    cache would not identify the credentials the driver actually uses.
    """
    lib = _load_krb5()
    if lib is None:
        return None

    context = ctypes.c_void_p()
    if lib.krb5_init_context(ctypes.byref(context)) != 0:
        return None
    cache = ctypes.c_void_p()
    principal = ctypes.c_void_p()
    try:
        if lib.krb5_cc_default(context, ctypes.byref(cache)) != 0:
            return None
        cache_type = lib.krb5_cc_get_type(context, cache)
        if not cache_type or lib.krb5_cc_support_switch(context, cache_type):
            return None
        full_name = ctypes.c_char_p()
        if lib.krb5_cc_get_full_name(context, cache, ctypes.byref(full_name)) != 0:
            return None
        try:
            cache_name = full_name.value
        finally:
            lib.krb5_free_string(context, full_name)
        if lib.krb5_cc_get_principal(context, cache, ctypes.byref(principal)) != 0:
            return None
        unparsed = ctypes.c_char_p()
        if lib.krb5_unparse_name(context, principal, ctypes.byref(unparsed)) != 0:
            return None
        try:
            principal_name = unparsed.value
        finally:
            lib.krb5_free_unparsed_name(context, unparsed)
        if not cache_name or not principal_name:
            return None
        return "krb:" + principal_name.decode("utf-8") + "\x00" + cache_name.decode("utf-8")
    finally:
        if principal.value:
            lib.krb5_free_principal(context, principal)
        if cache.value:
            lib.krb5_cc_close(context, cache)
        lib.krb5_free_context(context)


def _windows_identity() -> Optional[str]:
    """User SID and logon session of the thread token, or the process token."""
    from ctypes import wintypes  # pylint: disable=import-outside-toplevel

    # Windows-only ctypes APIs, looked up at call time so type checks pass elsewhere.
    win_dll = getattr(ctypes, "WinDLL")
    get_last_error = getattr(ctypes, "get_last_error")
    advapi32 = win_dll("advapi32", use_last_error=True)
    kernel32 = win_dll("kernel32", use_last_error=True)
    token_query = 0x0008
    token_user, token_statistics = 1, 10
    error_no_token = 1008

    advapi32.OpenThreadToken.argtypes = [
        wintypes.HANDLE,
        wintypes.DWORD,
        wintypes.BOOL,
        ctypes.POINTER(wintypes.HANDLE),
    ]
    advapi32.OpenProcessToken.argtypes = [
        wintypes.HANDLE,
        wintypes.DWORD,
        ctypes.POINTER(wintypes.HANDLE),
    ]
    advapi32.GetTokenInformation.argtypes = [
        wintypes.HANDLE,
        ctypes.c_int,
        ctypes.c_void_p,
        wintypes.DWORD,
        ctypes.POINTER(wintypes.DWORD),
    ]
    advapi32.ConvertSidToStringSidW.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(wintypes.LPWSTR),
    ]
    kernel32.GetCurrentThread.restype = wintypes.HANDLE
    kernel32.GetCurrentProcess.restype = wintypes.HANDLE

    token = wintypes.HANDLE()
    if not advapi32.OpenThreadToken(
        kernel32.GetCurrentThread(), token_query, True, ctypes.byref(token)
    ):
        # Only ERROR_NO_TOKEN proves the thread is not impersonating; any other
        # failure could hide an impersonation token SSPI would still use.
        if get_last_error() != error_no_token:
            return None
        if not advapi32.OpenProcessToken(
            kernel32.GetCurrentProcess(), token_query, ctypes.byref(token)
        ):
            return None
    try:
        size = wintypes.DWORD()
        advapi32.GetTokenInformation(token, token_user, None, 0, ctypes.byref(size))
        if not size.value:
            return None
        user = ctypes.create_string_buffer(size.value)
        if not advapi32.GetTokenInformation(token, token_user, user, size, ctypes.byref(size)):
            return None
        sid_pointer = ctypes.cast(user, ctypes.POINTER(ctypes.c_void_p))[0]
        sid_text = wintypes.LPWSTR()
        if not advapi32.ConvertSidToStringSidW(sid_pointer, ctypes.byref(sid_text)):
            return None
        try:
            sid = sid_text.value
        finally:
            kernel32.LocalFree(sid_text)

        # TOKEN_STATISTICS starts with TokenId (LUID) then AuthenticationId (LUID).
        statistics = ctypes.create_string_buffer(64)
        if not advapi32.GetTokenInformation(
            token, token_statistics, statistics, 64, ctypes.byref(size)
        ):
            return None
        logon_session = int.from_bytes(statistics.raw[8:16], "little")
        return f"win:{sid}\x00{logon_session:x}"
    finally:
        kernel32.CloseHandle(token)
