"""Internal asyncio pool wrapper backed by mssql-py-core."""

from types import TracebackType
from typing import Any, cast

from ._native import load_py_core
from .exception_translator import translate_py_core_exceptions


class _AsyncPool:
    """Thin wrapper over the loop-bound native async pool manager."""

    def __init__(
        self,
        *,
        acquire_timeout: int | float,
        cleanup_timeout: int | float,
        shutdown_timeout: int | float,
        max_size: int = 100,
        max_waiting: int | None = None,
        idle_timeout: int | float = 600,
    ) -> None:
        with translate_py_core_exceptions():
            py_core = load_py_core()
            native_type = getattr(py_core, "_AsyncPool", None)
            if native_type is None:
                raise ImportError(
                    "The installed mssql-python-rs dependency does not provide _AsyncPool; "
                    "install a version with async pooling support."
                )
            self._native_pool = native_type(
                acquire_timeout=acquire_timeout,
                cleanup_timeout=cleanup_timeout,
                shutdown_timeout=shutdown_timeout,
                max_size=max_size,
                max_waiting=max_waiting,
                idle_timeout=idle_timeout,
            )
        self._acquire_timeout = float(acquire_timeout)

    def enable(self) -> None:
        """Enable admission using the pool's existing configuration."""
        with translate_py_core_exceptions():
            self._native_pool.enable()

    def disable(self) -> None:
        """Stop pooled admission without revoking checked-out connections."""
        with translate_py_core_exceptions():
            self._native_pool.disable()

    async def aclose(self) -> None:
        """Permanently stop admission and wait for owned work to settle."""
        with translate_py_core_exceptions():
            await self._native_pool.aclose()

    async def __aenter__(self) -> "_AsyncPool":
        with translate_py_core_exceptions():
            await self._native_pool.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool | None:
        with translate_py_core_exceptions():
            return cast(
                bool | None,
                await self._native_pool.__aexit__(exc_type, exc_value, traceback),
            )

    @property
    def _native(self) -> Any:
        return self._native_pool
