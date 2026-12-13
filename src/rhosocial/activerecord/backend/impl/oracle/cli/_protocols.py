# src/rhosocial/activerecord/backend/impl/oracle/cli/_protocols.py
"""Typed shapes the CLI reads from objects it is handed.

The CLI is driven with real backends and, in the offline tests, with small
stand-ins. These protocols name the members each caller actually reads, so a
branch is an ``isinstance`` fact rather than an attribute probe by spelling.
"""

from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class DialectHolder(Protocol):
    """A backend-shaped object that carries a dialect."""

    @property
    def dialect(self) -> Any: ...


@runtime_checkable
class ModelDump(Protocol):
    """A value that serializes itself through ``model_dump``."""

    def model_dump(self, **kwargs: Any) -> Any: ...


@runtime_checkable
class TablespaceLister(Protocol):
    """An introspector that can list tablespaces."""

    def list_tablespaces(self) -> Any: ...
