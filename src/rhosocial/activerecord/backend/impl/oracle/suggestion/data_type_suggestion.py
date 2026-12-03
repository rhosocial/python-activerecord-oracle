# src/rhosocial/activerecord/backend/impl/oracle/suggestion/data_type_suggestion.py
"""Oracle's suggested data types: what a bare field is declared as here.

The table itself is data and stays in the compatibility module
``.data_type_suggestions``; it is read lazily inside the method so this module
never imports that module at import time (the compatibility module re-exports
this class, and a module-level import would close the cycle).

See that module's docstring for the server facts behind every entry.
"""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion.definitions import (
    DataTypeSuggestion,
)

__all__ = ["OracleDataTypeSuggestionMixin"]


class OracleDataTypeSuggestionMixin:
    """Oracle's answer to "what declaration does a bare field get here"."""

    def suggest_data_types(self) -> DataTypeSuggestion:
        """The declaration suggested for each framework-modelled type.

        Returns:
            A fresh copy of the table, so a caller mutating the answer cannot
            reach the table every later resolution reads.
        """
        from .data_type_suggestions import ORACLE_DATA_TYPE_SUGGESTIONS

        return DataTypeSuggestion(table=dict(ORACLE_DATA_TYPE_SUGGESTIONS))
