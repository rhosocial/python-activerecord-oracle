# src/rhosocial/activerecord/backend/impl/oracle/suggestion/specific_data_type_suggestion.py
"""Oracle's suggested declarations for its own value classes.

The table itself is data and stays in the compatibility module
``.data_type_suggestions``; it is read lazily inside the method so this module
never imports that module at import time (the compatibility module re-exports
this class, and a module-level import would close the cycle).
"""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion.definitions import (
    SpecificDataTypeSuggestion,
)

__all__ = ["OracleSpecificDataTypeSuggestionMixin"]


class OracleSpecificDataTypeSuggestionMixin:
    """Oracle's declarations for the value classes it models itself."""

    def suggest_specific_data_types(self) -> SpecificDataTypeSuggestion:
        """Declarations for Oracle's own value classes.

        ``OracleVector`` is gated on 23ai exactly as its adapter is: below that
        server there is no value class to carry, so the entry is absent rather
        than pointing at a declaration for a type the server does not have.
        """
        from ..type_values import OracleVector
        from .data_type_suggestions import ORACLE_SPECIFIC_DATA_TYPE_SUGGESTIONS

        table = dict(ORACLE_SPECIFIC_DATA_TYPE_SUGGESTIONS)
        # `VECTOR` exists on 23ai and later only, and the adapter that carries
        # the value is registered on the same condition. An unadapted dialect,
        # or one on an older server, therefore has no adapter for it -- and a
        # suggestion without an adapter builds a column nothing can write.
        version = self.version_or_none
        if version is None or tuple(version) < (23, 0, 0):
            table.pop(OracleVector, None)
        return SpecificDataTypeSuggestion(table=table)
