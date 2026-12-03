# src/rhosocial/activerecord/backend/impl/oracle/suggestion/specific_column_type_suggestion.py
"""Oracle's answer for its own value classes' column classes.

The table itself is data and stays in
``rhosocial.activerecord.backend.impl.oracle.mixins.column_type``; it is read
lazily inside the method so this module never imports the mixin package at
import time (that would close a cycle through ``oracle.mixins``).
"""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion.definitions import (
    SpecificColumnTypeSuggestion,
)

__all__ = ["OracleSpecificColumnTypeSuggestionMixin"]


class OracleSpecificColumnTypeSuggestionMixin:
    """This server's own value classes -> their column classes."""

    def suggest_specific_column_types(self) -> SpecificColumnTypeSuggestion:
        """This server's own value classes -> their column classes.

        A field annotated with an Oracle value class (``SDOGeometry``,
        ``OracleXMLType``, ``OracleRowID`` ...) resolves without a declaration.
        ``OracleVector`` is gated on 23ai exactly as its adapter is: below that
        server there is no value class to carry, so the entry is absent rather
        than pointing at a class for a type the server does not have.
        """
        from ..mixins.column_type import ORACLE_SPECIFIC_COLUMN_TYPES
        from ..type_values import OracleVector

        table = dict(ORACLE_SPECIFIC_COLUMN_TYPES)
        version = self.version_or_none
        if version is None or tuple(version) < (23, 0, 0):
            table.pop(OracleVector, None)
        return SpecificColumnTypeSuggestion(table=table)
