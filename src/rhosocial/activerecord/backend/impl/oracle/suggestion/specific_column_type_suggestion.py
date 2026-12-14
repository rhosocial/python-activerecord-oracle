# src/rhosocial/activerecord/backend/impl/oracle/suggestion/specific_column_type_suggestion.py
"""Oracle's answer for its own value classes' column classes.

The table itself is data and stays in
``rhosocial.activerecord.backend.impl.oracle.mixins.column_type``; it is read
lazily inside the method so this module never imports the mixin package at
import time (that would close a cycle through ``oracle.mixins``).
"""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion.definitions.column_types import (
    ColumnTypeEntry,
    SpecificColumnTypeRequest,
    SpecificColumnTypeSuggestion,
)
from rhosocial.activerecord.backend.suggestion.definitions.type_suggestion import (
    type_property_reports,
)

__all__ = ["OracleSpecificColumnTypeSuggestionMixin"]

#: One immutable default: the request is frozen, so sharing it as a parameter
#: default is safe and the signature stays free of a call.
_DEFAULT_SPECIFIC_COLUMN_TYPE_REQUEST = SpecificColumnTypeRequest()


class OracleSpecificColumnTypeSuggestionMixin:
    """This server's own value classes -> their column classes."""

    def suggest_specific_column_types(
        self,
        request: SpecificColumnTypeRequest = _DEFAULT_SPECIFIC_COLUMN_TYPE_REQUEST,
    ) -> SpecificColumnTypeSuggestion:
        """This server's own value classes -> their column classes.

        A field annotated with an Oracle value class (``SDOGeometry``,
        ``OracleXMLType``, ``OracleRowID`` ...) resolves without a declaration.
        ``OracleVector`` is gated on 23ai exactly as its adapter is: below that
        server there is no value class to carry, so the entry is absent rather
        than pointing at a class for a type the server does not have.
        """
        from ..mixins.column_type import ORACLE_SPECIFIC_COLUMN_TYPES
        from ..type_values import OracleVector

        table = {
            python_type: ColumnTypeEntry.valued(column_class)
            for python_type, column_class in ORACLE_SPECIFIC_COLUMN_TYPES.items()
        }
        version = self.version_or_none
        if version is None or tuple(version) < (23, 0, 0):
            table.pop(OracleVector, None)
        reports = type_property_reports(request.requested, request.requested)
        return SpecificColumnTypeSuggestion.from_table(table, request, reports)
