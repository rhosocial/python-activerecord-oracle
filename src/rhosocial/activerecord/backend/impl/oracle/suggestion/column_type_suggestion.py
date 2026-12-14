# src/rhosocial/activerecord/backend/impl/oracle/suggestion/column_type_suggestion.py
"""Oracle's answer to "which column class does this annotation mean here".

The table itself is data and stays in
``rhosocial.activerecord.backend.impl.oracle.mixins.column_type``; it is read
lazily inside the method so this module never imports the mixin package at
import time (that would close a cycle through ``oracle.mixins``), exactly as
the SQLite counterpart does.

The specific half of the same answer lives in
:mod:`~....suggestion.specific_column_type_suggestion`; this mixin inherits it so
the dialect keeps one composed name.

The singular ``suggest_column_type()`` (one Python type -> one ``DataType``)
is retired: it was a second spelling of the plural table that took the version
as a parameter instead of reading it from the dialect.
"""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion.definitions.column_types import (
    ColumnTypeEntry,
    ColumnTypeRequest,
    ColumnTypeSuggestion,
)
from rhosocial.activerecord.backend.suggestion.definitions.type_suggestion import (
    type_property_reports,
)

from .specific_column_type_suggestion import OracleSpecificColumnTypeSuggestionMixin

__all__ = ["OracleColumnTypeSuggestionMixin"]

#: One immutable default: the request is frozen, so sharing it as a parameter
#: default is safe and the signature stays free of a call.
_DEFAULT_COLUMN_TYPE_REQUEST = ColumnTypeRequest()


class OracleColumnTypeSuggestionMixin(OracleSpecificColumnTypeSuggestionMixin):
    """Oracle's column-type suggestion for the common Python types."""

    def suggest_column_types(
        self, request: ColumnTypeRequest = _DEFAULT_COLUMN_TYPE_REQUEST
    ) -> ColumnTypeSuggestion:
        """Oracle's answer for each of the common Python types.

        Every entry is answered with a :class:`ColumnBase` subclass; no entry
        is answered ``None``. See ``ORACLE_COLUMN_TYPES`` in
        ``mixins/column_type.py`` for the reasons.

        Returns:
            A fresh table, so a caller mutating the answer cannot reach the
            table every later resolution reads.
        """
        from ..mixins.column_type import ORACLE_COLUMN_TYPES

        entries = {
            python_type: ColumnTypeEntry.valued(column_class)
            for python_type, column_class in ORACLE_COLUMN_TYPES.items()
        }
        reports = type_property_reports(request.requested, request.requested)
        return ColumnTypeSuggestion.from_table(entries, request, reports)
