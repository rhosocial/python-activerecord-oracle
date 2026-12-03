# src/rhosocial/activerecord/backend/impl/oracle/suggestion/column_type_suggestion.py
"""Oracle's answer to "which column class does this annotation mean here".

The table itself is data and stays in
``rhosocial.activerecord.backend.impl.oracle.mixins.column_type``; it is read
lazily inside the method so this module never imports the mixin package at
import time (that would close a cycle through ``oracle.mixins``), exactly as
the SQLite counterpart does.

The extra half of the same answer lives in
:mod:`~....suggestion.specific_column_type_suggestion`; this mixin inherits it so
the dialect keeps one composed name.

The answer is the core frozen suggestion value, built from a fresh copy so a
caller mutating it cannot reach the table every later resolution reads.
"""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion.definitions import (
    ColumnTypeSuggestion,
)
from .specific_column_type_suggestion import OracleSpecificColumnTypeSuggestionMixin

__all__ = ["OracleColumnTypeSuggestionMixin"]


class OracleColumnTypeSuggestionMixin(OracleSpecificColumnTypeSuggestionMixin):
    """Oracle's column-type suggestion for the common Python types."""

    def suggest_column_types(self) -> ColumnTypeSuggestion:
        """Oracle's answer for each of the common Python types.

        Every entry is answered with a :class:`ColumnBase` subclass; no entry
        is answered ``None``. See ``ORACLE_COLUMN_TYPES`` in
        ``mixins/column_type.py`` for the reasons.

        Returns:
            A fresh copy of the table, so a caller mutating the answer cannot
            reach the table every later resolution reads.
        """
        from ..mixins.column_type import ORACLE_COLUMN_TYPES

        return ColumnTypeSuggestion(table=dict(ORACLE_COLUMN_TYPES))
