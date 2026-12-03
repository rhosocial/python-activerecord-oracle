# src/rhosocial/activerecord/backend/impl/oracle/suggestion/column_type_suggestion.py
"""Oracle's answer to "which column class does this annotation mean here".

The two tables themselves are data and stay in
``rhosocial.activerecord.backend.impl.oracle.mixins.column_type``; they are
read lazily inside the methods so this module never imports the mixin package
at import time (that would close a cycle through ``oracle.mixins``), exactly as
the SQLite counterpart does.

Both answers are the core frozen suggestion values, and both are built from a
fresh copy so a caller mutating the answer cannot reach the table every later
resolution reads.
"""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion.definitions import (
    ColumnTypeSuggestion,
    ExtraColumnTypeSuggestion,
)

__all__ = ["OracleColumnTypeSuggestionMixin"]


class OracleColumnTypeSuggestionMixin:
    """Oracle's column-type suggestion: the class table and its extra half."""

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

    def suggest_extra_column_types(self) -> ExtraColumnTypeSuggestion:
        """This server's own value classes -> their column classes.

        A field annotated with an Oracle value class (``SDOGeometry``,
        ``OracleXMLType``, ``OracleRowID`` ...) resolves without a declaration.
        ``OracleVector`` is gated on 23ai exactly as its adapter is: below that
        server there is no value class to carry, so the entry is absent rather
        than pointing at a class for a type the server does not have.
        """
        from ..mixins.column_type import ORACLE_EXTRA_COLUMN_TYPES
        from ..type_values import OracleVector

        table = dict(ORACLE_EXTRA_COLUMN_TYPES)
        version = self.version_or_none
        if version is None or tuple(version) < (23, 0, 0):
            table.pop(OracleVector, None)
        return ExtraColumnTypeSuggestion(table=table)
