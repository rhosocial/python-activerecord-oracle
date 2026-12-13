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
is a separate mixin here as well: it answers the DDL storage question, not the
plural column-class table above.

The answer is the core frozen suggestion value, built from a fresh copy so a
caller mutating it cannot reach the table every later resolution reads.
"""

from __future__ import annotations

from typing import Optional, Tuple

from rhosocial.activerecord.backend.expression.types import DataType
from rhosocial.activerecord.backend.suggestion.definitions import (
    ColumnTypeSuggestion,
)
from .specific_column_type_suggestion import OracleSpecificColumnTypeSuggestionMixin

__all__ = [
    "OracleColumnTypeSuggestionMixin",
    "OracleNativeColumnTypeSuggestionMixin",
]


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


class OracleNativeColumnTypeSuggestionMixin:
    """Oracle-native ``suggest_column_type()`` (singular).

    This is **not** the core plural table (``suggest_column_types``): it takes
    one Python type and answers the single ``DataType`` a bare field of that
    type is declared with, honouring the optional version argument. It stays a
    separate mixin because it composes with ``OracleTypeSuggestionMixin`` while
    the plural table composes with ``OracleColumnTypeMixin``.

    Oracle has no ``UUID`` **data type** at all — not on the 18c/21c/23c
    servers this backend targets, and not on 26ai either; 23ai added the
    ``UUID()`` *function*, and its own reference page says that function
    "returns a version 4 variant 1 UUID as a ``RAW(16)`` value". So UUIDs
    default to ``OracleRawType(length=16)`` — the 16 RFC 4122 bytes, matching
    the ``OracleUUIDAdapter`` bytes path and the same convention as
    MySQL/MariaDB ``BINARY(16)``. That is also
    :attr:`OracleRawType.DEFAULT_LENGTH`, so the same answer comes back
    whether a caller spells the length out or not, and it is what
    ``suggest_substitute_types()`` gives for the generic ``UUIDType``.
    https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/uuid.html

    ``dict``/``list`` are version-gated: native JSON requires Oracle 21c+
    (``JsonType``); older servers fall back to ``TextType(spelling="clob")``
    (CLOB, no size limit). Version-unknown returns ``None`` (no guessing).
    """

    def suggest_column_type(
        self, python_type: type, version: Optional[Tuple[int, int, int]] = None
    ) -> Optional[DataType]:
        import datetime as _dt
        import decimal as _dec
        import enum as _enum
        import uuid as _uuid

        from rhosocial.activerecord.backend.expression.types import (
            BlobType,
            BooleanType,
            DateType,
            DateTimeType,
            DecimalType,
            DoubleType,
            IntegerType,
            JsonType,
            TextType,
            TimeType,
            VarCharType,
        )
        from ..expression.types import OracleRawType

        if version is None:
            version = getattr(self, "_version", None)

        mapping = {
            # Core concepts, because the core formatter already writes the
            # Oracle word for each of them: ``VARCHAR2(n)``, ``NUMBER(10)``,
            # ``BLOB``. Naming an Oracle-namespaced class here would render the
            # same SQL under a second name, and a suggestion is something a
            # caller builds — so the class it hands back has to be the one the
            # catalog will hand back too.
            str: VarCharType,
            int: IntegerType,
            bool: BooleanType,
            float: DoubleType,
            bytes: BlobType,
            _dt.datetime: DateTimeType,
            _dt.date: DateType,
            _dt.time: TimeType,
            _dec.Decimal: DecimalType,
            _uuid.UUID: OracleRawType,
            _enum.Enum: VarCharType,
        }
        if python_type is _uuid.UUID:
            return OracleRawType(dialect=self, length=16)
        factory = mapping.get(python_type)
        if factory is not None:
            if python_type is _enum.Enum:
                return VarCharType(dialect=self, length=64)
            if python_type is str:
                return VarCharType(dialect=self, length=255)
            return factory()

        if python_type in (dict, list):
            if version is None:
                return None
            if version >= (21, 0, 0):
                return JsonType(dialect=self)
            return TextType(dialect=self, spelling="clob")

        return None
