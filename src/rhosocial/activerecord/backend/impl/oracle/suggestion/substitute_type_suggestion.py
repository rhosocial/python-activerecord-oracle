# src/rhosocial/activerecord/backend/impl/oracle/suggestion/substitute_type_suggestion.py
"""Oracle's substitute answers for core concepts it stores some other way.

The core declares the shape (``SubstituteTypeSuggestionSupport`` / the frozen
value); this module supplies the concrete mapping. See
:meth:`OracleSubstituteTypeSuggestionMixin.suggest_substitute_types` for the
measurements behind each entry.
"""

from __future__ import annotations

from rhosocial.activerecord.backend.expression.types import (
    BlobType,
    CustomType,
    VarCharType,
)
from rhosocial.activerecord.backend.suggestion.definitions.data_types import (
    SubstituteTypeEntry,
    SubstituteTypeRequest,
    SubstituteTypeSuggestion,
    substitute_type_answer,
)
from rhosocial.activerecord.backend.suggestion.definitions.type_suggestion import (
    type_property_reports,
)

from ..expression.types import OracleRawType

__all__ = ["OracleSubstituteTypeSuggestionMixin"]

#: One immutable default: the request is frozen, so sharing it as a parameter
#: default is safe and the signature stays free of a call.
_DEFAULT_SUBSTITUTE_TYPE_REQUEST = SubstituteTypeRequest()


class OracleSubstituteTypeSuggestionMixin:
    """Oracle's concept-name -> class substitutions."""

    def suggest_substitute_types(
        self, request: SubstituteTypeRequest = _DEFAULT_SUBSTITUTE_TYPE_REQUEST
    ) -> SubstituteTypeSuggestion:
        """Core concepts Oracle stores some other way.

        Oracle formats most core concepts natively — ``NUMBER`` for the
        numerics, ``CLOB`` for unbounded text, ``XMLTYPE`` for an XML
        document, ``INTERVAL DAY TO SECOND`` for a span. These are the ones
        whose *storage* Oracle genuinely does not have, so each names what
        it stores instead rather than leaving a caller with "unsupported":

        ``array``
            Oracle has **no** array column type: ``T[]`` is not in its DDL
            grammar at all. The only array-valued storage it offers is a
            ``VARRAY`` or a nested table, and both must be a *named type*
            created first (``CREATE TYPE order_ids_t AS VARRAY(10) OF
            NUMBER``) and then referred to by name in the column definition.
            A name is an identifier, which is exactly what
            :class:`CustomType` carries and what the grammar in
            ``expression/type_name.py`` already admits — and this backend
            has the ``CREATE TYPE`` half in
            ``OracleVarrayTypeDefinition`` / ``OracleNestedTableTypeDefinition``.
            So the substitute is the named-type door, not a serialised list.

        ``binary``
            Oracle has **no** fixed-length byte string at all. ``BINARY(n)``
            is not a word its grammar has — measured on 21c and 23c,
            ``CREATE TABLE t (a BINARY(20))`` is rejected
            (``ORA-03060: Data type BINARY is invalid`` on 23c,
            ``ORA-00907`` on 21c) — and the one bounded byte string it does
            have, ``RAW(n)``, is not fixed-length: Oracle's own reference says
            "``RAW`` is a variable-length data type like ``VARCHAR2``", and it
            does not pad (``DUMP`` of a ``RAW(16)`` holding eight bytes reports
            ``Len=8``, not 16). So ``RAW(n)`` is the *closest* column Oracle
            can offer a fixed-length concept, not the same column: it accepts
            every ``n``-byte value a fixed-length one would, and shorter ones
            too. That difference is a constraint on the column rather than a
            property of the type, so the caller enforces it.

            Which makes the width the caller's to state, and this entry is not
            a licence to leave it out:
            :attr:`OracleRawType.DEFAULT_LENGTH` is 16 because that is the
            width a **UUID** needs, and 16 is not a defensible default for an
            arbitrary fixed-length byte string. Read the suggestion as
            ``OracleRawType(length=n)`` with the ``n`` the caller declared.

        ``varbinary``
            Oracle's variable-length binary storage is ``BLOB`` — "a binary
            large object", up to ``(4 gigabytes - 1) * (database block size)``,
            stored outside the row behind a locator and read in pieces
            through the LOB API. That is the concept ``varbinary`` is: a byte
            string with no declared maximum. ``RAW(n)`` is *not* it, because
            ``n`` is a ceiling: formatting ``varbinary`` as ``RAW(16)`` claims a
            column that stops growing at sixteen bytes, which is precisely the
            kind of false identity claim this mapping exists to remove.

            So the two byte-string concepts land on two different Oracle types
            — ``binary`` on the bounded ``RAW(n)``, ``varbinary`` on the
            unbounded ``BLOB`` — and neither of them lands on a width it did
            not choose. ``BLOB`` needs no Oracle-namespaced class of its own:
            it is the word :meth:`format_data_type_blob` already writes for core
            ``BlobType``, and a substitute that formatted the same SQL under a
            second class name would make a declared ``blob`` and an introspected
            ``BLOB`` compare unequal for no reason.

            There is no third option. No ``VARCHAR2``-style type carries binary
            content, because a ``VARCHAR2`` is defined by the database
            character set and Oracle Net converts its contents: feeding a
            ``RAW`` value into a ``VARCHAR2(16)`` stores the four *characters*
            ``"00FF"`` (measured), which is the opposite of preserving bytes.
            Of the byte-string types in the built-in summary, ``RAW(n)`` and
            ``BLOB`` are the two that live inside the database; ``LONG RAW`` is
            the deprecated form Oracle tells you to convert to ``BLOB`` ("Do not
            create tables with LONG columns. Use LOB columns (CLOB, NCLOB,
            BLOB) instead"), and ``BFILE`` "stores a locator to a large binary
            file stored *outside* the database".
            https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/Data-Types.html

        ``enum``
            Oracle has **no** ``ENUM`` type in any release, and the substitute
            is therefore not version-dependent. This entry used to read "Oracle
            has no enum type before 23c", which implies there is one after it;
            there is not. What 23ai added is ``BOOLEAN`` and ``VECTOR`` —
            Oracle's own announcement names exactly those two — and 21c added
            ``JSON``. A reader who trusted the old wording would have gone
            looking for an ``ENUM`` keyword in the 23ai grammar and found
            nothing, which is the kind of wild goose chase this docstring is
            supposed to prevent.

            So the value goes in a ``VARCHAR2`` constrained by a ``CHECK`` on
            every release, and VARCHAR is what the type means here. The check is
            the constraint, not the storage: it rejects an illegal member at
            ``INSERT`` rather than silently storing it, which is what a native
            ``ENUM`` would have done, and it is the same discipline the other
            backends' χ (surrogate) enum columns follow.

        ``json`` / ``jsonb``
            **Not here, and that is the point.** Both concepts are *formatted*,
            by ``format_data_type_json`` and ``format_data_type_jsonb``, each
            version-gated at 21c — the release that introduced the native
            ``JSON`` column type. A concept that formats needs no substitute,
            and listing one here as well would put the name in both sets with
            one of the two lying. The version gate lives in the formatter,
            where the SQL is actually chosen, rather than in a second table a
            reader would have to reconcile with it.

        ``uuid``
            **Oracle has no ``UUID`` data type in any release**, 26ai
            included: the built-in summary and the datatype grammar both list
            every type Oracle has, and ``UUID`` is not among them. What 23ai
            added is the ``UUID()`` *function*, which "returns a version 4
            variant 1 UUID as a ``RAW(16)`` value" — a function, not a type,
            and it says so in its own reference page.
            https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/Data-Types.html
            https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/uuid.html

            So a UUID is 16 bytes in ``RAW(16)``, and that is what this
            substitute produces **with no arguments at all**, because
            :attr:`OracleRawType.DEFAULT_LENGTH` is 16 — the same 16 bytes
            ``suggest_data_types()`` returns for ``uuid.UUID`` and the same bytes
            ``OracleUUIDAdapter`` reads and writes. An earlier revision of
            this docstring said Oracle "added a native ``UUID`` data type only
            in 23ai"; that was false, and false in the way that matters,
            because it would have had somebody writing ``UUID`` DDL against a
            server that has no such type.
        """
        return substitute_type_answer(
            {
                "array": SubstituteTypeEntry.for_concept("array", CustomType),
                "binary": SubstituteTypeEntry.for_concept("binary", OracleRawType),
                "varbinary": SubstituteTypeEntry.for_concept("varbinary", BlobType),
                "enum": SubstituteTypeEntry.for_concept("enum", VarCharType),
                "uuid": SubstituteTypeEntry.for_concept("uuid", OracleRawType),
            },
            request,
            type_property_reports(request.requested, request.requested),
        )
