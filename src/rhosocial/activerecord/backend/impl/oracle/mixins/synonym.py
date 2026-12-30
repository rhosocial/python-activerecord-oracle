# src/rhosocial/activerecord/backend/impl/oracle/mixins/synonym.py
"""Oracle SYNONYM DDL formatter mixin."""

from typing import Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError

if TYPE_CHECKING:  # pragma: no cover
    from ..expression.statements.ddl.synonym import (
        OracleCreateSynonymStatement,
        OracleDropSynonymStatement,
    )


class OracleSynonymMixin:
    """Oracle synonym capability checks and formatters.

    Synonyms have existed since early Oracle releases; the formatters gate
    on ``(9, 0, 0)`` per the backend implementation contract.

    Both sides of the statement are catalogue objects, so each is formatted by
    its own protocol: the synonym as a :class:`Synonym`, its target as a
    :class:`Table`. Formatting one through an object and the other through a bare
    identifier would make the two halves of one statement follow different
    quoting rules.
    """

    #: No group-level master gate: each member probe answers its own question.
    __capability_gate__ = False

    def supports_synonym_introspection(self) -> bool:
        """Oracle answers for its synonyms from ``ALL_SYNONYMS``.

        The capability for the ``introspect synonyms`` family. Public synonyms
        are rows of the same view, not a second capability."""
        return True

    def supports_create_synonym(self) -> bool:
        return True

    def supports_drop_synonym(self) -> bool:
        return True

    def format_create_synonym_statement(
        self, expr: "OracleCreateSynonymStatement"
    ) -> Tuple[str, tuple]:
        """Format ``CREATE [PUBLIC] SYNONYM`` for Oracle.

        Raises:
            TypeError: ``expr.synonym`` is not a ``Synonym``, or ``expr.table``
                is not a ``Table``. Each side formats through its own object
                protocol, so a wrong kind on either side would produce a
                well-formed synonym naming the wrong thing.
            UnsupportedFeatureError: The Oracle version is below 9i.
        """
        from rhosocial.activerecord.backend.expression.objects import (
            Synonym,
            Table,
        )

        if not isinstance(expr.synonym, Synonym):
            raise TypeError(
                f"OracleCreateSynonymStatement.synonym must be a Synonym, "
                f"got {type(expr.synonym).__name__}"
            )
        if not isinstance(expr.table, Table):
            raise TypeError(
                f"OracleCreateSynonymStatement.table must be a Table, "
                f"got {type(expr.table).__name__}"
            )

        if self.version < (9, 0, 0):
            raise UnsupportedFeatureError(
                self.name,
                "CREATE SYNONYM",
                suggestion=(
                    f"Oracle {self.version} does not support synonyms; "
                    "they require Oracle 9i or later."
                ),
            )
        parts = ["CREATE"]
        if expr.public:
            parts.append("PUBLIC")
        parts.append("SYNONYM")
        parts.append(expr.synonym.to_sql()[0])
        parts.append("FOR")
        parts.append(expr.table.to_sql()[0])
        return " ".join(parts), ()

    def format_drop_synonym_statement(
        self, expr: "OracleDropSynonymStatement"
    ) -> Tuple[str, tuple]:
        """Format ``DROP [PUBLIC] SYNONYM`` for Oracle.

        Raises:
            TypeError: ``expr.synonym`` is not a ``Synonym``. Any other object
                formats its own name, so the statement would drop something else
                and name a synonym.
            UnsupportedFeatureError: The Oracle version is below 9i.
        """
        from rhosocial.activerecord.backend.expression.objects import Synonym

        if not isinstance(expr.synonym, Synonym):
            raise TypeError(
                f"OracleDropSynonymStatement.synonym must be a Synonym, "
                f"got {type(expr.synonym).__name__}"
            )

        if self.version < (9, 0, 0):
            raise UnsupportedFeatureError(
                self.name,
                "DROP SYNONYM",
                suggestion=(
                    f"Oracle {self.version} does not support synonyms; "
                    "they require Oracle 9i or later."
                ),
            )
        parts = ["DROP"]
        if expr.public:
            parts.append("PUBLIC")
        parts.append("SYNONYM")
        parts.append(expr.synonym.to_sql()[0])
        if expr.force:
            parts.append("FORCE")
        return " ".join(parts), ()
