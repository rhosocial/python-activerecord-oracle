# src/rhosocial/activerecord/backend/impl/oracle/mixins/collation.py
"""Oracle collation support mixin."""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.expression.functions import CollateFunction

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.impl.oracle.collation import (
    validate_oracle_collation_name,
)


class OracleCollationMixin:
    """Oracle-specific collation validation."""

    #: No group-level master gate: each member probe answers its own question.
    __capability_gate__ = False

    def validate_collation_name(self, expr: "CollateFunction") -> bool:
        """One check: Oracle accepts this collation name.

        A schema-qualified collation (``schema.collation``, core's named
        ``schema`` parameter, which replaced the ``**collation_options`` bag)
        is refused: Oracle's named collations live in its own namespaces and
        the dialect has no formatter for a qualified spelling, so a request
        for one is refused by name rather than rendered wrong.
        """
        if expr.schema:
            raise UnsupportedFeatureError(
                self.name, f"schema-qualified COLLATE ({expr.schema})"
            )
        validate_oracle_collation_name(
            expr.collation_name, getattr(self, "version", None)
        )
        return True

    def format_collation_name(self, expr: "CollateFunction") -> str:
        """Spell the validated Oracle collation name."""
        return validate_oracle_collation_name(
            expr.collation_name, getattr(self, "version", None)
        )