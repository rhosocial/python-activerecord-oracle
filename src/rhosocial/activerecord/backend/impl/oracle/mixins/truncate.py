# src/rhosocial/activerecord/backend/impl/oracle/mixins/truncate.py
"""Oracle TRUNCATE statement formatting mixin."""

from typing import TYPE_CHECKING, Tuple

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError

if TYPE_CHECKING:  # pragma: no cover
    from rhosocial.activerecord.backend.expression.statements import TruncateStatement


class OracleTruncateMixin:
    """Oracle-specific TRUNCATE TABLE formatting.

    Oracle's ``TRUNCATE TABLE`` accepts none of the SQL-standard modifiers
    this backend models: there is no ``RESTART IDENTITY`` / ``CONTINUE
    IDENTITY`` spelling (the identity is always reset implicitly), and the
    declared probes for CASCADE / RESTRICT are ``False``.  Every requested
    modifier is therefore gated on its probe and refused by name instead of
    being dropped.
    """

    #: TRUNCATE is one question with one master switch, ``supports_truncate``;
    #: the formatter goes through the gate before spelling the statement.
    __capability_gate__ = True

    def supports_truncate(self) -> bool:
        """Oracle supports ``TRUNCATE TABLE`` (measured on 18c/21c/23c)."""
        return True

    def validate_truncate_gate(self, expr) -> bool:
        """One check: TRUNCATE is supported. Returns True or raises."""
        if not self.supports_truncate():
            raise UnsupportedFeatureError(
                self.name,
                "TRUNCATE",
                f"{self.name} does not support TRUNCATE.",
            )
        return True

    def format_truncate_statement(self, expr: "TruncateStatement") -> Tuple[str, tuple]:
        """Format ``TRUNCATE TABLE`` for Oracle.

        Raises:
            TypeError: ``expr.table`` is not a
                :class:`~rhosocial.activerecord.backend.expression.objects.Table`.
                Another catalogue object renders its own name, so the statement
                would empty an index and name a table.
            UnsupportedFeatureError: ``supports_truncate`` is ``False``, or a
                modifier was requested whose probe is ``False`` on this dialect.
        """
        from rhosocial.activerecord.backend.expression.objects import Table

        if not isinstance(expr.table, Table):
            raise TypeError(
                f"TruncateStatement.table must be a Table, "
                f"got {type(expr.table).__name__}"
            )

        self.validate_truncate_gate(expr)

        if expr.restart_identity or expr.continue_identity:
            if not self.supports_truncate_restart_identity():
                feature = (
                    "TRUNCATE RESTART IDENTITY"
                    if expr.restart_identity
                    else "TRUNCATE CONTINUE IDENTITY"
                )
                raise UnsupportedFeatureError(
                    self.name,
                    feature,
                    f"{self.name} does not support TRUNCATE with identity "
                    "continuation.",
                )
        if expr.cascade and not self.supports_truncate_cascade():
            raise UnsupportedFeatureError(
                self.name,
                "TRUNCATE CASCADE",
                f"{self.name} does not support TRUNCATE with CASCADE.",
            )
        if expr.restrict and not self.supports_truncate_restrict():
            raise UnsupportedFeatureError(
                self.name,
                "TRUNCATE RESTRICT",
                f"{self.name} does not support TRUNCATE with RESTRICT.",
            )

        parts = ["TRUNCATE TABLE"]
        parts.append(expr.table.to_sql()[0])
        if expr.restart_identity:
            parts.append("RESTART IDENTITY")
        elif expr.continue_identity:
            parts.append("CONTINUE IDENTITY")
        if expr.cascade:
            parts.append("CASCADE")
        elif expr.restrict:
            parts.append("RESTRICT")
        return (" ".join(parts), ())
