# src/rhosocial/activerecord/backend/impl/oracle/mixins/set_operation.py
"""Oracle set-operation spelling and capability declarations.

Oracle has no ``EXCEPT``: the set difference is spelled ``MINUS``. That is the
only spelling Oracle needs to override, so it is answered by the same hook the
core formatters already call -- :meth:`set_operation_keyword` -- rather than by
an override of a whole formatter. One hook, both node shapes: a binary
``SetOperation`` (``SELECT ... MINUS SELECT ...``) and a
``SetOperationStatement`` (``SELECT ... MINUS SELECT ...``) spell the same
word, and neither can drift from the other or from the capability probes.

Oracle's compound grammar also constrains where clauses may sit: a compound
query takes one ``ORDER BY`` (over the whole result, naming columns of the
first select list), and the set operators cannot be grouped with parentheses.
Accordingly ``supports_set_operation_parenthesized_arms`` keeps its
conservative default of ``False``, so an arm carrying its own ORDER BY /
LIMIT/OFFSET is refused with the arm named instead of being formatted as
``(SELECT ...) MINUS (SELECT ...)``, which Oracle rejects.

This module therefore declares capabilities and the word mapping only; the
formatting itself is the core ``SetOperationMixin``'s, capability-gated there.
"""

from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover
    from rhosocial.activerecord.backend.expression.sources.query_sources import (
        SetOperationKind,
    )

#: Oracle's spelling of each operation word. The tree carries the standard
#: word; only the set difference is spelled differently.
_OP_SPELLINGS = {
    "union": "UNION",
    "union_all": "UNION ALL",
    "intersect": "INTERSECT",
    "except": "MINUS",
}


class OracleSetOperationMixin:
    """Oracle set-operation capability declarations and word mapping."""

    #: No group-level master gate: each member probe answers its own question.
    __capability_gate__ = False

    def supports_union(self) -> bool:
        return True

    def supports_union_all(self) -> bool:
        return True

    def supports_intersect(self) -> bool:
        return True

    def supports_except(self) -> bool:
        """Oracle supports the set difference, spelled ``MINUS``."""
        return True

    def supports_set_operation_order_by(self) -> bool:
        """One ORDER BY may follow the whole compound result."""
        return True

    def supports_set_operation_limit_offset(self) -> bool:
        """OFFSET/FETCH over a compound result arrived with Oracle 12c."""
        return self.version_at_least((12, 0, 0))

    def supports_set_operation_for_update(self) -> bool:
        """A locking clause is not a compound-query clause on Oracle."""
        return False

    def set_operation_keyword(self, op: "SetOperationKind") -> str:
        """The word Oracle writes for *op*: ``MINUS`` for the set difference.

        Args:
            op: The operation word the node carries.

        Returns:
            Oracle's spelling of the operator.
        """
        return _OP_SPELLINGS[str(op)]
