# oracle/protocols/expression_generated.py
"""Auto-generated protocol declarations (P7, 2026-09-01).

Functional-group principle: every public format_*/supports_* on a
backend mixin is declared here so dialect users can program against
the capability contract.  Regenerate via scripts/p7_generate_protocols.py
when mixins gain new public formatting methods.
"""

from typing import TYPE_CHECKING, Protocol, Tuple

if TYPE_CHECKING:  # pragma: no cover
    from rhosocial.activerecord.backend.expression.statements import QueryStatement

class OracleExpressionSupport(Protocol):
    """Auto-generated capability protocol (P7)."""

    def format_query_statement(self, expr: "QueryStatement") -> Tuple[str, tuple]:
        ...  # pragma: no cover
