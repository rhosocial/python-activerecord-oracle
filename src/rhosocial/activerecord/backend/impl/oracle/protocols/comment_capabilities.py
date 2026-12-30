# oracle/protocols/comment_generated.py
"""Auto-generated protocol declarations (P7, 2026-09-01).

Functional-group principle: every public format_*/supports_* on a
backend mixin is declared here so dialect users can program against
the capability contract.  Regenerate via scripts/p7_generate_protocols.py
when mixins gain new public formatting methods.
"""

from typing import TYPE_CHECKING, Tuple

if TYPE_CHECKING:  # pragma: no cover
    from rhosocial.activerecord.backend.expression.statements.ddl_comment import (
        CommentOnStatement,
    )
    from ..expression.statements.comment import OracleCommentOnStatement

from typing import Protocol

class OracleCommentSupport(Protocol):
    """Auto-generated capability protocol (P7)."""

    def supports_comment_on(self) -> bool:
        ...  # pragma: no cover
    def format_comment_on_statement(self, expr: "CommentOnStatement | OracleCommentOnStatement") -> Tuple[str, tuple]:
        ...  # pragma: no cover
