# src/rhosocial/activerecord/backend/impl/oracle/suggestion/alter_comment_suggestion.py
"""Oracle's ALTER answer for comments.

Oracle has no inline comment clause on ``ALTER TABLE``; a comment is its own
``COMMENT ON TABLE|COLUMN`` statement.  A request that carries neither new text
nor an explicit clear has nothing to render and is refused with the
declaration route named.
"""

from __future__ import annotations

from ....expression.objects import Table
from ....suggestion import (
    AlterCommentRequest,
    AlterCommentSuggestion,
    AlterStep,
    AlterStepRole,
    AlterTableProperty,
    ChangePointFallback,
    CommentTarget,
)
from ..expression.statements.comment import (
    OracleCommentObjectType,
    OracleCommentOnStatement,
)
from ._alter_common import alter_refused, alter_valued

__all__ = ["OracleAlterCommentSuggestionMixin"]


class OracleAlterCommentSuggestionMixin:
    """Answer the comment operation with Oracle's ``COMMENT ON`` statement."""

    def suggest_alter_comment(self, request: AlterCommentRequest) -> AlterCommentSuggestion:
        if not isinstance(request.table, Table):
            return alter_refused(
                self,
                request,
                AlterCommentSuggestion,
                "ALTER TABLE needs an expression Table reference",
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
            )
        text = None if request.clear else request.new_text
        if not request.clear and text is None:
            return alter_refused(
                self,
                request,
                AlterCommentSuggestion,
                "a comment change needs new text or an explicit clear",
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
            )
        column = request.column if request.target is CommentTarget.COLUMN else None
        step = AlterStep(
            AlterStepRole.COMMENT,
            OracleCommentOnStatement(
                self,
                OracleCommentObjectType.COLUMN if column else OracleCommentObjectType.TABLE,
                request.table,
                text,
                column=column,
            ),
            target=column or "table",
        )
        return alter_valued(
            self,
            request,
            AlterCommentSuggestion,
            (step,),
            honoured=(AlterTableProperty.COMMENTS, AlterTableProperty.TRANSACTIONAL),
        )
