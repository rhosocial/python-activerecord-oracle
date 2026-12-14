# src/rhosocial/activerecord/backend/impl/oracle/suggestion/column_reorder_suggestion.py
"""Oracle's column-reorder suggestion.

Oracle's ``ALTER TABLE`` grammar (Oracle Database 19c/23ai SQL Language
Reference, ``ALTER TABLE``) has no clause that repositions a column: ``MODIFY``
changes a column's definition, never its position in the row. Physical column
order is fixed at ``CREATE TABLE`` time, so a reorder means a table rebuild --
create the new table in the desired order, copy the data, drop and rename. No
rebuild node is exposed here, so this backend declines explicitly rather than
fabricating SQL the server would reject.
"""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion.definitions.change_plan import (
    ChangePointFallback,
    ChangePointProperty,
    ColumnReorderRequest,
    ColumnReorderSuggestion,
)

from ._change_common import answer, refuse

__all__ = ["OracleColumnReorderSuggestionMixin"]

#: One immutable default: the request is frozen, so sharing it as a parameter
#: default is safe and the signature stays free of a call.
_DEFAULT_COLUMN_REORDER_REQUEST = ColumnReorderRequest()

_REASON = (
    "Oracle has no clause that repositions a column: physical column order is "
    "fixed at CREATE TABLE time, so a reorder needs a table rebuild (create the "
    "new table in the desired order, copy the data, drop and rename)"
)
# The refusal names the mechanism kind; what "rebuild" means here is spelled
# out in _REASON ("a reorder needs a table rebuild ..."), so no prose is lost.
_ALTERNATIVES = (ChangePointFallback.REBUILD,)
_PROPERTY_REASONS = {
    ChangePointProperty.TABLE_NAME: (
        "a target table does not give Oracle a column-position clause"
    ),
    ChangePointProperty.OLD_FIELDS: (
        "the old column definitions cannot be repositioned in place"
    ),
    ChangePointProperty.NEW_FIELDS: (
        "the new column definitions cannot be repositioned in place"
    ),
}


class OracleColumnReorderSuggestionMixin:
    """Decline column reorder: Oracle can only reorder by rebuilding."""

    def suggest_column_reorder(
        self, request: ColumnReorderRequest = _DEFAULT_COLUMN_REORDER_REQUEST
    ) -> ColumnReorderSuggestion:
        """Answer no action when nothing moved, else a rebuild refusal.

        The request carries the table name and old/new column orders, but
        Oracle has no in-place column-position DDL. The explicit refusal tells
        the caller to handle this as a manual rebuild instead of silently
        skipping it as "no action".
        """
        if request.old_order == request.new_order:
            return answer(
                request,
                (),
                ColumnReorderSuggestion,
                reasons={
                    ChangePointProperty.TABLE_NAME: "no column order changed",
                    ChangePointProperty.OLD_FIELDS: "no column order changed",
                    ChangePointProperty.NEW_FIELDS: "no column order changed",
                },
            )
        return refuse(
            request,
            _REASON,
            alternatives=_ALTERNATIVES,
            answer_cls=ColumnReorderSuggestion,
            honoured=(),
            reasons=_PROPERTY_REASONS,
        )
