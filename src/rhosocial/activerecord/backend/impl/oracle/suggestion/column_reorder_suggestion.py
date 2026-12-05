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
    ColumnReorderSuggestion,
)

from ._change_common import refuse

__all__ = ["OracleColumnReorderSuggestionMixin"]

# The point fields this answer reads: the target table and the live typed
# definitions on both sides. None of them buys a column-position clause.
_REQUESTED = ("table_name", "old_fields", "new_fields")
_REASON = (
    "Oracle has no clause that repositions a column: physical column order is "
    "fixed at CREATE TABLE time, so a reorder needs a table rebuild (create the "
    "new table in the desired order, copy the data, drop and rename)"
)
# The refusal names the mechanism kind; what "rebuild" means here is spelled
# out in _REASON ("a reorder needs a table rebuild ..."), so no prose is lost.
_ALTERNATIVES = (ChangePointFallback.REBUILD,)
_PROPERTY_REASONS = {
    "table_name": "a target table does not give Oracle a column-position clause",
    "old_fields": "the old column definitions cannot be repositioned in place",
    "new_fields": "the new column definitions cannot be repositioned in place",
}


class OracleColumnReorderSuggestionMixin:
    """Decline column reorder: Oracle can only reorder by rebuilding."""

    def suggest_column_reorder(self, point: ColumnReorderSuggestion) -> ColumnReorderSuggestion:
        """Answer ``False``: a reorder needs a rebuild, which has no node here.

        The frozen point still carries the table name and old/new column
        orders, but Oracle has no in-place column-position DDL. The explicit
        "unsupported" state (``False``) tells the caller to handle this as a
        manual rebuild instead of silently skipping it as "no action".
        """
        return refuse(
            point,
            _REASON,
            alternatives=_ALTERNATIVES,
            requested=_REQUESTED,
            honoured=(),
            reasons=_PROPERTY_REASONS,
        )
