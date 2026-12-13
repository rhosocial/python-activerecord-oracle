# src/rhosocial/activerecord/backend/impl/oracle/suggestion/alter_table_options_suggestion.py
"""Oracle's ALTER answer for table options.

Oracle's table-option clauses are backend-specific (storage, compression,
tablespace, ...) and have no portable ALTER expression in the shared schema
object, so the operation is refused with the ``other_clause`` route named.
"""

from __future__ import annotations

from ....suggestion import (
    AlterTableOptionsRequest,
    AlterTableOptionsSuggestion,
    ChangePointFallback,
)
from ._alter_common import alter_refused

__all__ = ["OracleAlterTableOptionsSuggestionMixin"]


class OracleAlterTableOptionsSuggestionMixin:
    """Refuse table options that have no portable ALTER expression."""

    def suggest_alter_table_options(
        self, request: AlterTableOptionsRequest
    ) -> AlterTableOptionsSuggestion:
        return alter_refused(
            self,
            request,
            AlterTableOptionsSuggestion,
            "Oracle table options have no portable ALTER expression",
            fallbacks=(ChangePointFallback.OTHER_CLAUSE,),
        )
