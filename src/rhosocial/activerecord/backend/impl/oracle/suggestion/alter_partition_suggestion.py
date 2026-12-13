# src/rhosocial/activerecord/backend/impl/oracle/suggestion/alter_partition_suggestion.py
"""Oracle's ALTER answer for a partition change.

A partition declaration cannot be rewritten by one ``ALTER TABLE`` expression:
Oracle spells each change (add, drop, split, exchange, ...) as its own
partition-maintenance statement.  The per-operation partition family answers
those directly, so the ALTER operation names the migration route instead of
inventing a placeholder step.
"""

from __future__ import annotations

from ....expression.objects import Table
from ....suggestion import (
    AlterPartitionRequest,
    AlterPartitionSuggestion,
    ChangePointFallback,
)
from ._alter_common import alter_refused

__all__ = ["OracleAlterPartitionSuggestionMixin"]


class OracleAlterPartitionSuggestionMixin:
    """Refuse a partition scheme rewrite and name the maintenance route."""

    def suggest_alter_partition(self, request: AlterPartitionRequest) -> AlterPartitionSuggestion:
        if not isinstance(request.table, Table):
            return alter_refused(
                self,
                request,
                AlterPartitionSuggestion,
                "ALTER TABLE needs an expression Table reference",
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
            )
        if not self.supports_table_partitioning():
            return alter_refused(
                self,
                request,
                AlterPartitionSuggestion,
                "this Oracle dialect has no table partitioning",
            )
        if request.change is None:
            return alter_refused(
                self,
                request,
                AlterPartitionSuggestion,
                "a partition change needs the partition request it carries",
                fallbacks=(ChangePointFallback.SUPPLY_FIELD,),
            )
        return alter_refused(
            self,
            request,
            AlterPartitionSuggestion,
            (
                "Oracle spells a partition change as its own maintenance "
                "statement; use the matching partition operation"
            ),
        )
