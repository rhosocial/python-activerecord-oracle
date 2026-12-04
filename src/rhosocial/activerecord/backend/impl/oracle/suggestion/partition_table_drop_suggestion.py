# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_table_drop_suggestion.py
"""Oracle's partition table-drop suggestion.

Suggests dropping the whole partitioned table (not a single partition) with a
real ``DropTableStatement`` when the plan names a table; otherwise the explicit
"unsupported" state (``False``).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from rhosocial.activerecord.backend.suggestion import (
    PartitionTableDropSuggestion,
    partition_property_reports,
)

from ....expression import DropTableStatement
from ._common import OraclePartitionSuggestionBase

if TYPE_CHECKING:  # pragma: no cover
    from ....expression.statements import PartitionByClause

__all__ = ["OraclePartitionTableDropSuggestionMixin"]

_REQUESTED = ("table",)


class OraclePartitionTableDropSuggestionMixin(OraclePartitionSuggestionBase):
    """Suggest dropping the whole partitioned table on Oracle."""

    def suggest_partition_table_drop(
        self,
        strategy: "PartitionByClause",
        plan: object,
    ) -> PartitionTableDropSuggestion:
        """Suggest dropping the whole partitioned table (not a single partition)."""
        table = self._suggestion_table(plan)
        if table is None:
            reason = "DROP TABLE requires a target table"
            return PartitionTableDropSuggestion(
                False,
                reason=reason,
                property_reports=partition_property_reports(_REQUESTED, (), {"table": reason}),
            )
        return PartitionTableDropSuggestion(
            (DropTableStatement(self, table),),
            property_reports=partition_property_reports(_REQUESTED, _REQUESTED),
        )
