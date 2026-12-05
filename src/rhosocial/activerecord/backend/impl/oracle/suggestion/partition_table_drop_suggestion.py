# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_table_drop_suggestion.py
"""Oracle's partition table-drop suggestion.

Suggests dropping the whole partitioned table (not a single partition) with a
real ``DropTableStatement`` when the request names a table; otherwise the
explicit "unsupported" state (``False``).
"""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion import (
    PartitionProperty,
    PartitionRequest,
    PartitionTableDropSuggestion,
    partition_property_reports,
)

from ....expression import DropTableStatement
from ._common import OraclePartitionSuggestionBase

__all__ = ["OraclePartitionTableDropSuggestionMixin"]

_TABLE = PartitionProperty.TABLE


class OraclePartitionTableDropSuggestionMixin(OraclePartitionSuggestionBase):
    """Suggest dropping the whole partitioned table on Oracle."""

    def suggest_partition_table_drop(
        self, request: PartitionRequest
    ) -> PartitionTableDropSuggestion:
        """Suggest dropping the whole partitioned table (not a single partition)."""
        table = self._suggestion_table(request)
        if table is None:
            reason = "DROP TABLE requires a target table"
            return PartitionTableDropSuggestion(
                False,
                reason=reason,
                property_reports=partition_property_reports(
                    request.requested, (), {_TABLE: reason}
                ),
            )
        return PartitionTableDropSuggestion(
            (DropTableStatement(self, table),),
            property_reports=partition_property_reports(request.requested, request.requested),
        )
