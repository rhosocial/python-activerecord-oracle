# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_rebuild_suggestion.py
"""Oracle's partition rebuild suggestion."""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion import (
    PartitionOperation,
    PartitionProperty,
    PartitionRebuildRequest,
    PartitionRebuildSuggestion,
)

from ._common import OraclePartitionSuggestionBase, _refused

__all__ = ["OraclePartitionRebuildSuggestionMixin"]


class OraclePartitionRebuildSuggestionMixin(OraclePartitionSuggestionBase):
    """Refuse rebuild with Oracle's nearest mechanism."""

    def suggest_partition_rebuild(
        self, request: PartitionRebuildRequest
    ) -> PartitionRebuildSuggestion:
        return _refused(
            request,
            PartitionRebuildSuggestion,
            alternatives=(PartitionOperation.MOVE,),
            reasons={
                PartitionProperty.NAMES: "Oracle rebuilds partition storage with MOVE PARTITION"
            },
        )
