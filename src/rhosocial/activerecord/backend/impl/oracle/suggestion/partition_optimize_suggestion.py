# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_optimize_suggestion.py
"""Oracle's partition optimize suggestion."""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion import (
    PartitionOperation,
    PartitionOptimizeRequest,
    PartitionOptimizeSuggestion,
    PartitionProperty,
)

from ._common import OraclePartitionSuggestionBase, _refused

__all__ = ["OraclePartitionOptimizeSuggestionMixin"]


class OraclePartitionOptimizeSuggestionMixin(OraclePartitionSuggestionBase):
    """Refuse optimize with Oracle's nearest mechanism."""

    def suggest_partition_optimize(
        self, request: PartitionOptimizeRequest
    ) -> PartitionOptimizeSuggestion:
        return _refused(
            request,
            PartitionOptimizeSuggestion,
            alternatives=(PartitionOperation.REBUILD,),
            reasons={
                PartitionProperty.NAMES: (
                    "Oracle has no per-partition OPTIMIZE; rebuild or move the partition"
                )
            },
        )
