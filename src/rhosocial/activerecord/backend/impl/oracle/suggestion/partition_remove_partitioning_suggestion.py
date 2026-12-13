# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_remove_partitioning_suggestion.py
"""Oracle's partition remove_partitioning suggestion."""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion import (
    PartitionRemovePartitioningSuggestion,
    PartitionOperation,
    PartitionProperty,
)

from ._common import OraclePartitionSuggestionBase, _refused

__all__ = ["OraclePartitionRemovePartitioningSuggestionMixin"]


class OraclePartitionRemovePartitioningSuggestionMixin(OraclePartitionSuggestionBase):
    """Refuse remove_partitioning with Oracle's nearest mechanism."""

    def suggest_partition_remove_partitioning(self, request) -> PartitionRemovePartitioningSuggestion:
        return _refused(
            request,
            PartitionRemovePartitioningSuggestion,
            alternatives=(PartitionOperation.REBUILD,),
            reasons={PartitionProperty.TABLE: "Oracle removes partitioning only by rebuilding the table"},
        )
