# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_merge_suggestion.py
"""Oracle's partition merge suggestion.

Suggests ``MERGE PARTITIONS p1, p2 INTO p3`` when the request names exactly two
partitions and one replacement definition, subject to the dialect's capability
probe. REFERENCE partitions are declined.
"""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion import (
    PartitionMergeSuggestion,
    PartitionProperty,
    PartitionRequest,
    partition_property_reports,
)

from ..expression.operators.partition_lifecycle import OracleMergePartitionsStatement
from ._common import _REFERENCE, OraclePartitionSuggestionBase, _word

__all__ = ["OraclePartitionMergeSuggestionMixin"]

_STRATEGY = PartitionProperty.STRATEGY


class OraclePartitionMergeSuggestionMixin(OraclePartitionSuggestionBase):
    """Suggest ``MERGE PARTITIONS p1, p2 INTO p3`` on Oracle."""

    def suggest_partition_merge(self, request: PartitionRequest) -> PartitionMergeSuggestion:
        """Suggest ``MERGE PARTITIONS p1, p2 INTO p3``."""
        table = self._suggestion_table(request)
        if table is None or not self.supports_merge_partition():
            if table is None:
                reason = "MERGE PARTITIONS requires a target table"
            else:
                reason = "this Oracle version does not support merging partitions"
            return PartitionMergeSuggestion(
                False,
                reason=reason,
                property_reports=partition_property_reports(
                    request.requested, (), {_STRATEGY: "the partition strategy was not examined"}
                ),
            )
        if _word(request.strategy) == _REFERENCE:
            return PartitionMergeSuggestion(
                False,
                reason="reference partitions cannot be merged; they belong to the parent",
                property_reports=partition_property_reports(
                    request.requested,
                    (),
                    {_STRATEGY: "MERGE PARTITIONS is unavailable for reference partitions"},
                ),
            )
        names = list(request.names)
        if not names:
            names = list(request.partitions)
        into = self._suggestion_definitions(request, "target")
        if not names or len(names) != 2 or not into or len(into) != 1:
            if not names or len(names) != 2:
                reason = "MERGE PARTITIONS requires exactly two source partitions"
            else:
                reason = "MERGE PARTITIONS requires exactly one target definition"
            return PartitionMergeSuggestion(
                False,
                reason=reason,
                property_reports=partition_property_reports(request.requested, request.requested),
            )
        return PartitionMergeSuggestion(
            (OracleMergePartitionsStatement(self, table, [str(name) for name in names], into[0]),),
            property_reports=partition_property_reports(request.requested, request.requested),
        )
