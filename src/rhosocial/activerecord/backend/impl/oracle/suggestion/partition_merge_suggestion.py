# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_merge_suggestion.py
"""Oracle's partition merge suggestion."""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion import (
    PartitionMergeRequest,
    PartitionMergeSuggestion,
    PartitionOperation,
    PartitionProperty,
)

from ..expression.operators.partition_lifecycle import OracleMergePartitionsStatement
from ._common import OraclePartitionSuggestionBase, _refused, _valued, _word

__all__ = ["OraclePartitionMergeSuggestionMixin"]


class OraclePartitionMergeSuggestionMixin(OraclePartitionSuggestionBase):
    """Suggest ``MERGE PARTITIONS p1, p2 INTO p3`` on Oracle."""

    def suggest_partition_merge(self, request: PartitionMergeRequest) -> PartitionMergeSuggestion:
        table = self._suggestion_table(request)
        honoured = (PartitionProperty.TABLE,) if table is not None else ()
        if table is None or not self.supports_merge_partition():
            return _refused(
                request,
                PartitionMergeSuggestion,
                honoured=honoured,
                reasons={
                    PartitionProperty.TABLE: "MERGE PARTITIONS requires a supported target table"
                },
            )
        if _word(request.strategy) == "REFERENCE":
            return _refused(
                request,
                PartitionMergeSuggestion,
                alternatives=(PartitionOperation.BUILD,),
                honoured=honoured,
                reasons={PartitionProperty.STRATEGY: "reference partitions cannot be merged"},
            )
        names = list(request.names) or ([request.source] if request.source else [])
        into = self._suggestion_definitions(request, "target")
        if len(names) != 2 or not into or len(into) != 1:
            return _refused(
                request,
                PartitionMergeSuggestion,
                honoured=honoured,
                reasons={
                    PartitionProperty.NAMES: (
                        "MERGE PARTITIONS requires exactly two source partitions"
                    ),
                    PartitionProperty.TARGET: (
                        "MERGE PARTITIONS requires exactly one target definition"
                    ),
                },
            )
        operation = OracleMergePartitionsStatement(
            self, table, [str(name) for name in names], into[0]
        )
        return _valued(
            request,
            PartitionMergeSuggestion,
            (operation,),
            honoured=honoured + (PartitionProperty.NAMES, PartitionProperty.TARGET),
        )
