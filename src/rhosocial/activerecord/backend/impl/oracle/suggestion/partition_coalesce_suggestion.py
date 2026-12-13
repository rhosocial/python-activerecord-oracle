# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_coalesce_suggestion.py
"""Oracle's partition coalesce suggestion."""

from __future__ import annotations

from ....suggestion import (
    PartitionCoalesceRequest,
    PartitionCoalesceSuggestion,
    PartitionOperation,
    PartitionProperty,
    PartitionStrategy,
)
from ..expression.operators.partition_lifecycle import OracleCoalescePartitionExpression
from ._common import OraclePartitionSuggestionBase, _refused, _valued, _word

__all__ = ["OraclePartitionCoalesceSuggestionMixin"]


class OraclePartitionCoalesceSuggestionMixin(OraclePartitionSuggestionBase):
    """Suggest Oracle's count-less ``COALESCE PARTITION`` for HASH tables."""

    def suggest_partition_coalesce(
        self, request: PartitionCoalesceRequest
    ) -> PartitionCoalesceSuggestion:
        table = self._suggestion_table(request)
        honoured = (PartitionProperty.TABLE,) if table is not None else ()
        if table is None or _word(request.strategy) != PartitionStrategy.HASH.value:
            return _refused(
                request,
                PartitionCoalesceSuggestion,
                alternatives=(PartitionOperation.REBUILD,),
                honoured=honoured,
                reasons={PartitionProperty.STRATEGY: "Oracle coalesces only HASH partitions"},
            )
        if not self.supports_coalesce_partition():
            return _refused(
                request,
                PartitionCoalesceSuggestion,
                alternatives=(PartitionOperation.REBUILD,),
                honoured=honoured,
                reasons={
                    PartitionProperty.STRATEGY: ("this Oracle version does not support COALESCE")
                },
            )
        if request.count is not None and request.count != 1:
            return _refused(
                request,
                PartitionCoalesceSuggestion,
                alternatives=(PartitionOperation.COALESCE,),
                honoured=honoured,
                reasons={
                    PartitionProperty.COUNT: (
                        "Oracle coalesces exactly one partition per statement"
                    )
                },
            )
        return _valued(
            request,
            PartitionCoalesceSuggestion,
            (OracleCoalescePartitionExpression(self, table),),
            honoured=honoured + (PartitionProperty.STRATEGY,),
        )
