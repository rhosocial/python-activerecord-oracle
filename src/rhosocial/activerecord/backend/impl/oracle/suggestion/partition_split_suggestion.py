# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_split_suggestion.py
"""Oracle's partition split suggestion."""

from __future__ import annotations

from ....suggestion import (
    PartitionOperation,
    PartitionProperty,
    PartitionSplitRequest,
    PartitionSplitSuggestion,
)
from ..expression.operators.partition_lifecycle import OracleSplitPartitionStatement
from ._common import OraclePartitionSuggestionBase, _refused, _valued, _word

__all__ = ["OraclePartitionSplitSuggestionMixin"]


class OraclePartitionSplitSuggestionMixin(OraclePartitionSuggestionBase):
    """Suggest ``SPLIT PARTITION`` with two replacement definitions."""

    def suggest_partition_split(self, request: PartitionSplitRequest) -> PartitionSplitSuggestion:
        table = self._suggestion_table(request)
        honoured = (PartitionProperty.TABLE,) if table is not None else ()
        if table is None or not self.supports_split_partition():
            return _refused(
                request,
                PartitionSplitSuggestion,
                honoured=honoured,
                reasons={
                    PartitionProperty.TABLE: "SPLIT PARTITION requires a supported target table"
                },
            )
        if _word(request.strategy) == "REFERENCE":
            return _refused(
                request,
                PartitionSplitSuggestion,
                alternatives=(PartitionOperation.BUILD,),
                honoured=honoured,
                reasons={
                    PartitionProperty.SOURCE: "reference partitions are managed by their parent"
                },
            )
        into = self._suggestion_definitions(request, "target") or self._suggestion_definitions(
            request, "definitions"
        )
        if not request.source or not into or len(into) != 2:
            return _refused(
                request,
                PartitionSplitSuggestion,
                honoured=honoured,
                reasons={
                    PartitionProperty.TARGET: "SPLIT PARTITION requires two target definitions"
                },
            )
        bounds = into[0].less_than or into[0].in_values
        if not bounds:
            return _refused(
                request,
                PartitionSplitSuggestion,
                honoured=honoured + (PartitionProperty.SOURCE,),
                reasons={PartitionProperty.TARGET: "SPLIT PARTITION requires AT boundary values"},
            )
        operation = OracleSplitPartitionStatement(
            self,
            table,
            str(request.source),
            list(bounds),
            into,
        )
        return _valued(
            request,
            PartitionSplitSuggestion,
            (operation,),
            honoured=honoured + (PartitionProperty.SOURCE, PartitionProperty.TARGET),
        )
