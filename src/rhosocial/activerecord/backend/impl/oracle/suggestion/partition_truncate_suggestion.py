# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_truncate_suggestion.py
"""Oracle's partition truncate suggestion."""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion import (
    PartitionOperation,
    PartitionProperty,
    PartitionTruncateRequest,
    PartitionTruncateSuggestion,
)

from ..expression.operators.partition_lifecycle import OracleTruncatePartitionStatement
from ._common import OraclePartitionSuggestionBase, _no_action, _refused, _valued, _word

__all__ = ["OraclePartitionTruncateSuggestionMixin"]


class OraclePartitionTruncateSuggestionMixin(OraclePartitionSuggestionBase):
    """Suggest ``TRUNCATE PARTITION`` for named Oracle partitions."""

    def suggest_partition_truncate(
        self, request: PartitionTruncateRequest
    ) -> PartitionTruncateSuggestion:
        table = self._suggestion_table(request)
        honoured = (PartitionProperty.TABLE,) if table is not None else ()
        if table is None or not self.supports_truncate_partition():
            return _refused(
                request,
                PartitionTruncateSuggestion,
                honoured=honoured,
                reasons={
                    PartitionProperty.TABLE: (
                        "TRUNCATE PARTITION requires a supported target table"
                    )
                },
            )
        if _word(request.strategy) == "REFERENCE":
            return _refused(
                request,
                PartitionTruncateSuggestion,
                alternatives=(PartitionOperation.BUILD,),
                honoured=honoured,
                reasons={
                    PartitionProperty.NAMES: "reference partitions are managed by their parent"
                },
            )
        names = list(request.names)
        if not names:
            return _no_action(
                request,
                PartitionTruncateSuggestion,
                honoured=honoured,
                reasons={PartitionProperty.NAMES: "no partition names were supplied"},
            )
        operations = tuple(
            OracleTruncatePartitionStatement(self, table, str(name)) for name in names
        )
        return _valued(
            request,
            PartitionTruncateSuggestion,
            operations,
            honoured=honoured + (PartitionProperty.NAMES,),
        )
