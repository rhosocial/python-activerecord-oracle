# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_drop_suggestion.py
"""Oracle's partition drop suggestion."""

from __future__ import annotations

from ....suggestion import (
    PartitionDropRequest,
    PartitionDropSuggestion,
    PartitionOperation,
    PartitionProperty,
)
from ..expression.operators.partition_lifecycle import OracleDropPartitionStatement
from ._common import OraclePartitionSuggestionBase, _no_action, _refused, _valued, _word

__all__ = ["OraclePartitionDropSuggestionMixin"]


class OraclePartitionDropSuggestionMixin(OraclePartitionSuggestionBase):
    """Suggest ``DROP PARTITION`` for named Oracle partitions."""

    def suggest_partition_drop(self, request: PartitionDropRequest) -> PartitionDropSuggestion:
        table = self._suggestion_table(request)
        honoured = (PartitionProperty.TABLE,) if table is not None else ()
        if table is None or not self.supports_drop_partition():
            return _refused(
                request,
                PartitionDropSuggestion,
                honoured=honoured,
                reasons={
                    PartitionProperty.TABLE: "DROP PARTITION requires a supported target table"
                },
            )
        if _word(request.strategy) == "REFERENCE":
            return _refused(
                request,
                PartitionDropSuggestion,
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
                PartitionDropSuggestion,
                honoured=honoured,
                reasons={PartitionProperty.NAMES: "no partition names were supplied"},
            )
        operations = tuple(OracleDropPartitionStatement(self, table, str(name)) for name in names)
        return _valued(
            request,
            PartitionDropSuggestion,
            operations,
            honoured=honoured + (PartitionProperty.NAMES,),
        )
