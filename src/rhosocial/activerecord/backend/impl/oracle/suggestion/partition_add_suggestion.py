# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_add_suggestion.py
"""Oracle's partition add suggestion."""

from __future__ import annotations

from ....suggestion import (
    PartitionAddRequest,
    PartitionAddSuggestion,
    PartitionOperation,
    PartitionProperty,
)
from ..expression.operators.partition_lifecycle import OracleAddPartitionStatement
from ._common import OraclePartitionSuggestionBase, _refused, _valued, _word

__all__ = ["OraclePartitionAddSuggestionMixin"]


class OraclePartitionAddSuggestionMixin(OraclePartitionSuggestionBase):
    """Suggest one ``ALTER TABLE ... ADD PARTITION`` per definition."""

    def suggest_partition_add(self, request: PartitionAddRequest) -> PartitionAddSuggestion:
        table = self._suggestion_table(request)
        honoured = (PartitionProperty.TABLE,) if table is not None else ()
        if table is None or not self.supports_add_partition():
            return _refused(
                request,
                PartitionAddSuggestion,
                honoured=honoured,
                reasons={
                    PartitionProperty.TABLE: "ADD PARTITION requires a supported target table"
                },
            )
        if _word(request.strategy) == "REFERENCE":
            return _refused(
                request,
                PartitionAddSuggestion,
                alternatives=(PartitionOperation.BUILD,),
                honoured=honoured,
                reasons={
                    PartitionProperty.DEFINITIONS: "reference partitions inherit from their parent"
                },
            )
        definitions = self._suggestion_definitions(request)
        if not definitions:
            return _refused(
                request,
                PartitionAddSuggestion,
                honoured=honoured,
                reasons={PartitionProperty.DEFINITIONS: "no partition definitions were supplied"},
            )
        operations = tuple(
            OracleAddPartitionStatement(self, table, definition) for definition in definitions
        )
        return _valued(
            request,
            PartitionAddSuggestion,
            operations,
            honoured=honoured + (PartitionProperty.DEFINITIONS,),
        )
