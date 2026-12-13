# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_move_suggestion.py
"""Oracle's partition move suggestion."""

from __future__ import annotations

from ....suggestion import PartitionMoveSuggestion, PartitionProperty, PartitionRequest
from ..expression.operators.partition_lifecycle import OracleMovePartitionStatement
from ._common import OraclePartitionSuggestionBase, _refused, _valued

__all__ = ["OraclePartitionMoveSuggestionMixin"]


class OraclePartitionMoveSuggestionMixin(OraclePartitionSuggestionBase):
    """Suggest ``MOVE PARTITION`` with an optional TABLESPACE destination."""

    def suggest_partition_move(self, request: PartitionRequest) -> PartitionMoveSuggestion:
        table = self._suggestion_table(request)
        honoured = (PartitionProperty.TABLE,) if table is not None else ()
        names = list(request.names)
        if table is None or not names or not self.supports_move_partition():
            return _refused(
                request,
                PartitionMoveSuggestion,
                honoured=honoured,
                reasons={PartitionProperty.NAMES: "MOVE PARTITION requires a supported table and partition"},
            )
        operation = OracleMovePartitionStatement(
            self,
            table,
            str(names[0]),
            tablespace_name=request.destination,
        )
        return _valued(
            request,
            PartitionMoveSuggestion,
            (operation,),
            honoured=honoured + (
                PartitionProperty.NAMES,
                PartitionProperty.DESTINATION,
            ),
        )
