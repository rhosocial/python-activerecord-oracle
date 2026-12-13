# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_detach_suggestion.py
"""Oracle's partition detach suggestion."""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion import (
    PartitionDetachRequest,
    PartitionDetachSuggestion,
    PartitionOperation,
    PartitionProperty,
)

from ._common import OraclePartitionSuggestionBase, _refused

__all__ = ["OraclePartitionDetachSuggestionMixin"]


class OraclePartitionDetachSuggestionMixin(OraclePartitionSuggestionBase):
    """Refuse detach with Oracle's nearest mechanism."""

    def suggest_partition_detach(
        self, request: PartitionDetachRequest
    ) -> PartitionDetachSuggestion:
        return _refused(
            request,
            PartitionDetachSuggestion,
            alternatives=(PartitionOperation.EXCHANGE,),
            reasons={
                PartitionProperty.NAMES: "Oracle detaches a partition by exchanging it with a table"
            },
        )
