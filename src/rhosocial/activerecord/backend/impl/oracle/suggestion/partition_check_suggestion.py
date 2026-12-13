# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_check_suggestion.py
"""Oracle's partition check suggestion."""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion import (
    PartitionCheckRequest,
    PartitionCheckSuggestion,
    PartitionOperation,
    PartitionProperty,
)

from ._common import OraclePartitionSuggestionBase, _refused

__all__ = ["OraclePartitionCheckSuggestionMixin"]


class OraclePartitionCheckSuggestionMixin(OraclePartitionSuggestionBase):
    """Refuse check with Oracle's nearest mechanism."""

    def suggest_partition_check(self, request: PartitionCheckRequest) -> PartitionCheckSuggestion:
        return _refused(
            request,
            PartitionCheckSuggestion,
            alternatives=(PartitionOperation.ANALYZE,),
            reasons={PartitionProperty.NAMES: "Oracle has no per-partition CHECK statement"},
        )
