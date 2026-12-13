# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_repair_suggestion.py
"""Oracle's partition repair suggestion."""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion import (
    PartitionOperation,
    PartitionProperty,
    PartitionRepairRequest,
    PartitionRepairSuggestion,
)

from ._common import OraclePartitionSuggestionBase, _refused

__all__ = ["OraclePartitionRepairSuggestionMixin"]


class OraclePartitionRepairSuggestionMixin(OraclePartitionSuggestionBase):
    """Refuse repair with Oracle's nearest mechanism."""

    def suggest_partition_repair(
        self, request: PartitionRepairRequest
    ) -> PartitionRepairSuggestion:
        return _refused(
            request,
            PartitionRepairSuggestion,
            alternatives=(PartitionOperation.CHECK,),
            reasons={PartitionProperty.NAMES: "Oracle has no per-partition REPAIR statement"},
        )
