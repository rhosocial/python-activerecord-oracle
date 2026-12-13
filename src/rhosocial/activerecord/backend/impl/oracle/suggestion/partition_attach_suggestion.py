# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_attach_suggestion.py
"""Oracle's partition attach suggestion."""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion import (
    PartitionAttachRequest,
    PartitionAttachSuggestion,
    PartitionOperation,
    PartitionProperty,
)

from ._common import OraclePartitionSuggestionBase, _refused

__all__ = ["OraclePartitionAttachSuggestionMixin"]


class OraclePartitionAttachSuggestionMixin(OraclePartitionSuggestionBase):
    """Refuse attach with Oracle's nearest mechanism."""

    def suggest_partition_attach(
        self, request: PartitionAttachRequest
    ) -> PartitionAttachSuggestion:
        return _refused(
            request,
            PartitionAttachSuggestion,
            alternatives=(PartitionOperation.EXCHANGE,),
            reasons={
                PartitionProperty.NAMES: "Oracle attaches a table by exchanging it with a partition"
            },
        )
