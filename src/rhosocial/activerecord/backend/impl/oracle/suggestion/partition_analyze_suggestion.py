# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_analyze_suggestion.py
"""Oracle's partition analyze suggestion."""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion import (
    PartitionAnalyzeRequest,
    PartitionAnalyzeSuggestion,
    PartitionOperation,
    PartitionProperty,
)

from ._common import OraclePartitionSuggestionBase, _refused

__all__ = ["OraclePartitionAnalyzeSuggestionMixin"]


class OraclePartitionAnalyzeSuggestionMixin(OraclePartitionSuggestionBase):
    """Refuse analyze with Oracle's nearest mechanism."""

    def suggest_partition_analyze(
        self, request: PartitionAnalyzeRequest
    ) -> PartitionAnalyzeSuggestion:
        return _refused(
            request,
            PartitionAnalyzeSuggestion,
            alternatives=(PartitionOperation.CHECK,),
            reasons={
                PartitionProperty.NAMES: (
                    "Oracle gathers partition statistics through DBMS_STATS, "
                    "not an ALTER statement"
                )
            },
        )
