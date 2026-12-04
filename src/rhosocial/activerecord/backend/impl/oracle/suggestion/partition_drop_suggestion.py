# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_drop_suggestion.py
"""Oracle's partition drop suggestion.

Suggests ``DROP PARTITION`` for one or more named partitions, subject to the
dialect's capability probe. REFERENCE partitions are declined; an empty name
set answers ``None`` (nothing needs doing).
"""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion import (
    PartitionDropSuggestion,
    PartitionRequest,
    partition_property_reports,
)

from ..expression.operators.partition_lifecycle import OracleDropPartitionStatement
from ._common import _REFERENCE, OraclePartitionSuggestionBase, _word

__all__ = ["OraclePartitionDropSuggestionMixin"]


class OraclePartitionDropSuggestionMixin(OraclePartitionSuggestionBase):
    """Suggest ``DROP PARTITION`` for named Oracle partitions."""

    def suggest_partition_drop(self, request: PartitionRequest) -> PartitionDropSuggestion:
        """Suggest ``DROP PARTITION <name>`` for one or more named partitions."""
        table = self._suggestion_table(request)
        if table is None or not self.supports_drop_partition():
            if table is None:
                reason = "DROP PARTITION requires a target table"
            else:
                reason = "this Oracle version does not support dropping partitions"
            honoured = ["table"] if table is not None else []
            reasons = {"names": "partition names were not examined"}
            if table is None:
                reasons["table"] = reason
            return PartitionDropSuggestion(
                False,
                reason=reason,
                property_reports=partition_property_reports(request.requested, honoured, reasons),
            )
        if _word(request.strategy) == _REFERENCE:
            return PartitionDropSuggestion(
                False,
                reason="reference partitions are managed through their parent and cannot be dropped",
                property_reports=partition_property_reports(
                    request.requested,
                    ("table",),
                    {"names": "reference partitions cannot be dropped directly"},
                ),
            )
        raw = list(request.names)
        if not raw and request.source:
            raw = [request.source]
        if not raw:
            return PartitionDropSuggestion(
                None,
                property_reports=partition_property_reports(
                    request.requested,
                    ("table",),
                    {"names": "no partition names were supplied"},
                ),
            )
        try:
            names = [str(name) for name in raw if str(name).strip()]
        except TypeError:
            return PartitionDropSuggestion(
                False,
                reason="partition names must be an iterable of names",
                property_reports=partition_property_reports(
                    request.requested,
                    ("table",),
                    {"names": "partition names must be an iterable of names"},
                ),
            )
        if not names:
            return PartitionDropSuggestion(
                None,
                property_reports=partition_property_reports(
                    request.requested,
                    ("table",),
                    {"names": "no non-empty partition names were supplied"},
                ),
            )
        return PartitionDropSuggestion(
            tuple(OracleDropPartitionStatement(self, table, name) for name in names),
            property_reports=partition_property_reports(request.requested, request.requested),
        )
