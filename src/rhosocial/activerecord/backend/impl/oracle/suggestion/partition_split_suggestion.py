# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_split_suggestion.py
"""Oracle's partition split suggestion.

Suggests Oracle's real ``SPLIT PARTITION`` chain when the request names a
partition, supplies the two replacement definitions, subject to the dialect's
capability probe. The ``AT`` boundary is the first replacement's upper bound,
unless the request carries explicit boundary values in ``partitions``.
REFERENCE partitions are declined.
"""

from __future__ import annotations

from typing import Optional

from rhosocial.activerecord.backend.suggestion import (
    PartitionRequest,
    PartitionSplitSuggestion,
    partition_property_reports,
)

from ..expression.operators.partition_lifecycle import OracleSplitPartitionStatement
from ._common import _REFERENCE, OraclePartitionSuggestionBase, _word

__all__ = ["OraclePartitionSplitSuggestionMixin"]


def _at_values(request: PartitionRequest) -> Optional[list]:
    """Boundary value(s) at which to split, or ``None`` when unreadable.

    A request may carry explicit boundaries in ``partitions`` (the same bucket a
    legacy plan used for its ``at_values``). Failing that, the split point is
    the upper bound of the first replacement definition, which is exactly what
    Oracle's ``AT (...)`` clause names.
    """
    if request.partitions:
        return list(request.partitions)
    if len(request.target) != 2:
        return None
    first = request.target[0]
    bounds = getattr(first, "less_than", None) or getattr(first, "in_values", None)
    return list(bounds) if bounds else None


class OraclePartitionSplitSuggestionMixin(OraclePartitionSuggestionBase):
    """Suggest ``SPLIT PARTITION`` -- Oracle's split mechanism."""

    def suggest_partition_split(self, request: PartitionRequest) -> PartitionSplitSuggestion:
        """Suggest ``SPLIT PARTITION`` -- Oracle's split mechanism."""
        table = self._suggestion_table(request)
        if table is None or not self.supports_split_partition():
            if table is None:
                reason = "SPLIT PARTITION requires a target table"
            else:
                reason = "this Oracle version does not support splitting partitions"
            honoured = ["table"] if table is not None else []
            reasons = {
                "source": "the source partition was not examined",
                "target": "the target definitions were not examined",
            }
            if table is None:
                reasons["table"] = reason
            return PartitionSplitSuggestion(
                False,
                reason=reason,
                property_reports=partition_property_reports(request.requested, honoured, reasons),
            )
        if _word(request.strategy) == _REFERENCE:
            return PartitionSplitSuggestion(
                False,
                reason="reference partitions are managed through their parent and cannot be split",
                property_reports=partition_property_reports(
                    request.requested,
                    ("table",),
                    {
                        "source": "reference partitions cannot be split directly",
                        "target": "reference partitions cannot be split directly",
                    },
                ),
            )
        partition = request.source
        at_values = _at_values(request)
        into = self._suggestion_definitions(request, "target")
        if not partition or not at_values or not into or len(into) != 2:
            honoured = ["table"]
            reasons = {}
            if partition:
                honoured.append("source")
            else:
                reasons["source"] = "SPLIT PARTITION requires a source partition name"
            if into and len(into) == 2:
                honoured.append("target")
            elif into:
                reasons["target"] = "SPLIT PARTITION requires exactly two target definitions"
            else:
                reasons["target"] = "SPLIT PARTITION requires two target definitions"
            if not partition:
                reason = "SPLIT PARTITION requires a source partition name"
            elif not at_values:
                reason = "SPLIT PARTITION requires AT boundary values"
            elif not into:
                reason = "SPLIT PARTITION requires two target definitions"
            else:
                reason = "SPLIT PARTITION requires exactly two target definitions"
            return PartitionSplitSuggestion(
                False,
                reason=reason,
                property_reports=partition_property_reports(request.requested, honoured, reasons),
            )
        return PartitionSplitSuggestion(
            (OracleSplitPartitionStatement(self, table, str(partition), at_values, into),),
            property_reports=partition_property_reports(request.requested, request.requested),
        )
