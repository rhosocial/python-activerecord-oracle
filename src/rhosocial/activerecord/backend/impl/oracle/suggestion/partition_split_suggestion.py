# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_split_suggestion.py
"""Oracle's partition split suggestion.

Suggests Oracle's real ``SPLIT PARTITION`` chain when the plan names a partition,
the ``AT`` boundary values and the two replacement definitions, subject to the
dialect's capability probe. REFERENCE partitions are declined.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from rhosocial.activerecord.backend.suggestion import (
    PartitionSplitSuggestion,
    partition_property_reports,
)

from ..expression.operators.partition_lifecycle import OracleSplitPartitionStatement
from ._common import _REFERENCE, OraclePartitionSuggestionBase, _get, _word

if TYPE_CHECKING:  # pragma: no cover
    from ....expression.statements import PartitionByClause

__all__ = ["OraclePartitionSplitSuggestionMixin"]

_REQUESTED = ("table", "source", "target")


class OraclePartitionSplitSuggestionMixin(OraclePartitionSuggestionBase):
    """Suggest ``SPLIT PARTITION`` -- Oracle's split mechanism."""

    def suggest_partition_split(
        self,
        strategy: "PartitionByClause",
        plan: object,
    ) -> PartitionSplitSuggestion:
        """Suggest ``SPLIT PARTITION`` -- Oracle's split mechanism."""
        table = self._suggestion_table(plan)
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
                property_reports=partition_property_reports(_REQUESTED, honoured, reasons),
            )
        if _word(strategy) == _REFERENCE:
            return PartitionSplitSuggestion(
                False,
                reason="reference partitions are managed through their parent and cannot be split",
                property_reports=partition_property_reports(
                    _REQUESTED,
                    ("table",),
                    {
                        "source": "reference partitions cannot be split directly",
                        "target": "reference partitions cannot be split directly",
                    },
                ),
            )
        partition = _get(plan, "partition")
        at_values = _get(plan, "at_values")
        into = self._suggestion_definitions(plan, "into")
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
                property_reports=partition_property_reports(_REQUESTED, honoured, reasons),
            )
        if not isinstance(at_values, (list, tuple)):
            at_values = [at_values]
        return PartitionSplitSuggestion(
            (OracleSplitPartitionStatement(self, table, str(partition), at_values, into),),
            property_reports=partition_property_reports(_REQUESTED, _REQUESTED),
        )
