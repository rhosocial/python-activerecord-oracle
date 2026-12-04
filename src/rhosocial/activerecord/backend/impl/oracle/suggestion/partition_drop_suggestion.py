# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_drop_suggestion.py
"""Oracle's partition drop suggestion.

Suggests ``DROP PARTITION`` for one or more named partitions, subject to the
dialect's capability probe. REFERENCE partitions are declined; an empty name
set answers ``None`` (nothing needs doing).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from rhosocial.activerecord.backend.suggestion import (
    PartitionDropSuggestion,
    partition_property_reports,
)

from ..expression.operators.partition_lifecycle import OracleDropPartitionStatement
from ._common import _REFERENCE, OraclePartitionSuggestionBase, _get, _word

if TYPE_CHECKING:  # pragma: no cover
    from ....expression.statements import PartitionByClause

__all__ = ["OraclePartitionDropSuggestionMixin"]

_REQUESTED = ("table", "names")


class OraclePartitionDropSuggestionMixin(OraclePartitionSuggestionBase):
    """Suggest ``DROP PARTITION`` for named Oracle partitions."""

    def suggest_partition_drop(
        self,
        strategy: "PartitionByClause",
        plan: object,
    ) -> PartitionDropSuggestion:
        """Suggest ``DROP PARTITION <name>`` for one or more named partitions."""
        table = self._suggestion_table(plan)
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
                property_reports=partition_property_reports(_REQUESTED, honoured, reasons),
            )
        if _word(strategy) == _REFERENCE:
            return PartitionDropSuggestion(
                False,
                reason="reference partitions are managed through their parent and cannot be dropped",
                property_reports=partition_property_reports(
                    _REQUESTED,
                    ("table",),
                    {"names": "reference partitions cannot be dropped directly"},
                ),
            )
        raw = _get(plan, "names")
        if raw is None:
            single = _get(plan, "partition")
            raw = [single] if single else None
        if not raw:
            return PartitionDropSuggestion(
                None,
                property_reports=partition_property_reports(
                    _REQUESTED,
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
                    _REQUESTED,
                    ("table",),
                    {"names": "partition names must be an iterable of names"},
                ),
            )
        if not names:
            return PartitionDropSuggestion(
                None,
                property_reports=partition_property_reports(
                    _REQUESTED,
                    ("table",),
                    {"names": "no non-empty partition names were supplied"},
                ),
            )
        return PartitionDropSuggestion(
            tuple(OracleDropPartitionStatement(self, table, name) for name in names),
            property_reports=partition_property_reports(_REQUESTED, _REQUESTED),
        )
