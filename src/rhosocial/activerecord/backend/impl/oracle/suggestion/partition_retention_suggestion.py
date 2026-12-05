# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_retention_suggestion.py
"""Oracle's partition retention suggestion.

Suggests ``DROP PARTITION`` for RANGE/INTERVAL partitions whose whole upper
bound (the parsed ``HIGH_VALUE`` analog) is at or before a cutoff. Oracle's
``MAXVALUE`` has no finite end and is never a candidate; bounded LIST/HASH
partitions have no time semantics and are declined.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Dict, List

from rhosocial.activerecord.backend.suggestion import (
    PartitionProperty,
    PartitionRequest,
    PartitionRetentionSuggestion,
    partition_property_reports,
)

from ..expression.operators.partition_lifecycle import OracleDropPartitionStatement
from ._common import (
    _INTERVAL,
    _MAXVALUE,
    _RANGE,
    OraclePartitionSuggestionBase,
    _bound_value,
    _comparable,
    _compare,
    _word,
)

__all__ = ["OraclePartitionRetentionSuggestionMixin"]

_STRATEGY = PartitionProperty.STRATEGY
_CUTOFF = PartitionProperty.CUTOFF
_DEFINITIONS = PartitionProperty.DEFINITIONS
_TABLE = PartitionProperty.TABLE


class OraclePartitionRetentionSuggestionMixin(OraclePartitionSuggestionBase):
    """Suggest dropping RANGE/INTERVAL partitions older than a cutoff."""

    def suggest_partition_retention(
        self, request: PartitionRequest
    ) -> PartitionRetentionSuggestion:
        """Suggest DROP PARTITION for RANGE/INTERVAL partitions older than a cutoff.

        A branch qualifies when its whole upper bound (the parsed ``HIGH_VALUE``
        analog) is at or before the cutoff. Oracle's ``MAXVALUE`` has no finite
        end and is never a candidate. Sorted, bounded LIST/HASH partitions have
        no time semantics and are explicitly unsupported.
        """
        word = _word(request.strategy)
        if word not in (_RANGE, _INTERVAL) or not self.supports_drop_partition():
            honoured = []
            reasons: Dict[str, str] = {
                _CUTOFF: "the cutoff was not examined",
                _DEFINITIONS: "partition definitions were not examined",
                _TABLE: "the target table was not examined",
            }
            if word in (_RANGE, _INTERVAL):
                honoured.append(_STRATEGY)
                reason = "this Oracle version does not support dropping partitions"
            else:
                reasons[_STRATEGY] = (
                    f"{word or '<empty>'} partitions have no time semantics for retention"
                )
                reason = (
                    f"{word or '<empty>'} partitions have no time semantics and are never "
                    "retired by a cutoff"
                )
            return PartitionRetentionSuggestion(
                False,
                reason=reason,
                property_reports=partition_property_reports(request.requested, honoured, reasons),
            )
        cutoff = request.cutoff
        if not isinstance(cutoff, (date, datetime)):
            return PartitionRetentionSuggestion(
                False,
                reason="retention requires a date or datetime cutoff",
                property_reports=partition_property_reports(
                    request.requested,
                    (_STRATEGY,),
                    {
                        _CUTOFF: "retention requires a date or datetime cutoff",
                        _DEFINITIONS: "partition definitions were not examined",
                        _TABLE: "the target table was not examined",
                    },
                ),
            )
        table = self._suggestion_table(request)
        if table is None:
            return PartitionRetentionSuggestion(
                False,
                reason="retention requires a target table",
                property_reports=partition_property_reports(
                    request.requested,
                    (_STRATEGY, _CUTOFF),
                    {
                        _DEFINITIONS: "partition definitions were not examined",
                        _TABLE: "retention requires a target table",
                    },
                ),
            )

        definitions = self._suggestion_definitions(request)
        if definitions:
            definitions_honoured = True
            definitions_reason = ""
            entries = [(definition.name, _bound_value(definition)) for definition in definitions]
        else:
            definitions_honoured = False
            definitions_reason = (
                "no partition definitions were supplied; the request's partitions were used"
            )
            specs = request.partitions
            if not specs:
                return PartitionRetentionSuggestion(
                    False,
                    reason="retention could not read partition definitions from the plan",
                    property_reports=partition_property_reports(
                        request.requested,
                        (_STRATEGY, _CUTOFF, _TABLE),
                        {_DEFINITIONS: "retention could not read partition definitions"},
                    ),
                )
            entries = [(spec.name, _bound_value(spec)) for spec in specs]

        candidates: List[str] = []
        try:
            threshold = _comparable(cutoff)
            for name, bound in entries:
                if bound is _MAXVALUE or bound is None:
                    continue
                if _compare(_comparable(bound), threshold) <= 0:
                    candidates.append(str(name))
        except (TypeError, ValueError):
            honoured = [_STRATEGY, _CUTOFF, _TABLE]
            reasons: Dict[str, str] = {}
            if definitions_honoured:
                honoured.append(_DEFINITIONS)
            else:
                reasons[_DEFINITIONS] = definitions_reason
            return PartitionRetentionSuggestion(
                False,
                reason="partition bound values could not be compared with the cutoff",
                property_reports=partition_property_reports(request.requested, honoured, reasons),
            )

        honoured = [_STRATEGY, _CUTOFF, _TABLE]
        reasons: Dict[str, str] = {}
        if definitions_honoured:
            honoured.append(_DEFINITIONS)
        else:
            reasons[_DEFINITIONS] = definitions_reason
        reports = partition_property_reports(request.requested, honoured, reasons)
        if not candidates:
            return PartitionRetentionSuggestion(None, property_reports=reports)
        return PartitionRetentionSuggestion(
            tuple(OracleDropPartitionStatement(self, table, name) for name in candidates),
            property_reports=reports,
        )
