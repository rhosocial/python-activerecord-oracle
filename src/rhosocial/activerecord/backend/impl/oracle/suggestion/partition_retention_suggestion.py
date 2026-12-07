# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_retention_suggestion.py
"""Oracle's partition retention suggestion."""

from __future__ import annotations

from datetime import date, datetime

from rhosocial.activerecord.backend.suggestion import (
    PartitionProperty,
    PartitionRequest,
    PartitionRetentionSuggestion,
)

from ..expression.operators.partition_lifecycle import OracleDropPartitionStatement
from ._common import (
    _INTERVAL,
    _MAXVALUE,
    _RANGE,
    OraclePartitionSuggestionBase,
    _no_action,
    _bound_value,
    _comparable,
    _compare,
    _refused,
    _valued,
    _word,
)

__all__ = ["OraclePartitionRetentionSuggestionMixin"]


class OraclePartitionRetentionSuggestionMixin(OraclePartitionSuggestionBase):
    """Suggest dropping RANGE/INTERVAL partitions older than a cutoff."""

    def suggest_partition_retention(
        self, request: PartitionRequest
    ) -> PartitionRetentionSuggestion:
        word = _word(request.strategy)
        honoured = []
        if word in (_RANGE, _INTERVAL):
            honoured.append(PartitionProperty.STRATEGY)
        if request.cutoff is not None:
            honoured.append(PartitionProperty.CUTOFF)
        table = self._suggestion_table(request)
        if table is not None:
            honoured.append(PartitionProperty.TABLE)
        if request.definitions:
            honoured.append(PartitionProperty.DEFINITIONS)

        reasons = {
            PartitionProperty.STRATEGY: (
                f"{word or '<empty>'} partitions have no time semantics for retention"
            ),
            PartitionProperty.CUTOFF: "retention requires a date or datetime cutoff",
            PartitionProperty.DEFINITIONS: "no partition definitions were supplied",
            PartitionProperty.TABLE: "retention requires a target table",
        }
        if word not in (_RANGE, _INTERVAL) or not self.supports_drop_partition():
            return _refused(
                request,
                PartitionRetentionSuggestion,
                honoured=tuple(honoured),
                reasons=reasons,
            )
        cutoff = request.cutoff
        if not isinstance(cutoff, (date, datetime)):
            return _refused(
                request,
                PartitionRetentionSuggestion,
                honoured=tuple(honoured),
                reasons=reasons,
            )
        if table is None:
            return _refused(
                request,
                PartitionRetentionSuggestion,
                honoured=tuple(honoured),
                reasons=reasons,
            )

        definitions = self._suggestion_definitions(request)
        if definitions:
            definitions_honoured = True
            entries = [(definition.name, _bound_value(definition)) for definition in definitions]
        else:
            definitions_honoured = False
            specs = request.partitions
            if not specs:
                return _refused(
                    request,
                    PartitionRetentionSuggestion,
                    honoured=tuple(item for item in honoured if item is not PartitionProperty.DEFINITIONS),
                    reasons={
                        PartitionProperty.DEFINITIONS: (
                            "retention could not read partition definitions from the plan"
                        )
                    },
                )
            entries = [(spec.name, _bound_value(spec)) for spec in specs]

        candidates = []
        try:
            threshold = _comparable(cutoff)
            for name, bound in entries:
                if bound is _MAXVALUE or bound is None:
                    continue
                if _compare(_comparable(bound), threshold) <= 0:
                    candidates.append(str(name))
        except (TypeError, ValueError):
            return _refused(
                request,
                PartitionRetentionSuggestion,
                honoured=tuple(honoured),
                reasons={
                    PartitionProperty.CUTOFF: (
                        "partition bound values could not be compared with the cutoff"
                    )
                },
            )

        honoured = [PartitionProperty.STRATEGY, PartitionProperty.CUTOFF, PartitionProperty.TABLE]
        reasons = {}
        if definitions_honoured:
            honoured.append(PartitionProperty.DEFINITIONS)
        else:
            reasons[PartitionProperty.DEFINITIONS] = (
                "no partition definitions were supplied; the request's partitions were used"
            )
        if not candidates:
            return _no_action(
                request,
                PartitionRetentionSuggestion,
                honoured=tuple(honoured),
                reasons=reasons,
            )
        operations = tuple(
            OracleDropPartitionStatement(self, table, name) for name in candidates
        )
        return _valued(
            request,
            PartitionRetentionSuggestion,
            operations,
            honoured=tuple(honoured),
            reasons=reasons,
        )
