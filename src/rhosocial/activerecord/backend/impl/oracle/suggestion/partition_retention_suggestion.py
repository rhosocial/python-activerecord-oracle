# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_retention_suggestion.py
"""Oracle's partition retention suggestion."""

from __future__ import annotations

from datetime import date, datetime

from rhosocial.activerecord.backend.suggestion import (
    PartitionOperation,
    PartitionProperty,
    PartitionRetentionRequest,
    PartitionRetentionSuggestion,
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
    _no_action,
    _refused,
    _valued,
    _word,
)

__all__ = ["OraclePartitionRetentionSuggestionMixin"]


class OraclePartitionRetentionSuggestionMixin(OraclePartitionSuggestionBase):
    """Suggest dropping RANGE/INTERVAL partitions older than a cutoff."""

    def suggest_partition_retention(
        self, request: PartitionRetentionRequest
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
        if not definitions:
            return _refused(
                request,
                PartitionRetentionSuggestion,
                alternatives=(PartitionOperation.DROP,),
                honoured=tuple(
                    item for item in honoured if item is not PartitionProperty.DEFINITIONS
                ),
                reasons={
                    PartitionProperty.DEFINITIONS: (
                        "retention needs the partition definitions to compare their bounds; "
                        "drop the partitions by name instead"
                    )
                },
            )

        entries = [(definition.name, _bound_value(definition)) for definition in definitions]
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

        honoured = [
            PartitionProperty.STRATEGY,
            PartitionProperty.CUTOFF,
            PartitionProperty.TABLE,
            PartitionProperty.DEFINITIONS,
        ]
        if not candidates:
            return _no_action(
                request,
                PartitionRetentionSuggestion,
                honoured=tuple(honoured),
            )
        operations = tuple(OracleDropPartitionStatement(self, table, name) for name in candidates)
        return _valued(
            request,
            PartitionRetentionSuggestion,
            operations,
            honoured=tuple(honoured),
        )
