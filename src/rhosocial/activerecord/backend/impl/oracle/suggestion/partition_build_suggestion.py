# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_build_suggestion.py
"""Oracle's partition create suggestion."""

from __future__ import annotations

from typing import Optional

from rhosocial.activerecord.backend.suggestion import (
    PartitionBuildRequest,
    PartitionBuildSuggestion,
    PartitionOperation,
    PartitionProperty,
    PartitionStrategy,
)

from ....expression.bases import BaseExpression
from ..expression.query_parts.partition import (
    OracleIntervalPartitionClause,
    OraclePartitionByHash,
    OraclePartitionByList,
    OraclePartitionByRange,
    OracleReferencePartitionClause,
)
from ._common import (
    _ALL_STRATEGIES,
    _INTERVAL,
    _RANGE,
    _REFERENCE,
    OraclePartitionSuggestionBase,
    _refused,
    _valued,
    _word,
)

__all__ = ["OraclePartitionBuildSuggestionMixin"]


def _interval_expression(request: PartitionBuildRequest) -> Optional[BaseExpression]:
    """Return the INTERVAL expression carried by the request, if any."""
    interval = request.interval
    if interval is not None:
        return interval if isinstance(interval, BaseExpression) else None
    for candidate in request.definitions:
        if isinstance(candidate, BaseExpression):
            return candidate
    return None


class OraclePartitionBuildSuggestionMixin(OraclePartitionSuggestionBase):
    """Suggest the inline ``PARTITION BY`` clause for Oracle CREATE TABLE."""

    def suggest_partition_build(self, request: PartitionBuildRequest) -> PartitionBuildSuggestion:
        word = _word(request.strategy)
        if word not in _ALL_STRATEGIES:
            return _refused(
                request,
                PartitionBuildSuggestion,
                alternatives=(PartitionOperation.BUILD,),
                reasons={
                    PartitionProperty.STRATEGY: (
                        f"Oracle has no partition-by {word or '<empty>'} strategy"
                    )
                },
            )

        subpartition_by = self._suggestion_subpartition_by(request)

        if word == _REFERENCE:
            constraint = request.source
            if not self.supports_reference_partitioning():
                return _refused(
                    request,
                    PartitionBuildSuggestion,
                    honoured=(PartitionProperty.STRATEGY,),
                    reasons={
                        PartitionProperty.STRATEGY: (
                            "this Oracle version does not support reference partitioning"
                        )
                    },
                )
            if not isinstance(constraint, str) or not constraint.strip():
                return _refused(
                    request,
                    PartitionBuildSuggestion,
                    honoured=(PartitionProperty.STRATEGY,),
                    reasons={
                        PartitionProperty.SOURCE: (
                            "reference partitioning requires an fk_constraint name"
                        )
                    },
                )
            return _valued(
                request,
                PartitionBuildSuggestion,
                (OracleReferencePartitionClause(self, constraint),),
                honoured=(PartitionProperty.STRATEGY,),
                reasons={
                    PartitionProperty.KEYS: "reference partitioning takes no key columns",
                    PartitionProperty.DEFINITIONS: (
                        "reference partitions inherit their definitions from the parent"
                    ),
                },
            )

        keys = self._suggestion_keys(request)
        definitions = self._suggestion_definitions(request)

        if word == _INTERVAL:
            interval = _interval_expression(request)
            honoured = [PartitionProperty.STRATEGY]
            reasons = {}
            if keys and len(keys) == 1:
                honoured.append(PartitionProperty.KEYS)
            else:
                reasons[PartitionProperty.KEYS] = (
                    "interval partitioning requires exactly one key column"
                )
            if definitions:
                honoured.append(PartitionProperty.DEFINITIONS)
            else:
                reasons[PartitionProperty.DEFINITIONS] = (
                    "interval partitioning requires at least one partition definition"
                )
            if not self.supports_interval_partitioning():
                reasons[PartitionProperty.INTERVAL] = (
                    "this Oracle version does not support interval partitioning"
                )
                return _refused(
                    request,
                    PartitionBuildSuggestion,
                    honoured=tuple(honoured),
                    reasons=reasons,
                )
            if not isinstance(interval, BaseExpression):
                reasons[PartitionProperty.INTERVAL] = (
                    "interval partitioning requires an INTERVAL expression"
                )
                return _refused(
                    request,
                    PartitionBuildSuggestion,
                    honoured=tuple(honoured),
                    reasons=reasons,
                )
            if reasons:
                return _refused(
                    request,
                    PartitionBuildSuggestion,
                    honoured=tuple(honoured),
                    reasons=reasons,
                )
            return _valued(
                request,
                PartitionBuildSuggestion,
                (
                    OracleIntervalPartitionClause(
                        self, keys, interval=interval, partitions=definitions
                    ),
                ),
                honoured=(
                    PartitionProperty.STRATEGY,
                    PartitionProperty.KEYS,
                    PartitionProperty.DEFINITIONS,
                ),
            )

        if not keys or not self.supports_table_partitioning():
            return _refused(
                request,
                PartitionBuildSuggestion,
                honoured=(PartitionProperty.STRATEGY,) if keys else (),
                reasons={
                    PartitionProperty.KEYS: (
                        "table partitioning requires at least one key column"
                        if not keys
                        else "the key was read"
                    ),
                    PartitionProperty.STRATEGY: (
                        "this Oracle version does not support table partitioning"
                    ),
                },
            )

        if word == _RANGE:
            if not definitions or not self.supports_range_table_partitioning():
                return _refused(
                    request,
                    PartitionBuildSuggestion,
                    honoured=(PartitionProperty.STRATEGY, PartitionProperty.KEYS),
                    reasons={
                        PartitionProperty.DEFINITIONS: (
                            "range partitioning requires at least one partition definition"
                        ),
                        PartitionProperty.STRATEGY: (
                            "this Oracle version does not support range partitioning"
                        ),
                    },
                )
            clause = OraclePartitionByRange(
                self, keys, partitions=definitions, subpartition_by=subpartition_by
            )
        elif word == PartitionStrategy.LIST:
            if not definitions or not self.supports_list_table_partitioning():
                return _refused(
                    request,
                    PartitionBuildSuggestion,
                    honoured=(PartitionProperty.STRATEGY, PartitionProperty.KEYS),
                    reasons={
                        PartitionProperty.DEFINITIONS: (
                            "list partitioning requires at least one partition definition"
                        ),
                        PartitionProperty.STRATEGY: (
                            "this Oracle version does not support list partitioning"
                        ),
                    },
                )
            clause = OraclePartitionByList(
                self, keys, partitions=definitions, subpartition_by=subpartition_by
            )
        else:  # HASH
            count = request.count
            if count is not None and (
                isinstance(count, bool) or not isinstance(count, int) or count <= 0
            ):
                return _refused(
                    request,
                    PartitionBuildSuggestion,
                    honoured=(PartitionProperty.STRATEGY, PartitionProperty.KEYS),
                    reasons={
                        PartitionProperty.COUNT: (
                            "hash partitions_count must be a positive integer"
                        )
                    },
                )
            if not definitions and count is None:
                return _refused(
                    request,
                    PartitionBuildSuggestion,
                    honoured=(PartitionProperty.STRATEGY, PartitionProperty.KEYS),
                    reasons={
                        PartitionProperty.DEFINITIONS: (
                            "hash partitioning requires partition definitions or a partitions_count"
                        )
                    },
                )
            if not self.supports_hash_table_partitioning():
                return _refused(
                    request,
                    PartitionBuildSuggestion,
                    honoured=(PartitionProperty.STRATEGY, PartitionProperty.KEYS),
                    reasons={
                        PartitionProperty.STRATEGY: (
                            "this Oracle version does not support hash partitioning"
                        )
                    },
                )
            clause = OraclePartitionByHash(
                self,
                keys,
                partitions_count=count,
                partitions=definitions,
                subpartition_by=subpartition_by,
            )

        honoured = [PartitionProperty.STRATEGY, PartitionProperty.KEYS]
        reasons = {}
        if definitions:
            honoured.append(PartitionProperty.DEFINITIONS)
        elif word == PartitionStrategy.HASH:
            reasons[PartitionProperty.DEFINITIONS] = (
                "hash partitions were sized by partitions_count"
            )
        else:
            reasons[PartitionProperty.DEFINITIONS] = "no partition definitions were supplied"
        return _valued(
            request,
            PartitionBuildSuggestion,
            (clause,),
            honoured=tuple(honoured),
            reasons=reasons,
        )
