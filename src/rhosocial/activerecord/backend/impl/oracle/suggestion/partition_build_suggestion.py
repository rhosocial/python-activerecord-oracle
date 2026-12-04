# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_build_suggestion.py
"""Oracle's partition build suggestion.

Suggests the inline ``PARTITION BY`` clause for CREATE TABLE across Oracle's
five strategies (RANGE / LIST / HASH / INTERVAL / REFERENCE). A real clause node
is returned when the request supplies a usable key/definition set and the
dialect's capability probes allow it; otherwise the explicit "unsupported" state
(``False``).
"""

from __future__ import annotations

from typing import Optional

from rhosocial.activerecord.backend.suggestion import (
    PartitionBuildSuggestion,
    PartitionRequest,
    partition_property_reports,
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
    _word,
)

__all__ = ["OraclePartitionBuildSuggestionMixin"]

_REFERENCE_REASONS = {
    "keys": "reference partitioning takes no key columns",
    "definitions": "reference partitions inherit their definitions from the parent",
}


def _interval_expression(request: PartitionRequest) -> Optional[BaseExpression]:
    """Return the INTERVAL expression carried by the request, if any.

    ``PartitionRequest`` has no dedicated interval field; an INTERVAL build
    carries the one expression it needs as the request's extra partition entry.
    """
    for candidate in request.partitions:
        if isinstance(candidate, BaseExpression):
            return candidate
    return None


class OraclePartitionBuildSuggestionMixin(OraclePartitionSuggestionBase):
    """Suggest the inline ``PARTITION BY`` clause for Oracle CREATE TABLE."""

    def suggest_partition_build(self, request: PartitionRequest) -> PartitionBuildSuggestion:
        """Suggest the inline ``PARTITION BY`` clause for CREATE TABLE."""
        word = _word(request.strategy)
        if word not in _ALL_STRATEGIES:
            reason = f"Oracle has no partition-by {word or '<empty>'} strategy"
            return PartitionBuildSuggestion(
                False,
                reason=reason,
                property_reports=partition_property_reports(
                    request.requested,
                    (),
                    {
                        "strategy": reason,
                        "keys": "keys were not examined: the strategy is unknown",
                        "definitions": "definitions were not examined: the strategy is unknown",
                    },
                ),
            )

        subpartition_by = self._suggestion_subpartition_by(request)
        if word == _REFERENCE:
            constraint = request.source
            if (
                not self.supports_reference_partitioning()
                or not isinstance(constraint, str)
                or not constraint.strip()
            ):
                if not self.supports_reference_partitioning():
                    reason = "this Oracle version does not support reference partitioning"
                else:
                    reason = "reference partitioning requires an fk_constraint name"
                return PartitionBuildSuggestion(
                    False,
                    reason=reason,
                    property_reports=partition_property_reports(
                        request.requested, ("strategy",), _REFERENCE_REASONS
                    ),
                )
            return PartitionBuildSuggestion(
                (OracleReferencePartitionClause(self, constraint),),
                property_reports=partition_property_reports(
                    request.requested, ("strategy",), _REFERENCE_REASONS
                ),
            )

        keys = self._suggestion_keys(request)
        definitions = self._suggestion_definitions(request)

        if word == _INTERVAL:
            interval = _interval_expression(request)
            if (
                not self.supports_interval_partitioning()
                or not keys
                or len(keys) != 1
                or not isinstance(interval, BaseExpression)
                or not definitions
            ):
                honoured = ["strategy"]
                reasons = {}
                if keys and len(keys) == 1:
                    honoured.append("keys")
                else:
                    reasons["keys"] = "interval partitioning requires exactly one key column"
                if definitions:
                    honoured.append("definitions")
                else:
                    reasons["definitions"] = (
                        "interval partitioning requires at least one partition definition"
                    )
                if not self.supports_interval_partitioning():
                    reason = "this Oracle version does not support interval partitioning"
                elif not isinstance(interval, BaseExpression):
                    reason = "interval partitioning requires an INTERVAL expression"
                elif not definitions:
                    reason = "interval partitioning requires at least one partition definition"
                else:
                    reason = "interval partitioning requires exactly one key column"
                return PartitionBuildSuggestion(
                    False,
                    reason=reason,
                    property_reports=partition_property_reports(
                        request.requested, honoured, reasons
                    ),
                )
            return PartitionBuildSuggestion(
                (
                    OracleIntervalPartitionClause(
                        self, keys, interval=interval, partitions=definitions
                    ),
                ),
                property_reports=partition_property_reports(request.requested, request.requested),
            )

        if not keys or not self.supports_table_partitioning():
            honoured = ["strategy"]
            reasons = {}
            if keys:
                honoured.append("keys")
            else:
                reasons["keys"] = "table partitioning requires at least one key column"
            if definitions:
                honoured.append("definitions")
            else:
                reasons["definitions"] = "no partition definitions were supplied"
            if not keys:
                reason = "table partitioning requires at least one key column"
            else:
                reason = "this Oracle version does not support table partitioning"
            return PartitionBuildSuggestion(
                False,
                reason=reason,
                property_reports=partition_property_reports(request.requested, honoured, reasons),
            )

        if word == _RANGE:
            if not definitions or not self.supports_range_table_partitioning():
                if not definitions:
                    reason = "range partitioning requires at least one partition definition"
                else:
                    reason = "this Oracle version does not support range partitioning"
                honoured = ["strategy", "keys"]
                reasons = {}
                if definitions:
                    honoured.append("definitions")
                else:
                    reasons["definitions"] = reason
                return PartitionBuildSuggestion(
                    False,
                    reason=reason,
                    property_reports=partition_property_reports(
                        request.requested, honoured, reasons
                    ),
                )
            clause = OraclePartitionByRange(
                self, keys, partitions=definitions, subpartition_by=subpartition_by
            )
        elif word == "LIST":
            if not definitions or not self.supports_list_table_partitioning():
                if not definitions:
                    reason = "list partitioning requires at least one partition definition"
                else:
                    reason = "this Oracle version does not support list partitioning"
                honoured = ["strategy", "keys"]
                reasons = {}
                if definitions:
                    honoured.append("definitions")
                else:
                    reasons["definitions"] = reason
                return PartitionBuildSuggestion(
                    False,
                    reason=reason,
                    property_reports=partition_property_reports(
                        request.requested, honoured, reasons
                    ),
                )
            clause = OraclePartitionByList(
                self, keys, partitions=definitions, subpartition_by=subpartition_by
            )
        else:  # HASH
            count = request.count
            if count is not None and (
                isinstance(count, bool) or not isinstance(count, int) or count <= 0
            ):
                honoured = ["strategy", "keys"]
                reasons = {}
                if definitions:
                    honoured.append("definitions")
                else:
                    reasons["definitions"] = "no partition definitions were supplied"
                return PartitionBuildSuggestion(
                    False,
                    reason="hash partitions_count must be a positive integer",
                    property_reports=partition_property_reports(
                        request.requested, honoured, reasons
                    ),
                )
            if not definitions and count is None:
                return PartitionBuildSuggestion(
                    False,
                    reason="hash partitioning requires partition definitions or a partitions_count",
                    property_reports=partition_property_reports(
                        request.requested,
                        ("strategy", "keys"),
                        {"definitions": "no partition definitions were supplied"},
                    ),
                )
            if not self.supports_hash_table_partitioning():
                honoured = ["strategy", "keys"]
                reasons = {}
                if definitions:
                    honoured.append("definitions")
                else:
                    reasons["definitions"] = "no partition definitions were supplied"
                return PartitionBuildSuggestion(
                    False,
                    reason="this Oracle version does not support hash partitioning",
                    property_reports=partition_property_reports(
                        request.requested, honoured, reasons
                    ),
                )
            clause = OraclePartitionByHash(
                self,
                keys,
                partitions_count=count,
                partitions=definitions,
                subpartition_by=subpartition_by,
            )
        if word == "HASH" and not definitions:
            reports = partition_property_reports(
                request.requested,
                ("strategy", "keys"),
                {"definitions": "hash partitions were sized by partitions_count"},
            )
        else:
            reports = partition_property_reports(request.requested, request.requested)
        return PartitionBuildSuggestion((clause,), property_reports=reports)
