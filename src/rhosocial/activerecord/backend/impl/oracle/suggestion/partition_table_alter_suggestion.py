# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_table_alter_suggestion.py
"""Oracle's partition table-alter suggestion.

Oracle's ``COALESCE PARTITION`` clause carries no target count: each
statement coalesces exactly one hash partition. A request that asks for any
other count cannot be expressed by this DDL, so it is declined explicitly
rather than silently reduced to a single coalesce.
"""

from __future__ import annotations

from typing import Dict

from rhosocial.activerecord.backend.suggestion import (
    PartitionFallback,
    PartitionProperty,
    PartitionRequest,
    PartitionStrategy,
    PartitionTableAlterSuggestion,
    partition_property_reports,
)

from ..expression.operators.partition_lifecycle import OracleCoalescePartitionExpression
from ._common import OraclePartitionSuggestionBase, _word

__all__ = ["OraclePartitionTableAlterSuggestionMixin"]

_REBUILD = (PartitionFallback.REBUILD,)
_STRATEGY = PartitionProperty.STRATEGY
_TABLE = PartitionProperty.TABLE


class OraclePartitionTableAlterSuggestionMixin(OraclePartitionSuggestionBase):
    """Suggest COALESCE for HASH; every other strategy has no mechanism."""

    def suggest_partition_table_alter(
        self, request: PartitionRequest
    ) -> PartitionTableAlterSuggestion:
        """Suggest coalescing a hash partition, or report no mechanism.

        ``HASH`` is the only strategy Oracle can shrink in place: the
        suggestion renders the count-less ``ALTER TABLE ... COALESCE
        PARTITION`` and is gated on :meth:`supports_coalesce_partition`.
        Oracle's statement coalesces one partition at a time and takes no
        target count, so a request asking for a count other than 1 is declined
        (``False``) instead of being silently collapsed to one coalesce.
        RANGE, LIST, INTERVAL, REFERENCE and composite tables cannot change
        their scheme in place, so changing them is a rebuild (new table,
        copy, swap) and the honest answer is the explicit "no mechanism"
        state.
        """
        word = _word(request.strategy)
        if word != PartitionStrategy.HASH or not self.supports_coalesce_partition():
            if word == PartitionStrategy.HASH:
                reason = "this Oracle version does not support COALESCE PARTITION"
                honoured = [_STRATEGY]
                reasons: Dict[str, str] = {_TABLE: "the target table was not examined"}
            else:
                reason = (
                    f"{word or '<empty>'} tables have no in-place shrink; "
                    "Oracle only coalesces HASH partitions"
                )
                honoured = []
                reasons: Dict[str, str] = {
                    _STRATEGY: reason,
                    _TABLE: "the target table was not examined",
                }
            return PartitionTableAlterSuggestion(
                False,
                alternatives=_REBUILD,
                reason=reason,
                property_reports=partition_property_reports(request.requested, honoured, reasons),
            )
        table = self._suggestion_table(request)
        if table is None:
            return PartitionTableAlterSuggestion(
                False,
                reason="COALESCE PARTITION requires a target table",
                property_reports=partition_property_reports(
                    request.requested,
                    (_STRATEGY,),
                    {_TABLE: "COALESCE PARTITION requires a target table"},
                ),
            )
        count = request.count
        if count is not None and (
            isinstance(count, bool) or not isinstance(count, int) or count != 1
        ):
            return PartitionTableAlterSuggestion(
                False,
                reason=(
                    "Oracle's COALESCE PARTITION takes no target count and "
                    "coalesces exactly one partition"
                ),
                property_reports=partition_property_reports(request.requested, request.requested),
            )
        return PartitionTableAlterSuggestion(
            (OracleCoalescePartitionExpression(self, table),),
            property_reports=partition_property_reports(request.requested, request.requested),
        )
