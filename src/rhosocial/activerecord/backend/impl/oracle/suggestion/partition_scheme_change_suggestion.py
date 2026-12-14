# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_scheme_change_suggestion.py
"""Oracle's partition-scheme-change suggestion.

This is the migration-time counterpart of the partition-lifecycle suggestions:
the frozen request carries the old and new partition declarations (method,
keys, and -- when declared -- a HASH partition count), and the answer reuses
the existing node set only where Oracle really can change a scheme in place.

The only such in-place change here is shrinking a HASH-partitioned table by one
partition: ``ALTER TABLE ... COALESCE PARTITION``. Oracle's clause is count-less
and HASH-only, so it is reused through ``suggest_partition_table_alter`` only
when the count drops by exactly one; any other shrink needs repeated
statements and is declined rather than silently collapsed. Changing the method,
the key columns, adding/removing partitioning altogether, or growing a HASH
table needs a rebuild (new table, copy, drop old) that this node set does not
expose. Statement-level ``IF EXISTS`` on such a rebuild is itself gated on 19c
RU 28 / 23ai (see ``mixins/if_exists.py``), so no rebuild DDL is fabricated.
"""

from __future__ import annotations

from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.suggestion import PartitionStrategy
from rhosocial.activerecord.backend.suggestion.definitions.change_plan import (
    ChangePointFallback,
    ChangePointProperty,
    PartitionSchemeChangeRequest,
    PartitionSchemeChangeSuggestion,
)

from ..expression.operators.partition_lifecycle import OracleCoalescePartitionExpression
from ._change_common import answer, projection_params, refuse

__all__ = ["OraclePartitionSchemeChangeSuggestionMixin"]

#: One immutable default: the request is frozen, so sharing it as a parameter
#: default is safe and the signature stays free of a call.
_DEFAULT_PARTITION_SCHEME_CHANGE_REQUEST = PartitionSchemeChangeRequest()

_HASH = PartitionStrategy.HASH

# The refusal names the change-point mechanism kind; what "rebuild" means here
# is spelled out in each reason ("... a table rebuild"), so no prose is lost.
# This point is one of the four change points, so it names the change-point
# family's own vocabulary, not the partition lifecycle's.
_ALTERNATIVES = (ChangePointFallback.REBUILD,)
_REASON_ADD = "adding partitioning requires a table rebuild"
_REASON_REMOVE = "removing partitioning requires a table rebuild"
_REASON_METHOD = "changing the partitioning method requires a table rebuild"
_REASON_HASH = (
    "Oracle's COALESCE PARTITION shrinks a HASH table by exactly one partition; "
    "growing, or shrinking by more than one, needs a table rebuild"
)
_REASON_OTHER = (
    "RANGE, LIST, INTERVAL and REFERENCE tables have no in-place scheme change; "
    "this needs a table rebuild"
)


def _method(projection: dict) -> str:
    """Read the strategy word from a frozen partition projection.

    A core ``PartitionClause`` projection carries ``method``; an Oracle HASH
    clause projects its own constructor instead, where the count key is the
    tell that the strategy is HASH (only HASH declares ``partitions_count``).
    """
    method = projection.get("method")
    if method:
        return str(method).strip().upper()
    if "partitions_count" in projection:
        return _HASH
    return ""


class OraclePartitionSchemeChangeSuggestionMixin:
    """Reuse COALESCE for a one-partition HASH shrink; decline all other changes."""

    def suggest_partition_scheme_change(
        self,
        request: PartitionSchemeChangeRequest = _DEFAULT_PARTITION_SCHEME_CHANGE_REQUEST,
    ) -> PartitionSchemeChangeSuggestion:
        """Answer with a real COALESCE chain only for a one-step HASH shrink.

        Both projections are decoded from the frozen request. Equal (or both
        absent) schemes need no action. A HASH table whose partition count
        drops by exactly one is expressed with the existing
        ``OracleCoalescePartitionExpression`` through
        ``suggest_partition_table_alter``. Everything else is a rebuild, which
        this backend declines explicitly rather than fakes.
        """
        old_raw = request.old_partition
        new_raw = request.new_partition
        if old_raw is None and new_raw is None:
            return answer(
                request,
                (),
                PartitionSchemeChangeSuggestion,
                reasons={
                    ChangePointProperty.OLD_PARTITION: "no partition scheme is declared",
                    ChangePointProperty.NEW_PARTITION: "no partition scheme is declared",
                },
            )
        if old_raw == new_raw:
            return answer(
                request,
                (),
                PartitionSchemeChangeSuggestion,
                reasons={
                    ChangePointProperty.OLD_PARTITION: "the scheme is unchanged",
                    ChangePointProperty.NEW_PARTITION: "the scheme is unchanged",
                },
            )

        old = projection_params(old_raw)
        new = projection_params(new_raw)
        if old is None or new is None:
            # Adding or removing partitioning entirely requires a table rebuild.
            if old_raw is None:
                honoured = (
                    ChangePointProperty.TABLE_NAME,
                    ChangePointProperty.NEW_PARTITION_DECLARATION,
                )
                reasons = {
                    ChangePointProperty.OLD_PARTITION: _REASON_ADD,
                    ChangePointProperty.OLD_PARTITION_DECLARATION: _REASON_ADD,
                }
                reason = _REASON_ADD
            elif new_raw is None:
                honoured = (
                    ChangePointProperty.TABLE_NAME,
                    ChangePointProperty.OLD_PARTITION_DECLARATION,
                )
                reasons = {
                    ChangePointProperty.NEW_PARTITION: _REASON_REMOVE,
                    ChangePointProperty.NEW_PARTITION_DECLARATION: _REASON_REMOVE,
                }
                reason = _REASON_REMOVE
            else:
                honoured = (ChangePointProperty.TABLE_NAME,)
                reason = "the frozen partition projection could not be decoded"
                reasons = {
                    ChangePointProperty.OLD_PARTITION: reason,
                    ChangePointProperty.NEW_PARTITION: reason,
                    ChangePointProperty.OLD_PARTITION_DECLARATION: reason,
                    ChangePointProperty.NEW_PARTITION_DECLARATION: reason,
                }
            return refuse(
                request,
                reason,
                alternatives=_ALTERNATIVES,
                answer_cls=PartitionSchemeChangeSuggestion,
                honoured=honoured,
                reasons=reasons,
            )

        old_method = _method(old)
        new_method = _method(new)
        if old_method != new_method:
            # Changing the partitioning method is a rebuild, not an in-place DDL.
            return refuse(
                request,
                _REASON_METHOD,
                alternatives=_ALTERNATIVES,
                answer_cls=PartitionSchemeChangeSuggestion,
            )

        if old_method == _HASH:
            old_count = old.get("partitions_count")
            new_count = new.get("partitions_count")
            if (
                isinstance(old_count, int)
                and not isinstance(old_count, bool)
                and isinstance(new_count, int)
                and not isinstance(new_count, bool)
                and new_count == old_count - 1
            ):
                # COALESCE PARTITION is count-less and HASH-only: one statement
                # removes one partition, and the coalesce suggestion is the one
                # place that owns its capability gate.
                if not (isinstance(request.table_name, str) and request.table_name.strip()):
                    reason = "COALESCE PARTITION requires a table name"
                    return refuse(
                        request,
                        reason,
                        alternatives=_ALTERNATIVES,
                        answer_cls=PartitionSchemeChangeSuggestion,
                        honoured=(),
                        reasons={ChangePointProperty.TABLE_NAME: reason},
                    )
                if not self.supports_coalesce_partition():
                    return refuse(
                        request,
                        "this Oracle version does not support COALESCE PARTITION",
                        alternatives=_ALTERNATIVES,
                        answer_cls=PartitionSchemeChangeSuggestion,
                    )
                return answer(
                    request,
                    (
                        OracleCoalescePartitionExpression(
                            self, Table(self, request.table_name)
                        ),
                    ),
                    PartitionSchemeChangeSuggestion,
                )
            # Any other HASH count change (grow, or shrink by more than one)
            # cannot be a single count-less coalesce.
            return refuse(
                request,
                _REASON_HASH,
                alternatives=_ALTERNATIVES,
                answer_cls=PartitionSchemeChangeSuggestion,
            )

        # RANGE / LIST / INTERVAL / REFERENCE cannot change their scheme in
        # place; the honest answer is the explicit "no mechanism" state.
        return refuse(
            request,
            _REASON_OTHER,
            alternatives=_ALTERNATIVES,
            answer_cls=PartitionSchemeChangeSuggestion,
        )
