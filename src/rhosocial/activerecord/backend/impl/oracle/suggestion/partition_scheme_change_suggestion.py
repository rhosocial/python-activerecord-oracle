# src/rhosocial/activerecord/backend/impl/oracle/suggestion/partition_scheme_change_suggestion.py
"""Oracle's partition-scheme-change suggestion.

This is the migration-time counterpart of the partition-lifecycle suggestions:
the frozen point carries the old and new partition declarations (method, keys,
and -- when declared -- a HASH partition count), and the answer reuses the
existing node set only where Oracle really can change a scheme in place.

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

from rhosocial.activerecord.backend.suggestion import (
    PartitionProperty,
    PartitionRequest,
    PartitionSchemeChangeSuggestion,
    PartitionStrategy,
)
from rhosocial.activerecord.backend.suggestion.definitions.change_plan import (
    ChangePointFallback,
)

from ._change_common import answer, projection_params, refuse

__all__ = ["OraclePartitionSchemeChangeSuggestionMixin"]

_HASH = PartitionStrategy.HASH

# The point fields this answer reads: the table and the live declarations on
# both sides. Adding or removing partitioning leaves one of them absent; that
# absence is reported rather than mistaken for a malformed declaration.
_REQUESTED = ("table_name", "old_partition_declaration", "new_partition_declaration")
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
        self, point: PartitionSchemeChangeSuggestion
    ) -> PartitionSchemeChangeSuggestion:
        """Answer with a real COALESCE chain only for a one-step HASH shrink.

        Both projections are decoded from the frozen point. Equal (or both
        absent) schemes need no action (``None``). A HASH table whose partition
        count drops by exactly one is expressed with the existing
        ``OracleCoalescePartitionExpression`` through
        ``suggest_partition_table_alter``. Everything else is a rebuild, which
        this backend declines explicitly (``False``) rather than fake.
        """
        old_raw = point.old_partition
        new_raw = point.new_partition
        if old_raw is None and new_raw is None:
            return answer(point, None, requested=_REQUESTED)
        if old_raw == new_raw:
            return answer(point, None, requested=_REQUESTED)

        old = projection_params(old_raw)
        new = projection_params(new_raw)
        if old is None or new is None:
            # Adding or removing partitioning entirely requires a table rebuild.
            if old_raw is None:
                honoured = ("table_name", "new_partition_declaration")
                reasons = {"old_partition_declaration": _REASON_ADD}
                reason = _REASON_ADD
            elif new_raw is None:
                honoured = ("table_name", "old_partition_declaration")
                reasons = {"new_partition_declaration": _REASON_REMOVE}
                reason = _REASON_REMOVE
            else:
                honoured = ("table_name",)
                reason = "the frozen partition projection could not be decoded"
                reasons = {
                    "old_partition_declaration": reason,
                    "new_partition_declaration": reason,
                }
            return refuse(
                point,
                reason,
                alternatives=_ALTERNATIVES,
                requested=_REQUESTED,
                honoured=honoured,
                reasons=reasons,
            )

        old_method = _method(old)
        new_method = _method(new)
        if old_method != new_method:
            # Changing the partitioning method is a rebuild, not an in-place DDL.
            return refuse(
                point,
                _REASON_METHOD,
                alternatives=_ALTERNATIVES,
                requested=_REQUESTED,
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
                # removes one partition. Reuse the existing table-alter
                # suggestion so capability gating and SQL stay in one place.
                altered = self.suggest_partition_table_alter(
                    PartitionRequest.for_table_alter(
                        _HASH,
                        table=point.table_name,
                        count=1,
                        requested=(PartitionProperty.TABLE, PartitionProperty.STRATEGY),
                    )
                )
                if altered.operations is False:
                    reason = altered.reason or _REASON_HASH
                    honoured = list(_REQUESTED)
                    reasons = None
                    if not (isinstance(point.table_name, str) and point.table_name.strip()):
                        honoured.remove("table_name")
                        reasons = {"table_name": reason}
                    return refuse(
                        point,
                        reason,
                        alternatives=altered.alternatives or _ALTERNATIVES,
                        requested=_REQUESTED,
                        honoured=honoured,
                        reasons=reasons,
                    )
                return answer(point, altered.operations, requested=_REQUESTED)
            # Any other HASH count change (grow, or shrink by more than one)
            # cannot be a single count-less coalesce.
            return refuse(
                point,
                _REASON_HASH,
                alternatives=_ALTERNATIVES,
                requested=_REQUESTED,
            )

        # RANGE / LIST / INTERVAL / REFERENCE cannot change their scheme in
        # place; the honest answer is the explicit "no mechanism" state.
        return refuse(
            point,
            _REASON_OTHER,
            alternatives=_ALTERNATIVES,
            requested=_REQUESTED,
        )
