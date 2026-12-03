# src/rhosocial/activerecord/backend/impl/oracle/suggestion/dml_returning_suggestion.py
"""Oracle's answer to the core DML-return suggestion protocol.

The answer is one policy value, not rendered SQL: the caller picks the read
mechanism, the backend keeps the ``RETURNING ... INTO`` output bind. Oracle has
no ``last_insert_id``, so a table without a usable returning path falls back to
a follow-up read keyed by a natural, caller-supplied or predicate key.

The answer is operation-aware. ``RETURNING INTO`` is immediate for INSERT,
UPDATE and DELETE alike, so all three prefer it when the matching
``supports_returning_*`` probe is true. Without it, an INSERT or UPDATE reads
after the write by a key the row now has, while a DELETE must read before the
write because the row is gone afterwards.

The version gate is the dialect's own ``supports_returning_*``; the request
never carries a version.
"""

from typing import Optional

from rhosocial.activerecord.backend.suggestion.definitions import (
    DMLOperation,
    DMLReturningRequest,
    DMLReturningSuggestion,
    FollowUpKeySource,
    FollowUpTiming,
    ObjectKind,
    ReturningColumns,
    ReturningConsistency,
    ReturningMechanism,
    ReturningResult,
    ReturningScope,
    ReturningValueType,
    follow_up_read,
)


def _returning_into_plan(bulk: bool) -> DMLReturningSuggestion:
    """The output-bind answer; a bulk request is filled one row at a time."""
    return DMLReturningSuggestion(
        writable=True,
        mechanism=ReturningMechanism.RETURNING_INTO,
        result=ReturningResult.ROW,
        columns=ReturningColumns.ANY,
        value_type=ReturningValueType.ANY,
        scope=ReturningScope.PER_ROW if bulk else ReturningScope.SINGLE,
        consistency=ReturningConsistency.NONE,
    )


def _follow_up_plan(
    key_source: FollowUpKeySource, *, timing: FollowUpTiming
) -> DMLReturningSuggestion:
    """A single-row read recipe; the consistency follows the timing."""
    consistency = (
        ReturningConsistency.SAME_TRANSACTION
        if timing is FollowUpTiming.BEFORE_WRITE
        else ReturningConsistency.SAME_SESSION
    )
    return DMLReturningSuggestion(
        writable=True,
        mechanism=ReturningMechanism.FOLLOW_UP,
        result=ReturningResult.ROW,
        columns=ReturningColumns.ANY,
        value_type=ReturningValueType.ANY,
        scope=ReturningScope.SINGLE,
        consistency=consistency,
        follow_up=follow_up_read(key_source, timing=timing, consistency=consistency),
    )


def _insert_follow_up_key(request: DMLReturningRequest) -> Optional[FollowUpKeySource]:
    """A caller-supplied key wins over the model's declared natural key."""
    if request.caller_key:
        return FollowUpKeySource.PRIMARY_KEY
    if request.natural_key:
        return FollowUpKeySource.NATURAL_KEY
    return None


def _write_follow_up_key(request: DMLReturningRequest) -> FollowUpKeySource:
    """UPDATE/DELETE read by the new primary key or by the write predicate."""
    if request.caller_key:
        return FollowUpKeySource.PRIMARY_KEY
    return FollowUpKeySource.WRITE_PREDICATE


class OracleDMLReturningSuggestionMixin:
    """Answer how an Oracle INSERT/UPDATE/DELETE hands a row to the caller."""

    def suggest_dml_returning(self, request: DMLReturningRequest) -> DMLReturningSuggestion:
        """Answer ``RETURNING INTO`` or a follow-up recipe per operation.

        A view is refused outright. A table write uses the output bind Oracle's
        grammar provides; the driver has no array-bound ``RETURNING INTO`` for
        ``executemany()``, but the backend's bulk path loops one statement per
        row and fills each output bind, so a bulk request is answered per row.
        With no returning path, INSERT and UPDATE read after the write, while
        DELETE reads before it, since the row no longer exists afterwards.
        """
        if request.object_kind is ObjectKind.VIEW:
            return _NOT_WRITABLE

        if request.operation is DMLOperation.INSERT:
            if self.supports_returning_insert():
                return _returning_into_plan(request.bulk)
            key_source = _insert_follow_up_key(request)
            if key_source is None:
                return _NO_MECHANISM
            return _follow_up_plan(key_source, timing=FollowUpTiming.AFTER_WRITE)

        if request.operation is DMLOperation.UPDATE:
            if self.supports_returning_update():
                return _returning_into_plan(request.bulk)
            return _follow_up_plan(_write_follow_up_key(request), timing=FollowUpTiming.AFTER_WRITE)

        if self.supports_returning_delete():
            return _returning_into_plan(request.bulk)
        return _follow_up_plan(_write_follow_up_key(request), timing=FollowUpTiming.BEFORE_WRITE)


_NOT_WRITABLE = DMLReturningSuggestion(
    writable=False,
    mechanism=ReturningMechanism.NONE,
    result=ReturningResult.NONE,
    columns=ReturningColumns.NONE,
    value_type=ReturningValueType.NONE,
    scope=ReturningScope.NONE,
    consistency=ReturningConsistency.NONE,
)

_NO_MECHANISM = DMLReturningSuggestion(
    writable=True,
    mechanism=ReturningMechanism.NONE,
    result=ReturningResult.NONE,
    columns=ReturningColumns.NONE,
    value_type=ReturningValueType.NONE,
    scope=ReturningScope.NONE,
    consistency=ReturningConsistency.NONE,
)


__all__ = ["OracleDMLReturningSuggestionMixin"]
