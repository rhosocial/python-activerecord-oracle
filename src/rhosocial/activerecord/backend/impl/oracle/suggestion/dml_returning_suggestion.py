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

Every follow-up shares the write's transaction (``SAME_TRANSACTION``): a read
outside it could observe a version the write did not produce, which is not a
read-back at all. A before-write read also takes a row lock
(``FollowUpLock.ROW``) so another transaction cannot replace the row between the
read and the delete. Oracle has no ``NOWAIT`` on UPDATE/DELETE, and ``FOR
UPDATE NOWAIT`` raises ORA-00054 when the row is busy, so a locking pre-read
uses a plain ``FOR UPDATE`` and waits instead of failing. A locked read carries
no row limit, because Oracle rejects ``FOR UPDATE`` combined with row limiting
(ORA-02014); the dialect reports no ``FOR UPDATE`` support before 23ai, and a
DELETE that would need a pre-read there answers ``NONE`` rather than presenting
an unlocked read as a stable one.

The version gate is the dialect's own ``supports_returning_*``; the request
never carries a version.
"""

from typing import Optional

from rhosocial.activerecord.backend.suggestion import suggestion_property_reports
from rhosocial.activerecord.backend.suggestion.definitions import (
    DMLOperation,
    DMLReturningRequest,
    DMLReturningSuggestion,
    FollowUpKeySource,
    FollowUpLock,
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

# The six request facts every answer reports on. A caller must be able to tell
# which of them the mechanism actually used and which it could not.
_REQUESTED = ("object_kind", "primary_key", "natural_key", "caller_key", "bulk", "operation")


def _returning_into_plan(request: DMLReturningRequest) -> DMLReturningSuggestion:
    """The output-bind answer; a bulk request is filled one row at a time."""
    return DMLReturningSuggestion(
        writable=True,
        mechanism=ReturningMechanism.RETURNING_INTO,
        result=ReturningResult.ROW,
        columns=ReturningColumns.ANY,
        value_type=ReturningValueType.ANY,
        scope=ReturningScope.PER_ROW if request.bulk else ReturningScope.SINGLE,
        consistency=ReturningConsistency.NONE,
        property_reports=suggestion_property_reports(_REQUESTED, _REQUESTED),
    )


def _follow_up_plan(
    request: DMLReturningRequest,
    key_source: FollowUpKeySource,
    *,
    timing: FollowUpTiming,
    lock: FollowUpLock,
) -> DMLReturningSuggestion:
    """A single-row read recipe; the lock is decided by the caller."""
    consistency = ReturningConsistency.SAME_TRANSACTION
    honoured = list(_REQUESTED)
    reasons = None
    if request.bulk:
        # The recipe is one row; a batch is read once per row by the caller.
        honoured.remove("bulk")
        reasons = {"bulk": "a follow-up read answers one row at a time"}
    return DMLReturningSuggestion(
        writable=True,
        mechanism=ReturningMechanism.FOLLOW_UP,
        result=ReturningResult.ROW,
        columns=ReturningColumns.ANY,
        value_type=ReturningValueType.ANY,
        scope=ReturningScope.SINGLE,
        consistency=consistency,
        follow_up=follow_up_read(key_source, timing=timing, consistency=consistency, lock=lock),
        property_reports=suggestion_property_reports(_REQUESTED, honoured, reasons),
    )


def _not_writable() -> DMLReturningSuggestion:
    """A view is refused outright; every request fact is left unexamined."""
    reason = "a view is not assumed writable"
    reasons = {
        name: "the property was not examined because a view is not writable" for name in _REQUESTED
    }
    reasons["object_kind"] = reason
    return DMLReturningSuggestion(
        writable=False,
        mechanism=ReturningMechanism.NONE,
        result=ReturningResult.NONE,
        columns=ReturningColumns.NONE,
        value_type=ReturningValueType.NONE,
        scope=ReturningScope.NONE,
        consistency=ReturningConsistency.NONE,
        alternatives=("insert into a writable table instead",),
        reason=reason,
        property_reports=suggestion_property_reports(_REQUESTED, (), reasons),
    )


def _no_mechanism() -> DMLReturningSuggestion:
    """A table with no returning path and no key to follow up on."""
    reason = (
        "the table has no returning path and no key identifies the new row; "
        "Oracle has no last_insert_id follow-up"
    )
    honoured = ("object_kind", "bulk", "operation")
    reasons = {
        "primary_key": "a primary key alone cannot be read back without RETURNING INTO",
        "natural_key": "no natural key was supplied to identify the new row",
        "caller_key": "no caller-supplied key was supplied to identify the new row",
    }
    return DMLReturningSuggestion(
        writable=True,
        mechanism=ReturningMechanism.NONE,
        result=ReturningResult.NONE,
        columns=ReturningColumns.NONE,
        value_type=ReturningValueType.NONE,
        scope=ReturningScope.NONE,
        consistency=ReturningConsistency.NONE,
        alternatives=(
            "supply a caller key",
            "declare a natural key",
            "use RETURNING INTO on a version that supports it",
        ),
        reason=reason,
        property_reports=suggestion_property_reports(_REQUESTED, honoured, reasons),
    )


def _no_stable_pre_read() -> DMLReturningSuggestion:
    """A DELETE that needs a stable pre-read on a server that cannot lock one."""
    reason = (
        "this Oracle release cannot take a stable row lock on the row-limiting "
        "or composite SELECT a pre-read needs (ORA-02014), so a deleted row "
        "cannot be read back with a guaranteed stable read"
    )
    return DMLReturningSuggestion(
        writable=True,
        mechanism=ReturningMechanism.NONE,
        result=ReturningResult.NONE,
        columns=ReturningColumns.NONE,
        value_type=ReturningValueType.NONE,
        scope=ReturningScope.NONE,
        consistency=ReturningConsistency.NONE,
        alternatives=(
            "delete one row at a time and use RETURNING INTO",
            "run on Oracle 23ai or newer where a locked follow-up read is available",
            "delete without keep_snapshot if a frozen row is not required",
        ),
        reason=reason,
        property_reports=suggestion_property_reports(_REQUESTED, _REQUESTED),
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
        grammar provides. A multi-row ``RETURNING INTO`` does not fail, but every
        output bind comes back as one row whose columns are lists, not as one
        row per affected row, so a bulk DELETE cannot use it to describe each
        deleted row. A bulk DELETE therefore reads the rows before the write,
        holding their rows with ``FOR UPDATE`` until the delete commits. With no
        returning path, INSERT and UPDATE read after the write, while DELETE
        reads before it, since the row no longer exists afterwards.
        """
        if request.object_kind is ObjectKind.VIEW:
            return _not_writable()

        if request.operation is DMLOperation.INSERT:
            if self.supports_returning_insert():
                return _returning_into_plan(request)
            key_source = _insert_follow_up_key(request)
            if key_source is None:
                return _no_mechanism()
            return _follow_up_plan(
                request,
                key_source,
                timing=FollowUpTiming.AFTER_WRITE,
                lock=FollowUpLock.NONE,
            )

        if request.operation is DMLOperation.UPDATE:
            if self.supports_returning_update():
                return _returning_into_plan(request)
            return _follow_up_plan(
                request,
                _write_follow_up_key(request),
                timing=FollowUpTiming.AFTER_WRITE,
                lock=FollowUpLock.NONE,
            )

        # A pre-read must hold the row until the delete commits, or another
        # transaction can swap it in between. Core executes it without a row
        # limit, because Oracle rejects FOR UPDATE combined with row limiting
        # (ORA-02014); releases before 23ai report no FOR UPDATE support, so a
        # DELETE that needs a pre-read there refuses rather than reads unlocked.
        if request.bulk:
            # One statement over an IN predicate. RETURNING INTO accepts the
            # multi-row statement but folds every value into lists inside a
            # single row; it never yields one row per deleted row.
            if not self.supports_for_update():
                return _no_stable_pre_read()
            return _follow_up_plan(
                request,
                _write_follow_up_key(request),
                timing=FollowUpTiming.BEFORE_WRITE,
                lock=FollowUpLock.ROW,
            )
        if self.supports_returning_delete():
            return _returning_into_plan(request)
        if not self.supports_for_update():
            return _no_stable_pre_read()
        return _follow_up_plan(
            request,
            _write_follow_up_key(request),
            timing=FollowUpTiming.BEFORE_WRITE,
            lock=FollowUpLock.ROW,
        )


__all__ = ["OracleDMLReturningSuggestionMixin"]
