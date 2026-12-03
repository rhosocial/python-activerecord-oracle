# src/rhosocial/activerecord/backend/impl/oracle/suggestion/dml_returning_suggestion.py
"""Oracle's answer to the core insert-return suggestion protocol.

The answer is one policy value, not rendered SQL: the caller picks the read
mechanism, the backend keeps the ``RETURNING ... INTO`` output bind. Oracle has
no ``last_insert_id``, so a table without a usable returning path falls back to
a follow-up read only when some unique key exists to read by.
"""

from rhosocial.activerecord.backend.suggestion.definitions import (
    DMLReturningRequest,
    DMLReturningSuggestion,
    ObjectKind,
    ReturningColumns,
    ReturningConsistency,
    ReturningMechanism,
    ReturningResult,
    ReturningScope,
    ReturningValueType,
)
from rhosocial.activerecord.backend.suggestion.protocols import (
    DMLReturningSuggestionSupport,
)


class OracleDMLReturningSuggestionMixin(DMLReturningSuggestionSupport):
    """Suggest how an Oracle INSERT hands the new row back to the caller."""

    def suggest_dml_returning(self, request: DMLReturningRequest) -> DMLReturningSuggestion:
        """Answer ``RETURNING INTO`` for single-row inserts, ``None`` for bulk.

        A view is refused outright. A table insert uses the output bind Oracle's
        grammar provides, which is a single-row mechanism -- not an array bind:
        the driver has no ``RETURNING INTO`` for ``executemany()``, and the
        backend's bulk path loops one statement per row. So a bulk request is
        writable but reports no mechanism rather than promising per-row
        backfill. With no returning path at all, Oracle's missing
        ``last_insert_id`` leaves a follow-up read, and only a natural or
        caller-supplied key can make that read unambiguous.
        """
        if request.object_kind is ObjectKind.VIEW:
            return _NOT_WRITABLE

        if request.bulk:
            return _NO_MECHANISM

        if self.supports_returning_insert():
            return DMLReturningSuggestion(
                writable=True,
                mechanism=ReturningMechanism.RETURNING_INTO,
                result=ReturningResult.ROW,
                columns=ReturningColumns.ANY,
                value_type=ReturningValueType.ANY,
                scope=ReturningScope.SINGLE,
                consistency=ReturningConsistency.NONE,
            )

        if request.natural_key or request.caller_key:
            return DMLReturningSuggestion(
                writable=True,
                mechanism=ReturningMechanism.FOLLOW_UP,
                result=ReturningResult.ROW,
                columns=ReturningColumns.ANY,
                value_type=ReturningValueType.ANY,
                scope=ReturningScope.SINGLE,
                consistency=ReturningConsistency.SAME_TRANSACTION,
            )

        return _NO_MECHANISM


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
