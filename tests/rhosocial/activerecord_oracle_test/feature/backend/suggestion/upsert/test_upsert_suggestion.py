# tests/rhosocial/activerecord_oracle_test/feature/backend/suggestion/upsert/test_upsert_suggestion.py
"""Database-free answers from Oracle's upsert suggestion.

Oracle has no conflict clause on the INSERT statement: the intent is a separate
MERGE. Every table request is therefore refused with that other statement as
the alternative, and a view is refused because it is not assumed writable.
Neither refusal may raise -- a refusal is a value. The protocol check proves
the mixin is composed where ``resolve_upsert`` looks for it.
"""

import pytest

from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.suggestion import (
    ConflictAction,
    ObjectKind,
    SuggestionAnswerStatus,
    UpsertFallback,
    UpsertRequest,
    UpsertSuggestion,
    UpsertSuggestionSupport,
    resolve_upsert,
)

MERGE_REASON = "upsert here is MERGE, a separate statement, not an INSERT conflict clause"
NOT_WRITABLE_REASON = "a view is not assumed writable"


@pytest.fixture
def dialect():
    """The server dialect alone; no database is needed to answer this."""
    return OracleDialect(version=(19, 0, 0))


class TestOracleUpsertSuggestion:
    """Every table request is refused; a view is refused for its own reason."""

    def test_do_nothing_on_a_table_is_refused_with_the_merge_alternative(self, dialect):
        answer = dialect.suggest_upsert(UpsertRequest(action=ConflictAction.DO_NOTHING))

        assert isinstance(answer, UpsertSuggestion)
        assert answer.status is SuggestionAnswerStatus.REFUSED
        assert answer.alternatives == (UpsertFallback.OTHER_STATEMENT,)
        assert answer.reason == MERGE_REASON
        assert answer.mechanism is None
        assert answer.target_mode is None

    def test_do_update_on_a_table_is_refused_the_same_way(self, dialect):
        request = UpsertRequest(
            action=ConflictAction.DO_UPDATE,
            target=("email",),
            update_columns=("name",),
            guarded_update=True,
            bulk=True,
        )
        answer = dialect.suggest_upsert(request)

        assert answer.status is SuggestionAnswerStatus.REFUSED
        assert answer.alternatives == (UpsertFallback.OTHER_STATEMENT,)
        assert answer.reason == MERGE_REASON
        assert answer.mechanism is None
        assert answer.target_mode is None

    def test_a_view_is_refused_because_it_is_not_assumed_writable(self, dialect):
        answer = dialect.suggest_upsert(
            UpsertRequest(action=ConflictAction.DO_NOTHING, object_kind=ObjectKind.VIEW)
        )

        assert answer.status is SuggestionAnswerStatus.REFUSED
        assert answer.alternatives == (UpsertFallback.WRITABLE_OBJECT,)
        assert answer.reason == NOT_WRITABLE_REASON
        assert answer.mechanism is None
        assert answer.target_mode is None

    def test_answering_never_raises(self, dialect):
        for action in (ConflictAction.DO_NOTHING, ConflictAction.DO_UPDATE):
            request = UpsertRequest(
                action=action,
                target=("email",) if action is ConflictAction.DO_UPDATE else (),
                update_columns=("name",) if action is ConflictAction.DO_UPDATE else (),
                object_kind=ObjectKind.VIEW,
            )
            assert isinstance(dialect.suggest_upsert(request), UpsertSuggestion)

    def test_the_dialect_is_the_protocol_resolve_upsert_looks_for(self, dialect):
        assert isinstance(dialect, UpsertSuggestionSupport)
        resolution = resolve_upsert(dialect, UpsertRequest(action=ConflictAction.DO_NOTHING))
        assert resolution.implemented is True
        assert resolution.answer is not None
        assert resolution.answer.status is SuggestionAnswerStatus.REFUSED
        assert resolution.answer.reason == MERGE_REASON
