# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/statements/test_dml_returning_suggestion.py
"""Offline contract tests for Oracle's DML-return suggestion.

The suggestion is a policy value, so no server is needed: these tests check the
table/view split, that Oracle answers ``RETURNING INTO`` for a single INSERT,
UPDATE and DELETE, that a bulk DELETE reads before the write because one
statement's output binds cannot describe every deleted row, and that the
fallback follow-up recipe is operation-aware.
"""

import pytest
from rhosocial.activerecord.backend.suggestion import (
    DMLOperation,
    DMLReturningRequest,
    DMLReturningSuggestion,
    FollowUpKeySource,
    FollowUpTiming,
    ObjectKind,
    PrimaryKeyShape,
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

from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.suggestion import (
    dml_returning_suggestion as _dml_returning_module,
)

pytestmark = [pytest.mark.feature, pytest.mark.backend]


@pytest.fixture
def dialect():
    return OracleDialect(version=(23, 0, 0))


REQUESTED = ("object_kind", "primary_key", "natural_key", "caller_key", "bulk", "operation")

INT_PK = PrimaryKeyShape(columns=("id",), integer=True, database_generated=True)
COMPOSITE_PK = PrimaryKeyShape(columns=("a", "b"), integer=False, database_generated=False)
STRING_PK = PrimaryKeyShape(columns=("code",), integer=False, database_generated=False)


def _table_request(primary_key, **kwargs) -> DMLReturningRequest:
    return DMLReturningRequest(
        object_kind=ObjectKind.TABLE,
        primary_key=primary_key,
        **kwargs,
    )


def _assert_row_returning_into(
    suggestion: DMLReturningSuggestion, *, scope: ReturningScope = ReturningScope.SINGLE
) -> None:
    assert suggestion.writable is True
    assert suggestion.mechanism is ReturningMechanism.RETURNING_INTO
    assert suggestion.result is ReturningResult.ROW
    assert suggestion.columns is ReturningColumns.ANY
    assert suggestion.value_type is ReturningValueType.ANY
    assert suggestion.scope is scope
    assert suggestion.consistency is ReturningConsistency.NONE
    assert suggestion.follow_up is None
    assert tuple(report.name for report in suggestion.property_reports) == REQUESTED
    assert all(report.honoured for report in suggestion.property_reports)


def _assert_no_mechanism(suggestion: DMLReturningSuggestion) -> None:
    assert suggestion.writable is True
    assert suggestion.mechanism is ReturningMechanism.NONE
    assert suggestion.result is ReturningResult.NONE
    assert suggestion.columns is ReturningColumns.NONE
    assert suggestion.value_type is ReturningValueType.NONE
    assert suggestion.scope is ReturningScope.NONE
    assert suggestion.consistency is ReturningConsistency.NONE
    assert suggestion.follow_up is None
    # No mechanism is an explained state, not a silent absence.
    assert suggestion.reason
    assert suggestion.alternatives
    assert tuple(report.name for report in suggestion.property_reports) == REQUESTED
    assert not all(report.honoured for report in suggestion.property_reports)


def _assert_follow_up(
    suggestion: DMLReturningSuggestion,
    *,
    key_source: FollowUpKeySource,
    timing: FollowUpTiming,
    bulk: bool = False,
) -> None:
    consistency = (
        ReturningConsistency.SAME_TRANSACTION
        if timing is FollowUpTiming.BEFORE_WRITE
        else ReturningConsistency.SAME_SESSION
    )
    assert suggestion.writable is True
    assert suggestion.mechanism is ReturningMechanism.FOLLOW_UP
    assert suggestion.result is ReturningResult.ROW
    assert suggestion.columns is ReturningColumns.ANY
    assert suggestion.value_type is ReturningValueType.ANY
    assert suggestion.scope is ReturningScope.SINGLE
    assert suggestion.consistency is consistency
    assert suggestion.follow_up is not None
    assert suggestion.follow_up.timing is timing
    assert suggestion.follow_up.key_source is key_source
    assert suggestion.follow_up.columns is ReturningColumns.ANY
    assert suggestion.follow_up.scope is ReturningScope.SINGLE
    assert suggestion.follow_up.consistency is consistency
    assert tuple(report.name for report in suggestion.property_reports) == REQUESTED
    reports = {report.name: report.honoured for report in suggestion.property_reports}
    assert reports["bulk"] is (not bulk)
    assert all(reports[name] for name in REQUESTED if name != "bulk")


class TestOracleDMLReturningContract:
    def test_dialect_implements_protocol(self, dialect):
        assert isinstance(dialect, DMLReturningSuggestionSupport)

    def test_method_lives_in_backend_suggestion_package(self, dialect):
        assert type(dialect).suggest_dml_returning.__module__ == _dml_returning_module.__name__
        assert (
            type(dialect).suggest_dml_returning.__module__
            == "rhosocial.activerecord.backend.impl.oracle.suggestion.dml_returning_suggestion"
        )

    def test_returns_core_suggestion_type(self, dialect):
        suggestion = dialect.suggest_dml_returning(_table_request(INT_PK))
        assert isinstance(suggestion, DMLReturningSuggestion)


class TestOracleDMLReturningInsert:
    @pytest.mark.parametrize("primary_key", [INT_PK, COMPOSITE_PK, STRING_PK, None])
    def test_returning_into_regardless_of_key_shape(self, dialect, primary_key):
        suggestion = dialect.suggest_dml_returning(
            _table_request(primary_key, operation=DMLOperation.INSERT)
        )
        _assert_row_returning_into(suggestion)

    @pytest.mark.parametrize("natural_key", [True, False])
    @pytest.mark.parametrize("caller_key", [True, False])
    def test_keys_do_not_change_the_returning_answer(self, dialect, natural_key, caller_key):
        suggestion = dialect.suggest_dml_returning(
            _table_request(
                INT_PK,
                operation=DMLOperation.INSERT,
                natural_key=natural_key,
                caller_key=caller_key,
            )
        )
        _assert_row_returning_into(suggestion)

    def test_bulk_uses_returning_into_per_row(self, dialect):
        suggestion = dialect.suggest_dml_returning(
            _table_request(INT_PK, operation=DMLOperation.INSERT, bulk=True)
        )
        _assert_row_returning_into(suggestion, scope=ReturningScope.PER_ROW)

    def test_bulk_ignores_keys(self, dialect):
        suggestion = dialect.suggest_dml_returning(
            _table_request(
                COMPOSITE_PK,
                operation=DMLOperation.INSERT,
                natural_key=True,
                caller_key=True,
                bulk=True,
            )
        )
        assert suggestion.mechanism is ReturningMechanism.RETURNING_INTO
        assert suggestion.scope is ReturningScope.PER_ROW


class TestOracleDMLReturningUpdate:
    def test_returning_into_by_default(self, dialect):
        suggestion = dialect.suggest_dml_returning(
            _table_request(INT_PK, operation=DMLOperation.UPDATE)
        )
        _assert_row_returning_into(suggestion)

    def test_returning_into_ignores_keys(self, dialect):
        suggestion = dialect.suggest_dml_returning(
            _table_request(
                COMPOSITE_PK,
                operation=DMLOperation.UPDATE,
                natural_key=True,
                caller_key=True,
            )
        )
        _assert_row_returning_into(suggestion)

    def test_bulk_uses_returning_into_per_row(self, dialect):
        suggestion = dialect.suggest_dml_returning(
            _table_request(INT_PK, operation=DMLOperation.UPDATE, bulk=True)
        )
        _assert_row_returning_into(suggestion, scope=ReturningScope.PER_ROW)

    def test_follow_up_by_primary_key_with_caller_key(self, dialect, monkeypatch):
        monkeypatch.setattr(dialect, "supports_returning_update", lambda: False)
        suggestion = dialect.suggest_dml_returning(
            _table_request(STRING_PK, operation=DMLOperation.UPDATE, caller_key=True)
        )
        _assert_follow_up(
            suggestion,
            key_source=FollowUpKeySource.PRIMARY_KEY,
            timing=FollowUpTiming.AFTER_WRITE,
        )

    def test_follow_up_by_write_predicate_without_caller_key(self, dialect, monkeypatch):
        monkeypatch.setattr(dialect, "supports_returning_update", lambda: False)
        suggestion = dialect.suggest_dml_returning(
            _table_request(COMPOSITE_PK, operation=DMLOperation.UPDATE)
        )
        _assert_follow_up(
            suggestion,
            key_source=FollowUpKeySource.WRITE_PREDICATE,
            timing=FollowUpTiming.AFTER_WRITE,
        )

    def test_follow_up_ignores_natural_key(self, dialect, monkeypatch):
        monkeypatch.setattr(dialect, "supports_returning_update", lambda: False)
        suggestion = dialect.suggest_dml_returning(
            _table_request(COMPOSITE_PK, operation=DMLOperation.UPDATE, natural_key=True)
        )
        _assert_follow_up(
            suggestion,
            key_source=FollowUpKeySource.WRITE_PREDICATE,
            timing=FollowUpTiming.AFTER_WRITE,
        )


class TestOracleDMLReturningDelete:
    def test_returning_into_by_default(self, dialect):
        suggestion = dialect.suggest_dml_returning(
            _table_request(INT_PK, operation=DMLOperation.DELETE)
        )
        _assert_row_returning_into(suggestion)

    def test_bulk_delete_reads_before_the_write(self, dialect):
        suggestion = dialect.suggest_dml_returning(
            _table_request(INT_PK, operation=DMLOperation.DELETE, bulk=True)
        )
        _assert_follow_up(
            suggestion,
            key_source=FollowUpKeySource.WRITE_PREDICATE,
            timing=FollowUpTiming.BEFORE_WRITE,
            bulk=True,
        )

    def test_follow_up_reads_before_the_write_by_primary_key(self, dialect, monkeypatch):
        monkeypatch.setattr(dialect, "supports_returning_delete", lambda: False)
        suggestion = dialect.suggest_dml_returning(
            _table_request(STRING_PK, operation=DMLOperation.DELETE, caller_key=True)
        )
        _assert_follow_up(
            suggestion,
            key_source=FollowUpKeySource.PRIMARY_KEY,
            timing=FollowUpTiming.BEFORE_WRITE,
        )

    def test_follow_up_reads_before_the_write_by_predicate(self, dialect, monkeypatch):
        monkeypatch.setattr(dialect, "supports_returning_delete", lambda: False)
        suggestion = dialect.suggest_dml_returning(
            _table_request(COMPOSITE_PK, operation=DMLOperation.DELETE)
        )
        _assert_follow_up(
            suggestion,
            key_source=FollowUpKeySource.WRITE_PREDICATE,
            timing=FollowUpTiming.BEFORE_WRITE,
        )

    def test_follow_up_ignores_natural_key(self, dialect, monkeypatch):
        monkeypatch.setattr(dialect, "supports_returning_delete", lambda: False)
        suggestion = dialect.suggest_dml_returning(
            _table_request(COMPOSITE_PK, operation=DMLOperation.DELETE, natural_key=True)
        )
        _assert_follow_up(
            suggestion,
            key_source=FollowUpKeySource.WRITE_PREDICATE,
            timing=FollowUpTiming.BEFORE_WRITE,
        )


class TestOracleDMLReturningView:
    def test_view_is_not_writable(self, dialect):
        suggestion = dialect.suggest_dml_returning(
            DMLReturningRequest(object_kind=ObjectKind.VIEW, primary_key=INT_PK)
        )
        assert suggestion.writable is False
        assert suggestion.mechanism is ReturningMechanism.NONE
        assert suggestion.result is ReturningResult.NONE
        assert suggestion.columns is ReturningColumns.NONE
        assert suggestion.value_type is ReturningValueType.NONE
        assert suggestion.scope is ReturningScope.NONE
        assert suggestion.consistency is ReturningConsistency.NONE
        assert suggestion.follow_up is None
        assert suggestion.reason
        assert suggestion.alternatives
        assert tuple(report.name for report in suggestion.property_reports) == REQUESTED

    @pytest.mark.parametrize(
        "operation", [DMLOperation.INSERT, DMLOperation.UPDATE, DMLOperation.DELETE]
    )
    def test_view_bulk_is_not_writable(self, dialect, operation):
        suggestion = dialect.suggest_dml_returning(
            DMLReturningRequest(
                object_kind=ObjectKind.VIEW,
                primary_key=INT_PK,
                bulk=True,
                operation=operation,
            )
        )
        assert suggestion.writable is False
        assert suggestion.mechanism is ReturningMechanism.NONE


class TestOracleDMLReturningInsertFallback:
    def test_follow_up_by_natural_key(self, dialect, monkeypatch):
        monkeypatch.setattr(dialect, "supports_returning_insert", lambda: False)
        suggestion = dialect.suggest_dml_returning(
            _table_request(STRING_PK, operation=DMLOperation.INSERT, natural_key=True)
        )
        _assert_follow_up(
            suggestion,
            key_source=FollowUpKeySource.NATURAL_KEY,
            timing=FollowUpTiming.AFTER_WRITE,
        )

    def test_caller_key_wins_over_natural_key(self, dialect, monkeypatch):
        monkeypatch.setattr(dialect, "supports_returning_insert", lambda: False)
        suggestion = dialect.suggest_dml_returning(
            _table_request(
                STRING_PK,
                operation=DMLOperation.INSERT,
                natural_key=True,
                caller_key=True,
            )
        )
        _assert_follow_up(
            suggestion,
            key_source=FollowUpKeySource.PRIMARY_KEY,
            timing=FollowUpTiming.AFTER_WRITE,
        )

    def test_no_last_insert_id_when_no_key_exists(self, dialect, monkeypatch):
        monkeypatch.setattr(dialect, "supports_returning_insert", lambda: False)
        suggestion = dialect.suggest_dml_returning(
            _table_request(INT_PK, operation=DMLOperation.INSERT)
        )
        _assert_no_mechanism(suggestion)

    def test_no_follow_up_without_a_key(self, dialect, monkeypatch):
        monkeypatch.setattr(dialect, "supports_returning_insert", lambda: False)
        suggestion = dialect.suggest_dml_returning(
            _table_request(None, operation=DMLOperation.INSERT, bulk=False)
        )
        _assert_no_mechanism(suggestion)

    def test_bulk_follow_up_reports_the_single_row_scope(self, dialect, monkeypatch):
        monkeypatch.setattr(dialect, "supports_returning_insert", lambda: False)
        suggestion = dialect.suggest_dml_returning(
            _table_request(STRING_PK, operation=DMLOperation.INSERT, natural_key=True, bulk=True)
        )
        assert suggestion.mechanism is ReturningMechanism.FOLLOW_UP
        reports = {report.name: report for report in suggestion.property_reports}
        assert reports["bulk"].honoured is False
        assert reports["bulk"].reason
