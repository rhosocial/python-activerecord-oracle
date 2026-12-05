# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/statements/test_dml_returning_suggestion.py
"""Offline contract tests for Oracle's DML-return suggestion.

The suggestion is a policy value, so no server is needed: these tests check the
table/view split, that Oracle answers ``RETURNING INTO`` for a single INSERT,
UPDATE and DELETE, that a bulk DELETE reads before the write because one
statement's output binds cannot describe every deleted row, and that the
fallback follow-up recipe is operation-aware. Every follow-up must share the
write's transaction; only the DELETE pre-read takes a row lock, and a release
that cannot lock a pre-read answers ``NONE`` instead of an unlocked read.
"""

import pytest
from rhosocial.activerecord.backend.suggestion import (
    BatchKeyLayout,
    DMLOperation,
    DMLReturningFallback,
    DMLReturningRequest,
    DMLReturningSuggestion,
    FollowUpKeySource,
    FollowUpLock,
    FollowUpTiming,
    ObjectKind,
    PrimaryKeyShape,
    ReturningColumns,
    ReturningMechanism,
    ReturningResult,
    ReturningScope,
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
    assert suggestion.mechanism is ReturningMechanism.IMMEDIATE
    assert suggestion.mechanism.is_immediate is True
    assert suggestion.result is ReturningResult.ROW
    assert suggestion.columns is ReturningColumns.ANY
    assert suggestion.scope is scope
    assert suggestion.batch_keys is BatchKeyLayout.NONE
    assert suggestion.follow_up is None
    assert tuple(report.name for report in suggestion.property_reports) == REQUESTED
    assert all(report.honoured for report in suggestion.property_reports)


def _assert_no_mechanism(suggestion: DMLReturningSuggestion) -> None:
    assert suggestion.writable is True
    assert suggestion.mechanism is ReturningMechanism.NONE
    assert suggestion.result is ReturningResult.NONE
    assert suggestion.columns is ReturningColumns.NONE
    assert suggestion.scope is ReturningScope.NONE
    assert suggestion.batch_keys is BatchKeyLayout.NONE
    assert suggestion.follow_up is None
    # No mechanism is an explained state, not a silent absence.
    assert suggestion.reason
    assert suggestion.alternatives
    assert tuple(report.name for report in suggestion.property_reports) == REQUESTED
    assert not all(report.honoured for report in suggestion.property_reports)
    # The closed vocabulary names the mechanism kinds, not the prose: both key
    # spellings are the one SUPPLY_KEY kind, and the newer server is the other.
    assert suggestion.alternatives == (
        DMLReturningFallback.SUPPLY_KEY,
        DMLReturningFallback.NEWER_VERSION,
    )
    assert all(
        isinstance(alternative, DMLReturningFallback) for alternative in suggestion.alternatives
    )
    # The words that used to ride in the alternatives string stay in the reason.
    assert "supply a caller key" in suggestion.reason
    assert "declare a natural key" in suggestion.reason
    assert "use RETURNING INTO on a version that supports it" in suggestion.reason


def _assert_follow_up(
    suggestion: DMLReturningSuggestion,
    *,
    key_source: FollowUpKeySource,
    timing: FollowUpTiming,
    bulk: bool = False,
) -> None:
    lock = FollowUpLock.ROW if timing is FollowUpTiming.BEFORE_WRITE else FollowUpLock.NONE
    assert suggestion.writable is True
    assert suggestion.mechanism is ReturningMechanism.FOLLOW_UP
    assert suggestion.mechanism.is_immediate is False
    assert suggestion.result is ReturningResult.ROW
    assert suggestion.columns is ReturningColumns.ANY
    assert suggestion.scope is ReturningScope.SINGLE
    # A follow-up is one row; it never invents keys for the rest of a batch.
    assert suggestion.batch_keys is BatchKeyLayout.NONE
    assert suggestion.follow_up is not None
    assert suggestion.follow_up.timing is timing
    assert suggestion.follow_up.key_source is key_source
    # FOLLOW_UP means the read runs in the write's transaction; the plan no
    # longer carries a separate consistency field that could disagree with it.
    assert suggestion.follow_up.lock is lock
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
        assert suggestion.mechanism is ReturningMechanism.IMMEDIATE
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


@pytest.mark.parametrize(
    "operation, timing, lock",
    [
        (DMLOperation.INSERT, FollowUpTiming.AFTER_WRITE, FollowUpLock.NONE),
        (DMLOperation.UPDATE, FollowUpTiming.AFTER_WRITE, FollowUpLock.NONE),
        (DMLOperation.DELETE, FollowUpTiming.BEFORE_WRITE, FollowUpLock.ROW),
    ],
)
def test_a_follow_up_is_transactional_and_locks_only_the_pre_read(
    dialect, monkeypatch, operation, timing, lock
):
    """Every follow-up shares the write's transaction; only a pre-read locks."""
    monkeypatch.setattr(dialect, f"supports_returning_{operation.value}", lambda: False)
    suggestion = dialect.suggest_dml_returning(
        _table_request(COMPOSITE_PK, operation=operation, natural_key=True)
    )
    # FOLLOW_UP is the transaction requirement: the read runs in the write's
    # transaction, so there is no consistency field to assert or disagree with.
    assert suggestion.mechanism is ReturningMechanism.FOLLOW_UP
    assert suggestion.follow_up is not None
    assert suggestion.follow_up.timing is timing
    assert suggestion.follow_up.lock is lock


@pytest.mark.parametrize(
    "version, supports",
    [
        ((18, 0, 0), False),
        ((21, 0, 0), False),
        ((23, 0, 0), True),
        ((23, 26, 1), True),
    ],
)
def test_for_update_is_gated_to_23ai(version, supports):
    """18c/21c reject FOR UPDATE with the row-limiting read the API emits."""
    assert OracleDialect(version=version).supports_for_update() is supports


def test_a_pre_23_bulk_delete_refuses_a_stable_pre_read():
    """18c/21c cannot lock the rows before a bulk delete, so they answer NONE."""
    old_dialect = OracleDialect(version=(18, 0, 0))
    suggestion = old_dialect.suggest_dml_returning(
        _table_request(COMPOSITE_PK, operation=DMLOperation.DELETE, bulk=True)
    )

    assert suggestion.writable is True
    assert suggestion.mechanism is ReturningMechanism.NONE
    assert suggestion.result is ReturningResult.NONE
    assert suggestion.columns is ReturningColumns.NONE
    assert suggestion.scope is ReturningScope.NONE
    assert suggestion.batch_keys is BatchKeyLayout.NONE
    assert suggestion.follow_up is None
    assert suggestion.reason
    assert suggestion.alternatives
    assert tuple(report.name for report in suggestion.property_reports) == REQUESTED
    # Row-at-a-time RETURNING INTO, or a newer server with a locked pre-read.
    assert suggestion.alternatives == (
        DMLReturningFallback.ROW_AT_A_TIME,
        DMLReturningFallback.NEWER_VERSION,
    )
    assert all(
        isinstance(alternative, DMLReturningFallback) for alternative in suggestion.alternatives
    )
    assert "delete one row at a time and use RETURNING INTO" in suggestion.reason
    assert (
        "run on Oracle 23ai or newer where a locked follow-up read is available"
        in suggestion.reason
    )
    # Dropping keep_snapshot is caller policy, not a mechanism: it stays a
    # sentence in the reason instead of a member of the closed vocabulary.
    assert "delete without keep_snapshot if a frozen row is not required" in (
        suggestion.reason.lower()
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
        assert suggestion.scope is ReturningScope.NONE
        assert suggestion.batch_keys is BatchKeyLayout.NONE
        assert suggestion.follow_up is None
        assert suggestion.reason
        assert suggestion.alternatives
        assert tuple(report.name for report in suggestion.property_reports) == REQUESTED
        # The one route out is a writable object; the words that say so -- the
        # base table instead of the view -- stay in the reason.
        assert suggestion.alternatives == (DMLReturningFallback.WRITABLE_OBJECT,)
        assert all(
            isinstance(alternative, DMLReturningFallback) for alternative in suggestion.alternatives
        )
        assert "insert into a writable table instead" in suggestion.reason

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
