# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/statements/test_dml_returning_suggestion.py
"""Offline contract tests for Oracle's insert-return suggestion.

The suggestion is a policy value, so no server is needed: these tests check the
table/view split, that Oracle's ``RETURNING INTO`` answer is chosen regardless
of primary-key shape, and that a bulk request reports the backend's per-row
loop as ``PER_ROW``.
"""

import pytest
from rhosocial.activerecord.backend.suggestion import (
    DMLReturningRequest,
    DMLReturningSuggestion,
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


INT_PK = PrimaryKeyShape(columns=("id",), integer=True, database_generated=True)
COMPOSITE_PK = PrimaryKeyShape(columns=("a", "b"), integer=False, database_generated=False)
STRING_PK = PrimaryKeyShape(columns=("code",), integer=False, database_generated=False)


def _table_request(primary_key, **kwargs) -> DMLReturningRequest:
    return DMLReturningRequest(
        object_kind=ObjectKind.TABLE,
        primary_key=primary_key,
        **kwargs,
    )


def _assert_row_returning_into(suggestion: DMLReturningSuggestion) -> None:
    assert suggestion.writable is True
    assert suggestion.mechanism is ReturningMechanism.RETURNING_INTO
    assert suggestion.result is ReturningResult.ROW
    assert suggestion.columns is ReturningColumns.ANY
    assert suggestion.value_type is ReturningValueType.ANY
    assert suggestion.scope is ReturningScope.SINGLE
    assert suggestion.consistency is ReturningConsistency.NONE


def _assert_no_mechanism(suggestion: DMLReturningSuggestion) -> None:
    assert suggestion.writable is True
    assert suggestion.mechanism is ReturningMechanism.NONE
    assert suggestion.result is ReturningResult.NONE
    assert suggestion.columns is ReturningColumns.NONE
    assert suggestion.value_type is ReturningValueType.NONE
    assert suggestion.scope is ReturningScope.NONE
    assert suggestion.consistency is ReturningConsistency.NONE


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


class TestOracleDMLReturningTable:
    def test_single_integer_generated_pk(self, dialect):
        suggestion = dialect.suggest_dml_returning(_table_request(INT_PK))
        _assert_row_returning_into(suggestion)

    def test_composite_pk(self, dialect):
        suggestion = dialect.suggest_dml_returning(_table_request(COMPOSITE_PK))
        _assert_row_returning_into(suggestion)

    def test_string_pk(self, dialect):
        suggestion = dialect.suggest_dml_returning(_table_request(STRING_PK))
        _assert_row_returning_into(suggestion)

    def test_keyless_table(self, dialect):
        suggestion = dialect.suggest_dml_returning(_table_request(None))
        _assert_row_returning_into(suggestion)

    @pytest.mark.parametrize("natural_key", [True, False])
    @pytest.mark.parametrize("caller_key", [True, False])
    def test_keys_do_not_change_the_returning_answer(self, dialect, natural_key, caller_key):
        suggestion = dialect.suggest_dml_returning(
            _table_request(INT_PK, natural_key=natural_key, caller_key=caller_key)
        )
        _assert_row_returning_into(suggestion)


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

    def test_view_bulk_is_not_writable(self, dialect):
        suggestion = dialect.suggest_dml_returning(
            DMLReturningRequest(object_kind=ObjectKind.VIEW, primary_key=INT_PK, bulk=True)
        )
        assert suggestion.writable is False
        assert suggestion.mechanism is ReturningMechanism.NONE


class TestOracleDMLReturningBulk:
    """Bulk is per-row: the backend loops one ``RETURNING INTO`` per record.

    The driver offers no ``RETURNING INTO`` with ``executemany()``, but the
    backend's bulk path loops one statement per row and fills each output bind.
    The suggestion therefore reports ``PER_ROW`` rather than leaving a batch
    without a mechanism.
    """

    def test_bulk_table_uses_returning_into_per_row(self, dialect):
        suggestion = dialect.suggest_dml_returning(_table_request(INT_PK, bulk=True))
        assert suggestion.writable is True
        assert suggestion.mechanism is ReturningMechanism.RETURNING_INTO
        assert suggestion.result is ReturningResult.ROW
        assert suggestion.columns is ReturningColumns.ANY
        assert suggestion.value_type is ReturningValueType.ANY
        assert suggestion.scope is ReturningScope.PER_ROW
        assert suggestion.consistency is ReturningConsistency.NONE

    def test_bulk_ignores_keys(self, dialect):
        suggestion = dialect.suggest_dml_returning(
            _table_request(COMPOSITE_PK, natural_key=True, caller_key=True, bulk=True)
        )
        assert suggestion.mechanism is ReturningMechanism.RETURNING_INTO
        assert suggestion.scope is ReturningScope.PER_ROW


class TestOracleDMLReturningFallback:
    def test_follow_up_when_returning_unavailable_and_natural_key_present(
        self, dialect, monkeypatch
    ):
        monkeypatch.setattr(dialect, "supports_returning_insert", lambda: False)
        suggestion = dialect.suggest_dml_returning(_table_request(STRING_PK, natural_key=True))
        assert suggestion.writable is True
        assert suggestion.mechanism is ReturningMechanism.FOLLOW_UP
        assert suggestion.result is ReturningResult.ROW
        assert suggestion.columns is ReturningColumns.ANY
        assert suggestion.value_type is ReturningValueType.ANY
        assert suggestion.scope is ReturningScope.SINGLE
        assert suggestion.consistency is ReturningConsistency.SAME_TRANSACTION

    def test_follow_up_when_returning_unavailable_and_caller_key_present(
        self, dialect, monkeypatch
    ):
        monkeypatch.setattr(dialect, "supports_returning_insert", lambda: False)
        suggestion = dialect.suggest_dml_returning(_table_request(STRING_PK, caller_key=True))
        assert suggestion.mechanism is ReturningMechanism.FOLLOW_UP

    def test_no_last_insert_id_when_no_key_exists(self, dialect, monkeypatch):
        monkeypatch.setattr(dialect, "supports_returning_insert", lambda: False)
        suggestion = dialect.suggest_dml_returning(_table_request(INT_PK))
        _assert_no_mechanism(suggestion)

    def test_no_follow_up_without_a_key(self, dialect, monkeypatch):
        monkeypatch.setattr(dialect, "supports_returning_insert", lambda: False)
        suggestion = dialect.suggest_dml_returning(_table_request(None, bulk=False))
        _assert_no_mechanism(suggestion)
