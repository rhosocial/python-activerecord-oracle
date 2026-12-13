# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/dialect/test_batch_limits_suggestion.py
"""Oracle's declared statement budget and the arithmetic derived from it.

The value is the pre-23ai IN-list ceiling: ``bulk_delete`` puts one parameter
per key into a single ``IN`` list, and 18c/21c reject a list wider than 1000
expressions (ORA-01795). Nothing here opens a connection; the live ceiling
checks live with the backend's execute tests.
"""

import pytest

from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.suggestion import (
    ORACLE_IN_LIST_CEILING,
    OracleBatchLimitsSuggestionMixin,
    batch_limits_suggestion as _module,
)
from rhosocial.activerecord.backend.suggestion import BatchLimitsSuggestion
from rhosocial.activerecord.backend.suggestion.protocols import (
    BatchLimitsSuggestionSupport,
)


@pytest.fixture
def dialect() -> OracleDialect:
    return OracleDialect(version=(19, 0, 0))


class TestOracleBatchLimits:
    def test_the_mixin_is_composed_on_the_dialect(self, dialect):
        assert isinstance(dialect, BatchLimitsSuggestionSupport)
        assert OracleBatchLimitsSuggestionMixin is _module.OracleBatchLimitsSuggestionMixin

    def test_the_ceiling_is_the_pre_23ai_in_list_limit(self, dialect):
        limits = dialect.suggest_batch_limits()
        assert isinstance(limits, BatchLimitsSuggestion)
        assert limits.max_parameters == 1000
        assert ORACLE_IN_LIST_CEILING == limits.max_parameters
        # No row cap or preferred default is declared: the parameter budget is
        # the one static fact this backend has, and the caller's own batch size
        # or the framework default decides the rest.
        assert limits.max_rows is None
        assert limits.default_rows is None

    def test_the_answer_does_not_depend_on_the_server_version(self):
        assert OracleDialect(version=(19, 0, 0)).suggest_batch_limits() == (
            BatchLimitsSuggestion(max_parameters=1000)
        )
        assert OracleDialect(version=(23, 26, 0)).suggest_batch_limits() == (
            BatchLimitsSuggestion(max_parameters=1000)
        )


class TestRowsPerBatch:
    def test_one_parameter_per_key_gives_the_full_ceiling(self, dialect):
        # Bulk delete: one bind per key in the IN list.
        assert dialect.suggest_batch_limits().rows_per_batch(1) == 1000

    def test_two_parameters_per_row_halve_the_batch(self, dialect):
        # bulk_create on Oracle binds one parameter per column per row.
        assert dialect.suggest_batch_limits().rows_per_batch(2) == 500
        assert dialect.suggest_batch_limits().rows_per_batch(3) == 333
        assert dialect.suggest_batch_limits().rows_per_batch(4) == 250

    def test_a_row_wider_than_the_statement_budget_is_refused(self, dialect):
        assert dialect.suggest_batch_limits().rows_per_batch(1001) == 0

    def test_no_parameters_means_only_the_row_limits_apply(self, dialect):
        assert dialect.suggest_batch_limits().rows_per_batch(0) is None
