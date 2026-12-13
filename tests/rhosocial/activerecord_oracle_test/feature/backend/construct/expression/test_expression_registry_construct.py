# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/expression/test_expression_registry_construct.py
"""Where a value goes in SQL on this backend (construct-level, no connection).

Core's one ``Parameter`` node binds by default and writes SQL text only at an
inline position, which is what a DDL syntax position needs. The registry table
itself is covered by the shared rules contract.
"""

import pytest

from rhosocial.activerecord.backend.expression.column_types.column import Column
from rhosocial.activerecord.backend.expression.value_types.parameter import Parameter
from rhosocial.activerecord.backend.expression.predicates import ComparisonPredicate
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect


@pytest.fixture
def dialect() -> OracleDialect:
    return OracleDialect(version=(19, 0, 0))


def test_parameter_binds_by_default_and_inlines_when_asked(dialect: OracleDialect) -> None:
    bound = Parameter(dialect, "O'Brien")
    assert bound.inline is False
    assert bound.to_sql() == (dialect.get_parameter_placeholder(), ("O'Brien",))
    assert bound.to_sql()[0] == "?"

    inline = Parameter(dialect, "O'Brien", inline=True)
    assert inline.to_sql() == ("'O''Brien'", ())


def test_raw_value_at_a_value_position_is_bound_not_spelled_into_sql(
    dialect: OracleDialect,
) -> None:
    sql, params = ComparisonPredicate(dialect, "=", Column(dialect, "ID"), "O'Brien").to_sql()
    assert sql == '"ID" = ?'
    assert "O'Brien" not in sql
    assert params == ("O'Brien",)
