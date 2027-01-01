# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/dialect/test_having_without_group_by.py
"""Oracle allows HAVING without GROUP BY (the whole result is one group)."""

from rhosocial.activerecord.backend.expression import (
    Column,
    ComparisonPredicate,
    GroupByHavingClause,
    Parameter,
    count,
)
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect


def test_oracle_supports_and_formats_having_without_group_by():
    dialect = OracleDialect()

    assert dialect.supports_having_without_group_by() is True

    having = ComparisonPredicate(dialect, ">", count(dialect, Column(dialect, "id")), Parameter(dialect, 1))
    sql, params = GroupByHavingClause(dialect, group_by=[], having=having).to_sql()

    assert "GROUP BY" not in sql
    assert "HAVING" in sql
    assert "COUNT(" in sql.upper()
    assert params == (1,)
