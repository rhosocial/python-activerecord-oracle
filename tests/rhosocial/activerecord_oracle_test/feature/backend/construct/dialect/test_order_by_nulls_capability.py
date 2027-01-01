# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/dialect/test_order_by_nulls.py
from rhosocial.activerecord.backend.expression import Column, OrderByItem
from rhosocial.activerecord.backend.expression.query_parts.query_parts import NullsOrder, SortDirection
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect


def test_oracle_nulls_ordering_capability_and_default():
    d = OracleDialect()
    assert d.supports_nulls_first_last() is True
    assert d.default_nulls_order(SortDirection.ASC) == NullsOrder.LAST
    assert d.default_nulls_order(SortDirection.DESC) == NullsOrder.FIRST


def test_oracle_renders_nulls_first_last():
    d = OracleDialect()
    sql, _ = OrderByItem(d, Column(d, "id"), "asc", "first").to_sql()
    assert "NULLS FIRST" in sql.upper()
    sql, _ = OrderByItem(d, Column(d, "id"), "asc", "last").to_sql()
    assert "NULLS LAST" in sql.upper()
