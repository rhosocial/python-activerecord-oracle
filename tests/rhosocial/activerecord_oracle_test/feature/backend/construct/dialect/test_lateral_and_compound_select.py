# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/dialect/test_lateral_and_compound_select.py
"""Oracle: LATERAL row source and compound-query clause placement.

The lateral node is a plain row source, so it renders ``LATERAL (...)`` followed
by Oracle's alias separator (a bare space -- Oracle rejects ``AS`` for a row
alias). The set difference is spelled ``MINUS`` by the one word hook the core
formatters share, so a binary set operation and a compound statement cannot
disagree. Oracle cannot group set operators with parentheses and takes one
ORDER BY over the whole compound, so an arm carrying its own trailing clause is
refused rather than parenthesised.

Oracle folds an unquoted identifier to upper case, so every rendering assertion
below is written in the case Oracle actually emits.
"""
import pytest

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression import (
    Column,
    ForUpdateClause,
    LimitOffsetClause,
    OrderByClause,
    QueryStatement,
    SetOperationStatement,
    Subquery,
)
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.query_parts import JoinClause, JoinType
from rhosocial.activerecord.backend.expression.sources import NamedRelationRef
from rhosocial.activerecord.backend.expression.sources.query_sources import (
    LateralExpression,
    SetOperation,
)
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect


@pytest.fixture
def dialect() -> OracleDialect:
    return OracleDialect(version=(19, 0, 0))


def test_lateral_probe_is_version_gated():
    assert OracleDialect(version=(11, 2, 0)).supports_lateral_join() is False
    assert OracleDialect(version=(12, 1, 0)).supports_lateral_join() is True


def test_lateral_below_12c_is_refused():
    dialect = OracleDialect(version=(11, 2, 0))
    lateral = LateralExpression(dialect, Subquery(dialect, "SELECT 1"), alias="w")

    with pytest.raises(UnsupportedFeatureError, match="LATERAL"):
        lateral.to_sql()


def test_lateral_alias_carries_no_as(dialect: OracleDialect):
    """Oracle rejects ``AS`` on a row alias, so the source renders a bare space."""
    lateral = LateralExpression(
        dialect, Subquery(dialect, "SELECT item_id FROM order_items"), alias="items"
    )

    sql, params = lateral.to_sql()

    assert sql == 'LATERAL (SELECT item_id FROM order_items) "ITEMS"'
    assert " AS " not in sql
    assert params == ()


def test_lateral_joined_with_cross_join(dialect: OracleDialect):
    lateral = LateralExpression(
        dialect,
        Subquery(dialect, "SELECT item_id FROM order_items WHERE order_id = o.id"),
        alias="items",
    )
    join = JoinClause(
        dialect,
        left_table=NamedRelationRef(dialect, Table(dialect, "orders"), alias="o"),
        right_table=lateral,
        join_type=JoinType.CROSS,
    )

    sql, params = join.to_sql()

    assert sql == (
        '"ORDERS" "O" CROSS JOIN LATERAL '
        '(SELECT item_id FROM order_items WHERE order_id = o.id) "ITEMS"'
    )
    assert params == ()


def test_lateral_sole_from_source_is_refused(dialect: OracleDialect):
    lateral = LateralExpression(dialect, Subquery(dialect, "SELECT 1"), alias="w")
    query = QueryStatement(dialect, select=[Column(dialect, "id")], from_=lateral)

    with pytest.raises(ValueError, match="LATERAL"):
        query.to_sql()


def _arm(dialect, table="a", **clauses):
    return QueryStatement(
        dialect, select=[Column(dialect, "id")], from_=table, **clauses
    )


def test_set_difference_is_minus_in_both_shapes(dialect: OracleDialect):
    left = _arm(dialect, "a")
    right = _arm(dialect, "b")

    binary_sql, _ = SetOperation(dialect, op="except", left=left, right=right).to_sql()
    statement_sql, _ = SetOperationStatement(
        dialect, op="except", parts=[left, right]
    ).to_sql()

    assert binary_sql == 'SELECT "ID" FROM "A" MINUS SELECT "ID" FROM "B"'
    assert statement_sql == binary_sql
    assert "EXCEPT" not in binary_sql


def test_union_all_spelling_is_unchanged(dialect: OracleDialect):
    left = _arm(dialect, "a")
    right = _arm(dialect, "b")

    sql, _ = SetOperationStatement(dialect, op="union_all", parts=[left, right]).to_sql()

    assert sql == 'SELECT "ID" FROM "A" UNION ALL SELECT "ID" FROM "B"'


def test_capability_gate_is_consulted_by_the_statement_formatter(
    dialect: OracleDialect, monkeypatch
):
    """The statement formatter is not a capability bypass."""
    monkeypatch.setattr(dialect, "supports_intersect", lambda: False)
    node = SetOperationStatement(
        dialect, op="intersect", parts=[_arm(dialect, "a"), _arm(dialect, "b")]
    )

    with pytest.raises(UnsupportedFeatureError, match="INTERSECT"):
        node.to_sql()


def test_arm_order_by_is_refused_not_parenthesised(dialect: OracleDialect):
    """Oracle cannot group set operators, so a per-arm ORDER BY is refused."""
    left = _arm(dialect, "a", order_by=OrderByClause(dialect, [Column(dialect, "id")]))
    right = _arm(dialect, "b")
    node = SetOperationStatement(dialect, op="union", parts=[left, right])

    with pytest.raises(ValueError, match=r"arm 0.*ORDER BY"):
        node.to_sql()

    assert dialect.supports_set_operation_parenthesized_arms() is False


def test_arm_limit_offset_is_refused(dialect: OracleDialect):
    left = _arm(dialect, "a")
    right = _arm(dialect, "b", limit_offset=LimitOffsetClause(dialect, limit=5))
    node = SetOperationStatement(dialect, op="union", parts=[left, right])

    with pytest.raises(ValueError, match=r"arm 1.*LIMIT/OFFSET"):
        node.to_sql()


def test_arm_for_update_is_refused(dialect: OracleDialect):
    left = _arm(dialect, "a", for_update=ForUpdateClause(dialect))
    right = _arm(dialect, "b")
    node = SetOperationStatement(dialect, op="union", parts=[left, right])

    with pytest.raises(ValueError, match=r"arm 0.*FOR UPDATE"):
        node.to_sql()


def test_trailing_order_by_applies_to_the_whole_compound(dialect: OracleDialect):
    node = SetOperationStatement(
        dialect,
        op="union_all",
        parts=[_arm(dialect, "a"), _arm(dialect, "b")],
        order_by=OrderByClause(dialect, [(Column(dialect, "id"), "DESC")]),
    )

    sql, params = node.to_sql()

    assert sql == (
        'SELECT "ID" FROM "A" UNION ALL SELECT "ID" FROM "B" '
        'ORDER BY "ID" DESC'
    )
    assert params == ()


def test_trailing_limit_needs_12c():
    """The trailing LIMIT/OFFSET gate is the version probe, not a constant."""
    old = OracleDialect(version=(11, 2, 0))
    node = SetOperationStatement(
        old,
        op="union_all",
        parts=[_arm(old, "a"), _arm(old, "b")],
        limit_offset=LimitOffsetClause(old, limit=5),
    )

    with pytest.raises(UnsupportedFeatureError, match="LIMIT/OFFSET"):
        node.to_sql()

    new = OracleDialect(version=(12, 0, 0))
    supported = SetOperationStatement(
        new,
        op="union_all",
        parts=[_arm(new, "a"), _arm(new, "b")],
        limit_offset=LimitOffsetClause(new, limit=5),
    )

    sql, params = supported.to_sql()

    assert sql.endswith('FETCH FIRST ? ROWS ONLY')
    assert params == (5,)
