# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/expression/test_expression_registry_construct.py
"""Oracle's published expression table, and where a value goes in SQL.

The backend publishes a frozen ``kind -> FQN`` table: core's kinds plus Oracle's
own, never a sibling backend's. Resolution is a whitelist lookup, not an import
driven by an artifact. Rendering is a separate matter: core's one ``Parameter``
node binds by default and writes SQL text only at an inline position, which is
what a DDL syntax position needs. This file is construct-level: a dialect is
built directly, no connection and no emulator are involved.
"""

import pytest

from rhosocial.activerecord.backend.expression.core import Column, Parameter
from rhosocial.activerecord.backend.expression.predicates import ComparisonPredicate
from rhosocial.activerecord.backend.expression_registry import CORE_EXPRESSIONS
from rhosocial.activerecord.backend.impl.dummy.expression_registry import DUMMY_EXPRESSIONS
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.expression.hierarchical import (
    OracleLevelExpression,
)
from rhosocial.activerecord.backend.impl.oracle.expression_registry import (
    ORACLE_EXPRESSIONS,
    ORACLE_EXPRESSION_REGISTRY,
)
from rhosocial.activerecord.backend.impl.sqlite.expression_registry import SQLITE_EXPRESSIONS


@pytest.fixture
def dialect() -> OracleDialect:
    return OracleDialect(version=(19, 0, 0))


def test_registry_is_frozen_core_plus_oracle_kinds_only() -> None:
    registry = ORACLE_EXPRESSION_REGISTRY
    assert registry.is_frozen
    assert registry.node_kinds() == tuple(sorted(set(CORE_EXPRESSIONS) | set(ORACLE_EXPRESSIONS)))

    sibling_only = (set(SQLITE_EXPRESSIONS) | set(DUMMY_EXPRESSIONS)) - set(CORE_EXPRESSIONS)
    assert {"sqlite_vacuum_statement", "_dummy_type_definition"} <= sibling_only
    assert not sibling_only & set(registry.node_kinds())


def test_registry_resolves_core_parameter_and_an_oracle_kind() -> None:
    assert ORACLE_EXPRESSION_REGISTRY.resolve_node("parameter") is Parameter

    kind = "oracle_level_expression"
    assert ORACLE_EXPRESSIONS[kind] == (
        f"{OracleLevelExpression.__module__}.{OracleLevelExpression.__qualname__}"
    )
    assert ORACLE_EXPRESSION_REGISTRY.resolve_node(kind) is OracleLevelExpression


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
