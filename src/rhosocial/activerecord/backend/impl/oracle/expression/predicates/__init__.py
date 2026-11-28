# src/rhosocial/activerecord/backend/impl/oracle/expression/predicates/__init__.py
"""Oracle predicate expressions (hierarchical / flashback predicates)."""

from __future__ import annotations

import importlib

# name -> (relative module, attribute name); resolved on first access (PEP 562).
_EXPORTS: dict[str, tuple[str, str]] = {
    'OraclePriorExpression': ('..functions.hierarchical', 'OraclePriorExpression'),
    'OracleConnectByRootExpression': ('..functions.hierarchical', 'OracleConnectByRootExpression'),
    'OracleConnectByIsLeafExpression': ('..functions.hierarchical', 'OracleConnectByIsLeafExpression'),
    'OracleConnectByIsCycleExpression': ('..functions.hierarchical', 'OracleConnectByIsCycleExpression'),
    'OracleAsOfClause': ('..statements.flashback', 'OracleAsOfClause'),
    'OracleVersionsBetweenClause': ('..statements.flashback', 'OracleVersionsBetweenClause'),
}

__all__ = [
    'OraclePriorExpression',
    'OracleConnectByRootExpression',
    'OracleConnectByIsLeafExpression',
    'OracleConnectByIsCycleExpression',
    'OracleAsOfClause',
    'OracleVersionsBetweenClause',
]


def __getattr__(name: str):
    try:
        module_name, attr_name = _EXPORTS[name]
    except KeyError:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}") from None
    value = importlib.import_module(module_name, __name__).__dict__[attr_name]
    globals()[name] = value
    return value
