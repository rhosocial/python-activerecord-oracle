# src/rhosocial/activerecord/backend/impl/oracle/expression/functions/__init__.py
"""Oracle function-call, hierarchical-query and vector expressions."""

from __future__ import annotations

import importlib

# name -> (relative module, attribute name); resolved on first access (PEP 562).
_EXPORTS: dict[str, tuple[str, str]] = {
    'OracleListaggFunction': ('.functions', 'OracleListaggFunction'),
    'OraclePercentileContFunction': ('.functions', 'OraclePercentileContFunction'),
    'OraclePercentileDiscFunction': ('.functions', 'OraclePercentileDiscFunction'),
    'OracleJsonValueFunction': ('.functions', 'OracleJsonValueFunction'),
    'OracleJsonQueryFunction': ('.functions', 'OracleJsonQueryFunction'),
    'OracleJsonTableFunction': ('.functions', 'OracleJsonTableFunction'),
    'OracleConnectByExpression': ('.hierarchical', 'OracleConnectByExpression'),
    'OraclePriorExpression': ('.hierarchical', 'OraclePriorExpression'),
    'OracleConnectByRootExpression': ('.hierarchical', 'OracleConnectByRootExpression'),
    'OracleSysConnectByPathExpression': ('.hierarchical', 'OracleSysConnectByPathExpression'),
    'OracleConnectByIsLeafExpression': ('.hierarchical', 'OracleConnectByIsLeafExpression'),
    'OracleConnectByIsCycleExpression': ('.hierarchical', 'OracleConnectByIsCycleExpression'),
    'OracleLevelExpression': ('.hierarchical', 'OracleLevelExpression'),
    'OracleSiblingsExpression': ('.hierarchical', 'OracleSiblingsExpression'),
    'OracleVectorLiteralExpression': ('.vector', 'OracleVectorLiteralExpression'),
    'OracleVectorOperandExpression': ('.vector', 'OracleVectorOperandExpression'),
}

__all__ = [
    'OracleListaggFunction',
    'OraclePercentileContFunction',
    'OraclePercentileDiscFunction',
    'OracleJsonValueFunction',
    'OracleJsonQueryFunction',
    'OracleJsonTableFunction',
    'OracleConnectByExpression',
    'OraclePriorExpression',
    'OracleConnectByRootExpression',
    'OracleSysConnectByPathExpression',
    'OracleConnectByIsLeafExpression',
    'OracleConnectByIsCycleExpression',
    'OracleLevelExpression',
    'OracleSiblingsExpression',
    'OracleVectorLiteralExpression',
    'OracleVectorOperandExpression',
]


def __getattr__(name: str):
    try:
        module_name, attr_name = _EXPORTS[name]
    except KeyError:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}") from None
    value = importlib.import_module(module_name, __name__).__dict__[attr_name]
    globals()[name] = value
    return value
