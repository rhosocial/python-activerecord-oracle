# rhosocial/activerecord/backend/impl/oracle/expression/predicates/__init__.py
"""Oracle predicate expressions (hierarchical / flashback predicates)."""

import importlib

# Public name -> defining module. Private names here stay reachable
# through this package but are not part of __all__.
_EXPORTS = {
    'OracleAsOfClause': 'rhosocial.activerecord.backend.impl.oracle.expression.statements.flashback',
    'OracleConnectByIsCycleExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.hierarchical',
    'OracleConnectByIsLeafExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.hierarchical',
    'OracleConnectByRootExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.hierarchical',
    'OraclePriorExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.hierarchical',
    'OracleVersionsBetweenClause': 'rhosocial.activerecord.backend.impl.oracle.expression.statements.flashback',
}

__all__ = [
    'OracleAsOfClause',
    'OracleConnectByIsCycleExpression',
    'OracleConnectByIsLeafExpression',
    'OracleConnectByRootExpression',
    'OraclePriorExpression',
    'OracleVersionsBetweenClause',
]


def __getattr__(name):
    """Resolve a public name from this namespace lazily (no import cycles)."""
    module_name = _EXPORTS.get(name)
    if module_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module = importlib.import_module(module_name)
    value = vars(module)[name]
    globals()[name] = value
    return value
