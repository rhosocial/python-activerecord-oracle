# rhosocial/activerecord/backend/impl/oracle/expression/functions/__init__.py
"""Oracle function-call, hierarchical-query and vector expressions."""

import importlib

# Public name -> defining module. Private names here stay reachable
# through this package but are not part of __all__.
_EXPORTS = {
    'Any': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.vector',
    'BaseExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.hierarchical',
    'FunctionCall': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.functions',
    'List': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.hierarchical',
    'Optional': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.functions',
    'OracleConnectByExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.hierarchical',
    'OracleConnectByIsCycleExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.hierarchical',
    'OracleConnectByIsLeafExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.hierarchical',
    'OracleConnectByRootExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.hierarchical',
    'OracleJsonQueryFunction': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.functions',
    'OracleJsonTableFunction': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.functions',
    'OracleJsonValueFunction': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.functions',
    'OracleLevelExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.hierarchical',
    'OracleListaggFunction': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.functions',
    'OraclePercentileContFunction': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.functions',
    'OraclePercentileDiscFunction': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.functions',
    'OraclePriorExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.hierarchical',
    'OracleSiblingsExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.hierarchical',
    'OracleSysConnectByPathExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.hierarchical',
    'OracleVectorLiteralExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.vector',
    'OracleVectorOperandExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.vector',
    'TYPE_CHECKING': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.functions',
    'Union': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.functions',
    'annotations': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.functions',
}

__all__ = [
    'OracleConnectByExpression',
    'OracleConnectByIsCycleExpression',
    'OracleConnectByIsLeafExpression',
    'OracleConnectByRootExpression',
    'OracleJsonQueryFunction',
    'OracleJsonTableFunction',
    'OracleJsonValueFunction',
    'OracleLevelExpression',
    'OracleListaggFunction',
    'OraclePercentileContFunction',
    'OraclePercentileDiscFunction',
    'OraclePriorExpression',
    'OracleSiblingsExpression',
    'OracleSysConnectByPathExpression',
    'OracleVectorLiteralExpression',
    'OracleVectorOperandExpression',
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
