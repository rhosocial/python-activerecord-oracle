# rhosocial/activerecord/backend/impl/oracle/expression/value_types/__init__.py
"""Oracle value-type expressions (vector and partition boundary values)."""

import importlib

# Public name -> defining module. Private names here stay reachable
# through this package but are not part of __all__.
_EXPORTS = {
    'OraclePartitionMaxValue': 'rhosocial.activerecord.backend.impl.oracle.mixins.partition',
    'OraclePartitionValue': 'rhosocial.activerecord.backend.impl.oracle.mixins.partition',
    'OracleSubpartitionStrategy': 'rhosocial.activerecord.backend.impl.oracle.expression.query_parts.partition',
    'OracleVectorLiteralExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.vector',
    'OracleVectorOperandExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.functions.vector',
}

__all__ = [
    'OraclePartitionMaxValue',
    'OraclePartitionValue',
    'OracleSubpartitionStrategy',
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
