# rhosocial/activerecord/backend/impl/oracle/expression/types/__init__.py
"""Oracle DDL DataType expressions."""

import importlib

# Public name -> defining module. Private names here stay reachable
# through this package but are not part of __all__.
_EXPORTS = {
    'BlobType': 'rhosocial.activerecord.backend.impl.oracle.expression.types.types',
    'DoubleType': 'rhosocial.activerecord.backend.impl.oracle.expression.types.types',
    'FloatType': 'rhosocial.activerecord.backend.impl.oracle.expression.types.types',
    'LENGTH_PARAMETERS': 'rhosocial.activerecord.backend.impl.oracle.expression.types.types',
    'Optional': 'rhosocial.activerecord.backend.impl.oracle.expression.types.types',
    'OracleBinaryDoubleType': 'rhosocial.activerecord.backend.impl.oracle.expression.types.types',
    'OracleBinaryFloatType': 'rhosocial.activerecord.backend.impl.oracle.expression.types.types',
    'OracleLongRawType': 'rhosocial.activerecord.backend.impl.oracle.expression.types.types',
    'OracleLongType': 'rhosocial.activerecord.backend.impl.oracle.expression.types.types',
    'OracleNClobType': 'rhosocial.activerecord.backend.impl.oracle.expression.types.types',
    'OracleNVarChar2Type': 'rhosocial.activerecord.backend.impl.oracle.expression.types.types',
    'OracleRawType': 'rhosocial.activerecord.backend.impl.oracle.expression.types.types',
    'OracleTimestampLtzType': 'rhosocial.activerecord.backend.impl.oracle.expression.types.types',
    'TextType': 'rhosocial.activerecord.backend.impl.oracle.expression.types.types',
    'TimestampTzType': 'rhosocial.activerecord.backend.impl.oracle.expression.types.types',
    'VarBinaryType': 'rhosocial.activerecord.backend.impl.oracle.expression.types.types',
    'VarCharType': 'rhosocial.activerecord.backend.impl.oracle.expression.types.types',
    'annotations': 'rhosocial.activerecord.backend.impl.oracle.expression.types.types',
}

__all__ = [
    'OracleBinaryDoubleType',
    'OracleBinaryFloatType',
    'OracleLongRawType',
    'OracleLongType',
    'OracleNClobType',
    'OracleNVarChar2Type',
    'OracleRawType',
    'OracleTimestampLtzType',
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
