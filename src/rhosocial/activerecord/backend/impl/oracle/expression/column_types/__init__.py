# rhosocial/activerecord/backend/impl/oracle/expression/column_types/__init__.py
"""Oracle column definition and column-type expressions."""

import importlib

# Public name -> defining module. Private names here stay reachable
# through this package but are not part of __all__.
_EXPORTS = {
    'ColumnBase': 'rhosocial.activerecord.backend.impl.oracle.expression.column_types.column_types',
    'ColumnDefinition': 'rhosocial.activerecord.backend.impl.oracle.expression.column_types.column',
    'ColumnOptions': 'rhosocial.activerecord.backend.impl.oracle.expression.column_types.column',
    'GeometryColumn': 'rhosocial.activerecord.backend.impl.oracle.expression.column_types.column_types',
    'IntervalColumn': 'rhosocial.activerecord.backend.impl.oracle.expression.column_types.column_types',
    'Optional': 'rhosocial.activerecord.backend.impl.oracle.expression.column_types.column',
    'OracleColumnDefinition': 'rhosocial.activerecord.backend.impl.oracle.expression.column_types.column',
    'OracleColumnOptions': 'rhosocial.activerecord.backend.impl.oracle.expression.column_types.column',
    'OracleIntervalColumn': 'rhosocial.activerecord.backend.impl.oracle.expression.column_types.column_types',
    'OracleRowIdColumn': 'rhosocial.activerecord.backend.impl.oracle.expression.column_types.column_types',
    'OracleSdoGeometryColumn': 'rhosocial.activerecord.backend.impl.oracle.expression.column_types.column_types',
    'OracleVectorColumn': 'rhosocial.activerecord.backend.impl.oracle.expression.column_types.column_types',
    'OracleXmlColumn': 'rhosocial.activerecord.backend.impl.oracle.expression.column_types.column_types',
    'TYPE_CHECKING': 'rhosocial.activerecord.backend.impl.oracle.expression.column_types.column',
    'UnsupportedFeatureError': 'rhosocial.activerecord.backend.impl.oracle.expression.column_types.column_types',
    'VectorColumn': 'rhosocial.activerecord.backend.impl.oracle.expression.column_types.column_types',
    'XMLColumn': 'rhosocial.activerecord.backend.impl.oracle.expression.column_types.column_types',
    '_CAPABILITY_CHECKS': 'rhosocial.activerecord.backend.impl.oracle.expression.column_types.column_types',
    '_require': 'rhosocial.activerecord.backend.impl.oracle.expression.column_types.column_types',
    '_supports_spatial_type': 'rhosocial.activerecord.backend.impl.oracle.expression.column_types.column_types',
}

__all__ = [
    'OracleColumnDefinition',
    'OracleColumnOptions',
    'OracleIntervalColumn',
    'OracleRowIdColumn',
    'OracleSdoGeometryColumn',
    'OracleVectorColumn',
    'OracleXmlColumn',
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
