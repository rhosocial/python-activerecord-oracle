# rhosocial/activerecord/backend/impl/oracle/expression/introspection/__init__.py
"""Oracle introspection query and SHOW expressions."""

import importlib

# Public name -> defining module. Private names here stay reachable
# through this package but are not part of __all__.
_EXPORTS = {
    'BaseExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.show',
    'IntrospectionExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.introspection',
    'Optional': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.show',
    'OracleConstraintListQueryStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.introspection',
    'OracleDomainExistsQueryStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.introspection',
    'OracleIndexExistsQueryStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.introspection',
    'OracleIndexStateQueryStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.introspection',
    'OraclePackageListQueryStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.introspection',
    'OraclePartitionListQueryStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.introspection',
    'OraclePrimaryKeyQueryStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.introspection',
    'OracleQueryDatabaseInfoExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.show',
    'OracleQueryExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.show',
    'OracleQueryInstanceInfoExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.show',
    'OracleQueryLocksExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.show',
    'OracleQueryNlsParametersExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.show',
    'OracleQueryObjectsExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.show',
    'OracleQueryRunningSQLExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.show',
    'OracleQuerySessionsExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.show',
    'OracleQueryWaitEventsExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.show',
    'OracleRoutineListQueryStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.introspection',
    'OracleSchemaListQueryStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.introspection',
    'OracleSequenceInfoQueryStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.introspection',
    'OracleSequenceListQueryStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.introspection',
    'OracleSynonymInfoQueryStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.introspection',
    'OracleSynonymListQueryStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.introspection',
    'OracleTableExistsQueryStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.introspection',
    'OracleTableStateQueryStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.introspection',
    'OracleTablespaceExistsQueryStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.introspection',
    'OracleTypeListQueryStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.introspection',
    'TYPE_CHECKING': 'rhosocial.activerecord.backend.impl.oracle.expression.introspection.introspection',
}

__all__ = [
    'OracleConstraintListQueryStatement',
    'OracleDomainExistsQueryStatement',
    'OracleIndexExistsQueryStatement',
    'OracleIndexStateQueryStatement',
    'OraclePackageListQueryStatement',
    'OraclePartitionListQueryStatement',
    'OraclePrimaryKeyQueryStatement',
    'OracleQueryDatabaseInfoExpression',
    'OracleQueryExpression',
    'OracleQueryInstanceInfoExpression',
    'OracleQueryLocksExpression',
    'OracleQueryNlsParametersExpression',
    'OracleQueryObjectsExpression',
    'OracleQueryRunningSQLExpression',
    'OracleQuerySessionsExpression',
    'OracleQueryWaitEventsExpression',
    'OracleRoutineListQueryStatement',
    'OracleSchemaListQueryStatement',
    'OracleSequenceInfoQueryStatement',
    'OracleSequenceListQueryStatement',
    'OracleSynonymInfoQueryStatement',
    'OracleSynonymListQueryStatement',
    'OracleTableExistsQueryStatement',
    'OracleTableStateQueryStatement',
    'OracleTablespaceExistsQueryStatement',
    'OracleTypeListQueryStatement',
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
