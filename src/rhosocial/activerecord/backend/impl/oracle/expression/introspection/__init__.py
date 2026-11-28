# src/rhosocial/activerecord/backend/impl/oracle/expression/introspection/__init__.py
"""Oracle introspection query and SHOW expressions."""

from __future__ import annotations

import importlib

# name -> (relative module, attribute name); resolved on first access (PEP 562).
_EXPORTS: dict[str, tuple[str, str]] = {
    'OracleConstraintListQueryStatement': ('.introspection', 'OracleConstraintListQueryStatement'),
    'OracleDomainExistsQueryStatement': ('.introspection', 'OracleDomainExistsQueryStatement'),
    'OracleIndexExistsQueryStatement': ('.introspection', 'OracleIndexExistsQueryStatement'),
    'OracleIndexStateQueryStatement': ('.introspection', 'OracleIndexStateQueryStatement'),
    'OraclePackageListQueryStatement': ('.introspection', 'OraclePackageListQueryStatement'),
    'OraclePartitionListQueryStatement': ('.introspection', 'OraclePartitionListQueryStatement'),
    'OraclePrimaryKeyQueryStatement': ('.introspection', 'OraclePrimaryKeyQueryStatement'),
    'OracleRoutineListQueryStatement': ('.introspection', 'OracleRoutineListQueryStatement'),
    'OracleSchemaListQueryStatement': ('.introspection', 'OracleSchemaListQueryStatement'),
    'OracleSequenceInfoQueryStatement': ('.introspection', 'OracleSequenceInfoQueryStatement'),
    'OracleSequenceListQueryStatement': ('.introspection', 'OracleSequenceListQueryStatement'),
    'OracleSynonymInfoQueryStatement': ('.introspection', 'OracleSynonymInfoQueryStatement'),
    'OracleSynonymListQueryStatement': ('.introspection', 'OracleSynonymListQueryStatement'),
    'OracleTableExistsQueryStatement': ('.introspection', 'OracleTableExistsQueryStatement'),
    'OracleTableStateQueryStatement': ('.introspection', 'OracleTableStateQueryStatement'),
    'OracleTablespaceExistsQueryStatement': ('.introspection', 'OracleTablespaceExistsQueryStatement'),
    'OracleTypeListQueryStatement': ('.introspection', 'OracleTypeListQueryStatement'),
    'OracleQueryExpression': ('.show', 'OracleQueryExpression'),
    'OracleQuerySessionsExpression': ('.show', 'OracleQuerySessionsExpression'),
    'OracleQueryRunningSQLExpression': ('.show', 'OracleQueryRunningSQLExpression'),
    'OracleQueryDatabaseInfoExpression': ('.show', 'OracleQueryDatabaseInfoExpression'),
    'OracleQueryInstanceInfoExpression': ('.show', 'OracleQueryInstanceInfoExpression'),
    'OracleQueryObjectsExpression': ('.show', 'OracleQueryObjectsExpression'),
    'OracleQueryLocksExpression': ('.show', 'OracleQueryLocksExpression'),
    'OracleQueryWaitEventsExpression': ('.show', 'OracleQueryWaitEventsExpression'),
    'OracleQueryNlsParametersExpression': ('.show', 'OracleQueryNlsParametersExpression'),
}

__all__ = [
    'OracleConstraintListQueryStatement',
    'OracleDomainExistsQueryStatement',
    'OracleIndexExistsQueryStatement',
    'OracleIndexStateQueryStatement',
    'OraclePackageListQueryStatement',
    'OraclePartitionListQueryStatement',
    'OraclePrimaryKeyQueryStatement',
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
    'OracleQueryExpression',
    'OracleQuerySessionsExpression',
    'OracleQueryRunningSQLExpression',
    'OracleQueryDatabaseInfoExpression',
    'OracleQueryInstanceInfoExpression',
    'OracleQueryObjectsExpression',
    'OracleQueryLocksExpression',
    'OracleQueryWaitEventsExpression',
    'OracleQueryNlsParametersExpression',
]


def __getattr__(name: str):
    try:
        module_name, attr_name = _EXPORTS[name]
    except KeyError:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}") from None
    value = importlib.import_module(module_name, __name__).__dict__[attr_name]
    globals()[name] = value
    return value
