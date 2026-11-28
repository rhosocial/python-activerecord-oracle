# src/rhosocial/activerecord/backend/impl/oracle/expression/statements/ddl/__init__.py
"""Oracle DDL expressions (synonyms, database links, routines, types)."""

from __future__ import annotations

import importlib

# name -> (relative module, attribute name); resolved on first access (PEP 562).
_EXPORTS: dict[str, tuple[str, str]] = {
    'OracleCreateDatabaseLinkStatement': ('.database_link', 'OracleCreateDatabaseLinkStatement'),
    'OracleDropDatabaseLinkStatement': ('.database_link', 'OracleDropDatabaseLinkStatement'),
    'OracleRoutineParameterMode': ('.routine', 'OracleRoutineParameterMode'),
    'OracleRoutineParameter': ('.routine', 'OracleRoutineParameter'),
    'OracleCreateProcedureStatement': ('.routine', 'OracleCreateProcedureStatement'),
    'OracleCreateFunctionStatement': ('.routine', 'OracleCreateFunctionStatement'),
    'OracleCreatePackageStatement': ('.routine', 'OracleCreatePackageStatement'),
    'OracleCreatePackageBodyStatement': ('.routine', 'OracleCreatePackageBodyStatement'),
    'OracleDropRoutineObjectType': ('.routine', 'OracleDropRoutineObjectType'),
    'OracleDropRoutineStatement': ('.routine', 'OracleDropRoutineStatement'),
    'OracleCreateSynonymStatement': ('.synonym', 'OracleCreateSynonymStatement'),
    'OracleDropSynonymStatement': ('.synonym', 'OracleDropSynonymStatement'),
    'OracleTypeAttribute': ('.type', 'OracleTypeAttribute'),
    'OracleTypeMethod': ('.type', 'OracleTypeMethod'),
    'OracleObjectTypeDefinition': ('.type', 'OracleObjectTypeDefinition'),
    'OracleSqljTypeDefinition': ('.type', 'OracleSqljTypeDefinition'),
    'OracleVarrayTypeDefinition': ('.type', 'OracleVarrayTypeDefinition'),
    'OracleNestedTableTypeDefinition': ('.type', 'OracleNestedTableTypeDefinition'),
    'OracleIncompleteTypeDefinition': ('.type', 'OracleIncompleteTypeDefinition'),
    'OracleAlterTypeDependentHandling': ('.type', 'OracleAlterTypeDependentHandling'),
    'OracleTypeAlterAction': ('.type', 'OracleTypeAlterAction'),
    'OracleAlterTypeAddAttributeAction': ('.type', 'OracleAlterTypeAddAttributeAction'),
    'OracleAlterTypeModifyAttributeAction': ('.type', 'OracleAlterTypeModifyAttributeAction'),
    'OracleAlterTypeDropAttributeAction': ('.type', 'OracleAlterTypeDropAttributeAction'),
    'OracleAlterTypeAddMethodAction': ('.type', 'OracleAlterTypeAddMethodAction'),
    'OracleAlterTypeDropMethodAction': ('.type', 'OracleAlterTypeDropMethodAction'),
    'OracleAlterTypeLimitAction': ('.type', 'OracleAlterTypeLimitAction'),
    'OracleAlterTypeElementTypeAction': ('.type', 'OracleAlterTypeElementTypeAction'),
    'OracleAlterTypeCompileAction': ('.type', 'OracleAlterTypeCompileAction'),
    'OracleAlterTypeFinalAction': ('.type', 'OracleAlterTypeFinalAction'),
    'OracleAlterTypeInstantiableAction': ('.type', 'OracleAlterTypeInstantiableAction'),
    'OracleAlterTypeResetAction': ('.type', 'OracleAlterTypeResetAction'),
    'OracleCreateTypeBodyStatement': ('.type', 'OracleCreateTypeBodyStatement'),
    'OracleDropTypeExpression': ('.type', 'OracleDropTypeExpression'),
    'OracleDropTypeBodyStatement': ('.type', 'OracleDropTypeBodyStatement'),
    'OracleDropTypeBodyExpression': ('.type', 'OracleDropTypeBodyExpression'),
}

__all__ = [
    'OracleCreateDatabaseLinkStatement',
    'OracleDropDatabaseLinkStatement',
    'OracleRoutineParameterMode',
    'OracleRoutineParameter',
    'OracleCreateProcedureStatement',
    'OracleCreateFunctionStatement',
    'OracleCreatePackageStatement',
    'OracleCreatePackageBodyStatement',
    'OracleDropRoutineObjectType',
    'OracleDropRoutineStatement',
    'OracleCreateSynonymStatement',
    'OracleDropSynonymStatement',
    'OracleTypeAttribute',
    'OracleTypeMethod',
    'OracleObjectTypeDefinition',
    'OracleSqljTypeDefinition',
    'OracleVarrayTypeDefinition',
    'OracleNestedTableTypeDefinition',
    'OracleIncompleteTypeDefinition',
    'OracleAlterTypeDependentHandling',
    'OracleTypeAlterAction',
    'OracleAlterTypeAddAttributeAction',
    'OracleAlterTypeModifyAttributeAction',
    'OracleAlterTypeDropAttributeAction',
    'OracleAlterTypeAddMethodAction',
    'OracleAlterTypeDropMethodAction',
    'OracleAlterTypeLimitAction',
    'OracleAlterTypeElementTypeAction',
    'OracleAlterTypeCompileAction',
    'OracleAlterTypeFinalAction',
    'OracleAlterTypeInstantiableAction',
    'OracleAlterTypeResetAction',
    'OracleCreateTypeBodyStatement',
    'OracleDropTypeExpression',
    'OracleDropTypeBodyStatement',
    'OracleDropTypeBodyExpression',
]


def __getattr__(name: str):
    try:
        module_name, attr_name = _EXPORTS[name]
    except KeyError:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}") from None
    value = importlib.import_module(module_name, __name__).__dict__[attr_name]
    globals()[name] = value
    return value
