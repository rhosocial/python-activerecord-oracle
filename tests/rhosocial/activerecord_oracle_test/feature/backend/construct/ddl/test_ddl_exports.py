# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/ddl/test_ddl_exports.py
"""Smoke tests for the Oracle migration DDL surface (expression.ddl).

Ensures migration-relevant DDL symbols are exported from the Oracle backend's
own expression namespace.
"""


def test_ddl_exports_migration_surface():
    from rhosocial.activerecord.backend.impl.oracle.expression import ddl

    expected = [
        # alter table actions
        "OracleSetUnusedColumnsAction",
        "OracleDropUnusedColumnsAction",
        "OracleMoveTableAction",
        "OracleShrinkSpaceAction",
        "OracleReadOnlyAction",
        "OracleRowMovementAction",
        "OracleModifyColumnVisibilityAction",
        "OracleModifyDefaultAttributesAction",
        "OracleModifyColumnDefaultOnNullAction",
        # partition maintenance
        "OracleAddPartitionStatement",
        "OracleDropPartitionStatement",
        "OracleSplitPartitionStatement",
        "OracleMergePartitionsStatement",
        "OracleExchangePartitionStatement",
        "OracleCoalescePartitionExpression",
        "OracleMovePartitionStatement",
        "OracleTruncatePartitionStatement",
        # partition clauses / details
        "OraclePartitionByRange",
        "OraclePartitionByList",
        "OraclePartitionByHash",
        "OracleIntervalPartitionClause",
        "OracleReferencePartitionClause",
        "OraclePartitionClause",
        "OraclePartitionValue",
        "OraclePartitionMaxValue",
        "OracleSubpartitionClause",
        "OracleSubpartitionStrategy",
        "normalize_subpartition_strategy",
        "partition_definition_options",
        "subpartitions_count_of",
        # table/storage clauses
        "OracleTableCompressionClauseExpression",
        "OracleTablespaceClauseExpression",
        # materialized view
        "OracleCreateMaterializedViewLogStatement",
        # routine
        "OracleRoutineParameterMode",
        "OracleRoutineParameter",
        "OracleDropRoutineObjectType",
        # type DDL
        "OracleSqljTypeDefinition",
        "OracleIncompleteTypeDefinition",
        "OracleTypeAttribute",
        "OracleTypeMethod",
        "OracleAlterTypeDependentHandling",
        "OracleTypeAlterAction",
        "OracleAlterTypeAddAttributeAction",
        "OracleAlterTypeModifyAttributeAction",
        "OracleAlterTypeDropAttributeAction",
        "OracleAlterTypeAddMethodAction",
        "OracleAlterTypeDropMethodAction",
        "OracleAlterTypeLimitAction",
        "OracleAlterTypeElementTypeAction",
        "OracleAlterTypeCompileAction",
        "OracleAlterTypeFinalAction",
        "OracleAlterTypeInstantiableAction",
        "OracleAlterTypeResetAction",
        "OracleDropTypeExpression",
    ]

    missing = [name for name in expected if not hasattr(ddl, name)]
    assert not missing, f"missing ddl exports: {missing}"


def test_ddl_partition_value_builds():
    from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
    from rhosocial.activerecord.backend.impl.oracle.expression.ddl import (
        OraclePartitionValue,
        OraclePartitionMaxValue,
    )

    d = OracleDialect(version=(19, 0, 0))
    sql, params = OraclePartitionValue(d, 10).to_sql()
    assert sql == "10"
    assert params == ()
    sql2, _ = OraclePartitionMaxValue(d).to_sql()
    assert sql2 == "MAXVALUE"
