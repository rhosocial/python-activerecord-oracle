# src/rhosocial/activerecord/backend/impl/oracle/expression/ddl.py
"""Oracle migration-facing DDL surface.

Re-exports base DDL statements/actions and Oracle-specific DDL statements.
Import migration DDL from this module so migrations stay bound to the Oracle
backend's own expression namespace.
"""

from rhosocial.activerecord.backend.expression.statements.ddl_table import (
    CreateTableStatement,
    DropTableStatement,
)
from rhosocial.activerecord.backend.expression.statements.ddl_alter import (
    AlterTableStatement,
    AlterTableAction,
    AlterTableActionType,
    AddColumnAction,
    DropColumnAction,
    AlterColumnAction,
    AddTableConstraintAction,
    DropTableConstraintAction,
    AlterConstraintAction,
    RenameTableAction,
    RenameColumnAction,
    AddIndexAction,
    DropIndexAction,
    ColumnAlterOperation,
)
from rhosocial.activerecord.backend.expression.statements.ddl_index import (
    CreateIndexStatement,
    DropIndexStatement,
)
from rhosocial.activerecord.backend.expression.statements.ddl_view import (
    CreateViewStatement,
    DropViewStatement,
    CreateMaterializedViewStatement,
    DropMaterializedViewStatement,
)
from rhosocial.activerecord.backend.expression.statements.ddl_schema import (
    CreateSchemaStatement,
    DropSchemaStatement,
)
from rhosocial.activerecord.backend.expression.statements.ddl_sequence import (
    CreateSequenceStatement,
    DropSequenceStatement,
    AlterSequenceStatement,
)
from rhosocial.activerecord.backend.expression.statements.ddl_trigger import (
    CreateTriggerStatement,
    DropTriggerStatement,
)
from rhosocial.activerecord.backend.expression.statements.ddl_function import (
    CreateFunctionStatement,
    DropFunctionStatement,
)
from rhosocial.activerecord.backend.expression.statements.ddl_type import (
    CreateTypeStatement,
    AlterTypeStatement,
    DropTypeStatement,
)
from rhosocial.activerecord.backend.expression.statements.ddl_truncate import (
    TruncateStatement,
)

from .operators.alter_table import (
    OracleSetUnusedColumnsAction,
    OracleDropUnusedColumnsAction,
    OracleMoveTableAction,
    OracleShrinkSpaceAction,
    OracleReadOnlyAction,
    OracleRowMovementAction,
    OracleModifyColumnVisibilityAction,
    OracleModifyDefaultAttributesAction,
    OracleModifyColumnDefaultOnNullAction,
)
from .operators.constraint_state import (
    OracleEnableConstraintAction,
    OracleDisableConstraintAction,
    OracleModifyConstraintAction,
)
from .operators.partition_lifecycle import (
    OracleAddPartitionStatement,
    OracleDropPartitionStatement,
    OracleSplitPartitionStatement,
    OracleMergePartitionsStatement,
    OracleExchangePartitionStatement,
    OracleCoalescePartitionExpression,
    OracleMovePartitionStatement,
    OracleTruncatePartitionStatement,
)
from .query_parts.partition import (
    OraclePartitionByRange,
    OraclePartitionByList,
    OraclePartitionByHash,
    OracleIntervalPartitionClause,
    OracleReferencePartitionClause,
    OraclePartitionClause,
    OraclePartitionValue,
    OraclePartitionMaxValue,
    OracleSubpartitionClause,
    OracleSubpartitionStrategy,
    normalize_subpartition_strategy,
    partition_definition_options,
    subpartitions_count_of,
)
from .query_parts.table import (
    OracleTableCompressionClauseExpression,
    OracleTablespaceClauseExpression,
)
from .statements.sequence import (
    OracleCreateSequenceStatement,
    OracleDropSequenceStatement,
)
from .statements.materialized_view import (
    OracleCreateMaterializedViewStatement,
    OracleDropMaterializedViewStatement,
    OracleRefreshMaterializedViewStatement,
    OracleCreateMaterializedViewLogStatement,
)
from .statements.trigger import (
    OracleEnableTriggerStatement,
    OracleDisableTriggerStatement,
)
from .statements.comment import OracleCommentOnStatement
from .statements.ddl.routine import (
    OracleCreateProcedureStatement,
    OracleCreateFunctionStatement,
    OracleCreatePackageStatement,
    OracleCreatePackageBodyStatement,
    OracleDropRoutineStatement,
    OracleRoutineParameterMode,
    OracleRoutineParameter,
    OracleDropRoutineObjectType,
)
from .statements.ddl.synonym import (
    OracleCreateSynonymStatement,
    OracleDropSynonymStatement,
)
from .statements.ddl.database_link import (
    OracleCreateDatabaseLinkStatement,
    OracleDropDatabaseLinkStatement,
)
from .statements.ddl.type import (
    OracleObjectTypeDefinition,
    OracleVarrayTypeDefinition,
    OracleNestedTableTypeDefinition,
    OracleCreateTypeBodyStatement,
    OracleDropTypeBodyStatement,
    OracleSqljTypeDefinition,
    OracleIncompleteTypeDefinition,
    OracleTypeAttribute,
    OracleTypeMethod,
    OracleAlterTypeDependentHandling,
    OracleTypeAlterAction,
    OracleAlterTypeAddAttributeAction,
    OracleAlterTypeModifyAttributeAction,
    OracleAlterTypeDropAttributeAction,
    OracleAlterTypeAddMethodAction,
    OracleAlterTypeDropMethodAction,
    OracleAlterTypeLimitAction,
    OracleAlterTypeElementTypeAction,
    OracleAlterTypeCompileAction,
    OracleAlterTypeFinalAction,
    OracleAlterTypeInstantiableAction,
    OracleAlterTypeResetAction,
    OracleDropTypeExpression,
)

__all__ = [
    "CreateTableStatement",
    "DropTableStatement",
    "TruncateStatement",
    "AlterTableStatement",
    "AlterTableAction",
    "AlterTableActionType",
    "AddColumnAction",
    "DropColumnAction",
    "AlterColumnAction",
    "AddTableConstraintAction",
    "DropTableConstraintAction",
    "AlterConstraintAction",
    "RenameTableAction",
    "RenameColumnAction",
    "AddIndexAction",
    "DropIndexAction",
    "ColumnAlterOperation",
    "CreateIndexStatement",
    "DropIndexStatement",
    "CreateViewStatement",
    "DropViewStatement",
    "CreateMaterializedViewStatement",
    "DropMaterializedViewStatement",
    "CreateSchemaStatement",
    "DropSchemaStatement",
    "CreateSequenceStatement",
    "DropSequenceStatement",
    "AlterSequenceStatement",
    "CreateTriggerStatement",
    "DropTriggerStatement",
    "CreateFunctionStatement",
    "DropFunctionStatement",
    "CreateTypeStatement",
    "AlterTypeStatement",
    "DropTypeStatement",
    "OracleSetUnusedColumnsAction",
    "OracleDropUnusedColumnsAction",
    "OracleMoveTableAction",
    "OracleModifyColumnVisibilityAction",
    "OracleModifyDefaultAttributesAction",
    "OracleModifyColumnDefaultOnNullAction",
    "OracleShrinkSpaceAction",
    "OracleReadOnlyAction",
    "OracleRowMovementAction",
    "OracleEnableConstraintAction",
    "OracleDisableConstraintAction",
    "OracleModifyConstraintAction",
    "OracleAddPartitionStatement",
    "OracleDropPartitionStatement",
    "OracleSplitPartitionStatement",
    "OracleMergePartitionsStatement",
    "OracleExchangePartitionStatement",
    "OracleCoalescePartitionExpression",
    "OracleMovePartitionStatement",
    "OracleTruncatePartitionStatement",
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
    "OracleTableCompressionClauseExpression",
    "OracleTablespaceClauseExpression",
    "OracleCreateSequenceStatement",
    "OracleDropSequenceStatement",
    "OracleCreateMaterializedViewStatement",
    "OracleDropMaterializedViewStatement",
    "OracleRefreshMaterializedViewStatement",
    "OracleCreateMaterializedViewLogStatement",
    "OracleEnableTriggerStatement",
    "OracleDisableTriggerStatement",
    "OracleCommentOnStatement",
    "OracleCreateProcedureStatement",
    "OracleCreateFunctionStatement",
    "OracleCreatePackageStatement",
    "OracleCreatePackageBodyStatement",
    "OracleDropRoutineStatement",
    "OracleRoutineParameterMode",
    "OracleRoutineParameter",
    "OracleDropRoutineObjectType",
    "OracleCreateSynonymStatement",
    "OracleDropSynonymStatement",
    "OracleCreateDatabaseLinkStatement",
    "OracleDropDatabaseLinkStatement",
    "OracleObjectTypeDefinition",
    "OracleVarrayTypeDefinition",
    "OracleNestedTableTypeDefinition",
    "OracleCreateTypeBodyStatement",
    "OracleDropTypeBodyStatement",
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

