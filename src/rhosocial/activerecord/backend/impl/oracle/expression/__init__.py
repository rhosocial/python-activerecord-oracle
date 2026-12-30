# expression/__init__.py
"""
Oracle-specific SQL expression definitions.

This module provides expression classes for Oracle-specific SQL features
including hierarchical queries (CONNECT BY), PIVOT/UNPIVOT, and query hints.
"""

from .functions import (
    OracleConnectByExpression, OraclePriorExpression,
    OracleConnectByRootExpression, OracleSysConnectByPathExpression,
    OracleConnectByIsLeafExpression, OracleConnectByIsCycleExpression,
    OracleLevelExpression, OracleSiblingsExpression,
    OracleVectorLiteralExpression, OracleVectorOperandExpression,
    OracleListaggFunction,
    OraclePercentileContFunction,
    OraclePercentileDiscFunction,
    OracleJsonValueFunction,
    OracleJsonQueryFunction,
    OracleJsonTableFunction,
)
from .operators import (
    OraclePivot, OracleUnpivot,
    OracleSetUnusedColumnsAction, OracleDropUnusedColumnsAction,
    OracleMoveTableAction,
    OracleModifyColumnVisibilityAction, OracleShrinkSpaceAction,
    OracleReadOnlyAction, OracleRowMovementAction,
    OracleModifyDefaultAttributesAction,
    OracleModifyColumnDefaultOnNullAction,
    OracleEnableConstraintAction,
    OracleDisableConstraintAction,
    OracleModifyConstraintAction,
)
from .query_parts import (
    OracleHintExpression,
    index_hint, index_asc_hint, index_desc_hint,
    full_hint, parallel_hint, parallel_hint_default, no_parallel_hint,
    leading_hint, ordered_hint,
    use_nl_hint, use_hash_hint, use_merge_hint,
    first_rows_hint, all_rows_hint,
    append_hint, cardinality_hint,
    dynamic_sampling_hint, gather_plan_statistics_hint,
    monitor_hint, no_monitor_hint,
    OracleTableCompressionClauseExpression, OracleTablespaceClauseExpression,
)
from .statements import (
    OracleForUpdateExpression, OracleForUpdateClause, OracleLockTableStatement,
    OracleMergeStatement,
    for_update, for_update_nowait, for_update_wait, for_update_skip_locked,
    OracleSequenceValueMode, OracleSequenceValueExpression,
    OracleCreateSequenceStatement, OracleDropSequenceStatement,
    MaterializedViewRefreshMethod, MaterializedViewRefreshTrigger,
    MaterializedViewBuildMode,
    OracleCreateMaterializedViewStatement,
    OracleCreateMaterializedViewLogStatement,
    OracleDropMaterializedViewStatement,
    OracleRefreshMaterializedViewStatement,
    OracleRefreshMethod,
    OracleCommentObjectType, OracleCommentOnStatement,
    OracleAsOfMode, OracleVersionsBetweenMode,
    OracleAsOfClause, OracleVersionsBetweenClause,
    OracleFlashbackTableStatement,
    OraclePurgeObjectType, OraclePurgeStatement,
    OracleAnalyzeMode, OracleAnalyzeStatement,
    OracleDisableTriggerStatement, OracleEnableTriggerStatement,
)
from .column_types import (
    OracleColumnDefinition,
    OracleColumnOptions,
)
from .statements.ddl import (
    OracleCreateSynonymStatement, OracleDropSynonymStatement,
    OracleCreateDatabaseLinkStatement, OracleDropDatabaseLinkStatement,
    OracleRoutineParameterMode, OracleRoutineParameter,
    OracleCreateProcedureStatement, OracleCreateFunctionStatement,
    OracleCreatePackageStatement, OracleCreatePackageBodyStatement,
    OracleDropRoutineObjectType, OracleDropRoutineStatement,
    OracleTypeAttribute, OracleTypeMethod,
    OracleObjectTypeDefinition, OracleSqljTypeDefinition,
    OracleVarrayTypeDefinition, OracleNestedTableTypeDefinition,
    OracleIncompleteTypeDefinition, OracleAlterTypeDependentHandling,
    OracleTypeAlterAction, OracleAlterTypeAddAttributeAction,
    OracleAlterTypeModifyAttributeAction, OracleAlterTypeDropAttributeAction,
    OracleAlterTypeAddMethodAction, OracleAlterTypeDropMethodAction,
    OracleAlterTypeLimitAction, OracleAlterTypeElementTypeAction,
    OracleAlterTypeCompileAction, OracleAlterTypeFinalAction,
    OracleAlterTypeInstantiableAction, OracleAlterTypeResetAction,
    OracleCreateTypeBodyStatement, OracleDropTypeExpression,
    OracleDropTypeBodyStatement, OracleDropTypeBodyExpression,
)
from .objects import OracleRemoteName, OraclePackage, OracleTable
from .sources import OracleNamedRelationRef

__all__ = [
'OracleColumnDefinition', 'OracleColumnOptions',
# Hierarchical query expressions
'OracleConnectByExpression', 'OraclePriorExpression',
'OracleConnectByRootExpression', 'OracleSysConnectByPathExpression',
'OracleConnectByIsLeafExpression', 'OracleConnectByIsCycleExpression',
'OracleLevelExpression', 'OracleSiblingsExpression',
    # PIVOT/UNPIVOT expressions
    'OraclePivot', 'OracleUnpivot',
    # Query hints
    'OracleHintExpression',
    'index_hint', 'index_asc_hint', 'index_desc_hint',
    'full_hint', 'parallel_hint', 'parallel_hint_default', 'no_parallel_hint',
    'leading_hint', 'ordered_hint',
    'use_nl_hint', 'use_hash_hint', 'use_merge_hint',
    'first_rows_hint', 'all_rows_hint',
    'append_hint', 'cardinality_hint',
    'dynamic_sampling_hint', 'gather_plan_statistics_hint',
    'monitor_hint', 'no_monitor_hint',
    # Locking expressions
    'OracleForUpdateExpression', 'OracleForUpdateClause', 'OracleLockTableStatement',
    'OracleMergeStatement',
    'for_update', 'for_update_nowait', 'for_update_wait', 'for_update_skip_locked',
    # Sequence expressions
    'OracleSequenceValueMode', 'OracleSequenceValueExpression',
    'OracleCreateSequenceStatement', 'OracleDropSequenceStatement',
    # Materialized view expressions
    'MaterializedViewRefreshMethod', 'MaterializedViewRefreshTrigger',
    'MaterializedViewBuildMode',
    'OracleCreateMaterializedViewStatement',
    'OracleCreateMaterializedViewLogStatement',
    'OracleDropMaterializedViewStatement',
    'OracleRefreshMaterializedViewStatement',
    'OracleRefreshMethod',
    # COMMENT ON expressions
    'OracleCommentObjectType', 'OracleCommentOnStatement',
    # FLASHBACK family expressions
    'OracleAsOfMode', 'OracleVersionsBetweenMode',
    'OracleAsOfClause', 'OracleVersionsBetweenClause',
    'OracleFlashbackTableStatement',
    'OraclePurgeObjectType', 'OraclePurgeStatement',
    # ALTER TABLE table-level clause actions
    'OracleSetUnusedColumnsAction', 'OracleDropUnusedColumnsAction',
    'OracleMoveTableAction',
    'OracleModifyColumnVisibilityAction', 'OracleShrinkSpaceAction',
    'OracleReadOnlyAction', 'OracleRowMovementAction',
    'OracleModifyDefaultAttributesAction',
    'OracleModifyColumnDefaultOnNullAction',
    # Constraint-state actions (ENABLE / DISABLE / MODIFY CONSTRAINT)
    'OracleEnableConstraintAction', 'OracleDisableConstraintAction',
    'OracleModifyConstraintAction',
    # SYNONYM / DATABASE LINK expressions
    'OracleCreateSynonymStatement', 'OracleDropSynonymStatement',
    'OracleCreateDatabaseLinkStatement', 'OracleDropDatabaseLinkStatement',
    # PL/SQL routine and package expressions
    'OracleRoutineParameterMode', 'OracleRoutineParameter',
    'OracleCreateProcedureStatement', 'OracleCreateFunctionStatement',
    'OracleCreatePackageStatement', 'OracleCreatePackageBodyStatement',
    'OracleDropRoutineObjectType', 'OracleDropRoutineStatement',
    # User-defined TYPE DDL expressions
    'OracleTypeAttribute', 'OracleTypeMethod',
    'OracleObjectTypeDefinition', 'OracleSqljTypeDefinition',
    'OracleVarrayTypeDefinition', 'OracleNestedTableTypeDefinition',
    'OracleIncompleteTypeDefinition', 'OracleAlterTypeDependentHandling',
    'OracleTypeAlterAction', 'OracleAlterTypeAddAttributeAction',
    'OracleAlterTypeModifyAttributeAction', 'OracleAlterTypeDropAttributeAction',
    'OracleAlterTypeAddMethodAction', 'OracleAlterTypeDropMethodAction',
    'OracleAlterTypeLimitAction', 'OracleAlterTypeElementTypeAction',
    'OracleAlterTypeCompileAction', 'OracleAlterTypeFinalAction',
    'OracleAlterTypeInstantiableAction', 'OracleAlterTypeResetAction',
    'OracleCreateTypeBodyStatement', 'OracleDropTypeExpression',
    'OracleDropTypeBodyStatement', 'OracleDropTypeBodyExpression',
    # ANALYZE TABLE expressions
    'OracleAnalyzeMode', 'OracleAnalyzeStatement',
    # Schema objects and named-relation references
    'OracleRemoteName', 'OraclePackage', 'OracleTable', 'OracleNamedRelationRef',
    # Vector expressions
    'OracleVectorLiteralExpression', 'OracleVectorOperandExpression',
    # Table clause expressions
    'OracleTableCompressionClauseExpression', 'OracleTablespaceClauseExpression',
    # Trigger DDL expressions
    'OracleDisableTriggerStatement', 'OracleEnableTriggerStatement',
    # Oracle derived function-call nodes (LISTAGG / PERCENTILE / JSON)
    'OracleListaggFunction', 'OraclePercentileContFunction',
    'OraclePercentileDiscFunction', 'OracleJsonValueFunction',
    'OracleJsonQueryFunction', 'OracleJsonTableFunction',
]

from . import ddl  # migration-facing DDL surface

