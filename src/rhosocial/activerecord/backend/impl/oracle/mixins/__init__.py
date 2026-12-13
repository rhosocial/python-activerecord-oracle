# src/rhosocial/activerecord/backend/impl/oracle/mixins/__init__.py
"""Oracle dialect mixin classes.

This package aggregates Oracle-specific mixins that, combined with the
core framework mixins, provide the full Oracle dialect surface area.
"""

from .analyze import OracleAnalyzeMixin
from .backend_mixin import OracleBackendMixin
from .collation import OracleCollationMixin
from .column import OracleModifyColumnMixin
from .column_type import OracleColumnTypeMixin
from .comment import OracleCommentMixin
from .constraint import OracleConstraintMixin
from .constraint_state import OracleConstraintStateMixin
from .concurrency import OracleConcurrencyMixin
from .database_assigned_column import OracleDatabaseAssignedColumnMixin
from .database_link import OracleDatabaseLinkMixin
from .datetime_op import OracleDateTimeMixin
from .ddl_column import OracleDDLColumnMixin
from .ddl_type import OracleTypeDDLMixin
from .dml import OracleDMLOperationMixin
from .expression import OracleExpressionMixin
from .features import OracleFeaturesMixin
from .flashback import OracleFlashbackMixin
from .functions import OracleFunctionFormatMixin
from .hierarchical import OracleHierarchicalMixin
from .hint import OracleHintMixin
from .index import OracleIndexMixin
from .introspection import OracleIntrospectionMixin
from .json import OracleJSONFunctionMixin
from .locking import OracleLockingMixin
from .materialized_view import OracleMaterializedViewMixin
from .optimizer_hint import OracleOptimizerHintMixin
from .pagination import OraclePaginationMixin
from .partition import OraclePartitionMixin
from .partition_maintenance import OraclePartitionMaintenanceMixin
from .partition_selection import OraclePartitionSelectionMixin
from .pivot import OraclePivotMixin
from .namespace import OracleNamespaceMixin
from .routine import OracleRoutineMixin
from .schema import OracleSchemaMixin
from .sequence import OracleSequenceMixin
from .set_operation import OracleSetOperationMixin
from .spatial import OracleSpatialMixin
from .synonym import OracleSynonymMixin
from .ddl_table import OracleTableMixin
from .transaction import OracleTransactionMixin
from .trigger import OracleTriggerMixin
from .truncate import OracleTruncateMixin
from .types import OracleTypeSupportMixin, OracleTypeSuggestionMixin
from .literal import OracleLiteralValueMixin
from .vector import OracleVectorMixin
from .ddl_view import OracleViewMixin
from .explain import OracleExplainMixin

__all__ = [
    "OracleAnalyzeMixin",
    "OracleBackendMixin",
    "OracleCollationMixin",
    "OracleColumnTypeMixin",
    "OracleConstraintMixin",
    "OracleDateTimeMixin",
    "OracleDDLColumnMixin",
    "OracleTypeDDLMixin",
    "OracleExpressionMixin",
    "OracleFeaturesMixin",
    "OracleFunctionFormatMixin",
    "OracleHierarchicalMixin",
    "OracleHintMixin",
    "OracleIndexMixin",
    "OracleIntrospectionMixin",
    "OracleJSONFunctionMixin",
    "OracleLockingMixin",
    "OracleMaterializedViewMixin",
    "OracleModifyColumnMixin",
    "OracleCommentMixin",
    "OracleConstraintStateMixin",
    "OracleConcurrencyMixin",
    "OracleDatabaseAssignedColumnMixin",
    "OracleDatabaseLinkMixin",
    "OracleDMLOperationMixin",
    "OracleFlashbackMixin",
    "OracleOptimizerHintMixin",
    "OraclePaginationMixin",
    "OraclePartitionMixin",
    "OraclePartitionMaintenanceMixin",
    "OraclePartitionSelectionMixin",
    "OraclePivotMixin",
    "OracleNamespaceMixin",
    "OracleRoutineMixin",
    "OracleSchemaMixin",
    "OracleSequenceMixin",
    "OracleSetOperationMixin",
    "OracleSpatialMixin",
    "OracleSynonymMixin",
    "OracleTableMixin",
    "OracleTransactionMixin",
    "OracleTriggerMixin",
    "OracleTruncateMixin",
    "OracleTypeSupportMixin",
    "OracleTypeSuggestionMixin",
    "OracleLiteralValueMixin",
    "OracleVectorMixin",
    "OracleViewMixin",
    "OracleExplainMixin",
]
