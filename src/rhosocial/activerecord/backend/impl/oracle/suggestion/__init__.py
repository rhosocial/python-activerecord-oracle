# src/rhosocial/activerecord/backend/impl/oracle/suggestion/__init__.py
"""Oracle backend suggestion implementations.

The concrete answers to the core ``backend.suggestion`` protocols live here,
one mixin per file, separate from the general-purpose dialect mixins. They are
composed first on ``OracleDialect`` so no core mixin can shadow their answers.
"""

from ._common import OraclePartitionSuggestionBase
from .batch_limits_suggestion import (
    ORACLE_IN_LIST_CEILING,
    OracleBatchLimitsSuggestionMixin,
)
from .column_reorder_suggestion import OracleColumnReorderSuggestionMixin
from .column_type_suggestion import OracleColumnTypeSuggestionMixin
from .create_table_layout_suggestion import OracleCreateTableLayoutSuggestionMixin
from .data_adapter_suggestion import OracleDataAdapterSuggestionMixin
from .data_type_suggestion import OracleDataTypeSuggestionMixin
from .data_type_suggestions import (
    ORACLE_DATA_TYPE_SUGGESTIONS,
    ORACLE_SPECIFIC_DATA_TYPE_SUGGESTIONS,
    OracleDataTypeSuggestionsMixin,
)
from .dml_returning_suggestion import OracleDMLReturningSuggestionMixin
from .function_suggestion import OracleFunctionSuggestionMixin
from .index_suggestion import ORACLE_INDEX_TYPES, OracleIndexSuggestionMixin
from .string_concatenation_suggestion import OracleStringConcatenationSuggestionMixin
from .generated_key_suggestion import OracleGeneratedKeySuggestionMixin
from .create_table_suggestion import OracleCreateTableSuggestionMixin
from .drop_table_suggestion import OracleDropTableSuggestionMixin
from .alter_column_suggestion import (
    OracleAlterAddColumnSuggestionMixin,
    OracleAlterDropColumnSuggestionMixin,
    OracleAlterModifyColumnSuggestionMixin,
    OracleAlterRenameColumnSuggestionMixin,
    OracleAlterReorderColumnSuggestionMixin,
)
from .alter_constraint_suggestion import (
    OracleAlterAddConstraintSuggestionMixin,
    OracleAlterAddPrimaryKeySuggestionMixin,
    OracleAlterDropConstraintSuggestionMixin,
    OracleAlterDropPrimaryKeySuggestionMixin,
    OracleAlterRenameConstraintSuggestionMixin,
)
from .alter_comment_suggestion import OracleAlterCommentSuggestionMixin
from .alter_index_suggestion import (
    OracleAlterAddIndexSuggestionMixin,
    OracleAlterDropIndexSuggestionMixin,
    OracleAlterRenameIndexSuggestionMixin,
)
from .alter_partition_suggestion import OracleAlterPartitionSuggestionMixin
from .alter_rename_table_suggestion import OracleAlterRenameTableSuggestionMixin
from .alter_sequence_suggestion import (
    OracleAlterAlterSequenceSuggestionMixin,
    OracleAlterCreateSequenceSuggestionMixin,
    OracleAlterDropSequenceSuggestionMixin,
)
from .alter_table_options_suggestion import OracleAlterTableOptionsSuggestionMixin
from .partition_add_suggestion import OraclePartitionAddSuggestionMixin
from .partition_analyze_suggestion import OraclePartitionAnalyzeSuggestionMixin
from .partition_attach_suggestion import OraclePartitionAttachSuggestionMixin
from .partition_build_suggestion import OraclePartitionBuildSuggestionMixin
from .partition_check_suggestion import OraclePartitionCheckSuggestionMixin
from .partition_coalesce_suggestion import OraclePartitionCoalesceSuggestionMixin
from .partition_detach_suggestion import OraclePartitionDetachSuggestionMixin
from .partition_drop_suggestion import OraclePartitionDropSuggestionMixin
from .partition_exchange_suggestion import OraclePartitionExchangeSuggestionMixin
from .partition_merge_suggestion import OraclePartitionMergeSuggestionMixin
from .partition_move_suggestion import OraclePartitionMoveSuggestionMixin
from .partition_optimize_suggestion import OraclePartitionOptimizeSuggestionMixin
from .partition_rebuild_suggestion import OraclePartitionRebuildSuggestionMixin
from .partition_remove_partitioning_suggestion import (
    OraclePartitionRemovePartitioningSuggestionMixin,
)
from .partition_repair_suggestion import OraclePartitionRepairSuggestionMixin
from .partition_retention_suggestion import OraclePartitionRetentionSuggestionMixin
from .partition_scheme_change_suggestion import OraclePartitionSchemeChangeSuggestionMixin
from .partition_split_suggestion import OraclePartitionSplitSuggestionMixin
from .partition_table_drop_suggestion import OraclePartitionTableDropSuggestionMixin
from .partition_truncate_suggestion import OraclePartitionTruncateSuggestionMixin
from .specific_column_type_suggestion import OracleSpecificColumnTypeSuggestionMixin
from .specific_data_adapter_suggestion import OracleSpecificDataAdapterSuggestionMixin
from .specific_data_type_suggestion import OracleSpecificDataTypeSuggestionMixin
from .substitute_type_suggestion import OracleSubstituteTypeSuggestionMixin
from .table_constraint_change_suggestion import OracleTableConstraintChangeSuggestionMixin
from .table_index_change_suggestion import OracleTableIndexChangeSuggestionMixin
from .table_reshape_suggestion import OracleTableReshapeSuggestionMixin
from .upsert_suggestion import OracleUpsertSuggestionMixin

__all__ = [
    "ORACLE_DATA_TYPE_SUGGESTIONS",
    "ORACLE_IN_LIST_CEILING",
    "ORACLE_INDEX_TYPES",
    "ORACLE_SPECIFIC_DATA_TYPE_SUGGESTIONS",
    "OracleBatchLimitsSuggestionMixin",
    "OracleColumnReorderSuggestionMixin",
    "OracleColumnTypeSuggestionMixin",
    "OracleCreateTableLayoutSuggestionMixin",
    "OracleDataAdapterSuggestionMixin",
    "OracleDataTypeSuggestionMixin",
    "OracleDataTypeSuggestionsMixin",
    "OracleDMLReturningSuggestionMixin",
    "OracleFunctionSuggestionMixin",
    "OracleIndexSuggestionMixin",
    "OracleSpecificColumnTypeSuggestionMixin",
    "OracleSpecificDataAdapterSuggestionMixin",
    "OracleSpecificDataTypeSuggestionMixin",
    "OracleGeneratedKeySuggestionMixin",
    "OracleCreateTableSuggestionMixin",
    "OracleDropTableSuggestionMixin",
    "OracleAlterAddColumnSuggestionMixin",
    "OracleAlterDropColumnSuggestionMixin",
    "OracleAlterModifyColumnSuggestionMixin",
    "OracleAlterRenameColumnSuggestionMixin",
    "OracleAlterReorderColumnSuggestionMixin",
    "OracleAlterAddConstraintSuggestionMixin",
    "OracleAlterAddPrimaryKeySuggestionMixin",
    "OracleAlterDropConstraintSuggestionMixin",
    "OracleAlterDropPrimaryKeySuggestionMixin",
    "OracleAlterRenameConstraintSuggestionMixin",
    "OracleAlterCommentSuggestionMixin",
    "OracleAlterAddIndexSuggestionMixin",
    "OracleAlterDropIndexSuggestionMixin",
    "OracleAlterRenameIndexSuggestionMixin",
    "OracleAlterPartitionSuggestionMixin",
    "OracleAlterRenameTableSuggestionMixin",
    "OracleAlterAlterSequenceSuggestionMixin",
    "OracleAlterCreateSequenceSuggestionMixin",
    "OracleAlterDropSequenceSuggestionMixin",
    "OracleAlterTableOptionsSuggestionMixin",
    "OraclePartitionAddSuggestionMixin",
    "OraclePartitionAnalyzeSuggestionMixin",
    "OraclePartitionAttachSuggestionMixin",
    "OraclePartitionBuildSuggestionMixin",
    "OraclePartitionCheckSuggestionMixin",
    "OraclePartitionCoalesceSuggestionMixin",
    "OraclePartitionDetachSuggestionMixin",
    "OraclePartitionDropSuggestionMixin",
    "OraclePartitionExchangeSuggestionMixin",
    "OraclePartitionMergeSuggestionMixin",
    "OraclePartitionMoveSuggestionMixin",
    "OraclePartitionOptimizeSuggestionMixin",
    "OraclePartitionRebuildSuggestionMixin",
    "OraclePartitionRemovePartitioningSuggestionMixin",
    "OraclePartitionRepairSuggestionMixin",
    "OraclePartitionRetentionSuggestionMixin",
    "OraclePartitionSchemeChangeSuggestionMixin",
    "OraclePartitionSplitSuggestionMixin",
    "OraclePartitionSuggestionBase",
    "OraclePartitionTableDropSuggestionMixin",
    "OraclePartitionTruncateSuggestionMixin",
    "OracleStringConcatenationSuggestionMixin",
    "OracleSubstituteTypeSuggestionMixin",
    "OracleTableConstraintChangeSuggestionMixin",
    "OracleTableIndexChangeSuggestionMixin",
    "OracleTableReshapeSuggestionMixin",
    "OracleUpsertSuggestionMixin",
]
