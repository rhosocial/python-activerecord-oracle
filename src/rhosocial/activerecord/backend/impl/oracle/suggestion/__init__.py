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
from .column_type_suggestion import (
    OracleColumnTypeSuggestionMixin,
    OracleNativeColumnTypeSuggestionMixin,
)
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
from .general_suggestions import OracleStringConcatenationSuggestionMixin
from .generated_key_suggestion import OracleGeneratedKeySuggestionMixin
from .partition_add_suggestion import OraclePartitionAddSuggestionMixin
from .partition_build_suggestion import OraclePartitionBuildSuggestionMixin
from .partition_drop_suggestion import OraclePartitionDropSuggestionMixin
from .partition_merge_suggestion import OraclePartitionMergeSuggestionMixin
from .partition_retention_suggestion import OraclePartitionRetentionSuggestionMixin
from .partition_scheme_change_suggestion import OraclePartitionSchemeChangeSuggestionMixin
from .partition_split_suggestion import OraclePartitionSplitSuggestionMixin
from .partition_table_alter_suggestion import OraclePartitionTableAlterSuggestionMixin
from .partition_table_drop_suggestion import OraclePartitionTableDropSuggestionMixin
from .specific_column_type_suggestion import OracleSpecificColumnTypeSuggestionMixin
from .specific_data_adapter_suggestion import OracleSpecificDataAdapterSuggestionMixin
from .specific_data_type_suggestion import OracleSpecificDataTypeSuggestionMixin
from .substitute_type_suggestion import OracleSubstituteTypeSuggestionMixin
from .table_constraint_change_suggestion import OracleTableConstraintChangeSuggestionMixin
from .table_index_change_suggestion import OracleTableIndexChangeSuggestionMixin

__all__ = [
    "ORACLE_DATA_TYPE_SUGGESTIONS",
    "ORACLE_IN_LIST_CEILING",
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
    "OracleNativeColumnTypeSuggestionMixin",
    "OracleSpecificColumnTypeSuggestionMixin",
    "OracleSpecificDataAdapterSuggestionMixin",
    "OracleSpecificDataTypeSuggestionMixin",
    "OracleGeneratedKeySuggestionMixin",
    "OraclePartitionAddSuggestionMixin",
    "OraclePartitionBuildSuggestionMixin",
    "OraclePartitionDropSuggestionMixin",
    "OraclePartitionMergeSuggestionMixin",
    "OraclePartitionRetentionSuggestionMixin",
    "OraclePartitionSchemeChangeSuggestionMixin",
    "OraclePartitionSplitSuggestionMixin",
    "OraclePartitionSuggestionBase",
    "OraclePartitionTableAlterSuggestionMixin",
    "OraclePartitionTableDropSuggestionMixin",
    "OracleStringConcatenationSuggestionMixin",
    "OracleSubstituteTypeSuggestionMixin",
    "OracleTableConstraintChangeSuggestionMixin",
    "OracleTableIndexChangeSuggestionMixin",
]
