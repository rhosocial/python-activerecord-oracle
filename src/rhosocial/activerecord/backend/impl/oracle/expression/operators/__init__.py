# rhosocial/activerecord/backend/impl/oracle/expression/operators/__init__.py
"""Oracle operator/action expressions (ALTER TABLE actions, PIVOT, partition maintenance)."""

import importlib

# Public name -> defining module. Private names here stay reachable
# through this package but are not part of __all__.
_EXPORTS = {
    'AlterTableAction': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.alter_table',
    'BaseExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.partition_lifecycle',
    'List': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.alter_table',
    'Optional': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.constraint_state',
    'OracleAddPartitionStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.partition_lifecycle',
    'OracleCoalescePartitionExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.partition_lifecycle',
    'OracleDisableConstraintAction': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.constraint_state',
    'OracleDropPartitionStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.partition_lifecycle',
    'OracleDropUnusedColumnsAction': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.alter_table',
    'OracleEnableConstraintAction': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.constraint_state',
    'OracleExchangePartitionStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.partition_lifecycle',
    'OracleMergePartitionsStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.partition_lifecycle',
    'OracleModifyConstraintAction': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.constraint_state',
    'OracleMovePartitionStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.partition_lifecycle',
    'OracleMoveTableAction': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.alter_table',
    'OracleModifyColumnVisibilityAction': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.alter_table',
    'OracleModifyColumnDefaultOnNullAction': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.alter_table',
    'OracleModifyDefaultAttributesAction': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.alter_table',
    'OraclePivot': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.pivot',
    'OraclePivotXMLExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.pivot',
    'OracleReadOnlyAction': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.alter_table',
    'OracleRowMovementAction': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.alter_table',
    'OracleSetUnusedColumnsAction': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.alter_table',
    'OracleShrinkSpaceAction': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.alter_table',
    'OracleSplitPartitionStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.partition_lifecycle',
    'OracleTruncatePartitionStatement': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.partition_lifecycle',
    'OracleUnpivot': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.pivot',
    'OracleUnpivotColumnsExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.pivot',
    'PartitionDefinitionExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.partition_lifecycle',
    'Sequence': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.partition_lifecycle',
    'TYPE_CHECKING': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.alter_table',
    'Table': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.partition_lifecycle',
    'Union': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.pivot',
    'OraclePartitionMaintenanceExpression': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.partition_lifecycle',
    'annotations': 'rhosocial.activerecord.backend.impl.oracle.expression.operators.alter_table',
}

__all__ = [
    'OracleAddPartitionStatement',
    'OracleCoalescePartitionExpression',
    'OracleDisableConstraintAction',
    'OracleDropPartitionStatement',
    'OracleDropUnusedColumnsAction',
    'OracleEnableConstraintAction',
    'OracleExchangePartitionStatement',
    'OracleMergePartitionsStatement',
    'OracleModifyConstraintAction',
    'OracleMovePartitionStatement',
    'OracleMoveTableAction',
    'OracleModifyColumnDefaultOnNullAction',
    'OracleModifyColumnVisibilityAction',
    'OracleModifyDefaultAttributesAction',
    'OraclePivot',
    'OraclePivotXMLExpression',
    'OracleReadOnlyAction',
    'OracleRowMovementAction',
    'OracleSetUnusedColumnsAction',
    'OracleShrinkSpaceAction',
    'OracleSplitPartitionStatement',
    'OracleTruncatePartitionStatement',
    'OracleUnpivot',
    'OracleUnpivotColumnsExpression',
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
