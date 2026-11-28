# src/rhosocial/activerecord/backend/impl/oracle/expression/operators/__init__.py
"""Oracle operator/action expressions (ALTER TABLE actions, PIVOT, partition maintenance)."""

from __future__ import annotations

import importlib

# name -> (relative module, attribute name); resolved on first access (PEP 562).
_EXPORTS: dict[str, tuple[str, str]] = {
    'OracleSetUnusedColumnsAction': ('.alter_table', 'OracleSetUnusedColumnsAction'),
    'OracleDropUnusedColumnsAction': ('.alter_table', 'OracleDropUnusedColumnsAction'),
    'OracleMoveTableAction': ('.alter_table', 'OracleMoveTableAction'),
    'OracleShrinkSpaceAction': ('.alter_table', 'OracleShrinkSpaceAction'),
    'OracleReadOnlyAction': ('.alter_table', 'OracleReadOnlyAction'),
    'OracleRowMovementAction': ('.alter_table', 'OracleRowMovementAction'),
    'OracleEnableConstraintAction': ('.constraint_state', 'OracleEnableConstraintAction'),
    'OracleDisableConstraintAction': ('.constraint_state', 'OracleDisableConstraintAction'),
    'OracleModifyConstraintAction': ('.constraint_state', 'OracleModifyConstraintAction'),
    'OraclePivot': ('.pivot', 'OraclePivot'),
    'OraclePivotXMLExpression': ('.pivot', 'OraclePivotXMLExpression'),
    'OracleUnpivot': ('.pivot', 'OracleUnpivot'),
    'OracleUnpivotColumnsExpression': ('.pivot', 'OracleUnpivotColumnsExpression'),
    'OracleAddPartitionStatement': ('.partition_lifecycle', 'OracleAddPartitionStatement'),
    'OracleDropPartitionStatement': ('.partition_lifecycle', 'OracleDropPartitionStatement'),
    'OracleSplitPartitionStatement': ('.partition_lifecycle', 'OracleSplitPartitionStatement'),
    'OracleMergePartitionsStatement': ('.partition_lifecycle', 'OracleMergePartitionsStatement'),
    'OracleExchangePartitionStatement': ('.partition_lifecycle', 'OracleExchangePartitionStatement'),
    'OracleCoalescePartitionExpression': ('.partition_lifecycle', 'OracleCoalescePartitionExpression'),
    'OracleMovePartitionStatement': ('.partition_lifecycle', 'OracleMovePartitionStatement'),
    'OracleTruncatePartitionStatement': ('.partition_lifecycle', 'OracleTruncatePartitionStatement'),
}

__all__ = [
    'OracleSetUnusedColumnsAction',
    'OracleDropUnusedColumnsAction',
    'OracleMoveTableAction',
    'OracleShrinkSpaceAction',
    'OracleReadOnlyAction',
    'OracleRowMovementAction',
    'OracleEnableConstraintAction',
    'OracleDisableConstraintAction',
    'OracleModifyConstraintAction',
    'OraclePivot',
    'OraclePivotXMLExpression',
    'OracleUnpivot',
    'OracleUnpivotColumnsExpression',
    'OracleAddPartitionStatement',
    'OracleDropPartitionStatement',
    'OracleSplitPartitionStatement',
    'OracleMergePartitionsStatement',
    'OracleExchangePartitionStatement',
    'OracleCoalescePartitionExpression',
    'OracleMovePartitionStatement',
    'OracleTruncatePartitionStatement',
]


def __getattr__(name: str):
    try:
        module_name, attr_name = _EXPORTS[name]
    except KeyError:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}") from None
    value = importlib.import_module(module_name, __name__).__dict__[attr_name]
    globals()[name] = value
    return value
