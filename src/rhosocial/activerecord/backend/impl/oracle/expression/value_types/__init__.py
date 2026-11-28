# src/rhosocial/activerecord/backend/impl/oracle/expression/value_types/__init__.py
"""Oracle value-type expressions (vector and partition boundary values)."""

from __future__ import annotations

import importlib

# name -> (relative module, attribute name); resolved on first access (PEP 562).
_EXPORTS: dict[str, tuple[str, str]] = {
    'OracleVectorLiteralExpression': ('..functions.vector', 'OracleVectorLiteralExpression'),
    'OracleVectorOperandExpression': ('..functions.vector', 'OracleVectorOperandExpression'),
    'OraclePartitionMaxValue': ('..query_parts.partition', 'OraclePartitionMaxValue'),
    'OraclePartitionValue': ('..query_parts.partition', 'OraclePartitionValue'),
    'OracleSubpartitionStrategy': ('..query_parts.partition', 'OracleSubpartitionStrategy'),
}

__all__ = [
    'OracleVectorLiteralExpression',
    'OracleVectorOperandExpression',
    'OraclePartitionMaxValue',
    'OraclePartitionValue',
    'OracleSubpartitionStrategy',
]


def __getattr__(name: str):
    try:
        module_name, attr_name = _EXPORTS[name]
    except KeyError:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}") from None
    value = importlib.import_module(module_name, __name__).__dict__[attr_name]
    globals()[name] = value
    return value
