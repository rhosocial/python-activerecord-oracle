# src/rhosocial/activerecord/backend/impl/oracle/expression/types/__init__.py
"""Oracle DDL DataType expressions."""

from __future__ import annotations

import importlib

# name -> (relative module, attribute name); resolved on first access (PEP 562).
_EXPORTS: dict[str, tuple[str, str]] = {
    'OracleNVarChar2Type': ('.types', 'OracleNVarChar2Type'),
    'OracleNClobType': ('.types', 'OracleNClobType'),
    'OracleLongType': ('.types', 'OracleLongType'),
    'OracleRawType': ('.types', 'OracleRawType'),
    'OracleLongRawType': ('.types', 'OracleLongRawType'),
    'OracleBinaryFloatType': ('.types', 'OracleBinaryFloatType'),
    'OracleBinaryDoubleType': ('.types', 'OracleBinaryDoubleType'),
    'OracleTimestampLtzType': ('.types', 'OracleTimestampLtzType'),
}

__all__ = [
    'OracleNVarChar2Type',
    'OracleNClobType',
    'OracleLongType',
    'OracleRawType',
    'OracleLongRawType',
    'OracleBinaryFloatType',
    'OracleBinaryDoubleType',
    'OracleTimestampLtzType',
]


def __getattr__(name: str):
    try:
        module_name, attr_name = _EXPORTS[name]
    except KeyError:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}") from None
    value = importlib.import_module(module_name, __name__).__dict__[attr_name]
    globals()[name] = value
    return value
