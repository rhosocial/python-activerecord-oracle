# src/rhosocial/activerecord/backend/impl/oracle/expression/column_types/__init__.py
"""Oracle column definition and column-type expressions."""

from __future__ import annotations

import importlib

# name -> (relative module, attribute name); resolved on first access (PEP 562).
_EXPORTS: dict[str, tuple[str, str]] = {
    'OracleColumnDefinition': ('.column', 'OracleColumnDefinition'),
    'OracleColumnOptions': ('.column', 'OracleColumnOptions'),
    'OracleSdoGeometryColumn': ('.column_types', 'OracleSdoGeometryColumn'),
    'OracleVectorColumn': ('.column_types', 'OracleVectorColumn'),
    'OracleIntervalColumn': ('.column_types', 'OracleIntervalColumn'),
    'OracleRowIdColumn': ('.column_types', 'OracleRowIdColumn'),
    'OracleXmlColumn': ('.column_types', 'OracleXmlColumn'),
}

__all__ = [
    'OracleColumnDefinition',
    'OracleColumnOptions',
    'OracleSdoGeometryColumn',
    'OracleVectorColumn',
    'OracleIntervalColumn',
    'OracleRowIdColumn',
    'OracleXmlColumn',
]


def __getattr__(name: str):
    try:
        module_name, attr_name = _EXPORTS[name]
    except KeyError:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}") from None
    value = importlib.import_module(module_name, __name__).__dict__[attr_name]
    globals()[name] = value
    return value
