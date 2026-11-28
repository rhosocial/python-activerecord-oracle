# src/rhosocial/activerecord/backend/impl/oracle/expression/objects/__init__.py
"""Oracle catalogue-object expressions."""

from __future__ import annotations

import importlib

# name -> (relative module, attribute name); resolved on first access (PEP 562).
_EXPORTS: dict[str, tuple[str, str]] = {
    'OracleRemoteName': ('.objects', 'OracleRemoteName'),
    'OraclePackage': ('.objects', 'OraclePackage'),
    'OracleTable': ('.objects', 'OracleTable'),
}

__all__ = [
    'OracleRemoteName',
    'OraclePackage',
    'OracleTable',
]


def __getattr__(name: str):
    try:
        module_name, attr_name = _EXPORTS[name]
    except KeyError:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}") from None
    value = importlib.import_module(module_name, __name__).__dict__[attr_name]
    globals()[name] = value
    return value
