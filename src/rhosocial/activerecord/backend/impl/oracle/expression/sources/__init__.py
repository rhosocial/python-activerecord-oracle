# rhosocial/activerecord/backend/impl/oracle/expression/sources/__init__.py
"""Oracle FROM-clause row-source expressions."""

import importlib

# Public name -> defining module. Private names here stay reachable
# through this package but are not part of __all__.
_EXPORTS = {
    'Any': 'rhosocial.activerecord.backend.impl.oracle.expression.sources.sources',
    'Dict': 'rhosocial.activerecord.backend.impl.oracle.expression.sources.sources',
    'NamedRelationRef': 'rhosocial.activerecord.backend.impl.oracle.expression.sources.sources',
    'Optional': 'rhosocial.activerecord.backend.impl.oracle.expression.sources.sources',
    'OracleNamedRelationRef': 'rhosocial.activerecord.backend.impl.oracle.expression.sources.sources',
    'annotations': 'rhosocial.activerecord.backend.impl.oracle.expression.sources.sources',
}

__all__ = [
    'OracleNamedRelationRef',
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
