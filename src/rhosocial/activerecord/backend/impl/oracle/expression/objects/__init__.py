# rhosocial/activerecord/backend/impl/oracle/expression/objects/__init__.py
"""Oracle catalogue-object expressions."""

import importlib

# Public name -> defining module. Private names here stay reachable
# through this package but are not part of __all__.
_EXPORTS = {
    'Optional': 'rhosocial.activerecord.backend.impl.oracle.expression.objects.objects',
    'OraclePackage': 'rhosocial.activerecord.backend.impl.oracle.expression.objects.objects',
    'OracleRemoteName': 'rhosocial.activerecord.backend.impl.oracle.expression.objects.objects',
    'OracleTable': 'rhosocial.activerecord.backend.impl.oracle.expression.objects.objects',
    'RoutineObject': 'rhosocial.activerecord.backend.impl.oracle.expression.objects.objects',
    'TYPE_CHECKING': 'rhosocial.activerecord.backend.impl.oracle.expression.objects.objects',
    'Table': 'rhosocial.activerecord.backend.impl.oracle.expression.objects.objects',
    'annotations': 'rhosocial.activerecord.backend.impl.oracle.expression.objects.objects',
}

__all__ = [
    'OraclePackage',
    'OracleRemoteName',
    'OracleTable',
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
