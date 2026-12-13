# src/rhosocial/activerecord/backend/impl/oracle/expression_registry.py
"""Oracle's expression table: core's kinds merged with Oracle's own.

``ORACLE_EXPRESSIONS`` is the mapping this backend's expression package
declares. The published table is the merge of core's mapping and that one --
never a sibling backend's, and no dialect takes part.

Both mappings are data (``kind -> fully qualified class name``); resolution
imports a class only when an artifact names its kind.
"""

from rhosocial.activerecord.backend.expression_registry import (
    CORE_EXPRESSIONS,
    ExpressionRegistry,
    collect_expressions,
    merge_expressions,
)

#: The kinds Oracle's own expression package declares.
ORACLE_EXPRESSIONS = collect_expressions(
    "rhosocial.activerecord.backend.impl.oracle.expression"
)

#: Oracle's table: core's kinds plus Oracle's own, frozen.
ORACLE_EXPRESSION_REGISTRY = ExpressionRegistry(
    merge_expressions(CORE_EXPRESSIONS, ORACLE_EXPRESSIONS)
).freeze()

__all__ = ["ORACLE_EXPRESSIONS", "ORACLE_EXPRESSION_REGISTRY"]
