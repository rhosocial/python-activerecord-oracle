# src/rhosocial/activerecord/backend/impl/oracle/explain/__init__.py
"""Oracle EXPLAIN PLAN result types.

This package models the rows ``EXPLAIN PLAN ... FOR <statement>`` writes to
``PLAN_TABLE``: the typed row, the plan they form, and the index-usage verdict
derived from it.
"""

from .types import (
    OracleExplainResult,
    OracleExplainRow,
    OraclePlanAccessKind,
    OraclePlanAccessSummary,
    OraclePlanOperationCatalogue,
)

__all__ = [
    "OracleExplainResult",
    "OracleExplainRow",
    "OraclePlanAccessKind",
    "OraclePlanAccessSummary",
    "OraclePlanOperationCatalogue",
]
