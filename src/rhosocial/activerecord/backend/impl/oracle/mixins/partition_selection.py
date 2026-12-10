# src/rhosocial/activerecord/backend/impl/oracle/mixins/partition_selection.py
"""Oracle's answers for explicit partition selection.

Oracle accepts ``PARTITION (...)`` / ``SUBPARTITION (...)`` after the table
reference on SELECT, INSERT, UPDATE, DELETE and MERGE, and the key form
``PARTITION FOR (...)`` / ``SUBPARTITION FOR (...)`` names the partition that
would hold the given key values. The FOR form is resolved before execution, so
its values must render as literal constants; on a composite table it takes
every partitioning key column in declaration order.
"""

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.dialect.mixins.partition_selection import (
    PartitionSelectionMixin,
)


class OraclePartitionSelectionMixin(PartitionSelectionMixin):

    #: No group-level master gate: every member answers its own question.
    __capability_gate__ = False
    """Oracle spells partition selection on every DML/DQL verb, by name or key."""

    def supports_partition_selection_select(self) -> bool:
        """Oracle accepts ``SELECT ... FROM t PARTITION (...).``"""
        return True

    def supports_partition_selection_insert(self) -> bool:
        """Oracle accepts ``INSERT INTO t PARTITION (...) ...``."""
        return True

    def supports_partition_selection_update(self) -> bool:
        """Oracle accepts ``UPDATE t PARTITION (...) SET ...``."""
        return True

    def supports_partition_selection_delete(self) -> bool:
        """Oracle accepts ``DELETE FROM t PARTITION (...) WHERE ...``."""
        return True

    def supports_partition_selection_merge(self) -> bool:
        """Oracle accepts ``MERGE INTO t PARTITION (...) ...``."""
        return True

    def supports_partition_for_selection(self) -> bool:
        """Oracle accepts ``PARTITION FOR (keys)``."""
        return True

    def supports_subpartition_selection(self) -> bool:
        """Oracle accepts ``SUBPARTITION (...)`` and ``SUBPARTITION FOR (...)``."""
        return True

    def validate_partition_selection_key_values(self, expr) -> bool:
        """One check: FOR key values render without bind parameters.

        Oracle resolves a partition-extended name at parse time: a value that
        only exists at execution time (a bind parameter, even inside a cast)
        raises ORA-14763 for SELECT and ORA-14108 for INSERT.
        """
        if any(key.to_sql()[1] for key in expr.for_key):
            raise UnsupportedFeatureError(
                self.name,
                "PARTITION FOR with bind parameters",
                "Oracle resolves the FOR values clause before execution; use a "
                "literal key expression. On a composite table, pass every "
                "partitioning key column in declaration order.",
            )
        return True
