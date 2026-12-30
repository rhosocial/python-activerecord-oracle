# src/rhosocial/activerecord/backend/impl/oracle/mixins/partition_maintenance.py
"""Oracle's parent-partition maintenance capabilities and formatters.

The capability probes and the statement formatters for operations on an
*existing* partitioned table live together in one provider: each formatter asks
its own ``supports_*`` switch before it emits SQL, so a version that cannot
spell an operation refuses it rather than producing a statement the server
rejects. Declaration-time capabilities (RANGE/LIST/HASH/INTERVAL/REFERENCE and
SUBPARTITION BY) stay in :mod:`oracle.mixins.partition`.

The generic :class:`PartitionMaintenanceMixin` supplies the default-negative
surface; Oracle overrides only the operations it actually has.
"""

from typing import TYPE_CHECKING, Tuple

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.dialect.mixins import PartitionMaintenanceMixin

if TYPE_CHECKING:  # pragma: no cover
    from ..expression.operators.partition_lifecycle import (
        OracleAddPartitionStatement,
        OracleCoalescePartitionExpression,
        OracleDropPartitionStatement,
        OracleExchangePartitionStatement,
        OracleMergePartitionsStatement,
        OracleMovePartitionStatement,
        OracleSplitPartitionStatement,
        OracleTruncatePartitionStatement,
    )

# Minimum Oracle version that supports basic table partitioning: 11g is the
# oldest version this backend actively supports and tests against.
_ORACLE_PARTITION_MIN_VERSION: Tuple[int, int, int] = (11, 0, 0)


class OraclePartitionMaintenanceMixin(PartitionMaintenanceMixin):
    """Oracle's partition-maintenance switches and statement formatters."""

    #: No group-level master gate: each member probe answers its own question.
    __capability_gate__ = False

    def _partition_table_sql(self, expr) -> str:
        """Format the table a partition-maintenance statement acts on.

        Every maintenance statement names a table, so the table -- owner and
        all -- is held as a
        :class:`~rhosocial.activerecord.backend.expression.objects.Table` and
        formatted by its own protocol. Partition *names* stay bare identifiers:
        a partition lives inside the table and has no namespace of its own.

        Raises:
            TypeError: ``expr.table`` is not a ``Table``. An index or a view
                formats its own name, so ``ALTER TABLE`` would act on that name
                while the statement claims a table.
        """
        from rhosocial.activerecord.backend.expression.objects import Table

        if not isinstance(expr.table, Table):
            raise TypeError(
                f"{type(expr).__name__}.table must be a Table, got {type(expr.table).__name__}"
            )
        return expr.table.to_sql()[0]

    def supports_add_partition(self) -> bool:
        """ADD PARTITION maintenance statement is supported for 11g+."""
        return self.version_at_least(_ORACLE_PARTITION_MIN_VERSION)

    def supports_drop_partition(self) -> bool:
        """DROP PARTITION maintenance statement is supported for 11g+."""
        return self.version_at_least(_ORACLE_PARTITION_MIN_VERSION)

    def supports_truncate_partition(self) -> bool:
        """TRUNCATE PARTITION maintenance statement is supported for 11g+."""
        return self.version_at_least(_ORACLE_PARTITION_MIN_VERSION)

    def supports_reorganize_partition(self) -> bool:
        """Whether ``ALTER TABLE ... REORGANIZE PARTITION`` is supported.

        Oracle has no such statement. Splitting is ``SPLIT PARTITION`` and
        merging is ``MERGE PARTITIONS``, each answered by its own switch;
        reporting True here would let a caller plan a MySQL-only statement
        that Oracle rejects.
        """
        return False

    def supports_attach_partition(self) -> bool:
        """ATTACH PARTITION is not applicable to Oracle (use EXCHANGE)."""
        return False

    def supports_detach_partition(self) -> bool:
        """DETACH PARTITION is not applicable to Oracle (use EXCHANGE)."""
        return False

    def supports_split_partition(self) -> bool:
        """SPLIT PARTITION maintenance statement is supported for 11g+."""
        return self.version_at_least(_ORACLE_PARTITION_MIN_VERSION)

    def supports_merge_partition(self) -> bool:
        """MERGE PARTITIONS maintenance statement is supported for 11g+."""
        return self.version_at_least(_ORACLE_PARTITION_MIN_VERSION)

    def supports_exchange_partition(self) -> bool:
        """EXCHANGE PARTITION maintenance statement is supported for 11g+."""
        return self.version_at_least(_ORACLE_PARTITION_MIN_VERSION)

    def supports_exchange_partition_with_validation(self) -> bool:
        """Whether ``EXCHANGE PARTITION ... WITH VALIDATION`` parses.

        ``WITH VALIDATION`` is Oracle's default form: it checks that every row
        matches the target partition's boundary before exchanging. It has
        existed since EXCHANGE PARTITION was introduced (11g floor).
        """
        return self.version_at_least(_ORACLE_PARTITION_MIN_VERSION)

    def supports_exchange_partition_without_validation(self) -> bool:
        """Whether ``EXCHANGE PARTITION ... WITHOUT VALIDATION`` parses.

        The non-validating form skips the row-by-row boundary check; it shares
        the 11g floor of the validating form.
        """
        return self.version_at_least(_ORACLE_PARTITION_MIN_VERSION)

    def supports_move_partition(self) -> bool:
        """MOVE PARTITION maintenance statement is supported for 11g+."""
        return self.version_at_least(_ORACLE_PARTITION_MIN_VERSION)

    def supports_coalesce_partition(self) -> bool:
        """COALESCE PARTITION applies to hash-partitioned tables only.

        Oracle's clause is count-less: it selects the last hash partition,
        redistributes its rows by the hash function and drops it, one
        partition per statement. RANGE and LIST tables have no such
        operation, so this probe answers for the mechanism Oracle does have
        rather than for every strategy. It follows the base partition floor
        (11g).
        """
        return self.version_at_least(_ORACLE_PARTITION_MIN_VERSION)

    def format_add_partition_statement(
        self, expr: "OracleAddPartitionStatement"
    ) -> Tuple[str, tuple]:
        """Format ``ALTER TABLE t ADD PARTITION (...)``."""
        if not self.supports_add_partition():
            raise UnsupportedFeatureError(
                self.name,
                "ADD PARTITION",
                f"Oracle {self.version} does not support ADD PARTITION.",
            )
        table_sql = self._partition_table_sql(expr)
        part_def = expr.partition
        if part_def.less_than is not None:
            strategy = "RANGE"
        elif part_def.in_values is not None:
            strategy = "LIST"
        else:
            strategy = "HASH"
        part_sql, _ = self.format_partition_definition_expression(part_def, strategy=strategy)
        return f"ALTER TABLE {table_sql} ADD {part_sql}", ()

    def format_drop_partition_statement(
        self, expr: "OracleDropPartitionStatement"
    ) -> Tuple[str, tuple]:
        """Format ``ALTER TABLE t DROP PARTITION p [UPDATE INDEXES]``."""
        if not self.supports_drop_partition():
            raise UnsupportedFeatureError(
                self.name,
                "DROP PARTITION",
                f"Oracle {self.version} does not support DROP PARTITION.",
            )
        table_sql = self._partition_table_sql(expr)
        part_sql = self.format_identifier(expr.partition_name)
        sql = f"ALTER TABLE {table_sql} DROP PARTITION {part_sql}"
        if expr.update_indexes:
            sql = f"{sql} UPDATE INDEXES"
        return sql, ()

    def format_split_partition_statement(
        self, expr: "OracleSplitPartitionStatement"
    ) -> Tuple[str, tuple]:
        """Format ``ALTER TABLE t SPLIT PARTITION p AT (...) INTO (p1, p2)``."""
        if not self.supports_split_partition():
            raise UnsupportedFeatureError(
                self.name,
                "SPLIT PARTITION",
                f"Oracle {self.version} does not support SPLIT PARTITION.",
            )
        table_sql = self._partition_table_sql(expr)
        part_sql = self.format_identifier(expr.partition_name)
        at_parts = [self.format_partition_boundary_value(v)[0] for v in expr.at_values]
        at_sql = ", ".join(at_parts)
        new_parts = [f"PARTITION {self.format_identifier(np.name)}" for np in expr.new_partitions]
        new_sql = ", ".join(new_parts)
        return (
            f"ALTER TABLE {table_sql} SPLIT PARTITION {part_sql} "
            f"AT ({at_sql}) INTO ({new_sql})",
            (),
        )

    def format_merge_partitions_statement(
        self, expr: "OracleMergePartitionsStatement"
    ) -> Tuple[str, tuple]:
        """Format ``ALTER TABLE t MERGE PARTITIONS p1, p2 INTO p3``."""
        if not self.supports_merge_partition():
            raise UnsupportedFeatureError(
                self.name,
                "MERGE PARTITIONS",
                f"Oracle {self.version} does not support MERGE PARTITIONS.",
            )
        table_sql = self._partition_table_sql(expr)
        names_sql = ", ".join(self.format_identifier(n) for n in expr.partition_names)
        into_name = self.format_identifier(expr.into_partition.name)
        return (
            f"ALTER TABLE {table_sql} MERGE PARTITIONS {names_sql} INTO PARTITION {into_name}",
            (),
        )

    def format_exchange_partition_statement(
        self, expr: "OracleExchangePartitionStatement"
    ) -> Tuple[str, tuple]:
        """Format ``ALTER TABLE t EXCHANGE PARTITION p WITH TABLE other``."""
        if not self.supports_exchange_partition():
            raise UnsupportedFeatureError(
                self.name,
                "EXCHANGE PARTITION",
                f"Oracle {self.version} does not support EXCHANGE PARTITION.",
            )
        table_sql = self._partition_table_sql(expr)
        part_sql = self.format_identifier(expr.partition_name)
        from rhosocial.activerecord.backend.expression.objects import Table

        if not isinstance(expr.with_table, Table):
            raise TypeError(
                f"{type(expr).__name__}.with_table must be a Table, "
                f"got {type(expr.with_table).__name__}"
            )
        with_sql = expr.with_table.to_sql()[0]
        sql = f"ALTER TABLE {table_sql} EXCHANGE PARTITION {part_sql} WITH TABLE {with_sql}"
        if expr.including_indexes:
            sql = f"{sql} INCLUDING INDEXES"
        if expr.with_validation:
            sql = f"{sql} WITH VALIDATION"
        else:
            sql = f"{sql} WITHOUT VALIDATION"
        return sql, ()

    def format_coalesce_partition_statement(
        self, expr: "OracleCoalescePartitionExpression"
    ) -> Tuple[str, tuple]:
        """Format ``ALTER TABLE t COALESCE PARTITION``.

        The clause is count-less in Oracle's grammar: it takes no target
        count, coalescing exactly one hash partition per execution. COALESCE
        only applies to hash partitions, so the request is refused by name
        when :meth:`supports_coalesce_partition` answers ``False``.
        """
        if not self.supports_coalesce_partition():
            raise UnsupportedFeatureError(
                self.name,
                "COALESCE PARTITION",
                f"Oracle {self.version} does not support COALESCE PARTITION.",
            )
        table_sql = self._partition_table_sql(expr)
        return f"ALTER TABLE {table_sql} COALESCE PARTITION", ()

    def format_move_partition_statement(
        self, expr: "OracleMovePartitionStatement"
    ) -> Tuple[str, tuple]:
        """Format ``ALTER TABLE t MOVE PARTITION p [TABLESPACE ts]``."""
        if not self.supports_move_partition():
            raise UnsupportedFeatureError(
                self.name,
                "MOVE PARTITION",
                f"Oracle {self.version} does not support MOVE PARTITION.",
            )
        table_sql = self._partition_table_sql(expr)
        part_sql = self.format_identifier(expr.partition_name)
        sql = f"ALTER TABLE {table_sql} MOVE PARTITION {part_sql}"
        if expr.tablespace_name is not None:
            ts_sql = self.format_identifier(expr.tablespace_name)
            sql = f"{sql} TABLESPACE {ts_sql}"
        return sql, ()

    def format_truncate_partition_statement(
        self, expr: "OracleTruncatePartitionStatement"
    ) -> Tuple[str, tuple]:
        """Format ``ALTER TABLE t TRUNCATE PARTITION p [UPDATE INDEXES]``."""
        if not self.supports_truncate_partition():
            raise UnsupportedFeatureError(
                self.name,
                "TRUNCATE PARTITION",
                f"Oracle {self.version} does not support TRUNCATE PARTITION.",
            )
        table_sql = self._partition_table_sql(expr)
        part_sql = self.format_identifier(expr.partition_name)
        sql = f"ALTER TABLE {table_sql} TRUNCATE PARTITION {part_sql}"
        if expr.update_indexes:
            sql = f"{sql} UPDATE INDEXES"
        return sql, ()


__all__ = ["OraclePartitionMaintenanceMixin"]
