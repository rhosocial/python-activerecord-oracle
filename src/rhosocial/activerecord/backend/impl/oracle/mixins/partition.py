# src/rhosocial/activerecord/backend/impl/oracle/mixins/partition.py
"""Oracle table partitioning mixin.

This module implements the generic ``PartitionSupport`` protocol for
Oracle, plus the Oracle-specific partition strategies declared in
:class:`~rhosocial.activerecord.backend.impl.oracle.protocols.partition.OraclePartitionSupport`.

Phase 5 scope:

* Backend-specific
  :class:`~rhosocial.activerecord.backend.impl.oracle.expression.query_parts.partition.OraclePartitionByRange`
  / ``...ByList`` / ``...ByHash`` expressions with structured
  :class:`PartitionDefinitionExpression` definitions.
* Oracle-specific INTERVAL / REFERENCE partitioning.
* Composite partitioning via :class:`OracleSubpartitionClause`.
* Partition maintenance statement formatters for the Oracle-specific
  maintenance expressions.

Dispatch rule (expression-dialect-architecture §7.1): the public
``format_partition_clause`` formatter inspects the expression type via
``isinstance`` and dispatches to the backend-specific public formatters
(``format_partition_by_range`` etc.). The generic ``PartitionClause``
expression is **not** supported: Oracle partitioning requires one of the
Oracle-specific subclasses. Passing a generic ``PartitionClause`` raises
``TypeError`` instead of reading ``dialect_options``.

Note on parameter binding: Oracle does not accept bind variables in DDL
statements (CREATE TABLE ... PARTITION BY ...). Partition boundary
values are therefore rendered as safely-escaped inline literals by
``format_partition_value`` (mirroring the MySQL approach) rather than
returned as parameters. The values are still supplied through
``OraclePartitionValue`` / ``Parameter`` expressions so they flow through
the Expression/Dialect layer and are escaped by the dialect.
"""

from datetime import date, datetime
from decimal import Decimal
from math import isfinite
from typing import Any, List, Optional, Sequence, Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression.bases import BaseExpression
from rhosocial.activerecord.backend.expression.value_types import Parameter
from rhosocial.activerecord.backend.expression.statements import (
    PartitionDefinitionExpression,
    PartitionOptionsExpression,
    SubpartitionDefinitionExpression,
)

from ..expression.query_parts.partition import (
    OracleIntervalPartitionClause,
    OraclePartitionByHash,
    OraclePartitionByList,
    OraclePartitionByRange,
    OraclePartitionMaxValue,
    OraclePartitionValue,
    OracleReferencePartitionClause,
    OracleSubpartitionClause,
    subpartitions_count_of,
)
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

if TYPE_CHECKING:  # pragma: no cover
    from rhosocial.activerecord.backend.expression.statements import PartitionClause


# Minimum Oracle version that supports basic table partitioning.
# Oracle introduced range partitioning in 8.0, list in 9i, hash in 8i.
# 11g is used as the conservative baseline because it is the oldest version
# this backend actively supports and tests against.
_ORACLE_PARTITION_MIN_VERSION: Tuple[int, int, int] = (11, 0, 0)

# INTERVAL partitioning was introduced in Oracle 11g.
_ORACLE_INTERVAL_MIN_VERSION: Tuple[int, int, int] = (11, 1, 0)

# REFERENCE partitioning was introduced in Oracle 11g.
_ORACLE_REFERENCE_MIN_VERSION: Tuple[int, int, int] = (11, 1, 0)


class OraclePartitionMixin:
    """Oracle table partitioning implementation.

    Implements the generic ``PartitionSupport`` protocol for RANGE / LIST /
    HASH strategies and the Oracle-specific ``OraclePartitionSupport``
    protocol for INTERVAL / REFERENCE / composite partitioning and
    maintenance statements.
    """

    #: No group-level master gate: each member probe answers its own question.
    __capability_gate__ = False

    def _partition_table_sql(self, expr) -> str:
        """Render the table a partition-maintenance statement acts on.

        Every maintenance statement names a table, so the table -- owner and
        all -- is held as a
        :class:`~rhosocial.activerecord.backend.expression.objects.Table` and
        rendered by its own protocol. Partition *names* stay bare identifiers:
        a partition lives inside the table and has no namespace of its own.

        Raises:
            TypeError: ``expr.table`` is not a ``Table``. An index or a view
                renders its own name, so ``ALTER TABLE`` would act on that name
                while the statement claims a table.
        """
        from rhosocial.activerecord.backend.expression.objects import Table

        if not isinstance(expr.table, Table):
            raise TypeError(
                f"{type(expr).__name__}.table must be a Table, " f"got {type(expr.table).__name__}"
            )
        return expr.table.to_sql()[0]

    # ------------------------------------------------------------------
    # Capability methods (PartitionSupport)
    # ------------------------------------------------------------------
    def supports_table_partitioning(self) -> bool:
        """Oracle supports table partitioning since 8.0; backend tests 11g+."""
        return self.version_at_least(_ORACLE_PARTITION_MIN_VERSION)

    def supports_partitioned_table_creation(self) -> bool:
        """CREATE TABLE ... PARTITION BY is supported for 11g+."""
        return self.version_at_least(_ORACLE_PARTITION_MIN_VERSION)

    def supports_partition_metadata_introspection(self) -> bool:
        """Partition metadata is queryable through ALL_TAB_PARTITIONS."""
        return self.version_at_least(_ORACLE_PARTITION_MIN_VERSION)

    def supports_range_table_partitioning(self) -> bool:
        """RANGE partitioning is supported for 11g+."""
        return self.version_at_least(_ORACLE_PARTITION_MIN_VERSION)

    def supports_list_table_partitioning(self) -> bool:
        """LIST partitioning is supported for 11g+."""
        return self.version_at_least(_ORACLE_PARTITION_MIN_VERSION)

    def supports_hash_table_partitioning(self) -> bool:
        """HASH partitioning is supported for 11g+."""
        return self.version_at_least(_ORACLE_PARTITION_MIN_VERSION)

    def supports_subpartitioning(self) -> bool:
        """Oracle composite partitioning (subpartitioning) is supported for 11g+."""
        return self.version_at_least(_ORACLE_PARTITION_MIN_VERSION)

    def supports_interval_partitioning(self) -> bool:
        """INTERVAL partitioning is supported for Oracle 11g+."""
        return self.version_at_least(_ORACLE_INTERVAL_MIN_VERSION)

    def supports_reference_partitioning(self) -> bool:
        """REFERENCE partitioning is supported for Oracle 11g+."""
        return self.version_at_least(_ORACLE_REFERENCE_MIN_VERSION)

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

        Oracle has no such statement. Splitting is ``SPLIT PARTITION`` and merging
        is ``MERGE PARTITIONS``, each answered by its own switch; reporting True
        here would let a caller plan a MySQL-only statement that Oracle rejects.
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

    # ------------------------------------------------------------------
    # Top-level dispatch formatter
    # ------------------------------------------------------------------
    def format_partition_clause(self, expr: "PartitionClause") -> Tuple[str, tuple]:
        """Format Oracle ``PARTITION BY`` clause from a partition expression.

        Dispatches by ``isinstance`` to the backend-specific public
        formatters (``format_partition_by_range`` etc.). Only the
        Oracle-specific subclasses are accepted; a generic core
        ``PartitionClause`` is rejected because its untyped
        ``dialect_options`` bag is no longer read.

        Args:
            expr: an Oracle-specific partition clause
                (``OraclePartitionByRange`` / ``...ByList`` / ``...ByHash``
                / ``OracleIntervalPartitionClause`` /
                ``OracleReferencePartitionClause``).

        Returns:
            Tuple of (SQL string, parameters tuple). The SQL string is
            prefixed with a leading space so it can be appended directly
            to a CREATE TABLE statement. Partition boundary values are
            inlined as escaped literals (Oracle DDL does not accept bind
            variables), so the parameters tuple is always empty.

        Raises:
            UnsupportedFeatureError: if table partitioning or the requested
                strategy is not supported by the current Oracle version.
            ValueError: if required partition definition data is
                missing/malformed.
            TypeError: if ``expr`` is not an Oracle-specific partition
                clause, or partition definition fields have wrong types.
        """
        if not self.supports_table_partitioning():
            raise UnsupportedFeatureError(
                self.name,
                "table partitioning",
                f"Oracle {self.version} does not support table partitioning.",
            )
        if not self.supports_partitioned_table_creation():
            raise UnsupportedFeatureError(
                self.name,
                "partitioned table creation",
                f"Oracle {self.version} cannot create partitioned tables.",
            )

        # Backend-specific expressions (Phase 5 structured form).
        if isinstance(expr, OracleIntervalPartitionClause):
            return self.format_interval_partition(expr)
        if isinstance(expr, OracleReferencePartitionClause):
            return self.format_reference_partition(expr)
        if isinstance(expr, OraclePartitionByRange):
            return self.format_partition_by_range(expr)
        if isinstance(expr, OraclePartitionByList):
            return self.format_partition_by_list(expr)
        if isinstance(expr, OraclePartitionByHash):
            return self.format_partition_by_hash(expr)

        raise TypeError(
            "Oracle table partitioning requires an Oracle-specific partition "
            "clause expression (OraclePartitionByRange, OraclePartitionByList, "
            "OraclePartitionByHash, OracleIntervalPartitionClause, or "
            f"OracleReferencePartitionClause); got {type(expr).__name__}. "
            "The generic PartitionClause dialect_options bag is not supported."
        )

    # ------------------------------------------------------------------
    # Backend-specific strategy formatters
    # ------------------------------------------------------------------
    def format_partition_by_range(self, expr: OraclePartitionByRange) -> Tuple[str, tuple]:
        """Format ``PARTITION BY RANGE(col) (...)`` with structured definitions."""
        if not self.supports_range_table_partitioning():
            raise UnsupportedFeatureError(
                self.name,
                "RANGE partitioning",
                f"Oracle {self.version} does not support RANGE partitioning.",
            )
        key_sql, _ = self.format_partition_keys(expr.keys)
        sql = f"PARTITION BY RANGE ({key_sql})"
        if expr.subpartition_by is not None:
            sub_sql, _ = expr.subpartition_by.to_sql()
            sql = f"{sql} {sub_sql.strip()}"
        if expr.partitions:
            part_sqls = [
                self.build_partition_definition(p, strategy="RANGE")[0] for p in expr.partitions
            ]
            sql = f"{sql} ({', '.join(part_sqls)})"
        return f" {sql}", ()

    def format_partition_by_list(self, expr: OraclePartitionByList) -> Tuple[str, tuple]:
        """Format ``PARTITION BY LIST(col) (...)`` with structured definitions."""
        if not self.supports_list_table_partitioning():
            raise UnsupportedFeatureError(
                self.name,
                "LIST partitioning",
                f"Oracle {self.version} does not support LIST partitioning.",
            )
        key_sql, _ = self.format_partition_keys(expr.keys)
        sql = f"PARTITION BY LIST ({key_sql})"
        if expr.subpartition_by is not None:
            sub_sql, _ = expr.subpartition_by.to_sql()
            sql = f"{sql} {sub_sql.strip()}"
        if expr.partitions:
            part_sqls = [
                self.build_partition_definition(p, strategy="LIST")[0] for p in expr.partitions
            ]
            sql = f"{sql} ({', '.join(part_sqls)})"
        return f" {sql}", ()

    def format_partition_by_hash(self, expr: OraclePartitionByHash) -> Tuple[str, tuple]:
        """Format ``PARTITION BY HASH(col) PARTITIONS N`` (or explicit list)."""
        if not self.supports_hash_table_partitioning():
            raise UnsupportedFeatureError(
                self.name,
                "HASH partitioning",
                f"Oracle {self.version} does not support HASH partitioning.",
            )
        key_sql, _ = self.format_partition_keys(expr.keys)
        sql = f"PARTITION BY HASH ({key_sql})"
        if expr.subpartition_by is not None:
            sub_sql, _ = expr.subpartition_by.to_sql()
            sql = f"{sql} {sub_sql.strip()}"
        if expr.partitions_count is not None:
            sql = f"{sql} PARTITIONS {expr.partitions_count}"
        elif expr.partitions:
            part_sqls = [
                self.build_partition_definition(p, strategy="HASH")[0] for p in expr.partitions
            ]
            sql = f"{sql} ({', '.join(part_sqls)})"
        return f" {sql}", ()

    def format_interval_partition(self, expr: OracleIntervalPartitionClause) -> Tuple[str, tuple]:
        """Format ``PARTITION BY RANGE(col) INTERVAL(expr) (...)`` (11g+)."""
        if not self.supports_interval_partitioning():
            raise UnsupportedFeatureError(
                self.name,
                "INTERVAL partitioning",
                f"Oracle {self.version} does not support INTERVAL partitioning (requires 11g+).",
            )
        if not self.supports_range_table_partitioning():
            raise UnsupportedFeatureError(
                self.name,
                "RANGE partitioning",
                f"Oracle {self.version} does not support RANGE partitioning.",
            )
        key_sql, _ = self.format_partition_keys(expr.keys)
        interval_sql, interval_params = expr.interval.to_sql()
        if interval_params:
            raise ValueError(
                "INTERVAL partitioning expression must not produce bind "
                "parameters (Oracle DDL does not accept bind variables). "
                "Build the interval with a typed expression instead, e.g. "
                "numtoyminterval(dialect, 1, 'MONTH') -- a FunctionCall whose "
                "arguments are inline Parameter nodes."
            )
        sql = f"PARTITION BY RANGE ({key_sql}) INTERVAL ({interval_sql})"
        part_sqls = [
            self.build_partition_definition(p, strategy="RANGE")[0] for p in expr.partitions
        ]
        if part_sqls:
            sql = f"{sql} ({', '.join(part_sqls)})"
        return f" {sql}", ()

    def format_reference_partition(self, expr: OracleReferencePartitionClause) -> Tuple[str, tuple]:
        """Format ``PARTITION BY REFERENCE(fk_constraint)`` (11g+)."""
        if not self.supports_reference_partitioning():
            raise UnsupportedFeatureError(
                self.name,
                "REFERENCE partitioning",
                f"Oracle {self.version} does not support REFERENCE partitioning (requires 11g+).",
            )
        fk_sql = self.format_identifier(expr.fk_constraint)
        return f" PARTITION BY REFERENCE ({fk_sql})", ()

    def format_subpartition_by(self, expr: OracleSubpartitionClause) -> Tuple[str, tuple]:
        """Format ``SUBPARTITION BY {RANGE|LIST|HASH}(...)`` template clause."""
        if not self.supports_subpartitioning():
            raise UnsupportedFeatureError(
                self.name,
                "subpartitioning",
                f"Oracle {self.version} does not support composite partitioning.",
            )
        strategy = expr.strategy.value
        if strategy == "HASH":
            key_sql, _ = self.format_partition_keys(expr.keys) if expr.keys else ("", ())
            sql = f"SUBPARTITION BY HASH ({key_sql})"
            if expr.count is not None:
                sql = f"{sql} SUBPARTITIONS {expr.count}"
            if expr.templates:
                template_parts = [
                    self.format_subpartition_definition(template)[0] for template in expr.templates
                ]
                sql = f"{sql} SUBPARTITION TEMPLATE ({', '.join(template_parts)})"
            return f" {sql}", ()
        # RANGE / LIST subpartition template: the BY clause names the
        # table-level strategy; a template may fix the subpartition names and
        # boundaries for every partition. Per-partition definitions still
        # override the template in build_partition_definition.
        key_sql, _ = self.format_partition_keys(expr.keys) if expr.keys else ("", ())
        sql = f"SUBPARTITION BY {strategy} ({key_sql})"
        if expr.templates:
            template_parts = [
                self.format_subpartition_definition(template)[0] for template in expr.templates
            ]
            sql = f"{sql} SUBPARTITION TEMPLATE ({', '.join(template_parts)})"
        return f" {sql}", ()

    # ------------------------------------------------------------------
    # Partition / subpartition definition formatters
    # ------------------------------------------------------------------
    def build_partition_definition(
        self,
        definition: PartitionDefinitionExpression,
        *,
        strategy: Optional[str] = None,
    ) -> Tuple[str, tuple]:
        """Format a single ``PARTITION ... VALUES ...`` definition.

        Args:
            definition: a :class:`PartitionDefinitionExpression`.
            strategy: ``"RANGE"`` / ``"LIST"`` / ``"HASH"`` — determines
                which boundary form to emit. When omitted (a bare
                ``definition.to_sql()`` call), it is inferred from the
                boundary that is present.

        Returns:
            Tuple of (SQL fragment string, empty parameters tuple).
        """
        if not isinstance(definition, PartitionDefinitionExpression):
            raise TypeError(
                "definition must be a PartitionDefinitionExpression, "
                f"got {type(definition).__name__}"
            )
        if strategy is None:
            if definition.less_than is not None:
                strategy = "RANGE"
            elif definition.in_values is not None:
                strategy = "LIST"
            else:
                strategy = "HASH"
        name_sql = self.format_identifier(definition.name)
        if strategy.upper() == "RANGE":
            if definition.less_than is None:
                raise ValueError(
                    f"RANGE partition {definition.name!r} requires 'less_than' boundary values"
                )
            if not isinstance(definition.less_than, (list, tuple)):
                raise TypeError(
                    "'less_than' must be a list or tuple, "
                    f"got {type(definition.less_than).__name__}"
                )
            value_parts = [self.format_partition_boundary_value(v)[0] for v in definition.less_than]
            body = f"VALUES LESS THAN ({', '.join(value_parts)})"
        elif strategy.upper() == "LIST":
            if definition.in_values is None:
                raise ValueError(
                    f"LIST partition {definition.name!r} requires 'in_values' boundary values"
                )
            if not isinstance(definition.in_values, (list, tuple)):
                raise TypeError(
                    "'in_values' must be a list or tuple, "
                    f"got {type(definition.in_values).__name__}"
                )
            value_parts: List[str] = []
            for value in definition.in_values:
                if isinstance(value, (list, tuple)):
                    inner = [self.format_partition_boundary_value(v)[0] for v in value]
                    value_parts.append(f"({', '.join(inner)})")
                else:
                    value_parts.append(self.format_partition_boundary_value(value)[0])
            body = f"VALUES ({', '.join(value_parts)})"
        elif strategy.upper() == "HASH":
            # HASH partitions have no VALUES clause; only optional subpartitions.
            body = None
        else:
            raise ValueError(
                f"Invalid partition strategy for definition: {strategy!r}. "
                "Expected RANGE, LIST or HASH."
            )

        parts: List[str] = [f"PARTITION {name_sql}"]
        if body is not None:
            parts.append(body)
        subpartitions_count = subpartitions_count_of(definition)
        if subpartitions_count is not None and definition.subpartitions:
            raise ValueError("subpartitions_count and subpartitions are mutually exclusive")
        if subpartitions_count is not None:
            parts.append(f"SUBPARTITIONS {subpartitions_count}")
        if definition.subpartitions:
            sub_parts = [
                self.format_subpartition_definition(d)[0] for d in definition.subpartitions
            ]
            parts.append(f"({', '.join(sub_parts)})")
        return " ".join(parts), ()

    def format_subpartition_definition(
        self,
        expr: SubpartitionDefinitionExpression,
    ) -> Tuple[str, tuple]:
        """Format a single ``SUBPARTITION name [VALUES ...]`` definition."""
        if not isinstance(expr, SubpartitionDefinitionExpression):
            raise TypeError(
                "definition must be a SubpartitionDefinitionExpression, "
                f"got {type(expr).__name__}"
            )
        name_sql = self.format_identifier(expr.name)
        parts: List[str] = [f"SUBPARTITION {name_sql}"]
        if expr.less_than is not None:
            value_parts = [self.format_partition_boundary_value(v)[0] for v in expr.less_than]
            parts.append(f"VALUES LESS THAN ({', '.join(value_parts)})")
        elif expr.in_values is not None:
            value_parts: List[str] = []
            for value in expr.in_values:
                if isinstance(value, (list, tuple)):
                    inner = [self.format_partition_boundary_value(v)[0] for v in value]
                    value_parts.append(f"({', '.join(inner)})")
                else:
                    value_parts.append(self.format_partition_boundary_value(value)[0])
            parts.append(f"VALUES ({', '.join(value_parts)})")
        return " ".join(parts), ()

    def format_partition_definition_options(
        self, expr: PartitionOptionsExpression
    ) -> Tuple[str, tuple]:
        """Render a definition's options node as its Oracle option fragment.

        Oracle's only partition-definition option is the per-partition hash
        subpartition count. When the node carries none, it renders nothing.
        """
        if not isinstance(expr, PartitionOptionsExpression):
            raise TypeError(
                "expr must be a PartitionOptionsExpression, " f"got {type(expr).__name__}"
            )
        count = expr.options.get("subpartitions_count")
        if count is None:
            return "", ()
        return f"SUBPARTITIONS {count}", ()

    def format_partition_value(self, expr: OraclePartitionValue) -> Tuple[str, tuple]:
        """Format a partition boundary value expression.

        Renders ``MAXVALUE`` for :class:`OraclePartitionMaxValue`, and an
        escaped inline literal for :class:`OraclePartitionValue`. Oracle
        DDL does not accept bind variables, so the parameters tuple is
        always empty.

        Returns:
            Tuple of (literal SQL string, empty parameters tuple).
        """
        if isinstance(expr, OraclePartitionValue):
            return self.format_partition_literal(expr.value), ()
        raise TypeError(
            f"expr must be an OraclePartitionValue, got {type(expr).__name__}"
        )

    def format_partition_max_value(self, expr: OraclePartitionMaxValue) -> Tuple[str, tuple]:
        """Format the ``MAXVALUE`` boundary.

        ``MAXVALUE`` is the unbounded end of the range, not a literal the
        server stores: it is a keyword, which is why it has its own node and its
        own formatter rather than a branch inside the value renderer.
        """
        return "MAXVALUE", ()

    # ------------------------------------------------------------------
    # Shared helpers (public, no leading underscore per architecture rules)
    # ------------------------------------------------------------------
    def format_partition_keys(self, expr: Sequence[BaseExpression]) -> Tuple[str, tuple]:
        """Format the partition key column list.

        Partition keys are column references (``Column`` expressions), not
        user-supplied values, so they render as identifiers without
        parameters.
        """
        key_sql_parts: List[str] = []
        for key in expr:
            if not isinstance(key, BaseExpression):
                raise TypeError(
                    "partition keys must be BaseExpression instances, " f"got {type(key).__name__}"
                )
            key_sql, _ = key.to_sql()
            key_sql_parts.append(key_sql)
        return ", ".join(key_sql_parts), ()

    def format_partition_boundary_value(self, expr: Any) -> Tuple[str, tuple]:
        """Render a partition boundary value as a safe inline SQL literal.

        Oracle DDL does not accept bind variables, so boundary values are
        rendered as escaped literals directly in the SQL string. Values are
        supplied through ``OraclePartitionValue`` / ``Parameter`` expressions
        (or :class:`OraclePartitionMaxValue`) so they still flow through the
        Expression/Dialect layer; the special string ``"MAXVALUE"``
        renders as the Oracle ``MAXVALUE`` keyword (upper bound for RANGE
        partitions).

        Args:
            value: an :class:`OraclePartitionValue`, an
                :class:`OraclePartitionMaxValue`, a ``Parameter`` expression,
                or the string ``"MAXVALUE"``.

        Returns:
            Tuple of (SQL literal string, empty parameters tuple).
        """
        if isinstance(expr, OraclePartitionMaxValue):
            return "MAXVALUE", ()
        if isinstance(expr, OraclePartitionValue):
            return self.format_partition_literal(expr.value), ()
        if isinstance(expr, str) and expr.upper() == "MAXVALUE":
            return "MAXVALUE", ()
        if isinstance(expr, Parameter):
            return self.format_partition_literal(expr.value), ()
        raise TypeError(
            "partition boundary value must be an OraclePartitionValue, "
            "OraclePartitionMaxValue, Parameter, or the string 'MAXVALUE', "
            f"got {type(expr).__name__}"
        )

    def format_add_partition_statement(
        self, expr: OracleAddPartitionStatement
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
        part_sql, _ = self.build_partition_definition(part_def, strategy=strategy)
        return f"ALTER TABLE {table_sql} ADD {part_sql}", ()

    def format_drop_partition_statement(
        self, expr: OracleDropPartitionStatement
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
        self, expr: OracleSplitPartitionStatement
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
        self, expr: OracleMergePartitionsStatement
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
            f"ALTER TABLE {table_sql} MERGE PARTITIONS {names_sql} " f"INTO PARTITION {into_name}",
            (),
        )

    def format_exchange_partition_statement(
        self, expr: OracleExchangePartitionStatement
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
        sql = f"ALTER TABLE {table_sql} EXCHANGE PARTITION {part_sql} " f"WITH TABLE {with_sql}"
        if expr.including_indexes:
            sql = f"{sql} INCLUDING INDEXES"
        if expr.with_validation:
            sql = f"{sql} WITH VALIDATION"
        else:
            sql = f"{sql} WITHOUT VALIDATION"
        return sql, ()

    def format_coalesce_partition_statement(
        self, expr: OracleCoalescePartitionExpression
    ) -> Tuple[str, tuple]:
        """Format ``ALTER TABLE t COALESCE PARTITION``.

        The clause is count-less in Oracle's grammar: it takes no target
        count, coalescing exactly one hash partition per execution. COALESCE
        only applies to hash partitions, so the request is refused by name
        when :meth:`supports_coalesce_partition` answers ``False``.

        Returns:
            Tuple of (SQL string, empty parameters tuple).

        Raises:
            UnsupportedFeatureError: the dialect version does not support
                COALESCE PARTITION.
            TypeError: ``expr.table`` is not a
                :class:`~rhosocial.activerecord.backend.expression.objects.Table`.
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
        self, expr: OracleMovePartitionStatement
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
        self, expr: OracleTruncatePartitionStatement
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

    def format_partition_literal(self, expr: Any) -> str:
        """Format a Python scalar as a safe inline SQL literal.

        Named for what it does rather than for how: it builds SQL text, and
        ``format_*`` is this tree's name for that. It was the one method left
        called ``render_*`` anywhere in the series, and the reason it survived
        is that ``render_namespace`` used to sit beside it -- core's namespace
        method was the ``render_*`` this name was matching. Core renamed that one
        and the resemblance went with it, leaving a formatter with a name no
        other formatter in the tree has.

        Mirrors MySQL ``format_partition_value`` semantics. Only scalar
        types that are valid Oracle partition boundary values are accepted;
        all string/byte values are escaped through ``escape_sql_string``.
        """
        if expr is None:
            return "NULL"
        if isinstance(expr, bool):
            raise TypeError("partition boundary value must not be bool")
        if isinstance(expr, int):
            return str(expr)
        if isinstance(expr, float):
            if not isfinite(expr):
                raise ValueError("partition boundary float must be finite")
            return repr(expr)
        if isinstance(expr, Decimal):
            if not expr.is_finite():
                raise ValueError("partition boundary Decimal must be finite")
            return str(expr)
        if isinstance(expr, datetime):
            escaped = self.escape_sql_string(expr.isoformat(sep=" "))
            return f"TIMESTAMP '{escaped}'"
        if isinstance(expr, date):
            escaped = self.escape_sql_string(expr.isoformat())
            return f"DATE '{escaped}'"
        if isinstance(expr, str):
            escaped = self.escape_sql_string(expr)
            return f"'{escaped}'"
        raise TypeError(
            "partition boundary value must be str, int, float, Decimal, "
            "date, datetime, or None, got "
            f"{type(expr).__name__}"
        )

    # -- protocol-named entries -------------------------------------------------
    # Core's PartitionDefinitionExpression / SubpartitionDefinitionExpression /
    # PartitionOptionsExpression dispatch by ``format_method`` to the names
    # below. This backend renders them through its own ``build_*`` /
    # ``format_*`` methods (whose signatures carry extra strategy context), so
    # the node's own ``to_sql()`` reaches the implementation via these entries.

    def format_partition_definition_expression(
        self, expr: "PartitionDefinitionExpression"
    ) -> Tuple[str, tuple]:
        """Node entry for a single ``PARTITION ... VALUES ...`` definition."""
        return self.build_partition_definition(expr)

    def format_subpartition_definition_expression(
        self, expr: "SubpartitionDefinitionExpression"
    ) -> Tuple[str, tuple]:
        """Node entry for a single ``SUBPARTITION ...`` definition."""
        return self.format_subpartition_definition(expr)

    def format_partition_options_expression(
        self, expr: "PartitionOptionsExpression"
    ) -> Tuple[str, tuple]:
        """Node entry for a definition's options."""
        return self.format_partition_definition_options(expr)
