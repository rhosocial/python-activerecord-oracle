# tests/rhosocial/activerecord_oracle_test/feature/backend/execute/partition/test_partition.py
"""Real Oracle scenario tests for Phase 4 generic partitioning.

Builds partitioned tables through Expression/Dialect (no raw SQL string
concatenation), introspects ``ALL_TAB_PARTITIONS`` to verify the partition
structure, and runs EXPLAIN to confirm the optimizer recognizes the
partitioned table.

Requires a live Oracle 11g+ instance via the ``oracle_backend`` fixture.
"""

import pytest

from rhosocial.activerecord.backend.dialect.protocols import PartitionSupport
from rhosocial.activerecord.backend.expression import (
    Column,
    ColumnDefinition,
    ColumnConstraint,
    ColumnPrimaryKeyConstraint,
    ComparisonPredicate,
    CreateTableStatement,
    DropTableStatement,
    Parameter,
    QueryStatement,
)
from rhosocial.activerecord.backend.errors import DatabaseError
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements import (
    PartitionDefinitionExpression,
)
from rhosocial.activerecord.backend.impl.oracle.expression.query_parts.partition import (
    OraclePartitionByHash,
    OraclePartitionByList,
    OraclePartitionByRange,
    OraclePartitionMaxValue,
    OraclePartitionValue,
)
from rhosocial.activerecord.backend.expression.types import (
    IntegerType,
    VarCharType,
)
from rhosocial.activerecord.backend.impl.oracle.protocols.partition import (
    OraclePartitionSupport,
)
from rhosocial.activerecord.backend.options import ExecutionOptions, StatementType
from rhosocial.activerecord.testsuite.utils.common import requires_protocol

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _drop(backend, name: str):
    """Drop ``name`` if it exists. Oracle has no DROP TABLE IF EXISTS, so
    we attempt the drop and ignore the ORA-00942 'table or view does not
    exist' error."""
    expr = DropTableStatement(backend.dialect, Table(backend.dialect, name))
    sql, params = expr.to_sql()
    try:
        backend.execute(sql, params)
    except DatabaseError as exc:
        if "ORA-00942" not in str(exc):
            raise


def _exec_query(backend, sql, params=()):
    """Execute a SELECT and return the data rows."""
    return (
        backend.execute(sql, params, options=ExecutionOptions(stmt_type=StatementType.DQL)).data
        or []
    )


def _count_partitions(backend, table_name: str) -> int:
    """Count partitions of ``table_name`` via ALL_TAB_PARTITIONS."""
    d = backend.dialect
    query = QueryStatement(
        d,
        select=[Column(d, "PARTITION_NAME")],
        from_=Table(d, "ALL_TAB_PARTITIONS"),
        where=ComparisonPredicate(d, "=", Column(d, "TABLE_NAME"), Parameter(d, table_name.upper())),
    )
    sql, params = query.to_sql()
    return len(_exec_query(backend, sql, params))


def _partition_names(backend, table_name: str):
    d = backend.dialect
    query = QueryStatement(
        d,
        select=[Column(d, "PARTITION_NAME")],
        from_=Table(d, "ALL_TAB_PARTITIONS"),
        where=ComparisonPredicate(d, "=", Column(d, "TABLE_NAME"), Parameter(d, table_name.upper())),
    )
    sql, params = query.to_sql()
    return {row["partition_name"] for row in _exec_query(backend, sql, params)}


# ---------------------------------------------------------------------------
# Real scenario tests
# ---------------------------------------------------------------------------


@pytest.mark.backend
@requires_protocol(PartitionSupport, "supports_table_partitioning")
@requires_protocol(PartitionSupport, "supports_range_table_partitioning")
def test_create_range_partitioned_table_real(oracle_backend_single):
    """Build a RANGE partitioned table and verify partitions via introspection."""
    backend = oracle_backend_single
    if not backend.dialect.supports_table_partitioning():
        pytest.skip("Oracle backend does not support table partitioning")

    table_name = "PHASE4_RANGE_PART"
    _drop(backend, table_name)
    try:
        d = backend.dialect
        partition = OraclePartitionByRange(
            d,
            [Column(d, "AGE")],
            partitions=[
                PartitionDefinitionExpression(
                    d, name="p_minor", less_than=[OraclePartitionValue(d, 18)]
                ),
                PartitionDefinitionExpression(
                    d, name="p_adult", less_than=[OraclePartitionValue(d, 65)]
                ),
                PartitionDefinitionExpression(
                    d, name="p_senior", less_than=[OraclePartitionMaxValue(d)]
                ),
            ],
        )
        expr = CreateTableStatement(
            dialect=d,
            table=Table(d, table_name),
            columns=[
                ColumnDefinition(
                    d,
                    "ID",
                    IntegerType(d),
                    constraints=[
                        ColumnConstraint(d, branch=ColumnPrimaryKeyConstraint(d)),
                    ],
                ),
                ColumnDefinition(d, "AGE", IntegerType(d)),
                ColumnDefinition(d, "NAME", VarCharType(length=100, dialect=d)),
            ],
            partition=partition,
        )
        sql, params = expr.to_sql()
        assert "PARTITION BY RANGE" in sql
        backend.execute(sql, params)

        assert _count_partitions(backend, table_name) == 3
        names = _partition_names(backend, table_name)
        assert names == {"P_MINOR", "P_ADULT", "P_SENIOR"}
    finally:
        _drop(backend, table_name)


@pytest.mark.backend
@requires_protocol(PartitionSupport, "supports_table_partitioning")
@requires_protocol(PartitionSupport, "supports_list_table_partitioning")
def test_create_list_partitioned_table_real(oracle_backend_single):
    """Build a LIST partitioned table and verify partitions via introspection."""
    backend = oracle_backend_single
    if not backend.dialect.supports_table_partitioning():
        pytest.skip("Oracle backend does not support table partitioning")

    table_name = "PHASE4_LIST_PART"
    _drop(backend, table_name)
    try:
        d = backend.dialect
        partition = OraclePartitionByList(
            d,
            [Column(d, "REGION")],
            partitions=[
                PartitionDefinitionExpression(
                    d, name="p_east", in_values=[OraclePartitionValue(d, "EAST")]
                ),
                PartitionDefinitionExpression(
                    d, name="p_west", in_values=[OraclePartitionValue(d, "WEST")]
                ),
            ],
        )
        expr = CreateTableStatement(
            dialect=d,
            table=Table(d, table_name),
            columns=[
                ColumnDefinition(
                    d,
                    "ID",
                    IntegerType(d),
                    constraints=[
                        ColumnConstraint(d, branch=ColumnPrimaryKeyConstraint(d)),
                    ],
                ),
                ColumnDefinition(d, "REGION", VarCharType(length=20, dialect=d)),
            ],
            partition=partition,
        )
        sql, params = expr.to_sql()
        assert "PARTITION BY LIST" in sql
        backend.execute(sql, params)

        assert _count_partitions(backend, table_name) == 2
        names = _partition_names(backend, table_name)
        assert names == {"P_EAST", "P_WEST"}
    finally:
        _drop(backend, table_name)


@pytest.mark.backend
@requires_protocol(PartitionSupport, "supports_table_partitioning")
@requires_protocol(PartitionSupport, "supports_hash_table_partitioning")
def test_create_hash_partitioned_table_real(oracle_backend_single):
    """Build a HASH partitioned table and verify partition count via introspection."""
    backend = oracle_backend_single
    if not backend.dialect.supports_table_partitioning():
        pytest.skip("Oracle backend does not support table partitioning")

    table_name = "PHASE4_HASH_PART"
    _drop(backend, table_name)
    try:
        d = backend.dialect
        partition = OraclePartitionByHash(d, [Column(d, "ID")], partitions_count=4)
        expr = CreateTableStatement(
            dialect=d,
            table=Table(d, table_name),
            columns=[
                ColumnDefinition(
                    d,
                    "ID",
                    IntegerType(d),
                    constraints=[
                        ColumnConstraint(d, branch=ColumnPrimaryKeyConstraint(d)),
                    ],
                ),
                ColumnDefinition(d, "NAME", VarCharType(length=100, dialect=d)),
            ],
            partition=partition,
        )
        sql, params = expr.to_sql()
        assert "PARTITION BY HASH" in sql
        assert "PARTITIONS 4" in sql
        backend.execute(sql, params)

        assert _count_partitions(backend, table_name) == 4
    finally:
        _drop(backend, table_name)


@pytest.mark.backend
@requires_protocol(PartitionSupport, "supports_table_partitioning")
@requires_protocol(PartitionSupport, "supports_range_table_partitioning")
def test_explain_range_partitioned_table_real(oracle_backend_single):
    """EXPLAIN a query against a RANGE partitioned table to confirm the
    optimizer accepts the DDL and can parse the statement."""
    backend = oracle_backend_single
    if not backend.dialect.supports_table_partitioning():
        pytest.skip("Oracle backend does not support table partitioning")

    table_name = "PHASE4_EXPLAIN_PART"
    _drop(backend, table_name)
    try:
        d = backend.dialect
        partition = OraclePartitionByRange(
            d,
            [Column(d, "AGE")],
            partitions=[
                PartitionDefinitionExpression(
                    d, name="p1", less_than=[OraclePartitionValue(d, 100)]
                ),
                PartitionDefinitionExpression(d, name="p2", less_than=[OraclePartitionMaxValue(d)]),
            ],
        )
        expr = CreateTableStatement(
            dialect=d,
            table=Table(d, table_name),
            columns=[
                ColumnDefinition(
                    d,
                    "ID",
                    IntegerType(d),
                    constraints=[
                        ColumnConstraint(d, branch=ColumnPrimaryKeyConstraint(d)),
                    ],
                ),
                ColumnDefinition(d, "AGE", IntegerType(d)),
            ],
            partition=partition,
        )
        sql, params = expr.to_sql()
        backend.execute(sql, params)

        # Insert one row to make EXPLAIN meaningful.
        from rhosocial.activerecord.backend.expression import InsertStatement
        from rhosocial.activerecord.backend.expression.statements import ValuesSource

        insert = InsertStatement(
            d,
            into=Table(d, table_name),
            source=ValuesSource(d, [[Parameter(d, 1), Parameter(d, 25)]]),
            columns=["ID", "AGE"],
        )
        isql, iparams = insert.to_sql()
        backend.execute(isql, iparams)

        # EXPLAIN PLAN FOR - Oracle stores the plan in PLAN_TABLE.
        explain_sql = f"EXPLAIN PLAN FOR SELECT * FROM {table_name} WHERE AGE = 25"
        backend.execute(explain_sql, ())

        # Verify a plan row exists for this statement.
        d2 = backend.dialect
        verify = QueryStatement(
            d2,
            select=[Column(d2, "OPERATION")],
            from_=Table(d2, "PLAN_TABLE"),
            where=ComparisonPredicate(
                d2, "=", Column(d2, "OBJECT_NAME"), Parameter(d2, table_name.upper())
            ),
        )
        vsql, vparams = verify.to_sql()
        rows = _exec_query(backend, vsql, vparams)
        assert len(rows) >= 1
        # Clean PLAN_TABLE for this object.
        backend.execute(f"DELETE FROM PLAN_TABLE WHERE OBJECT_NAME = '{table_name.upper()}'", ())
    finally:
        _drop(backend, table_name)


@pytest.mark.backend
def test_oracle_dialect_satisfies_oracle_partition_support_real(oracle_backend_single):
    """The connected backend's dialect satisfies OraclePartitionSupport."""
    backend = oracle_backend_single
    assert isinstance(backend.dialect, OraclePartitionSupport)
    assert isinstance(backend.dialect, PartitionSupport)
