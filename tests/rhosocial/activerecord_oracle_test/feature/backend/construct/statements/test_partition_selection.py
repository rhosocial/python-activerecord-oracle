# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/statements/test_partition_selection.py
"""Oracle's explicit partition selection in DQL/DML statements.

Oracle accepts ``PARTITION (...)`` / ``SUBPARTITION (...)`` after the table
reference on SELECT, INSERT, UPDATE and DELETE, and the key form
``PARTITION FOR (...)`` / ``SUBPARTITION FOR (...)`` names the partition that
would hold the given key values.
"""

import pytest

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression import (
    DeleteStatement,
    InsertStatement,
    NumericColumn,
    Parameter,
    QueryStatement,
    UpdateStatement,
    ValuesSource,
)
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.operators import RawSQL
from rhosocial.activerecord.backend.expression.query_parts import PartitionSelection
from rhosocial.activerecord.backend.expression.sources import NamedRelationRef
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect


def _dialect() -> OracleDialect:
    return OracleDialect(version=(23, 0, 0))


def _table(dialect: OracleDialect) -> Table:
    return Table(dialect, "orders")


def _select(dialect: OracleDialect, selection: PartitionSelection):
    source = NamedRelationRef(dialect, _table(dialect), partition=selection)
    return QueryStatement(
        dialect, select=[NumericColumn(dialect, "id")], from_=source
    ).to_sql()


class TestOraclePartitionSelection:
    """Oracle spells every target form the shared vocabulary has."""

    def test_select_partition(self):
        dialect = _dialect()
        selection = PartitionSelection(dialect, names=("p0", "p1"))
        sql, params = _select(dialect, selection)
        assert sql == 'SELECT "ID" FROM "ORDERS" PARTITION ("P0", "P1")'
        assert params == ()

    def test_select_partition_for_key(self):
        dialect = _dialect()
        selection = PartitionSelection(
            dialect, for_key=(RawSQL(dialect, "DATE '2026-01-15'"),)
        )
        sql, params = _select(dialect, selection)
        assert sql == "SELECT \"ID\" FROM \"ORDERS\" PARTITION FOR (DATE '2026-01-15')"
        assert params == ()

    def test_partition_for_key_refuses_bind_parameters(self):
        dialect = _dialect()
        selection = PartitionSelection(dialect, for_key=(Parameter(dialect, 1),))
        with pytest.raises(
            UnsupportedFeatureError, match="PARTITION FOR with bind parameters"
        ):
            _select(dialect, selection)

    def test_select_subpartition(self):
        dialect = _dialect()
        selection = PartitionSelection(dialect, names=("sp0",), subpartition=True)
        sql, _ = _select(dialect, selection)
        assert sql == 'SELECT "ID" FROM "ORDERS" SUBPARTITION ("SP0")'

    def test_select_subpartition_for_key(self):
        dialect = _dialect()
        selection = PartitionSelection(
            dialect, for_key=(RawSQL(dialect, "DATE '2026-01-15'"),), subpartition=True
        )
        sql, params = _select(dialect, selection)
        assert (
            sql
            == "SELECT \"ID\" FROM \"ORDERS\" SUBPARTITION FOR (DATE '2026-01-15')"
        )
        assert params == ()

    def test_insert_partition(self):
        dialect = _dialect()
        selection = PartitionSelection(dialect, names=("p0",))
        sql, params = InsertStatement(
            dialect,
            into=_table(dialect),
            source=ValuesSource(dialect, values_list=[[Parameter(dialect, 1)]]),
            columns=["payload"],
            partition=selection,
        ).to_sql()
        assert sql == 'INSERT INTO "ORDERS" PARTITION ("P0") ("PAYLOAD") VALUES (?)'
        assert params == (1,)

    def test_update_partition(self):
        dialect = _dialect()
        selection = PartitionSelection(dialect, names=("p0",))
        sql, params = UpdateStatement(
            dialect,
            table=_table(dialect),
            assignments={"payload": Parameter(dialect, "x")},
            where=NumericColumn(dialect, "id") == Parameter(dialect, 1),
            partition=selection,
        ).to_sql()
        assert (
            sql == 'UPDATE "ORDERS" PARTITION ("P0") SET "PAYLOAD" = ? WHERE "ID" = ?'
        )
        assert params == ("x", 1)

    def test_delete_partition(self):
        dialect = _dialect()
        selection = PartitionSelection(dialect, names=("p0",))
        sql, params = DeleteStatement(
            dialect,
            tables=_table(dialect),
            where=NumericColumn(dialect, "id") == Parameter(dialect, 1),
            partition=selection,
        ).to_sql()
        assert sql == 'DELETE FROM "ORDERS" PARTITION ("P0") WHERE "ID" = ?'
        assert params == (1,)
