# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/ddl/test_alter_table_clauses.py
"""Tests for Oracle ALTER TABLE table-level clause actions.

Covers ``SET UNUSED``, ``DROP UNUSED COLUMNS``, ``MOVE``, ``SHRINK SPACE
[CASCADE]``, ``READ ONLY | READ WRITE`` and ``ENABLE | DISABLE ROW
MOVEMENT`` when composed into the core ``AlterTableStatement`` action
dispatch, plus the per-clause version boundaries.

Pure-construction tests: no database connection is required.
"""

import pytest

from rhosocial.activerecord.backend.dialect import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements import AlterTableStatement
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.expression import (
    OracleDropUnusedColumnsAction,
    OracleModifyColumnDefaultOnNullAction,
    OracleModifyColumnVisibilityAction,
    OracleModifyDefaultAttributesAction,
    OracleMoveTableAction,
    OracleReadOnlyAction,
    OracleRowMovementAction,
    OracleSetUnusedColumnsAction,
    OracleShrinkSpaceAction,
)


@pytest.fixture
def dialect():
    return OracleDialect(version=(19, 0, 0))


class TestAlterTableCapabilities:
    def test_supports_table_level_clauses(self, dialect):
        assert dialect.supports_set_unused() is True
        assert dialect.supports_drop_unused_columns() is True
        assert dialect.supports_move_table() is True
        assert dialect.supports_shrink_space() is True
        assert dialect.supports_read_only() is True
        assert dialect.supports_row_movement() is True
        assert dialect.supports_modify_default_attributes() is True
        assert dialect.supports_default_on_null() is True


class TestOracleSetUnusedColumnsAction:
    def test_set_unused(self, dialect):
        alter = AlterTableStatement(
            dialect, Table(dialect, "t"), action=OracleSetUnusedColumnsAction(dialect, ["c1", "c2"])
        )
        sql, params = alter.to_sql()
        assert sql == 'ALTER TABLE "T" SET UNUSED ("C1", "C2")'
        assert params == ()

    def test_set_unused_single_column(self, dialect):
        alter = AlterTableStatement(
            dialect, Table(dialect, "t"), action=OracleSetUnusedColumnsAction(dialect, ["c1"])
        )
        sql, params = alter.to_sql()
        assert sql == 'ALTER TABLE "T" SET UNUSED ("C1")'
        assert params == ()

    def test_empty_columns_rejected(self, dialect):
        with pytest.raises(ValueError, match="columns must be a non-empty list"):
            OracleSetUnusedColumnsAction(dialect, [])


class TestOracleDropUnusedColumnsAction:
    def test_drop_unused_columns(self, dialect):
        alter = AlterTableStatement(
            dialect, Table(dialect, "t"), action=OracleDropUnusedColumnsAction(dialect)
        )
        sql, params = alter.to_sql()
        assert sql == 'ALTER TABLE "T" DROP UNUSED COLUMNS'
        assert params == ()


class TestOracleMoveTableAction:
    def test_move(self, dialect):
        alter = AlterTableStatement(dialect, Table(dialect, "t"), action=OracleMoveTableAction(dialect))
        sql, params = alter.to_sql()
        assert sql == 'ALTER TABLE "T" MOVE'
        assert params == ()


class TestOracleShrinkSpaceAction:
    def test_shrink_space(self, dialect):
        alter = AlterTableStatement(
            dialect, Table(dialect, "t"), action=OracleShrinkSpaceAction(dialect)
        )
        sql, params = alter.to_sql()
        assert sql == 'ALTER TABLE "T" SHRINK SPACE'
        assert params == ()

    def test_shrink_space_cascade(self, dialect):
        alter = AlterTableStatement(
            dialect, Table(dialect, "t"), action=OracleShrinkSpaceAction(dialect, cascade=True)
        )
        sql, params = alter.to_sql()
        assert sql == 'ALTER TABLE "T" SHRINK SPACE CASCADE'
        assert params == ()


class TestOracleReadOnlyAction:
    def test_read_only(self, dialect):
        alter = AlterTableStatement(
            dialect, Table(dialect, "t"), action=OracleReadOnlyAction(dialect, read_only=True)
        )
        sql, params = alter.to_sql()
        assert sql == 'ALTER TABLE "T" READ ONLY'
        assert params == ()

    def test_read_write(self, dialect):
        alter = AlterTableStatement(
            dialect, Table(dialect, "t"), action=OracleReadOnlyAction(dialect, read_write=True)
        )
        sql, params = alter.to_sql()
        assert sql == 'ALTER TABLE "T" READ WRITE'
        assert params == ()

    def test_neither_spelling_is_rejected(self, dialect):
        """READ ONLY / READ WRITE is mandatory in the action's grammar."""
        with pytest.raises(ValueError, match="exactly one"):
            OracleReadOnlyAction(dialect)


class TestOracleRowMovementAction:
    def test_enable_row_movement(self, dialect):
        alter = AlterTableStatement(
            dialect, Table(dialect, "t"), action=OracleRowMovementAction(dialect, enable=True)
        )
        sql, params = alter.to_sql()
        assert sql == 'ALTER TABLE "T" ENABLE ROW MOVEMENT'
        assert params == ()

    def test_disable_row_movement(self, dialect):
        alter = AlterTableStatement(
            dialect, Table(dialect, "t"), action=OracleRowMovementAction(dialect, disable=True)
        )
        sql, params = alter.to_sql()
        assert sql == 'ALTER TABLE "T" DISABLE ROW MOVEMENT'
        assert params == ()

    def test_neither_spelling_is_rejected(self, dialect):
        """ENABLE / DISABLE ROW MOVEMENT is mandatory in the action's grammar."""
        with pytest.raises(ValueError, match="exactly one"):
            OracleRowMovementAction(dialect)


class TestAlterTableVersionBoundary:
    def test_set_unused_below_9i_raises(self):
        d8 = OracleDialect(version=(8, 1, 0))
        alter = AlterTableStatement(
            d8, Table(d8, "t"), action=OracleSetUnusedColumnsAction(d8, ["c1"])
        )
        with pytest.raises(UnsupportedFeatureError, match="SET UNUSED"):
            alter.to_sql()

    def test_drop_unused_below_9i_raises(self):
        d8 = OracleDialect(version=(8, 1, 0))
        alter = AlterTableStatement(
            d8, Table(d8, "t"), action=OracleDropUnusedColumnsAction(d8)
        )
        with pytest.raises(UnsupportedFeatureError, match="DROP UNUSED COLUMNS"):
            alter.to_sql()

    def test_move_below_9i_raises(self):
        d8 = OracleDialect(version=(8, 1, 0))
        alter = AlterTableStatement(d8, Table(d8, "t"), action=OracleMoveTableAction(d8))
        with pytest.raises(UnsupportedFeatureError, match="MOVE"):
            alter.to_sql()

    def test_shrink_below_10g_raises(self):
        d9 = OracleDialect(version=(9, 2, 0))
        alter = AlterTableStatement(d9, Table(d9, "t"), action=OracleShrinkSpaceAction(d9))
        with pytest.raises(UnsupportedFeatureError, match="SHRINK SPACE"):
            alter.to_sql()

    def test_read_only_below_11g_raises(self):
        d10 = OracleDialect(version=(10, 0, 0))
        alter = AlterTableStatement(
            d10, Table(d10, "t"), action=OracleReadOnlyAction(d10, read_only=True)
        )
        with pytest.raises(UnsupportedFeatureError, match="READ ONLY"):
            alter.to_sql()

    def test_read_only_below_11_1_raises(self):
        """Oracle introduced READ ONLY in 11.1, not 11.0."""
        d110 = OracleDialect(version=(11, 0, 0))
        alter = AlterTableStatement(
            d110, Table(d110, "t"), action=OracleReadOnlyAction(d110, read_only=True)
        )
        with pytest.raises(UnsupportedFeatureError, match="READ ONLY"):
            alter.to_sql()

    def test_read_only_at_11_1_works(self):
        d111 = OracleDialect(version=(11, 1, 0))
        alter = AlterTableStatement(
            d111, Table(d111, "t"), action=OracleReadOnlyAction(d111, read_only=True)
        )
        sql, params = alter.to_sql()
        assert sql == 'ALTER TABLE "T" READ ONLY'
        assert params == ()

    def test_row_movement_below_9i_raises(self):
        d8 = OracleDialect(version=(8, 1, 0))
        alter = AlterTableStatement(
            d8, Table(d8, "t"), action=OracleRowMovementAction(d8, enable=True)
        )
        with pytest.raises(UnsupportedFeatureError, match="ROW MOVEMENT"):
            alter.to_sql()

    def test_at_10g_all_work(self):
        d10 = OracleDialect(version=(10, 0, 0))
        cases = [
            (OracleSetUnusedColumnsAction(d10, ["c1"]), 'ALTER TABLE "T" SET UNUSED ("C1")'),
            (OracleDropUnusedColumnsAction(d10), 'ALTER TABLE "T" DROP UNUSED COLUMNS'),
            (OracleMoveTableAction(d10), 'ALTER TABLE "T" MOVE'),
            (OracleShrinkSpaceAction(d10, cascade=True), 'ALTER TABLE "T" SHRINK SPACE CASCADE'),
            (OracleRowMovementAction(d10, disable=True), 'ALTER TABLE "T" DISABLE ROW MOVEMENT'),
        ]
        for action, expected in cases:
            alter = AlterTableStatement(d10, Table(d10, "t"), action=action)
            assert alter.to_sql()[0] == expected


class TestOracleMoveTableActionExtended:
    def test_move_tablespace(self, dialect):
        alter = AlterTableStatement(
            dialect, Table(dialect, "t"), action=OracleMoveTableAction(dialect, tablespace_name="users")
        )
        sql, params = alter.to_sql()
        assert sql == 'ALTER TABLE "T" MOVE TABLESPACE "USERS"'
        assert params == ()

    def test_move_online_tablespace(self):
        d12 = OracleDialect(version=(12, 2, 0))
        alter = AlterTableStatement(
            d12, Table(d12, "t"), action=OracleMoveTableAction(d12, online=True, tablespace_name="users")
        )
        sql, params = alter.to_sql()
        assert sql == 'ALTER TABLE "T" MOVE ONLINE TABLESPACE "USERS"'
        assert params == ()

    def test_move_online_below_12_2_raises(self):
        d121 = OracleDialect(version=(12, 1, 0))
        alter = AlterTableStatement(
            d121, Table(d121, "t"), action=OracleMoveTableAction(d121, online=True)
        )
        with pytest.raises(UnsupportedFeatureError, match="MOVE ONLINE"):
            alter.to_sql()

    def test_move_tablespace_name_validation(self, dialect):
        with pytest.raises(ValueError, match="tablespace_name"):
            OracleMoveTableAction(dialect, tablespace_name="")


class TestOracleModifyColumnVisibilityAction:
    def test_modify_column_invisible(self):
        d12 = OracleDialect(version=(12, 1, 0))
        alter = AlterTableStatement(
            d12, Table(d12, "t"), action=OracleModifyColumnVisibilityAction(d12, "c1", visible=False)
        )
        sql, params = alter.to_sql()
        assert sql == 'ALTER TABLE "T" MODIFY ("C1" INVISIBLE)'
        assert params == ()

    def test_modify_column_visible(self):
        d12 = OracleDialect(version=(12, 1, 0))
        alter = AlterTableStatement(
            d12, Table(d12, "t"), action=OracleModifyColumnVisibilityAction(d12, "c1", visible=True)
        )
        sql, params = alter.to_sql()
        assert sql == 'ALTER TABLE "T" MODIFY ("C1" VISIBLE)'
        assert params == ()

    def test_modify_column_visibility_version_gate(self):
        d11 = OracleDialect(version=(11, 2, 0))
        alter = AlterTableStatement(
            d11, Table(d11, "t"), action=OracleModifyColumnVisibilityAction(d11, "c1", visible=False)
        )
        with pytest.raises(UnsupportedFeatureError, match="visibility"):
            alter.to_sql()

    def test_modify_column_visibility_name_validation(self):
        d12 = OracleDialect(version=(12, 1, 0))
        with pytest.raises(ValueError, match="column_name"):
            OracleModifyColumnVisibilityAction(d12, "", visible=False)


class TestOracleModifyDefaultAttributesAction:
    def test_modify_default_attributes_tablespace(self, dialect):
        alter = AlterTableStatement(
            dialect,
            Table(dialect, "t"),
            action=OracleModifyDefaultAttributesAction(dialect, tablespace_name="users"),
        )
        sql, params = alter.to_sql()
        assert sql == 'ALTER TABLE "T" MODIFY DEFAULT ATTRIBUTES TABLESPACE "USERS"'
        assert params == ()

    def test_modify_default_attributes_for_partition_tablespace(self, dialect):
        alter = AlterTableStatement(
            dialect,
            Table(dialect, "t"),
            action=OracleModifyDefaultAttributesAction(
                dialect, tablespace_name="users", partition_name="p1"
            ),
        )
        sql, params = alter.to_sql()
        assert sql == (
            'ALTER TABLE "T" MODIFY DEFAULT ATTRIBUTES FOR PARTITION "P1" '
            'TABLESPACE "USERS"'
        )
        assert params == ()

    def test_modify_default_attributes_tablespace_name_validation(self, dialect):
        with pytest.raises(ValueError, match="tablespace_name"):
            OracleModifyDefaultAttributesAction(dialect, tablespace_name="")

    def test_modify_default_attributes_partition_name_validation(self, dialect):
        with pytest.raises(ValueError, match="partition_name"):
            OracleModifyDefaultAttributesAction(
                dialect, tablespace_name="users", partition_name=" "
            )

    def test_modify_default_attributes_below_9i_raises(self):
        d8 = OracleDialect(version=(8, 1, 0))
        alter = AlterTableStatement(
            d8,
            Table(d8, "t"),
            action=OracleModifyDefaultAttributesAction(d8, tablespace_name="users"),
        )
        with pytest.raises(UnsupportedFeatureError, match="MODIFY DEFAULT ATTRIBUTES"):
            alter.to_sql()


class TestOracleModifyColumnDefaultOnNullAction:
    def test_default_on_null(self):
        d12 = OracleDialect(version=(12, 1, 0))
        alter = AlterTableStatement(
            d12,
            Table(d12, "t"),
            action=OracleModifyColumnDefaultOnNullAction(
                d12, "c1", default="x", on_null=True
            ),
        )
        sql, params = alter.to_sql()
        assert sql == "ALTER TABLE \"T\" MODIFY (\"C1\" DEFAULT ON NULL 'x')"
        assert params == ()

    def test_default_without_on_null_toggle(self):
        d12 = OracleDialect(version=(12, 1, 0))
        alter = AlterTableStatement(
            d12,
            Table(d12, "t"),
            action=OracleModifyColumnDefaultOnNullAction(
                d12, "c1", default=7, on_null=False
            ),
        )
        sql, params = alter.to_sql()
        assert sql == 'ALTER TABLE "T" MODIFY ("C1" DEFAULT 7)'
        assert params == ()

    def test_default_on_null_with_null_literal(self):
        d12 = OracleDialect(version=(12, 1, 0))
        alter = AlterTableStatement(
            d12,
            Table(d12, "t"),
            action=OracleModifyColumnDefaultOnNullAction(
                d12, "c1", default=None, on_null=True
            ),
        )
        sql, params = alter.to_sql()
        assert sql == 'ALTER TABLE "T" MODIFY ("C1" DEFAULT ON NULL NULL)'
        assert params == ()

    def test_default_on_null_version_gate(self):
        d11 = OracleDialect(version=(11, 2, 0))
        alter = AlterTableStatement(
            d11,
            Table(d11, "t"),
            action=OracleModifyColumnDefaultOnNullAction(
                d11, "c1", default=1, on_null=True
            ),
        )
        with pytest.raises(UnsupportedFeatureError, match="DEFAULT ON NULL"):
            alter.to_sql()

    def test_default_on_null_name_validation(self):
        d12 = OracleDialect(version=(12, 1, 0))
        with pytest.raises(ValueError, match="column_name"):
            OracleModifyColumnDefaultOnNullAction(d12, "", default=1, on_null=True)

    def test_default_on_null_bool_validation(self):
        d12 = OracleDialect(version=(12, 1, 0))
        with pytest.raises(ValueError, match="on_null must be a boolean"):
            OracleModifyColumnDefaultOnNullAction(d12, "c1", default=1, on_null=1)  # type: ignore[arg-type]
