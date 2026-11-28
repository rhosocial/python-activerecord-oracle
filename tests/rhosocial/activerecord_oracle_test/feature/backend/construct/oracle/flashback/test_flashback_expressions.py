# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/oracle/flashback/test_flashback_expressions.py
"""Tests for Oracle FLASHBACK family expressions.

Covers the ``AS OF`` / ``VERSIONS BETWEEN`` flashback query clauses, their
attachment to a table reference via an ``OracleNamedRelationRef`` carrying a
``flashback`` clause,
the ``FLASHBACK TABLE`` statement (TO BEFORE DROP / TO SCN / TO TIMESTAMP,
RENAME TO, ENABLE/DISABLE TRIGGERS), and the ``PURGE`` statement, plus the
``(10, 0, 0)`` version boundary.

Pure-construction tests: no database connection is required.
"""

import pytest

from rhosocial.activerecord.backend.dialect import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression.value_types.parameter import Parameter
from rhosocial.activerecord.backend.expression.objects import Index, Table
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.expression import (
    OracleAsOfClause,
    OracleAsOfMode,
    OracleFlashbackTableStatement,
    OracleNamedRelationRef,
    OraclePurgeStatement,
    OraclePurgeObjectType,
    OracleTable,
    OracleVersionsBetweenClause,
    OracleVersionsBetweenMode,
)


@pytest.fixture
def dialect():
    return OracleDialect(version=(19, 0, 0))


class TestOracleFlashbackCapabilities:
    def test_supports_flashback(self, dialect):
        assert dialect.supports_flashback_query() is True
        assert dialect.supports_flashback_table() is True
        assert dialect.supports_purge() is True


class TestOracleAsOfClause:
    def test_as_of_timestamp_raw_fragment(self, dialect):
        expr = OracleAsOfClause(
            dialect,
            OracleAsOfMode.TIMESTAMP,
            "(SYSTIMESTAMP - INTERVAL '1' DAY)",
        )
        sql, params = expr.to_sql()
        assert sql == "AS OF TIMESTAMP (SYSTIMESTAMP - INTERVAL '1' DAY)"
        assert params == ()

    def test_as_of_scn(self, dialect):
        expr = OracleAsOfClause(dialect, OracleAsOfMode.SCN, "1234567")
        sql, params = expr.to_sql()
        assert sql == "AS OF SCN 1234567"
        assert params == ()

    def test_as_of_timestamp_expression(self, dialect):
        expr = OracleAsOfClause(
            dialect, OracleAsOfMode.TIMESTAMP, Parameter(dialect, "2026-01-01")
        )
        sql, params = expr.to_sql()
        assert sql == "AS OF TIMESTAMP ?"
        assert params == ("2026-01-01",)

    def test_attached_to_table_reference(self, dialect):
        as_of = OracleAsOfClause(
            dialect, OracleAsOfMode.TIMESTAMP, "(SYSTIMESTAMP - INTERVAL '1' DAY)"
        )
        ref = OracleNamedRelationRef(dialect, OracleTable(dialect, "t"), flashback=as_of)
        sql, params = ref.to_sql()
        assert sql == '"T" AS OF TIMESTAMP (SYSTIMESTAMP - INTERVAL \'1\' DAY)'
        assert params == ()

    def test_attached_with_alias(self, dialect):
        as_of = OracleAsOfClause(dialect, OracleAsOfMode.SCN, "100")
        ref = OracleNamedRelationRef(
            dialect, OracleTable(dialect, "t"), alias="x", flashback=as_of
        )
        sql, params = ref.to_sql()
        # The flashback clause is a clause on the statement, so it lands
        # between the name and the alias. The alias itself is written bare:
        # Oracle allows ``AS`` for a column alias and rejects it for a row
        # source's (``FROM t AS x`` is ORA-00933), so the separator is the
        # dialect's ``source_alias_separator`` -- a space here.
        assert sql == '"T" AS OF SCN 100 "X"'
        assert params == ()

    def test_schema_qualified_with_flashback(self, dialect):
        as_of = OracleAsOfClause(dialect, OracleAsOfMode.SCN, "100")
        ref = OracleNamedRelationRef(
            dialect, OracleTable(dialect, "t", schema_name="scott"), flashback=as_of
        )
        sql, params = ref.to_sql()
        assert sql == '"SCOTT"."T" AS OF SCN 100'
        assert params == ()

    def test_invalid_mode_rejected(self, dialect):
        with pytest.raises(ValueError, match="unsupported AS OF mode"):
            OracleAsOfClause(dialect, "SOMETHING ELSE", "x")


class TestOracleVersionsBetweenClause:
    def test_versions_between_timestamp(self, dialect):
        expr = OracleVersionsBetweenClause(
            dialect,
            OracleVersionsBetweenMode.TIMESTAMP,
            "TIMESTAMP '2026-01-01 00:00:00'",
            "SYSTIMESTAMP",
        )
        sql, params = expr.to_sql()
        assert sql == (
            "VERSIONS BETWEEN TIMESTAMP TIMESTAMP '2026-01-01 00:00:00' AND SYSTIMESTAMP"
        )
        assert params == ()

    def test_versions_between_scn(self, dialect):
        expr = OracleVersionsBetweenClause(
            dialect, OracleVersionsBetweenMode.SCN, "100", "200"
        )
        sql, params = expr.to_sql()
        assert sql == "VERSIONS BETWEEN SCN 100 AND 200"
        assert params == ()

    def test_attached_to_table_reference(self, dialect):
        versions = OracleVersionsBetweenClause(
            dialect, OracleVersionsBetweenMode.SCN, "100", "200"
        )
        ref = OracleNamedRelationRef(dialect, OracleTable(dialect, "t"), flashback=versions)
        sql, params = ref.to_sql()
        assert sql == '"T" VERSIONS BETWEEN SCN 100 AND 200'
        assert params == ()

    def test_expression_bounds_bind_params(self, dialect):
        expr = OracleVersionsBetweenClause(
            dialect,
            OracleVersionsBetweenMode.TIMESTAMP,
            Parameter(dialect, "a"),
            Parameter(dialect, "b"),
        )
        sql, params = expr.to_sql()
        assert sql == "VERSIONS BETWEEN TIMESTAMP ? AND ?"
        assert params == ("a", "b")

    def test_invalid_mode_rejected(self, dialect):
        with pytest.raises(ValueError, match="unsupported VERSIONS BETWEEN mode"):
            OracleVersionsBetweenClause(dialect, "SOMETHING ELSE", "1", "2")


class TestOracleFlashbackTableExpression:
    def test_to_before_drop(self, dialect):
        expr = OracleFlashbackTableStatement(dialect, Table(dialect, "t"), to_before_drop=True)
        sql, params = expr.to_sql()
        assert sql == 'FLASHBACK TABLE "T" TO BEFORE DROP'
        assert params == ()

    def test_to_before_drop_rename_to(self, dialect):
        expr = OracleFlashbackTableStatement(
            dialect, Table(dialect, "t"), to_before_drop=True, rename_to="t2"
        )
        sql, params = expr.to_sql()
        assert sql == 'FLASHBACK TABLE "T" TO BEFORE DROP RENAME TO "T2"'
        assert params == ()

    def test_to_scn(self, dialect):
        expr = OracleFlashbackTableStatement(dialect, Table(dialect, "t"), to_scn=1234567)
        sql, params = expr.to_sql()
        assert sql == 'FLASHBACK TABLE "T" TO SCN 1234567'
        assert params == ()

    def test_to_timestamp(self, dialect):
        expr = OracleFlashbackTableStatement(
            dialect, Table(dialect, "t"), to_timestamp="TIMESTAMP '2026-01-01 00:00:00'"
        )
        sql, params = expr.to_sql()
        assert sql == 'FLASHBACK TABLE "T" TO TIMESTAMP TIMESTAMP \'2026-01-01 00:00:00\''
        assert params == ()

    def test_enable_triggers(self, dialect):
        expr = OracleFlashbackTableStatement(
            dialect, Table(dialect, "t"), to_before_drop=True, enable_triggers=True
        )
        sql, params = expr.to_sql()
        assert sql == 'FLASHBACK TABLE "T" TO BEFORE DROP ENABLE TRIGGERS'
        assert params == ()

    def test_disable_triggers(self, dialect):
        expr = OracleFlashbackTableStatement(
            dialect, Table(dialect, "t"), to_timestamp="SYSTIMESTAMP", disable_triggers=True
        )
        sql, params = expr.to_sql()
        assert sql == 'FLASHBACK TABLE "T" TO TIMESTAMP SYSTIMESTAMP DISABLE TRIGGERS'
        assert params == ()

    def test_identifier_upper_cased(self, dialect):
        expr = OracleFlashbackTableStatement(dialect, Table(dialect, "My_Table"), to_before_drop=True)
        sql, params = expr.to_sql()
        assert sql == 'FLASHBACK TABLE "MY_TABLE" TO BEFORE DROP'
        assert params == ()

    def test_no_target_rejected(self, dialect):
        with pytest.raises(ValueError, match="exactly one of to_scn, to_timestamp or to_before_drop"):
            OracleFlashbackTableStatement(dialect, Table(dialect, "t"))

    def test_multiple_targets_rejected(self, dialect):
        with pytest.raises(ValueError, match="exactly one of to_scn, to_timestamp or to_before_drop"):
            OracleFlashbackTableStatement(dialect, Table(dialect, "t"), to_scn=1, to_before_drop=True)

    def test_rename_without_before_drop_rejected(self, dialect):
        with pytest.raises(ValueError, match="rename_to requires to_before_drop"):
            OracleFlashbackTableStatement(dialect, Table(dialect, "t"), to_scn=1, rename_to="t2")

    def test_triggers_mutually_exclusive_rejected(self, dialect):
        with pytest.raises(ValueError, match="mutually exclusive"):
            OracleFlashbackTableStatement(
                dialect, Table(dialect, "t"), to_before_drop=True,
                enable_triggers=True, disable_triggers=True,
            )

    def test_empty_table_name_rejected(self, dialect):
        """The table is an object, so its own construction rejects the name."""
        with pytest.raises(ValueError, match="name must be a non-empty string"):
            OracleFlashbackTableStatement(dialect, Table(dialect, "  "), to_before_drop=True)

    def test_table_object_required(self, dialect):
        with pytest.raises(TypeError, match="table must be a Table"):
            OracleFlashbackTableStatement(dialect, "t", to_before_drop=True)


class TestOraclePurgeExpression:
    def test_purge_table(self, dialect):
        expr = OraclePurgeStatement(
            dialect, OraclePurgeObjectType.TABLE, Table(dialect, "t")
        )
        sql, params = expr.to_sql()
        assert sql == 'PURGE TABLE "T"'
        assert params == ()

    def test_purge_index(self, dialect):
        expr = OraclePurgeStatement(
            dialect, OraclePurgeObjectType.INDEX, Index(dialect, "idx_t")
        )
        sql, params = expr.to_sql()
        assert sql == 'PURGE INDEX "IDX_T"'
        assert params == ()

    def test_purge_recyclebin(self, dialect):
        expr = OraclePurgeStatement(dialect, OraclePurgeObjectType.RECYCLEBIN)
        sql, params = expr.to_sql()
        assert sql == "PURGE RECYCLEBIN"
        assert params == ()

    def test_recyclebin_with_target_rejected(self, dialect):
        with pytest.raises(ValueError, match="RECYCLEBIN purge does not take a target object"):
            OraclePurgeStatement(
                dialect, OraclePurgeObjectType.RECYCLEBIN, Table(dialect, "t")
            )

    def test_table_without_target_rejected(self, dialect):
        with pytest.raises(TypeError, match="target must be a Table"):
            OraclePurgeStatement(dialect, OraclePurgeObjectType.TABLE)

    def test_target_kind_must_match_the_keyword(self, dialect):
        """PURGE TABLE cannot name an index: the statement would purge the wrong object."""
        with pytest.raises(TypeError, match="target must be a Table"):
            OraclePurgeStatement(
                dialect, OraclePurgeObjectType.TABLE, Index(dialect, "idx_t")
            )

    def test_invalid_object_type_rejected(self, dialect):
        with pytest.raises(ValueError, match="unsupported PURGE object type"):
            OraclePurgeStatement(dialect, "NOT A TYPE", Table(dialect, "t"))


class TestOracleFlashbackVersionBoundary:
    def test_as_of_below_10g_raises(self):
        d9 = OracleDialect(version=(9, 2, 0))
        expr = OracleAsOfClause(d9, OracleAsOfMode.TIMESTAMP, "SYSTIMESTAMP")
        with pytest.raises(UnsupportedFeatureError, match="AS OF"):
            expr.to_sql()

    def test_versions_below_10g_raises(self):
        d9 = OracleDialect(version=(9, 2, 0))
        expr = OracleVersionsBetweenClause(d9, OracleVersionsBetweenMode.SCN, "1", "2")
        with pytest.raises(UnsupportedFeatureError, match="VERSIONS BETWEEN"):
            expr.to_sql()

    def test_flashback_table_below_10g_raises(self):
        d9 = OracleDialect(version=(9, 2, 0))
        expr = OracleFlashbackTableStatement(d9, Table(d9, "t"), to_before_drop=True)
        with pytest.raises(UnsupportedFeatureError, match="FLASHBACK TABLE"):
            expr.to_sql()

    def test_purge_below_10g_raises(self):
        d9 = OracleDialect(version=(9, 2, 0))
        expr = OraclePurgeStatement(
            d9, OraclePurgeObjectType.TABLE, Table(d9, "t")
        )
        with pytest.raises(UnsupportedFeatureError, match="PURGE"):
            expr.to_sql()

    def test_at_10g_works(self):
        d10 = OracleDialect(version=(10, 0, 0))
        assert OracleAsOfClause(d10, OracleAsOfMode.SCN, "1").to_sql()[0] == "AS OF SCN 1"
        assert OracleFlashbackTableStatement(
            d10, Table(d10, "t"), to_before_drop=True
        ).to_sql()[0] == 'FLASHBACK TABLE "T" TO BEFORE DROP'
        assert OraclePurgeStatement(
            d10, OraclePurgeObjectType.RECYCLEBIN
        ).to_sql()[0] == "PURGE RECYCLEBIN"
