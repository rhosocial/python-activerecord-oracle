# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/statements/test_oracle_merge_enhancements.py
"""Tests for Oracle's MERGE extensions.

Covers the typed ``OracleMergeStatement`` tail -- ``LOG ERRORS INTO <table>``
and ``REJECT LIMIT {n | UNLIMITED}`` (10g+) -- and the typed conditional
DELETE branch. The error-logging target is a Table object; the limit is an
integer or the statement's ``UNLIMITED`` sentinel. Pure construction -- no
database.
"""

import pytest

from rhosocial.activerecord.backend.dialect import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression import (
    Column,
    ComparisonPredicate,
    MergeAction,
    MergeActionType,
    Parameter,
)
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.sources import NamedRelationRef
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.expression.statements.merge import (
    OracleMergeStatement,
)


@pytest.fixture
def dialect():
    return OracleDialect(version=(19, 0, 0))


def _merge(dialect, *, matched=(), not_matched=(), **tail):
    return OracleMergeStatement(
        dialect,
        Table(dialect, "tgt"),
        NamedRelationRef(dialect, Table(dialect, "src"), alias="s"),
        ComparisonPredicate(
            dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "s")
        ),
        when_matched=list(matched),
        when_not_matched=list(not_matched),
        **tail,
    )


def _update(dialect, **assignments):
    return MergeAction(
        dialect,
        MergeActionType.UPDATE,
        assignments={col: Column(dialect, col, "s") for col in assignments},
    )


def _insert(dialect, **assignments):
    return MergeAction(
        dialect,
        MergeActionType.INSERT,
        assignments={col: Column(dialect, col, "s") for col in assignments},
    )


class TestOracleMergeCapabilities:
    def test_supports_merge(self, dialect):
        assert dialect.supports_merge_statement() is True

    def test_the_string_builder_is_gone(self, dialect):
        assert not hasattr(dialect, "build_merge_statement")


class TestOracleMergeEnhancements:
    def test_basic_merge(self, dialect):
        sql, params = _merge(
            dialect,
            matched=[_update(dialect, name=True)],
            not_matched=[_insert(dialect, id=True, name=True)],
        ).to_sql()
        assert sql == (
            'MERGE INTO "TGT" USING "SRC" "S" ON ("TGT"."ID" = "S"."ID") '
            'WHEN MATCHED THEN UPDATE SET "NAME" = "S"."NAME" '
            'WHEN NOT MATCHED THEN INSERT ("ID", "NAME") VALUES ("S"."ID", "S"."NAME")'
        )
        assert params == ()

    def test_conditional_delete_is_a_trailing_where(self, dialect):
        action = MergeAction(
            dialect,
            MergeActionType.DELETE,
            condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "flag", "s"), Parameter(dialect, 1)
            ),
        )
        sql, params = _merge(
            dialect,
            matched=[_update(dialect, name=True), action],
            not_matched=[_insert(dialect, id=True, name=True)],
        ).to_sql()
        assert sql == (
            'MERGE INTO "TGT" USING "SRC" "S" ON ("TGT"."ID" = "S"."ID") '
            'WHEN MATCHED THEN UPDATE SET "NAME" = "S"."NAME" '
            'WHEN MATCHED THEN DELETE WHERE "S"."FLAG" = ? '
            'WHEN NOT MATCHED THEN INSERT ("ID", "NAME") VALUES ("S"."ID", "S"."NAME")'
        )
        assert params == (1,)

    def test_log_errors_into(self, dialect):
        sql, params = _merge(
            dialect,
            matched=[_update(dialect, name=True)],
            not_matched=[_insert(dialect, id=True, name=True)],
            error_log_into=Table(dialect, "err$_tgt"),
        ).to_sql()
        assert sql.endswith('LOG ERRORS INTO "ERR$_TGT"')
        assert params == ()

    def test_log_errors_with_reject_limit(self, dialect):
        sql, params = _merge(
            dialect,
            matched=[_update(dialect, name=True)],
            error_log_into=Table(dialect, "err$_tgt"),
            reject_limit=25,
        ).to_sql()
        assert sql.endswith('LOG ERRORS INTO "ERR$_TGT" REJECT LIMIT 25')
        assert params == ()

    def test_log_errors_with_unlimited(self, dialect):
        sql, params = _merge(
            dialect,
            matched=[_update(dialect, name=True)],
            error_log_into=Table(dialect, "err$_tgt"),
            reject_limit=OracleMergeStatement.UNLIMITED,
        ).to_sql()
        assert sql.endswith('LOG ERRORS INTO "ERR$_TGT" REJECT LIMIT UNLIMITED')
        assert params == ()


class TestOracleMergeVersionBoundary:
    def test_error_logging_below_10g_raises(self):
        d9 = OracleDialect(version=(9, 2, 0))
        with pytest.raises(UnsupportedFeatureError, match="LOG ERRORS INTO"):
            _merge(
                d9,
                matched=[_update(d9, name=True)],
                error_log_into=Table(d9, "err$_tgt"),
            ).to_sql()

    def test_at_10g_works(self):
        d10 = OracleDialect(version=(10, 0, 0))
        sql, _ = _merge(
            d10,
            matched=[_update(d10, name=True)],
            error_log_into=Table(d10, "err$_tgt"),
            reject_limit=25,
        ).to_sql()
        assert 'LOG ERRORS INTO "ERR$_TGT" REJECT LIMIT 25' in sql


class TestOracleMergeTailTyping:
    def test_error_logging_table_must_be_a_table(self, dialect):
        with pytest.raises(TypeError, match="must be a Table"):
            OracleMergeStatement(
                dialect,
                Table(dialect, "tgt"),
                NamedRelationRef(dialect, Table(dialect, "src")),
                ComparisonPredicate(
                    dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "src")
                ),
                error_log_into="err$_tgt",
            )

    def test_a_limit_requires_an_error_log(self, dialect):
        with pytest.raises(ValueError, match="requires error_log_into"):
            OracleMergeStatement(
                dialect,
                Table(dialect, "tgt"),
                NamedRelationRef(dialect, Table(dialect, "src")),
                ComparisonPredicate(
                    dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "src")
                ),
                reject_limit=10,
            )

    def test_a_limit_below_unlimited_is_rejected(self, dialect):
        with pytest.raises(ValueError, match="below -1"):
            OracleMergeStatement(
                dialect,
                Table(dialect, "tgt"),
                NamedRelationRef(dialect, Table(dialect, "src")),
                ComparisonPredicate(
                    dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "src")
                ),
                error_log_into=Table(dialect, "err$_tgt"),
                reject_limit=-2,
            )
