# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/statements/test_merge_statement.py
"""Tests for Oracle's typed MERGE formatter.

Oracle's grammar differs from the portable SQL:2008 shape: a branch condition
is a trailing ``WHERE`` (after ``UPDATE SET``, ``DELETE`` or the INSERT's
``VALUES``), there is no ``BY SOURCE`` branch and no ``DO NOTHING`` action.
The tests are pure construction -- no database connection.
"""

import pytest

from rhosocial.activerecord.backend.dialect import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression import (
    Column,
    ComparisonPredicate,
    MergeAction,
    MergeActionType,
    MergeStatement,
    Parameter,
)
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.sources import NamedRelationRef
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.mixins.dml import OracleDMLOperationMixin


@pytest.fixture
def dialect():
    return OracleDialect(version=(19, 0, 0))


class TestOracleMergeCapabilities:
    def test_typed_formatter_resolves_to_the_oracle_mixin(self, dialect):
        assert type(dialect).format_merge_statement == OracleDMLOperationMixin.format_merge_statement

    def test_merge_is_declared_and_the_optional_parts_are_not(self, dialect):
        assert dialect.supports_merge_statement() is True
        assert dialect.supports_upsert() is True
        assert dialect.supports_merge_do_nothing() is False
        assert dialect.supports_merge_when_not_matched_by_source() is False


class TestOracleMergeRendering:
    def test_matched_update(self, dialect):
        expression = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src"), alias="s"),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "s")
            ),
            when_matched=[
                MergeAction(
                    dialect,
                    MergeActionType.UPDATE,
                    assignments={"name": Column(dialect, "name", "s")},
                )
            ],
        )
        sql, params = expression.to_sql()
        assert sql == (
            'MERGE INTO "TGT" USING "SRC" "S" ON ("TGT"."ID" = "S"."ID") '
            'WHEN MATCHED THEN UPDATE SET "NAME" = "S"."NAME"'
        )
        assert params == ()

    def test_matched_update_with_a_trailing_where(self, dialect):
        action = MergeAction(
            dialect,
            MergeActionType.UPDATE,
            assignments={"name": Column(dialect, "name", "s")},
            condition=ComparisonPredicate(
                dialect, ">", Column(dialect, "qty", "tgt"), Parameter(dialect, 0)
            ),
        )
        expression = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src"), alias="s"),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "s")
            ),
            when_matched=[action],
        )
        sql, params = expression.to_sql()
        assert sql == (
            'MERGE INTO "TGT" USING "SRC" "S" ON ("TGT"."ID" = "S"."ID") '
            'WHEN MATCHED THEN UPDATE SET "NAME" = "S"."NAME" '
            'WHERE "TGT"."QTY" > ?'
        )
        assert params == (0,)

    def test_matched_delete_with_a_trailing_where(self, dialect):
        update = MergeAction(
            dialect,
            MergeActionType.UPDATE,
            assignments={"name": Column(dialect, "name", "s")},
        )
        delete = MergeAction(
            dialect,
            MergeActionType.DELETE,
            condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "flag", "tgt"), Parameter(dialect, 1)
            ),
        )
        expression = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src"), alias="s"),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "s")
            ),
            when_matched=[update, delete],
        )
        sql, params = expression.to_sql()
        assert sql == (
            'MERGE INTO "TGT" USING "SRC" "S" ON ("TGT"."ID" = "S"."ID") '
            'WHEN MATCHED THEN UPDATE SET "NAME" = "S"."NAME" '
            'DELETE WHERE "TGT"."FLAG" = ?'
        )
        assert params == (1,)

    def test_update_and_delete_share_one_matched_clause(self, dialect):
        expression = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src"), alias="s"),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "s")
            ),
            when_matched=[
                MergeAction(
                    dialect,
                    MergeActionType.UPDATE,
                    assignments={"name": Column(dialect, "name", "s")},
                ),
                MergeAction(
                    dialect,
                    MergeActionType.DELETE,
                    condition=ComparisonPredicate(
                        dialect, "=", Column(dialect, "flag", "tgt"), Parameter(dialect, 1)
                    ),
                ),
            ],
        )
        sql, params = expression.to_sql()
        assert sql == (
            'MERGE INTO "TGT" USING "SRC" "S" ON ("TGT"."ID" = "S"."ID") '
            'WHEN MATCHED THEN UPDATE SET "NAME" = "S"."NAME" '
            'DELETE WHERE "TGT"."FLAG" = ?'
        )
        assert params == (1,)

    def test_not_matched_insert(self, dialect):
        expression = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src"), alias="s"),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "s")
            ),
            when_not_matched=[
                MergeAction(
                    dialect,
                    MergeActionType.INSERT,
                    assignments={
                        "id": Column(dialect, "id", "s"),
                        "name": Column(dialect, "name", "s"),
                    },
                )
            ],
        )
        sql, params = expression.to_sql()
        assert sql == (
            'MERGE INTO "TGT" USING "SRC" "S" ON ("TGT"."ID" = "S"."ID") '
            'WHEN NOT MATCHED THEN INSERT ("ID", "NAME") VALUES ("S"."ID", "S"."NAME")'
        )
        assert params == ()

    def test_not_matched_insert_with_a_trailing_where(self, dialect):
        action = MergeAction(
            dialect,
            MergeActionType.INSERT,
            assignments={"id": Column(dialect, "id", "s")},
            condition=ComparisonPredicate(
                dialect, ">", Column(dialect, "qty", "s"), Parameter(dialect, 0)
            ),
        )
        expression = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src"), alias="s"),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "s")
            ),
            when_not_matched=[action],
        )
        sql, params = expression.to_sql()
        assert sql == (
            'MERGE INTO "TGT" USING "SRC" "S" ON ("TGT"."ID" = "S"."ID") '
            'WHEN NOT MATCHED THEN INSERT ("ID") VALUES ("S"."ID") WHERE "S"."QTY" > ?'
        )
        assert params == (0,)


class TestOracleMergeRefusals:
    def test_do_nothing_is_refused(self, dialect):
        expression = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src"), alias="s"),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "s")
            ),
            when_matched=[MergeAction(dialect, MergeActionType.DO_NOTHING)],
        )
        with pytest.raises(UnsupportedFeatureError, match="no DO NOTHING action"):
            expression.to_sql()

    def test_by_source_is_refused(self, dialect):
        expression = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src"), alias="s"),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "s")
            ),
            when_not_matched_by_source=[MergeAction(dialect, MergeActionType.DELETE)],
        )
        with pytest.raises(UnsupportedFeatureError, match="no WHEN NOT MATCHED BY SOURCE"):
            expression.to_sql()

    def test_matched_insert_is_refused(self, dialect):
        expression = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src"), alias="s"),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "s")
            ),
            when_matched=[
                MergeAction(
                    dialect,
                    MergeActionType.INSERT,
                    assignments={"id": Column(dialect, "id", "s")},
                )
            ],
        )
        with pytest.raises(UnsupportedFeatureError, match="WHEN MATCHED branch accepts only"):
            expression.to_sql()

    def test_not_matched_update_is_refused(self, dialect):
        expression = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src"), alias="s"),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "s")
            ),
            when_not_matched=[
                MergeAction(
                    dialect,
                    MergeActionType.UPDATE,
                    assignments={"name": Column(dialect, "name", "s")},
                )
            ],
        )
        with pytest.raises(UnsupportedFeatureError, match="WHEN NOT MATCHED branch accepts only"):
            expression.to_sql()

    def test_not_matched_delete_is_refused(self, dialect):
        expression = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src"), alias="s"),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "s")
            ),
            when_not_matched=[MergeAction(dialect, MergeActionType.DELETE)],
        )
        with pytest.raises(UnsupportedFeatureError, match="WHEN NOT MATCHED branch accepts only"):
            expression.to_sql()

    def test_matched_delete_alone_is_refused(self, dialect):
        expression = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src"), alias="s"),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "s")
            ),
            when_matched=[
                MergeAction(
                    dialect,
                    MergeActionType.DELETE,
                    condition=ComparisonPredicate(
                        dialect, "=", Column(dialect, "flag", "tgt"), Parameter(dialect, 1)
                    ),
                )
            ],
        )
        with pytest.raises(UnsupportedFeatureError, match="DELETE WHERE tail on the UPDATE clause"):
            expression.to_sql()

    def test_delete_without_a_condition_is_refused(self, dialect):
        expression = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src"), alias="s"),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "s")
            ),
            when_matched=[
                MergeAction(
                    dialect,
                    MergeActionType.UPDATE,
                    assignments={"name": Column(dialect, "name", "s")},
                ),
                MergeAction(dialect, MergeActionType.DELETE),
            ],
        )
        with pytest.raises(UnsupportedFeatureError, match="DELETE without WHERE"):
            expression.to_sql()

    def test_two_matched_deletes_are_refused(self, dialect):
        condition = ComparisonPredicate(
            dialect, "=", Column(dialect, "flag", "tgt"), Parameter(dialect, 1)
        )
        expression = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src"), alias="s"),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "s")
            ),
            when_matched=[
                MergeAction(
                    dialect,
                    MergeActionType.UPDATE,
                    assignments={"name": Column(dialect, "name", "s")},
                ),
                MergeAction(dialect, MergeActionType.DELETE, condition=condition),
                MergeAction(dialect, MergeActionType.DELETE, condition=condition),
            ],
        )
        with pytest.raises(UnsupportedFeatureError, match="multiple matched DELETE"):
            expression.to_sql()

    def test_a_values_source_is_refused(self, dialect):
        from rhosocial.activerecord.backend.expression import ValuesExpression

        statement = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=ValuesExpression(dialect, [(1,)], "src", ["id"]),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "src")
            ),
            when_not_matched=[
                MergeAction(
                    dialect,
                    MergeActionType.INSERT,
                    assignments={"id": Column(dialect, "id", "s")},
                )
            ],
        )
        with pytest.raises(UnsupportedFeatureError, match="USING accepts a table"):
            statement.to_sql()

    def test_update_without_assignments_is_refused(self, dialect):
        expression = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src"), alias="s"),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "s")
            ),
            when_matched=[MergeAction(dialect, MergeActionType.UPDATE)],
        )
        with pytest.raises(ValueError, match="requires at least one assignment"):
            expression.to_sql()

    def test_default_insert_values_are_refused(self, dialect):
        expression = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src"), alias="s"),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "s")
            ),
            when_not_matched=[MergeAction(dialect, MergeActionType.INSERT)],
        )
        with pytest.raises(UnsupportedFeatureError, match="explicit INSERT column list"):
            expression.to_sql()

    def test_a_merge_needs_at_least_one_branch(self, dialect):
        expression = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src"), alias="s"),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "s")
            ),
        )
        with pytest.raises(ValueError, match="at least one WHEN MATCHED"):
            expression.to_sql()
