# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/ddl/test_alter_table_suggestion.py
"""Oracle ALTER TABLE suggestions: the complete VALUED chain.

Every satisfying answer carries one expression per step.  A column change
becomes one ``MODIFY`` statement per changed property; unchanged properties
are never re-stated (an unchanged ``NOT NULL`` raises ORA-01442).  A change
Oracle cannot express in place is refused, not applied half-way.

Pure-construction tests: no database connection is required.
"""

import pytest

from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements import (
    ColumnCommentClause,
    ColumnConstraint,
    ColumnDefaultConstraint,
    ColumnDefinition,
    ColumnNotNullConstraint,
    IndexDefinition,
)
from rhosocial.activerecord.backend.expression.types import IntegerType, VarCharType
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.suggestion import (
    AlterStepRole,
    AlterTableRequest,
    ChangePointFallback,
    ColumnChangeShape,
    CommentChangeShape,
    CommentTarget,
    IndexChangeShape,
    SequenceChangeShape,
    SuggestionAnswerStatus,
    SuggestionValueState,
    TableObjectOperation,
)


@pytest.fixture
def dialect():
    return OracleDialect(version=(19, 0, 0))


@pytest.fixture
def table(dialect):
    return Table(dialect, "t")


def _column(dialect, name, data_type, *, not_null=False, default=None, comment=None):
    constraints = []
    if not_null:
        constraints.append(ColumnConstraint(dialect, branch=ColumnNotNullConstraint(dialect)))
    if default is not None:
        constraints.append(ColumnConstraint(dialect, branch=ColumnDefaultConstraint(dialect, default)))
    return ColumnDefinition(
        dialect,
        name,
        data_type,
        constraints=constraints,
        comment=ColumnCommentClause(dialect, comment) if comment is not None else None,
    )


def _sql(answer):
    return tuple(statement.to_sql()[0] for statement in answer.statements)


def _assert_valued(answer):
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.VALUED
    assert answer.statements
    assert len(answer.statements) == len(answer.steps)
    assert answer.ordered


class TestColumnPropertyChanges:
    def test_type_change_is_set_data_type(self, dialect, table):
        old = _column(dialect, "c", IntegerType(dialect), not_null=True)
        new = _column(dialect, "c", VarCharType(dialect, 20), not_null=True)
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                columns=(
                    ColumnChangeShape(
                        "c",
                        TableObjectOperation.ALTER,
                        old_declaration=old,
                        new_declaration=new,
                    ),
                ),
            )
        )
        _assert_valued(answer)
        assert answer.step_roles == (AlterStepRole.MODIFY_COLUMN,)
        assert _sql(answer) == ('ALTER TABLE "T" MODIFY ("C" VARCHAR2(20))',)

    def test_unchanged_not_null_is_not_repeated(self, dialect, table):
        """Re-stating NOT NULL on an already NOT NULL column is ORA-01442."""
        old = _column(dialect, "c", IntegerType(dialect), not_null=True)
        new = _column(dialect, "c", VarCharType(dialect, 20), not_null=True)
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                columns=(
                    ColumnChangeShape(
                        "c",
                        TableObjectOperation.ALTER,
                        old_declaration=old,
                        new_declaration=new,
                    ),
                ),
            )
        )
        assert "NOT NULL" not in _sql(answer)[0]

    def test_not_null_is_added(self, dialect, table):
        old = _column(dialect, "c", IntegerType(dialect))
        new = _column(dialect, "c", IntegerType(dialect), not_null=True)
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                columns=(
                    ColumnChangeShape(
                        "c",
                        TableObjectOperation.ALTER,
                        old_declaration=old,
                        new_declaration=new,
                    ),
                ),
            )
        )
        _assert_valued(answer)
        assert _sql(answer) == ('ALTER TABLE "T" MODIFY ("C" NOT NULL)',)

    def test_not_null_is_dropped(self, dialect, table):
        old = _column(dialect, "c", IntegerType(dialect), not_null=True)
        new = _column(dialect, "c", IntegerType(dialect))
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                columns=(
                    ColumnChangeShape(
                        "c",
                        TableObjectOperation.ALTER,
                        old_declaration=old,
                        new_declaration=new,
                    ),
                ),
            )
        )
        _assert_valued(answer)
        assert _sql(answer) == ('ALTER TABLE "T" MODIFY ("C" NULL)',)

    def test_default_is_added(self, dialect, table):
        old = _column(dialect, "c", IntegerType(dialect))
        new = _column(dialect, "c", IntegerType(dialect), default=7)
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                columns=(
                    ColumnChangeShape(
                        "c",
                        TableObjectOperation.ALTER,
                        old_declaration=old,
                        new_declaration=new,
                    ),
                ),
            )
        )
        _assert_valued(answer)
        assert _sql(answer) == ('ALTER TABLE "T" MODIFY ("C" DEFAULT 7)',)

    def test_default_is_changed(self, dialect, table):
        old = _column(dialect, "c", IntegerType(dialect), default=7)
        new = _column(dialect, "c", IntegerType(dialect), default="x")
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                columns=(
                    ColumnChangeShape(
                        "c",
                        TableObjectOperation.ALTER,
                        old_declaration=old,
                        new_declaration=new,
                    ),
                ),
            )
        )
        _assert_valued(answer)
        assert _sql(answer) == ('ALTER TABLE "T" MODIFY ("C" DEFAULT \'x\')',)

    def test_default_is_dropped(self, dialect, table):
        old = _column(dialect, "c", IntegerType(dialect), default=7)
        new = _column(dialect, "c", IntegerType(dialect))
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                columns=(
                    ColumnChangeShape(
                        "c",
                        TableObjectOperation.ALTER,
                        old_declaration=old,
                        new_declaration=new,
                    ),
                ),
            )
        )
        _assert_valued(answer)
        assert _sql(answer) == ('ALTER TABLE "T" MODIFY ("C" DEFAULT NULL)',)

    def test_each_changed_property_is_its_own_statement(self, dialect, table):
        old = _column(dialect, "c", IntegerType(dialect), not_null=True, default=1)
        new = _column(dialect, "c", VarCharType(dialect, 20), default=2)
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                columns=(
                    ColumnChangeShape(
                        "c",
                        TableObjectOperation.ALTER,
                        old_declaration=old,
                        new_declaration=new,
                    ),
                ),
            )
        )
        _assert_valued(answer)
        assert answer.step_roles == (
            AlterStepRole.MODIFY_COLUMN,
            AlterStepRole.MODIFY_COLUMN,
            AlterStepRole.MODIFY_COLUMN,
        )
        assert _sql(answer) == (
            'ALTER TABLE "T" MODIFY ("C" VARCHAR2(20))',
            'ALTER TABLE "T" MODIFY ("C" NULL)',
            'ALTER TABLE "T" MODIFY ("C" DEFAULT 2)',
        )

    def test_unchanged_declaration_is_refused(self, dialect, table):
        old = _column(dialect, "c", IntegerType(dialect), not_null=True)
        new = _column(dialect, "c", IntegerType(dialect), not_null=True)
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                columns=(
                    ColumnChangeShape(
                        "c",
                        TableObjectOperation.ALTER,
                        old_declaration=old,
                        new_declaration=new,
                    ),
                ),
            )
        )
        assert answer.status is SuggestionAnswerStatus.REFUSED
        assert answer.state is SuggestionValueState.ABSENT
        assert ChangePointFallback.MIGRATION in answer.alternatives


class TestColumnStructuralChanges:
    def test_add_column(self, dialect, table):
        declaration = _column(dialect, "x", IntegerType(dialect))
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                columns=(
                    ColumnChangeShape(
                        "x",
                        TableObjectOperation.CREATE,
                        new_declaration=declaration,
                    ),
                ),
            )
        )
        _assert_valued(answer)
        assert _sql(answer) == ('ALTER TABLE "T" ADD ("X" NUMBER(10))',)

    def test_drop_column(self, dialect, table):
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                columns=(ColumnChangeShape("legacy", TableObjectOperation.DROP),),
            )
        )
        _assert_valued(answer)
        assert _sql(answer) == ('ALTER TABLE "T" DROP COLUMN "LEGACY"',)

    def test_rename_column(self, dialect, table):
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                columns=(
                    ColumnChangeShape(
                        "legacy",
                        TableObjectOperation.RENAME,
                        new_name="current",
                    ),
                ),
            )
        )
        _assert_valued(answer)
        assert _sql(answer) == ('ALTER TABLE "T" RENAME COLUMN "LEGACY" TO "CURRENT"',)

    def test_reorder_is_refused(self, dialect, table):
        """Oracle has no in-place column reorder."""
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                columns=(
                    ColumnChangeShape(
                        "c",
                        TableObjectOperation.REORDER,
                        new_declaration=_column(dialect, "c", IntegerType(dialect)),
                    ),
                ),
            )
        )
        assert answer.status is SuggestionAnswerStatus.REFUSED
        assert answer.state is SuggestionValueState.ABSENT
        assert ChangePointFallback.MIGRATION in answer.alternatives
        assert answer.steps == ()


class TestIndexChanges:
    def test_drop_index_uses_its_own_statement(self, dialect, table):
        """ALTER TABLE has no DROP INDEX production on Oracle."""
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                indexes=(IndexChangeShape("ix_t_c", TableObjectOperation.DROP),),
            )
        )
        _assert_valued(answer)
        assert _sql(answer) == ('DROP INDEX "IX_T_C"',)

    def test_create_index(self, dialect, table):
        declaration = IndexDefinition(dialect, name="ix_t_c", columns=["c"], unique=True)
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                indexes=(
                    IndexChangeShape(
                        "ix_t_c",
                        TableObjectOperation.CREATE,
                        declaration=declaration,
                    ),
                ),
            )
        )
        _assert_valued(answer)
        assert _sql(answer) == ('CREATE UNIQUE INDEX "IX_T_C" ON "T" ("C")',)

    def test_altered_index_is_dropped_then_recreated(self, dialect, table):
        declaration = IndexDefinition(dialect, name="ix_t_c", columns=["c"])
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                indexes=(
                    IndexChangeShape(
                        "ix_t_c",
                        TableObjectOperation.ALTER,
                        declaration=declaration,
                    ),
                ),
            )
        )
        _assert_valued(answer)
        assert answer.step_roles == (
            AlterStepRole.DROP_INDEX,
            AlterStepRole.ADD_INDEX,
        )
        assert _sql(answer) == (
            'DROP INDEX "IX_T_C"',
            'CREATE INDEX "IX_T_C" ON "T" ("C")',
        )


class TestComments:
    def test_table_comment(self, dialect, table):
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                comments=(
                    CommentChangeShape(
                        CommentTarget.TABLE,
                        TableObjectOperation.ALTER,
                        new_text="orders",
                    ),
                ),
            )
        )
        _assert_valued(answer)
        assert _sql(answer) == ('COMMENT ON TABLE "T" IS \'orders\'',)

    def test_column_comment(self, dialect, table):
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                comments=(
                    CommentChangeShape(
                        CommentTarget.COLUMN,
                        TableObjectOperation.ALTER,
                        column="c",
                        new_text="the code",
                    ),
                ),
            )
        )
        _assert_valued(answer)
        assert _sql(answer) == ('COMMENT ON COLUMN "T"."C" IS \'the code\'',)

    def test_column_comment_is_cleared(self, dialect, table):
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                comments=(
                    CommentChangeShape(
                        CommentTarget.COLUMN,
                        TableObjectOperation.ALTER,
                        column="c",
                        clear=True,
                    ),
                ),
            )
        )
        _assert_valued(answer)
        assert _sql(answer) == ('COMMENT ON COLUMN "T"."C" IS NULL',)

    def test_comment_only_column_change_uses_the_comment_step(self, dialect, table):
        old = _column(dialect, "c", IntegerType(dialect), comment="old")
        new = _column(dialect, "c", IntegerType(dialect), comment="new")
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                columns=(
                    ColumnChangeShape(
                        "c",
                        TableObjectOperation.ALTER,
                        old_declaration=old,
                        new_declaration=new,
                    ),
                ),
                comments=(
                    CommentChangeShape(
                        CommentTarget.COLUMN,
                        TableObjectOperation.ALTER,
                        column="c",
                        old_text="old",
                        new_text="new",
                    ),
                ),
            )
        )
        _assert_valued(answer)
        assert answer.step_roles == (AlterStepRole.COMMENT,)
        assert _sql(answer) == ('COMMENT ON COLUMN "T"."C" IS \'new\'',)


class TestRemainingRefusals:
    def test_unnamed_sequence_has_no_payload(self, dialect, table):
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                sequences=(SequenceChangeShape(TableObjectOperation.CREATE),),
            )
        )
        assert answer.status is SuggestionAnswerStatus.REFUSED
        assert answer.state is SuggestionValueState.ABSENT
        assert ChangePointFallback.MIGRATION in answer.alternatives

    def test_named_sequence_is_valued(self, dialect, table):
        answer = dialect.suggest_alter_table(
            AlterTableRequest(
                table=table,
                sequences=(SequenceChangeShape(TableObjectOperation.CREATE, name="seq_t"),),
            )
        )
        _assert_valued(answer)
        assert _sql(answer) == ('CREATE SEQUENCE "SEQ_T"',)

    def test_rename_table(self, dialect, table):
        answer = dialect.suggest_alter_table(
            AlterTableRequest(table=table, rename="t2")
        )
        _assert_valued(answer)
        assert _sql(answer) == ('ALTER TABLE "T" RENAME TO "T2"',)
