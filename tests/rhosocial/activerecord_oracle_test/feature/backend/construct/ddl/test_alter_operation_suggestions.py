# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/ddl/test_alter_operation_suggestions.py
"""Oracle's per-operation ALTER answers.

Each operation has its own request, protocol, method and value; Oracle
implements every decision point with a native chain, a composed chain or a
refusal that names a typed route. Pure construction: no database connection is
required.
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
    TableConstraint,
    TableUniqueConstraint,
)
from rhosocial.activerecord.backend.expression.types import IntegerType, VarCharType
from rhosocial.activerecord.backend.suggestion import (
    AlterAddColumnRequest,
    AlterAddConstraintRequest,
    AlterAddIndexRequest,
    AlterAddPrimaryKeyRequest,
    AlterAlterSequenceRequest,
    AlterCommentRequest,
    AlterCreateSequenceRequest,
    AlterDropColumnRequest,
    AlterDropConstraintRequest,
    AlterDropIndexRequest,
    AlterDropPrimaryKeyRequest,
    AlterDropSequenceRequest,
    AlterModifyColumnRequest,
    AlterPartitionRequest,
    AlterRenameColumnRequest,
    AlterRenameConstraintRequest,
    AlterRenameIndexRequest,
    AlterRenameTableRequest,
    AlterReorderColumnRequest,
    AlterStepRole,
    AlterTableOperation,
    AlterTableOptionsRequest,
    ChangePointFallback,
    CommentTarget,
    CreateTableRequest,
    DropTableRequest,
    PartitionBuildRequest,
    PartitionStrategy,
    SuggestionAnswerStatus,
    SuggestionValueState,
    definitions,
    resolve_alter_suggestion,
)

from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect


@pytest.fixture
def dialect():
    return OracleDialect(version=(19, 0, 0))


@pytest.fixture
def table(dialect):
    return Table(dialect, "t")


#: The minimal facts each operation's request needs.
REQUIRED = {
    AlterTableOperation.DROP_COLUMN: {"name": "legacy"},
    AlterTableOperation.RENAME_COLUMN: {"name": "a", "new_name": "b"},
    AlterTableOperation.MODIFY_COLUMN: {"name": "c"},
    AlterTableOperation.REORDER_COLUMN: {"name": "c"},
    AlterTableOperation.DROP_INDEX: {"name": "ix"},
    AlterTableOperation.RENAME_INDEX: {"name": "ix", "new_name": "iy"},
    AlterTableOperation.RENAME_CONSTRAINT: {"name": "c", "new_name": "d"},
    AlterTableOperation.DROP_SEQUENCE: {"name": "seq"},
    AlterTableOperation.ALTER_SEQUENCE: {"name": "seq"},
    AlterTableOperation.RENAME_TABLE: {"new_name": "t2"},
}


def _camel(operation):
    return "".join(part.capitalize() for part in operation.value.split("_"))


def _request_class(operation):
    return vars(definitions)["Alter" + _camel(operation) + "Request"]


def _value_class(operation):
    return vars(definitions)["Alter" + _camel(operation) + "Suggestion"]


def _column(dialect, name, data_type, *, not_null=False, default=None, comment=None):
    constraints = []
    if not_null:
        constraints.append(ColumnConstraint(dialect, branch=ColumnNotNullConstraint(dialect)))
    if default is not None:
        constraints.append(
            ColumnConstraint(dialect, branch=ColumnDefaultConstraint(dialect, default))
        )
    return ColumnDefinition(
        dialect,
        name,
        data_type,
        constraints=constraints,
        comment=ColumnCommentClause(dialect, comment) if comment is not None else None,
    )


def _sql(answer):
    return tuple(statement.to_sql()[0] for statement in answer.statements)


@pytest.mark.parametrize("operation", list(AlterTableOperation), ids=lambda op: op.value)
def test_every_operation_has_its_own_protocol_and_value(dialect, table, operation):
    request = _request_class(operation)(table=table, **REQUIRED.get(operation, {}))
    resolution = resolve_alter_suggestion(dialect, request)
    assert resolution.implemented is True
    assert isinstance(resolution.answer, _value_class(operation))
    assert resolution.answer.reports_cover(request.requested)


@pytest.mark.parametrize(
    "make_request, role",
    [
        (lambda t: AlterDropColumnRequest(table=t, name="legacy"), AlterStepRole.DROP_COLUMN),
        (
            lambda t: AlterRenameColumnRequest(table=t, name="a", new_name="b"),
            AlterStepRole.RENAME_COLUMN,
        ),
        (lambda t: AlterDropIndexRequest(table=t, name="ix"), AlterStepRole.DROP_INDEX),
        (
            lambda t: AlterDropConstraintRequest(table=t, name="uq"),
            AlterStepRole.DROP_CONSTRAINT,
        ),
        (
            lambda t: AlterDropPrimaryKeyRequest(table=t, name="pk"),
            AlterStepRole.DROP_CONSTRAINT,
        ),
        (lambda t: AlterCommentRequest(table=t, new_text="hello"), AlterStepRole.COMMENT),
        (
            lambda t: AlterCreateSequenceRequest(table=t, name="seq"),
            AlterStepRole.SEQUENCE_CREATE,
        ),
        (
            lambda t: AlterDropSequenceRequest(table=t, name="seq"),
            AlterStepRole.SEQUENCE_DROP,
        ),
        (
            lambda t: AlterRenameTableRequest(table=t, new_name="t2"),
            AlterStepRole.RENAME_TABLE,
        ),
    ],
)
def test_a_native_answer_is_a_valued_chain(dialect, table, make_request, role):
    answer = resolve_alter_suggestion(dialect, make_request(table)).answer
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.VALUED
    assert answer.step_roles == (role,)
    assert len(answer.statements) == 1


def test_add_column_is_native(dialect, table):
    declaration = ColumnDefinition(dialect, "x", IntegerType(dialect))
    answer = resolve_alter_suggestion(
        dialect, AlterAddColumnRequest(table=table, declaration=declaration)
    ).answer
    assert answer.state is SuggestionValueState.VALUED
    assert answer.statements[0].to_sql()[0] == 'ALTER TABLE "T" ADD ("X" NUMBER(10))'


def test_add_index_is_native(dialect, table):
    declaration = IndexDefinition(dialect, name="ix_t_c", columns=["c"])
    answer = resolve_alter_suggestion(
        dialect, AlterAddIndexRequest(table=table, declaration=declaration)
    ).answer
    assert answer.step_roles == (AlterStepRole.ADD_INDEX,)
    assert answer.statements[0].to_sql()[0] == 'CREATE INDEX "IX_T_C" ON "T" ("C")'


def test_add_constraint_is_native(dialect, table):
    declaration = TableConstraint(
        dialect, branch=TableUniqueConstraint(dialect, columns=["c"]), name="uq"
    )
    answer = resolve_alter_suggestion(
        dialect, AlterAddConstraintRequest(table=table, declaration=declaration)
    ).answer
    assert answer.step_roles == (AlterStepRole.ADD_CONSTRAINT,)


def test_add_primary_key_is_native(dialect, table):
    declaration = TableConstraint(
        dialect, branch=TableUniqueConstraint(dialect, columns=["c"]), name="pk"
    )
    answer = resolve_alter_suggestion(
        dialect, AlterAddPrimaryKeyRequest(table=table, declaration=declaration)
    ).answer
    assert answer.step_roles == (AlterStepRole.ADD_CONSTRAINT,)


def test_modify_column_sends_one_statement_per_changed_property(dialect, table):
    old = ColumnDefinition(dialect, "c", IntegerType(dialect))
    new = ColumnDefinition(dialect, "c", VarCharType(dialect, 20))
    answer = resolve_alter_suggestion(
        dialect,
        AlterModifyColumnRequest(table=table, name="c", old_declaration=old, new_declaration=new),
    ).answer
    assert answer.step_roles == (AlterStepRole.MODIFY_COLUMN,)
    assert answer.statements[0].to_sql()[0] == 'ALTER TABLE "T" MODIFY ("C" VARCHAR2(20))'


def _typed(dialect, name):
    return VarCharType(dialect, 20) if name == "varchar" else IntegerType(dialect)


@pytest.mark.parametrize(
    "old_kwargs, new_kwargs, expected",
    [
        ({}, {"default": 7}, ('ALTER TABLE "T" MODIFY ("C" DEFAULT 7)',)),
        (
            {"default": 7},
            {"default": "x"},
            ('ALTER TABLE "T" MODIFY ("C" DEFAULT \'x\')',),
        ),
        ({"default": 7}, {}, ('ALTER TABLE "T" MODIFY ("C" DEFAULT NULL)',)),
        ({"not_null": True}, {}, ('ALTER TABLE "T" MODIFY ("C" NULL)',)),
        (
            {"not_null": True, "default": 1},
            {"type": "varchar", "default": 2},
            (
                'ALTER TABLE "T" MODIFY ("C" VARCHAR2(20))',
                'ALTER TABLE "T" MODIFY ("C" NULL)',
                'ALTER TABLE "T" MODIFY ("C" DEFAULT 2)',
            ),
        ),
    ],
    ids=[
        "default-added",
        "default-changed",
        "default-dropped",
        "not-null-dropped",
        "one-per-property",
    ],
)
def test_modify_column_restates_only_the_changed_properties(
    dialect, table, old_kwargs, new_kwargs, expected
):
    old_kwargs = dict(old_kwargs)
    new_kwargs = dict(new_kwargs)
    old_type = _typed(dialect, old_kwargs.pop("type", "int"))
    new_type = _typed(dialect, new_kwargs.pop("type", "int"))
    old = _column(dialect, "c", old_type, **old_kwargs)
    new = _column(dialect, "c", new_type, **new_kwargs)
    answer = resolve_alter_suggestion(
        dialect,
        AlterModifyColumnRequest(table=table, name="c", old_declaration=old, new_declaration=new),
    ).answer
    assert _sql(answer) == expected


def test_modify_with_an_unchanged_declaration_is_refused(dialect, table):
    old = _column(dialect, "c", IntegerType(dialect), not_null=True)
    new = _column(dialect, "c", IntegerType(dialect), not_null=True)
    answer = resolve_alter_suggestion(
        dialect,
        AlterModifyColumnRequest(table=table, name="c", old_declaration=old, new_declaration=new),
    ).answer
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert ChangePointFallback.MIGRATION in answer.fallbacks


def test_a_column_comment_is_its_own_statement(dialect, table):
    answer = resolve_alter_suggestion(
        dialect,
        AlterCommentRequest(
            table=table, target=CommentTarget.COLUMN, column="c", new_text="the code"
        ),
    ).answer
    assert _sql(answer) == ('COMMENT ON COLUMN "T"."C" IS \'the code\'',)


def test_a_column_comment_is_cleared(dialect, table):
    answer = resolve_alter_suggestion(
        dialect,
        AlterCommentRequest(table=table, target=CommentTarget.COLUMN, column="c", clear=True),
    ).answer
    assert _sql(answer) == ('COMMENT ON COLUMN "T"."C" IS NULL',)


def test_an_unnamed_sequence_create_is_refused(dialect, table):
    answer = resolve_alter_suggestion(dialect, AlterCreateSequenceRequest(table=table)).answer
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert ChangePointFallback.SUPPLY_FIELD in answer.fallbacks


def test_alter_sequence_is_a_composed_drop_and_create(dialect, table):
    answer = resolve_alter_suggestion(
        dialect, AlterAlterSequenceRequest(table=table, name="seq", new_name="seq2")
    ).answer
    assert answer.step_roles == (AlterStepRole.SEQUENCE_DROP, AlterStepRole.SEQUENCE_CREATE)
    assert answer.statements[0].to_sql()[0] == 'DROP SEQUENCE "SEQ"'
    assert answer.statements[1].to_sql()[0] == 'CREATE SEQUENCE "SEQ2"'


@pytest.mark.parametrize(
    "request_class, facts",
    [
        (AlterReorderColumnRequest, {"name": "c"}),
        (AlterRenameIndexRequest, {"name": "ix", "new_name": "iy"}),
        (AlterRenameConstraintRequest, {"name": "c", "new_name": "d"}),
    ],
    ids=["reorder-column", "rename-index", "rename-constraint"],
)
def test_an_unsupported_mechanism_is_refused_with_a_route(dialect, table, request_class, facts):
    answer = resolve_alter_suggestion(dialect, request_class(table=table, **facts)).answer
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.fallbacks
    assert ChangePointFallback.MIGRATION in answer.fallbacks
    assert answer.reason


def test_table_options_are_refused_with_the_other_clause_route(dialect, table):
    answer = resolve_alter_suggestion(dialect, AlterTableOptionsRequest(table=table)).answer
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.fallbacks == (ChangePointFallback.OTHER_CLAUSE,)


def test_partition_change_is_refused_with_the_maintenance_route(dialect, table):
    answer = resolve_alter_suggestion(
        dialect,
        AlterPartitionRequest(table=table, change=PartitionBuildRequest(PartitionStrategy.RANGE)),
    ).answer
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.fallbacks == (ChangePointFallback.MIGRATION,)


def test_create_and_drop_refuse_a_non_table_reference():
    dialect = OracleDialect(version=(19, 0, 0))
    created = dialect.suggest_create_table(CreateTableRequest())
    assert created.status is SuggestionAnswerStatus.REFUSED
    assert created.alternatives == (ChangePointFallback.SUPPLY_DECLARATION,)
    assert created.reason
    dropped = dialect.suggest_drop_table(DropTableRequest())
    assert dropped.status is SuggestionAnswerStatus.REFUSED
    assert dropped.alternatives == (ChangePointFallback.SUPPLY_DECLARATION,)
    assert dropped.reason
