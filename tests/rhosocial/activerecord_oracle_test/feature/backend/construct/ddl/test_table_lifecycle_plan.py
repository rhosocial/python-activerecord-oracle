# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/ddl/test_table_lifecycle_plan.py
"""Oracle's CREATE/DROP TABLE plan: roles, order and inline partition clause.

Offline only: the suggestion reads the dialect's version and the frozen
request; no server is needed.
"""

import pytest
from rhosocial.activerecord.backend.expression import Column
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements import (
    IndexDefinition,
    PartitionDefinitionExpression,
    TableConstraint,
    TableForeignKeyConstraint,
)
from rhosocial.activerecord.backend.expression.types import IntegerType
from rhosocial.activerecord.backend.suggestion import (
    CommentShape,
    ConstraintKind,
    ConstraintShape,
    CreateTableRequest,
    DropTableRequest,
    FailurePolicy,
    GeneratedKeyPreference,
    GeneratedKeyRequest,
    IndexShape,
    PartitionRequest,
    PartitionStrategy,
    SequenceDisposition,
    TableAdvisory,
    TableStepRole,
)

from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.expression.query_parts.partition import (
    OraclePartitionValue,
)


@pytest.fixture
def dialect():
    return OracleDialect(version=(19, 0, 0))


def _table(dialect):
    return Table(dialect, "orders")


def _range(dialect, name, bound):
    return PartitionDefinitionExpression(
        dialect, name=name, less_than=(OraclePartitionValue(dialect, bound),)
    )


class TestCreatePlan:
    def test_split_layout_orders_indexes_and_comments_after_the_table(self, dialect):
        declaration = IndexDefinition(dialect, name="ix_orders_no", columns=["number"], unique=True)
        answer = dialect.suggest_create_table(
            CreateTableRequest(
                table=_table(dialect),
                indexes=(
                    IndexShape(
                        name="ix_orders_no",
                        columns=("number",),
                        unique=True,
                        declaration=declaration,
                    ),
                ),
                comments=CommentShape(
                    table=True,
                    columns=("number",),
                    table_text="orders table",
                    column_texts=("number comment",),
                ),
            )
        )
        assert answer.step_roles == (
            TableStepRole.TABLE,
            TableStepRole.INDEX,
            TableStepRole.COMMENT,
            TableStepRole.COMMENT,
        )
        assert answer.inline is False
        assert answer.layout.strategy == "split"
        assert "CREATE UNIQUE INDEX" in answer.steps[1].statement.to_sql()[0]

    def test_foreign_key_is_the_last_step(self, dialect):
        declaration = TableConstraint(
            dialect,
            branch=TableForeignKeyConstraint(
                dialect,
                columns=["user_id"],
                references=(Table(dialect, "users"), ["id"]),
            ),
            name="fk_orders_user",
        )
        answer = dialect.suggest_create_table(
            CreateTableRequest(
                table=_table(dialect),
                constraints=(
                    ConstraintShape(
                        kind=ConstraintKind.FOREIGN_KEY,
                        name="fk_orders_user",
                        declaration=declaration,
                    ),
                ),
            )
        )
        assert answer.step_roles == (TableStepRole.TABLE, TableStepRole.CONSTRAINT)
        sql, params = answer.steps[-1].statement.to_sql()
        assert "ADD CONSTRAINT" in sql
        assert "FOREIGN KEY" in sql
        assert params == ()

    def test_identity_key_stays_inline(self, dialect):
        answer = dialect.suggest_create_table(
            CreateTableRequest(
                table=_table(dialect),
                generated_key=GeneratedKeyRequest(
                    default_type=IntegerType(),
                    preference=GeneratedKeyPreference.IDENTITY,
                ),
            )
        )
        assert answer.step_roles == (TableStepRole.TABLE,)
        assert answer.generated_key.mechanism.value == "identity"
        assert answer.generated_key.clause is not None
        assert answer.inline is True

    def test_sequence_key_comes_first(self, dialect):
        answer = dialect.suggest_create_table(
            CreateTableRequest(
                table=_table(dialect),
                generated_key=GeneratedKeyRequest(
                    default_type=IntegerType(),
                    preference=GeneratedKeyPreference.SEQUENCE,
                ),
            )
        )
        assert answer.step_roles == (
            TableStepRole.GENERATED_KEY_OBJECT,
            TableStepRole.TABLE,
        )
        assert answer.steps[0].statement is None  # the caller names the sequence
        assert answer.inline is False

    def test_partition_clause_stays_inline(self, dialect):
        request = PartitionRequest.for_build(
            PartitionStrategy.RANGE,
            keys=(Column(dialect, "id"),),
            definitions=(_range(dialect, "p0", 100), _range(dialect, "p1", 200)),
        )
        answer = dialect.suggest_create_table(
            CreateTableRequest(table=_table(dialect), partition=request)
        )
        assert answer.step_roles == (TableStepRole.TABLE,)
        assert answer.inline is True
        assert answer.partition is not None
        assert "PARTITION BY RANGE" in answer.partition.operations[0].to_sql()[0]

    def test_the_declared_order_is_total(self, dialect):
        index = IndexDefinition(dialect, name="ix_orders_no", columns=["number"])
        foreign_key = TableConstraint(
            dialect,
            branch=TableForeignKeyConstraint(
                dialect,
                columns=["user_id"],
                references=(Table(dialect, "users"), ["id"]),
            ),
            name="fk_orders_user",
        )
        answer = dialect.suggest_create_table(
            CreateTableRequest(
                table=_table(dialect),
                generated_key=GeneratedKeyRequest(
                    default_type=IntegerType(),
                    preference=GeneratedKeyPreference.SEQUENCE,
                ),
                partition=PartitionRequest.for_build(
                    PartitionStrategy.RANGE,
                    keys=(Column(dialect, "id"),),
                    definitions=(_range(dialect, "p0", 100),),
                ),
                indexes=(
                    IndexShape(
                        name="ix_orders_no",
                        columns=("number",),
                        declaration=index,
                    ),
                ),
                comments=CommentShape(table=True, table_text="orders table"),
                constraints=(
                    ConstraintShape(
                        kind=ConstraintKind.FOREIGN_KEY,
                        name="fk_orders_user",
                        declaration=foreign_key,
                    ),
                ),
            )
        )
        assert answer.step_roles == (
            TableStepRole.GENERATED_KEY_OBJECT,
            TableStepRole.TABLE,
            TableStepRole.INDEX,
            TableStepRole.COMMENT,
            TableStepRole.CONSTRAINT,
        )

    def test_plain_request_keeps_the_historical_answer(self, dialect):
        answer = dialect.suggest_create_table(CreateTableRequest(table=_table(dialect)))
        assert answer.state.value == "absorbed"
        assert answer.inline is True
        assert answer.statements == ()
        assert answer.steps == ()


class TestDropPlan:
    def test_dependents_precede_the_table(self, dialect):
        answer = dialect.suggest_drop_table(
            DropTableRequest(
                table=_table(dialect),
                inbound_foreign_keys=("order_items.order_id",),
            )
        )
        assert answer.step_roles == (
            TableStepRole.DEPENDENT_CONSTRAINT,
            TableStepRole.TABLE,
        )
        assert answer.steps[0].target == "order_items.order_id"
        assert "DROP CONSTRAINT" in answer.steps[0].statement.to_sql()[0]
        assert answer.inline is False

    def test_owned_sequence_survives_the_table(self, dialect):
        answer = dialect.suggest_drop_table(
            DropTableRequest(table=_table(dialect), owned_sequences=("orders_id_seq",))
        )
        assert answer.sequence_dispositions == (("orders_id_seq", SequenceDisposition.KEPT),)
        assert answer.steps == ()

    def test_external_sequence_is_dropped_after_the_table(self, dialect):
        answer = dialect.suggest_drop_table(
            DropTableRequest(table=_table(dialect), external_sequences=("orders_audit_seq",))
        )
        assert answer.step_roles == (TableStepRole.TABLE, TableStepRole.SEQUENCE)
        assert answer.steps[-1].target == "orders_audit_seq"
        assert answer.steps[-1].statement.to_sql()[0].startswith("DROP SEQUENCE")
        assert answer.sequence_dispositions == (
            ("orders_audit_seq", SequenceDisposition.EXTERNAL_OWNER),
        )

    def test_modifiers_reach_the_table_statement(self, dialect):
        answer = dialect.suggest_drop_table(
            DropTableRequest(table=_table(dialect), cascade=True, purge=True)
        )
        assert answer.statements[0].to_sql() == (
            'DROP TABLE "ORDERS" CASCADE CONSTRAINTS PURGE',
            (),
        )
        assert answer.inline is True

    def test_plain_request_keeps_the_historical_answer(self, dialect):
        answer = dialect.suggest_drop_table(DropTableRequest(table=_table(dialect)))
        assert answer.state.value == "valued"
        assert answer.inline is True
        assert answer.steps == ()
        assert len(answer.statements) == 1


class TestAdvisory:
    def test_non_transactional_chain_still_runs_and_warns(self, dialect):
        answer = dialect.suggest_drop_table(
            DropTableRequest(
                table=_table(dialect),
                inbound_foreign_keys=("order_items.order_id",),
                external_sequences=("orders_audit_seq",),
            )
        )
        assert answer.status.value == "satisfied"
        assert answer.state.value == "valued"
        assert answer.transactional_ddl is False
        assert len(answer.steps) == 3
        assert answer.failure_policy is FailurePolicy.STOP_AND_REPORT
        assert TableAdvisory.NON_TRANSACTIONAL_CHAIN in answer.advisories
        assert TableAdvisory.EXTERNAL_INTERFERENCE in answer.advisories
        assert TableAdvisory.NO_SUCCESS_GUARANTEE in answer.advisories
        # The chain is still executable.
        assert answer.statements

    def test_single_statement_chain_has_no_advisory(self, dialect):
        answer = dialect.suggest_drop_table(DropTableRequest(table=_table(dialect)))
        assert answer.failure_policy is FailurePolicy.SINGLE_STATEMENT
        assert answer.advisories == ()
