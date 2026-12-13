# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/ddl/test_table_reshape_suggestion.py
"""Oracle's table-reshape, swap and copy answers, rendered offline.

Oracle DDL autocommits, so every swap is a ``SEQUENTIAL_WINDOW`` with an
explicit rollback chain and a reported gap.  A reshape creates a staging table
from the caller's declaration and copies in ``INSERT ... SELECT`` batches; a
partition target exchanges a partition instead.  A native request is refused
because the complete ``DBMS_REDEFINITION`` block is not in the request.

Pure-construction tests: no database connection is required.
"""

import pytest
from rhosocial.activerecord.backend.expression import Column
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements import (
    ColumnConstraint,
    ColumnDefinition,
    ColumnPrimaryKeyConstraint,
    CreateTableStatement,
    PartitionDefinitionExpression,
)
from rhosocial.activerecord.backend.expression.types import IntegerType, TextType
from rhosocial.activerecord.backend.suggestion import (
    ChangePointFallback,
    DataCopyRequest,
    DataCopyRoute,
    DataCopySuggestionSupport,
    DependentsPolicy,
    ReshapeMode,
    ReshapeProperty,
    ReshapeRoute,
    ReshapeStrategy,
    SuggestionAnswerStatus,
    SuggestionValueState,
    SwapStrategy,
    TableReshapeRequest,
    TableReshapeSuggestionSupport,
    TableSwapRequest,
    TableSwapSuggestionSupport,
)

from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.expression.query_parts.partition import (
    OraclePartitionByRange,
    OraclePartitionValue,
)


@pytest.fixture
def dialect():
    return OracleDialect(version=(19, 0, 0))


def _table(dialect, name):
    return Table(dialect, name)


def _declaration(dialect, name, partition=None):
    return CreateTableStatement(
        dialect,
        _table(dialect, name),
        (
            ColumnDefinition(
                dialect,
                "id",
                IntegerType(dialect),
                constraints=[
                    ColumnConstraint(
                        dialect,
                        branch=ColumnPrimaryKeyConstraint(dialect),
                    )
                ],
            ),
            ColumnDefinition(dialect, "code", TextType(dialect)),
        ),
        partition=partition,
    )


def _range_partition(dialect):
    return OraclePartitionByRange(
        dialect,
        [Column(dialect, "id")],
        partitions=[
            PartitionDefinitionExpression(
                dialect,
                name="p1",
                less_than=[OraclePartitionValue(dialect, 100)],
            )
        ],
    )


def _reshape(dialect, mode=ReshapeMode.RESHAPE):
    source = _table(dialect, "t")
    if mode is ReshapeMode.SPLIT:
        targets = (_table(dialect, "ta"), _table(dialect, "tb"))
        return TableReshapeRequest(
            mode,
            (source,),
            targets,
            target_declarations=(
                _declaration(dialect, "ta__staging"),
                _declaration(dialect, "tb__staging"),
            ),
            staging_names=("ta__staging", "tb__staging"),
            split_rules=("left", "right"),
        )
    if mode is ReshapeMode.MERGE:
        sources = (_table(dialect, "ta"), _table(dialect, "tb"))
        return TableReshapeRequest(
            mode,
            sources,
            (_table(dialect, "tm"),),
            target_declarations=(_declaration(dialect, "tm__staging"),),
            staging_names=("tm__staging",),
            merge_rules=("a", "b"),
        )
    return TableReshapeRequest(
        mode,
        (source,),
        (_table(dialect, "t"),),
        target_declarations=(_declaration(dialect, "t__staging"),),
        staging_names=("t__staging",),
        backup_names=("t__backup",),
    )


def _sql(statements):
    return [statement.to_sql()[0] for statement in statements]


def test_dialect_composes_all_three_protocols(dialect):
    assert isinstance(dialect, TableReshapeSuggestionSupport)
    assert isinstance(dialect, TableSwapSuggestionSupport)
    assert isinstance(dialect, DataCopySuggestionSupport)


def test_shadow_reshape_creates_copies_and_swaps_sequentially(dialect):
    answer = dialect.suggest_table_reshape(_reshape(dialect))

    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.VALUED
    assert answer.route is ReshapeRoute.SHADOW
    assert answer.is_actionable
    assert len(answer.swaps) == 1
    assert len(answer.copies) == 1
    assert answer.swaps[0].strategy is SwapStrategy.SEQUENTIAL_WINDOW
    assert answer.swaps[0].atomic is False
    assert answer.window
    assert answer.requires_quiesce is True
    assert answer.requires_data is True
    assert _sql(answer.statements) == [
        'CREATE TABLE "T__STAGING" ("ID" NUMBER(10) PRIMARY KEY, "CODE" CLOB)',
        'ALTER TABLE "T" RENAME TO "T__BACKUP"',
        'ALTER TABLE "T__STAGING" RENAME TO "T"',
    ]
    assert _sql(answer.rollback_statements) == [
        'ALTER TABLE "T" RENAME TO "T__STAGING"',
        'ALTER TABLE "T__BACKUP" RENAME TO "T"',
    ]
    for step in answer.steps:
        assert step.statement is not None
    assert answer.copies[0].route is DataCopyRoute.INSERT_SELECT
    assert answer.copies[0].chunk_key == ("id",)


def test_swap_replace_reports_the_sequential_window(dialect):
    answer = dialect.suggest_table_swap(
        TableSwapRequest(
            staging_name="t__staging",
            table=_table(dialect, "t"),
            backup_name="t__backup",
        )
    )
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.VALUED
    assert answer.strategy is SwapStrategy.SEQUENTIAL_WINDOW
    assert answer.atomic is False
    assert "absent" in answer.window
    assert _sql(answer.statements) == [
        'ALTER TABLE "T" RENAME TO "T__BACKUP"',
        'ALTER TABLE "T__STAGING" RENAME TO "T"',
    ]
    assert _sql(answer.rollback_statements) == [
        'ALTER TABLE "T" RENAME TO "T__STAGING"',
        'ALTER TABLE "T__BACKUP" RENAME TO "T"',
    ]
    assert answer.steps[0].role.value == "swap_before"
    assert answer.steps[1].role.value == "swap_after"


def test_new_name_swap_is_one_rename_without_backup(dialect):
    answer = dialect.suggest_table_swap(
        TableSwapRequest(staging_name="branch__staging", final_name="branch")
    )
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.strategy is SwapStrategy.SEQUENTIAL_WINDOW
    assert answer.atomic is False
    assert "one autocommitted rename" in answer.window
    assert _sql(answer.statements) == ['ALTER TABLE "BRANCH__STAGING" RENAME TO "BRANCH"']
    assert _sql(answer.rollback_statements) == ['ALTER TABLE "BRANCH" RENAME TO "BRANCH__STAGING"']
    assert len(answer.steps) == 1


def test_swap_rejects_colliding_and_identical_names(dialect):
    same = dialect.suggest_table_swap(TableSwapRequest(staging_name="t", final_name="t"))
    assert same.status is SuggestionAnswerStatus.REFUSED
    assert ChangePointFallback.SUPPLY_FIELD in same.alternatives

    collision = dialect.suggest_table_swap(
        TableSwapRequest(
            staging_name="t__staging",
            table=_table(dialect, "t"),
            backup_name="t__staging",
        )
    )
    assert collision.status is SuggestionAnswerStatus.REFUSED
    assert collision.statements == ()
    assert collision.rollback_statements == ()


def test_insert_select_copy_names_chunk_key_and_batch(dialect):
    answer = dialect.suggest_data_copy(
        DataCopyRequest(
            source=_table(dialect, "t"),
            target=_table(dialect, "t__staging"),
            columns=(("id", "id"), ("code", "code")),
            chunk_key=("id",),
            batch_size=250,
        )
    )
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.VALUED
    assert answer.route is DataCopyRoute.INSERT_SELECT
    assert answer.chunk_key == ("id",)
    assert answer.order_key == ("id",)
    assert answer.batch_limit == 250
    assert answer.copy_statements == ()
    assert answer.is_actionable


def test_partition_target_uses_a_concrete_exchange(dialect):
    partition = _range_partition(dialect)
    request = TableReshapeRequest(
        ReshapeMode.RESHAPE,
        (_table(dialect, "t"),),
        (_table(dialect, "t"),),
        target_declarations=(_declaration(dialect, "t__staging", partition),),
        staging_names=("t__staging",),
        backup_names=("t__backup",),
        target_partition=PartitionDefinitionExpression(dialect, name="p1"),
    )
    answer = dialect.suggest_table_reshape(request)

    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.route is ReshapeRoute.PARTITION_EXCHANGE
    assert answer.is_actionable
    assert answer.copies[0].route is DataCopyRoute.PARTITION_EXCHANGE
    assert _sql(answer.copies[0].copy_statements) == [
        'ALTER TABLE "T__STAGING" EXCHANGE PARTITION "P1" WITH TABLE "T" '
        "INCLUDING INDEXES WITH VALIDATION"
    ]
    assert _sql(answer.statements)[:2] == [
        'CREATE TABLE "T__STAGING" ("ID" NUMBER(10) PRIMARY KEY, "CODE" CLOB) '
        'PARTITION BY RANGE ("ID") (PARTITION "P1" VALUES LESS THAN (100))',
        'ALTER TABLE "T__STAGING" EXCHANGE PARTITION "P1" WITH TABLE "T" '
        "INCLUDING INDEXES WITH VALIDATION",
    ]
    assert answer.requires_quiesce is True


def test_partition_exchange_does_not_need_a_chunk_key(dialect):
    declaration = CreateTableStatement(
        dialect,
        _table(dialect, "t__staging"),
        (
            ColumnDefinition(dialect, "id", IntegerType(dialect)),
            ColumnDefinition(dialect, "code", TextType(dialect)),
        ),
        partition=_range_partition(dialect),
    )
    request = TableReshapeRequest(
        ReshapeMode.RESHAPE,
        (_table(dialect, "t"),),
        (_table(dialect, "t"),),
        target_declarations=(declaration,),
        staging_names=("t__staging",),
        backup_names=("t__backup",),
        target_partition=PartitionDefinitionExpression(dialect, name="p1"),
    )
    answer = dialect.suggest_table_reshape(request)

    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.route is ReshapeRoute.PARTITION_EXCHANGE
    assert answer.is_actionable
    assert answer.copies[0].chunk_key == ()


def test_partition_exchange_needs_a_named_partition(dialect):
    answer = dialect.suggest_data_copy(
        DataCopyRequest(
            source=_table(dialect, "t"),
            target=_table(dialect, "t__staging"),
            target_partition=object(),
        )
    )
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert ChangePointFallback.SUPPLY_FIELD in answer.alternatives


def test_native_reshape_is_refused_without_the_redefinition_block(dialect):
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.RESHAPE,
            (_table(dialect, "t"),),
            (_table(dialect, "t"),),
            strategy=ReshapeStrategy.NATIVE,
        )
    )
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.route is ReshapeRoute.NATIVE
    assert ChangePointFallback.REBUILD in answer.alternatives
    assert ChangePointFallback.AUTHORISED_PLAN in answer.alternatives
    assert answer.native is None
    assert answer.swaps == () and answer.copies == () and answer.steps == ()
    assert "DBMS_REDEFINITION" in answer.reason


def test_native_split_and_merge_are_refused(dialect):
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.SPLIT,
            (_table(dialect, "t"),),
            (_table(dialect, "ta"), _table(dialect, "tb")),
            strategy=ReshapeStrategy.NATIVE,
        )
    )
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.route is ReshapeRoute.NATIVE
    assert "cannot split" in answer.reason


def test_online_reshape_is_refused(dialect):
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.RESHAPE,
            (_table(dialect, "t"),),
            (_table(dialect, "t"),),
            online=True,
        )
    )
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert ChangePointFallback.AUTHORISED_PLAN in answer.alternatives
    assert answer.statements == ()


def test_online_copy_is_refused(dialect):
    answer = dialect.suggest_data_copy(
        DataCopyRequest(
            source=_table(dialect, "t"),
            target=_table(dialect, "t__staging"),
            chunk_key=("id",),
            online=True,
        )
    )
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.route is DataCopyRoute.UNSUPPORTED
    assert answer.copy_statements == ()
    assert ChangePointFallback.AUTHORISED_PLAN in answer.alternatives


def test_split_has_one_copy_and_one_new_name_swap_per_target(dialect):
    answer = dialect.suggest_table_reshape(_reshape(dialect, ReshapeMode.SPLIT))

    assert answer.route is ReshapeRoute.SPLIT_MERGE
    assert len(answer.swaps) == 2
    assert len(answer.copies) == 2
    assert all(swap.strategy is SwapStrategy.SEQUENTIAL_WINDOW for swap in answer.swaps)
    assert _sql(answer.statements)[-2:] == [
        'ALTER TABLE "TA__STAGING" RENAME TO "TA"',
        'ALTER TABLE "TB__STAGING" RENAME TO "TB"',
    ]
    for swap in answer.swaps:
        assert swap.rollback_statements


def test_merge_has_one_copy_per_source_and_one_new_name_swap(dialect):
    answer = dialect.suggest_table_reshape(_reshape(dialect, ReshapeMode.MERGE))

    assert answer.route is ReshapeRoute.SPLIT_MERGE
    assert len(answer.swaps) == 1
    assert len(answer.copies) == 2
    assert answer.swaps[0].strategy is SwapStrategy.SEQUENTIAL_WINDOW
    assert _sql(answer.statements)[-1:] == ['ALTER TABLE "TM__STAGING" RENAME TO "TM"']
    assert answer.window


def test_split_target_reusing_a_source_name_is_refused(dialect):
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.SPLIT,
            (_table(dialect, "t"),),
            (_table(dialect, "t"), _table(dialect, "tb")),
            target_declarations=(
                _declaration(dialect, "s1"),
                _declaration(dialect, "s2"),
            ),
            staging_names=("s1", "s2"),
            split_rules=("a", "b"),
        )
    )
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert ChangePointFallback.SUPPLY_FIELD in answer.alternatives


def test_duplicate_staging_names_are_refused(dialect):
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.SPLIT,
            (_table(dialect, "t"),),
            (_table(dialect, "ta"), _table(dialect, "tb")),
            target_declarations=(
                _declaration(dialect, "s"),
                _declaration(dialect, "s"),
            ),
            staging_names=("s", "s"),
            split_rules=("a", "b"),
        )
    )
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert "distinct staging name" in answer.reason


def test_dependents_block_the_reshape(dialect):
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.RESHAPE,
            (_table(dialect, "t"),),
            (_table(dialect, "t"),),
            target_declarations=(_declaration(dialect, "t__staging"),),
            staging_names=("t__staging",),
            backup_names=("t__backup",),
            dependents=("view v_t",),
        )
    )
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.dependents_policy is DependentsPolicy.BLOCK
    assert answer.swaps == () and answer.copies == ()
    assert ChangePointFallback.SEPARATE_STATEMENT in answer.alternatives


def test_reshape_needs_a_declaration_and_a_chunk_key(dialect):
    missing = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.RESHAPE,
            (_table(dialect, "t"),),
            (_table(dialect, "t"),),
            staging_names=("t__staging",),
            backup_names=("t__backup",),
        )
    )
    assert missing.status is SuggestionAnswerStatus.REFUSED
    assert ChangePointFallback.SUPPLY_DECLARATION in missing.alternatives

    no_key = CreateTableStatement(
        dialect,
        _table(dialect, "t__staging"),
        (ColumnDefinition(dialect, "code", TextType(dialect)),),
    )
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.RESHAPE,
            (_table(dialect, "t"),),
            (_table(dialect, "t"),),
            target_declarations=(no_key,),
            staging_names=("t__staging",),
            backup_names=("t__backup",),
        )
    )
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert "chunk key" in answer.reason


def test_replace_needs_a_backup_name(dialect):
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.RESHAPE,
            (_table(dialect, "t"),),
            (_table(dialect, "t"),),
            target_declarations=(_declaration(dialect, "t__staging"),),
            staging_names=("t__staging",),
        )
    )
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert ChangePointFallback.SUPPLY_FIELD in answer.alternatives


def test_property_reports_cover_the_requested_properties(dialect):
    request = TableReshapeRequest(
        ReshapeMode.RESHAPE,
        (_table(dialect, "t"),),
        (_table(dialect, "t"),),
        target_declarations=(_declaration(dialect, "t__staging"),),
        staging_names=("t__staging",),
        backup_names=("t__backup",),
        requested=(
            ReshapeProperty.ROUTE,
            ReshapeProperty.NATIVE,
            ReshapeProperty.DEPENDENTS,
        ),
    )
    answer = dialect.suggest_table_reshape(request)

    assert answer.reports_cover(request.requested)
    reports = {report.name: report for report in answer.property_reports}
    assert reports["route"].honoured is True
    assert reports["native"].honoured is False
    assert reports["native"].reason
    assert reports["dependents"].honoured is False
    assert reports["dependents"].reason


@pytest.mark.parametrize("mode", [ReshapeMode.RESHAPE, ReshapeMode.SPLIT, ReshapeMode.MERGE])
def test_every_valued_reshape_is_actionable_and_has_complete_subanswers(dialect, mode):
    answer = dialect.suggest_table_reshape(_reshape(dialect, mode))

    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.VALUED
    assert answer.is_actionable
    assert answer.steps
    assert answer.statements
    assert answer.swaps and all(swap.is_actionable for swap in answer.swaps)
    assert answer.copies and all(copy.is_actionable for copy in answer.copies)
    assert all(swap.window for swap in answer.swaps)
    for step in answer.steps:
        assert step.statement is not None
