# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/ddl/test_change_plan_suggestions.py
"""Offline contract tests for the four Oracle migration change-point suggestions.

No server is needed: the dialect's own formatters render each returned node, so
these tests check the typed answer, that a supported answer is a real node
(not hand-built SQL), its exact SQL, and the documented reason behind every
``refused`` answer.
"""

import dataclasses

import pytest
from rhosocial.activerecord.backend.expression import Column, ComparisonPredicate
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements import (
    AddTableConstraintAction,
    AlterTableStatement,
    ConstraintValidation,
    CreateIndexStatement,
    DropIndexStatement,
    DropTableConstraintAction,
    ForeignKeyConstraint,
    ForeignKeyMatchType,
    ReferentialAction,
    TableCheckConstraint,
    TableConstraint,
    TableExcludeConstraint,
    TableForeignKeyConstraint,
    TablePrimaryKeyConstraint,
    TableUniqueConstraint,
)
from rhosocial.activerecord.backend.suggestion import (
    ChangePointFallback,
    ColumnReorderRequest,
    ColumnReorderSuggestion,
    PartitionSchemeChangeRequest,
    PartitionSchemeChangeSuggestion,
    SuggestionAnswerStatus,
    TableConstraintChangeRequest,
    TableConstraintChangeSuggestion,
    TableIndexChangeRequest,
    TableIndexChangeSuggestion,
)
from rhosocial.activerecord.backend.suggestion.protocols import (
    ColumnReorderSuggestionSupport,
    PartitionSchemeChangeSuggestionSupport,
    TableConstraintChangeSuggestionSupport,
    TableIndexChangeSuggestionSupport,
)

from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.expression.operators.partition_lifecycle import (
    OracleCoalescePartitionExpression,
)
from rhosocial.activerecord.backend.impl.oracle.suggestion import (
    column_reorder_suggestion as _column_reorder_module,
)
from rhosocial.activerecord.backend.impl.oracle.suggestion import (
    partition_scheme_change_suggestion as _partition_scheme_module,
)
from rhosocial.activerecord.backend.impl.oracle.suggestion import (
    table_constraint_change_suggestion as _constraint_change_module,
)
from rhosocial.activerecord.backend.impl.oracle.suggestion import (
    table_index_change_suggestion as _index_change_module,
)


def _projection(**items):
    """Mimic core's ``_freeze`` ``("params", ((k, v), ...))`` projection."""
    return ("params", tuple(sorted(items.items())))


def _constraint(name=None, columns=("created_at",)):
    return _projection(
        branch=_projection(columns=columns),
        name=name,
        deferrable=False,
        not_deferrable=False,
        initially_deferred=False,
        initially_immediate=False,
        validation=None,
        enforced=False,
        not_enforced=False,
    )


def _index(name, columns=("created_at",), **options):
    items = dict(
        columns=columns,
        concurrent=None,
        if_exists=False,
        if_not_exists=False,
        include_columns=None,
        name=name,
        partial_condition=None,
        tablespace=None,
        type=None,
        unique=False,
    )
    items.update(options)
    return _projection(**items)


def _partition(method="HASH", count=None):
    key = _projection(
        alias=None,
        alias_need_quote=True,
        name="id",
        name_need_quote=True,
        schema_name=None,
        schema_need_quote=True,
        table=None,
        table_need_quote=True,
    )
    items = dict(method=method, keys=(key,))
    if count is not None:
        items["partitions_count"] = count
    return _projection(**items)


def _sql(operations):
    return " ".join(expr.to_sql()[0] for expr in operations)


def _reason(method, module):
    """Reasons are documented on the module and on the suggestion method."""
    return ((method.__doc__ or "") + (module.__doc__ or "")).lower()


@pytest.fixture
def dialect():
    return OracleDialect(version=(23, 1, 0))


PROTOCOLS = (
    ("suggest_column_reorder", ColumnReorderRequest, ColumnReorderSuggestion, ColumnReorderSuggestionSupport),
    (
        "suggest_table_constraint_change",
        TableConstraintChangeRequest,
        TableConstraintChangeSuggestion,
        TableConstraintChangeSuggestionSupport,
    ),
    ("suggest_table_index_change", TableIndexChangeRequest, TableIndexChangeSuggestion,
     TableIndexChangeSuggestionSupport),
    (
        "suggest_partition_scheme_change",
        PartitionSchemeChangeRequest,
        PartitionSchemeChangeSuggestion,
        PartitionSchemeChangeSuggestionSupport,
    ),
)

# The point fields each request reports on by default. A refusal must cover
# all of them, even when the property is precisely what the backend cannot
# honour.
REPORTED_FIELDS = {
    "suggest_column_reorder": ("table_name", "old_fields", "new_fields"),
    "suggest_table_constraint_change": (
        "table_name",
        "old_constraints",
        "new_constraints",
    ),
    "suggest_table_index_change": ("table_name", "old_indexes", "new_indexes"),
    "suggest_partition_scheme_change": (
        "table_name",
        "old_partition",
        "new_partition",
    ),
}


def test_dialect_satisfies_all_four_protocols(dialect):
    for _method, _request_cls, _answer_cls, protocol in PROTOCOLS:
        assert isinstance(dialect, protocol)


def test_answers_are_frozen_values_with_shared_vocabulary(dialect):
    requests = (
        ColumnReorderRequest(table_name="events"),
        TableConstraintChangeRequest(table_name="events"),
        TableIndexChangeRequest(table_name="events"),
        PartitionSchemeChangeRequest(table_name="events"),
    )
    for method, request_cls, answer_cls, _protocol in PROTOCOLS:
        request = next(item for item in requests if isinstance(item, request_cls))
        answer = getattr(dialect, method)(request)
        assert isinstance(answer, answer_cls)
        assert dataclasses.is_dataclass(answer)
        assert answer.__dataclass_params__.frozen
        assert isinstance(answer.status, SuggestionAnswerStatus)
        # The answer carries no request facts (they live on the request).
        assert not hasattr(answer, "table_name")
        with pytest.raises(dataclasses.FrozenInstanceError):
            answer.status = SuggestionAnswerStatus.REFUSED
        for report in answer.property_reports:
            assert report.honoured or report.reason


# --- column_reorder -------------------------------------------------------


def test_column_reorder_is_always_refused_with_rebuild_reason(dialect):
    request = ColumnReorderRequest(
        table_name="events",
        old_order=("id", "created_at"),
        new_order=("created_at", "id"),
        reordered_columns=("id", "created_at"),
    )
    answer = dialect.suggest_column_reorder(request)
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.alternatives == (ChangePointFallback.REBUILD,)
    # The documented reason is shipped in source, not hand-waved.
    assert "rebuild" in _reason(dialect.suggest_column_reorder, _column_reorder_module)


def test_column_reorder_no_change_is_absent(dialect):
    answer = dialect.suggest_column_reorder(
        ColumnReorderRequest(
            table_name="events",
            old_order=("id", "created_at"),
            new_order=("id", "created_at"),
        )
    )
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state.value == "absent"


# --- table_constraint_change ---------------------------------------------


def test_constraint_drop_returns_real_alter_table_statements(dialect):
    request = TableConstraintChangeRequest(
        table_name="events",
        old_constraints=(_constraint("uq_created"), _constraint("uq_email")),
        new_constraints=(),
    )
    answer = dialect.suggest_table_constraint_change(request)
    assert answer.is_actionable
    assert len(answer.operations) == 2
    assert all(isinstance(op, AlterTableStatement) for op in answer.operations)
    for op in answer.operations:
        assert op.action is not None
        assert isinstance(op.action, DropTableConstraintAction)
    assert _sql(answer.operations) == (
        'ALTER TABLE "EVENTS" DROP CONSTRAINT "UQ_CREATED" '
        'ALTER TABLE "EVENTS" DROP CONSTRAINT "UQ_EMAIL"'
    )


def test_constraint_add_is_refused_because_frozen_branch_kind_is_lost(dialect):
    request = TableConstraintChangeRequest(
        table_name="events",
        old_constraints=(),
        new_constraints=(_constraint("uq_created"),),
    )
    answer = dialect.suggest_table_constraint_change(request)
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert "branch" in _reason(dialect.suggest_table_constraint_change, _constraint_change_module)


def test_constraint_mixed_add_and_drop_is_refused(dialect):
    request = TableConstraintChangeRequest(
        table_name="events",
        old_constraints=(_constraint("uq_old"),),
        new_constraints=(_constraint("uq_new"),),
    )
    assert dialect.suggest_table_constraint_change(request).status is SuggestionAnswerStatus.REFUSED


def test_constraint_unnamed_drop_and_no_name_are_refused(dialect):
    unnamed = TableConstraintChangeRequest(
        table_name="events", old_constraints=(_constraint(None),), new_constraints=()
    )
    assert dialect.suggest_table_constraint_change(unnamed).status is SuggestionAnswerStatus.REFUSED
    no_table = TableConstraintChangeRequest(
        table_name="", old_constraints=(_constraint("uq_created"),), new_constraints=()
    )
    assert dialect.suggest_table_constraint_change(no_table).status is SuggestionAnswerStatus.REFUSED


def test_constraint_no_change_is_absent(dialect):
    same = _constraint("uq_created")
    request = TableConstraintChangeRequest(
        table_name="events", old_constraints=(same,), new_constraints=(same,)
    )
    answer = dialect.suggest_table_constraint_change(request)
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.operations == ()


# --- table_index_change ---------------------------------------------------


def test_index_create_returns_real_create_index_statement(dialect):
    request = TableIndexChangeRequest(
        table_name="events",
        old_indexes=(),
        new_indexes=(_index("idx_created", columns=("created_at", "id"), unique=True),),
    )
    answer = dialect.suggest_table_index_change(request)
    assert answer.is_actionable
    assert len(answer.operations) == 1
    assert isinstance(answer.operations[0], CreateIndexStatement)
    assert _sql(answer.operations) == (
        'CREATE UNIQUE INDEX "IDX_CREATED" ON "EVENTS" ("CREATED_AT", "ID")'
    )


def test_index_drop_returns_real_drop_index_statement(dialect):
    request = TableIndexChangeRequest(
        table_name="events",
        old_indexes=(_index("idx_created"),),
        new_indexes=(),
    )
    answer = dialect.suggest_table_index_change(request)
    assert len(answer.operations) == 1
    assert isinstance(answer.operations[0], DropIndexStatement)
    assert answer.operations[0].index.name == "idx_created"
    assert _sql(answer.operations) == 'DROP INDEX "IDX_CREATED"'


def test_index_replace_drops_before_creating(dialect):
    request = TableIndexChangeRequest(
        table_name="events",
        old_indexes=(_index("idx_created"),),
        new_indexes=(_index("idx_created", columns=("id",)),),
    )
    answer = dialect.suggest_table_index_change(request)
    assert isinstance(answer.operations[0], DropIndexStatement)
    assert isinstance(answer.operations[1], CreateIndexStatement)
    assert _sql(answer.operations) == (
        'DROP INDEX "IDX_CREATED" CREATE INDEX "IDX_CREATED" ON "EVENTS" ("ID")'
    )


def test_index_no_change_is_absent(dialect):
    same = _index("idx_created")
    request = TableIndexChangeRequest(
        table_name="events", old_indexes=(same,), new_indexes=(same,)
    )
    answer = dialect.suggest_table_index_change(request)
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.operations == ()


@pytest.mark.parametrize(
    "options",
    (
        {"type": "BTREE"},
        {"include_columns": ["id"]},
        {"partial_condition": "c"},
        {"tablespace": "ts"},
        {"concurrent": True},
        {"columns": (("--params", ()),)},  # functional column cannot be rebuilt
    ),
)
def test_index_unspellable_options_are_refused_with_reasons(dialect, options):
    request = TableIndexChangeRequest(
        table_name="events", old_indexes=(), new_indexes=(_index("idx_created", **options),)
    )
    assert dialect.suggest_table_index_change(request).status is SuggestionAnswerStatus.REFUSED
    reason = _reason(dialect.suggest_table_index_change, _index_change_module)
    assert "create index" in reason and "grammar" in reason


def test_index_if_not_exists_gate_follows_two_anchors():
    request = TableIndexChangeRequest(
        table_name="events",
        old_indexes=(),
        new_indexes=(_index("idx_created", if_not_exists=True),),
    )
    # 23ai: native IF NOT EXISTS is in the base release.
    assert _sql(OracleDialect(version=(23, 1, 0)).suggest_table_index_change(request).operations) == (
        'CREATE INDEX IF NOT EXISTS "IDX_CREATED" ON "EVENTS" ("CREATED_AT")'
    )
    # Below the two anchors the clause is ORA-00922, so the answer is a refusal.
    for version in ((19, 27, 0), (21, 3, 0)):
        assert (
            OracleDialect(version=version).suggest_table_index_change(request).status
            is SuggestionAnswerStatus.REFUSED
        )
    # 19c is answered only at RU 28 or later (VERSION_FULL / ru_version).
    assert (
        OracleDialect(version=(19, 0, 0), version_full=(19, 27, 0, 0, 0))
        .suggest_table_index_change(request)
        .status
        is SuggestionAnswerStatus.REFUSED
    )
    assert (
        _sql(
            OracleDialect(version=(19, 0, 0), version_full=(19, 28, 0, 0, 0))
            .suggest_table_index_change(request)
            .operations
        )
        == 'CREATE INDEX IF NOT EXISTS "IDX_CREATED" ON "EVENTS" ("CREATED_AT")'
    )


def test_index_drop_if_exists_gate_follows_two_anchors():
    request = TableIndexChangeRequest(
        table_name="events",
        old_indexes=(_index("idx_created", if_exists=True),),
        new_indexes=(),
    )
    assert _sql(OracleDialect(version=(23, 1, 0)).suggest_table_index_change(request).operations) == (
        'DROP INDEX IF EXISTS "IDX_CREATED"'
    )
    assert (
        OracleDialect(version=(21, 3, 0)).suggest_table_index_change(request).status
        is SuggestionAnswerStatus.REFUSED
    )
    assert (
        OracleDialect(version=(19, 0, 0), version_full=(19, 27, 0, 0, 0))
        .suggest_table_index_change(request)
        .status
        is SuggestionAnswerStatus.REFUSED
    )
    assert (
        _sql(
            OracleDialect(version=(19, 0, 0), version_full=(19, 28, 0, 0, 0))
            .suggest_table_index_change(request)
            .operations
        )
        == 'DROP INDEX IF EXISTS "IDX_CREATED"'
    )


def test_index_empty_table_and_bad_projection_are_refused(dialect):
    no_table = TableIndexChangeRequest(
        table_name="", old_indexes=(), new_indexes=(_index("idx_created"),)
    )
    assert dialect.suggest_table_index_change(no_table).status is SuggestionAnswerStatus.REFUSED
    malformed = TableIndexChangeRequest(
        table_name="events", old_indexes=("not-a-projection",), new_indexes=()
    )
    assert dialect.suggest_table_index_change(malformed).status is SuggestionAnswerStatus.REFUSED


# --- partition_scheme_change ---------------------------------------------


def test_partition_scheme_no_change_is_absent(dialect):
    same = _partition("HASH", count=4)
    request = PartitionSchemeChangeRequest(
        table_name="events", old_partition=same, new_partition=same
    )
    answer = dialect.suggest_partition_scheme_change(request)
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.operations == ()
    neither = PartitionSchemeChangeRequest(
        table_name="events", old_partition=None, new_partition=None
    )
    assert dialect.suggest_partition_scheme_change(neither).operations == ()


def test_partition_hash_shrink_by_one_reuses_coalesce(dialect):
    request = PartitionSchemeChangeRequest(
        table_name="events",
        old_partition=_partition("HASH", count=4),
        new_partition=_partition("HASH", count=3),
    )
    answer = dialect.suggest_partition_scheme_change(request)
    assert answer.is_actionable
    assert len(answer.operations) == 1
    assert isinstance(answer.operations[0], OracleCoalescePartitionExpression)
    assert _sql(answer.operations) == 'ALTER TABLE "EVENTS" COALESCE PARTITION'


@pytest.mark.parametrize(
    "old,new",
    (
        (_partition("HASH", count=4), _partition("HASH", count=5)),  # grow
        (_partition("HASH", count=4), _partition("HASH", count=2)),  # shrink by two
        (_partition("HASH", count=4), _partition("RANGE", count=4)),  # method change
        (_partition("RANGE"), _partition("RANGE", count=3)),  # non-HASH change
        (None, _partition("HASH", count=4)),  # add partitioning
        (_partition("HASH", count=4), None),  # drop partitioning
    ),
)
def test_partition_scheme_unsupported_changes_are_refused(dialect, old, new):
    request = PartitionSchemeChangeRequest(
        table_name="events", old_partition=old, new_partition=new
    )
    assert dialect.suggest_partition_scheme_change(request).status is SuggestionAnswerStatus.REFUSED
    reason = _reason(dialect.suggest_partition_scheme_change, _partition_scheme_module)
    assert "coalesce" in reason and "count-less" in reason and "hash-only" in reason


# --- enriched live-declaration context -------------------------------------
#
# The frozen projection loses the ``TableConstraint`` branch class, which is
# why the frozen-only requests above are declined. The enriched request carries
# the original declaration instead; these tests recover the ADD answers that
# were refused only for lack of context, while re-checking every safety guard.


def _live_unique(dialect, name="uq_created", columns=("created_at",)):
    return TableConstraint(
        dialect,
        branch=TableUniqueConstraint(dialect, list(columns)),
        name=name,
    )


def _enriched_add(dialect, declaration):
    """A request whose only change is an added constraint, frozen AND live."""
    name = getattr(declaration, "name", None) or "new_constraint"
    return TableConstraintChangeRequest(
        table_name="events",
        old_constraints=(),
        new_constraints=(_constraint(name),),
        new_constraint_declarations=(declaration,),
    )


def test_enriched_unique_add_returns_real_add_constraint_statement(dialect):
    request = _enriched_add(dialect, _live_unique(dialect))
    answer = dialect.suggest_table_constraint_change(request)
    assert answer.is_actionable
    assert len(answer.operations) == 1
    statement = answer.operations[0]
    assert isinstance(statement, AlterTableStatement)
    assert statement.action is not None
    action = statement.action
    assert isinstance(action, AddTableConstraintAction)
    # The branch kind survived the freeze and travels into the real node.
    assert isinstance(action.constraint.branch, TableUniqueConstraint)
    assert _sql(answer.operations) == (
        'ALTER TABLE "EVENTS" ADD CONSTRAINT "UQ_CREATED" UNIQUE ("CREATED_AT")'
    )


def test_enriched_primary_key_add_keeps_branch_kind_and_sql(dialect):
    declaration = TableConstraint(
        dialect, branch=TablePrimaryKeyConstraint(dialect, ["id"]), name="pk_events"
    )
    answer = dialect.suggest_table_constraint_change(_enriched_add(dialect, declaration))
    assert answer.is_actionable
    assert isinstance(answer.operations[0].action.constraint.branch, TablePrimaryKeyConstraint)
    assert _sql(answer.operations) == (
        'ALTER TABLE "EVENTS" ADD CONSTRAINT "PK_EVENTS" PRIMARY KEY ("ID")'
    )


def test_enriched_check_add_keeps_branch_kind_and_sql(dialect):
    # Column-to-column predicate: the rendered CHECK carries no bind parameter,
    # which is the shape a DDL predicate must have.
    predicate = ComparisonPredicate(dialect, ">", Column(dialect, "a"), Column(dialect, "b"))
    declaration = TableConstraint(
        dialect, branch=TableCheckConstraint(dialect, predicate), name="ck_check"
    )
    answer = dialect.suggest_table_constraint_change(_enriched_add(dialect, declaration))
    assert answer.is_actionable
    assert isinstance(answer.operations[0].action.constraint.branch, TableCheckConstraint)
    assert _sql(answer.operations) == (
        'ALTER TABLE "EVENTS" ADD CONSTRAINT "CK_CHECK" CHECK ("A" > "B")'
    )


def test_enriched_foreign_key_add_keeps_branch_kind_and_sql(dialect):
    declaration = ForeignKeyConstraint(
        dialect,
        columns=["created_at"],
        foreign_key_table=Table(dialect, "parents"),
        foreign_key_columns=["id"],
        name="fk_created",
    )
    answer = dialect.suggest_table_constraint_change(_enriched_add(dialect, declaration))
    assert answer.is_actionable
    assert isinstance(answer.operations[0].action.constraint.branch, TableForeignKeyConstraint)
    assert _sql(answer.operations) == (
        'ALTER TABLE "EVENTS" ADD CONSTRAINT "FK_CREATED" '
        'FOREIGN KEY ("CREATED_AT") REFERENCES "PARENTS"("ID")'
    )


def test_enriched_exclude_add_is_refused_without_a_spelling(dialect):
    declaration = TableConstraint(
        dialect, branch=TableExcludeConstraint(dialect, ["created_at"]), name="ex_created"
    )
    answer = dialect.suggest_table_constraint_change(_enriched_add(dialect, declaration))
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert not dialect.supports_exclude_constraint()


def test_enriched_unspellable_traits_are_refused(dialect):
    predicate = ComparisonPredicate(dialect, ">", Column(dialect, "a"), Column(dialect, "b"))
    not_valid = TableConstraint(
        dialect,
        branch=TableCheckConstraint(dialect, predicate),
        name="ck_check",
        validation=ConstraintValidation.NOVALIDATE,
    )
    enforced = TableConstraint(
        dialect,
        branch=TableUniqueConstraint(dialect, ["created_at"]),
        name="uq_created",
        enforced=True,
    )
    fk_match = ForeignKeyConstraint(
        dialect,
        columns=["created_at"],
        foreign_key_table=Table(dialect, "parents"),
        foreign_key_columns=["id"],
        name="fk_created",
        match_type=ForeignKeyMatchType.FULL,
    )
    fk_on_update = ForeignKeyConstraint(
        dialect,
        columns=["created_at"],
        foreign_key_table=Table(dialect, "parents"),
        foreign_key_columns=["id"],
        name="fk_created",
        on_update=ReferentialAction.CASCADE,
    )
    fk_restrict = ForeignKeyConstraint(
        dialect,
        columns=["created_at"],
        foreign_key_table=Table(dialect, "parents"),
        foreign_key_columns=["id"],
        name="fk_created",
        on_delete=ReferentialAction.RESTRICT,
    )
    for declaration in (not_valid, enforced, fk_match, fk_on_update, fk_restrict):
        assert (
            dialect.suggest_table_constraint_change(
                _enriched_add(dialect, declaration)
            ).status
            is SuggestionAnswerStatus.REFUSED
        )


def test_enriched_fk_with_supported_cascade_is_spellable(dialect):
    declaration = ForeignKeyConstraint(
        dialect,
        columns=["created_at"],
        foreign_key_table=Table(dialect, "parents"),
        foreign_key_columns=["id"],
        name="fk_created",
        on_delete=ReferentialAction.CASCADE,
    )
    answer = dialect.suggest_table_constraint_change(_enriched_add(dialect, declaration))
    assert answer.is_actionable
    assert _sql(answer.operations) == (
        'ALTER TABLE "EVENTS" ADD CONSTRAINT "FK_CREATED" '
        'FOREIGN KEY ("CREATED_AT") REFERENCES "PARENTS"("ID") ON DELETE CASCADE'
    )


def test_enriched_mixed_drop_then_add_is_one_action_per_statement(dialect):
    request = TableConstraintChangeRequest(
        table_name="events",
        old_constraints=(_constraint("uq_old"),),
        new_constraints=(_constraint("uq_created"),),
        old_constraint_declarations=(_live_unique(dialect, name="uq_old"),),
        new_constraint_declarations=(_live_unique(dialect),),
    )
    answer = dialect.suggest_table_constraint_change(request)
    assert answer.is_actionable
    assert len(answer.operations) == 2
    assert all(op.action is not None for op in answer.operations)
    assert isinstance(answer.operations[0].action, DropTableConstraintAction)
    assert isinstance(answer.operations[1].action, AddTableConstraintAction)
    assert _sql(answer.operations) == (
        'ALTER TABLE "EVENTS" DROP CONSTRAINT "UQ_OLD" '
        'ALTER TABLE "EVENTS" ADD CONSTRAINT "UQ_CREATED" UNIQUE ("CREATED_AT")'
    )


def test_enrichment_preserves_absence_and_frozen_value(dialect):
    declaration = _live_unique(dialect)
    no_change = TableConstraintChangeRequest(
        table_name="events",
        old_constraints=(_constraint("uq_created"),),
        new_constraints=(_constraint("uq_created"),),
        old_constraint_declarations=(declaration,),
        new_constraint_declarations=(declaration,),
    )
    answer = dialect.suggest_table_constraint_change(no_change)
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.operations == ()
    answer = dialect.suggest_table_constraint_change(_enriched_add(dialect, declaration))
    assert dataclasses.is_dataclass(answer)
    assert answer.is_actionable
    with pytest.raises(dataclasses.FrozenInstanceError):
        answer.operations = ()


def test_enriched_column_reorder_stays_refused(dialect):
    # Full typed definitions do not give Oracle a column-position clause.
    from rhosocial.activerecord.backend.expression.statements import ColumnDefinition
    from rhosocial.activerecord.backend.expression.types import IntegerType

    column = ColumnDefinition(dialect, name="id", data_type=IntegerType(dialect))
    request = ColumnReorderRequest(
        table_name="events",
        old_order=("id", "created_at"),
        new_order=("created_at", "id"),
        reordered_columns=("id", "created_at"),
        old_fields={"id": column, "created_at": column},
        new_fields={"id": column, "created_at": column},
    )
    answer = dialect.suggest_column_reorder(request)
    assert answer.status is SuggestionAnswerStatus.REFUSED


def test_enriched_index_answers_are_unchanged(dialect):
    request = TableIndexChangeRequest(
        table_name="events",
        old_indexes=(),
        new_indexes=(_index("idx_created", columns=("created_at", "id"), unique=True),),
        new_index_declarations=(object(),),  # unused: index answer reads the projection
    )
    answer = dialect.suggest_table_index_change(request)
    assert answer.is_actionable
    assert _sql(answer.operations) == (
        'CREATE UNIQUE INDEX "IDX_CREATED" ON "EVENTS" ("CREATED_AT", "ID")'
    )


def test_enriched_partition_hash_shrink_stays_count_less_coalesce(dialect):
    request = PartitionSchemeChangeRequest(
        table_name="events",
        old_partition=_partition("HASH", count=4),
        new_partition=_partition("HASH", count=3),
        old_partition_declaration=object(),  # unused: the answer reads the projections
        new_partition_declaration=object(),
    )
    answer = dialect.suggest_partition_scheme_change(request)
    assert answer.is_actionable
    assert len(answer.operations) == 1
    assert isinstance(answer.operations[0], OracleCoalescePartitionExpression)
    assert _sql(answer.operations) == 'ALTER TABLE "EVENTS" COALESCE PARTITION'


# --- refusal reports ------------------------------------------------------


def test_every_refusal_carries_a_reason_alternatives_and_full_report(dialect):
    cases = (
        (
            "suggest_column_reorder",
            ColumnReorderRequest(
                table_name="events", old_order=("id",), new_order=("created_at",)
            ),
        ),
        (
            "suggest_table_constraint_change",
            TableConstraintChangeRequest(
                table_name="events", new_constraints=(_constraint("uq_new"),)
            ),
        ),
        (
            "suggest_table_index_change",
            TableIndexChangeRequest(
                table_name="events", new_indexes=(_index("idx_created", type="BTREE"),)
            ),
        ),
        (
            "suggest_partition_scheme_change",
            PartitionSchemeChangeRequest(
                table_name="events",
                old_partition=_partition("HASH", count=4),
                new_partition=_partition("HASH", count=5),
            ),
        ),
    )
    for method, request in cases:
        answer = getattr(dialect, method)(request)
        assert answer.status is SuggestionAnswerStatus.REFUSED
        assert answer.reason
        assert answer.alternatives
        assert tuple(report.name for report in answer.property_reports) == REPORTED_FIELDS[method]
        # A refusal names closed vocabulary members, never free strings, and
        # every member it names is a member of the change-point family.
        assert answer.alternatives == REFUSAL_ALTERNATIVES[method]
        assert all(
            isinstance(alternative, ChangePointFallback) for alternative in answer.alternatives
        )


# The mechanism kind each refusal points at, and the prose that says what the
# caller does instead: the words that used to ride in the alternatives string.
REFUSAL_ALTERNATIVES = {
    "suggest_column_reorder": (ChangePointFallback.REBUILD,),
    "suggest_table_constraint_change": (ChangePointFallback.SUPPLY_DECLARATION,),
    "suggest_table_index_change": (ChangePointFallback.SEPARATE_STATEMENT,),
    "suggest_partition_scheme_change": (ChangePointFallback.REBUILD,),
}
REFUSAL_PROSE = {
    "suggest_column_reorder": "a reorder needs a table rebuild",
    "suggest_table_constraint_change": "supply the live TableConstraint declaration",
    "suggest_table_index_change": "use manual index DDL instead",
    "suggest_partition_scheme_change": "needs a table rebuild",
}


def test_refusal_reasons_keep_the_words_the_alternatives_used_to_carry(dialect):
    for method, request in (
        (
            "suggest_column_reorder",
            ColumnReorderRequest(
                table_name="events", old_order=("id",), new_order=("created_at",)
            ),
        ),
        (
            "suggest_table_constraint_change",
            TableConstraintChangeRequest(
                table_name="events", new_constraints=(_constraint("uq_new"),)
            ),
        ),
        (
            "suggest_table_index_change",
            TableIndexChangeRequest(
                table_name="events", new_indexes=(_index("idx_created", type="BTREE"),)
            ),
        ),
        (
            "suggest_partition_scheme_change",
            PartitionSchemeChangeRequest(
                table_name="events",
                old_partition=_partition("HASH", count=4),
                new_partition=_partition("HASH", count=5),
            ),
        ),
    ):
        answer = getattr(dialect, method)(request)
        assert REFUSAL_PROSE[method] in answer.reason


def test_a_refusal_names_the_property_it_could_not_honour(dialect):
    declaration = TableConstraint(
        dialect, branch=TableExcludeConstraint(dialect, ["created_at"]), name="ex_created"
    )
    answer = dialect.suggest_table_constraint_change(_enriched_add(dialect, declaration))
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.reason and "EXCLUDE" in answer.reason
    reports = {report.name: report for report in answer.property_reports}
    assert reports["new_constraints"].honoured is False
    assert reports["new_constraints"].reason == answer.reason


def test_an_action_answer_reports_every_property_as_honoured(dialect):
    request = TableIndexChangeRequest(
        table_name="events", new_indexes=(_index("idx_created", columns=("created_at",)),)
    )
    answer = dialect.suggest_table_index_change(request)
    assert answer.is_actionable
    assert tuple(report.name for report in answer.property_reports) == (
        REPORTED_FIELDS["suggest_table_index_change"]
    )
    assert all(report.honoured for report in answer.property_reports)


def test_adding_or_removing_partitioning_reports_the_absent_side(dialect):
    added = PartitionSchemeChangeRequest(
        table_name="events", old_partition=None, new_partition=_partition("HASH", count=4)
    )
    answer = dialect.suggest_partition_scheme_change(added)
    assert answer.status is SuggestionAnswerStatus.REFUSED
    reports = {report.name: report for report in answer.property_reports}
    assert reports["old_partition"].honoured is False
    assert reports["old_partition"].reason == answer.reason
