# src/rhosocial/activerecord/backend/impl/oracle/suggestion/create_table_suggestion.py
"""Oracle's CREATE TABLE declaration suggestion."""

from __future__ import annotations

from ....expression.objects import Table
from ....suggestion import (
    ChangePointFallback,
    ConstraintKind,
    CreateTableRequest,
    CreateTableSuggestion,
    PartitionBuildRequest,
    PartitionProperty,
    SuggestionAnswerStatus,
    SuggestionValueState,
    TableStep,
    TableStepRole,
    chain_advisories,
    comment_statements,
    constraint_step_statements,
    create_index_statements,
    create_table_steps,
    dialect_transactional_ddl,
    failure_policy,
    generated_key_object,
    has_plan_facts,
    partition_property_reports,
    supplied_properties,
)
from ....suggestion.protocols import GeneratedKeySuggestionSupport

__all__ = ["OracleCreateTableSuggestionMixin"]


class OracleCreateTableSuggestionMixin:
    """Plan Oracle's CREATE TABLE chain.

    Oracle keeps the partition and subpartition declaration inline in the
    table statement, so it adds no partition-child steps. The declaration is
    followed by standalone ``CREATE INDEX`` / ``COMMENT ON`` statements and by
    the foreign keys, which Oracle can add with ``ALTER TABLE`` once both
    tables exist. A sequence-backed key needs its sequence object first;
    IDENTITY stays inline in the column.

    Oracle DDL is not transactional: a multi-step chain still runs, but it
    carries the non-transactional advisories and stops-and-reports on failure.
    """

    #: Oracle adds a foreign key with ``ALTER TABLE ... ADD CONSTRAINT`` after
    #: the table exists, so the plan defers it to the last step.
    defers_foreign_keys = True

    def suggest_create_table(self, request: CreateTableRequest) -> CreateTableSuggestion:
        table = request.table
        supported = isinstance(table, Table) and self.supports_create_table()
        partition_request = request.partition
        partition = self._partition_answer(partition_request)
        honoured = (
            (PartitionProperty.TABLE,) if isinstance(table, Table) else ()
        ) + supplied_properties(request)
        if partition is not None and partition.state is not SuggestionValueState.VALUED:
            # A refused/absent create answer is not an honoured partition declaration.
            honoured = tuple(name for name in honoured if str(name) != "partition")
        reports = partition_property_reports(
            request.requested,
            honoured,
            {
                name: (
                    "CREATE TABLE needs an expression Table reference"
                    if str(name) in {str(item) for item in PartitionProperty}
                    else "the requested CREATE TABLE property was not supplied"
                )
                for name in request.requested
            },
        )
        transactional = dialect_transactional_ddl(self)
        steps = ()
        layout = None
        generated_key = None
        if supported and has_plan_facts(request):
            layout = self.suggest_create_table_layout()
            generated_key_request = request.generated_key
            if generated_key_request is not None and isinstance(
                self, GeneratedKeySuggestionSupport
            ):
                generated_key = self.suggest_generated_key(generated_key_request)
            comments = request.comments
            indexes = request.indexes
            constraints = request.constraints
            foreign_keys = tuple(
                constraint
                for constraint in constraints
                if constraint.kind is ConstraintKind.FOREIGN_KEY
            )
            steps = create_table_steps(
                inline_index=layout.inline_index,
                inline_comment=layout.inline_comment,
                index_count=len(indexes),
                comment_count=((1 if comments.table else 0) + len(comments.columns)),
                foreign_key_count=(len(foreign_keys) if self.defers_foreign_keys else 0),
                generated_key_object=generated_key_object(self, generated_key),
                index_statements=create_index_statements(self, table, indexes),
                comment_statements=comment_statements(self, table, comments),
                foreign_key_statements=(
                    constraint_step_statements(self, table, foreign_keys)
                    if self.defers_foreign_keys
                    else ()
                ),
            )
            steps = self._prepend_generated_key_object(steps, generated_key)
        step_count = len(steps) if steps else 1
        single_table_step = len(steps) == 1 and steps[0].role is TableStepRole.TABLE
        if supported:
            alternatives = ()
            reason = ""
        elif not isinstance(table, Table):
            alternatives = (ChangePointFallback.SUPPLY_DECLARATION,)
            reason = "CREATE TABLE needs an expression Table reference"
        else:
            alternatives = (ChangePointFallback.MIGRATION,)
            reason = "this Oracle dialect cannot create a table"
        return CreateTableSuggestion(
            status=(
                SuggestionAnswerStatus.SATISFIED if supported else SuggestionAnswerStatus.REFUSED
            ),
            state=SuggestionValueState.ABSORBED if supported else SuggestionValueState.ABSENT,
            inline=supported and (not steps or single_table_step),
            transactional_ddl=transactional,
            property_reports=reports,
            steps=steps,
            failure_policy=failure_policy(transactional, step_count),
            advisories=chain_advisories(transactional, step_count),
            layout=layout,
            generated_key=generated_key,
            partition=partition,
            alternatives=alternatives,
            reason=reason,
        )

    # -- partition -------------------------------------------------------

    def _partition_answer(self, partition):
        """The create answer for a carried partition declaration, when one exists.

        Oracle spells the clause inline in ``CREATE TABLE``; the answer is
        attached for the caller, never turned into a step.
        """
        if partition is None:
            return None
        if not isinstance(partition, PartitionBuildRequest):
            return None
        return self.suggest_partition_build(partition)

    # -- generated key ---------------------------------------------------

    def _prepend_generated_key_object(self, steps, generated_key):
        """Keep a sequence prelude even when the caller names the sequence.

        ``generated_key_object`` materialises ``CREATE SEQUENCE`` only when the
        answer already names it; a plan whose name is the caller's still has to
        say that a sequence object comes first.
        """
        sequence = generated_key.sequence if generated_key is not None else None
        if sequence is None or not sequence.create:
            return steps
        if steps and steps[0].role is TableStepRole.GENERATED_KEY_OBJECT:
            return steps
        return (TableStep(TableStepRole.GENERATED_KEY_OBJECT, target=sequence.name),) + steps
