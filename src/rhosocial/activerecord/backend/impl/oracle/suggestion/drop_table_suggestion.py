# src/rhosocial/activerecord/backend/impl/oracle/suggestion/drop_table_suggestion.py
"""Oracle's DROP TABLE suggestion."""

from __future__ import annotations

from ....expression.objects import Sequence, Table
from ....expression.statements import DropSequenceStatement, DropTableStatement
from ....suggestion import (
    ChangePointFallback,
    DropTableRequest,
    DropTableSuggestion,
    PartitionProperty,
    SuggestionAnswerStatus,
    SuggestionValueState,
    TableStepRole,
    chain_advisories,
    dependent_constraint_statements,
    drop_table_steps,
    dialect_transactional_ddl,
    failure_policy,
    has_plan_facts,
    partition_property_reports,
    sequence_dispositions,
    supplied_properties,
)

__all__ = ["OracleDropTableSuggestionMixin"]


class OracleDropTableSuggestionMixin:
    """Render the supplied table reference as one inline DROP TABLE statement.

    With dependent facts the answer becomes the reverse of the create order:
    inbound foreign keys first, then the table, then the sequences that
    outlive it. Oracle has no ``OWNED BY``: a sequence survives a table drop,
    so an owned sequence is reported as kept and an externally owned one gets
    its own drop step.

    Oracle DDL is not transactional: a multi-step chain still runs, but it
    carries the non-transactional advisories and stops-and-reports on failure.
    """

    def suggest_drop_table(self, request: DropTableRequest) -> DropTableSuggestion:
        # The partition table-drop adapter reuses this method with a
        # PartitionTableDropRequest, which carries none of the drop-time facts.
        table = request.table
        is_drop = isinstance(request, DropTableRequest)
        if_exists = request.if_exists if is_drop else False
        cascade = request.cascade if is_drop else False
        restrict = request.restrict if is_drop else False
        purge = request.purge if is_drop else False
        statement = (
            DropTableStatement(
                self,
                table,
                if_exists=if_exists,
                cascade=cascade,
                restrict=restrict,
                purge=purge,
            )
            if isinstance(table, Table)
            else None
        )
        supported = statement is not None and self.supports_drop_table()
        partition_names = {str(item) for item in PartitionProperty}
        reports = partition_property_reports(
            request.requested,
            ((PartitionProperty.TABLE,) if table is not None else ())
            + supplied_properties(request),
            {
                name: (
                    "DROP TABLE needs an expression Table reference"
                    if str(name) in partition_names
                    else "the requested DROP TABLE property was not supplied"
                )
                for name in request.requested
            },
        )
        transactional = dialect_transactional_ddl(self)
        owned_sequences = tuple(request.owned_sequences or ()) if is_drop else ()
        external_sequences = tuple(request.external_sequences or ()) if is_drop else ()
        dispositions = (
            sequence_dispositions(self, owned_sequences, external_sequences) if supported else ()
        )
        steps = ()
        if supported and has_plan_facts(request):
            dependent = (
                tuple(request.inbound_foreign_keys or ()) if is_drop else ()
            )
            sequences = tuple(
                (name, DropSequenceStatement(self, Sequence(self, name)))
                for name in external_sequences
            )
            steps = drop_table_steps(
                dependent_constraints=dependent,
                dependent_statements=dependent_constraint_statements(self, dependent),
                table_statement=statement,
                sequences=sequences,
            )
        step_count = len(steps) if steps else 1
        single_table_step = len(steps) == 1 and steps[0].role is TableStepRole.TABLE
        statements = (
            tuple(step.statement for step in steps if step.statement is not None)
            if steps
            else ((statement,) if supported else ())
        )
        if supported:
            alternatives = ()
            reason = ""
        elif not isinstance(table, Table):
            alternatives = (ChangePointFallback.SUPPLY_DECLARATION,)
            reason = "DROP TABLE needs an expression Table reference"
        else:
            alternatives = (ChangePointFallback.MIGRATION,)
            reason = "this Oracle dialect cannot drop a table"
        return DropTableSuggestion(
            status=(
                SuggestionAnswerStatus.SATISFIED if supported else SuggestionAnswerStatus.REFUSED
            ),
            state=SuggestionValueState.VALUED if supported else SuggestionValueState.ABSENT,
            statements=statements,
            inline=supported and (not steps or single_table_step),
            transactional_ddl=transactional,
            property_reports=reports,
            steps=steps,
            failure_policy=failure_policy(transactional, step_count),
            advisories=chain_advisories(transactional, step_count),
            owned_sequences=owned_sequences,
            external_sequences=external_sequences,
            sequence_dispositions=dispositions,
            alternatives=alternatives,
            reason=reason,
        )
