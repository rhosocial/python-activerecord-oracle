# src/rhosocial/activerecord/backend/impl/oracle/suggestion/alter_table_suggestion.py
"""Oracle's ALTER TABLE plan.

Oracle can add, drop and rename a column, create/drop an index, add/drop a
constraint, comment on a table or column, create/drop a sequence, rename the
table and alter the partition scheme.  Its DDL commits each statement on its
own, so a multi-step chain is ``STOP_AND_REPORT`` with the usual advisories.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from ....expression.objects import Index, Sequence, Table
from ....suggestion import (
    AlterStep,
    AlterStepRole,
    AlterTableSuggestion,
    ChangePointFallback,
    CommentTarget,
    IndexShape,
    SuggestionAnswerStatus,
    SuggestionValueState,
    TableObjectOperation,
    chain_advisories,
    create_index_statements,
    dialect_transactional_ddl,
    failure_policy,
    suggestion_property_reports,
)
from ..expression.statements.comment import OracleCommentObjectType, OracleCommentOnStatement

if TYPE_CHECKING:  # pragma: no cover
    from ....suggestion import AlterTableRequest

__all__ = ["OracleAlterTableSuggestionMixin"]


class OracleAlterTableSuggestionMixin:
    """Answer Oracle's in-place ALTER chain, or the route it needs instead."""

    def suggest_alter_table(self, request: "AlterTableRequest") -> AlterTableSuggestion:
        if not isinstance(request.table, Table):
            return AlterTableSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                alternatives=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="ALTER TABLE needs an expression Table reference",
            )
        if request.table_options is not None:
            return AlterTableSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                alternatives=(ChangePointFallback.OTHER_CLAUSE,),
                reason="Oracle table options have no portable ALTER expression",
            )

        from ....expression.statements import (
            AddColumnAction,
            AddTableConstraintAction,
            AlterTableStatement,
            CreateSequenceStatement,
            DropColumnAction,
            DropIndexAction,
            DropSequenceStatement,
            DropTableConstraintAction,
            RenameColumnAction,
            RenameTableAction,
        )

        table = request.table
        sequence_create = []
        drops = []
        changes = []
        additions = []
        comments = []
        partition = []
        sequence_drop = []
        rename = []

        for sequence in request.sequences:
            target = sequence.new_name or sequence.name
            if sequence.operation is TableObjectOperation.DROP:
                sequence_drop.append(
                    AlterStep(
                        AlterStepRole.SEQUENCE_DROP,
                        DropSequenceStatement(self, Sequence(self, sequence.name)),
                        target=sequence.name,
                    )
                )
            elif sequence.operation is TableObjectOperation.CREATE:
                statement = None
                if sequence.name:
                    statement = CreateSequenceStatement(self, Sequence(self, sequence.name))
                sequence_create.append(
                    AlterStep(AlterStepRole.SEQUENCE_CREATE, statement, target=target)
                )
            else:
                sequence_drop.append(
                    AlterStep(
                        AlterStepRole.SEQUENCE_DROP,
                        DropSequenceStatement(self, Sequence(self, sequence.name)),
                        target=sequence.name,
                    )
                )
                statement = None
                if target:
                    statement = CreateSequenceStatement(self, Sequence(self, target))
                sequence_create.append(
                    AlterStep(AlterStepRole.SEQUENCE_CREATE, statement, target=target)
                )

        for column in request.columns:
            if column.operation is TableObjectOperation.DROP:
                drops.append(
                    AlterStep(
                        AlterStepRole.DROP_COLUMN,
                        AlterTableStatement(self, table, DropColumnAction(self, column.name)),
                        target=column.name,
                    )
                )
            elif column.operation is TableObjectOperation.RENAME:
                statement = None
                if self.supports_rename_column():
                    statement = AlterTableStatement(
                        self,
                        table,
                        RenameColumnAction(
                            self,
                            old_name=column.name,
                            new_name=column.new_name,
                        ),
                    )
                changes.append(
                    AlterStep(AlterStepRole.RENAME_COLUMN, statement, target=column.new_name)
                )
            elif column.operation is TableObjectOperation.CREATE:
                statement = None
                if column.new_declaration is not None:
                    statement = AlterTableStatement(
                        self,
                        table,
                        AddColumnAction(self, column.new_declaration),
                    )
                additions.append(AlterStep(AlterStepRole.ADD_COLUMN, statement, target=column.name))
            elif column.operation is TableObjectOperation.REORDER:
                changes.append(AlterStep(AlterStepRole.REORDER_COLUMN, target=column.name))
            else:
                changes.append(AlterStep(AlterStepRole.MODIFY_COLUMN, target=column.name))

        for index in request.indexes:
            if index.operation is TableObjectOperation.DROP:
                drops.append(
                    AlterStep(
                        AlterStepRole.DROP_INDEX,
                        AlterTableStatement(
                            self, table, DropIndexAction(self, Index(self, index.name))
                        ),
                        target=index.name,
                    )
                )
                continue
            if index.operation in (
                TableObjectOperation.ALTER,
                TableObjectOperation.RENAME,
            ):
                drops.append(
                    AlterStep(
                        AlterStepRole.DROP_INDEX,
                        AlterTableStatement(
                            self, table, DropIndexAction(self, Index(self, index.name))
                        ),
                        target=index.name,
                    )
                )
            statement = None
            if index.declaration is not None:
                shape = IndexShape(
                    name=index.declaration.name,
                    declaration=index.declaration,
                )
                built = create_index_statements(self, table, (shape,))
                statement = built[0] if built else None
            additions.append(
                AlterStep(AlterStepRole.ADD_INDEX, statement, target=index.new_name or index.name)
            )

        for constraint in request.constraints:
            target = constraint.name or str(constraint.kind)
            if constraint.operation is TableObjectOperation.DROP:
                drops.append(
                    AlterStep(
                        AlterStepRole.DROP_CONSTRAINT,
                        AlterTableStatement(
                            self,
                            table,
                            DropTableConstraintAction(
                                self,
                                constraint_name=constraint.name,
                                constraint=constraint.old_declaration,
                            ),
                        ),
                        target=target,
                    )
                )
                continue
            if constraint.operation in (
                TableObjectOperation.ALTER,
                TableObjectOperation.RENAME,
            ):
                drops.append(
                    AlterStep(
                        AlterStepRole.DROP_CONSTRAINT,
                        AlterTableStatement(
                            self,
                            table,
                            DropTableConstraintAction(
                                self,
                                constraint_name=constraint.name,
                                constraint=constraint.old_declaration,
                            ),
                        ),
                        target=target,
                    )
                )
            statement = None
            if constraint.declaration is not None:
                statement = AlterTableStatement(
                    self, table, AddTableConstraintAction(self, constraint.declaration)
                )
            additions.append(
                AlterStep(
                    AlterStepRole.ADD_CONSTRAINT,
                    statement,
                    target=constraint.new_name or target,
                )
            )

        if request.primary_key is not None:
            primary = request.primary_key
            target = primary.name or str(primary.kind)
            statement = None
            if primary.old_declaration is not None:
                statement = AlterTableStatement(
                    self,
                    table,
                    DropTableConstraintAction(
                        self,
                        constraint_name=primary.name,
                        constraint=primary.old_declaration,
                    ),
                )
            drops.append(AlterStep(AlterStepRole.DROP_CONSTRAINT, statement, target=target))
            statement = None
            if primary.declaration is not None:
                statement = AlterTableStatement(
                    self, table, AddTableConstraintAction(self, primary.declaration)
                )
            additions.append(AlterStep(AlterStepRole.ADD_CONSTRAINT, statement, target=target))

        comments.extend(self._comment_steps(request.comments, table))
        if request.partition is not None:
            if self.supports_table_partitioning():
                partition.append(AlterStep(AlterStepRole.PARTITION_CHANGE, target="partition"))
            else:
                return AlterTableSuggestion(
                    status=SuggestionAnswerStatus.REFUSED,
                    state=SuggestionValueState.ABSENT,
                    alternatives=(ChangePointFallback.MIGRATION,),
                    reason="this Oracle dialect has no table partitioning",
                )
        if request.rename:
            rename.append(
                AlterStep(
                    AlterStepRole.RENAME_TABLE,
                    AlterTableStatement(
                        self,
                        table,
                        RenameTableAction(self, table.name, request.rename),
                    ),
                    target=request.rename,
                )
            )

        steps = tuple(
            sequence_create
            + drops
            + changes
            + additions
            + comments
            + partition
            + sequence_drop
            + rename
        )
        requires_data = any(
            column.needs_backfill or column.data_change for column in request.columns
        )
        transactional = dialect_transactional_ddl(self)
        honoured = tuple(item.value for item in request.requested)
        return AlterTableSuggestion(
            status=SuggestionAnswerStatus.SATISFIED,
            state=SuggestionValueState.ABSORBED,
            steps=steps,
            ordered=True,
            failure_policy=failure_policy(transactional, len(steps) or 1),
            advisories=chain_advisories(transactional, len(steps) or 1),
            property_reports=suggestion_property_reports(honoured, honoured),
            requires_data=requires_data,
        )

    def _comment_steps(self, comments, table) -> list:
        steps = []
        for comment in comments or ():
            target = comment.column or "table"
            column = comment.column if comment.target is CommentTarget.COLUMN else None
            text = None if comment.clear else comment.new_text
            statement = OracleCommentOnStatement(
                self,
                OracleCommentObjectType.COLUMN if column else OracleCommentObjectType.TABLE,
                table,
                text,
                column=column,
            )
            steps.append(AlterStep(AlterStepRole.COMMENT, statement, target=target))
        return steps
