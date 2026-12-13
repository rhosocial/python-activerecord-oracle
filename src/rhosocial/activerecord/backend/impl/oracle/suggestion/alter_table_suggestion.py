# src/rhosocial/activerecord/backend/impl/oracle/suggestion/alter_table_suggestion.py
"""Oracle's ALTER TABLE plan.

Oracle can add, drop and rename a column, create/drop an index, add/drop a
constraint, comment on a table or column, create/drop a sequence, rename the
table and alter the partition scheme.  Its DDL commits each statement on its
own, so a multi-step chain is ``STOP_AND_REPORT`` with the usual advisories.

A column change becomes one ``ALTER TABLE ... MODIFY`` statement per changed
property: type (``MODIFY (col type)``), nullability (``MODIFY (col NOT
NULL|NULL)``) and default (``MODIFY (col DEFAULT x|DEFAULT NULL)``).  Only
differing properties are emitted: re-stating ``NOT NULL`` on a column that
already is NOT NULL fails with ORA-01442, so the declaration comparison decides
which statements exist, not the declaration itself.

Oracle has no in-place column reorder, no inline comment clause and no single
expression for a partition-scheme rewrite.  A chain with a step that carries no
expression is refused rather than applied half-way, and a reorder is refused
outright with the migration route named.
"""

from __future__ import annotations

from typing import Any, Protocol, TYPE_CHECKING, runtime_checkable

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


@runtime_checkable
class _ConstraintsHolder(Protocol):
    """A declaration that lists its column constraints."""

    constraints: Any


@runtime_checkable
class _BranchCarrier(Protocol):
    """A constraint wrapper that carries the concrete branch."""

    branch: Any


@runtime_checkable
class _Valued(Protocol):
    """A value that carries its payload as ``value``."""

    value: Any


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
        if any(column.operation is TableObjectOperation.REORDER for column in request.columns):
            return AlterTableSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                alternatives=(ChangePointFallback.MIGRATION,),
                reason=(
                    "Oracle has no in-place column reorder; a positional change "
                    "needs a table rebuild planned as a migration"
                ),
            )

        from ....expression.statements import (
            AddColumnAction,
            AddTableConstraintAction,
            AlterColumnAction,
            AlterTableStatement,
            ColumnAlterOperation,
            ColumnDefaultConstraint,
            ColumnNotNullConstraint,
            CreateSequenceStatement,
            DropColumnAction,
            DropIndexStatement,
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
        refusals = []

        commented_columns = {
            comment.column
            for comment in request.comments
            if comment.target is CommentTarget.COLUMN
        }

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
                # Handled by the refusal above; kept explicit so a future
                # branch cannot silently fall through to MODIFY.
                changes.append(AlterStep(AlterStepRole.REORDER_COLUMN, target=column.name))
            else:
                old_declaration = column.old_declaration
                new_declaration = column.new_declaration
                if old_declaration is None or new_declaration is None:
                    refusals.append(
                        f"column {column.name} needs both the old and the new declaration "
                        "to plan an in-place MODIFY"
                    )
                    continue

                modify_steps = []

                if old_declaration.data_type != new_declaration.data_type:
                    modify_steps.append(
                        AlterStep(
                            AlterStepRole.MODIFY_COLUMN,
                            AlterTableStatement(
                                self,
                                table,
                                AlterColumnAction(
                                    self,
                                    column.name,
                                    ColumnAlterOperation.SET_DATA_TYPE,
                                    new_value=new_declaration.data_type,
                                ),
                            ),
                            target=column.name,
                        )
                    )

                old_not_null = False
                old_constraints = (
                    old_declaration.constraints
                    if isinstance(old_declaration, _ConstraintsHolder)
                    else ()
                )
                for constraint in old_constraints or ():
                    branch = constraint.branch if isinstance(constraint, _BranchCarrier) else constraint
                    if isinstance(branch, ColumnNotNullConstraint):
                        old_not_null = True
                        break
                new_not_null = False
                new_constraints = (
                    new_declaration.constraints
                    if isinstance(new_declaration, _ConstraintsHolder)
                    else ()
                )
                for constraint in new_constraints or ():
                    branch = constraint.branch if isinstance(constraint, _BranchCarrier) else constraint
                    if isinstance(branch, ColumnNotNullConstraint):
                        new_not_null = True
                        break
                if old_not_null != new_not_null:
                    operation = (
                        ColumnAlterOperation.SET_NOT_NULL
                        if new_not_null
                        else ColumnAlterOperation.DROP_NOT_NULL
                    )
                    modify_steps.append(
                        AlterStep(
                            AlterStepRole.MODIFY_COLUMN,
                            AlterTableStatement(
                                self,
                                table,
                                AlterColumnAction(self, column.name, operation),
                            ),
                            target=column.name,
                        )
                    )

                old_has_default = False
                old_default = None
                for constraint in old_constraints or ():
                    branch = constraint.branch if isinstance(constraint, _BranchCarrier) else constraint
                    if isinstance(branch, ColumnDefaultConstraint):
                        old_has_default = True
                        old_default = branch.value
                        break
                new_has_default = False
                new_default = None
                for constraint in new_constraints or ():
                    branch = constraint.branch if isinstance(constraint, _BranchCarrier) else constraint
                    if isinstance(branch, ColumnDefaultConstraint):
                        new_has_default = True
                        new_default = branch.value
                        break
                default_changed = old_has_default != new_has_default
                if not default_changed and old_has_default:
                    same = old_default == new_default
                    if (
                        not same
                        and isinstance(old_default, _Valued)
                        and isinstance(new_default, _Valued)
                    ):
                        same = old_default.value == new_default.value
                    default_changed = not same
                if default_changed:
                    operation = (
                        ColumnAlterOperation.SET_DEFAULT
                        if new_has_default
                        else ColumnAlterOperation.DROP_DEFAULT
                    )
                    modify_steps.append(
                        AlterStep(
                            AlterStepRole.MODIFY_COLUMN,
                            AlterTableStatement(
                                self,
                                table,
                                AlterColumnAction(
                                    self,
                                    column.name,
                                    operation,
                                    new_value=new_default if new_has_default else None,
                                ),
                            ),
                            target=column.name,
                        )
                    )

                if not modify_steps and column.name not in commented_columns:
                    refusals.append(
                        f"column {column.name} changed in a way Oracle's MODIFY does not "
                        "carry in place; plan it as a migration"
                    )
                else:
                    changes.extend(modify_steps)

        for index in request.indexes:
            if index.operation in (
                TableObjectOperation.DROP,
                TableObjectOperation.ALTER,
                TableObjectOperation.RENAME,
            ):
                # Oracle drops an index with its own statement; ALTER TABLE
                # has no DROP INDEX production.
                drops.append(
                    AlterStep(
                        AlterStepRole.DROP_INDEX,
                        DropIndexStatement(
                            self,
                            index=Index(self, index.name),
                            table=table,
                        ),
                        target=index.name,
                    )
                )
                if index.operation is TableObjectOperation.DROP:
                    continue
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

        for comment in request.comments or ():
            target = comment.column or "table"
            comment_column = comment.column if comment.target is CommentTarget.COLUMN else None
            text = None if comment.clear else comment.new_text
            statement = None
            if comment.clear or text is not None:
                statement = OracleCommentOnStatement(
                    self,
                    OracleCommentObjectType.COLUMN
                    if comment_column
                    else OracleCommentObjectType.TABLE,
                    table,
                    text,
                    column=comment_column,
                )
            comments.append(AlterStep(AlterStepRole.COMMENT, statement, target=target))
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

        if refusals:
            return AlterTableSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                alternatives=(ChangePointFallback.MIGRATION,),
                reason="; ".join(refusals),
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
        if not steps:
            return AlterTableSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                alternatives=(ChangePointFallback.MIGRATION,),
                reason="the request carried no executable change",
            )
        requires_data = any(
            column.needs_backfill or column.data_change for column in request.columns
        )
        transactional = dialect_transactional_ddl(self)
        honoured = tuple(item.value for item in request.requested)
        payload = tuple(step.statement for step in steps if step.statement is not None)
        if len(payload) != len(steps):
            return AlterTableSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                alternatives=(ChangePointFallback.MIGRATION,),
                reason=(
                    "some planned steps have no expression payload; Oracle cannot "
                    "express that change in place"
                ),
                property_reports=suggestion_property_reports(honoured, honoured),
            )
        return AlterTableSuggestion(
            status=SuggestionAnswerStatus.SATISFIED,
            state=SuggestionValueState.VALUED,
            steps=steps,
            statements=payload,
            ordered=True,
            failure_policy=failure_policy(transactional, len(steps) or 1),
            advisories=chain_advisories(transactional, len(steps) or 1),
            property_reports=suggestion_property_reports(honoured, honoured),
            requires_data=requires_data,
        )
