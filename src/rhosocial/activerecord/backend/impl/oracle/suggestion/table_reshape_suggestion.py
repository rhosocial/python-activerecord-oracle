# src/rhosocial/activerecord/backend/impl/oracle/suggestion/table_reshape_suggestion.py
"""Oracle's table-reshape plan: shadow create, chunked copy, sequential rename.

Oracle DDL autocommits statement by statement.  There is no transactional
multi-rename, so a swap is an explicit ``SEQUENTIAL_WINDOW``: the caller is told
exactly which name is absent between the two ``ALTER TABLE ... RENAME TO``
statements and what the inverse renames are.  A new-name target needs one
rename only and has no backup.

A reshape creates one staging table from the caller's full ``CREATE TABLE``
declaration and copies the rows in ``INSERT ... SELECT`` batches the
ActiveRecord layer creates.  When the target is a partition and the caller
supplies ``target_partition``, the copy is a concrete ``EXCHANGE PARTITION``
statement instead: the staging table was created from the declaration, so it
carries the partition, and exchanging it with the standalone old table moves
the rows without a row-by-row insert.  An exchange moves rather than duplicates
the segments, so the old table is left empty; the partition-exchange route is
reported as a move, never as a preserving copy.

Oracle's native rewrite (``ALTER TABLE ... MOVE`` or ``DBMS_REDEFINITION``)
needs a complete PL/SQL block, the interim-table column mapping, the
dependent-object statements and the lock/space/online facts plus its rollback.
The reshape request does not carry that block, so a requested native route is
refused with the shadow rebuild and an explicitly authorised migration named
as the alternatives.  A split or merge cannot use ``DBMS_REDEFINITION`` at all.

Split and merge targets are new names: each branch is created under its staging
name and renamed into its final name.  The source tables are backed up by the
first swap, and the executor decides whether the backups are dropped.  A
named view, synonym or grant is not rebuilt by a rename, so the reshape refuses
rather than leave a dependent object dangling.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Any, List, Protocol, runtime_checkable

from ....expression import BaseExpression
from ....expression.objects import Table
from ....expression.statements import (
    AlterTableStatement,
    ColumnPrimaryKeyConstraint,
    CreateTableStatement,
    RenameTableAction,
    TablePrimaryKeyConstraint,
)
from ....suggestion import (
    ChangePointFallback,
    DataCopyRequest,
    DataCopyRoute,
    DataCopySuggestion,
    DependentsPolicy,
    IdentityPolicy,
    ReshapeMode,
    ReshapeRoute,
    ReshapeStep,
    ReshapeStepRole,
    ReshapeStrategy,
    SuggestionAnswerStatus,
    SuggestionValueState,
    SwapStrategy,
    TableReshapeRequest,
    TableReshapeSuggestion,
    TableSwapRequest,
    TableSwapSuggestion,
    dialect_transactional_ddl,
    suggestion_property_reports,
)
from ..expression.operators.partition_lifecycle import OracleExchangePartitionStatement

__all__ = ["OracleTableReshapeSuggestionMixin"]


@runtime_checkable
class _Named(Protocol):
    """A value that carries a ``name``."""

    name: Any


@runtime_checkable
class _PartitionNamed(Protocol):
    """A value that carries a ``partition_name``."""

    partition_name: Any


class OracleTableReshapeSuggestionMixin:
    """Answer reshape, swap and copy for Oracle's sequential shadow route."""

    def suggest_table_swap(self, request: TableSwapRequest) -> TableSwapSuggestion:
        if not self.supports_rename_table():
            return TableSwapSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                strategy=SwapStrategy.UNSUPPORTED,
                reason="this Oracle dialect cannot rename a table",
                alternatives=(ChangePointFallback.MIGRATION,),
            )
        final_name = request.resolved_final_name
        if final_name == request.staging_name:
            return TableSwapSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                strategy=SwapStrategy.UNSUPPORTED,
                reason="the staging and final names must differ",
                alternatives=(ChangePointFallback.SUPPLY_FIELD,),
            )

        transactional = dialect_transactional_ddl(self)
        if request.table is None:
            # A split branch or merged target: the target name did not exist,
            # so one rename makes the staging table visible and no backup is
            # needed (there is no old table under that name to preserve).
            staging = Table(self, request.staging_name)
            target = Table(self, final_name)
            forward = AlterTableStatement(
                self,
                staging,
                RenameTableAction(self, request.staging_name, final_name),
            )
            inverse = AlterTableStatement(
                self,
                target,
                RenameTableAction(self, final_name, request.staging_name),
            )
            step = ReshapeStep(ReshapeStepRole.SWAP_AFTER, forward, target=final_name)
            return TableSwapSuggestion(
                status=SuggestionAnswerStatus.SATISFIED,
                state=SuggestionValueState.VALUED,
                strategy=SwapStrategy.SEQUENTIAL_WINDOW,
                atomic=transactional,
                window=(
                    "one autocommitted rename; the staging name disappears when "
                    "it commits and cannot be rolled back by the same statement"
                ),
                steps=(step,),
                statements=(forward,),
                rollback_statements=(inverse,),
            )

        table = request.table
        if request.backup_name in (request.staging_name, table.name):
            return TableSwapSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                strategy=SwapStrategy.UNSUPPORTED,
                reason="staging, backup and the old table must all have distinct names",
                alternatives=(ChangePointFallback.SUPPLY_FIELD,),
            )
        schema_name = table.schema_name if isinstance(table, Table) else None
        backup = Table(
            self,
            request.backup_name,
            schema_name=schema_name,
        )
        staging = Table(
            self,
            request.staging_name,
            schema_name=schema_name,
        )
        to_backup = AlterTableStatement(
            self,
            table,
            RenameTableAction(self, table.name, request.backup_name),
        )
        to_final = AlterTableStatement(
            self,
            staging,
            RenameTableAction(self, request.staging_name, table.name),
        )
        back_to_staging = AlterTableStatement(
            self,
            Table(self, table.name, schema_name=schema_name),
            RenameTableAction(self, table.name, request.staging_name),
        )
        backup_to_old = AlterTableStatement(
            self,
            backup,
            RenameTableAction(self, request.backup_name, table.name),
        )
        before = ReshapeStep(ReshapeStepRole.SWAP_BEFORE, to_backup, target=request.backup_name)
        after = ReshapeStep(ReshapeStepRole.SWAP_AFTER, to_final, target=table.name)
        return TableSwapSuggestion(
            status=SuggestionAnswerStatus.SATISFIED,
            state=SuggestionValueState.VALUED,
            strategy=SwapStrategy.SEQUENTIAL_WINDOW,
            atomic=transactional,
            window=(
                "two autocommitted renames; the final name is absent between them, "
                "so other sessions can see or write the gap"
            ),
            steps=(before, after),
            statements=(to_backup, to_final),
            rollback_statements=(back_to_staging, backup_to_old),
        )

    def suggest_data_copy(self, request: DataCopyRequest) -> DataCopySuggestion:
        if not isinstance(request.source, Table) or not isinstance(request.target, Table):
            return DataCopySuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                route=DataCopyRoute.UNSUPPORTED,
                reason="a copy needs expression Table references on both sides",
                alternatives=(ChangePointFallback.SUPPLY_DECLARATION,),
            )
        if request.online:
            return DataCopySuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                route=DataCopyRoute.UNSUPPORTED,
                reason=(
                    "Oracle has no row-level change-capture stream for a plain "
                    "INSERT ... SELECT copy; an online copy must be planned as an "
                    "authorised DBMS_REDEFINITION migration"
                ),
                alternatives=(
                    ChangePointFallback.AUTHORISED_PLAN,
                    ChangePointFallback.MIGRATION,
                ),
            )
        if request.target_partition is not None:
            if not self.supports_exchange_partition():
                return DataCopySuggestion(
                    status=SuggestionAnswerStatus.REFUSED,
                    state=SuggestionValueState.ABSENT,
                    route=DataCopyRoute.UNSUPPORTED,
                    reason="this Oracle version does not support EXCHANGE PARTITION",
                    alternatives=(ChangePointFallback.MIGRATION,),
                )
            partition_name = request.target_partition
            if not isinstance(partition_name, str):
                if isinstance(partition_name, _Named):
                    partition_name = partition_name.name
                elif isinstance(partition_name, _PartitionNamed):
                    partition_name = partition_name.partition_name
                else:
                    partition_name = None
            if not isinstance(partition_name, str) or not partition_name.strip():
                return DataCopySuggestion(
                    status=SuggestionAnswerStatus.REFUSED,
                    state=SuggestionValueState.ABSENT,
                    route=DataCopyRoute.UNSUPPORTED,
                    reason=(
                        "EXCHANGE PARTITION needs the target partition name; the "
                        "request's target_partition does not name one"
                    ),
                    alternatives=(ChangePointFallback.SUPPLY_FIELD,),
                )
            exchange = OracleExchangePartitionStatement(
                self,
                request.target,
                partition_name,
                request.source,
                including_indexes=True,
                with_validation=True,
            )
            return DataCopySuggestion(
                status=SuggestionAnswerStatus.SATISFIED,
                state=SuggestionValueState.VALUED,
                route=DataCopyRoute.PARTITION_EXCHANGE,
                chunk_key=request.chunk_key,
                order_key=request.order_key or request.chunk_key,
                identity_policy=(
                    IdentityPolicy.PRESERVE if request.preserve_identity else IdentityPolicy.RESET
                ),
                copy_statements=(exchange,),
                requires_quiesce=True,
                requires_data=True,
            )
        if not request.chunk_key:
            return DataCopySuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                route=DataCopyRoute.UNSUPPORTED,
                reason=(
                    "an INSERT ... SELECT copy needs a chunk key; the caller supplies "
                    "one that identifies each batch"
                ),
                alternatives=(ChangePointFallback.SUPPLY_FIELD,),
            )
        return DataCopySuggestion(
            status=SuggestionAnswerStatus.SATISFIED,
            state=SuggestionValueState.VALUED,
            route=DataCopyRoute.INSERT_SELECT,
            chunk_key=request.chunk_key,
            batch_limit=request.batch_size,
            order_key=request.order_key or request.chunk_key,
            source_filter=(
                request.source_filter
                if isinstance(request.source_filter, BaseExpression)
                else None
            ),
            identity_policy=(
                IdentityPolicy.PRESERVE if request.preserve_identity else IdentityPolicy.RESET
            ),
            requires_quiesce=True,
            requires_data=True,
        )

    def suggest_table_reshape(self, request: TableReshapeRequest) -> TableReshapeSuggestion:
        route = (
            ReshapeRoute.SHADOW if request.mode is ReshapeMode.RESHAPE else ReshapeRoute.SPLIT_MERGE
        )
        requested = tuple(str(item) for item in request.requested)

        if not all(isinstance(item, Table) for item in request.sources) or not all(
            isinstance(item, Table) for item in request.targets
        ):
            return TableReshapeSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                mode=request.mode,
                route=route,
                reason="a reshape needs expression Table references for sources and targets",
                alternatives=(ChangePointFallback.SUPPLY_DECLARATION,),
                property_reports=suggestion_property_reports(requested, ()),
            )

        if request.strategy is ReshapeStrategy.NATIVE:
            if request.mode is not ReshapeMode.RESHAPE:
                return TableReshapeSuggestion(
                    status=SuggestionAnswerStatus.REFUSED,
                    state=SuggestionValueState.ABSENT,
                    mode=request.mode,
                    route=ReshapeRoute.NATIVE,
                    reason=(
                        "Oracle's DBMS_REDEFINITION rewrites one table in place; it "
                        "cannot split one table into several or merge several into one"
                    ),
                    alternatives=(
                        ChangePointFallback.REBUILD,
                        ChangePointFallback.MIGRATION,
                    ),
                    property_reports=suggestion_property_reports(
                        requested,
                        (),
                        {
                            name: "the native route cannot express a split or merge"
                            for name in requested
                        },
                    ),
                )
            return TableReshapeSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                mode=request.mode,
                route=ReshapeRoute.NATIVE,
                reason=(
                    "Oracle's native rewrite needs the complete DBMS_REDEFINITION "
                    "PL/SQL block with the interim-table column mapping, dependent "
                    "statements, lock/space/online facts and rollback; the request "
                    "does not supply that block, so take the shadow rebuild or plan "
                    "the redefinition as an authorised migration"
                ),
                alternatives=(
                    ChangePointFallback.REBUILD,
                    ChangePointFallback.MIGRATION,
                    ChangePointFallback.AUTHORISED_PLAN,
                    ChangePointFallback.SUPPLY_DECLARATION,
                ),
                property_reports=suggestion_property_reports(
                    requested,
                    (),
                    {
                        name: "Oracle cannot supply the full native redefinition block"
                        for name in requested
                    },
                ),
            )

        if request.online:
            return TableReshapeSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                mode=request.mode,
                route=route,
                reason=(
                    "Oracle cannot keep the table writable during a shadow copy "
                    "without the DBMS_REDEFINITION block and its change capture; "
                    "plan that as an authorised migration"
                ),
                alternatives=(
                    ChangePointFallback.AUTHORISED_PLAN,
                    ChangePointFallback.MIGRATION,
                ),
                property_reports=suggestion_property_reports(
                    requested,
                    (),
                    {name: "the online route was not taken" for name in requested},
                ),
            )
        if request.dependents:
            return TableReshapeSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                mode=request.mode,
                route=route,
                dependents_policy=DependentsPolicy.BLOCK,
                reason=(
                    "dependent views, synonyms or grants were named and no rebuild "
                    "statement was supplied; an Oracle rename does not recreate them"
                ),
                alternatives=(
                    ChangePointFallback.AUTHORISED_PLAN,
                    ChangePointFallback.SEPARATE_STATEMENT,
                ),
                property_reports=suggestion_property_reports(
                    requested,
                    ("route",),
                    {
                        name: "the reshape was blocked by the dependents policy"
                        for name in requested
                    },
                ),
            )
        if not request.staging_names or len(request.staging_names) != len(request.targets):
            return TableReshapeSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                mode=request.mode,
                route=route,
                reason="the shadow route needs one staging name per target",
                alternatives=(ChangePointFallback.SUPPLY_FIELD,),
                property_reports=suggestion_property_reports(requested, ()),
            )
        staging_names = request.staging_names
        if len(set(staging_names)) != len(staging_names):
            return TableReshapeSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                mode=request.mode,
                route=route,
                reason="each target needs its own distinct staging name",
                alternatives=(ChangePointFallback.SUPPLY_FIELD,),
                property_reports=suggestion_property_reports(requested, ()),
            )
        if request.mode is ReshapeMode.SPLIT and not request.split_rules:
            return TableReshapeSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                mode=request.mode,
                route=route,
                reason="a split needs the per-target split rules that select each target's rows",
                alternatives=(ChangePointFallback.SUPPLY_DECLARATION,),
                property_reports=suggestion_property_reports(requested, ()),
            )
        if request.mode is ReshapeMode.MERGE and not request.merge_rules:
            return TableReshapeSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                mode=request.mode,
                route=route,
                reason="a merge needs the per-source merge rules that map each source's rows",
                alternatives=(ChangePointFallback.SUPPLY_DECLARATION,),
                property_reports=suggestion_property_reports(requested, ()),
            )
        if len(request.target_declarations) != len(request.targets):
            return TableReshapeSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                mode=request.mode,
                route=route,
                reason="an Oracle shadow table needs a full CREATE TABLE declaration per target",
                alternatives=(ChangePointFallback.SUPPLY_DECLARATION,),
                property_reports=suggestion_property_reports(requested, ()),
            )
        for declaration in request.target_declarations:
            if not isinstance(declaration, CreateTableStatement):
                return TableReshapeSuggestion(
                    status=SuggestionAnswerStatus.REFUSED,
                    state=SuggestionValueState.ABSENT,
                    mode=request.mode,
                    route=route,
                    reason=(
                        "the target declaration must be a CreateTableStatement expression "
                        "so the staging table can be created exactly"
                    ),
                    alternatives=(ChangePointFallback.SUPPLY_DECLARATION,),
                    property_reports=suggestion_property_reports(requested, ()),
                )

        source_names = {item.name for item in request.sources}
        target_names = [item.name for item in request.targets]
        if len(set(target_names)) != len(target_names):
            return TableReshapeSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                mode=request.mode,
                route=route,
                reason="each target must have its own distinct final name",
                alternatives=(ChangePointFallback.SUPPLY_FIELD,),
                property_reports=suggestion_property_reports(requested, ()),
            )
        if any(name in source_names or name in target_names for name in staging_names):
            return TableReshapeSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                mode=request.mode,
                route=route,
                reason=(
                    "a staging name must differ from every source and target name; "
                    "the rename would collide"
                ),
                alternatives=(ChangePointFallback.SUPPLY_FIELD,),
                property_reports=suggestion_property_reports(requested, ()),
            )
        if request.mode is ReshapeMode.RESHAPE:
            if not request.backup_names or len(request.backup_names) != 1:
                return TableReshapeSuggestion(
                    status=SuggestionAnswerStatus.REFUSED,
                    state=SuggestionValueState.ABSENT,
                    mode=request.mode,
                    route=route,
                    reason="a replace needs one backup name for the old table",
                    alternatives=(ChangePointFallback.SUPPLY_FIELD,),
                    property_reports=suggestion_property_reports(requested, ()),
                )
            if request.backup_names[0] in (
                staging_names[0],
                target_names[0],
                request.sources[0].name,
            ):
                return TableReshapeSuggestion(
                    status=SuggestionAnswerStatus.REFUSED,
                    state=SuggestionValueState.ABSENT,
                    mode=request.mode,
                    route=route,
                    reason="staging, backup, the old table and the final name must all differ",
                    alternatives=(ChangePointFallback.SUPPLY_FIELD,),
                    property_reports=suggestion_property_reports(requested, ()),
                )
        elif any(name in source_names for name in target_names):
            return TableReshapeSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                mode=request.mode,
                route=route,
                reason=(
                    "a split or merge target is a new name; it cannot reuse an existing "
                    "source name without a backup"
                ),
                alternatives=(ChangePointFallback.SUPPLY_FIELD,),
                property_reports=suggestion_property_reports(requested, ()),
            )

        if request.target_partition is not None:
            if request.mode is not ReshapeMode.RESHAPE:
                return TableReshapeSuggestion(
                    status=SuggestionAnswerStatus.REFUSED,
                    state=SuggestionValueState.ABSENT,
                    mode=request.mode,
                    route=route,
                    reason=(
                        "EXCHANGE PARTITION is one target partition; a split or merge "
                        "needs a partition plan per target"
                    ),
                    alternatives=(
                        ChangePointFallback.SUPPLY_DECLARATION,
                        ChangePointFallback.MIGRATION,
                    ),
                    property_reports=suggestion_property_reports(requested, ()),
                )
            if request.column_mappings:
                return TableReshapeSuggestion(
                    status=SuggestionAnswerStatus.REFUSED,
                    state=SuggestionValueState.ABSENT,
                    mode=request.mode,
                    route=ReshapeRoute.PARTITION_EXCHANGE,
                    reason=(
                        "EXCHANGE PARTITION moves segments without remapping columns; "
                        "a column mapping needs the INSERT ... SELECT route"
                    ),
                    alternatives=(
                        ChangePointFallback.REBUILD,
                        ChangePointFallback.MIGRATION,
                    ),
                    property_reports=suggestion_property_reports(
                        requested,
                        (),
                        {name: "the partition exchange cannot remap columns" for name in requested},
                    ),
                )
            if not self.supports_exchange_partition():
                return TableReshapeSuggestion(
                    status=SuggestionAnswerStatus.REFUSED,
                    state=SuggestionValueState.ABSENT,
                    mode=request.mode,
                    route=ReshapeRoute.PARTITION_EXCHANGE,
                    reason="this Oracle version does not support EXCHANGE PARTITION",
                    alternatives=(ChangePointFallback.MIGRATION,),
                    property_reports=suggestion_property_reports(requested, ()),
                )
            if request.target_declarations[0].partition is None:
                return TableReshapeSuggestion(
                    status=SuggestionAnswerStatus.REFUSED,
                    state=SuggestionValueState.ABSENT,
                    mode=request.mode,
                    route=ReshapeRoute.PARTITION_EXCHANGE,
                    reason=(
                        "EXCHANGE PARTITION needs the staging declaration to carry the "
                        "partition the rows are exchanged into"
                    ),
                    alternatives=(ChangePointFallback.SUPPLY_DECLARATION,),
                    property_reports=suggestion_property_reports(requested, ()),
                )
            route = ReshapeRoute.PARTITION_EXCHANGE

        chunk_keys: List[tuple] = []
        for declaration in request.target_declarations:
            key: tuple = ()
            for column in declaration.columns:
                for constraint in column.constraints or ():
                    if isinstance(constraint.branch, ColumnPrimaryKeyConstraint):
                        key = (column.name,)
                        break
                if key:
                    break
            if not key:
                for constraint in declaration.table_constraints:
                    branch = constraint.branch
                    if isinstance(branch, TablePrimaryKeyConstraint):
                        key = tuple(branch.columns)
                        break
            chunk_keys.append(key)
        if route is not ReshapeRoute.PARTITION_EXCHANGE and any(not key for key in chunk_keys):
            return TableReshapeSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                mode=request.mode,
                route=route,
                reason=(
                    "an INSERT ... SELECT copy needs a declared primary key to use as "
                    "the chunk key; supply the target declaration with a primary key"
                ),
                alternatives=(
                    ChangePointFallback.SUPPLY_DECLARATION,
                    ChangePointFallback.SUPPLY_FIELD,
                ),
                property_reports=suggestion_property_reports(
                    requested,
                    (),
                    {name: "the copy route has no chunk key" for name in requested},
                ),
            )

        staging_tables: List[Table] = []
        create_steps: List[ReshapeStep] = []
        create_statements: List[CreateTableStatement] = []
        for position, target in enumerate(request.targets):
            staging = Table(
                self,
                staging_names[position],
                schema_name=target.schema_name if isinstance(target, Table) else None,
            )
            staging_tables.append(staging)
            declaration = request.target_declarations[position]
            statement = CreateTableStatement(
                self,
                staging,
                declaration.columns,
                indexes=declaration.indexes,
                table_constraints=declaration.table_constraints,
                temporary=declaration.temporary,
                if_not_exists=False,
                inherits=declaration.inherits,
                tablespace=declaration.tablespace,
                storage_options=declaration.storage_options,
                partition=declaration.partition,
                table_options=declaration.table_options,
            )
            create_steps.append(
                ReshapeStep(ReshapeStepRole.CREATE_STAGING, statement, target=staging.name)
            )
            create_statements.append(statement)

        copies: List[DataCopySuggestion] = []
        copy_steps: List[ReshapeStep] = []
        copy_statements: List[OracleExchangePartitionStatement] = []
        if request.mode is ReshapeMode.MERGE:
            for position, source in enumerate(request.sources):
                columns = request.column_mappings[0] if request.column_mappings else ()
                copy = self.suggest_data_copy(
                    DataCopyRequest(
                        source=source,
                        target=staging_tables[0],
                        columns=columns,
                        chunk_key=chunk_keys[0],
                        order_key=chunk_keys[0],
                        source_filter=request.merge_rules[position],
                        preserve_identity=True,
                    )
                )
                if copy.status is SuggestionAnswerStatus.REFUSED:
                    return TableReshapeSuggestion(
                        status=SuggestionAnswerStatus.REFUSED,
                        state=SuggestionValueState.ABSENT,
                        mode=request.mode,
                        route=route,
                        reason=copy.reason,
                        alternatives=copy.alternatives,
                        property_reports=suggestion_property_reports(requested, ()),
                    )
                copies.append(copy)
                if copy.copy_statements:
                    copy_steps.append(
                        ReshapeStep(
                            ReshapeStepRole.COPY,
                            copy.copy_statements[0],
                            target=staging_tables[0].name,
                        )
                    )
                    copy_statements.extend(copy.copy_statements)
        else:
            for position in range(len(request.targets)):
                columns = request.column_mappings[position] if request.column_mappings else ()
                copy = self.suggest_data_copy(
                    DataCopyRequest(
                        source=request.sources[0],
                        target=staging_tables[position],
                        columns=columns,
                        chunk_key=chunk_keys[position],
                        order_key=chunk_keys[position],
                        source_filter=(
                            request.split_rules[position]
                            if request.mode is ReshapeMode.SPLIT
                            else None
                        ),
                        target_partition=(
                            request.target_partition
                            if route is ReshapeRoute.PARTITION_EXCHANGE
                            else None
                        ),
                        preserve_identity=True,
                    )
                )
                if copy.status is SuggestionAnswerStatus.REFUSED:
                    return TableReshapeSuggestion(
                        status=SuggestionAnswerStatus.REFUSED,
                        state=SuggestionValueState.ABSENT,
                        mode=request.mode,
                        route=route,
                        reason=copy.reason,
                        alternatives=copy.alternatives,
                        property_reports=suggestion_property_reports(requested, ()),
                    )
                copies.append(copy)
                if copy.copy_statements:
                    copy_steps.append(
                        ReshapeStep(
                            ReshapeStepRole.COPY,
                            copy.copy_statements[0],
                            target=staging_tables[position].name,
                        )
                    )
                    copy_statements.extend(copy.copy_statements)

        swaps: List[TableSwapSuggestion] = []
        swap_steps: List[ReshapeStep] = []
        swap_statements: List[AlterTableStatement] = []
        rollback_all: List[AlterTableStatement] = []
        if request.mode is ReshapeMode.RESHAPE:
            swap = self.suggest_table_swap(
                TableSwapRequest(
                    staging_name=staging_names[0],
                    table=request.sources[0],
                    backup_name=request.backup_names[0],
                    require_atomic=False,
                )
            )
            if swap.status is SuggestionAnswerStatus.REFUSED:
                return TableReshapeSuggestion(
                    status=SuggestionAnswerStatus.REFUSED,
                    state=SuggestionValueState.ABSENT,
                    mode=request.mode,
                    route=route,
                    reason=swap.reason,
                    alternatives=swap.alternatives,
                    property_reports=suggestion_property_reports(requested, ()),
                )
            swaps.append(swap)
            swap_steps.extend(swap.steps)
            swap_statements.extend(swap.statements)
            rollback_all.extend(swap.rollback_statements)
        else:
            backup_forward: List[AlterTableStatement] = []
            backup_inverse: List[AlterTableStatement] = []
            for position, source in enumerate(request.sources):
                if position >= len(request.backup_names):
                    continue
                backup_forward.append(
                    AlterTableStatement(
                        self,
                        source,
                        RenameTableAction(
                            self, source.name, request.backup_names[position]
                        ),
                    )
                )
                backup = Table(self, request.backup_names[position])
                backup_inverse.append(
                    AlterTableStatement(
                        self,
                        backup,
                        RenameTableAction(
                            self, request.backup_names[position], source.name
                        ),
                    )
                )
            for position, target in enumerate(request.targets):
                swap = self.suggest_table_swap(
                    TableSwapRequest(
                        staging_name=staging_names[position],
                        final_name=target.name,
                        require_atomic=False,
                    )
                )
                if swap.status is SuggestionAnswerStatus.REFUSED:
                    return TableReshapeSuggestion(
                        status=SuggestionAnswerStatus.REFUSED,
                        state=SuggestionValueState.ABSENT,
                        mode=request.mode,
                        route=route,
                        reason=swap.reason,
                        alternatives=swap.alternatives,
                        property_reports=suggestion_property_reports(requested, ()),
                    )
                if backup_forward and not swaps:
                    swap = replace(
                        swap,
                        steps=tuple(
                            ReshapeStep(ReshapeStepRole.SWAP_BEFORE, statement)
                            for statement in backup_forward
                        )
                        + swap.steps,
                        statements=tuple(backup_forward) + swap.statements,
                        rollback_statements=swap.rollback_statements
                        + tuple(reversed(backup_inverse)),
                    )
                swaps.append(swap)
                swap_steps.extend(swap.steps)
                swap_statements.extend(swap.statements)
                rollback_all.extend(swap.rollback_statements)

        steps = tuple(create_steps + copy_steps + swap_steps)
        statements = tuple(create_statements + copy_statements + swap_statements)
        rollback = tuple(rollback_all)
        honoured = {"route", "swap", "copy", "identity"}
        if route is ReshapeRoute.PARTITION_EXCHANGE:
            honoured.add("validation")
        reasons = {}
        if "native" in requested:
            reasons["native"] = (
                "Oracle cannot supply the full DBMS_REDEFINITION block; the shadow "
                "rebuild is the executable route"
            )
        if "dependents" in requested:
            reasons["dependents"] = (
                "Oracle's rename does not recreate views, synonyms or grants; name "
                "them to refuse the reshape or rebuild them separately"
            )
        if "validation" in requested and "validation" not in honoured:
            reasons["validation"] = (
                "a plain INSERT ... SELECT shadow copy has no exchange validation"
            )
        return TableReshapeSuggestion(
            status=SuggestionAnswerStatus.SATISFIED,
            state=SuggestionValueState.VALUED,
            mode=request.mode,
            route=route,
            swaps=tuple(swaps),
            copies=tuple(copies),
            steps=steps,
            statements=statements,
            window="; ".join(swap.window for swap in swaps),
            rollback_statements=rollback,
            requires_quiesce=True,
            requires_data=True,
            dependents_policy=DependentsPolicy.UNKNOWN,
            property_reports=suggestion_property_reports(requested, honoured, reasons),
        )
