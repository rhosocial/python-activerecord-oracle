# src/rhosocial/activerecord/backend/impl/oracle/suggestion/alter_column_suggestion.py
"""Oracle's per-operation ALTER answers for columns.

Oracle adds, drops and renames a column natively and changes one declaration
in place with ``ALTER TABLE ... MODIFY``.  A modify becomes one statement per
changed property (type, nullability, default): re-stating an unchanged
``NOT NULL`` fails with ORA-01442, so the declaration comparison decides which
statements exist.  Oracle appends a new column and has no in-place reorder, so
a requested position is reported as not honoured and a reorder is refused with
the migration route named.
"""

from __future__ import annotations

from typing import Any

from ....expression.objects import Table
from ....expression.statements import (
    AddColumnAction,
    AlterColumnAction,
    AlterTableStatement,
    ColumnAlterOperation,
    DropColumnAction,
    RenameColumnAction,
)
from ....suggestion import (
    AlterAddColumnRequest,
    AlterAddColumnSuggestion,
    AlterDropColumnRequest,
    AlterDropColumnSuggestion,
    AlterModifyColumnRequest,
    AlterModifyColumnSuggestion,
    AlterRenameColumnRequest,
    AlterRenameColumnSuggestion,
    AlterReorderColumnRequest,
    AlterReorderColumnSuggestion,
    AlterStep,
    AlterStepRole,
    AlterTableProperty,
    ChangePointFallback,
)
from ._alter_common import (
    Valued,
    alter_refused,
    alter_valued,
    column_default,
    column_not_null,
)

__all__ = [
    "OracleAlterAddColumnSuggestionMixin",
    "OracleAlterDropColumnSuggestionMixin",
    "OracleAlterModifyColumnSuggestionMixin",
    "OracleAlterRenameColumnSuggestionMixin",
    "OracleAlterReorderColumnSuggestionMixin",
]


def _table_refusal(self, request: Any, value_class: Any) -> Any:
    """The refusal for a request whose table is not an expression reference."""
    if isinstance(request.table, Table):
        return None
    return alter_refused(
        self,
        request,
        value_class,
        "ALTER TABLE needs an expression Table reference",
        fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
    )


class OracleAlterAddColumnSuggestionMixin:
    """Answer the add-column operation with Oracle's ``ADD`` action."""

    def suggest_alter_add_column(self, request: AlterAddColumnRequest) -> AlterAddColumnSuggestion:
        refusal = _table_refusal(self, request, AlterAddColumnSuggestion)
        if refusal is not None:
            return refusal
        declaration = request.declaration
        if declaration is None:
            return alter_refused(
                self,
                request,
                AlterAddColumnSuggestion,
                "ADD COLUMN needs a column declaration",
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
            )
        if request.if_not_exists and not self.supports_add_column_if_not_exists():
            return alter_refused(
                self,
                request,
                AlterAddColumnSuggestion,
                "Oracle has no ADD COLUMN IF NOT EXISTS; pre-check USER_TAB_COLUMNS",
            )
        step = AlterStep(
            AlterStepRole.ADD_COLUMN,
            AlterTableStatement(
                self,
                request.table,
                AddColumnAction(
                    self,
                    declaration,
                    if_not_exists=request.if_not_exists or None,
                ),
            ),
        )
        reasons = {}
        if request.position is not None:
            reasons[AlterTableProperty.ORDER] = (
                "Oracle appends a new column; it cannot place it FIRST or AFTER"
            )
        return alter_valued(
            self,
            request,
            AlterAddColumnSuggestion,
            (step,),
            honoured=(AlterTableProperty.COLUMNS, AlterTableProperty.TRANSACTIONAL),
            reasons=reasons,
        )


class OracleAlterDropColumnSuggestionMixin:
    """Answer the drop-column operation with Oracle's ``DROP COLUMN`` action."""

    def suggest_alter_drop_column(
        self, request: AlterDropColumnRequest
    ) -> AlterDropColumnSuggestion:
        refusal = _table_refusal(self, request, AlterDropColumnSuggestion)
        if refusal is not None:
            return refusal
        if not request.name:
            return alter_refused(
                self,
                request,
                AlterDropColumnSuggestion,
                "DROP COLUMN needs a column name",
                fallbacks=(ChangePointFallback.SUPPLY_FIELD,),
            )
        if not self.supports_drop_column():
            return alter_refused(
                self,
                request,
                AlterDropColumnSuggestion,
                "this Oracle dialect cannot drop a column",
            )
        if request.if_exists and not self.supports_drop_column_if_exists():
            return alter_refused(
                self,
                request,
                AlterDropColumnSuggestion,
                "Oracle has no DROP COLUMN IF EXISTS; pre-check USER_TAB_COLUMNS",
            )
        step = AlterStep(
            AlterStepRole.DROP_COLUMN,
            AlterTableStatement(
                self,
                request.table,
                DropColumnAction(
                    self,
                    request.name,
                    if_exists=request.if_exists or None,
                ),
            ),
            target=request.name,
        )
        return alter_valued(
            self,
            request,
            AlterDropColumnSuggestion,
            (step,),
            honoured=(AlterTableProperty.COLUMNS, AlterTableProperty.TRANSACTIONAL),
        )


class OracleAlterRenameColumnSuggestionMixin:
    """Answer the rename-column operation with Oracle's ``RENAME COLUMN``."""

    def suggest_alter_rename_column(
        self, request: AlterRenameColumnRequest
    ) -> AlterRenameColumnSuggestion:
        refusal = _table_refusal(self, request, AlterRenameColumnSuggestion)
        if refusal is not None:
            return refusal
        if not self.supports_rename_column():
            return alter_refused(
                self,
                request,
                AlterRenameColumnSuggestion,
                "this Oracle dialect cannot rename a column",
            )
        step = AlterStep(
            AlterStepRole.RENAME_COLUMN,
            AlterTableStatement(
                self,
                request.table,
                RenameColumnAction(
                    self,
                    old_name=request.name,
                    new_name=request.new_name,
                ),
            ),
            target=request.new_name,
        )
        return alter_valued(
            self,
            request,
            AlterRenameColumnSuggestion,
            (step,),
            honoured=(AlterTableProperty.COLUMNS, AlterTableProperty.TRANSACTIONAL),
        )


class OracleAlterModifyColumnSuggestionMixin:
    """Answer the modify-column operation one changed property at a time."""

    def suggest_alter_modify_column(
        self, request: AlterModifyColumnRequest
    ) -> AlterModifyColumnSuggestion:
        refusal = _table_refusal(self, request, AlterModifyColumnSuggestion)
        if refusal is not None:
            return refusal
        old_declaration = request.old_declaration
        new_declaration = request.new_declaration
        if old_declaration is None or new_declaration is None:
            return alter_refused(
                self,
                request,
                AlterModifyColumnSuggestion,
                (
                    f"column {request.name} needs both the old and the new declaration "
                    "to plan an in-place MODIFY"
                ),
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
            )

        steps = []
        if old_declaration.data_type != new_declaration.data_type:
            steps.append(
                AlterStep(
                    AlterStepRole.MODIFY_COLUMN,
                    AlterTableStatement(
                        self,
                        request.table,
                        AlterColumnAction(
                            self,
                            request.name,
                            ColumnAlterOperation.SET_DATA_TYPE,
                            new_value=new_declaration.data_type,
                        ),
                    ),
                    target=request.name,
                )
            )

        old_not_null = column_not_null(old_declaration)
        new_not_null = column_not_null(new_declaration)
        if old_not_null != new_not_null:
            operation = (
                ColumnAlterOperation.SET_NOT_NULL
                if new_not_null
                else ColumnAlterOperation.DROP_NOT_NULL
            )
            steps.append(
                AlterStep(
                    AlterStepRole.MODIFY_COLUMN,
                    AlterTableStatement(
                        self,
                        request.table,
                        AlterColumnAction(self, request.name, operation),
                    ),
                    target=request.name,
                )
            )

        old_has_default, old_default = column_default(old_declaration)
        new_has_default, new_default = column_default(new_declaration)
        default_changed = old_has_default != new_has_default
        if not default_changed and old_has_default:
            same = old_default == new_default
            if not same and isinstance(old_default, Valued) and isinstance(new_default, Valued):
                same = old_default.value == new_default.value
            default_changed = not same
        if default_changed:
            operation = (
                ColumnAlterOperation.SET_DEFAULT
                if new_has_default
                else ColumnAlterOperation.DROP_DEFAULT
            )
            steps.append(
                AlterStep(
                    AlterStepRole.MODIFY_COLUMN,
                    AlterTableStatement(
                        self,
                        request.table,
                        AlterColumnAction(
                            self,
                            request.name,
                            operation,
                            new_value=new_default if new_has_default else None,
                        ),
                    ),
                    target=request.name,
                )
            )

        if not steps:
            return alter_refused(
                self,
                request,
                AlterModifyColumnSuggestion,
                (
                    f"column {request.name} changed in a way Oracle's MODIFY does not "
                    "carry in place; plan it as a migration"
                ),
            )
        return alter_valued(
            self,
            request,
            AlterModifyColumnSuggestion,
            steps,
            honoured=(AlterTableProperty.COLUMNS, AlterTableProperty.TRANSACTIONAL),
            requires_data=request.needs_backfill or request.data_change,
        )


class OracleAlterReorderColumnSuggestionMixin:
    """Refuse the reorder operation: Oracle has no in-place column reorder."""

    def suggest_alter_reorder_column(
        self, request: AlterReorderColumnRequest
    ) -> AlterReorderColumnSuggestion:
        return alter_refused(
            self,
            request,
            AlterReorderColumnSuggestion,
            (
                "Oracle has no in-place column reorder; a positional change "
                "needs a table rebuild planned as a migration"
            ),
        )
