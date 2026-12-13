# src/rhosocial/activerecord/backend/impl/oracle/suggestion/alter_constraint_suggestion.py
"""Oracle's per-operation ALTER answers for constraints and the primary key.

Oracle adds a constraint with ``ALTER TABLE ... ADD CONSTRAINT`` and drops one
with ``DROP CONSTRAINT``.  A rename has no native form and the request carries
no declaration to drop-and-recreate from, so it is refused with the migration
route named.  The primary key is the same mechanism addressed as its own
operation.
"""

from __future__ import annotations

from typing import Any

from ....expression.objects import Table
from ....expression.statements import (
    AddTableConstraintAction,
    AlterTableStatement,
    DropTableConstraintAction,
)
from ....suggestion import (
    AlterAddConstraintRequest,
    AlterAddConstraintSuggestion,
    AlterAddPrimaryKeyRequest,
    AlterAddPrimaryKeySuggestion,
    AlterDropConstraintRequest,
    AlterDropConstraintSuggestion,
    AlterDropPrimaryKeyRequest,
    AlterDropPrimaryKeySuggestion,
    AlterRenameConstraintRequest,
    AlterRenameConstraintSuggestion,
    AlterStep,
    AlterStepRole,
    AlterTableProperty,
    ChangePointFallback,
)
from ._alter_common import alter_refused, alter_valued

__all__ = [
    "OracleAlterAddConstraintSuggestionMixin",
    "OracleAlterAddPrimaryKeySuggestionMixin",
    "OracleAlterDropConstraintSuggestionMixin",
    "OracleAlterDropPrimaryKeySuggestionMixin",
    "OracleAlterRenameConstraintSuggestionMixin",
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


class OracleAlterAddConstraintSuggestionMixin:
    """Answer the add-constraint operation with ``ADD CONSTRAINT``."""

    def suggest_alter_add_constraint(
        self, request: AlterAddConstraintRequest
    ) -> AlterAddConstraintSuggestion:
        refusal = _table_refusal(self, request, AlterAddConstraintSuggestion)
        if refusal is not None:
            return refusal
        declaration = request.declaration
        if declaration is None:
            return alter_refused(
                self,
                request,
                AlterAddConstraintSuggestion,
                "ADD CONSTRAINT needs a constraint declaration",
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
            )
        if not self.supports_add_constraint():
            return alter_refused(
                self,
                request,
                AlterAddConstraintSuggestion,
                "this Oracle dialect cannot add a constraint",
            )
        step = AlterStep(
            AlterStepRole.ADD_CONSTRAINT,
            AlterTableStatement(
                self,
                request.table,
                AddTableConstraintAction(self, declaration),
            ),
        )
        return alter_valued(
            self,
            request,
            AlterAddConstraintSuggestion,
            (step,),
            honoured=(AlterTableProperty.CONSTRAINTS, AlterTableProperty.TRANSACTIONAL),
        )


class OracleAlterDropConstraintSuggestionMixin:
    """Answer the drop-constraint operation with ``DROP CONSTRAINT``."""

    def suggest_alter_drop_constraint(
        self, request: AlterDropConstraintRequest
    ) -> AlterDropConstraintSuggestion:
        refusal = _table_refusal(self, request, AlterDropConstraintSuggestion)
        if refusal is not None:
            return refusal
        if not request.name and request.old_declaration is None:
            return alter_refused(
                self,
                request,
                AlterDropConstraintSuggestion,
                "DROP CONSTRAINT needs a constraint name or declaration",
                fallbacks=(ChangePointFallback.SUPPLY_FIELD,),
            )
        if not self.supports_drop_constraint():
            return alter_refused(
                self,
                request,
                AlterDropConstraintSuggestion,
                "this Oracle dialect cannot drop a constraint",
            )
        step = AlterStep(
            AlterStepRole.DROP_CONSTRAINT,
            AlterTableStatement(
                self,
                request.table,
                DropTableConstraintAction(
                    self,
                    constraint_name=request.name,
                    constraint=request.old_declaration,
                ),
            ),
            target=request.name,
        )
        return alter_valued(
            self,
            request,
            AlterDropConstraintSuggestion,
            (step,),
            honoured=(AlterTableProperty.CONSTRAINTS, AlterTableProperty.TRANSACTIONAL),
        )


class OracleAlterRenameConstraintSuggestionMixin:
    """Refuse the rename-constraint operation: Oracle has no constraint rename."""

    def suggest_alter_rename_constraint(
        self, request: AlterRenameConstraintRequest
    ) -> AlterRenameConstraintSuggestion:
        return alter_refused(
            self,
            request,
            AlterRenameConstraintSuggestion,
            (
                "Oracle has no RENAME CONSTRAINT; drop and re-add it in a "
                "migration with its full declaration"
            ),
        )


class OracleAlterAddPrimaryKeySuggestionMixin:
    """Answer the add-primary-key operation with ``ADD CONSTRAINT``."""

    def suggest_alter_add_primary_key(
        self, request: AlterAddPrimaryKeyRequest
    ) -> AlterAddPrimaryKeySuggestion:
        refusal = _table_refusal(self, request, AlterAddPrimaryKeySuggestion)
        if refusal is not None:
            return refusal
        declaration = request.declaration
        if declaration is None:
            return alter_refused(
                self,
                request,
                AlterAddPrimaryKeySuggestion,
                "ADD PRIMARY KEY needs a constraint declaration",
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
            )
        if not self.supports_primary_key_constraint():
            return alter_refused(
                self,
                request,
                AlterAddPrimaryKeySuggestion,
                "this Oracle dialect cannot add a primary key",
            )
        step = AlterStep(
            AlterStepRole.ADD_CONSTRAINT,
            AlterTableStatement(
                self,
                request.table,
                AddTableConstraintAction(self, declaration),
            ),
        )
        return alter_valued(
            self,
            request,
            AlterAddPrimaryKeySuggestion,
            (step,),
            honoured=(
                AlterTableProperty.PRIMARY_KEY,
                AlterTableProperty.CONSTRAINTS,
                AlterTableProperty.TRANSACTIONAL,
            ),
        )


class OracleAlterDropPrimaryKeySuggestionMixin:
    """Answer the drop-primary-key operation with ``DROP CONSTRAINT``."""

    def suggest_alter_drop_primary_key(
        self, request: AlterDropPrimaryKeyRequest
    ) -> AlterDropPrimaryKeySuggestion:
        refusal = _table_refusal(self, request, AlterDropPrimaryKeySuggestion)
        if refusal is not None:
            return refusal
        if not request.name and request.old_declaration is None:
            return alter_refused(
                self,
                request,
                AlterDropPrimaryKeySuggestion,
                "DROP PRIMARY KEY needs a constraint name or declaration",
                fallbacks=(ChangePointFallback.SUPPLY_FIELD,),
            )
        if not self.supports_primary_key_constraint():
            return alter_refused(
                self,
                request,
                AlterDropPrimaryKeySuggestion,
                "this Oracle dialect cannot drop a primary key",
            )
        step = AlterStep(
            AlterStepRole.DROP_CONSTRAINT,
            AlterTableStatement(
                self,
                request.table,
                DropTableConstraintAction(
                    self,
                    constraint_name=request.name,
                    constraint=request.old_declaration,
                ),
            ),
            target=request.name,
        )
        return alter_valued(
            self,
            request,
            AlterDropPrimaryKeySuggestion,
            (step,),
            honoured=(
                AlterTableProperty.PRIMARY_KEY,
                AlterTableProperty.CONSTRAINTS,
                AlterTableProperty.TRANSACTIONAL,
            ),
        )
