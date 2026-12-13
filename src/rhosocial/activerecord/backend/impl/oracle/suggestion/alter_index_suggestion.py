# src/rhosocial/activerecord/backend/impl/oracle/suggestion/alter_index_suggestion.py
"""Oracle's per-operation ALTER answers for indexes.

Oracle creates an index with its own ``CREATE INDEX`` statement and drops it
with ``DROP INDEX`` (``ALTER TABLE`` has no index production).  It cannot
rename an index, and the rename request carries no declaration to rebuild it
from, so that operation is refused with the migration route named.
"""

from __future__ import annotations

from ....expression.objects import Index, Table
from ....expression.statements import DropIndexStatement
from ....suggestion import (
    AlterAddIndexRequest,
    AlterAddIndexSuggestion,
    AlterDropIndexRequest,
    AlterDropIndexSuggestion,
    AlterRenameIndexRequest,
    AlterRenameIndexSuggestion,
    AlterStep,
    AlterStepRole,
    AlterTableProperty,
    ChangePointFallback,
    IndexShape,
    create_index_statements,
)
from ._alter_common import alter_refused, alter_valued

__all__ = [
    "OracleAlterAddIndexSuggestionMixin",
    "OracleAlterDropIndexSuggestionMixin",
    "OracleAlterRenameIndexSuggestionMixin",
]


class OracleAlterAddIndexSuggestionMixin:
    """Answer the add-index operation with ``CREATE INDEX``."""

    def suggest_alter_add_index(self, request: AlterAddIndexRequest) -> AlterAddIndexSuggestion:
        if not isinstance(request.table, Table):
            return alter_refused(
                self,
                request,
                AlterAddIndexSuggestion,
                "ALTER TABLE needs an expression Table reference",
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
            )
        declaration = request.declaration
        if declaration is None:
            return alter_refused(
                self,
                request,
                AlterAddIndexSuggestion,
                "ADD INDEX needs an index declaration",
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
            )
        if not self.supports_create_index():
            return alter_refused(
                self,
                request,
                AlterAddIndexSuggestion,
                "this Oracle dialect cannot create an index",
            )
        shape = IndexShape(name=declaration.name, declaration=declaration)
        statements = create_index_statements(self, request.table, (shape,))
        if not statements:
            return alter_refused(
                self,
                request,
                AlterAddIndexSuggestion,
                "the index declaration could not be rendered",
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
            )
        step = AlterStep(
            AlterStepRole.ADD_INDEX,
            statements[0],
            target=declaration.name,
        )
        return alter_valued(
            self,
            request,
            AlterAddIndexSuggestion,
            (step,),
            honoured=(AlterTableProperty.INDEXES, AlterTableProperty.TRANSACTIONAL),
        )


class OracleAlterDropIndexSuggestionMixin:
    """Answer the drop-index operation with ``DROP INDEX``."""

    def suggest_alter_drop_index(self, request: AlterDropIndexRequest) -> AlterDropIndexSuggestion:
        if not isinstance(request.table, Table):
            return alter_refused(
                self,
                request,
                AlterDropIndexSuggestion,
                "ALTER TABLE needs an expression Table reference",
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
            )
        if not request.name:
            return alter_refused(
                self,
                request,
                AlterDropIndexSuggestion,
                "DROP INDEX needs an index name",
                fallbacks=(ChangePointFallback.SUPPLY_FIELD,),
            )
        if not self.supports_drop_index():
            return alter_refused(
                self,
                request,
                AlterDropIndexSuggestion,
                "this Oracle dialect cannot drop an index",
            )
        if request.if_exists and not self.supports_index_if_exists():
            return alter_refused(
                self,
                request,
                AlterDropIndexSuggestion,
                "Oracle has no DROP INDEX IF EXISTS on this version",
            )
        step = AlterStep(
            AlterStepRole.DROP_INDEX,
            DropIndexStatement(
                self,
                index=Index(self, request.name),
                table=request.table,
                if_exists=request.if_exists,
            ),
            target=request.name,
        )
        return alter_valued(
            self,
            request,
            AlterDropIndexSuggestion,
            (step,),
            honoured=(AlterTableProperty.INDEXES, AlterTableProperty.TRANSACTIONAL),
        )


class OracleAlterRenameIndexSuggestionMixin:
    """Refuse the rename-index operation: Oracle has no index rename."""

    def suggest_alter_rename_index(
        self, request: AlterRenameIndexRequest
    ) -> AlterRenameIndexSuggestion:
        return alter_refused(
            self,
            request,
            AlterRenameIndexSuggestion,
            (
                "Oracle has no RENAME INDEX; drop and re-create it in a migration "
                "with its full declaration"
            ),
        )
