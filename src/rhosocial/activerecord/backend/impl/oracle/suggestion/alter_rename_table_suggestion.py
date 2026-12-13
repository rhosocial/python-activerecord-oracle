# src/rhosocial/activerecord/backend/impl/oracle/suggestion/alter_rename_table_suggestion.py
"""Oracle's ALTER answer for a table rename.

Oracle renames the table in place with ``ALTER TABLE ... RENAME TO``; the
request validation guarantees a non-empty target name.
"""

from __future__ import annotations

from ....expression.objects import Table
from ....expression.statements import AlterTableStatement, RenameTableAction
from ....suggestion import (
    AlterRenameTableRequest,
    AlterRenameTableSuggestion,
    AlterStep,
    AlterStepRole,
    AlterTableProperty,
    ChangePointFallback,
)
from ._alter_common import alter_refused, alter_valued

__all__ = ["OracleAlterRenameTableSuggestionMixin"]


class OracleAlterRenameTableSuggestionMixin:
    """Answer the rename-table operation with Oracle's ``RENAME TO``."""

    def suggest_alter_rename_table(
        self, request: AlterRenameTableRequest
    ) -> AlterRenameTableSuggestion:
        if not isinstance(request.table, Table):
            return alter_refused(
                self,
                request,
                AlterRenameTableSuggestion,
                "ALTER TABLE needs an expression Table reference",
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
            )
        step = AlterStep(
            AlterStepRole.RENAME_TABLE,
            AlterTableStatement(
                self,
                request.table,
                RenameTableAction(self, request.table.name, request.new_name),
            ),
            target=request.new_name,
        )
        return alter_valued(
            self,
            request,
            AlterRenameTableSuggestion,
            (step,),
            honoured=(AlterTableProperty.TABLE, AlterTableProperty.TRANSACTIONAL),
        )
