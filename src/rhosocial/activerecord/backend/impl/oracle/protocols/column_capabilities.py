# oracle/protocols/column_generated.py
"""Auto-generated protocol declarations (P7, 2026-09-01).

Functional-group principle: every public format_*/supports_* on a
backend mixin is declared here so dialect users can program against
the capability contract.  Regenerate via scripts/p7_generate_protocols.py
when mixins gain new public formatting methods.
"""

from typing import Tuple

from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:  # pragma: no cover
    from ..expression.operators.alter_table import (
        OracleDropUnusedColumnsAction,
        OracleMoveTableAction,
        OracleReadOnlyAction,
        OracleRowMovementAction,
        OracleSetUnusedColumnsAction,
        OracleShrinkSpaceAction,
    )

class OracleModifyColumnSupport(Protocol):
    """Auto-generated capability protocol (P7)."""

    def supports_modify_column(self) -> bool:
        ...  # pragma: no cover
    def supports_change_column(self) -> bool:
        ...  # pragma: no cover
    def supports_add_column_position(self) -> bool:
        ...  # pragma: no cover
    def supports_set_default(self) -> bool:
        ...  # pragma: no cover
    def supports_modify_type_with_data(self) -> bool:
        ...  # pragma: no cover
    def format_modify_column_action(self, expr: 'ModifyColumn') -> Tuple[str, tuple]:
        ...  # pragma: no cover
    def format_rename_column_action(self, expr: 'RenameObject') -> Tuple[str, tuple]:
        ...  # pragma: no cover
    def supports_set_unused(self) -> bool:
        ...  # pragma: no cover
    def supports_drop_unused_columns(self) -> bool:
        ...  # pragma: no cover
    def supports_move_table(self) -> bool:
        ...  # pragma: no cover
    def supports_shrink_space(self) -> bool:
        ...  # pragma: no cover
    def supports_read_only(self) -> bool:
        ...  # pragma: no cover
    def supports_row_movement(self) -> bool:
        ...  # pragma: no cover
    def format_set_unused_action(self, expr: "OracleSetUnusedColumnsAction") -> Tuple[str, tuple]:
        ...  # pragma: no cover
    def format_drop_unused_columns_action(self, expr: "OracleDropUnusedColumnsAction") -> Tuple[str, tuple]:
        ...  # pragma: no cover
    def format_move_table_statement(self, expr: "OracleMoveTableAction") -> Tuple[str, tuple]:
        ...  # pragma: no cover
    def format_shrink_space_statement(self, expr: "OracleShrinkSpaceAction") -> Tuple[str, tuple]:
        ...  # pragma: no cover
    def format_read_only_statement(self, expr: "OracleReadOnlyAction") -> Tuple[str, tuple]:
        ...  # pragma: no cover
    def format_row_movement_statement(self, expr: "OracleRowMovementAction") -> Tuple[str, tuple]:
        ...  # pragma: no cover
