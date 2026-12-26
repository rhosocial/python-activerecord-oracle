# src/rhosocial/activerecord/backend/impl/oracle/mixins/column.py
from typing import Any, List, Protocol, Tuple, Union, TYPE_CHECKING, runtime_checkable

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression.statements import DropColumnAction


@runtime_checkable
class _Valued(Protocol):
    """A value that carries its payload as ``value`` (literal wrappers)."""

    value: Any

if TYPE_CHECKING:
    from ..expression.operators.alter_table import (
        OracleDropUnusedColumnsAction,
        OracleModifyColumnVisibilityAction,
        OracleMoveTableAction,
        OracleReadOnlyAction,
        OracleRowMovementAction,
        OracleSetUnusedColumnsAction,
        OracleShrinkSpaceAction,
    )
    from rhosocial.activerecord.backend.expression.statements import AlterTableStatement
    from rhosocial.activerecord.backend.expression.statements import (
        AddColumn,
        AlterColumnAction,
        DropTableConstraintAction,
        ModifyColumn,
        RenameObject,
    )


class OracleModifyColumnMixin:
    """Oracle ALTER TABLE column-modification mixin.

    Oracle uses ``ALTER TABLE ... MODIFY (col TYPE [constraint])`` for column
    modifications, ``RENAME COLUMN old TO new`` for renames, and ``DROP COLUMN``
    for removals. There is no direct equivalent of MySQL's ``CHANGE COLUMN``
    (which renames + redefines in a single clause), and positional ``ADD COLUMN``
    is not honored — new columns are always appended to the end of the row.

    Oracle (<= 19c) does **not** support the vendor extensions
    ``ADD COLUMN IF NOT EXISTS``, ``DROP COLUMN IF EXISTS`` or
    ``DROP CONSTRAINT IF EXISTS``: Oracle's grammar has no column- or
    constraint-level ``IF [NOT] EXISTS`` on any line, 23ai included (its
    ``drop_column_clause`` / ``drop_constraint_clause`` grammar carries none).
    The statement-level clause is a different thing: ``DROP TABLE``, ``DROP
    VIEW``, ``DROP INDEX``, ``DROP SEQUENCE``, ``DROP TYPE`` and their CREATE
    counterparts accept ``IF [NOT] EXISTS`` from 19c Release Update 19.28 and
    in the 23ai base release (not on 21c). Requesting any of these column
    modifiers raises ``UnsupportedFeatureError``; applications should
    pre-check ``USER_TAB_COLUMNS`` / ``USER_CONSTRAINTS`` instead.
    """

    #: No group-level master gate: each member probe answers its own question.
    __capability_gate__ = False

    def supports_add_column_if_not_exists(self) -> bool:
        return False

    def supports_drop_column_if_exists(self) -> bool:
        return False

    def supports_drop_constraint_if_exists(self) -> bool:
        """Oracle does not support ``DROP CONSTRAINT IF EXISTS``.

        Measured on 21c XE (18c and 23c agree): ``ALTER TABLE t DROP
        CONSTRAINT IF EXISTS c`` is refused with ``ORA-01735: invalid ALTER
        TABLE option``.  Unlike MySQL -- where the syntax is missing
        outright -- Oracle parses the statement and rejects the option, so a
        caller must pre-check ``USER_CONSTRAINTS`` rather than rely on
        catching an error code.
        """
        return False

    def supports_modify_column(self) -> bool:
        return True

    def supports_change_column(self) -> bool:
        return False

    def supports_rename_column(self) -> bool:
        return True

    def supports_add_column_position(self) -> bool:
        return False

    def supports_drop_column(self) -> bool:
        return True

    def supports_set_default(self) -> bool:
        return True

    def supports_modify_type_with_data(self) -> bool:
        return True

    def format_alter_column_action(self, expr: "AlterColumnAction") -> Tuple[str, tuple]:
        """Format an ``ALTER COLUMN`` action for Oracle.

        Oracle has no ``SET DATA TYPE`` spelling: a type change is a column
        redefinition rendered as ``MODIFY (col type)``. The SET DATA TYPE
        operation is routed through the same MODIFY rendering path used by
        :meth:`format_modify_column_action`; every other column-property
        operation (SET/DROP DEFAULT, SET/DROP NOT NULL) keeps the core
        behavior.

        Args:
            expr: The ALTER COLUMN action carrying the column name and the
                requested operation.

        Returns:
            A ``(sql, params)`` tuple.

        Raises:
            UnsupportedFeatureError: If the dialect refuses a data-type change.
        """
        from rhosocial.activerecord.backend.expression.statements import (
            ModifyColumnAction,
            operation_spelling,
        )
        from rhosocial.activerecord.backend.expression.statements import (
            ColumnDefinition,
        )

        operation = operation_spelling(expr.operation)
        if operation == "SET DATA TYPE":
            if not self.supports_alter_column_type():
                raise UnsupportedFeatureError(
                    self.name,
                    "ALTER COLUMN SET DATA TYPE",
                    f"{self.name} does not support changing a column data type.",
                )
            col = ColumnDefinition(self, expr.column_name, expr.new_value)
            return self.format_modify_column_action(ModifyColumnAction(self, col))
        # Oracle expresses column-property changes through MODIFY (col ...), not
        # the SQL-standard ALTER COLUMN ... SET/DROP clauses.
        if operation in ("SET DEFAULT", "DROP DEFAULT"):
            if not self.supports_alter_column_default():
                raise UnsupportedFeatureError(
                    self.name,
                    f"ALTER COLUMN {operation}",
                    f"{self.name} does not support ALTER COLUMN SET/DROP DEFAULT.",
                )
            col = self.format_identifier(expr.column_name)
            if operation == "DROP DEFAULT":
                return f"MODIFY ({col} DEFAULT NULL)", ()
            # DDL accepts no bind parameters, so the default is inlined.
            new_value = expr.new_value
            value = new_value.value if isinstance(new_value, _Valued) else new_value
            return f"MODIFY ({col} DEFAULT {self.inline_sql_literal(value)})", ()
        if operation in ("SET NOT NULL", "DROP NOT NULL"):
            if not self.supports_alter_column_nullability():
                raise UnsupportedFeatureError(
                    self.name,
                    "ALTER COLUMN",
                    f"{self.name} does not support ALTER COLUMN SET/DROP NOT NULL.",
                )
            col = self.format_identifier(expr.column_name)
            suffix = "NOT NULL" if operation == "SET NOT NULL" else "NULL"
            return f"MODIFY ({col} {suffix})", ()
        return super().format_alter_column_action(expr)

    def format_modify_column_action(self, expr: "ModifyColumn") -> Tuple[str, tuple]:
        """Format MODIFY action for ALTER TABLE.

        Oracle's clause is ``MODIFY (col_name data_type ...)`` — the column
        definition (type, default, constraints) is supplied inside the
        parentheses. Here we emit the basic ``MODIFY (col type)`` form; the
        surrounding ``ALTER TABLE`` wrapper and parentheses grouping are
        applied by the caller.
        """
        col = expr.column
        col_sql, col_params = self.format_column_definition(col)
        sql = f"MODIFY ({col_sql})"
        return sql, col_params

    def format_modify_column_visibility_action(
        self, expr: "OracleModifyColumnVisibilityAction"
    ) -> Tuple[str, tuple]:
        """Format ``MODIFY (col VISIBLE|INVISIBLE)`` for ALTER TABLE."""
        if self.version < (12, 1, 0):
            raise UnsupportedFeatureError(
                self.name,
                "ALTER TABLE MODIFY column visibility",
                suggestion=(
                    f"Oracle {self.version} does not support column visibility; "
                    "it requires Oracle 12c (12.1) or later."
                ),
            )
        visibility = "VISIBLE" if expr.visible else "INVISIBLE"
        col = self.format_identifier(expr.column_name)
        return f"MODIFY ({col} {visibility})", ()

    def format_rename_column_action(self, expr: "RenameObject") -> Tuple[str, tuple]:
        """Format RENAME COLUMN action for ALTER TABLE."""
        sql = f"RENAME COLUMN {self.format_identifier(expr.old_name)} TO {self.format_identifier(expr.new_name)}"
        return sql, ()

    def format_drop_column_action(self, expr: Union[DropColumnAction, str]) -> Tuple[str, tuple]:
        """Format DROP COLUMN action for ALTER TABLE.

        Oracle does not support ``DROP COLUMN IF EXISTS``. The plain form
        is ``DROP COLUMN <col>``; the method accepts both the ``DropColumn``
        action object (new interface) and a bare column name (legacy
        signature) for backward compatibility.
        """
        if isinstance(expr, DropColumnAction) and expr.if_exists is True:
            raise UnsupportedFeatureError(
                self.name,
                "ALTER TABLE DROP COLUMN IF EXISTS",
                "Oracle does not support IF EXISTS on DROP COLUMN. " "Pre-check USER_TAB_COLUMNS.",
            )
        if isinstance(expr, str):
            col_name = expr
        else:
            col_name = expr.column_name
        sql = f"DROP COLUMN {self.format_identifier(col_name)}"
        return sql, ()

    def format_add_column_action(self, expr: "AddColumn") -> Tuple[str, tuple]:
        """Format ADD COLUMN action for ALTER TABLE.

        Oracle spells an added column ``ADD (<column definition>)``; the
        SQL-standard ``ADD COLUMN`` production is not in its grammar (a live
        server reports ``ORA-03050: invalid identifier`` for the ``COLUMN``
        keyword in that position). ``IF NOT EXISTS`` is refused before the
        clause is built.
        """
        if expr.if_not_exists:
            raise UnsupportedFeatureError(
                self.name,
                "ALTER TABLE ADD COLUMN IF NOT EXISTS",
                "Oracle does not support IF NOT EXISTS on ADD COLUMN. "
                "Pre-check USER_TAB_COLUMNS.",
            )
        column_sql, column_params = self.format_column_definition(expr.column)
        return f"ADD ({column_sql})", column_params

    def format_drop_table_constraint_action(
        self, expr: "DropTableConstraintAction"
    ) -> Tuple[str, tuple]:
        """Format DROP CONSTRAINT action for ALTER TABLE.

        This dialect spells the drop **by name only**: ``ALTER TABLE ... DROP
        CONSTRAINT <name>``. A ``DropTableConstraintAction`` can also carry the
        constraint's *declaration* so a dialect that spells kinds can render
        ``DROP PRIMARY KEY`` / ``DROP UNIQUE (<cols>)``, but Oracle composes no
        such formatter and its constraint probe does not advertise one --
        ``supports_drop_constraint_by_kind()`` stays at the core default
        ``False``.

        The address is decided first by the shared resolver,
        :meth:`_resolve_drop_constraint_address`, rather than by a local
        preference: the name form is used when only a name is given, and a
        declaration may sit beside a name *only* to confirm it -- when the
        declaration carries that same name. A declaration that disagrees with
        the name, or carries no name at all, is an ambiguous address and is
        refused by the resolver; a declaration alone has no address this
        dialect can spell and is refused there as ``DROP CONSTRAINT by kind``.

        Args:
            expr: The action carrying the constraint name, and possibly the
                declaration confirming it.

        Returns:
            A ``(sql, params)`` tuple for the name form, with empty parameters.

        Raises:
            UnsupportedFeatureError: If the action carries a declaration without
                a matching name (``DROP CONSTRAINT by kind`` or ``DROP
                CONSTRAINT address``), or if ``IF EXISTS`` is requested, which
                Oracle rejects with ``ORA-01735``.
            NotImplementedError: If the resolver ever answers a kind address
                here; this dialect has no kind formatter to spell it.
        """
        address = self._resolve_drop_constraint_address(expr)
        if address != "name":
            raise NotImplementedError(
                f"{self.name} resolved a declaration-only drop to the kind "
                f"address, but Oracle spells DROP CONSTRAINT by name only and "
                f"composes no kind formatter."
            )
        if expr.if_exists:
            raise UnsupportedFeatureError(
                self.name,
                "ALTER TABLE DROP CONSTRAINT IF EXISTS",
                "Oracle does not support IF EXISTS on DROP CONSTRAINT. "
                "Pre-check USER_CONSTRAINTS.",
            )
        return super().format_drop_table_constraint_action(expr)

    def format_alter_table_statement(self, expr: "AlterTableStatement") -> Tuple[str, tuple]:
        """Format an ALTER TABLE statement with clean clause joining.

        Mirrors the generic core implementation but joins the rendered action
        clauses without the core's leading-space hack, so a single table-level
        clause renders as ``ALTER TABLE T MOVE`` rather than ``ALTER TABLE T
        MOVE`` with a double space.
        """
        all_params: List = []
        table_sql = expr.table.to_sql()[0]
        action_sql, action_params = expr.action.to_sql()
        all_params.extend(action_params)
        return f"ALTER TABLE {table_sql} {action_sql}", tuple(all_params)

    # ----------------------------------------------------------------
    # Table-level clauses (SET UNUSED / MOVE / SHRINK / READ ONLY /
    # ROW MOVEMENT). Rendered as ALTER TABLE actions through the core
    # action-dispatch mechanism: each Oracle-specific action overrides
    # ``to_sql()`` and delegates here.
    # ----------------------------------------------------------------
    def supports_set_unused(self) -> bool:
        return True

    def supports_drop_unused_columns(self) -> bool:
        return True

    def supports_move_table(self) -> bool:
        return True

    def supports_shrink_space(self) -> bool:
        return True

    def supports_read_only(self) -> bool:
        """Oracle introduced ``ALTER TABLE ... READ ONLY`` in 11.1."""
        return self.version_at_least((11, 1, 0))

    def supports_row_movement(self) -> bool:
        return True

    def supports_modify_default_attributes(self) -> bool:
        return True

    def supports_default_on_null(self) -> bool:
        """Oracle introduced DEFAULT ON NULL in 12.1."""
        return self.version_at_least((12, 1, 0))

    def format_set_unused_action(self, expr: "OracleSetUnusedColumnsAction") -> Tuple[str, tuple]:
        """Format ``SET UNUSED (c1, c2)`` for ALTER TABLE."""
        if self.version < (9, 0, 0):
            raise UnsupportedFeatureError(
                self.name,
                "ALTER TABLE SET UNUSED",
                suggestion=(
                    f"Oracle {self.version} does not support SET UNUSED; "
                    "it requires Oracle 9i or later."
                ),
            )
        cols = ", ".join(self.format_identifier(c) for c in expr.columns)
        return f"SET UNUSED ({cols})", ()

    def format_drop_unused_columns_action(
        self, expr: "OracleDropUnusedColumnsAction"
    ) -> Tuple[str, tuple]:
        """Format ``DROP UNUSED COLUMNS`` for ALTER TABLE."""
        if self.version < (9, 0, 0):
            raise UnsupportedFeatureError(
                self.name,
                "ALTER TABLE DROP UNUSED COLUMNS",
                suggestion=(
                    f"Oracle {self.version} does not support DROP UNUSED "
                    "COLUMNS; it requires Oracle 9i or later."
                ),
            )
        return "DROP UNUSED COLUMNS", ()

    def format_move_table_statement(self, expr: "OracleMoveTableAction") -> Tuple[str, tuple]:
        """Format the ``MOVE`` clause for ALTER TABLE."""
        if self.version < (9, 0, 0):
            raise UnsupportedFeatureError(
                self.name,
                "ALTER TABLE MOVE",
                suggestion=(
                    f"Oracle {self.version} does not support ALTER TABLE "
                    "MOVE; it requires Oracle 9i or later."
                ),
            )
        if getattr(expr, "online", False) and self.version < (12, 2, 0):
            raise UnsupportedFeatureError(
                self.name,
                "ALTER TABLE MOVE ONLINE",
                suggestion=(
                    f"Oracle {self.version} does not support MOVE ONLINE; "
                    "it requires Oracle 12.2 or later."
                ),
            )
        sql = "MOVE"
        if getattr(expr, "online", False):
            sql += " ONLINE"
        if expr.tablespace_name is not None:
            sql += f" TABLESPACE {self.format_identifier(expr.tablespace_name)}"
        return sql, ()

    def format_shrink_space_statement(self, expr: "OracleShrinkSpaceAction") -> Tuple[str, tuple]:
        """Format ``SHRINK SPACE [CASCADE]`` for ALTER TABLE."""
        if self.version < (10, 0, 0):
            raise UnsupportedFeatureError(
                self.name,
                "ALTER TABLE SHRINK SPACE",
                suggestion=(
                    f"Oracle {self.version} does not support segment "
                    "shrink; it requires Oracle 10g or later."
                ),
            )
        sql = "SHRINK SPACE"
        if expr.cascade:
            sql += " CASCADE"
        return sql, ()

    def format_read_only_statement(self, expr: "OracleReadOnlyAction") -> Tuple[str, tuple]:
        """Format ``READ ONLY`` / ``READ WRITE`` for ALTER TABLE."""
        if self.version < (11, 1, 0):
            raise UnsupportedFeatureError(
                self.name,
                "ALTER TABLE READ ONLY",
                suggestion=(
                    f"Oracle {self.version} does not support READ ONLY; "
                    "it requires Oracle 11.1 or later."
                ),
            )
        return ("READ ONLY" if expr.read_only else "READ WRITE"), ()

    def format_row_movement_statement(self, expr: "OracleRowMovementAction") -> Tuple[str, tuple]:
        """Format ``ENABLE | DISABLE ROW MOVEMENT`` for ALTER TABLE."""
        if self.version < (9, 0, 0):
            raise UnsupportedFeatureError(
                self.name,
                "ALTER TABLE ROW MOVEMENT",
                suggestion=(
                    f"Oracle {self.version} does not support row "
                    "movement; it requires Oracle 9i or later."
                ),
            )
        return ("ENABLE ROW MOVEMENT" if expr.enable else "DISABLE ROW MOVEMENT"), ()

    def format_modify_default_attributes_action(
        self, expr: "OracleModifyDefaultAttributesAction"
    ) -> Tuple[str, tuple]:
        """Format ``MODIFY DEFAULT ATTRIBUTES ...`` for ALTER TABLE."""
        if self.version < (9, 0, 0):
            raise UnsupportedFeatureError(
                self.name,
                "ALTER TABLE MODIFY DEFAULT ATTRIBUTES",
                suggestion=(
                    f"Oracle {self.version} does not support MODIFY DEFAULT "
                    "ATTRIBUTES; it requires Oracle 9i or later."
                ),
            )
        sql = "MODIFY DEFAULT ATTRIBUTES"
        if getattr(expr, "partition_name", None) is not None:
            sql += f" FOR PARTITION {self.format_identifier(expr.partition_name)}"
        sql += f" TABLESPACE {self.format_identifier(expr.tablespace_name)}"
        return sql, ()

    def format_modify_column_default_on_null_action(
        self, expr: "OracleModifyColumnDefaultOnNullAction"
    ) -> Tuple[str, tuple]:
        """Format ``MODIFY (col DEFAULT [ON NULL] expr)`` for ALTER TABLE."""
        if self.version < (12, 1, 0):
            raise UnsupportedFeatureError(
                self.name,
                "ALTER TABLE MODIFY column DEFAULT ON NULL",
                suggestion=(
                    f"Oracle {self.version} does not support DEFAULT ON NULL; "
                    "it requires Oracle 12c (12.1) or later."
                ),
            )
        col = self.format_identifier(expr.column_name)
        default_sql = self.inline_sql_literal(expr.default)
        if expr.on_null:
            return f"MODIFY ({col} DEFAULT ON NULL {default_sql})", ()
        return f"MODIFY ({col} DEFAULT {default_sql})", ()
