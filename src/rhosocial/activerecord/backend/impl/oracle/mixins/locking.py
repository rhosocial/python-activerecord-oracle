# src/rhosocial/activerecord/backend/impl/oracle/mixins/locking.py
"""Oracle row-level locking mixin.

Oracle provides multiple FOR UPDATE variants for row-level locking:
``FOR UPDATE``, ``FOR UPDATE NOWAIT``, ``FOR UPDATE WAIT n``,
``FOR UPDATE SKIP LOCKED`` (11g+) and ``FOR UPDATE OF cols``. There is no
native ``FOR SHARE`` syntax; SHARE-style locking is expressed via
``FOR UPDATE OF`` against specific columns.

This mixin is mixed into :class:`OracleDialect` alongside the other
dialect mixins. All methods are defensive and side-effect free; they
return strings or booleans only.
"""

from typing import Any, List, Tuple, TYPE_CHECKING

if TYPE_CHECKING:
    from ..expression.statements.locking import OracleForUpdateExpression, OracleLockTableStatement
    from rhosocial.activerecord.backend.expression.query_parts import ForUpdateClause


class OracleLockingMixin(object):
    """Oracle row-level locking mixin.

    Oracle has no ``SET ... lock_wait_timeout`` equivalent; lock waiting
    is controlled inline via ``WAIT n`` / ``NOWAIT`` on the FOR UPDATE
    clause. The dialect's ``version`` tuple is consulted for
    version-gated features like ``SKIP LOCKED`` (11g+).
    """

    #: No group-level master gate: each member probe answers its own question.
    __capability_gate__ = False

    # region capability flags
    def supports_for_share(self) -> bool:
        """Oracle has no native FOR SHARE clause; use FOR UPDATE OF."""
        return False

    def supports_for_update_nowait(self) -> bool:
        """Oracle supports FOR UPDATE NOWAIT."""
        return True

    def supports_for_update_wait(self) -> bool:
        """Oracle supports FOR UPDATE WAIT n."""
        return True

    def supports_for_update_skip_locked(self) -> bool:
        """Oracle supports FOR UPDATE SKIP LOCKED since 11g."""
        version = getattr(self, "version", (11, 0, 0))
        return version >= (11, 0, 0)

    def supports_for_update_of(self) -> bool:
        """Oracle supports column-level FOR UPDATE OF."""
        return True

    def supports_lock_timeout(self) -> bool:
        """Oracle has no SET lock_wait timeout; uses WAIT n / NOWAIT inline."""
        return False

    # endregion

    # region syntax helpers
    def get_lock_wait_syntax(self, wait_seconds: int) -> str:
        """Render inline lock wait syntax for a wait duration.

        Args:
            wait_seconds: non-negative integer seconds.

        Returns:
            ``"WAIT <n>"`` for positive values, ``"NOWAIT"`` for ``0``.
        """
        if wait_seconds is None or wait_seconds == 0:
            return "NOWAIT"
        return f"WAIT {int(wait_seconds)}"

    def format_for_update_clause(
        self,
        expr: "ForUpdateClause",
    ) -> Tuple[str, tuple]:
        """Compose an Oracle FOR UPDATE clause.

        Oracle lock options are mutually exclusive: at most one of
        NOWAIT / WAIT n / SKIP LOCKED may be applied. Composition order
        matches Oracle's documented grammar: ``FOR UPDATE [OF cols]
        [NOWAIT | WAIT n | SKIP LOCKED]``.

        Args:
            clause: The ForUpdateClause node containing optional OF columns
                and the NOWAIT / SKIP LOCKED flags.

        Returns:
            ``(sql_string, params_tuple)``; Oracle's FOR UPDATE option
            syntax takes no parameters, so the params tuple is always
            empty unless ``of_columns`` yields expression parameters.
        """
        all_params: List[Any] = []

        from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
        from rhosocial.activerecord.backend.expression import LockStrength
        from ..expression.statements.locking import OracleForUpdateClause

        if expr.strength != LockStrength.UPDATE:
            # The message names the strength the way a SQL writer spells it,
            # which is `.phrase`; `.value` is the word an artifact carries and
            # reads as a bare `update` with no `FOR ` in front of it.
            raise UnsupportedFeatureError(
                self.name, f"{expr.strength.phrase} (unsupported lock strength)"
            )

        sql_parts: List[str] = ["FOR UPDATE"]

        # OF <columns>
        of_columns = expr.of_columns or []
        of_parts: List[str] = []
        for col in of_columns:
            if isinstance(col, str):
                of_parts.append(self.format_identifier(col))
            else:
                col_sql, col_params = col.to_sql()
                of_parts.append(col_sql)
                all_params.extend(col_params)
        if of_parts:
            sql_parts.append(f"OF {', '.join(of_parts)}")

        # Wait options: NOWAIT | WAIT n | SKIP LOCKED (mutually exclusive)
        nowait = expr.nowait
        skip_locked = expr.skip_locked
        wait = expr.wait if isinstance(expr, OracleForUpdateClause) else None

        if nowait:
            sql_parts.append("NOWAIT")
        elif skip_locked:
            if not self.supports_for_update_skip_locked():
                raise UnsupportedFeatureError(self.name, "SKIP LOCKED (requires Oracle 11g+)")
            sql_parts.append("SKIP LOCKED")
        elif isinstance(wait, int) and wait >= 0:
            sql_parts.append(f"WAIT {wait}")

        return " ".join(sql_parts), tuple(all_params)

    # endregion

    def format_oracle_for_update_expression(
        self, expr: "OracleForUpdateExpression"
    ) -> Tuple[str, tuple]:
        """Render an ``OracleForUpdateExpression``.

        Oracle's options are mutually exclusive and ordered ``FOR UPDATE [OF
        cols] [NOWAIT | WAIT n | SKIP LOCKED]``; the constructor is what
        refuses a combination Oracle cannot spell, so this formatter emits the
        one option the node carries.
        """
        parts = ["FOR UPDATE"]

        if expr.columns:
            cols = ", ".join(self.format_identifier(c) for c in expr.columns)
            parts.append(f"OF {cols}")

        if expr.nowait:
            parts.append("NOWAIT")
        elif expr.wait_seconds is not None:
            parts.append(f"WAIT {expr.wait_seconds}")
        elif expr.skip_locked:
            parts.append("SKIP LOCKED")

        return (" ".join(parts), ())

    def format_oracle_lock_table_statement(
        self, expr: "OracleLockTableStatement"
    ) -> Tuple[str, tuple]:
        """Render an ``OracleLockTableStatement``.

        A table-level lock is a statement the dialect spells, so the node
        holds the table, the mode and the NOWAIT flag and the text is
        assembled here -- the split the org rules' §16.2 asks for, and which
        this node previously did not observe (it rendered itself). The mode
        is uppercased on the way out so a caller writing "share" gets
        Oracle's spelling; the constructor is what refuses a mode Oracle has
        no form of.
        """
        sql = f"LOCK TABLE {self.format_identifier(expr.table)} " f"IN {expr.mode.upper()} MODE"
        if expr.nowait:
            sql += " NOWAIT"
        return (sql, ())
