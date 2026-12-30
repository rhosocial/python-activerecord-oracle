# src/rhosocial/activerecord/backend/impl/oracle/mixins/transaction.py
"""Oracle-specific transaction mixin."""

from typing import Dict, Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.transaction import IsolationLevel

if TYPE_CHECKING:  # pragma: no cover
    from rhosocial.activerecord.backend.expression.statements.transaction import (
        BeginTransactionStatement,
        CommitStatement,
        ReleaseSavepointStatement,
        RollbackStatement,
        SavepointStatement,
        SetTransactionStatement,
    )


class OracleTransactionMixin:
    """Mixin providing Oracle-specific transaction handling."""

    #: No group-level master gate: each member probe answers its own question.
    __capability_gate__ = False

    #: Measured on 18c/21c/26ai: only these two are accepted by
    #: ``SET TRANSACTION ISOLATION LEVEL``; the rest raise ORA-02179.
    _ISOLATION_LEVELS: Dict[IsolationLevel, str] = {
        IsolationLevel.READ_COMMITTED: "READ COMMITTED",
        IsolationLevel.SERIALIZABLE: "SERIALIZABLE",
    }

    @classmethod
    def get_isolation_level_string(cls, level: IsolationLevel) -> str:
        return cls._ISOLATION_LEVELS.get(level, "READ COMMITTED")

    def supports_isolation_level_read_uncommitted(self) -> bool:
        """Oracle has no READ UNCOMMITTED level.

        Measured on 18c/21c/26ai: ``SET TRANSACTION ISOLATION LEVEL READ
        UNCOMMITTED`` is rejected with ORA-02179 (``valid options: ISOLATION
        LEVEL { SERIALIZABLE | READ COMMITTED }``), so the level is refused
        before a transaction starts instead of being silently downgraded to
        read committed.
        """
        return False

    def supports_isolation_level_repeatable_read(self) -> bool:
        """Oracle has no REPEATABLE READ level.

        Measured on 18c/21c/26ai: ``SET TRANSACTION ISOLATION LEVEL REPEATABLE
        READ`` is rejected with ORA-02179 (``valid options: ISOLATION LEVEL
        { SERIALIZABLE | READ COMMITTED }``), so the level is refused before a
        transaction starts instead of being silently downgraded to read
        committed.
        """
        return False

    # READ COMMITTED and SERIALIZABLE inherit their True answers, and SNAPSHOT
    # inherits False, from the generic transaction control mixin.

    def supports_transaction_mode(self) -> bool:
        return True

    def supports_isolation_level_in_begin(self) -> bool:
        return False

    def supports_read_only_transaction(self) -> bool:
        return True

    def supports_deferrable_transaction(self) -> bool:
        return True

    def supports_transaction_wait(self) -> bool:
        """Oracle's ``SET TRANSACTION`` has no WAIT / NO WAIT / NOWAIT clause.

        Measured on 18c/21c/23c: ``SET TRANSACTION READ WRITE`` is accepted,
        but appending ``WAIT`` / ``NOWAIT`` / ``NO WAIT`` is rejected
        (ORA-00933 on 18c/21c, ORA-03049/ORA-03048 on 23c).  Oracle spells lock
        waiting on ``SELECT ... FOR UPDATE`` / ``LOCK TABLE``, not on the
        transaction statements, so both sides of the pair are refused by name.
        """
        return False

    def supports_savepoint(self) -> bool:
        return True

    def format_begin_transaction_statement(self, expr: "BeginTransactionStatement") -> Tuple[str, tuple]:
        """Format BEGIN for Oracle, which begins transactions implicitly.

        The statement itself formats as the empty string; a requested
        ``deferrable`` / ``not_deferrable`` mode or ``wait`` / ``no_wait`` pair
        has no Oracle spelling and is refused by name instead of being dropped.

        Raises:
            UnsupportedFeatureError: if a deferrable transaction mode or a
                lock-wait clause was requested.
        """
        params = expr.get_params()
        if params.get("deferrable"):
            raise UnsupportedFeatureError(
                self.name,
                "BEGIN DEFERRABLE",
                "Oracle begins transactions implicitly; there is no DEFERRABLE "
                "BEGIN spelling.",
            )
        if params.get("not_deferrable"):
            raise UnsupportedFeatureError(
                self.name,
                "BEGIN NOT DEFERRABLE",
                "Oracle begins transactions implicitly; there is no NOT "
                "DEFERRABLE BEGIN spelling.",
            )
        if params.get("wait"):
            raise UnsupportedFeatureError(
                self.name,
                "BEGIN WAIT",
                "Oracle begins transactions implicitly; there is no BEGIN WAIT "
                "spelling.",
            )
        if params.get("no_wait"):
            raise UnsupportedFeatureError(
                self.name,
                "BEGIN NO WAIT",
                "Oracle begins transactions implicitly; there is no BEGIN NO "
                "WAIT spelling.",
            )
        return ("", ())

    def format_commit_statement(self, expr: "CommitStatement") -> Tuple[str, tuple]:
        return ("COMMIT", ())

    def format_rollback_statement(self, expr: "RollbackStatement") -> Tuple[str, tuple]:
        params = expr.get_params()
        savepoint = params.get("savepoint")
        if savepoint:
            return (f"ROLLBACK TO SAVEPOINT {self.format_identifier(savepoint)}", ())
        return ("ROLLBACK", ())

    def format_savepoint_statement(self, expr: "SavepointStatement") -> Tuple[str, tuple]:
        return (f"SAVEPOINT {self.format_identifier(expr.name)}", ())

    def format_release_savepoint_statement(self, expr: "ReleaseSavepointStatement") -> Tuple[str, tuple]:
        return ("", ())

    def format_set_transaction_statement(self, expr: "SetTransactionStatement") -> Tuple[str, tuple]:
        """Format SET TRANSACTION for Oracle.

        ``deferrable`` formats the declared ``DEFERRABLE`` spelling; the
        explicit negative and the ``wait`` / ``no_wait`` pair have no Oracle
        form and are refused by name rather than dropped.

        Raises:
            UnsupportedFeatureError: if ``not_deferrable``, ``wait`` or
                ``no_wait`` was requested.
        """
        params = expr.get_params()
        parts = ["SET TRANSACTION"]
        isolation = params.get("isolation_level")
        if isolation:
            parts.append(f"ISOLATION LEVEL {isolation}")
        mode = params.get("mode")
        if mode:
            parts.append(str(mode))
        if params.get("deferrable"):
            parts.append("DEFERRABLE")
        if params.get("not_deferrable"):
            raise UnsupportedFeatureError(
                self.name,
                "SET TRANSACTION NOT DEFERRABLE",
                "Oracle's SET TRANSACTION has no NOT DEFERRABLE spelling.",
            )
        if params.get("wait"):
            raise UnsupportedFeatureError(
                self.name,
                "SET TRANSACTION WAIT",
                "Oracle's SET TRANSACTION has no WAIT clause.",
            )
        if params.get("no_wait"):
            raise UnsupportedFeatureError(
                self.name,
                "SET TRANSACTION NO WAIT",
                "Oracle's SET TRANSACTION has no NO WAIT / NOWAIT clause.",
            )
        return (" ".join(parts), ())