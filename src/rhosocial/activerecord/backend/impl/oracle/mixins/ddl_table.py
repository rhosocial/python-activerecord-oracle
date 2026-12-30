# src/rhosocial/activerecord/backend/impl/oracle/mixins/ddl_table.py
"""Oracle table DDL domain: CREATE TABLE and DROP TABLE in one module.

The table domain is one functional group on every layer: core folds its
per-statement table mixins into ``mixins/ddl_table.py`` and names the domain
once as ``protocols/ddl/table``, so answering it from three backend modules
split one group in two (``oracle:ddl_table`` for the create-side properties,
``oracle:ddl_table_op`` for the drop-side statement, and ``oracle:ddl`` for the
create-side statement itself). Everything the dialect emits for a table now
lives here: the ``CREATE TABLE`` formatter, the table-level property switches
and clause formatters, and the ``DROP TABLE`` formatter with its
``IF EXISTS`` / ``CASCADE CONSTRAINTS`` / ``PURGE`` switches.
"""

from typing import Any, List, Optional, Protocol, Tuple, TYPE_CHECKING, runtime_checkable

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError

from .if_exists import supports_statement_if_exists


@runtime_checkable
class _TablespaceCarrier(Protocol):
    """A table-options object that declares a storage tablespace."""

    tablespace: Optional[str]

if TYPE_CHECKING:  # pragma: no cover
    from rhosocial.activerecord.backend.expression.statements import (
        CreateTableStatement,
        DropTableStatement,
    )
    from ..expression.query_parts.table import OracleTableCompressionClauseExpression, OracleTablespaceClauseExpression


def _as_sql_string_literal(text: str) -> str:
    """Double embedded single quotes in a value bound for a SQL string literal.

    The PL/SQL ``IF NOT EXISTS`` fallback embeds a declared DDL statement inside
    ``EXECUTE IMMEDIATE '...'``. Escaping happens here, at the point where a
    value becomes a string-literal atom, so the formatter only concatenates
    already-escaped fragments instead of rewriting finished SQL text.
    """
    return text.replace("'", "''")


class OracleTableMixin(object):
    """Oracle table DDL: CREATE TABLE and DROP TABLE, with their switches.

    Capability flags and the Oracle-only clause formatters (tablespace,
    compression) sit beside the statements they qualify, which is what keeps
    the table domain one group. This mixin intentionally does NOT duplicate the
    canonical column-definition formatters: a column formats through
    ``OracleDDLColumnMixin`` in :mod:`.ddl_column`, reached from
    ``format_create_table_statement`` below, and a table-level constraint
    through the same module's ``format_table_constraint``.

    Oracle specifics captured here:

    * No ``CREATE TABLE ... LIKE`` syntax — schema cloning must use CTAS
      (``CREATE TABLE t AS SELECT ...``).
    * No inline index definitions inside ``CREATE TABLE`` — indexes are
      created via separate ``CREATE INDEX`` statements.
    * No MySQL-style ``ENGINE=`` clause; physical placement is controlled
      through tablespaces (``TABLESPACE ...``).
    * Advanced Compression Option (``COMPRESS FOR ...`` / ``NOCOMPRESS``).
    * Index-Organized Tables (``ORGANIZATION INDEX``).
    * Global Temporary Tables (``GLOBAL TEMPORARY``).
    * External tables (``EXTERNAL ORACLE_LOADER``).
    * ``DROP TABLE`` has no bare ``CASCADE``/``RESTRICT``: the narrower
      ``CASCADE CONSTRAINTS`` spelling is what the server accepts.
    """

    __capability_kind__ = "container"

    def supports_create_table_like(self) -> bool:
        """Oracle has no CREATE TABLE LIKE; use CTAS instead."""
        return False


    def supports_create_table_as_bind_parameters(self) -> bool:
        """Oracle's DDL statements never carry bind variables.

        Measured on 18c / 21c / 26ai: the driver rejects the statement
        before the server sees it -- "DPY-4009: 0 positional bind values are
        required but 1 were provided" -- so the portable spelling is
        refused rather than formatted for the driver to reject.
        """
        return False
    def supports_inline_index(self) -> bool:
        """Indexes must be defined via a separate CREATE INDEX statement."""
        return False

    def supports_storage_engine_option(self) -> bool:
        """Oracle has no ENGINE= concept; TABLESPACE is handled separately."""
        return False

    def supports_tablespace_option(self) -> bool:
        """Oracle supports CREATE TABLE ... TABLESPACE ...."""
        return True

    def supports_compress_option(self) -> bool:
        """Oracle Advanced Compression Option: COMPRESS/NOCOMPRESS, OLTP COMPRESS."""
        return True

    def supports_iot(self) -> bool:
        """Index-Organized Tables via ORGANIZATION INDEX are supported."""
        return True

    def supports_temporary_table(self) -> bool:
        """GLOBAL TEMPORARY tables are supported."""
        return True

    def supports_external_table(self) -> bool:
        """EXTERNAL ORACLE_LOADER tables are supported."""
        return True

    def supports_copyright_compatibility(self) -> bool:
        """Oracle has no copyright-compatibility mode (e.g. MySQL forks)."""
        return False

    def format_table_compression_clause_expression(
        self, expr: "OracleTableCompressionClauseExpression"
    ) -> Tuple[str, tuple]:
        """Format a OracleTableCompressionClauseExpression into SQL and params."""
        mode = expr.mode
        if mode is None:
            return "NOCOMPRESS", ()
        normalized = str(mode).strip().upper()
        if normalized == "NONE" or normalized == "":
            return "NOCOMPRESS", ()
        return f"COMPRESS FOR {normalized}", ()

    def format_tablespace_clause_expression(self, expr: "OracleTablespaceClauseExpression") -> Tuple[str, tuple]:
        """Format a OracleTablespaceClauseExpression into SQL and params."""
        return f"TABLESPACE {self.format_identifier(expr.tablespace_name)}", ()

    def format_create_table_statement(self, expr: "CreateTableStatement") -> Tuple[str, tuple]:
        """Format CREATE TABLE statement for Oracle.

        Oracle accepts the native ``IF NOT EXISTS`` clause from 19c Release
        Update 19.28 and in the 23ai base release, so on those servers the
        clause is formatted as written. Below that capability the request is
        still honoured through the documented fallback: an anonymous PL/SQL
        block that checks ``user_tables`` and only executes the DDL when the
        table does not exist. The fallback cannot wrap a global temporary
        table or a statement carrying bind parameters, and those combinations
        are refused by name rather than silently losing the flag.

        Raises:
            TypeError: ``expr.table`` is not a
                :class:`~rhosocial.activerecord.backend.expression.objects.Table`.
                Any other catalogue object carries its own ``format_method``, so
                it would format its own name here and the statement would
                silently create a table named after, say, an index.
            UnsupportedFeatureError: ``expr.if_not_exists`` was requested below
                the native capability in a shape the fallback cannot express.
        """
        from rhosocial.activerecord.backend.expression.objects import Table
        from rhosocial.activerecord.backend.expression.statements import CreateTableOptions

        if not isinstance(expr.table, Table):
            raise TypeError(
                f"CreateTableStatement.table must be a Table, " f"got {type(expr.table).__name__}"
            )

        table_options = expr.table_options
        if isinstance(table_options, CreateTableOptions) and table_options.comment:
            # Oracle annotates comments through the standalone COMMENT ON
            # statement (no inline table option); a comment on the table
            # options is never silently dropped.
            raise UnsupportedFeatureError(
                self.name,
                "TABLE COMMENT",
                "Oracle has no inline table comment; use a standalone "
                "COMMENT ON TABLE statement.",
            )
        if expr.inherits:
            # Oracle has no table inheritance; a declared INHERITS clause is
            # never silently dropped.
            raise UnsupportedFeatureError(
                self.name,
                "table INHERITS",
                "Oracle does not support table inheritance.",
            )
        if expr.storage_options is not None:
            # Oracle has no generic WITH (...) storage options clause.
            raise UnsupportedFeatureError(
                self.name,
                "storage options",
                "Oracle does not support the generic WITH (...) storage " "options clause.",
            )
        all_params: List[Any] = []
        native_if_not_exists = bool(expr.if_not_exists and self.supports_if_not_exists_table())
        parts = ["CREATE"]
        if expr.temporary:
            parts.append("GLOBAL TEMPORARY")
        parts.append("TABLE")
        if native_if_not_exists:
            parts.append("IF NOT EXISTS")
        # The table is a catalogue object on the expression, so it is formatted
        # by its own protocol -- an owner, when the expression carries one, is
        # quoted by the same rules as everywhere else in the backend.
        parts.append(expr.table.to_sql()[0])

        column_parts: List[str] = []
        for col_def in expr.columns:
            col_sql, col_params = self.format_column_definition(col_def)
            column_parts.append(col_sql)
            all_params.extend(col_params)

        for t_const in expr.table_constraints:
            const_sql, const_params = self.format_table_constraint(t_const)
            column_parts.append(const_sql)
            all_params.extend(const_params)

        parts.append(f"({', '.join(column_parts)})")

        # TABLESPACE: expr.tablespace takes precedence; the structured
        # TableOptions serves as the fallback (Oracle has no ENGINE/CHARSET).
        tablespace = expr.tablespace
        if not tablespace:
            to = expr.table_options
            if isinstance(to, _TablespaceCarrier):
                tablespace = to.tablespace
        if tablespace:
            parts.append(f"TABLESPACE {self.format_identifier(tablespace)}")

        if expr.partition is not None:
            partition_sql, partition_params = expr.partition.to_sql()
            if partition_sql:
                parts.append(partition_sql.strip())
                all_params.extend(partition_params)

        statement = " ".join(parts)

        if expr.if_not_exists and not native_if_not_exists:
            if expr.temporary or all_params:
                # The fallback wraps the statement in dynamic SQL, which cannot
                # be done for a global temporary table (the block would not
                # control the session's temporary segment) or for a statement
                # carrying bind parameters (EXECUTE IMMEDIATE has no binds
                # here). Refuse by name rather than silently drop the flag.
                raise UnsupportedFeatureError(
                    self.name,
                    "CREATE TABLE IF NOT EXISTS",
                    "Oracle has no native CREATE TABLE IF NOT EXISTS below 19c "
                    "Release Update 19.28 / 23ai, and the PL/SQL existence-check "
                    "fallback cannot wrap a global temporary table or a statement "
                    "carrying bind parameters.",
                )
            # Oracle has no IF NOT EXISTS for CREATE TABLE before that
            # capability; guard with a user_tables existence check inside an
            # anonymous block. The DDL is dynamic SQL, so any embedded single
            # quotes must be doubled before it becomes a string literal.
            embedded = _as_sql_string_literal(statement)
            table_upper = expr.table.name.upper()
            statement = (
                f"DECLARE v_cnt NUMBER; "
                f"BEGIN SELECT COUNT(*) INTO v_cnt FROM user_tables "
                f"WHERE table_name = '{table_upper}'; "
                f"IF v_cnt = 0 THEN EXECUTE IMMEDIATE '{embedded}'; END IF; END;"
            )

        return statement, tuple(all_params)

    def supports_if_not_exists_table(self) -> bool:
        """Whether CREATE TABLE accepts the native ``IF NOT EXISTS`` clause.

        Oracle added it with 19c Release Update 19.28 and ships it in the 23ai
        base release; the 21c line has no such spelling. See
        :func:`~.if_exists.supports_statement_if_exists` for the two anchors.
        Below that capability the CREATE TABLE formatter keeps its documented
        PL/SQL existence-check fallback, so the request is not silently lost.
        """
        return supports_statement_if_exists(self)

    def supports_if_exists_table(self) -> bool:
        """Whether DROP TABLE accepts the native ``IF EXISTS`` clause.

        Same two anchors as :meth:`supports_if_not_exists_table` (19c RU 19.28
        and 23ai+); 21c and older lines are refused by name by the formatter.
        """
        return supports_statement_if_exists(self)

    def supports_drop_table_cascade(self) -> bool:
        """Oracle does NOT accept the bare CASCADE keyword on DROP TABLE.

        Oracle uses the dialect-specific ``CASCADE CONSTRAINTS`` form, which is
        narrower than SQL-standard CASCADE (only drops constraints that
        reference this table, not views/triggers/materialized views/synonyms).
        """
        return False

    def supports_drop_table_restrict(self) -> bool:
        """Oracle does NOT accept the RESTRICT keyword on DROP TABLE."""
        return False

    def supports_cascade_constraints(self) -> bool:
        """Oracle supports the backend-specific ``CASCADE CONSTRAINTS`` form.

        Semantics: drop all referential and check constraints that reference
        this table. Does NOT drop views, triggers, materialized views or
        synonyms (they must be dropped separately, or the DROP will fail with
        ORA-02449).
        """
        return True

    def supports_purge_on_drop_table(self) -> bool:
        """Oracle supports the PURGE option on DROP TABLE (bypass recycle bin)."""
        return True

    def format_drop_table_statement(
        self, expr: "DropTableStatement"
    ) -> Tuple[str, tuple]:
        """Format DROP TABLE for Oracle.

        Oracle accepts the statement-level ``IF EXISTS`` clause from 19c
        Release Update 19.28 and in the 23ai base release; below that
        capability the request is refused by name rather than dropped (21c,
        for instance, rejects it). Oracle has no bare CASCADE/RESTRICT
        keyword; instead, the dialect-specific ``CASCADE CONSTRAINTS`` form
        (optionally followed by ``PURGE``) is emitted when ``expr.cascade``
        is True. The typed ``expr.purge`` flag appends PURGE.

        Args:
            expr: the drop statement, carrying the table, ``if_exists``,
                ``cascade`` / ``restrict`` and ``purge`` flags.

        Returns:
            Tuple of (SQL string, table parameters tuple).

        Raises:
            TypeError: ``expr.table`` is not a
                :class:`~rhosocial.activerecord.backend.expression.objects.Table`.
                Another catalogue object formats its own name, so the statement
                would drop an index and name a table.
            UnsupportedFeatureError: ``expr.if_exists`` was requested below the
                documented capability, ``expr.restrict`` was requested and the
                probe is ``False``, or CASCADE CONSTRAINTS is unavailable.
        """
        from rhosocial.activerecord.backend.expression.objects import Table

        if not isinstance(expr.table, Table):
            raise TypeError(
                f"DropTableStatement.table must be a Table, "
                f"got {type(expr.table).__name__}"
            )

        parts = ["DROP TABLE"]
        if expr.if_exists:
            if not self.supports_if_exists_table():
                raise UnsupportedFeatureError(
                    self.name,
                    "DROP TABLE IF EXISTS",
                    "Oracle has no DROP TABLE IF EXISTS before 19c Release "
                    "Update 19.28 / 23ai (21c has no such spelling).",
                )
            parts.append("IF EXISTS")
        table_sql, table_params = expr.table.to_sql()
        parts.append(table_sql)
        if expr.cascade:
            if not self.supports_cascade_constraints():
                raise UnsupportedFeatureError(self.name, "DROP TABLE ... CASCADE CONSTRAINTS")
            parts.append("CASCADE CONSTRAINTS")
        if expr.restrict:
            if not self.supports_drop_table_restrict():
                raise UnsupportedFeatureError(self.name, "DROP TABLE ... RESTRICT")
            parts.append("RESTRICT")
        if expr.purge and self.supports_purge_on_drop_table():
            parts.append("PURGE")
        return " ".join(parts), table_params