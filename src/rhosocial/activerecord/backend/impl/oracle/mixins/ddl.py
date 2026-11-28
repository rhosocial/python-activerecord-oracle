# src/rhosocial/activerecord/backend/impl/oracle/mixins/ddl.py
"""Oracle DDL formatting mixin (CREATE TABLE, column defs, table constraints)."""

from typing import Any, List, Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError


def _as_sql_string_literal(text: str) -> str:
    """Double embedded single quotes in a value bound for a SQL string literal.

    The PL/SQL ``IF NOT EXISTS`` fallback embeds a declared DDL statement inside
    ``EXECUTE IMMEDIATE '...'``. Escaping happens here, at the point where a
    value becomes a string-literal atom, so the formatter only concatenates
    already-escaped fragments instead of rewriting finished SQL text.
    """
    return text.replace("'", "''")


if TYPE_CHECKING:
    from rhosocial.activerecord.backend.expression.statements import (
        CreateTableStatement,
        ColumnDefinition,
        TableConstraint,
    )


class OracleDDLMixin:
    """CREATE TABLE / column-def / table-constraint formatting for Oracle.

    Provides the ``format_create_table_statement`` entry point together
    with the private helpers ``format_column_definition`` and
    ``format_table_constraint`` that the dialect previously
    inlined in its monolithic file.
    """

    def supports_check_constraint(self) -> bool:
        """Whether CHECK constraints are supported *and enforced*. True.

        Measured on 21c XE 21.3.0.0.0 (18c and 23c agree): ``ALTER TABLE t ADD
        CONSTRAINT cc CHECK (v > 0)`` is accepted, ``user_constraints``
        records the ``C`` row as ``ENABLED``, and a violating INSERT is
        refused with ``ORA-02290: check constraint (...) violated``. So it is
        enforced, not merely accepted -- which is the distinction the probe
        asks about.

        The same measurement also settles the deferral question for CHECK:
        ``... CHECK (v > 0) DEFERRABLE INITIALLY DEFERRED`` is accepted, and
        the failure then moves to COMMIT as ``ORA-02091`` wrapping
        ``ORA-02290``. See ``OracleFeaturesMixin.supports_deferrable_constraint``
        and its per-kind siblings.
        """
        return True

    def format_create_table_statement(self, expr: "CreateTableStatement") -> Tuple[str, tuple]:
        """Format CREATE TABLE statement for Oracle.

        Oracle accepts the native ``IF NOT EXISTS`` clause from 19c Release
        Update 19.28 and in the 23ai base release, so on those servers the
        clause is rendered as written. Below that capability the request is
        still honoured through the documented fallback: an anonymous PL/SQL
        block that checks ``user_tables`` and only executes the DDL when the
        table does not exist. The fallback cannot wrap a global temporary
        table or a statement carrying bind parameters, and those combinations
        are refused by name rather than silently losing the flag.

        Raises:
            TypeError: ``expr.table`` is not a
                :class:`~rhosocial.activerecord.backend.expression.objects.Table`.
                Any other catalogue object carries its own ``format_method``, so
                it would render its own name here and the statement would
                silently create a table named after, say, an index.
            UnsupportedFeatureError: ``expr.if_not_exists`` was requested below
                the native capability in a shape the fallback cannot express.
        """
        from rhosocial.activerecord.backend.expression.objects import Table

        if not isinstance(expr.table, Table):
            raise TypeError(
                f"CreateTableStatement.table must be a Table, " f"got {type(expr.table).__name__}"
            )

        table_options = expr.table_options
        if getattr(table_options, "comment", None):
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
        # The table is a catalogue object on the expression, so it is rendered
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
            if to is not None:
                tablespace = getattr(to, "tablespace", None)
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

    # ----------------------------------------------------------------
    # Private helpers
    # ----------------------------------------------------------------
    def format_column_definition(
        self,
        expr: "ColumnDefinition",
    ) -> Tuple[str, tuple]:
        """Format a single column definition with Oracle-specific syntax.

        Accepts both the generic ``ColumnDefinition`` and the Oracle
        ``OracleColumnDefinition``; the latter's ``invisible`` attribute is
        rendered here.

        Each inline constraint is rendered by its own branch formatter, reached
        through :meth:`format_column_constraint`, so a kind Oracle spells
        differently (or refuses by name) is decided in one place rather than
        re-derived from a tag. The one Oracle-specific piece that stays here is
        the identity clause: ``PRIMARY KEY`` with ``is_auto_increment`` is
        Oracle's ``GENERATED BY DEFAULT AS IDENTITY``, and the grammar puts it
        in the attribute position, ahead of the inline constraints.
        """
        from rhosocial.activerecord.backend.impl.oracle.expression.column_types import (
            OracleColumnDefinition,
        )

        if expr.comment:
            # Oracle annotates column comments through the standalone
            # COMMENT ON COLUMN statement (no inline column clause); a
            # comment on a column definition is never silently dropped.
            from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError

            raise UnsupportedFeatureError(
                self.name,
                "COLUMN COMMENT",
                "Oracle has no inline column comment; use a standalone "
                "COMMENT ON COLUMN statement.",
            )
        type_sql, type_params = expr.data_type.to_sql()
        parts = [self.format_identifier(expr.name), type_sql]
        params: List[Any] = list(type_params)

        # Oracle's grammar is
        #   col type [VISIBLE|INVISIBLE]
        #            [GENERATED ... AS IDENTITY [(identity_options)]]
        #            [inline_constraint ...]
        # so INVISIBLE comes immediately after the type, the attribute channel
        # (identity, collation) before the inline constraints, and the
        # constraints last. This matches core's default attribute-first order;
        # the previous constraints-first order rendered ``PRIMARY KEY
        # GENERATED ...`` and ``... AS IDENTITY INVISIBLE``, both of which the
        # measured servers refuse.
        if isinstance(expr, OracleColumnDefinition) and expr.invisible:
            parts.append("INVISIBLE")

        attr_sql, attr_params = self.format_column_attributes(expr)
        if attr_sql:
            parts.append(attr_sql.strip())
        params.extend(attr_params)

        constraint_parts: List[str] = []

        for constraint in expr.constraints:
            constraint_sql, constraint_params = self.format_column_constraint(constraint)
            if constraint_sql.strip():
                constraint_parts.append(constraint_sql.strip())
                params.extend(constraint_params)

        if constraint_parts:
            parts.append(" ".join(constraint_parts))

        if expr.generated_expression is not None:
            gen_sql, gen_params = expr.generated_expression.to_sql()
            parts.append(gen_sql.lstrip())
            params.extend(gen_params)

        return " ".join(parts), tuple(params)

    def supports_foreign_key_on_delete(self) -> bool:
        """``ON DELETE`` is accepted, but only for CASCADE and SET NULL.

        Measured on 21c XE (18c and 23c agree): the inline
        ``col NUMBER REFERENCES r(id) ON DELETE CASCADE`` and
        ``... ON DELETE SET NULL`` are accepted and the dictionary records
        ``delete_rule = 'CASCADE'`` / ``'SET NULL'``; ``ON DELETE RESTRICT``
        and ``ON DELETE NO ACTION`` are refused with ``ORA-00905: missing
        keyword`` (23c: ``ORA-02000: missing CASCADE keyword``) and
        ``ON DELETE SET DEFAULT`` with ``ORA-03001: unimplemented feature``.
        Oracle's ``references_clause`` has exactly one action branch,
        ``[ ON DELETE { CASCADE | SET NULL } ]``.

        This probe answers the coarse question, so it stays ``True``; the
        per-action narrowing lives on the referential-action probes declared
        in ``features.py``, and the ``format_table_constraint`` path below
        still refuses any action the backend cannot spell.
        """
        return True

    def supports_foreign_key_on_update(self) -> bool:
        """Oracle does not support FOREIGN KEY ``ON UPDATE``.

        There is no ``ON UPDATE`` branch in ``references_clause`` at all.
        Measured on 18c / 21c XE / 23c: ``ON UPDATE CASCADE`` and
        ``ON UPDATE RESTRICT`` are refused at the ``UPDATE`` keyword with
        ``ORA-00905: missing keyword`` on 18c/21c and ``ORA-02000: missing
        DELETE keyword`` on 23c.
        """
        return False

    def supports_fk_match(self) -> bool:
        """Oracle does not support FOREIGN KEY ``MATCH``.

        Measured on 21c XE: inline ``MATCH FULL`` / ``MATCH SIMPLE`` /
        ``MATCH PARTIAL`` are each refused with ``ORA-00907: missing right
        parenthesis``, and the out-of-line form with ``ORA-01735: invalid
        ALTER TABLE option``.  Same on 18c and 23c.
        """
        return False

    def format_table_constraint(
        self,
        expr: "TableConstraint",
    ) -> Tuple[str, tuple]:
        """Format one out-of-line (table-level) constraint for Oracle.

        Oracle's out-of-line shape is ``CONSTRAINT name <kind> (cols)
        [constraint_state]``, where the state clauses are DEFERRABLE /
        INITIALLY, RELY, USING INDEX, ENABLE / DISABLE and VALIDATE /
        NOVALIDATE -- not ENFORCED (see the constraint probes on
        :class:`OracleFeaturesMixin`).

        The production-level rendering -- the ``CONSTRAINT <name>`` prefix,
        the branch's own body, the ``DEFERRABLE`` / ``INITIALLY`` trait and
        the referential actions -- is core's and is delegated to unchanged.
        The branch says which kind this is, so nothing here switches on a tag.
        What stays here is the part that is Oracle's rather than the
        production's: the deferral and enforcement traits are refused by name
        here, each spelling under its own name, because the pair is consumed
        one side at a time and core's combined message would not say which
        side was asked for. Refusing before the delegation is also the only
        way a refusal reaches the caller: core's
        ``DDLColumnMixin.format_table_constraint`` raises
        ``UnsupportedFeatureError`` in its deferral branch without importing
        the name first (a defect introduced by core's S3 commit
        ``8448dfb5``), so a delegated refusal raises ``UnboundLocalError``
        instead. A dialect whose probe answers ``True`` -- Oracle's does --
        is not refused here and reaches core's rendering.

        Keep the emitted clause sequence short.  Measured on 21c XE 21.3.0.0.0:
        a combination can be refused even when every clause in it is accepted
        alone.  On the ADD path::

            ALTER TABLE t ADD CONSTRAINT c CHECK (v > 1)
                NOVALIDATE RELY DEFERRABLE INITIALLY IMMEDIATE
            -> ORA-01735: invalid ALTER TABLE option     (fails at the RELY token)

        although each piece on its own is accepted -- ``NOVALIDATE`` alone,
        ``DEFERRABLE INITIALLY IMMEDIATE`` alone, and ``ALTER TABLE t MODIFY
        CONSTRAINT c RELY`` all succeed.  A pre-fix pass saw the same trap
        phrased as ``ORA-00905: missing keyword`` at ``RELY`` when the clauses
        were issued after ``ENABLE``; either way the failure lands at ``RELY``,
        and the rule is the same.  **Do not concatenate state clauses here.**
        Render the deferral and the validation state, then let the caller
        issue any further state change as its own ``ALTER TABLE``.  This is
        the one trap that belongs in a code comment rather than a docstring:
        nothing about the individual clauses hints at it, so a future edit
        that "helpfully" renders every requested state together would pass
        review and fail only against a live server.  Delegating the rendering
        keeps that promise: core emits the deferral trait and the enforcement
        trait only.
        """

        wants_deferral = (
            expr.deferrable
            or expr.not_deferrable
            or expr.initially_deferred
            or expr.initially_immediate
        )
        if wants_deferral and not self.supports_deferrable_constraint():
            if expr.deferrable or expr.not_deferrable:
                feature = (
                    "constraint DEFERRABLE" if expr.deferrable else "constraint NOT DEFERRABLE"
                )
            else:
                feature = (
                    "constraint INITIALLY DEFERRED"
                    if expr.initially_deferred
                    else "constraint INITIALLY IMMEDIATE"
                )
            raise UnsupportedFeatureError(
                self.name,
                feature,
                f"{self.name} does not support {feature}.",
            )

        if (expr.enforced or expr.not_enforced) and not self.supports_constraint_enforced():
            feature = "constraint ENFORCED" if expr.enforced else "constraint NOT ENFORCED"
            raise UnsupportedFeatureError(
                self.name,
                feature,
                f"{self.name} does not support {feature}; measured on 18c/21c/23c.",
            )
        return super().format_table_constraint(expr)
