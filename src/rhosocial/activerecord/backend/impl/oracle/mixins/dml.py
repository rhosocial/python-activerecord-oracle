# src/rhosocial/activerecord/backend/impl/oracle/mixins/dml.py
from typing import Any, List, Optional, Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression import bases

if TYPE_CHECKING:  # pragma: no cover
    from rhosocial.activerecord.backend.expression.statements import (
        MergeStatement,
        OnConflictClause,
    )


class OracleDMLOperationMixin(object):
    """Oracle DML operations mixin."""

    __capability_kind__ = "container"

    def supports_insert_ignore(self) -> bool:
        return False

    def supports_replace_into(self) -> bool:
        return False

    def supports_load_data(self) -> bool:
        return True

    def supports_merge_statement(self) -> bool:
        return True

    def supports_merge_do_nothing(self) -> bool:
        """False: Oracle's MERGE has no DO NOTHING; every branch acts."""
        return False

    def supports_merge_when_not_matched_by_source(self) -> bool:
        """False: Oracle's MERGE has no WHEN NOT MATCHED BY SOURCE branch."""
        return False

    def supports_insert_all(self) -> bool:
        return True

    def supports_returning_into(self) -> bool:
        return True

    def supports_multi_table_insert(self) -> bool:
        return True

    def supports_hint_in_insert(self) -> bool:
        return True

    def format_on_conflict_clause(self, expr: "OnConflictClause") -> Tuple[str, tuple]:
        """Refuse an INSERT conflict clause: Oracle expresses upsert via MERGE.

        The previous implementation returned an empty fragment for DO NOTHING,
        which made the clause silently disappear from the statement. A part the
        dialect cannot express is now refused, never dropped.
        """
        raise UnsupportedFeatureError(
            self.name,
            "ON CONFLICT clause in INSERT",
            "Oracle has no ON CONFLICT clause; upsert is expressed via the MERGE "
            "statement (see MergeStatement).",
        )

    def format_merge_statement(self, expr: "MergeStatement") -> Tuple[str, tuple]:
        """Format MERGE using Oracle's grammar.

        Oracle differs from the SQL:2008 shape the core formatter spells:

        * a branch's condition is a trailing ``WHERE`` (after ``UPDATE SET``,
          ``DELETE`` or the INSERT's ``VALUES``), not ``AND`` in the WHEN line;
        * ``WHEN MATCHED`` takes UPDATE and DELETE (both may appear once);
        * ``WHEN NOT MATCHED`` takes INSERT only;
        * there is no ``WHEN NOT MATCHED BY SOURCE`` branch and no
          ``DO NOTHING`` action.

        Raises:
            TypeError: ``expr.target_table`` is not a Table.
            UnsupportedFeatureError: MERGE is unavailable, a BY SOURCE branch
                was asked for, or an action is illegal in its branch.
        """
        from rhosocial.activerecord.backend.expression.objects import Table
        from rhosocial.activerecord.backend.expression.statements import MergeActionType

        if not isinstance(expr.target_table, Table):
            raise TypeError(
                f"MergeStatement.target_table must be a Table, "
                f"got {type(expr.target_table).__name__}"
            )
        self.validate_merge_statement_gate(expr)
        if expr.when_not_matched_by_source:
            self.validate_merge_when_not_matched_by_source(expr)
        if not expr.when_matched and not expr.when_not_matched:
            raise ValueError(
                "Oracle MERGE requires at least one WHEN MATCHED or "
                "WHEN NOT MATCHED clause."
            )
        from rhosocial.activerecord.backend.expression.sources.query_sources import (
            ValuesExpression,
        )

        if isinstance(expr.source, ValuesExpression):
            raise UnsupportedFeatureError(
                self.name,
                "MERGE ... USING (VALUES ...)",
                "Oracle's USING accepts a table, view or (subquery) with an "
                "alias, not a VALUES row constructor. Wrap the rows in a SELECT.",
            )

        all_params: list = []
        target_sql, target_params = expr.target_table.to_sql()
        all_params.extend(target_params)
        source_sql, source_params = expr.source.to_sql()
        all_params.extend(source_params)
        on_sql, on_params = expr.on_condition.to_sql()
        all_params.extend(on_params)

        parts = [f"MERGE INTO {target_sql}", f"USING {source_sql}", f"ON ({on_sql})"]

        matched_updates = []
        matched_deletes = []
        for action in expr.when_matched:
            self.validate_merge_action_branch(action)
            self.validate_merge_action_assignments(action)
            if action.action_type is MergeActionType.DO_NOTHING:
                self.validate_merge_do_nothing(action)
            if action.action_type is MergeActionType.DELETE:
                matched_deletes.append(action)
            else:
                matched_updates.append(action)

        update_branches = []
        for action in matched_updates:
            assignments = []
            for col, value_expr in action.assignments.items():
                value_sql, value_params = value_expr.to_sql()
                assignments.append(f"{self.format_identifier(col)} = {value_sql}")
                all_params.extend(value_params)
            branch = f"WHEN MATCHED THEN UPDATE SET {', '.join(assignments)}"
            if action.condition is not None:
                cond_sql, cond_params = action.condition.to_sql()
                branch += f" WHERE {cond_sql}"
                all_params.extend(cond_params)
            update_branches.append(branch)

        if len(matched_deletes) > 1:
            raise UnsupportedFeatureError(
                self.name,
                "MERGE ... multiple matched DELETE actions",
                "Oracle attaches at most one DELETE WHERE tail to a matched "
                "UPDATE clause; express the alternatives as separate MERGE "
                "statements.",
            )
        if matched_deletes:
            delete_action = matched_deletes[0]
            if delete_action.condition is None:
                raise UnsupportedFeatureError(
                    self.name,
                    "MERGE ... DELETE without WHERE",
                    "Oracle's matched DELETE is spelled DELETE WHERE <condition>; "
                    "pass a condition (1 = 1 to delete every matched row).",
                )
            if len(update_branches) != 1:
                raise UnsupportedFeatureError(
                    self.name,
                    "MERGE ... DELETE WHERE without one UPDATE clause",
                    "Oracle spells a matched DELETE as a DELETE WHERE tail on "
                    "the UPDATE clause; supply exactly one UPDATE action beside it.",
                )
            cond_sql, cond_params = delete_action.condition.to_sql()
            update_branches[0] += f" DELETE WHERE {cond_sql}"
            all_params.extend(cond_params)
        parts.extend(update_branches)

        for action in expr.when_not_matched:
            self.validate_merge_action_branch(action)
            self.validate_merge_action_assignments(action)
            if action.action_type is MergeActionType.DO_NOTHING:
                self.validate_merge_do_nothing(action)
            insert_cols, insert_vals = [], []
            for col, value_expr in action.assignments.items():
                insert_cols.append(self.format_identifier(col))
                value_sql, value_params = value_expr.to_sql()
                insert_vals.append(value_sql)
                all_params.extend(value_params)
            if not insert_cols:
                raise UnsupportedFeatureError(
                    self.name,
                    "MERGE ... WHEN NOT MATCHED THEN INSERT DEFAULT VALUES",
                    "Oracle requires an explicit INSERT column list in the "
                    "WHEN NOT MATCHED branch.",
                )
            branch = (
                f"WHEN NOT MATCHED THEN INSERT ({', '.join(insert_cols)}) "
                f"VALUES ({', '.join(insert_vals)})"
            )
            if action.condition is not None:
                cond_sql, cond_params = action.condition.to_sql()
                branch += f" WHERE {cond_sql}"
                all_params.extend(cond_params)
            parts.append(branch)

        from rhosocial.activerecord.backend.impl.oracle.expression.statements.merge import (
            OracleMergeStatement,
        )
        from rhosocial.activerecord.backend.expression.objects import Table

        error_log_into = None
        reject_limit = None
        if isinstance(expr, OracleMergeStatement):
            error_log_into = expr.error_log_into
            reject_limit = expr.reject_limit
        if error_log_into is not None:
            if not isinstance(error_log_into, Table):
                raise TypeError(
                    "OracleMergeStatement.error_log_into must be a Table, "
                    f"got {type(error_log_into).__name__}"
                )
            if self.version < (10, 0, 0):
                raise UnsupportedFeatureError(
                    self.name,
                    "MERGE ... LOG ERRORS INTO",
                    suggestion=(
                        f"Oracle {self.version} does not support DML error "
                        "logging; it requires Oracle 10g or later."
                    ),
                )
            error_sql, error_params = error_log_into.to_sql()
            all_params.extend(error_params)
            tail = f"LOG ERRORS INTO {error_sql}"
            if reject_limit == OracleMergeStatement.UNLIMITED:
                tail += " REJECT LIMIT UNLIMITED"
            elif reject_limit is not None:
                tail += f" REJECT LIMIT {int(reject_limit)}"
            parts.append(tail)

        return " ".join(parts), tuple(all_params)

    def supports_insert_first(self) -> bool:
        return True

    def format_insert_all_statement(
        self,
        into_clauses: List[dict],
        select_query: Optional[str] = None,
        *,
        when_clauses: Optional[List[dict]] = None,
        else_clause: Optional[dict] = None,
    ) -> Tuple[str, tuple]:
        """Format an Oracle ``INSERT ALL`` multi-table insert statement.

        Unconditional ``INTO t (cols) VALUES (...)`` clauses are given as a
        list of dicts with keys ``table`` / ``columns`` / ``values``;
        conditional branches are supplied through ``when_clauses`` (each a
        dict with an extra ``condition`` key) and an optional ``else_clause``.
        A trailing ``SELECT ... FROM src`` is appended when ``select_query``
        is provided.

        Values may be plain SQL fragment strings or ``BaseExpression``
        objects (formatted with parameter binding).
        """
        if self.version < (9, 0, 0):
            raise UnsupportedFeatureError(
                self.name,
                "INSERT ALL",
                suggestion=(
                    f"Oracle {self.version} does not support multi-table "
                    "insert; it requires Oracle 9i or later."
                ),
            )
        params: List[Any] = []
        parts = ["INSERT ALL"]
        for spec in into_clauses:
            table = spec["table"]
            columns = spec.get("columns") or ""
            values = spec.get("values") or ""
            if isinstance(columns, (list, tuple)):
                columns_sql = ", ".join(self.format_identifier(c) for c in columns)
            elif columns:
                columns_sql = self.format_identifier(columns)
            else:
                columns_sql = ""
            cols_part = f"({columns_sql})" if columns_sql else ""
            if isinstance(values, str):
                values_sql = values
            elif isinstance(values, bases.BaseExpression):
                values_sql, value_params = values.to_sql()
                params.extend(value_params)
            else:
                values_sql = str(values)
            parts.append(
                f"INTO {self.format_identifier(table)} {cols_part} "
                f"VALUES ({values_sql})".strip()
            )
        for spec in when_clauses or []:
            condition = spec.get("condition")
            if isinstance(condition, str):
                cond_sql = condition
            elif isinstance(condition, bases.BaseExpression):
                cond_sql, condition_params = condition.to_sql()
                params.extend(condition_params)
            else:
                cond_sql = str(condition)
            table = spec["table"]
            columns = spec.get("columns") or ""
            values = spec.get("values") or ""
            if isinstance(columns, (list, tuple)):
                columns_sql = ", ".join(self.format_identifier(c) for c in columns)
            elif columns:
                columns_sql = self.format_identifier(columns)
            else:
                columns_sql = ""
            cols_part = f"({columns_sql})" if columns_sql else ""
            if isinstance(values, str):
                values_sql = values
            elif isinstance(values, bases.BaseExpression):
                values_sql, value_params = values.to_sql()
                params.extend(value_params)
            else:
                values_sql = str(values)
            into_sql = (
                f"INTO {self.format_identifier(table)} {cols_part} "
                f"VALUES ({values_sql})".strip()
            )
            parts.append(f"WHEN {cond_sql} THEN {into_sql}")
        if else_clause:
            table = else_clause["table"]
            columns = else_clause.get("columns") or ""
            values = else_clause.get("values") or ""
            if isinstance(columns, (list, tuple)):
                columns_sql = ", ".join(self.format_identifier(c) for c in columns)
            elif columns:
                columns_sql = self.format_identifier(columns)
            else:
                columns_sql = ""
            cols_part = f"({columns_sql})" if columns_sql else ""
            if isinstance(values, str):
                values_sql = values
            elif isinstance(values, bases.BaseExpression):
                values_sql, value_params = values.to_sql()
                params.extend(value_params)
            else:
                values_sql = str(values)
            into_sql = (
                f"INTO {self.format_identifier(table)} {cols_part} "
                f"VALUES ({values_sql})".strip()
            )
            parts.append(f"ELSE {into_sql}")
        if select_query:
            parts.append(select_query)
        return " ".join(parts), tuple(params)

    def format_insert_first_statement(
        self,
        into_clauses: List[dict],
        select_query: Optional[str] = None,
        *,
        when_clauses: Optional[List[dict]] = None,
        else_clause: Optional[dict] = None,
    ) -> Tuple[str, tuple]:
        """Format an Oracle ``INSERT FIRST`` multi-table insert statement.

        Identical to :meth:`format_insert_all_statement` but emits the
        ``FIRST`` keyword: only the first matching ``WHEN`` branch is
        evaluated per source row.
        """
        if self.version < (9, 0, 0):
            raise UnsupportedFeatureError(
                self.name,
                "INSERT FIRST",
                suggestion=(
                    f"Oracle {self.version} does not support multi-table "
                    "insert; it requires Oracle 9i or later."
                ),
            )
        params: List[Any] = []
        parts = ["INSERT FIRST"]
        for spec in into_clauses:
            table = spec["table"]
            columns = spec.get("columns") or ""
            values = spec.get("values") or ""
            if isinstance(columns, (list, tuple)):
                columns_sql = ", ".join(self.format_identifier(c) for c in columns)
            elif columns:
                columns_sql = self.format_identifier(columns)
            else:
                columns_sql = ""
            cols_part = f"({columns_sql})" if columns_sql else ""
            if isinstance(values, str):
                values_sql = values
            elif isinstance(values, bases.BaseExpression):
                values_sql, value_params = values.to_sql()
                params.extend(value_params)
            else:
                values_sql = str(values)
            parts.append(
                f"INTO {self.format_identifier(table)} {cols_part} "
                f"VALUES ({values_sql})".strip()
            )
        for spec in when_clauses or []:
            condition = spec.get("condition")
            if isinstance(condition, str):
                cond_sql = condition
            elif isinstance(condition, bases.BaseExpression):
                cond_sql, condition_params = condition.to_sql()
                params.extend(condition_params)
            else:
                cond_sql = str(condition)
            table = spec["table"]
            columns = spec.get("columns") or ""
            values = spec.get("values") or ""
            if isinstance(columns, (list, tuple)):
                columns_sql = ", ".join(self.format_identifier(c) for c in columns)
            elif columns:
                columns_sql = self.format_identifier(columns)
            else:
                columns_sql = ""
            cols_part = f"({columns_sql})" if columns_sql else ""
            if isinstance(values, str):
                values_sql = values
            elif isinstance(values, bases.BaseExpression):
                values_sql, value_params = values.to_sql()
                params.extend(value_params)
            else:
                values_sql = str(values)
            into_sql = (
                f"INTO {self.format_identifier(table)} {cols_part} "
                f"VALUES ({values_sql})".strip()
            )
            parts.append(f"WHEN {cond_sql} THEN {into_sql}")
        if else_clause:
            table = else_clause["table"]
            columns = else_clause.get("columns") or ""
            values = else_clause.get("values") or ""
            if isinstance(columns, (list, tuple)):
                columns_sql = ", ".join(self.format_identifier(c) for c in columns)
            elif columns:
                columns_sql = self.format_identifier(columns)
            else:
                columns_sql = ""
            cols_part = f"({columns_sql})" if columns_sql else ""
            if isinstance(values, str):
                values_sql = values
            elif isinstance(values, bases.BaseExpression):
                values_sql, value_params = values.to_sql()
                params.extend(value_params)
            else:
                values_sql = str(values)
            into_sql = (
                f"INTO {self.format_identifier(table)} {cols_part} "
                f"VALUES ({values_sql})".strip()
            )
            parts.append(f"ELSE {into_sql}")
        if select_query:
            parts.append(select_query)
        return " ".join(parts), tuple(params)
