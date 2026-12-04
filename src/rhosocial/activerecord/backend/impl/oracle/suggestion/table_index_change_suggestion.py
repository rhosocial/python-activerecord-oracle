# src/rhosocial/activerecord/backend/impl/oracle/suggestion/table_index_change_suggestion.py
"""Oracle's table-index-change suggestion.

Oracle changes indexes with standalone ``CREATE INDEX`` / ``DROP INDEX``
statements (Oracle Database 19c/23ai SQL Language Reference, ``CREATE INDEX``
and ``DROP INDEX``), not with ``ALTER TABLE`` index actions; the core exposes
both statement nodes. The frozen index projection carries the name, columns
and statement options, so a plain create/drop is answered with a real chain.
Options Oracle's grammar cannot spell here -- ``USING <type>``, ``INCLUDE``, a
partial ``WHERE``, ``TABLESPACE`` or ``CONCURRENTLY`` -- and statement-level
``IF [NOT] EXISTS`` below 19c RU 28 / 23ai are declined explicitly rather than
emitted as SQL the server rejects.
"""

from __future__ import annotations

from rhosocial.activerecord.backend.expression.objects import Index, Table
from rhosocial.activerecord.backend.expression.statements import (
    CreateIndexStatement,
    DropIndexStatement,
)
from rhosocial.activerecord.backend.suggestion.definitions.change_plan import (
    TableIndexChangeSuggestion,
)

from ._change_common import answer, projection_name, projection_params, refuse

__all__ = ["OracleTableIndexChangeSuggestionMixin"]

# The point fields this answer reads: the table and the live declarations on
# both sides. Index answers still decode the frozen projections, so a live
# declaration that cannot be decoded is reported instead of guessed.
_REQUESTED = ("table_name", "old_index_declarations", "new_index_declarations")
_ALTERNATIVES = ("manual index DDL",)
_REASON_NO_TABLE = "an index change requires a target table"
_REASON_NO_STATEMENTS = "this Oracle version does not support CREATE INDEX and DROP INDEX"
_REASON_NO_NAME = "an index must be named to be created or dropped"
_REASON_IF_EXISTS = "DROP INDEX IF EXISTS needs 19c RU 28 or 23ai on this server"
_REASON_IF_NOT_EXISTS = "CREATE INDEX IF NOT EXISTS needs 19c RU 28 or 23ai on this server"
_REASON_CONCURRENT = "Oracle has no CONCURRENT option in this CREATE/DROP INDEX node set"
_REASON_COLUMNS = (
    "an index on a functional or expression column cannot be rebuilt from the " "frozen projection"
)
_REASON_OPTIONS = (
    "Oracle's CREATE INDEX grammar here has no USING <type>, INCLUDE, partial "
    "WHERE or TABLESPACE clause"
)


class OracleTableIndexChangeSuggestionMixin:
    """Suggest standalone CREATE/DROP INDEX chains where Oracle can spell them."""

    def suggest_table_index_change(
        self, point: TableIndexChangeSuggestion
    ) -> TableIndexChangeSuggestion:
        """Answer with CREATE/DROP INDEX statements, or ``False`` when dishonest.

        Drops precede creates so a same-name redefine becomes a drop followed
        by a create, one statement per action. A projection whose options the
        Oracle grammar or version gate cannot express is declined rather than
        handed to a formatter that would raise ``UnsupportedFeatureError``.
        """
        old = tuple(point.old_indexes)
        new = tuple(point.new_indexes)
        added = [item for item in new if item not in old]
        removed = [item for item in old if item not in new]
        if not added and not removed:
            return answer(point, None, requested=_REQUESTED)
        table_name = point.table_name
        if not isinstance(table_name, str) or not table_name.strip():
            return refuse(
                point,
                _REASON_NO_TABLE,
                alternatives=_ALTERNATIVES,
                requested=_REQUESTED,
                honoured=("old_index_declarations", "new_index_declarations"),
                reasons={"table_name": _REASON_NO_TABLE},
            )
        if not self.supports_create_index() or not self.supports_drop_index():
            return refuse(
                point,
                _REASON_NO_STATEMENTS,
                alternatives=_ALTERNATIVES,
                requested=_REQUESTED,
            )
        table = Table(self, table_name)
        operations = []
        for item in removed:
            params = projection_params(item)
            name = projection_name(params)
            if name is None:
                return refuse(
                    point,
                    _REASON_NO_NAME,
                    alternatives=_ALTERNATIVES,
                    requested=_REQUESTED,
                    honoured=("table_name", "new_index_declarations"),
                    reasons={"old_index_declarations": _REASON_NO_NAME},
                )
            if_exists = bool(params.get("if_exists"))
            if if_exists and not self.supports_index_if_exists():
                # Statement-level IF EXISTS is a 19c RU 28 / 23ai two-anchor
                # gate (see mixins/if_exists.py); below it the clause is
                # ORA-00922, so decline rather than emit it.
                return refuse(
                    point,
                    _REASON_IF_EXISTS,
                    alternatives=_ALTERNATIVES,
                    requested=_REQUESTED,
                    honoured=("table_name", "new_index_declarations"),
                    reasons={"old_index_declarations": _REASON_IF_EXISTS},
                )
            if params.get("concurrent") and not self.supports_concurrent_index():
                return refuse(
                    point,
                    _REASON_CONCURRENT,
                    alternatives=_ALTERNATIVES,
                    requested=_REQUESTED,
                    honoured=("table_name", "new_index_declarations"),
                    reasons={"old_index_declarations": _REASON_CONCURRENT},
                )
            operations.append(
                DropIndexStatement(self, Index(self, name), table=table, if_exists=if_exists)
            )
        for item in added:
            params = projection_params(item)
            name = projection_name(params)
            if name is None:
                return refuse(
                    point,
                    _REASON_NO_NAME,
                    alternatives=_ALTERNATIVES,
                    requested=_REQUESTED,
                    honoured=("table_name", "old_index_declarations"),
                    reasons={"new_index_declarations": _REASON_NO_NAME},
                )
            columns = params.get("columns")
            if (
                not isinstance(columns, (list, tuple))
                or not columns
                or not all(isinstance(column, str) and column.strip() for column in columns)
            ):
                # Functional/expression columns freeze to param/repr tuples and
                # cannot be reconstructed from the point.
                return refuse(
                    point,
                    _REASON_COLUMNS,
                    alternatives=_ALTERNATIVES,
                    requested=_REQUESTED,
                    honoured=("table_name", "old_index_declarations"),
                    reasons={"new_index_declarations": _REASON_COLUMNS},
                )
            # Oracle's CREATE INDEX grammar has no ``USING <type>``, ``INCLUDE``,
            # partial ``WHERE`` or ``TABLESPACE``-per-index clause in this node
            # set; the generic formatter refuses each through its probe.
            if params.get("type") and not self.supports_index_type():
                return refuse(
                    point,
                    _REASON_OPTIONS,
                    alternatives=_ALTERNATIVES,
                    requested=_REQUESTED,
                    honoured=("table_name", "old_index_declarations"),
                    reasons={"new_index_declarations": _REASON_OPTIONS},
                )
            if params.get("include_columns") and not self.supports_index_include():
                return refuse(
                    point,
                    _REASON_OPTIONS,
                    alternatives=_ALTERNATIVES,
                    requested=_REQUESTED,
                    honoured=("table_name", "old_index_declarations"),
                    reasons={"new_index_declarations": _REASON_OPTIONS},
                )
            if params.get("partial_condition") and not self.supports_partial_index():
                return refuse(
                    point,
                    _REASON_OPTIONS,
                    alternatives=_ALTERNATIVES,
                    requested=_REQUESTED,
                    honoured=("table_name", "old_index_declarations"),
                    reasons={"new_index_declarations": _REASON_OPTIONS},
                )
            if params.get("tablespace") and not self.supports_index_tablespace():
                return refuse(
                    point,
                    _REASON_OPTIONS,
                    alternatives=_ALTERNATIVES,
                    requested=_REQUESTED,
                    honoured=("table_name", "old_index_declarations"),
                    reasons={"new_index_declarations": _REASON_OPTIONS},
                )
            if params.get("concurrent") and not self.supports_concurrent_index():
                return refuse(
                    point,
                    _REASON_CONCURRENT,
                    alternatives=_ALTERNATIVES,
                    requested=_REQUESTED,
                    honoured=("table_name", "old_index_declarations"),
                    reasons={"new_index_declarations": _REASON_CONCURRENT},
                )
            unique = bool(params.get("unique"))
            if unique and not self.supports_unique_index():
                return refuse(
                    point,
                    "this Oracle version does not support unique indexes",
                    alternatives=_ALTERNATIVES,
                    requested=_REQUESTED,
                    honoured=("table_name", "old_index_declarations"),
                    reasons={
                        "new_index_declarations": (
                            "this Oracle version does not support unique indexes"
                        )
                    },
                )
            if_not_exists = bool(params.get("if_not_exists"))
            if if_not_exists and not self.supports_index_if_not_exists():
                return refuse(
                    point,
                    _REASON_IF_NOT_EXISTS,
                    alternatives=_ALTERNATIVES,
                    requested=_REQUESTED,
                    honoured=("table_name", "old_index_declarations"),
                    reasons={"new_index_declarations": _REASON_IF_NOT_EXISTS},
                )
            operations.append(
                CreateIndexStatement(
                    self,
                    Index(self, name),
                    table,
                    list(columns),
                    unique=unique,
                    if_not_exists=if_not_exists,
                )
            )
        return answer(point, tuple(operations), requested=_REQUESTED)
