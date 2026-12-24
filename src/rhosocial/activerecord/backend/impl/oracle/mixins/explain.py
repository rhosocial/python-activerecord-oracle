# src/rhosocial/activerecord/backend/impl/oracle/mixins/explain.py
"""Oracle EXPLAIN PLAN mixin."""
from typing import Tuple, TYPE_CHECKING
import uuid

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression.statements import (
    ExplainFormat,
    ExplainType,
)

if TYPE_CHECKING:  # pragma: no cover
    from rhosocial.activerecord.backend.expression.statements import ExplainStatement

_EXPLAIN_PLAN_FOR = "EXPLAIN PLAN FOR "

#: Columns every supported Oracle release puts in PLAN_TABLE.
#:
#: ``POSITION`` is the row's position among its parent's children (sibling
#: order, which ``ID`` only approximates), and ``PROJECTION`` is the set of
#: columns the step needed -- the fact a covering-index question is actually
#: asked about.  ``OTHER_XML`` is deliberately absent: it is a large opaque
#: CLOB/XML payload (outline data, SQL ids, partition info) that no typed
#: field in the row model reads, and projecting it would make every EXPLAIN
#: cost a CLOB transfer for a value the result only carries unexamined.  A
#: caller that wants it can project it from ``PLAN_TABLE`` itself; the raw
#: dictionary cells of every row stay on ``OracleExplainResult.raw_rows``.
PLAN_TABLE_QUERY = (
    "SELECT ID, PARENT_ID, DEPTH, POSITION, OPERATION, OPTIONS, OBJECT_NAME, "
    "OBJECT_TYPE, COST, CARDINALITY, BYTES, ACCESS_PREDICATES, "
    "FILTER_PREDICATES, PROJECTION FROM PLAN_TABLE "
    "WHERE STATEMENT_ID = ? ORDER BY ID"
)


def explain_plan_parts(sql: str):
    """Turn ``EXPLAIN PLAN FOR ...`` into a tagged statement, or return None.

    Oracle writes the plan to PLAN_TABLE and returns no client rows. The
    backend tags the plan with a fresh STATEMENT_ID so it can read exactly
    those rows back. SQL that already names a STATEMENT_ID is left alone:
    the caller owns that id and its rows.
    """
    stripped = sql.lstrip()
    if not stripped[: len(_EXPLAIN_PLAN_FOR)].upper() == _EXPLAIN_PLAN_FOR:
        return None
    statement_id = "explain_" + uuid.uuid4().hex[:20]
    body = stripped[len(_EXPLAIN_PLAN_FOR):]
    return (
        f"EXPLAIN PLAN SET STATEMENT_ID = '{statement_id}' FOR {body}",
        statement_id,
    )


class OracleExplainMixin:
    """Oracle EXPLAIN PLAN support.

    Oracle's ``EXPLAIN PLAN FOR <statement>`` writes plan rows to
    ``PLAN_TABLE`` and returns no client result set. The dialect therefore
    renders the real statement; a backend or CLI that wants rows reads them
    from ``PLAN_TABLE`` afterwards.

    ``EXPLAIN`` requests that name an option clause Oracle's grammar does not
    have are refused by name: dropping the option would answer a question the
    caller did not ask.
    """

    __capability_kind__ = "container"

    def format_explain_statement(self, expr: "ExplainStatement") -> Tuple[str, tuple]:
        """Format ``EXPLAIN PLAN FOR <statement>`` for Oracle.

        Raises:
            UnsupportedFeatureError: if the statement asks for ANALYZE, a
                FORMAT clause, COSTS OFF, VERBOSE, BUFFERS, TIMING, SETTINGS
                or WAL.
        """
        options = expr.options
        if options is not None:
            if options.type == ExplainType.ANALYZE or options.analyze:
                raise UnsupportedFeatureError(self.name, "EXPLAIN ANALYZE")
            if options.format is not None and options.format is not ExplainFormat.TEXT:
                raise UnsupportedFeatureError(
                    self.name, f"EXPLAIN FORMAT {options.format.value}"
                )
            if not options.costs:
                raise UnsupportedFeatureError(self.name, "EXPLAIN COSTS")
            if options.buffers:
                raise UnsupportedFeatureError(self.name, "EXPLAIN BUFFERS")
            if options.verbose:
                raise UnsupportedFeatureError(self.name, "EXPLAIN VERBOSE")
            if options.timing:
                raise UnsupportedFeatureError(self.name, "EXPLAIN TIMING")
            if options.settings:
                raise UnsupportedFeatureError(self.name, "EXPLAIN SETTINGS")
            if options.wal:
                raise UnsupportedFeatureError(self.name, "EXPLAIN WAL")
        statement_sql, statement_params = expr.statement.to_sql()
        return f"EXPLAIN PLAN FOR {statement_sql}", statement_params


__all__ = [
    'OracleExplainMixin',
    'PLAN_TABLE_QUERY',
    'explain_plan_parts',
]
