# src/rhosocial/activerecord/backend/impl/oracle/mixins/pagination.py
"""Oracle pagination (LIMIT/OFFSET) formatting mixin."""

from typing import Any, List, Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression.bases import ToSQLProtocol

if TYPE_CHECKING:  # pragma: no cover
    from rhosocial.activerecord.backend.expression.query_parts import LimitOffsetClause


class OraclePaginationMixin:
    """Oracle-specific LIMIT / OFFSET clause formatting.

    Oracle 12c+ uses FETCH FIRST / OFFSET syntax;
    pre-12c uses ROWNUM-based pagination.
    """

    __capability_kind__ = "container"

    def format_limit_offset_clause(self, expr: "LimitOffsetClause") -> Tuple[str, tuple]:
        """Format LIMIT and OFFSET clause for Oracle."""
        all_params: List[Any] = []
        sql_parts: List[str] = []

        if self.version >= (12, 0, 0):
            if expr.offset is not None:
                if isinstance(expr.offset, ToSQLProtocol):
                    offset_sql, offset_params = expr.offset.to_sql()
                    sql_parts.append(f"OFFSET {offset_sql} ROWS")
                    all_params.extend(offset_params)
                else:
                    sql_parts.append(f"OFFSET {self.get_parameter_placeholder()} ROWS")
                    all_params.append(expr.offset)

            if expr.limit is not None:
                # ``with_ties`` is a declared field of the core
                # LimitOffsetClause, read directly rather than probed.
                suffix = "WITH TIES" if expr.with_ties else "ONLY"
                if suffix == "WITH TIES" and not self.supports_fetch_with_ties():
                    raise UnsupportedFeatureError(
                        self.name,
                        "FETCH FIRST ... ROWS WITH TIES",
                        "Oracle supports FETCH FIRST ... WITH TIES since 12c.",
                    )
                if isinstance(expr.limit, ToSQLProtocol):
                    limit_sql, limit_params = expr.limit.to_sql()
                    sql_parts.append(f"FETCH FIRST {limit_sql} ROWS {suffix}")
                    all_params.extend(limit_params)
                else:
                    sql_parts.append(
                        f"FETCH FIRST {self.get_parameter_placeholder()} ROWS {suffix}"
                    )
                    all_params.append(expr.limit)
        else:
            if expr.with_ties:
                raise UnsupportedFeatureError(
                    self.name,
                    "FETCH FIRST ... ROWS WITH TIES",
                    "Oracle supports FETCH FIRST ... WITH TIES since 12c.",
                )
            if expr.limit is not None:
                if isinstance(expr.limit, ToSQLProtocol):
                    limit_sql, limit_params = expr.limit.to_sql()
                    sql_parts.append(f"ROWNUM <= {limit_sql}")
                    all_params.extend(limit_params)
                else:
                    sql_parts.append(f"ROWNUM <= {self.get_parameter_placeholder()}")
                    all_params.append(expr.limit)

        return " ".join(sql_parts), tuple(all_params)