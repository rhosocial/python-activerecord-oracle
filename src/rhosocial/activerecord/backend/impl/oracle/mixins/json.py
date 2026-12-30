# src/rhosocial/activerecord/backend/impl/oracle/mixins/json.py
from typing import Tuple


class OracleJSONFunctionMixin(object):
    """Oracle JSON function implementation."""

    #: No group-level master gate: each member probe answers its own question.
    __capability_gate__ = False

    def supports_json_type(self) -> bool:
        """Native JSON type is supported since Oracle 21c."""
        return self.version_at_least((21, 0, 0))

    def supports_json_merge_patch(self) -> bool:
        """JSON_MERGE_PATCH is supported since Oracle 12.2."""
        return self.version_at_least((12, 0, 0))

    def supports_json_table(self) -> bool:
        """Oracle supports JSON_TABLE function since 12c."""
        return self.version_at_least((12, 0, 0))

    def supports_json_duality_view(self) -> bool:
        """JSON Relational Duality is supported since Oracle 23ai."""
        return self.version_at_least((23, 0, 0))

    def supports_json_path(self) -> bool:
        """Whether a JSON path can be read on this server.

        Same gate as the formatter below, which uses JSON_QUERY for a document
        and JSON_VALUE for a scalar. Both exist in the versions this claims and
        not in the ones it does not.
        """
        return self.supports_json_type()

    def format_json_function_expression(self, expr) -> Tuple[str, tuple]:
        """Render a JSON path with JSON_QUERY / JSON_VALUE.

        The core default emits JSON_EXTRACT wrapped in JSON_UNQUOTE, and Oracle
        has no JSON_UNQUOTE — so `->>` produced SQL the server rejects. Oracle's
        pair is JSON_QUERY for a document and JSON_VALUE for a scalar, which is
        what the two operators mean.

        Declared here because this mixin sits earlier in the MRO than the core
        JSONMixin; a formatter anywhere later would be dead code.
        """
        from ....expression import bases

        if isinstance(expr.column, bases.BaseExpression):
            col_sql, col_params = expr.column.to_sql()
        else:
            col_sql, col_params = self.format_identifier(str(expr.column)), ()

        path = _jsonpath_body(expr.path)
        if expr.operation == "->>":
            sql = f"JSON_VALUE({col_sql}, '$.{path}')"
        else:
            sql = f"JSON_QUERY({col_sql}, '$.{path}')"

        if expr.alias:
            sql = f"{sql} AS {self.format_identifier(expr.alias)}"
        return sql, col_params


def _jsonpath_body(path: str) -> str:
    """Strip the leading ``$.`` from a jsonpath.

    Oracle's JSON_QUERY and JSON_VALUE take the path as a literal, so the
    shared ``$.a.b`` is assembled as ``'$.'`` plus the remainder, which is how
    the formatter above is already written.
    """
    text = str(path or "").strip()
    if text.startswith("$."):
        return text[2:]
    if text == "$":
        return ""
    return text
