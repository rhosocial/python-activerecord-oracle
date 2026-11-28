# src/rhosocial/activerecord/backend/impl/oracle/functions/string.py
"""
Oracle string and regex function factories.

Every argument is an expression: a column is a ``Column``, a value is a
``Parameter``.  Passing a bare ``str`` used to be read as a column name, which
made ``REGEXP_LIKE("abc-123", ...)`` -- a string value -- render as a
reference to a column that does not exist.
"""

from typing import Optional, Any, TYPE_CHECKING

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.expression import bases
    from ..dialect import OracleDialect

from rhosocial.activerecord.backend.expression.functions import FunctionCall
from rhosocial.activerecord.backend.expression.value_types import Parameter


def decode_expr(dialect: "OracleDialect",
                expr: "bases.BaseExpression",
                *search_result_pairs: Any,
                default: Any = None) -> "FunctionCall":
    """Creates a DECODE function call.

    Oracle's DECODE is similar to CASE expression.

    Args:
        dialect: The Oracle dialect instance
        expr: Expression to compare
        *search_result_pairs: Pairs of search value and result
        default: Optional default value

    Returns:
        A FunctionCall instance representing DECODE
    """
    args = [expr]
    for val in search_result_pairs:
        args.append(Parameter(dialect, val))
    if default is not None:
        args.append(Parameter(dialect, default))
    return FunctionCall(dialect, "DECODE", *args)


def regexp_substr(dialect: "OracleDialect",
                  source: "bases.BaseExpression",
                  pattern: str,
                  position: int = 1,
                  occurrence: int = 1,
                  match_param: Optional[str] = None) -> "FunctionCall":
    """Creates a REGEXP_SUBSTR function call.

    Extracts substring matching a regular expression.

    Args:
        dialect: The Oracle dialect instance
        source: Source string expression
        pattern: Regular expression pattern
        position: Starting position (default 1)
        occurrence: Occurrence to find (default 1)
        match_param: Match parameters (i, c, m, n, x)

    Returns:
        A FunctionCall instance representing REGEXP_SUBSTR

    Version: Oracle 10g+
    """
    pattern_expr = Parameter(dialect, pattern)
    position_expr = Parameter(dialect, position)
    occurrence_expr = Parameter(dialect, occurrence)
    if match_param:
        match_expr = Parameter(dialect, match_param)
        return FunctionCall(dialect, "REGEXP_SUBSTR", source, pattern_expr,
                                  position_expr, occurrence_expr, match_expr)
    return FunctionCall(dialect, "REGEXP_SUBSTR", source, pattern_expr,
                              position_expr, occurrence_expr)


def regexp_instr(dialect: "OracleDialect",
                 source: "bases.BaseExpression",
                 pattern: str,
                 position: int = 1,
                 occurrence: int = 1,
                 return_opt: int = 0,
                 match_param: Optional[str] = None) -> "FunctionCall":
    """Creates a REGEXP_INSTR function call.

    Returns the position of a pattern match.

    Args:
        dialect: The Oracle dialect instance
        source: Source string expression
        pattern: Regular expression pattern
        position: Starting position (default 1)
        occurrence: Occurrence to find (default 1)
        return_opt: 0 for start position, 1 for end position
        match_param: Match parameters

    Returns:
        A FunctionCall instance representing REGEXP_INSTR

    Version: Oracle 10g+
    """
    pattern_expr = Parameter(dialect, pattern)
    position_expr = Parameter(dialect, position)
    occurrence_expr = Parameter(dialect, occurrence)
    return_opt_expr = Parameter(dialect, return_opt)
    if match_param:
        match_expr = Parameter(dialect, match_param)
        return FunctionCall(dialect, "REGEXP_INSTR", source, pattern_expr,
                                  position_expr, occurrence_expr, return_opt_expr, match_expr)
    return FunctionCall(dialect, "REGEXP_INSTR", source, pattern_expr,
                              position_expr, occurrence_expr, return_opt_expr)


def regexp_like(dialect: "OracleDialect",
                source: "bases.BaseExpression",
                pattern: str,
                match_param: Optional[str] = None) -> "FunctionCall":
    """Creates a REGEXP_LIKE function call.

    Checks if a string matches a regular expression.

    Args:
        dialect: The Oracle dialect instance
        source: Source string expression
        pattern: Regular expression pattern
        match_param: Match parameters

    Returns:
        A FunctionCall instance representing REGEXP_LIKE

    Version: Oracle 10g+
    """
    pattern_expr = Parameter(dialect, pattern)
    if match_param:
        match_expr = Parameter(dialect, match_param)
        return FunctionCall(dialect, "REGEXP_LIKE", source, pattern_expr, match_expr)
    return FunctionCall(dialect, "REGEXP_LIKE", source, pattern_expr)


def regexp_replace(dialect: "OracleDialect",
                   source: "bases.BaseExpression",
                   pattern: str,
                   replace: str,
                   position: int = 1,
                   occurrence: int = 0,
                   match_param: Optional[str] = None) -> "FunctionCall":
    """Creates a REGEXP_REPLACE function call.

    Replaces pattern matches in a string.

    Args:
        dialect: The Oracle dialect instance
        source: Source string expression
        pattern: Regular expression pattern
        replace: Replacement string
        position: Starting position (default 1)
        occurrence: Occurrence to replace (0 = all)
        match_param: Match parameters

    Returns:
        A FunctionCall instance representing REGEXP_REPLACE

    Version: Oracle 10g+
    """
    pattern_expr = Parameter(dialect, pattern)
    replace_expr = Parameter(dialect, replace)
    position_expr = Parameter(dialect, position)
    occurrence_expr = Parameter(dialect, occurrence)
    if match_param:
        match_expr = Parameter(dialect, match_param)
        return FunctionCall(dialect, "REGEXP_REPLACE", source, pattern_expr,
                                  replace_expr, position_expr, occurrence_expr, match_expr)
    return FunctionCall(dialect, "REGEXP_REPLACE", source, pattern_expr,
                              replace_expr, position_expr, occurrence_expr)


def regexp_count(dialect: "OracleDialect",
                 source: "bases.BaseExpression",
                 pattern: str,
                 position: int = 1,
                 match_param: Optional[str] = None) -> "FunctionCall":
    """Creates a REGEXP_COUNT function call.

    Counts pattern matches in a string.

    Args:
        dialect: The Oracle dialect instance
        source: Source string expression
        pattern: Regular expression pattern
        position: Starting position (default 1)
        match_param: Match parameters

    Returns:
        A FunctionCall instance representing REGEXP_COUNT

    Version: Oracle 11g+
    """
    pattern_expr = Parameter(dialect, pattern)
    position_expr = Parameter(dialect, position)
    if match_param:
        match_expr = Parameter(dialect, match_param)
        return FunctionCall(dialect, "REGEXP_COUNT", source, pattern_expr,
                                  position_expr, match_expr)
    return FunctionCall(dialect, "REGEXP_COUNT", source, pattern_expr, position_expr)