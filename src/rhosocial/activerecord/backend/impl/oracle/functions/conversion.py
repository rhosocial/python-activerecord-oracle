# src/rhosocial/activerecord/backend/impl/oracle/functions/conversion.py
"""Oracle type conversion function factories."""

from typing import Optional, TYPE_CHECKING

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.expression import bases
    from ..dialect import OracleDialect

from rhosocial.activerecord.backend.expression.functions import FunctionCall
from rhosocial.activerecord.backend.expression.value_types import Parameter


def to_number(
    dialect: "OracleDialect",
    expr: "bases.BaseExpression",
    fmt: Optional[str] = None,
) -> "bases.BaseExpression":
    """Oracle TO_NUMBER: convert a value to a NUMBER.

    Args:
        dialect: The Oracle dialect instance
        expr: The expression to convert
        fmt: Optional format model

    Returns:
        A FunctionCall instance representing TO_NUMBER
    """
    if fmt:
        return FunctionCall(dialect, "TO_NUMBER", expr, Parameter(dialect, fmt))
    return FunctionCall(dialect, "TO_NUMBER", expr)


def to_binary_double(
    dialect: "OracleDialect",
    expr: "bases.BaseExpression",
) -> "bases.BaseExpression":
    """Oracle TO_BINARY_DOUBLE: convert a value to BINARY_DOUBLE.

    Args:
        dialect: The Oracle dialect instance
        expr: The expression to convert

    Returns:
        A FunctionCall instance representing TO_BINARY_DOUBLE
    """
    return FunctionCall(dialect, "TO_BINARY_DOUBLE", expr)


def to_binary_float(
    dialect: "OracleDialect",
    expr: "bases.BaseExpression",
) -> "bases.BaseExpression":
    """Oracle TO_BINARY_FLOAT: convert a value to BINARY_FLOAT.

    Args:
        dialect: The Oracle dialect instance
        expr: The expression to convert

    Returns:
        A FunctionCall instance representing TO_BINARY_FLOAT
    """
    return FunctionCall(dialect, "TO_BINARY_FLOAT", expr)