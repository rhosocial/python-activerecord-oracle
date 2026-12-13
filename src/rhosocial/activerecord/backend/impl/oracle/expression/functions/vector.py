# src/rhosocial/activerecord/backend/impl/oracle/expression/functions/vector.py
"""Oracle VECTOR data type expression wrappers.

This module defines backend-specific expressions that wrap the mixin
format functions ``format_vector_literal_expression`` and ``format_vector_operand_expression``
into proper :class:`BaseExpression` subclasses, making them composable
within the expression tree and renderable through the unified
:meth:`BaseExpression.to_sql` entry point.
"""
from __future__ import annotations

from typing import Any, TYPE_CHECKING

from rhosocial.activerecord.backend.expression.bases.bases import BaseExpression

if TYPE_CHECKING:  # pragma: no cover
    from ...dialect import OracleDialect


class OracleVectorLiteralExpression(BaseExpression):
    """Expression wrapping ``format_vector_literal_expression``.

    Formats a vector value as an Oracle ``VECTOR`` string literal suitable
    for inline SQL embedding.

    Args:
        dialect: the Oracle dialect instance.
        vec: the vector value — a list/tuple of numbers, a string, or an
            ``oracledb.Vector`` instance.
    """

    def __init__(
        self,
        dialect: "OracleDialect",
        vec: Any,
    ):
        super().__init__(dialect)
        self.vec = vec

    @property
    def format_method(self) -> str:
        """The dialect formatting method that renders this expression."""
        return "format_vector_literal_expression"


class OracleVectorOperandExpression(BaseExpression):
    """Expression wrapping ``format_vector_operand_expression``.

    Formats a single vector operand for embedding in SQL, appending the
    bind-parameter value to *params* and returning the placeholder.

    Args:
        dialect: the Oracle dialect instance.
        operand: the vector operand value.
    """

    def __init__(
        self,
        dialect: "OracleDialect",
        operand: Any,
    ):
        super().__init__(dialect)
        self.operand = operand

    @property
    def format_method(self) -> str:
        """The dialect formatting method that renders this expression."""
        return "format_vector_operand_expression"
