# src/rhosocial/activerecord/backend/impl/oracle/mixins/comment.py
"""Oracle COMMENT ON formatter mixin."""

from enum import Enum
from typing import Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError

if TYPE_CHECKING:  # pragma: no cover
    from ..expression.statements.comment import OracleCommentOnStatement


class OracleCommentMixin:
    """Oracle ``COMMENT ON`` capability check and formatter.

    ``COMMENT ON`` has existed since early Oracle releases; the formatter
    gates on ``(9, 0, 0)`` per the backend implementation contract. Oracle
    stores comments on schema objects (and columns) through a standalone
    statement, never through an inline column clause.
    """

    #: The group answers whether ``COMMENT ON`` exists, and its switch's stem
    #: (``comment_on``) is the group's address. The existing one-check
    #: validator is reused as the gate.
    __capability_group__ = "comment_on"
    __capability_gate__ = "validate_comment_on"

    def supports_comment_on(self) -> bool:
        """Whether standalone ``COMMENT ON`` statements are supported.

        Oracle annotates schema objects through the standalone statement;
        always ``True`` (the version gate lives in
        :meth:`format_comment_on_statement`).
        """
        return True

    def validate_comment_on(self, expr: "OracleCommentOnStatement") -> bool:
        """One check: standalone ``COMMENT ON`` is supported. Returns True or raises."""
        if not self.supports_comment_on():
            raise UnsupportedFeatureError(self.name, "COMMENT ON")
        return True

    def format_comment_on_statement(self, expr: "OracleCommentOnStatement") -> Tuple[str, tuple]:
        """Format a standalone ``COMMENT ON`` statement.

        Accepts the Oracle expression and the core
        :class:`~rhosocial.activerecord.backend.expression.statements.CommentOnStatement`,
        which carry the same fields.

        The annotated object is formatted by its own protocol, and a column --
        which has no namespace of its own -- is appended to it, because Oracle's
        ``COMMENT ON COLUMN`` names a column of the object named before it.

        Raises:
            TypeError: ``expr.object`` is not a ``SchemaObject``. The annotated
                object formats itself, so a value of another kind would be named
                by whatever protocol that value carries.
            UnsupportedFeatureError: The Oracle version is below 9i.
        """
        from rhosocial.activerecord.backend.expression.objects import SchemaObject

        self.validate_comment_on(expr)

        if not isinstance(expr.object, SchemaObject):
            raise TypeError(
                f"{type(expr).__name__}.object must be a SchemaObject, "
                f"got {type(expr.object).__name__}"
            )

        if self.version < (9, 0, 0):
            raise UnsupportedFeatureError(
                self.name,
                "COMMENT ON",
                suggestion=(
                    f"Oracle {self.version} does not support COMMENT ON; "
                    "it requires Oracle 9i or later."
                ),
            )
        object_sql = expr.object.to_sql()[0]
        if expr.column is not None:
            object_sql = f"{object_sql}.{self.format_identifier(expr.column)}"
        # ``object_type`` accepts the enum or its raw spelling; the value is
        # the enum's, so the formatting asks the declared type rather than
        # probing for a ``value`` field (expression-dialect rules §11.2).
        object_type = (
            expr.object_type.value if isinstance(expr.object_type, Enum) else expr.object_type
        )
        head = f"COMMENT ON {object_type} {object_sql} IS"
        if expr.comment is None:
            return f"{head} NULL", ()
        escaped = self.escape_sql_string(expr.comment)
        return f"{head} '{escaped}'", ()
