# src/rhosocial/activerecord/backend/impl/oracle/expression/statements/merge.py
"""Oracle's typed MERGE statement.

Oracle's MERGE is the same ``MergeStatement`` node with one Oracle-only tail:
``LOG ERRORS INTO <table> [REJECT LIMIT {n | UNLIMITED}]`` (10g+). The tail is
declared here, on a subclass, rather than accepted as a preformatted string:
the error-logging table is a catalogue object and the limit is a number.
"""
from typing import TYPE_CHECKING, List, Optional, Union

from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements.dml import MergeStatement

if TYPE_CHECKING:  # pragma: no cover
    from rhosocial.activerecord.backend.dialect import SQLDialectBase
    from rhosocial.activerecord.backend.expression.bases.bases import SQLPredicate
    from rhosocial.activerecord.backend.expression.sources import (
        LateralExpression,
        NamedRelationRef,
        Subquery,
        TableFunctionExpression,
        ValuesExpression,
    )
    from rhosocial.activerecord.backend.expression.statements import (
        MergeAction,
        PartitionSelection,
    )


class OracleMergeStatement(MergeStatement):
    """``MERGE`` plus Oracle's DML error-logging tail.

    ``reject_limit`` is ``None`` for no ``REJECT LIMIT`` clause, a
    non-negative integer for ``REJECT LIMIT n``, and ``-1`` for ``REJECT LIMIT
    UNLIMITED``. The sentinel is documented here because the grammar's third
    state is a word, not a number.
    """

    UNLIMITED = -1

    def __init__(
        self,
        dialect: "SQLDialectBase",
        target_table: Table,
        source: Union[
            "Subquery",
            "NamedRelationRef",
            "ValuesExpression",
            "TableFunctionExpression",
            "LateralExpression",
        ],
        on_condition: "SQLPredicate",
        when_matched: Optional[List["MergeAction"]] = None,
        when_not_matched: Optional[List["MergeAction"]] = None,
        when_not_matched_by_source: Optional[List["MergeAction"]] = None,
        partition: Optional["PartitionSelection"] = None,
        *,
        error_log_into: Optional[Table] = None,
        reject_limit: Optional[int] = None,
    ) -> None:
        super().__init__(
            dialect,
            target_table=target_table,
            source=source,
            on_condition=on_condition,
            when_matched=when_matched,
            when_not_matched=when_not_matched,
            when_not_matched_by_source=when_not_matched_by_source,
            partition=partition,
        )
        if error_log_into is not None and not isinstance(error_log_into, Table):
            raise TypeError(
                "OracleMergeStatement.error_log_into must be a Table, "
                f"got {type(error_log_into).__name__}"
            )
        if reject_limit is not None and not isinstance(reject_limit, int):
            raise TypeError(
                "OracleMergeStatement.reject_limit must be an int or None, "
                f"got {type(reject_limit).__name__}"
            )
        if reject_limit is not None and reject_limit < self.UNLIMITED:
            raise ValueError("reject_limit cannot be below -1 (UNLIMITED).")
        if reject_limit is not None and error_log_into is None:
            raise ValueError("reject_limit requires error_log_into.")
        self.error_log_into = error_log_into
        self.reject_limit = reject_limit

    @property
    def format_method(self) -> str:
        return "format_merge_statement"


__all__ = ["OracleMergeStatement"]
