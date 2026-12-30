# src/rhosocial/activerecord/backend/impl/oracle/expression/statements/materialized_view.py
"""Oracle materialized view DDL expressions.

This module defines backend-specific expressions for Oracle materialized
views and materialized view logs:

* ``OracleCreateMaterializedViewStatement`` — ``CREATE MATERIALIZED VIEW``
  with the Oracle-specific ``REFRESH`` / ``QUERY REWRITE`` / creation-mode
  option set.
* ``OracleCreateMaterializedViewLogStatement`` — ``CREATE MATERIALIZED VIEW
  LOG ON t WITH { ROWID | PRIMARY KEY }``.
* ``OracleDropMaterializedViewStatement`` — ``DROP MATERIALIZED VIEW`` with
  the optional ``PRESERVE TABLE`` clause.
* ``OracleRefreshMaterializedViewStatement`` — ``DBMS_MVIEW.REFRESH`` inside a
  PL/SQL block. Oracle has **no** standalone ``REFRESH MATERIALIZED VIEW``
  statement, so refreshing is a stored-procedure call.

Clause order follows the Oracle SQL Language Reference grammar:
``name [column_aliases] [TABLESPACE] [creation_mode] [REFRESH ...]
[ENABLE|DISABLE QUERY REWRITE] AS subquery``.

All expressions delegate SQL generation to the dialect through the public
``format_*`` formatters implemented by ``OracleMaterializedViewMixin``.
"""
from __future__ import annotations

from enum import Enum
from typing import List, Optional, TYPE_CHECKING

from rhosocial.activerecord.backend.expression.bases.bases import BaseExpression
from rhosocial.activerecord.backend.expression.objects import (
    MaterializedView,
    Table,
)

if TYPE_CHECKING:  # pragma: no cover
    from ...dialect import OracleDialect


class MaterializedViewRefreshMethod(str, Enum):
    """Oracle materialized view refresh methods."""

    __str__ = str.__str__
    FAST = "FAST"
    COMPLETE = "COMPLETE"
    FORCE = "FORCE"


class MaterializedViewRefreshTrigger(str, Enum):
    """Oracle materialized view refresh trigger modes."""

    __str__ = str.__str__
    ON_COMMIT = "ON COMMIT"
    ON_DEMAND = "ON DEMAND"


class MaterializedViewBuildMode(str, Enum):
    """Oracle materialized view create (initial population) modes."""

    __str__ = str.__str__
    IMMEDIATE = "IMMEDIATE"
    DEFERRED = "DEFERRED"


class OracleCreateMaterializedViewStatement(BaseExpression):
    """Oracle ``CREATE MATERIALIZED VIEW ... AS SELECT ...`` expression.

    Args:
        dialect: the Oracle dialect instance.
        view: the materialized view to create. The object carries its owner,
            so the name is formatted by the dialect rather than concatenated
            here.
        query: a ``BaseExpression`` (typically a ``QueryStatement``) whose
            SQL becomes the ``AS subquery`` clause.
        if_not_exists: if True, emit ``IF NOT EXISTS`` (19c RU 19.28 / 23ai+).
        column_aliases: optional column alias list formatted in parentheses
            after the view name.
        tablespace: optional ``TABLESPACE`` clause.
        creation_mode: the immediate / deferred creation clause (``IMMEDIATE``
            / ``DEFERRED`` after the engine's creation keyword).
        refresh_method: ``REFRESH FAST | COMPLETE | FORCE`` clause.
        refresh_trigger: ``ON COMMIT`` / ``ON DEMAND`` clause (requires the
            ``REFRESH`` clause).
        enable_query_rewrite: when True emit ``ENABLE QUERY REWRITE``.
        disable_query_rewrite: when True emit ``DISABLE QUERY REWRITE``.

    Raises:
        TypeError: if ``view`` is not a ``MaterializedView``, or ``query`` is
            not a ``BaseExpression``.
        ValueError: if both query-rewrite parameters are set.
    """

    def __init__(
        self,
        dialect: "OracleDialect",
        view: MaterializedView,
        query: BaseExpression,
        if_not_exists: bool = False,
        column_aliases: Optional[List[str]] = None,
        tablespace: Optional[str] = None,
        creation_mode: Optional[MaterializedViewBuildMode] = None,
        refresh_method: Optional[MaterializedViewRefreshMethod] = None,
        refresh_trigger: Optional[MaterializedViewRefreshTrigger] = None,
        enable_query_rewrite: bool = False,
        disable_query_rewrite: bool = False,
    ):
        super().__init__(dialect)
        if not isinstance(view, MaterializedView):
            raise TypeError(
                "view must be a MaterializedView, "
                f"got {type(view).__name__}"
            )
        if not isinstance(query, BaseExpression):
            raise TypeError(
                "query must be a BaseExpression, "
                f"got {type(query).__name__}"
            )
        if enable_query_rewrite and disable_query_rewrite:
            raise ValueError(
                "enable_query_rewrite and disable_query_rewrite are mutually "
                "exclusive options"
            )
        self.view = view
        self.query = query
        self.if_not_exists = bool(if_not_exists)
        self.column_aliases = list(column_aliases) if column_aliases else []
        self.tablespace = tablespace
        self.creation_mode = creation_mode
        self.refresh_method = refresh_method
        self.refresh_trigger = refresh_trigger
        self.enable_query_rewrite = bool(enable_query_rewrite)
        self.disable_query_rewrite = bool(disable_query_rewrite)

    @property
    def format_method(self) -> str:
        """The dialect formatting method that formats this expression."""
        return "format_create_materialized_view_statement"


class OracleCreateMaterializedViewLogStatement(BaseExpression):
    """Oracle ``CREATE MATERIALIZED VIEW LOG ON t WITH ...`` expression.

    Args:
        dialect: the Oracle dialect instance.
        table: the master (base) table to log. The object carries its owner,
            so the name is formatted by the dialect rather than concatenated
            here.
        with_rowid: emit ``WITH ROWID``.
        with_primary_key: emit ``WITH PRIMARY KEY``.

    Raises:
        ValueError: if neither ``with_rowid`` nor ``with_primary_key`` is True.
        TypeError: if ``table`` is not a ``Table``.
    """

    def __init__(
        self,
        dialect: "OracleDialect",
        table: Table,
        with_rowid: bool = False,
        with_primary_key: bool = False,
    ):
        super().__init__(dialect)
        if not isinstance(table, Table):
            raise TypeError(
                "table must be a Table, "
                f"got {type(table).__name__}"
            )
        if not with_rowid and not with_primary_key:
            raise ValueError(
                "materialized view log requires WITH ROWID and/or WITH PRIMARY KEY"
            )
        self.table = table
        self.with_rowid = bool(with_rowid)
        self.with_primary_key = bool(with_primary_key)

    @property
    def format_method(self) -> str:
        """The dialect formatting method that formats this expression."""
        return "format_create_materialized_view_log_statement"


class OracleDropMaterializedViewStatement(BaseExpression):
    """Oracle ``DROP MATERIALIZED VIEW ...`` expression.

    Args:
        dialect: the Oracle dialect instance.
        view: the materialized view to drop. The object carries its owner, so
            the name is formatted by the dialect rather than concatenated here.
        if_exists: if True, emit ``IF EXISTS`` (19c RU 19.28 / 23ai+).
        preserve_table: if True, append ``PRESERVE TABLE`` to keep the
            underlying container table.

    Raises:
        TypeError: if ``view`` is not a ``MaterializedView``.
    """

    def __init__(
        self,
        dialect: "OracleDialect",
        view: MaterializedView,
        if_exists: bool = False,
        preserve_table: bool = False,
    ):
        super().__init__(dialect)
        if not isinstance(view, MaterializedView):
            raise TypeError(
                "view must be a MaterializedView, "
                f"got {type(view).__name__}"
            )
        self.view = view
        self.if_exists = bool(if_exists)
        self.preserve_table = bool(preserve_table)

    @property
    def format_method(self) -> str:
        """The dialect formatting method that formats this expression."""
        return "format_drop_materialized_view_statement"


class OracleRefreshMethod(str, Enum):
    """``DBMS_MVIEW.REFRESH`` method codes.

    These are the *procedure* codes, which differ from the ``REFRESH ON DEMAND``
    / ``REFRESH FAST`` DDL keywords: ``f`` fast, ``C`` complete, ``?`` force,
    ``P`` partition change tracking, ``A`` always (equivalent to complete)."""

    __str__ = str.__str__
    FAST = "F"
    COMPLETE = "C"
    FORCE = "?"
    PARTITION_CHANGE_TRACKING = "P"
    ALWAYS = "A"


class OracleRefreshMaterializedViewStatement(BaseExpression):
    """Oracle ``DBMS_MVIEW.REFRESH('mv', ...)`` expression.

    Oracle exposes materialized view refresh only through the
    ``DBMS_MVIEW.REFRESH`` PL/SQL procedure, so the formatted statement is a
    ``BEGIN ... END;`` anonymous block.

    Args:
        dialect: the Oracle dialect instance.
        view: the materialized view to refresh. The object carries its owner,
            so the name that goes into the procedure's string argument is read
            from the same object every other statement in this module uses.
        method: refresh method code, e.g. ``OracleRefreshMethod.COMPLETE``.
        atomic_refresh: refresh the list in a single transaction (server default
            is ``TRUE``).
        out_of_place: perform an out-of-place refresh.
        nested: also refresh dependent materialized views in dependency order.
        parallelism: DML parallelism degree (``0`` = serial).
        purge_option: ``0`` none, ``1`` lazy (server default), ``2`` aggressive.
        refresh_after_errors: continue past conflicts in ``DEFERROR``.
        push_deferred_rpc: push deferred changes from an updatable MV first.

    Raises:
        ValueError: if ``purge_option`` is not 0, 1 or 2, or ``parallelism`` is
            negative.
        TypeError: if ``view`` is not a ``MaterializedView``.
    """

    def __init__(
        self,
        dialect: "OracleDialect",
        view: MaterializedView,
        method: Optional[OracleRefreshMethod] = None,
        atomic_refresh: Optional[bool] = None,
        out_of_place: Optional[bool] = None,
        nested: Optional[bool] = None,
        parallelism: Optional[int] = None,
        purge_option: Optional[int] = None,
        refresh_after_errors: Optional[bool] = None,
        push_deferred_rpc: Optional[bool] = None,
    ):
        super().__init__(dialect)
        if not isinstance(view, MaterializedView):
            raise TypeError(
                "view must be a MaterializedView, "
                f"got {type(view).__name__}"
            )
        if purge_option is not None and purge_option not in (0, 1, 2):
            raise ValueError("purge_option must be 0 (none), 1 (lazy) or 2 (aggressive)")
        if parallelism is not None and (not isinstance(parallelism, int) or parallelism < 0):
            raise ValueError("parallelism must be a non-negative integer")
        self.view = view
        self.method = method
        self.atomic_refresh = atomic_refresh
        self.out_of_place = out_of_place
        self.nested = nested
        self.parallelism = parallelism
        self.purge_option = purge_option
        self.refresh_after_errors = refresh_after_errors
        self.push_deferred_rpc = push_deferred_rpc

    @property
    def format_method(self) -> str:
        """The dialect formatting method that formats this expression."""
        return "format_refresh_materialized_view_statement"
