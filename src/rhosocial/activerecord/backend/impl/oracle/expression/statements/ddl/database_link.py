# src/rhosocial/activerecord/backend/impl/oracle/expression/statements/ddl/database_link.py
"""Oracle DATABASE LINK DDL expressions.

This module defines the backend-specific expressions for Oracle database
links, which enable cross-database/instance queries:

* ``OracleCreateDatabaseLinkStatement`` — ``CREATE [SHARED] [PUBLIC]
  DATABASE LINK dl CONNECT TO u IDENTIFIED BY pwd USING 'conn_str'``.
* ``OracleDropDatabaseLinkStatement`` — ``DROP [PUBLIC] DATABASE LINK dl``.

Remote table references are expressed with the ``@dblink`` suffix, which is part
of the remote object's name: see
:class:`~...impl.oracle.expression.objects.OracleTable`.

All expressions delegate SQL generation to the dialect through the public
``format_*`` formatters implemented by ``OracleDatabaseLinkMixin``.
"""
from __future__ import annotations

from typing import Optional, TYPE_CHECKING

from rhosocial.activerecord.backend.expression.bases.bases import BaseExpression

if TYPE_CHECKING:  # pragma: no cover
    from ....dialect import OracleDialect


class OracleCreateDatabaseLinkStatement(BaseExpression):
    """Oracle ``CREATE [SHARED] [PUBLIC] DATABASE LINK ...`` expression.

    Args:
        dialect: the Oracle dialect instance.
        link_name: name of the database link to create.
        user: user name used to connect to the remote database.
        identified_by: password of the remote user.
        using: connect string (usually an Oracle Net service name) that
            locates the remote database.
        public: create a PUBLIC database link instead of a private one.
        shared: create a SHARED database link used by multiple sessions
            through the same connection.

    Raises:
        ValueError: if ``link_name`` is empty, or if only one of ``user`` /
            ``identified_by`` is supplied.
    """

    def __init__(
        self,
        dialect: "OracleDialect",
        link_name: str,
        user: Optional[str] = None,
        identified_by: Optional[str] = None,
        using: Optional[str] = None,
        public: bool = False,
        shared: bool = False,
    ):
        super().__init__(dialect)
        if not isinstance(link_name, str) or not link_name.strip():
            raise ValueError("link_name must be a non-empty string")
        if (user is None) != (identified_by is None):
            raise ValueError("user and identified_by must be supplied together")
        self.link_name = link_name
        self.user = user
        self.identified_by = identified_by
        self.using = using
        self.public = bool(public)
        self.shared = bool(shared)

    @property
    def format_method(self) -> str:
        """The dialect formatting method that renders this expression."""
        return "format_create_database_link_statement"


class OracleDropDatabaseLinkStatement(BaseExpression):
    """Oracle ``DROP [PUBLIC] DATABASE LINK ...`` expression.

    Args:
        dialect: the Oracle dialect instance.
        link_name: name of the database link to drop.
        public: drop the PUBLIC database link.

    Raises:
        ValueError: if ``link_name`` is empty.
    """

    def __init__(
        self,
        dialect: "OracleDialect",
        link_name: str,
        public: bool = False,
    ):
        super().__init__(dialect)
        if not isinstance(link_name, str) or not link_name.strip():
            raise ValueError("link_name must be a non-empty string")
        self.link_name = link_name
        self.public = bool(public)

    @property
    def format_method(self) -> str:
        """The dialect formatting method that renders this expression."""
        return "format_drop_database_link_statement"
