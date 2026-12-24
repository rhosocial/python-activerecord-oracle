# tests/rhosocial/activerecord_oracle_test/feature/backend/explain/test_oracle_explain_api_contract.py
"""The typed ``explain()`` API, proven without a server.

``EXPLAIN PLAN`` writes to ``PLAN_TABLE``; the mixin renders the expression and
``fetch_all()`` reads the rows back.  Here ``fetch_all()`` is replaced with the
rows a real round trip would return, so what is asserted is the SQL the backend
renders, the result type it returns, and the protocol it satisfies.  The
``EXPLAIN PLAN`` execution and the ``PLAN_TABLE`` read themselves need a live
server and are covered by CI.
"""

import asyncio
from typing import Any, Dict, List, Optional, Tuple

from rhosocial.activerecord.backend.explain import (
    AsyncExplainBackendProtocol,
    SyncExplainBackendProtocol,
)
from rhosocial.activerecord.backend.expression import Column, QueryStatement
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.sources import NamedRelationRef
from rhosocial.activerecord.backend.impl.oracle.backend import OracleBackend
from rhosocial.activerecord.backend.impl.oracle.backend.async_backend import (
    AsyncOracleBackend,
)
from rhosocial.activerecord.backend.impl.oracle.explain import OracleExplainResult

PLAN_ROWS: List[Dict[str, Any]] = [
    {"id": 0, "parent_id": None, "operation": "SELECT STATEMENT"},
    {"id": 1, "parent_id": 0, "operation": "INDEX", "options": "RANGE SCAN", "object_name": "IX_USERS"},
]


def query(backend) -> QueryStatement:
    dialect = backend.dialect
    return QueryStatement(
        dialect,
        select=[Column(dialect, "id")],
        from_=NamedRelationRef(dialect, Table(dialect, "users")),
    )


def backend_kwargs() -> Dict[str, str]:
    return {"host": "127.0.0.1", "database": "xe", "username": "u", "password": "p"}


class TestSyncExplainContract:
    """``OracleBackend.explain()`` renders the expression and parses the rows."""

    def test_the_sync_backend_satisfies_the_protocol(self) -> None:
        backend = OracleBackend(**backend_kwargs())
        assert isinstance(backend, SyncExplainBackendProtocol)

    def test_explain_returns_the_typed_result(self) -> None:
        backend = OracleBackend(**backend_kwargs())
        seen: Dict[str, Any] = {}

        def fetch_all(sql: str, params: Optional[Tuple] = None, **_: Any) -> List[Dict[str, Any]]:
            seen["sql"] = sql
            seen["params"] = params
            return PLAN_ROWS

        backend.fetch_all = fetch_all
        result = backend.explain(query(backend))

        assert isinstance(result, OracleExplainResult)
        assert seen["sql"] == "EXPLAIN PLAN FOR " + query(backend).to_sql()[0]
        assert result.sql == seen["sql"]
        assert result.rows[1].operation == "INDEX"
        assert result.analyze_index_usage().is_covering_index is True
        assert result.duration >= 0.0


class TestAsyncExplainContract:
    """``AsyncOracleBackend.explain()`` is an independent implementation."""

    def test_the_async_backend_satisfies_the_protocol(self) -> None:
        backend = AsyncOracleBackend(**backend_kwargs())
        assert isinstance(backend, AsyncExplainBackendProtocol)

    def test_awaiting_explain_returns_the_typed_result(self) -> None:
        backend = AsyncOracleBackend(**backend_kwargs())
        seen: Dict[str, Any] = {}

        async def fetch_all(sql: str, params: Optional[Tuple] = None, **_: Any) -> List[Dict[str, Any]]:
            seen["sql"] = sql
            return PLAN_ROWS

        backend.fetch_all = fetch_all

        async def run() -> OracleExplainResult:
            return await backend.explain(query(backend))

        result = asyncio.run(run())
        assert isinstance(result, OracleExplainResult)
        assert seen["sql"] == "EXPLAIN PLAN FOR " + query(backend).to_sql()[0]
        assert result.is_covering_index is True
        assert result.is_full_scan is False
