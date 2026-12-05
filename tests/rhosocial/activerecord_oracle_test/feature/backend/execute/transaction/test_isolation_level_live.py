# tests/rhosocial/activerecord_oracle_test/feature/backend/execute/transaction/test_isolation_level_live.py
"""Live checks of the isolation levels Oracle can request.

The server answers ``SET TRANSACTION ISOLATION LEVEL`` with only two valid
options; everything else is ORA-02179.  The offline gate in ``construct`` pins
the dialect's answer, and these tests confirm the answer against the server
the build runs on.  Oracle 18c/21c/26ai share this set.
"""

from __future__ import annotations

import pytest

pytest.importorskip("oracledb")

import oracledb
from rhosocial.activerecord.backend.options import ExecutionOptions
from rhosocial.activerecord.backend.schema import StatementType
from rhosocial.activerecord.backend.transaction import IsolationLevel

#: Oracle reports an invalid isolation level with this code on all supported
#: releases.
_ORA_INVALID_ISOLATION_LEVEL = 2179


def _fresh_cursor(backend):
    """Return a cursor whose connection has no open transaction.

    ``SET TRANSACTION`` must be the first statement of its transaction, so a
    leftover implicit transaction would mask the level error with ORA-01453.
    """
    connection = backend.transaction_manager._ensure_connection_ready()
    connection.rollback()
    return connection.cursor()


def test_serializable_transaction_round_trip(oracle_backend_single) -> None:
    """The manager begins SERIALIZABLE and the server accepts the statement."""
    backend = oracle_backend_single
    manager = backend.transaction_manager
    manager.isolation_level = IsolationLevel.SERIALIZABLE

    with manager.transaction():
        result = backend.execute(
            "SELECT 1 AS value FROM DUAL",
            options=ExecutionOptions(stmt_type=StatementType.SELECT),
        )
        assert result.data[0]["value"] == 1

    assert manager.isolation_level is IsolationLevel.SERIALIZABLE


def test_read_committed_is_valid(oracle_backend_single) -> None:
    """READ COMMITTED, Oracle's default, is accepted explicitly."""
    cursor = _fresh_cursor(oracle_backend_single)
    try:
        cursor.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
    finally:
        cursor.connection.rollback()
        cursor.close()


@pytest.mark.parametrize("level", ["READ UNCOMMITTED", "REPEATABLE READ", "SNAPSHOT"])
def test_unavailable_level_is_rejected(oracle_backend_single, level: str) -> None:
    """The server names its valid options and refuses the rest."""
    cursor = _fresh_cursor(oracle_backend_single)
    try:
        with pytest.raises(oracledb.DatabaseError) as caught:
            cursor.execute(f"SET TRANSACTION ISOLATION LEVEL {level}")
    finally:
        cursor.connection.rollback()
        cursor.close()

    assert caught.value.args[0].code == _ORA_INVALID_ISOLATION_LEVEL
    assert "READ COMMITTED" in caught.value.args[0].message
