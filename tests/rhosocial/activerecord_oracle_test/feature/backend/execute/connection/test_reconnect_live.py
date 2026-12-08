# tests/rhosocial/activerecord_oracle_test/feature/backend/execute/connection/test_reconnect_live.py
"""Live regression for reconnects around a killed Oracle session.

python-oracledb never reconnects on its own, so recovery is always explicit
(``ping(reconnect=True)`` / ``connect()``).  These tests pin the contract that
recovery must respect:

- a transaction owns its connection: ``ping()`` (and ``connect()``) must raise
  ``ConnectionLostError`` instead of silently opening a second session, which
  would let later DML auto-commit while the caller believes the transaction is
  still open;
- aborting is explicit: ``disconnect()`` discards the dead connection *and*
  its transaction manager, after which a fresh session starts clean;
- after a reconnect, DML inside a transaction that is aborted is not
  committed.

They connect as the scenario's administrative user because killing a session
requires ``ALTER SYSTEM KILL SESSION``.
"""

import asyncio
import time
import uuid

import pytest

pytest.importorskip("oracledb")

from rhosocial.activerecord.backend.errors import (  # noqa: E402
    ConnectionLostError,
    TransactionError,
)
from rhosocial.activerecord.backend.impl.oracle.backend import OracleBackend  # noqa: E402
from rhosocial.activerecord.backend.impl.oracle.backend.async_backend import (  # noqa: E402
    AsyncOracleBackend,
)
from support.oracle import get_scenario_raw  # noqa: E402


def _scratch_table() -> str:
    """A uniquely named table, so parallel runs never collide."""
    return "RECONN_" + uuid.uuid4().hex[:10].upper()


def _session_key(connection) -> tuple:
    """``(sid, serial#)`` of the server session behind *connection*."""
    cursor = connection.cursor()
    try:
        cursor.execute(
            "SELECT SID, SERIAL# FROM V$SESSION " "WHERE SID = SYS_CONTEXT('USERENV','SID')"
        )
        return cursor.fetchone()
    finally:
        cursor.close()


async def _async_session_key(connection) -> tuple:
    """Async twin of :func:`_session_key`."""
    cursor = connection.cursor()
    try:
        await cursor.execute(
            "SELECT SID, SERIAL# FROM V$SESSION " "WHERE SID = SYS_CONTEXT('USERENV','SID')"
        )
        return await cursor.fetchone()
    finally:
        cursor.close()


def _kill(control, sid, serial):
    control.execute(f"ALTER SYSTEM KILL SESSION '{sid},{serial}' IMMEDIATE")


def _row_count(control, table: str) -> int:
    cursor = control._connection.cursor()
    try:
        cursor.execute(f"SELECT COUNT(*) FROM {table}")
        return cursor.fetchone()[0]
    finally:
        cursor.close()


def _wait_until_dead(backend, timeout: float = 15.0) -> bool:
    """Probe the raw connection until the server rejects it."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            cursor = backend._connection.cursor()
            try:
                cursor.execute("SELECT 1 FROM DUAL")
                cursor.fetchone()
            finally:
                cursor.close()
        except Exception:
            return True
        time.sleep(0.5)
    return False


async def _await_until_dead(backend, timeout: float = 15.0) -> bool:
    """Async twin of :func:`_wait_until_dead`."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            cursor = backend._connection.cursor()
            try:
                await cursor.execute("SELECT 1 FROM DUAL")
                await cursor.fetchone()
            finally:
                cursor.close()
        except Exception:
            return True
        await asyncio.sleep(0.5)
    return False


def _sleep(seconds: float) -> None:
    time.sleep(seconds)


def test_ping_inside_a_killed_transaction_refuses_to_reconnect():
    """The sync manager stays ACTIVE and the dead connection is kept."""
    backend_class, config = get_scenario_raw("oracle_26ai")
    backend = backend_class(connection_config=config)
    control = backend_class(connection_config=config)
    table = _scratch_table()
    backend.connect()
    control.connect()
    try:
        control.execute(f"CREATE TABLE {table} (id NUMBER(10) PRIMARY KEY, note VARCHAR2(50))")
        sid, serial = _session_key(backend._connection)

        backend.begin_transaction()
        backend.execute(f"INSERT INTO {table} (id, note) VALUES (1, 'in-tx')")
        assert backend.in_transaction is True

        _kill(control, sid, serial)
        assert _wait_until_dead(backend), "the killed session still answered"

        killed_connection = backend._connection
        with pytest.raises(ConnectionLostError):
            backend.ping(reconnect=True)

        # The guard refused: the transaction still owns the dead connection.
        assert backend._connection is killed_connection
        assert backend.in_transaction is True

        # Aborting is explicit; the dead session cannot roll back.
        with pytest.raises(TransactionError):
            backend.rollback_transaction()

        backend.disconnect()
        assert backend._connection is None
        assert backend._transaction_manager is None

        # A fresh session starts clean; nothing was silently committed.
        backend.connect()
        assert _row_count(control, table) == 0

        # After the reconnect, an aborted transaction leaves no row either.
        backend.begin_transaction()
        backend.execute(f"INSERT INTO {table} (id, note) VALUES (2, 'aborted')")
        backend.rollback_transaction()
        assert _row_count(control, table) == 0
    finally:
        try:
            backend.disconnect()
        except Exception:
            pass
        try:
            control.execute(f"DROP TABLE {table}")
        except Exception:
            pass
        try:
            control.disconnect()
        except Exception:
            pass


@pytest.mark.asyncio
async def test_async_ping_inside_a_killed_transaction_refuses_to_reconnect():
    """The async manager is not replaced, so post-reconnect DML cannot auto-commit."""
    _, config = get_scenario_raw("oracle_26ai")
    backend = AsyncOracleBackend(connection_config=config)
    control = OracleBackend(connection_config=config)
    table = _scratch_table()
    await backend.connect()
    control.connect()
    try:
        control.execute(f"CREATE TABLE {table} (id NUMBER(10) PRIMARY KEY, note VARCHAR2(50))")
        sid, serial = await _async_session_key(backend._connection)

        manager = backend.transaction_manager
        await backend.begin_transaction()
        await backend.execute(f"INSERT INTO {table} (id, note) VALUES (1, 'in-tx')")
        assert backend.in_transaction is True

        _kill(control, sid, serial)
        assert await _await_until_dead(backend), "the killed session still answered"

        killed_connection = backend._connection
        with pytest.raises(ConnectionLostError):
            await backend.ping(reconnect=True)

        # D1: the manager is the same object and still ACTIVE, so the next DML
        # cannot be auto-committed behind the caller's back.
        assert backend.transaction_manager is manager
        assert backend._connection is killed_connection
        assert backend.in_transaction is True

        with pytest.raises(TransactionError):
            await backend.rollback_transaction()

        await backend.disconnect()
        assert backend._connection is None
        assert backend._transaction_manager is None

        await backend.connect()
        assert _row_count(control, table) == 0

        # After the reconnect, an aborted transaction must not be committed.
        await backend.begin_transaction()
        await backend.execute(f"INSERT INTO {table} (id, note) VALUES (2, 'aborted')")
        await backend.rollback_transaction()
        assert _row_count(control, table) == 0
    finally:
        try:
            await backend.disconnect()
        except Exception:
            pass
        try:
            control.execute(f"DROP TABLE {table}")
        except Exception:
            pass
        try:
            control.disconnect()
        except Exception:
            pass
