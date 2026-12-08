# tests/rhosocial/activerecord_oracle_test/feature/backend/execute/connection/test_reconnect_guards_unit.py
"""Database-free tests for the Oracle reconnect and transaction guards.

The core helpers under test:

- ``ensure_reconnect_allowed`` refuses to replace a connection that an active
  transaction owns (``ConnectionLostError``);
- the async transaction manager reads the backend's *current* connection, so a
  reconnect can never leave it pointing at a dead session.

The fakes below model a session that died: every cursor operation raises a
driver error, and ``close()`` is recorded so a test can prove the old
connection was not torn down. No Oracle server is needed.
"""

import asyncio
import threading

import pytest

oracledb = pytest.importorskip("oracledb")

from rhosocial.activerecord.backend.errors import (  # noqa: E402
    ConnectionLostError,
    TransactionError,
)
from rhosocial.activerecord.backend.impl.oracle.async_transaction import (  # noqa: E402
    AsyncOracleTransactionManager,
)
from rhosocial.activerecord.backend.impl.oracle.backend import (  # noqa: E402
    AsyncOracleBackend,
    OracleBackend,
)

CONFIG = dict(
    host="localhost",
    port=1521,
    service_name="UNIT",
    username="unit",
    password="unit",
)


def _make_backend() -> OracleBackend:
    """Build a sync backend without opening a connection."""
    return OracleBackend(**CONFIG)


def _make_async_backend() -> AsyncOracleBackend:
    """Build an async backend without opening a connection."""
    return AsyncOracleBackend(**CONFIG)


def _dead_error() -> Exception:
    """The driver error a killed session produces on the next round trip."""
    return oracledb.Error("DPY-4011: the database or network closed the connection")


class _DeadCursor:
    """Sync cursor whose every statement fails like a dead session."""

    def __init__(self, error: Exception):
        self.error = error
        self.closed = False

    def execute(self, *args):
        raise self.error

    def fetchone(self):
        raise self.error

    def close(self):
        self.closed = True


class _DeadConnection:
    """Sync connection that is no longer usable."""

    def __init__(self, error: Exception = None):
        self.error = error or _dead_error()
        self.closed = False

    def cursor(self):
        return _DeadCursor(self.error)

    def close(self):
        self.closed = True


class _AsyncDeadCursor(_DeadCursor):
    """Async cursor: execute/fetchone are awaitable, close is not (oracledb)."""

    async def execute(self, *args):
        raise self.error

    async def fetchone(self):
        raise self.error


class _AsyncDeadConnection(_DeadConnection):
    def cursor(self):
        return _AsyncDeadCursor(self.error)

    async def close(self):
        self.closed = True


class _LiveCursor:
    """Cursor that accepts statements and records them."""

    def __init__(self):
        self.closed = False
        self.executed = []

    def execute(self, *args):
        self.executed.append(args)

    def fetchone(self):
        return (1,)

    def close(self):
        self.closed = True


class _AsyncLiveCursor(_LiveCursor):
    async def execute(self, *args):
        self.executed.append(args)

    async def fetchone(self):
        return (1,)


class _LiveConnection:
    def __init__(self):
        self.closed = False
        self.cursor_obj = _LiveCursor()

    def cursor(self):
        return self.cursor_obj

    def close(self):
        self.closed = True


class _AsyncLiveConnection(_LiveConnection):
    def __init__(self):
        super().__init__()
        self.cursor_obj = _AsyncLiveCursor()

    async def close(self):
        self.closed = True


class _Manager:
    """Transaction manager double with an explicit active flag."""

    def __init__(self, is_active: bool = False, rollback_error: Exception = None):
        self.is_active = is_active
        self.rollback_error = rollback_error
        self.rollback_calls = 0

    def rollback(self):
        self.rollback_calls += 1
        if self.rollback_error is not None:
            raise self.rollback_error


class _AsyncManager(_Manager):
    async def rollback(self):
        self.rollback_calls += 1
        if self.rollback_error is not None:
            raise self.rollback_error


class TestSyncReconnectGuards:
    """ping()/connect() must never replace a transaction's connection."""

    def test_ping_refuses_reconnect_inside_transaction(self):
        backend = _make_backend()
        connection = _DeadConnection()
        manager = _Manager(is_active=True)
        backend._connection = connection
        backend._transaction_manager = manager

        with pytest.raises(ConnectionLostError):
            backend.ping(reconnect=True)

        # The dead connection is still installed: replacing it would split
        # the caller's transaction across two sessions.
        assert backend._connection is connection
        assert connection.closed is False
        assert backend.transaction_manager is manager
        assert backend.in_transaction is True

    def test_ping_without_reconnect_leaves_the_transaction_alone(self):
        backend = _make_backend()
        connection = _DeadConnection()
        backend._connection = connection
        backend._transaction_manager = _Manager(is_active=True)

        assert backend.ping(reconnect=False) is False
        assert backend._connection is connection
        assert connection.closed is False

    def test_connect_refuses_to_replace_a_transaction_connection(self):
        backend = _make_backend()
        connection = _DeadConnection()
        backend._connection = connection
        backend._transaction_manager = _Manager(is_active=True)

        with pytest.raises(ConnectionLostError):
            backend.connect()

        assert backend._connection is connection
        assert connection.closed is False

    def test_reconnect_replaces_a_dead_idle_connection(self):
        backend = _make_backend()
        dead, live = _DeadConnection(), _LiveConnection()
        backend._connection = dead
        calls = []

        def fake_disconnect():
            calls.append("disconnect")
            backend._connection = None

        def fake_connect():
            calls.append("connect")
            backend._connection = live

        backend.disconnect = fake_disconnect
        backend.connect = fake_connect

        assert backend._reconnect() is True
        assert backend._connection is live
        assert calls == ["disconnect", "connect"]

    def test_reconnect_does_not_close_a_connection_replaced_while_waiting(self):
        """A thread that lost the reconnect race must not kill the winner's session."""
        backend = _make_backend()
        dead, live = _DeadConnection(), _LiveConnection()
        backend._connection = dead
        result = {}
        entered = threading.Event()

        def worker():
            entered.set()
            result["value"] = backend._reconnect()

        with backend._connection_lock:
            thread = threading.Thread(target=worker)
            thread.start()
            assert entered.wait(5)
            # Another thread reconnected while this one waited for the lock.
            backend._connection = live
        thread.join(5)

        assert result["value"] is True
        assert backend._connection is live
        assert dead.closed is False


class TestSyncDisconnectClearsState:
    """A failed rollback must not leave the dead connection installed."""

    def test_disconnect_clears_connection_after_rollback_failure(self):
        backend = _make_backend()
        connection = _DeadConnection()
        manager = _Manager(is_active=True, rollback_error=RuntimeError("session is gone"))
        backend._connection = connection
        backend._transaction_manager = manager

        backend.disconnect()

        assert manager.rollback_calls == 1
        assert connection.closed is True
        assert backend._connection is None
        assert backend._cursor is None
        assert backend._transaction_manager is None

    def test_disconnect_on_closed_backend_still_clears_the_manager(self):
        backend = _make_backend()
        backend._transaction_manager = _Manager(is_active=False)

        backend.disconnect()

        assert backend._connection is None
        assert backend._transaction_manager is None


class TestAsyncReconnectGuards:
    """Async counterparts of the ping/connect guards."""

    @pytest.mark.asyncio
    async def test_ping_refuses_reconnect_inside_transaction(self):
        backend = _make_async_backend()
        connection = _AsyncDeadConnection()
        manager = _AsyncManager(is_active=True)
        backend._connection = connection
        backend._transaction_manager = manager

        with pytest.raises(ConnectionLostError):
            await backend.ping(reconnect=True)

        assert backend._connection is connection
        assert connection.closed is False
        assert backend.transaction_manager is manager
        assert backend.in_transaction is True

    @pytest.mark.asyncio
    async def test_connect_refuses_to_replace_a_transaction_connection(self):
        backend = _make_async_backend()
        connection = _AsyncDeadConnection()
        backend._connection = connection
        backend._transaction_manager = _AsyncManager(is_active=True)

        with pytest.raises(ConnectionLostError):
            await backend.connect()

        assert backend._connection is connection
        assert connection.closed is False

    @pytest.mark.asyncio
    async def test_ping_reconnects_when_idle(self, monkeypatch):
        backend = _make_async_backend()
        backend._connection = _AsyncDeadConnection()
        live = _AsyncLiveConnection()

        async def fake_connect_async(**kwargs):
            return live

        monkeypatch.setattr(oracledb, "connect_async", fake_connect_async)

        assert await backend.ping(reconnect=True) is True
        assert backend._connection is live

    @pytest.mark.asyncio
    async def test_connect_keeps_the_installed_manager(self, monkeypatch):
        """connect() must not hand the caller a different manager than it began on."""
        backend = _make_async_backend()
        manager = _AsyncManager(is_active=False)
        backend._transaction_manager = manager
        live = _AsyncLiveConnection()

        async def fake_connect_async(**kwargs):
            return live

        monkeypatch.setattr(oracledb, "connect_async", fake_connect_async)

        await backend.connect()

        assert backend._transaction_manager is manager

    @pytest.mark.asyncio
    async def test_reconnect_does_not_close_a_connection_replaced_while_waiting(self):
        backend = _make_async_backend()
        dead, live = _AsyncDeadConnection(), _AsyncLiveConnection()
        backend._connection = dead

        async with backend._lock():
            task = asyncio.create_task(backend._reconnect())
            # Let the task run until it blocks on the lock.
            for _ in range(5):
                await asyncio.sleep(0)
            backend._connection = live

        assert await task is True
        assert backend._connection is live
        assert dead.closed is False


class TestAsyncDisconnectClearsState:
    """Async counterpart of the disconnect contract."""

    @pytest.mark.asyncio
    async def test_disconnect_clears_connection_after_rollback_failure(self):
        backend = _make_async_backend()
        connection = _AsyncDeadConnection()
        manager = _AsyncManager(is_active=True, rollback_error=RuntimeError("session is gone"))
        backend._connection = connection
        backend._transaction_manager = manager

        await backend.disconnect()

        assert manager.rollback_calls == 1
        assert connection.closed is True
        assert backend._connection is None
        assert backend._cursor is None
        assert backend._transaction_manager is None


class TestAsyncManagerFollowsTheBackendConnection:
    """The manager must never hold a stale connection reference."""

    @pytest.mark.asyncio
    async def test_manager_reads_the_backends_current_connection(self):
        backend = _make_async_backend()
        manager = AsyncOracleTransactionManager(backend, backend.logger)
        first, second = _AsyncLiveConnection(), _AsyncLiveConnection()

        backend._connection = first
        assert await manager._ensure_connection_ready() is first

        backend._connection = second
        assert await manager._ensure_connection_ready() is second

    @pytest.mark.asyncio
    async def test_manager_refuses_a_missing_connection(self):
        backend = _make_async_backend()
        manager = AsyncOracleTransactionManager(backend, backend.logger)
        backend._connection = None

        with pytest.raises(TransactionError, match="No valid connection"):
            await manager._ensure_connection_ready()

    @pytest.mark.asyncio
    async def test_directly_constructed_manager_keeps_its_connection(self):
        """Existing direct construction (unit tests) still works."""
        connection = _AsyncLiveConnection()
        manager = AsyncOracleTransactionManager(connection, None)

        assert await manager._ensure_connection_ready() is connection
