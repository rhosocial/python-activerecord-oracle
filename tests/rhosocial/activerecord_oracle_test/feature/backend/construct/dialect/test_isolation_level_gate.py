# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/dialect/test_isolation_level_gate.py
"""Guard: Oracle refuses isolation levels its server cannot request.

``SET TRANSACTION ISOLATION LEVEL`` accepts only ``SERIALIZABLE`` and
``READ COMMITTED``; the remaining levels are rejected by Oracle with ORA-02179.
This guard pins both ends: the dialect's level probe and the transaction
manager's setter, which must refuse an unsupported level instead of silently
downgrading it to read committed.

The tests are database-free: the manager validates against its backend's
dialect, so no listener is needed.
"""

from __future__ import annotations

import pytest
from rhosocial.activerecord.backend.errors import UnsupportedIsolationLevelError
from rhosocial.activerecord.backend.transaction import IsolationLevel

from rhosocial.activerecord.backend.impl.oracle.backend import OracleBackend
from rhosocial.activerecord.backend.impl.oracle.config import OracleConnectionConfig
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.transaction import OracleTransactionManager

_SUPPORTED = {
    IsolationLevel.READ_COMMITTED,
    IsolationLevel.SERIALIZABLE,
}

_UNSUPPORTED = [
    IsolationLevel.READ_UNCOMMITTED,
    IsolationLevel.REPEATABLE_READ,
    IsolationLevel.SNAPSHOT,
]


def _dialect() -> OracleDialect:
    return OracleDialect(version=(19, 0, 0))


def _manager() -> OracleTransactionManager:
    """Return a manager whose backend is constructed but never connected."""
    config = OracleConnectionConfig(
        host="localhost",
        port=1521,
        service_name="UNIT",
        username="unit",
        password="unit",
    )
    backend = OracleBackend(connection_config=config)
    return OracleTransactionManager(backend, backend.logger)


def test_level_switches_match_the_server_set() -> None:
    """The five switches answer exactly what SET TRANSACTION accepts."""
    dialect = _dialect()
    assert dialect.supports_isolation_level_read_uncommitted() is False
    assert dialect.supports_isolation_level_read_committed() is True
    assert dialect.supports_isolation_level_repeatable_read() is False
    assert dialect.supports_isolation_level_serializable() is True
    assert dialect.supports_isolation_level_snapshot() is False


def test_suggestion_lists_only_the_server_set() -> None:
    """The derived collection carries the two Oracle accepts, in order."""
    assert _dialect().suggest_isolation_levels().levels == (
        IsolationLevel.READ_COMMITTED,
        IsolationLevel.SERIALIZABLE,
    )


@pytest.mark.parametrize("level", sorted(_SUPPORTED, key=lambda item: item.name))
def test_setter_accepts_a_server_level(level: IsolationLevel) -> None:
    """Setting READ COMMITTED or SERIALIZABLE is remembered."""
    manager = _manager()
    manager.isolation_level = level
    assert manager.isolation_level is level


@pytest.mark.parametrize("level", _UNSUPPORTED, ids=lambda item: item.name)
def test_setter_refuses_an_unavailable_level(level: IsolationLevel) -> None:
    """A level the server rejects raises and leaves the setting untouched."""
    manager = _manager()
    manager.isolation_level = IsolationLevel.READ_COMMITTED

    with pytest.raises(UnsupportedIsolationLevelError) as caught:
        manager.isolation_level = level

    assert caught.value.isolation_level == level.name
    assert manager.isolation_level is IsolationLevel.READ_COMMITTED


def test_transaction_context_refuses_snapshot_before_beginning() -> None:
    """The context's level override is gated by the same capability answer."""
    manager = _manager()

    with pytest.raises(UnsupportedIsolationLevelError):
        with manager.transaction(isolation_level=IsolationLevel.SNAPSHOT):
            pass

    assert manager.isolation_level is IsolationLevel.READ_COMMITTED
