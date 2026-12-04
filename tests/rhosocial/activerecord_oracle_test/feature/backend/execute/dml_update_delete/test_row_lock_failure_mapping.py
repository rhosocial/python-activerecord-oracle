# tests/rhosocial/activerecord_oracle_test/feature/backend/execute/dml_update_delete/test_row_lock_failure_mapping.py
"""A busy row is a lock failure, never a missing row.

Two live sessions share one schema. Session A holds a row with
``SELECT ... FOR UPDATE``; session B asks for the same row with ``NOWAIT``.
Oracle answers ORA-00054, which the backend maps to ``LockError`` (driver code
54, transient, retryable). A failed lock must not surface as an empty result,
``RecordNotFound``, or a silent skip -- and the model's ``keep_snapshot``
delete must propagate it instead of returning ``0`` or storing a snapshot.

``NOWAIT`` keeps every case bounded: a held row fails immediately instead of
waiting for a lock timeout. The delete snapshot's production pre-read uses a
plain ``FOR UPDATE`` (Oracle cannot put ``NOWAIT`` on ``DELETE``), so the
delete-path test forces the pre-read's ``nowait`` flag through the query
object. The rest of the path -- plan consumption, transaction, pre-read, and
error propagation -- is the production code.

Oracle 18c and 21c reject ``FOR UPDATE`` on the row-limiting read the query API
needs (ORA-02014), so the dialect answers ``supports_for_update=False`` there;
the ``lockable_backend`` fixture skips those versions with the capability and
the detected version in its reason. Oracle 23ai and newer run the cases.
"""

from contextlib import contextmanager
from typing import ClassVar

import pytest
from rhosocial.activerecord.backend.errors import LockError, RecordNotFound
from rhosocial.activerecord.backend.options import ExecutionOptions
from rhosocial.activerecord.backend.schema import StatementType
from rhosocial.activerecord.backend.suggestion import (
    DMLReturningSuggestion,
    FollowUpKeySource,
    FollowUpLock,
    FollowUpReadPlan,
    FollowUpTiming,
    ReturningColumns,
    ReturningConsistency,
    ReturningMechanism,
    ReturningResult,
    ReturningScope,
    ReturningValueType,
)
from rhosocial.activerecord.base.field_proxy import FieldProxy
from rhosocial.activerecord.model import ActiveRecord
from rhosocial.activerecord.query.active_query import ActiveQuery

from rhosocial.activerecord.backend.impl.oracle.backend import OracleBackend

_TABLE = "ROW_LOCK_TARGET"
_DROP_TABLE = (
    "BEGIN EXECUTE IMMEDIATE 'DROP TABLE {name} CASCADE CONSTRAINTS'; "
    "EXCEPTION WHEN OTHERS THEN NULL; END;"
)
_CREATE_TABLE = """
CREATE TABLE {name} (
    id NUMBER(4) PRIMARY KEY,
    name VARCHAR2(50),
    value NUMBER(4)
)
"""
_LOCK_SQL = "SELECT id FROM {name} WHERE id = ? FOR UPDATE"
_DQL = ExecutionOptions(stmt_type=StatementType.DQL)


class RowLockRecord(ActiveRecord):
    """The row both sessions contend for."""

    @classmethod
    def table_name(cls):
        return _TABLE

    c: ClassVar[FieldProxy] = FieldProxy()

    __primary_key__ = "id"
    id: int
    name: str = ""
    value: int = 0


def _bind(backend) -> None:
    """Point the model at the fixture's backend instead of opening another."""
    RowLockRecord.__connection_config__ = backend.config
    RowLockRecord.__backend_class__ = type(backend)
    RowLockRecord.__backend__ = backend


@contextmanager
def _held_row(session, record_id):
    """Hold ``record_id`` on ``session`` in a transaction, then roll back."""
    session.begin_transaction()
    try:
        session.execute(
            _LOCK_SQL.format(name=_TABLE),
            (record_id,),
            options=_DQL,
        )
        yield
    finally:
        try:
            session.rollback_transaction()
        except Exception:  # noqa: BLE001 - teardown must never hide the test result
            pass


@pytest.fixture
def lockable_backend(oracle_backend):
    """The fixture's backend, unless this release cannot lock the read.

    The query API's ``one()`` turns a ``FOR UPDATE`` read into
    ``... FETCH FIRST 1 ROWS ... FOR UPDATE``. Oracle 18c and 21c reject that
    combination with ORA-02014, which is why the dialect answers
    ``supports_for_update=False`` there. The row-lock mapping cases need the
    locking read, so they skip those versions instead of asserting on a
    capability the server never had.
    """
    dialect = oracle_backend.dialect
    if not dialect.supports_for_update():
        pytest.skip(
            "Oracle {version} answers supports_for_update=False: FOR UPDATE on "
            "the row-limiting read is rejected before 23ai (ORA-02014), so the "
            "row-lock failure mapping cases need Oracle 23ai or newer".format(
                version=dialect.version
            )
        )
    return oracle_backend


@pytest.fixture
def lock_session(lockable_backend):
    """A second, independent session against the fixture's schema."""
    session = OracleBackend(connection_config=lockable_backend.config)
    session.connect()
    try:
        yield session
    finally:
        session.disconnect()


@pytest.fixture
def seeded_record(lockable_backend):
    """Bind the model to the live backend and seed one row."""
    _bind(lockable_backend)
    lockable_backend.executescript(_DROP_TABLE.format(name=_TABLE))
    lockable_backend.executescript(_CREATE_TABLE.format(name=_TABLE))
    record = RowLockRecord(id=1, name="locked", value=7)
    record.save()
    return lockable_backend, record


def test_nowait_lock_on_a_held_row_maps_to_lock_error(seeded_record, lock_session):
    """B's ``FOR UPDATE NOWAIT`` on A's row raises ``LockError``."""
    backend, record = seeded_record

    with _held_row(lock_session, record.id):
        with pytest.raises(LockError) as caught:
            RowLockRecord.query().where(RowLockRecord.c.id == record.id).for_update(
                nowait=True
            ).one()

    error = caught.value
    assert error.driver_code == 54
    assert error.transient is True
    assert error.retryable is True
    assert not isinstance(error, RecordNotFound)

    # The lock failure did not touch the row; a fresh read still sees it.
    assert RowLockRecord.query().where(RowLockRecord.c.id == record.id).one().name == "locked"


def _before_write_row_lock_plan() -> DMLReturningSuggestion:
    """The DELETE plan whose pre-read locks the row before the write."""
    return DMLReturningSuggestion(
        writable=True,
        mechanism=ReturningMechanism.FOLLOW_UP,
        result=ReturningResult.ROW,
        columns=ReturningColumns.ANY,
        value_type=ReturningValueType.ANY,
        scope=ReturningScope.SINGLE,
        consistency=ReturningConsistency.SAME_TRANSACTION,
        follow_up=FollowUpReadPlan(
            timing=FollowUpTiming.BEFORE_WRITE,
            key_source=FollowUpKeySource.PRIMARY_KEY,
            columns=ReturningColumns.ANY,
            scope=ReturningScope.SINGLE,
            consistency=ReturningConsistency.SAME_TRANSACTION,
            lock=FollowUpLock.ROW,
        ),
    )


def test_delete_keep_snapshot_propagates_the_lock_error(seeded_record, lock_session, monkeypatch):
    """A locked pre-read fails the delete; it is not ``0`` and leaves no snapshot."""
    backend, record = seeded_record

    plan = _before_write_row_lock_plan()
    monkeypatch.setattr(type(backend.dialect), "suggest_dml_returning", lambda self, request: plan)

    # The production pre-read waits on a plain FOR UPDATE. NOWAIT keeps this
    # test bounded and lets the real ORA-00054 reach the delete path.
    original_for_update = ActiveQuery.for_update

    def for_update_nowait(self, *args, **kwargs):
        kwargs["nowait"] = True
        return original_for_update(self, *args, **kwargs)

    monkeypatch.setattr(ActiveQuery, "for_update", for_update_nowait)

    delete_calls = []
    original_delete = backend.delete

    def spy(options):
        delete_calls.append(options)
        return original_delete(options)

    monkeypatch.setattr(backend, "delete", spy)

    with _held_row(lock_session, record.id):
        with pytest.raises(LockError) as caught:
            record.delete(keep_snapshot=True)

    error = caught.value
    assert error.driver_code == 54
    assert error.transient is True
    assert error.retryable is True
    assert not isinstance(error, RecordNotFound)

    # The pre-read failed before the DELETE was ever built.
    assert delete_calls == []
    assert record.deleted_snapshot is None
    assert record.id is not None

    # Neither the transaction nor the pre-read deleted the row.
    assert RowLockRecord.query().where(RowLockRecord.c.id == record.id).one().name == "locked"
