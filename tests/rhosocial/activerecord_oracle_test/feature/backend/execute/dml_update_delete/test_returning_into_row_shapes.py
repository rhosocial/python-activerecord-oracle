# tests/rhosocial/activerecord_oracle_test/feature/backend/execute/dml_update_delete/test_returning_into_row_shapes.py
"""What ``RETURNING INTO`` hands back for zero rows and for many.

The driver does not refuse a multi-row ``RETURNING INTO``: it folds every value
into a list inside a single row, never one row per affected row. A zero-row
statement leaves an empty list in the output bind rather than its initial value.
These tests pin the backend's translation of both shapes without a listener.
"""

# ruff: noqa: E402 - oracledb is optional, so the skip guard must run first.
import pytest

pytest.importorskip("oracledb")

from rhosocial.activerecord.backend.expression import Column, Parameter
from rhosocial.activerecord.backend.expression.predicates import ComparisonPredicate
from rhosocial.activerecord.backend.options import DeleteOptions

from rhosocial.activerecord.backend.impl.oracle.backend import OracleBackend
from rhosocial.activerecord.backend.impl.oracle.config import OracleConnectionConfig


class FakeOutVar:
    """Minimal stand-in for an oracledb output bind variable."""

    def __init__(self, value):
        self._value = value

    def getvalue(self):
        """Return the bound value the backend reads back."""
        return self._value


class FakeCursor:
    """Cursor double holding the output bind's value and the affected count."""

    def __init__(self, rowcount, out_value):
        self.description = None
        self.rowcount = rowcount
        self._out_value = out_value
        self.executed = []

    def execute(self, sql, params=None):
        """Record the statement; DML paths consume no result set."""
        self.executed.append((sql, params))

    def fetchall(self):
        """Return no rows; DML paths do not consume a result set."""
        return []

    def fetchone(self):
        """Return no dictionary row for the RETURNING column lookup."""
        return None

    def var(self, _type):
        """Return a fake output bind variable of the requested type."""
        return FakeOutVar(self._out_value)

    def setinputsizes(self, *sizes):
        """Accept the CLOB input-size hints without doing anything."""

    def close(self):
        """Accept the cursor close from the helper's finally block."""


class FakeConnection:
    """Connection double: the backend only needs a cursor and a commit."""

    def __init__(self, cursor):
        self.cursor_obj = cursor
        self.commit_count = 0
        self.closed = False

    def cursor(self):
        """Return the configured cursor."""
        return self.cursor_obj

    def commit(self):
        """Count commits."""
        self.commit_count += 1

    def rollback(self):
        """Accept a rollback."""

    def close(self):
        """Accept a close."""
        self.closed = True


def _backend(cursor: FakeCursor) -> OracleBackend:
    """Return a connected-looking backend over the fake cursor."""
    backend = OracleBackend(
        connection_config=OracleConnectionConfig(
            host="localhost",
            port=1521,
            service_name="UNIT",
            username="unit",
            password="unit",
        )
    )
    connection = FakeConnection(cursor)
    backend._connection = connection
    backend._get_cursor = connection.cursor
    return backend


def _delete(backend: OracleBackend):
    """Run ``DELETE ... RETURNING id`` with an ``id = 1`` predicate."""
    where = ComparisonPredicate(
        backend.dialect,
        "eq",
        Column(backend.dialect, "id", table="unit_table"),
        Parameter(backend.dialect, 1),
    )
    return backend.delete(DeleteOptions(table="unit_table", where=where, returning_columns=["id"]))


def test_a_multi_row_delete_folds_every_value_into_one_row():
    """A multi-row statement returns one row whose column is a list."""
    result = _delete(_backend(FakeCursor(rowcount=2, out_value=[1, 2])))

    assert result.affected_rows == 2
    assert result.data == [{"id": [1, 2]}]
    # One row, not two: the caller cannot count per-row results from this shape.
    assert len(result.data) == 1


def test_a_zero_row_delete_hands_back_no_row():
    """A zero-row statement's bind is ``[]`` and emits no row."""
    result = _delete(_backend(FakeCursor(rowcount=0, out_value=[])))

    assert result.affected_rows == 0
    assert result.data == []


def test_a_single_row_is_a_one_element_list_before_it_is_a_scalar():
    """The one-element list is unwrapped; a longer list is left as a list."""
    result = _delete(_backend(FakeCursor(rowcount=1, out_value=[7])))

    assert result.affected_rows == 1
    assert result.data == [{"id": 7}]
